#![cfg(not(target_arch = "wasm32"))]

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
};
use tokio::sync::Barrier;
use weft_media::*;

const SIZE: u64 = 5 * READ_BLOCK_BYTES as u64 + 3;

fn descriptor() -> SourceDescriptor {
    SourceDescriptor {
        identity: SourceIdentity::Versioned {
            source_id: "object".into(),
            version: "rev1".into(),
        },
        size: SIZE,
        channel: ReadChannel::Renewable {
            channel_id: "channel".into(),
        },
        representation: Representation::Original,
    }
}

#[derive(Default)]
struct Origin {
    reads: Mutex<Vec<(u64, usize)>>,
    renewals: AtomicUsize,
    closes: AtomicUsize,
    expired: Option<Barrier>,
    alter: Option<fn(&mut RangeResponse)>,
    replacement: Option<SourceDescriptor>,
    hold_renewal: Option<Barrier>,
}

impl Origin {
    fn source(self: &Arc<Self>) -> Arc<VersionedRangeSource> {
        Arc::new(VersionedRangeSource::new(descriptor(), self.clone()).unwrap())
    }
}

impl RangeUpstream for Origin {
    fn read_range(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<RangeResponse>> {
        Box::pin(async move {
            assert!(!cancel.is_cancelled());
            assert!((1..=DOWNLOAD_WINDOW_BYTES).contains(&length));
            self.reads.lock().unwrap().push((offset, length));
            if let Some(barrier) = &self.expired
                && self.renewals.load(SeqCst) == 0
            {
                barrier.wait().await;
                return Ok(RangeResponse {
                    status: 401,
                    content_range: None,
                    content_length: None,
                    revision: None,
                    bytes: Default::default(),
                });
            }
            let mut response = RangeResponse {
                status: 206,
                content_range: Some(format!(
                    "bytes {offset}-{}/{SIZE}",
                    offset + length as u64 - 1
                )),
                content_length: Some(length as u64),
                revision: Some("rev1".into()),
                bytes: (offset..offset + length as u64)
                    .map(|n| (n % 251) as u8)
                    .collect(),
            };
            if let Some(alter) = self.alter {
                alter(&mut response);
            }
            Ok(response)
        })
    }

    fn renew(&self, cancel: CancellationToken) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async move {
            self.renewals.fetch_add(1, SeqCst);
            if let Some(barrier) = &self.hold_renewal {
                barrier.wait().await;
                cancel.cancelled().await;
                return Err(MediaError::Cancelled);
            }
            Ok(self.replacement.clone().unwrap_or_else(descriptor))
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.closes.fetch_add(1, SeqCst);
            Ok(())
        })
    }
}

#[tokio::test]
async fn validates_input_and_eof_without_transport() {
    let origin = Arc::new(Origin::default());
    for identity in [
        SourceIdentity::Cas {
            hash: "f".repeat(64),
        },
        SourceIdentity::Versioned {
            source_id: "id".into(),
            version: "W/\"weak\"".into(),
        },
        SourceIdentity::Versioned {
            source_id: "id".into(),
            version: " ".into(),
        },
    ] {
        assert!(matches!(
            VersionedRangeSource::new(
                SourceDescriptor {
                    identity,
                    ..descriptor()
                },
                origin.clone()
            ),
            Err(MediaError::InvalidInput)
        ));
    }
    let source = origin.source();
    assert!(
        source
            .read_at(SIZE, 0, CancellationToken::new())
            .await
            .unwrap()
            .bytes
            .is_empty()
    );
    for (offset, length) in [
        (0, READ_BLOCK_BYTES + 1),
        (SIZE, 1),
        (SIZE + 1, 0),
        (u64::MAX, 1),
    ] {
        assert!(matches!(
            source
                .read_at(offset, length, CancellationToken::new())
                .await,
            Err(MediaError::InvalidInput)
        ));
    }
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        source.read_at(0, 1, cancel).await,
        Err(MediaError::Cancelled)
    ));
    source.close().await.unwrap();
    source.close().await.unwrap();
    assert!(matches!(
        source.read_at(0, 1, CancellationToken::new()).await,
        Err(MediaError::Closed)
    ));
    assert_eq!(origin.closes.load(SeqCst), 1);
    assert!(origin.reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rejects_wrong_status_position_size_revision_or_body_and_preserves_session_failure() {
    use MediaError::*;
    type Fault = (fn(&mut RangeResponse), MediaError);
    let cases: &[Fault] = &[
        (|r| r.status = 200, Integrity),
        (|r| r.status = 416, SourceChanged),
        (|r| r.status = 412, SourceChanged),
        (|r| r.content_range = None, Integrity),
        (
            |r| r.content_range = Some(format!("bytes 6-9/{SIZE}")),
            Integrity,
        ),
        (|r| r.content_range = Some("bytes 5-8/10".into()), Integrity),
        (|r| r.content_length = None, Integrity),
        (|r| r.content_length = Some(3), Integrity),
        (|r| r.bytes.truncate(3), Integrity),
        (|r| r.bytes = vec![1; 5].into(), Integrity),
        (|r| r.revision = Some("rev2".into()), SourceChanged),
        (|r| r.revision = None, SourceChanged),
    ];
    for &(alter, ref expected) in cases {
        let origin = Arc::new(Origin {
            alter: Some(alter),
            ..Default::default()
        });
        let session = MediaSession::open(origin.source()).unwrap();
        let task = session
            .read_at(session.snapshot().generation, 5, 4, WorkPriority::Visible)
            .unwrap();
        assert_eq!(task.wait().await.err().as_ref(), Some(expected));
        assert_eq!(
            session.close().await.unwrap().first_error.as_ref(),
            Some(expected)
        );
        assert_eq!(origin.closes.load(SeqCst), 1);
    }
}

#[tokio::test]
async fn concurrent_expiration_renews_once_and_retries_exact_ranges() {
    let origin = Arc::new(Origin {
        expired: Some(Barrier::new(2)),
        ..Default::default()
    });
    let session = MediaSession::open(origin.source()).unwrap();
    let read = |offset| {
        session
            .read_at(
                session.snapshot().generation,
                offset,
                4,
                WorkPriority::Visible,
            )
            .unwrap()
            .wait()
    };
    let (a, b) = tokio::join!(read(5), read(10));
    assert_eq!(a.unwrap().bytes().unwrap(), &[5, 6, 7, 8]);
    assert_eq!(b.unwrap().bytes().unwrap(), &[10, 11, 12, 13]);
    assert_eq!(origin.renewals.load(SeqCst), 1);
    let mut reads = origin.reads.lock().unwrap().clone();
    reads.sort_unstable();
    assert_eq!(reads, [(5, 4), (5, 4), (10, 4), (10, 4)]);
    session.renew_source().await.unwrap();
    assert_eq!(origin.renewals.load(SeqCst), 2);
    assert_eq!(session.snapshot().source_renewals, 1);
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
}

#[tokio::test]
async fn renewal_never_retargets_or_loops() {
    for replacement in [
        Some(SourceDescriptor {
            size: SIZE + 1,
            ..descriptor()
        }),
        Some(SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "object".into(),
                version: "rev2".into(),
            },
            ..descriptor()
        }),
        Some(SourceDescriptor {
            channel: ReadChannel::Pinned,
            ..descriptor()
        }),
        None,
    ] {
        let changed = replacement.is_some();
        let origin = Arc::new(Origin {
            replacement,
            alter: Some(|r| r.status = 403),
            ..Default::default()
        });
        let source = origin.source();
        assert_eq!(
            source.read_at(0, 1, CancellationToken::new()).await.err(),
            Some(if changed {
                MediaError::SourceChanged
            } else {
                MediaError::Io
            })
        );
        assert_eq!(
            origin.reads.lock().unwrap().len(),
            if changed { 1 } else { 2 }
        );
        assert_eq!(origin.renewals.load(SeqCst), 1);
        source.close().await.unwrap();
    }
}

#[tokio::test]
async fn close_interrupts_active_refresh_and_waiting_read_without_replay() {
    let origin = Arc::new(Origin {
        expired: Some(Barrier::new(2)),
        hold_renewal: Some(Barrier::new(2)),
        ..Default::default()
    });
    let session = MediaSession::open(origin.source()).unwrap();
    let read = || {
        session
            .read_at(session.snapshot().generation, 0, 1, WorkPriority::Visible)
            .unwrap()
    };
    let (a, b) = (read(), read());
    origin.hold_renewal.as_ref().unwrap().wait().await;
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    for task in [a, b] {
        assert!(matches!(
            task.wait().await,
            Err(MediaError::Cancelled | MediaError::Closed)
        ));
    }
    assert_eq!(origin.renewals.load(SeqCst), 1);
    assert_eq!(origin.closes.load(SeqCst), 1);
    assert_eq!(origin.reads.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn decoder_reads_across_session_limit_and_stops_at_eof() {
    let origin = Arc::new(Origin::default());
    let session = MediaSession::open(origin.source()).unwrap();
    let reader = BlockingMediaReader::new(session.clone());
    let generation = session.snapshot().generation;
    assert_eq!(
        reader.read_range(generation, 0, &mut [0]),
        Err(MediaError::InvalidInput)
    );
    let (send, done) = tokio::sync::oneshot::channel();
    let worker = std::thread::spawn(move || {
        let mut output = vec![255; SIZE as usize + 10];
        let length = reader.read_range(generation, 7, &mut output).unwrap();
        assert_eq!(length, SIZE as usize - 7);
        assert!(
            output[..length]
                .iter()
                .enumerate()
                .all(|(i, b)| *b == ((i + 7) % 251) as u8)
        );
        assert!(output[length..].iter().all(|&b| b == 255));
        assert_eq!(reader.read_range(generation, SIZE, &mut output), Ok(0));
        assert_eq!(
            reader.read_range(generation, SIZE + 1, &mut output),
            Err(MediaError::InvalidInput)
        );
        assert_eq!(
            reader.read_range(generation + 1, SIZE, &mut output),
            Err(MediaError::Stale)
        );
        send.send(()).unwrap();
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), done)
        .await
        .unwrap()
        .unwrap();
    worker.join().unwrap();
    assert_eq!(origin.reads.lock().unwrap().len(), 6);
    assert_eq!(session.snapshot().budget, BudgetUsage::default());
    assert_eq!(session.close().await.unwrap(), MediaCloseResult::default());
    assert_eq!(origin.closes.load(SeqCst), 1);
}

#[tokio::test]
async fn download_ranges_share_renewal_and_resident_budget_without_widening_playback_reads() {
    let origin = Arc::new(Origin {
        expired: Some(Barrier::new(1)),
        ..Default::default()
    });
    let session = MediaSession::open(origin.source()).unwrap();
    let generation = session.snapshot().generation;
    let count = SIZE as usize;
    assert!(matches!(
        session.read_at(generation, 0, count, WorkPriority::Visible),
        Err(MediaError::InvalidInput)
    ));
    let block = session
        .read_for_download(generation, 0, count)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(block.len(), count);
    assert_eq!(block.bytes().unwrap()[count - 1], ((count - 1) % 251) as u8);
    assert_eq!(origin.renewals.load(SeqCst), 1);
    assert_eq!(*origin.reads.lock().unwrap(), [(0, count), (0, count)]);
    let state = session.snapshot();
    assert_eq!(state.budget.compressed_bytes, SIZE);
    assert_eq!(state.budget.in_flight, 0);
    drop(block);
    assert_eq!(session.snapshot().budget.resources, 0);
    session.close().await.unwrap();
    assert_eq!(origin.closes.load(SeqCst), 1);
}

#[tokio::test]
async fn download_rejects_changed_or_truncated_ranges_and_returns_the_budget() {
    for (alter, error) in [
        (
            (|r: &mut RangeResponse| r.revision = None) as fn(&mut RangeResponse),
            MediaError::SourceChanged,
        ),
        (|r| r.content_range = None, MediaError::Integrity),
        (|r| r.bytes.truncate(1), MediaError::Integrity),
    ] {
        let origin = Arc::new(Origin {
            alter: Some(alter),
            ..Default::default()
        });
        let session = MediaSession::open(origin.source()).unwrap();
        let generation = session.snapshot().generation;
        let read = session
            .read_for_download(generation, 0, SIZE as usize)
            .unwrap();
        assert_eq!(read.wait().await.err(), Some(error));
        assert_eq!(session.snapshot().budget.resources, 0);
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn cancellation_drains_download_renewal_before_releasing_prefetch() {
    let origin = Arc::new(Origin {
        expired: Some(Barrier::new(1)),
        hold_renewal: Some(Barrier::new(2)),
        ..Default::default()
    });
    let session = MediaSession::open(origin.source()).unwrap();
    let generation = session.snapshot().generation;
    let task = session
        .read_for_download(generation, 0, SIZE as usize)
        .unwrap();
    origin.hold_renewal.as_ref().unwrap().wait().await;
    let state = session.snapshot();
    assert_eq!(state.budget.prefetch_in_flight, 1);
    assert_eq!(
        state.budget.compressed_bytes,
        SIZE + READ_BLOCK_BYTES as u64
    );
    let stop = CancellationToken::new();
    stop.cancel();
    assert!(matches!(
        task.wait_drained(&stop).await,
        Err(MediaError::Cancelled)
    ));
    assert_eq!(session.snapshot().budget.resources, 0);
    session.close().await.unwrap();
    assert_eq!(origin.closes.load(SeqCst), 1);
    assert_eq!(origin.reads.lock().unwrap().len(), 1);
}
