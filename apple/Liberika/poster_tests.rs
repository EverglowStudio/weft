use super::*;
use tokio::{sync::Notify, time::timeout};
use weft_media::*;

#[test]
fn routing_uses_file_signatures_only() {
    assert!(matches!(
        route(b"\0\0\0\x18ftypisom"),
        Ok(Route::Apple(Poster::Mp4))
    ));
    for header in [b"\0\0\0\x18ftypqt  ", b"\0\0\0\x18moovabcd"] {
        assert!(matches!(route(header), Ok(Route::Apple(Poster::QuickTime))));
    }
    assert!(matches!(
        route(b"RIFFxxxxAVI "),
        Ok(Route::Controlled(PosterContainer::Avi))
    ));
    assert!(matches!(
        route(b"\x1a\x45\xdf\xa3abcdefgh"),
        Ok(Route::Controlled(PosterContainer::Matroska))
    ));
    for header in [b"RIFFxxxxWAVE", b"#EXTM3U\nfile"] {
        assert!(matches!(route(header), Err(MediaError::Unsupported)));
    }
    assert!(matches!(route(b"RIFF"), Err(MediaError::InvalidInput)));
}

#[test]
fn transport_stream_requires_five_aligned_headers() {
    let mut bytes = [0; PROBE_BYTES];
    for p in bytes.as_chunks_mut::<TS_PACKET>().0 {
        p[0] = 0x47;
        p[3] = 0x10;
    }
    assert!(matches!(
        route(&bytes),
        Ok(Route::Controlled(PosterContainer::MpegTs))
    ));
    assert!(matches!(
        route(&bytes[..PROBE_BYTES - 1]),
        Err(MediaError::Unsupported)
    ));
    bytes[3 * TS_PACKET + 3] = 0;
    assert!(matches!(route(&bytes), Err(MediaError::Unsupported)));
    bytes[3 * TS_PACKET + 3] = 0x30;
    bytes[TS_PACKET] = 0x46;
    assert!(matches!(route(&bytes), Err(MediaError::Unsupported)));
}

#[derive(Default)]
struct HeldRead {
    started: Notify,
    cancelled: Notify,
    release: Notify,
}

impl MediaSource for HeldRead {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "held-poster".into(),
                version: "1".into(),
            },
            size: 1024 * 1024,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        }
    }

    fn read_at(
        &self,
        offset: u64,
        len: usize,
        stop: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            if offset == 0 && len == PROBE_BYTES {
                let mut bytes = vec![0; len];
                bytes[..12].copy_from_slice(b"RIFFxxxxAVI ");
                return Ok(SourceRead {
                    source: self.descriptor(),
                    bytes: bytes.into(),
                });
            }
            self.started.notify_one();
            stop.cancelled().await;
            self.cancelled.notify_one();
            self.release.notified().await;
            Err(MediaError::Cancelled)
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn cancelled_or_abandoned_poster_keeps_the_session_until_physical_drain() {
    timeout(Duration::from_secs(10), async {
        for abandon in [false, true] {
            let source = Arc::new(HeldRead::default());
            let session = MediaSession::open(source.clone()).unwrap();
            let gen_id = session.snapshot().generation;
            let stop = CancellationToken::new();
            let trigger = stop.clone();
            let media = session.clone();
            let job = tokio::spawn(async move { prepare(media, gen_id, 160, &trigger).await });
            source.started.notified().await;
            if abandon {
                job.abort();
            } else {
                stop.cancel();
            }
            source.cancelled.notified().await;
            assert!(session.snapshot().budget.decoded_bytes > 0);
            if !abandon {
                assert!(!job.is_finished());
            }
            let close = session.close();
            tokio::pin!(close);
            assert!(
                timeout(Duration::from_millis(30), &mut close)
                    .await
                    .is_err()
            );
            assert!(session.snapshot().budget.compressed_bytes > 0);
            source.release.notify_one();
            if abandon {
                assert!(job.await.err().is_some_and(|e| e.is_cancelled()));
            } else {
                assert!(matches!(job.await.unwrap(), Err(MediaError::Cancelled)));
            }
            assert_eq!(close.await.unwrap(), MediaCloseResult::default());
            assert_eq!(session.snapshot().budget, BudgetUsage::default());
        }
    })
    .await
    .unwrap();
}
