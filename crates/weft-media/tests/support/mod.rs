#![allow(dead_code)]

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::{Notify, Semaphore};
use weft_media::*;

/// A controllable byte adapter, not a decoder or presentation measurement.
pub struct TestSource {
    pub entered: Notify,
    pub gate: Semaphore,
    pub closes: AtomicUsize,
    pub changed: AtomicBool,
    pub bad_length: bool,
    pub read_error: Option<MediaError>,
    pub read_cancelled: AtomicBool,
    pub renew_entered: Notify,
    pub renew_gate: Option<Semaphore>,
    pub renew_error: Option<MediaError>,
    pub renew_cancelled: AtomicBool,
    pub close_error: Option<MediaError>,
    pub renewable: bool,
}

impl TestSource {
    pub fn new(permits: usize) -> Self {
        Self {
            entered: Notify::new(),
            gate: Semaphore::new(permits),
            closes: AtomicUsize::new(0),
            changed: AtomicBool::new(false),
            bad_length: false,
            read_error: None,
            read_cancelled: AtomicBool::new(false),
            renew_entered: Notify::new(),
            renew_gate: None,
            renew_error: None,
            renew_cancelled: AtomicBool::new(false),
            close_error: None,
            renewable: false,
        }
    }

    pub fn session(self: &Arc<Self>) -> Arc<MediaSession> {
        MediaSession::open(self.clone()).unwrap()
    }
}

impl MediaSource for TestSource {
    fn descriptor(&self) -> SourceDescriptor {
        SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "fixture".into(),
                version: "1".into(),
            },
            size: 64 * 1024 * 1024,
            representation: Representation::Original,
            channel: if self.renewable {
                ReadChannel::Renewable {
                    channel_id: "stable-channel".into(),
                }
            } else {
                ReadChannel::Pinned
            },
        }
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            self.entered.notify_one();
            self.gate.acquire().await.unwrap().forget();
            self.read_cancelled
                .store(cancel.is_cancelled(), Ordering::SeqCst);
            if let Some(error) = &self.read_error {
                return Err(error.clone());
            }
            let mut source = self.descriptor();
            if self.changed.load(Ordering::SeqCst) {
                source.size += 1;
            }
            // Deliberately ignore cancellation until I/O completes; Rust must
            // reject the stale/cancelled result without refunding early.
            let length = if self.bad_length { length + 1 } else { length };
            Ok(SourceRead {
                source,
                bytes: vec![(offset % 251) as u8; length].into(),
            })
        })
    }

    fn renew(&self, cancel: CancellationToken) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async move {
            self.renew_entered.notify_one();
            if let Some(gate) = &self.renew_gate {
                gate.acquire().await.unwrap().forget();
            }
            self.renew_cancelled
                .store(cancel.is_cancelled(), Ordering::SeqCst);
            if let Some(error) = &self.renew_error {
                return Err(error.clone());
            }
            let mut source = self.descriptor();
            if self.changed.load(Ordering::SeqCst) {
                source.channel = ReadChannel::Renewable {
                    channel_id: "retargeted".into(),
                };
            }
            Ok(source)
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.closes.fetch_add(1, Ordering::SeqCst);
            self.close_error.clone().map_or(Ok(()), Err)
        })
    }
}

pub fn capabilities() -> BackendCapabilities {
    BackendCapabilities {
        backend: "synthetic-contract-fixture".into(),
        platform: "no-real-platform".into(),
        kind: MediaKind::Video,
        container: "fixture".into(),
        video_codec: None,
        audio_codec: None,
        profile: None,
        output: "no-surface".into(),
        hardware_decode: Evidence::Pending,
        seamless_renewal: Evidence::Pending,
        duration_us: Some(60_000_000),
        tracks: vec![TrackInfo {
            id: "audio-1".into(),
            kind: TrackKind::Audio,
            label: "fixture audio".into(),
        }],
    }
}

pub fn report(
    session: &MediaSession,
    request: &BackendRequest,
    event: BackendEvent,
) -> MediaResult<()> {
    session.report_backend(BackendReport {
        sequence: request.sequence,
        generation: request.generation,
        event,
    })
}

pub async fn close_backend(session: &MediaSession) {
    let request = session.command(MediaCommand::Close).unwrap();
    report(
        session,
        &request,
        BackendEvent::Closed {
            result: MediaCloseResult::default(),
        },
    )
    .unwrap();
    assert_eq!(session.close().await, Ok(MediaCloseResult::default()));
}
