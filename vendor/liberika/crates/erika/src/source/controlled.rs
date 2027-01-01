//! Reopenable Rust input for the shared source resolver used by Playback and Presenter.
use super::{
    ByteRange, ColdOpenCancellation, MediaSource, Result, SourceCancellation, SourceError,
};
use std::collections::BTreeMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

pub const MAX_READ: usize = 256 * 1024;
pub(crate) const PREFIX: &str = "weft-input://";
static INPUTS: Mutex<BTreeMap<String, Weak<Input>>> = Mutex::new(BTreeMap::new());

type Read = Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send>>;
struct Input {
    runtime: Handle,
    length: u64,
    read: Box<dyn Fn(u64, usize, CancellationToken) -> Read + Send + Sync>,
    stop: CancellationToken,
}

/// Keep this owner on the Rust control side. Drop revokes both opens and reads.
pub struct Registration {
    uri: String,
    input: Arc<Input>,
}

impl Registration {
    /// The reader must return exactly the requested bytes or an error and
    /// cooperatively drain on cancellation, e.g. via ReadTask::wait_drained.
    pub fn new<F, R>(runtime: Handle, length: u64, read: F) -> Self
    where
        F: Fn(u64, usize, CancellationToken) -> R + Send + Sync + 'static,
        R: Future<Output = Result<Vec<u8>>> + Send + 'static,
    {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let uri = format!("{PREFIX}{}", NEXT.fetch_add(1, Ordering::Relaxed));
        let input = Arc::new(Input {
            runtime,
            length,
            read: Box::new(move |offset, len, stop| Box::pin(read(offset, len, stop))),
            stop: CancellationToken::new(),
        });
        INPUTS
            .lock()
            .unwrap()
            .insert(uri.clone(), Arc::downgrade(&input));
        Self { uri, input }
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn request(&self) -> crate::MediaRequest {
        crate::MediaRequest::new(self.uri())
    }

    pub fn probe(&self) -> crate::playback::Result<crate::ffmpeg::MediaProbe> {
        let demuxer = crate::ffmpeg::Demuxer::open_controlled_probe(open(self.uri())?)?;
        Ok(demuxer.probe().clone())
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.input.stop.is_cancelled()
    }

    pub fn cancel(&self) {
        self.input.stop.cancel();
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        INPUTS.lock().unwrap().remove(&self.uri);
        self.cancel();
    }
}

pub(super) fn open(uri: &str) -> Result<Box<dyn MediaSource>> {
    let input = INPUTS
        .lock()
        .unwrap()
        .get(uri)
        .and_then(Weak::upgrade)
        .filter(|input| !input.stop.is_cancelled())
        .ok_or(SourceError::Cancelled)?;
    Ok(Box::new(Cursor {
        uri: uri.to_owned(),
        input,
        interrupt: SourceCancellation::default(),
    }))
}

struct Cursor {
    uri: String,
    input: Arc<Input>,
    interrupt: SourceCancellation,
}

impl MediaSource for Cursor {
    fn uri(&self) -> &str {
        &self.uri
    }

    fn len(&mut self) -> Result<Option<u64>> {
        Ok(Some(self.input.length))
    }

    fn cancellation(&self) -> Option<SourceCancellation> {
        Some(self.interrupt.clone())
    }

    fn set_cold_open_cancellation(&mut self, cold: Option<ColdOpenCancellation>) {
        if let Some(cold) = cold {
            cold.bind_source(self.interrupt.clone());
        }
    }

    fn read_range(&mut self, range: ByteRange) -> Result<Vec<u8>> {
        let input = &self.input;
        let interrupt = self.interrupt.token();
        let cancelled = |stop: &CancellationToken| {
            if !stop.is_cancelled() && !interrupt.is_cancelled() {
                return false;
            }
            // Demux observes the cursor handle. Only registration revocation
            // is permanent here; a seek can resume its own interrupt.
            if input.stop.is_cancelled() {
                self.interrupt.cancel();
            }
            true
        };
        let remaining = input.length.saturating_sub(range.start);
        // Open-ended requests are for small text sidecars only.
        let size = match range.length {
            Some(len) => {
                // A short AVIO read is valid. After an unaligned seek, stop at the
                // cache boundary so one read never waits for two different blocks.
                let block = MAX_READ as u64;
                len.min(remaining).min(block - range.start % block)
            }
            None if remaining <= 8 * 1024 * 1024 => remaining,
            None => return Err(SourceError::Io("oversized sidecar".into())),
        } as usize;
        let mut bytes = Vec::new();
        while bytes.len() < size {
            let len = (size - bytes.len()).min(MAX_READ);
            let stop = input.stop.child_token();
            if cancelled(&stop) {
                return Err(SourceError::Cancelled);
            }
            let offset = range.start + bytes.len() as u64;
            // This callback can be entered directly from FFmpeg's C stack.
            let chunk = catch_unwind(AssertUnwindSafe(|| {
                input.runtime.block_on(async {
                    let read = (input.read)(offset, len, stop.clone());
                    tokio::pin!(read);
                    tokio::select! {
                        biased;
                        _ = interrupt.cancelled() => {
                            stop.cancel();
                            read.await
                        }
                        result = &mut read => result,
                    }
                })
            }))
            .map_err(|_| SourceError::Io("controlled reader panicked".into()))?;
            // Record revocation even on failure. Preserve drain errors and
            // discard only bytes that arrived after cancellation.
            let was_cancelled = cancelled(&stop);
            let chunk = chunk?;
            if was_cancelled {
                return Err(SourceError::Cancelled);
            }
            if chunk.len() != len {
                return Err(SourceError::Io("incorrect read length".into()));
            }
            if len == size {
                return Ok(chunk);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controlled_cancel_before_read_is_permanent() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let input = Registration::new(runtime.handle().clone(), 1, |_, _, _| async {
            panic!("revoked input started a read")
        });
        let mut cursor = open(input.uri()).unwrap();
        let interrupt = cursor.cancellation().unwrap();
        let generation = interrupt.interrupt();
        input.cancel();
        assert!(matches!(
            cursor.read_range(ByteRange::suffix_from(0)),
            Err(SourceError::Cancelled)
        ));
        interrupt.resume(generation);
        assert!(interrupt.is_cancelled());
    }

    fn assert_drain_result(revoke: bool, fail: bool) {
        use std::time::Duration;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (started, wait_started) = crossbeam_channel::bounded(1);
        let (draining, wait_draining) = crossbeam_channel::bounded(1);
        let release = Arc::new(tokio::sync::Notify::new());
        let input = Registration::new(runtime.handle().clone(), 1, {
            let release = release.clone();
            move |_, _, stop| {
                let started = started.clone();
                let draining = draining.clone();
                let release = release.clone();
                async move {
                    started.send(()).unwrap();
                    stop.cancelled().await;
                    draining.send(()).unwrap();
                    release.notified().await;
                    if fail {
                        Err(SourceError::Io("pinned source changed".into()))
                    } else {
                        Ok(vec![42])
                    }
                }
            }
        });
        let mut cursor = open(input.uri()).unwrap();
        let interrupt = cursor.cancellation().unwrap();
        let worker = std::thread::spawn(move || cursor.read_range(ByteRange::suffix_from(0)));
        let timeout = Duration::from_secs(5);
        wait_started.recv_timeout(timeout).unwrap();
        let generation = if revoke {
            input.cancel();
            None
        } else {
            Some(interrupt.interrupt())
        };
        wait_draining.recv_timeout(timeout).unwrap();
        assert!(!worker.is_finished());
        release.notify_one();
        let result = worker.join().unwrap();
        if fail {
            assert!(
                matches!(&result, Err(SourceError::Io(reason)) if reason == "pinned source changed"),
                "{result:?}"
            );
        } else {
            assert!(matches!(result, Err(SourceError::Cancelled)));
        }
        if let Some(generation) = generation {
            interrupt.resume(generation);
            assert!(!interrupt.is_cancelled());
        } else {
            assert!(interrupt.is_cancelled());
        }
    }

    #[test]
    fn controlled_cancel_registration_preserves_drain_error() {
        assert_drain_result(true, true);
    }

    #[test]
    fn controlled_cancel_interrupt_preserves_drain_error() {
        assert_drain_result(false, true);
    }

    #[test]
    fn controlled_cancel_discards_late_success() {
        assert_drain_result(false, false);
        assert_drain_result(true, false);
    }

    #[test]
    fn controlled_avio_stops_at_block_edges_without_truncating_sidecars() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let block = MAX_READ as u64;
        let length = 2 * block + 9;
        let owner = Registration::new(
            runtime.handle().clone(),
            length,
            |offset, len, _| async move { Ok(vec![(offset / MAX_READ as u64) as u8; len]) },
        );
        let mut cursor = open(owner.uri()).unwrap();
        let mut packet = |start, length| cursor.read_range(ByteRange { start, length }).unwrap();
        assert_eq!(packet(block - 3, Some(65536)), [0; 3]);
        assert_eq!(packet(block, Some(65536)), vec![1; 65536]);
        assert_eq!(packet(2 * block, Some(block)), [2; 9]);
        assert!(packet(length, Some(block)).is_empty());
        let text = packet(0, None);
        assert_eq!(text.len() as u64, length);
        assert_eq!(&text[MAX_READ..][..3], [1; 3]);
        assert_eq!(&text[MAX_READ * 2..], [2; 9]);
    }
}
