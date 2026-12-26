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
pub(super) const PREFIX: &str = "weft-input://";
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
        Ok(crate::ffmpeg::Demuxer::open_source(open(self.uri())?)?
            .probe()
            .clone())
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
        let remaining = input.length.saturating_sub(range.start);
        // Open-ended requests are for small text sidecars only.
        let size = match range.length {
            Some(len) => len.min(remaining).min(MAX_READ as u64),
            None if remaining <= 8 * 1024 * 1024 => remaining,
            None => return Err(SourceError::Io("oversized sidecar".into())),
        } as usize;
        let mut bytes = Vec::new();
        while bytes.len() < size {
            let len = (size - bytes.len()).min(MAX_READ);
            let stop = input.stop.child_token();
            if stop.is_cancelled() || interrupt.is_cancelled() {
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
                            let _ = read.await;
                            Err(SourceError::Cancelled)
                        }
                        result = &mut read => result,
                    }
                })
            }))
            .map_err(|_| SourceError::Io("controlled reader panicked".into()))?;
            if stop.is_cancelled() || interrupt.is_cancelled() {
                return Err(SourceError::Cancelled);
            }
            let chunk = chunk?;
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
