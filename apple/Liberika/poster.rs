//! Filename-independent routing and single-frame extraction for Apple thumbnails.
use crate::erika::{
    export::export_controlled_poster, ffmpeg::PosterContainer, source::controlled::Registration,
};
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::runtime::Handle;
use weft_media::{
    CancellationToken, Generation, MediaError, MediaResult, MediaSession, READ_BLOCK_BYTES,
    ResourceKind, ResourceLease, WorkPriority,
};

const TS_PACKET: usize = 188;
const PROBE_BYTES: usize = 5 * TS_PACKET;
const READ_LIMIT: usize = 16 * 1024 * 1024;
/// Upper bound on additional input after container detection.
pub const APPLE_READ_BUDGET: u32 = (READ_LIMIT - PROBE_BYTES) as u32;
const DEADLINE: Duration = Duration::from_secs(8);

#[cfg(test)]
#[path = "poster_tests.rs"]
mod tests;

/// AVFoundation applies the preferred track transform for ISO BMFF movies.
pub enum Poster {
    Mp4,
    QuickTime,
    Image(Raster),
}

pub struct Raster {
    pub width: u32,
    pub height: u32,
    rgba: Vec<u8>,
    lease: ResourceLease,
}

impl Raster {
    pub fn copy_into(&self, destination: &mut [u8]) -> MediaResult<()> {
        self.lease.ensure_current()?;
        if destination.len() != self.rgba.len() {
            return Err(MediaError::InvalidInput);
        }
        destination.copy_from_slice(&self.rgba);
        Ok(())
    }
}

enum Route {
    Apple(Poster),
    Controlled(PosterContainer),
}

fn route(header: &[u8]) -> MediaResult<Route> {
    if header.len() < 12 {
        return Err(MediaError::InvalidInput);
    }
    if header.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        return Ok(Route::Controlled(PosterContainer::Matroska));
    }
    if header.starts_with(b"RIFF") && &header[8..12] == b"AVI " {
        return Ok(Route::Controlled(PosterContainer::Avi));
    }
    // Require recurring packet sync and a valid adaptation-field control.
    if header.len() == PROBE_BYTES
        && header
            .as_chunks::<TS_PACKET>()
            .0
            .iter()
            .all(|packet| packet[0] == 0x47 && packet[3] & 0x30 != 0)
    {
        return Ok(Route::Controlled(PosterContainer::MpegTs));
    }
    match &header[4..8] {
        b"ftyp" if &header[8..12] != b"qt  " => Ok(Route::Apple(Poster::Mp4)),
        b"ftyp" | b"moov" | b"mdat" | b"wide" | b"free" | b"skip" => {
            Ok(Route::Apple(Poster::QuickTime))
        }
        _ => Err(MediaError::Unsupported),
    }
}

/// Dropping the outer future must interrupt the decoder too. Its worker
/// retains its own session reservations until the last callback has exited.
struct DecodeGuard(Arc<Registration>);

impl Drop for DecodeGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub async fn prepare(
    session: Arc<MediaSession>,
    generation: Generation,
    max_edge: u32,
    stop: &CancellationToken,
) -> MediaResult<Poster> {
    let probe = session.snapshot().source.size.min(PROBE_BYTES as u64) as usize;
    if !(1..=640).contains(&max_edge) || probe < 12 {
        return Err(MediaError::InvalidInput);
    }
    if stop.is_cancelled() {
        return Err(MediaError::Cancelled);
    }
    let deadline = tokio::time::Instant::now() + DEADLINE;
    let header = session.read_at(generation, 0, probe, WorkPriority::Visible)?;
    let cancel = CancellationToken::new();
    let read = header.wait_drained(&cancel);
    tokio::pin!(read);
    let buf = tokio::select! {
        biased;
        _ = stop.cancelled() => {
            cancel.cancel();
            let _ = read.await;
            return Err(MediaError::Cancelled);
        }
        _ = tokio::time::sleep_until(deadline) => {
            cancel.cancel();
            let _ = read.await;
            return Err(MediaError::Backend);
        }
        result = &mut read => result?,
    };
    let container = match route(buf.bytes()?)? {
        Route::Apple(poster) => return Ok(poster),
        Route::Controlled(kind) => kind,
    };
    drop(buf);
    // Input copy and AVIO staging. FFmpeg's internal buffers are separate.
    let scratch = session.reserve_resource(
        generation,
        ResourceKind::Compressed,
        2 * READ_BLOCK_BYTES as u64,
        WorkPriority::Visible,
    )?;
    // Output, mutable host destination, and the transient UniFFI copy.
    let mut lease = session.reserve_resource(
        generation,
        ResourceKind::Decoded,
        3 * 4 * u64::from(max_edge).pow(2),
        WorkPriority::Visible,
    )?;
    let retired = lease.cancellation();
    let failure = Arc::new(OnceLock::new());
    let input = DecodeGuard(Arc::new(registration(session, generation, failure.clone())));
    let worker_input = input.0.clone();
    let mut worker = tokio::task::spawn_blocking(move || {
        let _scratch = scratch;
        lease.ensure_current()?;
        let decoded = export_controlled_poster(&worker_input, container, max_edge);
        if let Some(error) = failure.get() {
            return Err(error.clone());
        }
        let frame = decoded.map_err(|_| MediaError::Backend)?;
        if !(1..=max_edge).contains(&frame.width)
            || !(1..=max_edge).contains(&frame.height)
            || frame.data.len() != (4 * frame.width * frame.height) as usize
        {
            return Err(MediaError::Integrity);
        }
        lease.finish()?;
        Ok(Poster::Image(Raster {
            width: frame.width,
            height: frame.height,
            rgba: frame.data,
            lease,
        }))
    });
    let error = tokio::select! {
        biased;
        _ = stop.cancelled() => MediaError::Cancelled,
        _ = retired.cancelled() => MediaError::Cancelled,
        _ = tokio::time::sleep_until(deadline) => MediaError::Backend,
        result = &mut worker => return result.map_err(|_| MediaError::Worker)?,
    };
    drop(input);
    let _ = worker.await;
    Err(error)
}

fn registration(
    session: Arc<MediaSession>,
    generation: Generation,
    failure: Arc<OnceLock<MediaError>>,
) -> Registration {
    let remaining = Arc::new(AtomicUsize::new(READ_LIMIT - PROBE_BYTES));
    Registration::new(
        Handle::current(),
        session.snapshot().source.size,
        move |offset, length, stop| {
            let session = session.clone();
            let failure = failure.clone();
            let remaining = remaining.clone();
            async move {
                let result = async {
                    if let Some(error) = failure.get() {
                        return Err(error.clone());
                    }
                    if length > READ_BLOCK_BYTES
                        || remaining
                            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                n.checked_sub(length)
                            })
                            .is_err()
                    {
                        return Err(MediaError::Unsupported);
                    }
                    let cancel = CancellationToken::new();
                    let task =
                        session.read_at(generation, offset, length, WorkPriority::Visible)?;
                    let read = task.wait_drained(&cancel);
                    tokio::pin!(read);
                    let buf = tokio::select! {
                        biased;
                        _ = stop.cancelled() => {
                            cancel.cancel();
                            let _ = read.await;
                            return Err(MediaError::Cancelled);
                        }
                        result = &mut read => result?,
                    };
                    Ok(buf.bytes()?.to_vec())
                }
                .await;
                result.map_err(|error| {
                    let _ = failure.set(error.clone());
                    super::read_error(error)
                })
            }
        },
    )
}
