#![cfg(target_vendor = "apple")]
pub use erika;
// The owner pins one revision and generation per decoder instance.
#[cfg(target_vendor = "apple")]
pub mod display_criteria;
#[cfg(target_vendor = "apple")]
pub mod live;
use erika::source::{SourceError, controlled::Registration};
use std::sync::Arc;
use tokio::runtime::Handle;
use weft_media::*;

fn read_error(error: MediaError) -> SourceError {
    match error {
        MediaError::Stale | MediaError::Cancelled | MediaError::Closed => SourceError::Cancelled,
        _ => SourceError::Io(error.to_string()),
    }
}

pub fn register_session(session: Arc<MediaSession>, generation: Generation) -> Registration {
    Registration::new(
        Handle::current(),
        session.snapshot().source.size,
        move |offset, length, stop| {
            let session = session.clone();
            async move {
                let task = session
                    .read_at(generation, offset, length, WorkPriority::Visible)
                    .map_err(read_error)?;
                let cancel = CancellationToken::new();
                let read = task.wait_drained(&cancel);
                tokio::pin!(read);
                let buffer = tokio::select! {
                    biased;
                    _ = stop.cancelled() => {
                        cancel.cancel();
                        read.await
                    }
                    result = &mut read => result,
                }
                .map_err(read_error)?;
                Ok(buffer.bytes().map_err(read_error)?.to_vec())
            }
        },
    )
}

use erika::playback::{PlaybackSessionConfig, VideoDecodePreference, VideoPlaybackEngine};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct FrameSample {
    pub generation: Generation,
    pub pts_us: u64,
    pub width: u32,
    pub height: u32,
    pub luma_sum: u64,
    pub pcm_frames: usize,
}

#[derive(Debug)]
pub struct DecodeReport {
    pub first: FrameSample,
    pub seeked: FrameSample,
    pub close: MediaCloseResult,
}

fn report(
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

fn sample(session: &Arc<MediaSession>, request: BackendRequest) -> MediaResult<FrameSample> {
    let input = register_session(session.clone(), request.generation);
    let config = PlaybackSessionConfig {
        video_decode: VideoDecodePreference::Software,
        ..Default::default()
    };
    let mut engine =
        VideoPlaybackEngine::open(&input.request(), config).map_err(|_| MediaError::Backend)?;
    let info = engine.info();
    let video = info
        .tracks
        .iter()
        .find(|t| Some(t.id) == info.selected_video_track)
        .ok_or(MediaError::Unsupported)?;
    let audio = info
        .tracks
        .iter()
        .find(|t| Some(t.id) == info.selected_audio_track);
    let has_audio = audio.is_some();
    if let Some(position) = request.target.seek_us {
        engine
            .seek(Duration::from_micros(position))
            .map_err(|_| MediaError::Backend)?;
    } else {
        report(
            session,
            &request,
            BackendEvent::Opened {
                capabilities: BackendCapabilities {
                    backend: "liberika".into(),
                    platform: std::env::consts::OS.into(),
                    kind: MediaKind::Video,
                    container: info
                        .container
                        .format
                        .clone()
                        .ok_or(MediaError::Unsupported)?,
                    video_codec: video.codec.clone(),
                    audio_codec: audio.and_then(|t| t.codec.clone()),
                    profile: video.profile.clone(),
                    output: "headless software decode".into(),
                    hardware_decode: Evidence::Pending,
                    seamless_renewal: Evidence::Pending,
                    duration_us: info.duration.map(|d| d.as_micros() as u64),
                    tracks: Vec::new(),
                },
            },
        )?;
    }
    engine.play().map_err(|_| MediaError::Backend)?;
    let start = Instant::now();
    let mut pcm_frames = 0;
    let mut picture = None;
    loop {
        if session.snapshot().generation != request.generation {
            return Err(MediaError::Stale);
        }
        if start.elapsed() > Duration::from_secs(10) {
            return Err(MediaError::Backend);
        }
        if let Some(frame) = engine.tick().map_err(|_| MediaError::Backend)? {
            if picture.is_none() {
                let pts = frame.pts.ok_or(MediaError::Unsupported)?;
                let plane = frame
                    .frame
                    .luma_plane_view()
                    .ok_or(MediaError::Unsupported)?;
                let mut sum = 0;
                for row in 0..plane.height() {
                    let bytes = plane.row(row as usize).ok_or(MediaError::Backend)?;
                    sum += bytes.iter().map(|&v| u64::from(v)).sum::<u64>();
                }
                picture = Some((pts.as_micros() as u64, plane.width(), plane.height(), sum));
            }
        }
        if has_audio {
            if let Some(audio) = engine.tick_audio().map_err(|_| MediaError::Backend)? {
                pcm_frames += audio.frame.frames;
            }
        }
        if let Some((position_us, width, height, luma_sum)) = picture {
            if !has_audio || pcm_frames > 0 {
                if request.target.seek_us.is_some() {
                    report(session, &request, BackendEvent::Seeked { position_us })?;
                }
                report(
                    session,
                    &request,
                    BackendEvent::Playback {
                        phase: MediaPhase::Playing,
                        position_us,
                        rate: 1.0,
                    },
                )?;
                return Ok(FrameSample {
                    generation: request.generation,
                    pts_us: position_us,
                    width,
                    height,
                    luma_sum,
                    pcm_frames,
                });
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

struct CloseOnDrop(Arc<MediaSession>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        let _ = self.0.command(MediaCommand::Close);
    }
}

/// Own a fresh session through two software samples and terminal close.
/// The receiver may independently call close to interrupt any in-flight read.
pub async fn decode_session(session: Arc<MediaSession>, seek_us: u64) -> MediaResult<DecodeReport> {
    let _requests = session.attach_backend()?;
    let _cancel = CloseOnDrop(session.clone());
    let owner = session.clone();
    let result = tokio::task::spawn_blocking(move || {
        // Always join the decoder and retire its input before acknowledging close.
        let samples = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let first = sample(&owner, owner.command(MediaCommand::Play)?)?;
            let seeked = sample(
                &owner,
                owner.command(MediaCommand::Seek {
                    position_us: seek_us,
                })?,
            )?;
            Ok((first, seeked))
        }))
        .unwrap_or(Err(MediaError::Worker));
        // A cancelled AVIO open can surface as an FFmpeg format error.
        let samples = if owner.snapshot().phase == MediaPhase::Closing {
            Err(MediaError::Cancelled)
        } else {
            samples
        };
        let close = owner.command(MediaCommand::Close)?;
        let mut result = MediaCloseResult::default();
        if let Err(error) = &samples {
            if owner.snapshot().error.is_none()
                && !matches!(
                    error,
                    MediaError::Cancelled | MediaError::Closed | MediaError::Stale
                )
            {
                result.first_error = Some(error.clone());
            }
        }
        report(&owner, &close, BackendEvent::Closed { result })?;
        samples
    })
    .await
    .map_err(|_| MediaError::Worker)?;
    let close = session.close().await?;
    let (first, seeked) = result.map_err(|error| close.first_error.clone().unwrap_or(error))?;
    Ok(DecodeReport {
        first,
        seeked,
        close,
    })
}
