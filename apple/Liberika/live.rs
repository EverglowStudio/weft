//! A display link or the PiP timer supplies frame deadlines. One blocking
//! thread owns the presenter, output devices, probe and decoder. Session
//! revocation runs separately, so it can interrupt blocked AVIO.
#[path = "pip.rs"]
mod pip;
use crate::{register_session, report};
use erika::{
    core::{MetalSurfaceHandle, PlatformSurface},
    presenter::{PresenterConfig, PresenterRuntime},
    renderer::metal::OwnedMetalLayer as Layer,
    source::controlled::Registration,
};
use futures_util::StreamExt;
use objc2::rc::{Retained, autoreleasepool};
#[cfg(target_os = "macos")]
use objc2_quartz_core::CATransaction;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot, watch},
};
use weft_media::*;

#[derive(Clone, Copy, Debug, Default)]
pub struct Observations {
    pub dolby_vision_profile: Option<u8>,
    pub hdr_input_frames: u64,
    pub sdr_tonemap_frames: u64,
    pub hardware_frames: u64,
    pub software_frames: u64,
    pub extended_linear_frames: u64,
    pub output_channels: u32,
    pub generation: u64,
    pub frames: u64,
    /// Media clock at the first successful presentation report of this generation.
    /// A watch receiver can skip intermediate renderer updates.
    pub first_report_position_us: Option<u64>,
    pub first_picture_us: Option<u64>,
    pub audio_read: u64,
    pub audio_queued: u64,
    pub danmaku_frames: u64,
    pub subtitle_frames: u64,
    pub position_us: u64,
    #[cfg(all(target_os = "macos", feature = "desktop-probes"))]
    pub timing: PlaybackTiming,
    #[cfg(all(test, target_os = "macos"))]
    overlays: tests::Overlays,
}

/// Cumulative counters from a single renderer tick, also available to host
/// integration tests consuming the library across a crate boundary.
#[cfg(all(target_os = "macos", feature = "desktop-probes"))]
#[derive(Clone, Copy, Debug, Default)]
pub struct PlaybackTiming {
    /// Metal passes committed with comment glyphs, cumulative for this renderer.
    pub danmaku_passes: u64,
    /// Glyph instances encoded for the last draw, independent of layout counts.
    pub danmaku_vertices: usize,
    pub placed_comments: usize,
    pub pictures: u64,
    pub picture_pts: Option<Duration>,
    /// Last completed Metal buffer duration, which can span multiple samples.
    pub gpu: Duration,
    pub received: u64,
    pub drift: Option<Duration>,
    pub starved: u64,
    pub ended: bool,
    pub stalls: u64,
}

#[derive(Clone, Copy)]
struct Display {
    headroom: f32,
    width: u32,
    height: u32,
    scale: f64,
    target: Instant,
}

#[derive(Clone)]
struct Update {
    request: BackendRequest,
    input: Option<Arc<Registration>>,
    subtitle_disabled: bool,
}

#[derive(Clone, Copy)]
struct Audio {
    muted: bool,
    volume: f64,
}

impl Audio {
    fn apply(self, runtime: &mut PresenterRuntime) {
        // Mute before increasing gain, and restore the chosen gain before unmuting.
        if self.muted {
            runtime.set_muted(true);
        }
        runtime.set_volume(self.volume);
        if !self.muted {
            runtime.set_muted(false);
        }
    }
}

struct SetAudio {
    settings: Audio,
    applied: oneshot::Sender<()>,
}

pub struct Player {
    pip_layer: std::sync::OnceLock<MediaResult<Arc<pip::Sink>>>,
    pip: watch::Sender<Option<Arc<pip::Sink>>>,
    audio: mpsc::Sender<SetAudio>,
    session: Arc<MediaSession>,
    layer: Arc<Layer>,
    display: watch::Sender<Option<Display>>,
    comments: watch::Sender<Option<Arc<String>>>,
    observations: watch::Receiver<Observations>,
}

/// Selected, bounded sidecars for the same cut as the current session.
#[derive(Default)]
pub struct Sidecars {
    pub subtitle: Option<Arc<Vec<u8>>>,
    pub comments_xml: Option<String>,
}

fn subtitle_reader(bytes: Arc<Vec<u8>>) -> Registration {
    Registration::new(
        Handle::current(),
        bytes.len() as u64,
        move |offset, len, stop| {
            let bytes = bytes.clone();
            async move {
                use erika::source::SourceError;
                if stop.is_cancelled() {
                    return Err(SourceError::Cancelled);
                }
                let start = offset as usize;
                bytes
                    .get(start..start.saturating_add(len))
                    .map(|s| s.to_vec())
                    .ok_or_else(|| SourceError::Io("invalid subtitle range".into()))
            }
        },
    )
}

fn presenter_config(output_channels: u32) -> MediaResult<PresenterConfig> {
    // The route reports its negotiated capacity, not the source track layout.
    // Leave source conversion, including normalized downmix, to libswresample.
    let channels = match output_channels {
        0 => return Err(MediaError::InvalidInput),
        1 => 1,
        2..=5 => 2,
        6..=7 => 6,
        _ => 8,
    };
    let mut config = PresenterConfig::default();
    // Keep the full 60 ms presentation window bounded at four 60 Hz frames.
    // A three-slot channel drops the next decode before the display can catch up.
    config.player.video_frame_queue_capacity = 4;
    // Keep about 160 ms of decoded PCM behind the 250 ms device ring.
    // A slow render can coincide with a decoder stall. Leave the start
    // threshold and the callback's gain and rate-change budgets unchanged.
    config.player.playback.timing.audio_lead_time = Duration::from_millis(420);
    // Uncapped Auto negotiates against the host's actual screen. With no
    // display measurement even a PQ source stays on the SDR tone-map path.
    config.renderer.output_mode = erika::renderer::output::OutputMode::auto(1.0);
    config.player.playback.audio_output =
        erika::ffmpeg::PcmFormat::f32_interleaved(48_000, channels);
    Ok(config)
}

impl Player {
    pub fn attach(
        session: Arc<MediaSession>,
        width: u32,
        height: u32,
        scale: f64,
        sidecars: Sidecars,
    ) -> MediaResult<Self> {
        Self::attach_with_output_channels(session, width, height, scale, sidecars, 2)
    }

    /// Use the active route's negotiated channel count, not the maximum
    /// supported by some other device. Surround builds require surround.patch
    /// for explicit Apple channel labels. The route is fixed for this player.
    pub fn attach_with_output_channels(
        session: Arc<MediaSession>,
        width: u32,
        height: u32,
        scale: f64,
        mut sidecars: Sidecars,
        output_channels: u32,
    ) -> MediaResult<Self> {
        if output_channels == 0 {
            return Err(MediaError::InvalidInput);
        }
        if sidecars
            .subtitle
            .as_ref()
            .is_some_and(|s| s.len() > 8 << 20)
            || sidecars
                .comments_xml
                .as_ref()
                .is_some_and(|s| s.len() > 8 << 20)
        {
            return Err(MediaError::InvalidInput);
        }
        let handle = Handle::try_current().map_err(|_| MediaError::Worker)?;
        display(width, height, scale, 0.)?;
        // The first display-link sample also confirms that UIKit mounted the layer.
        // A request can arrive earlier, including while the old episode is draining.
        let (pip, output) = watch::channel(None);
        let (audio, commands) = mpsc::channel(1);
        let (display, frames) = watch::channel(None);
        let (comments, timelines) = watch::channel(sidecars.comments_xml.take().map(Arc::new));
        let (stats, observations) = watch::channel(Observations::default());
        let (updates, changes) = watch::channel(None);
        let layer = Arc::new(Layer::create());
        let mut requests = session.attach_backend()?;
        let control = session.clone();
        handle.spawn(async move {
            let mut latest: Option<Update> = None;
            while let Some(request) = requests.next().await {
                let closing = request.target.intent == PlaybackIntent::Closed;
                let mut input = latest.take().and_then(|old| {
                    if closing || old.request.generation != request.generation {
                        if let Some(reg) = old.input {
                            reg.cancel();
                        }
                        None
                    } else {
                        old.input
                    }
                });
                if input.is_none() && !closing {
                    input = Some(Arc::new(register_session(
                        control.clone(),
                        request.generation,
                    )));
                }

                latest = Some(Update {
                    subtitle_disabled: control.subtitles_disabled(request.generation),
                    request,
                    input,
                });
                if updates.send(latest.clone()).is_err() || closing {
                    break;
                }
            }
        });
        let owner = session.clone();
        let surface = layer.clone();
        handle.spawn_blocking(move || {
            let task = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // On Apple devices the overlay may own thread-local libass
                // handles. Construct and drop the entire config on this thread.
                let config = presenter_config(output_channels)?;
                let inputs = PumpInputs {
                    updates: changes,
                    frames,
                    stats,
                    comments: timelines,
                    audio: commands,
                    pip: output,
                };
                // Tokio reuses this worker. Drain setup and teardown objects
                // before acknowledging close, even when no frame was drawn.
                autoreleasepool(|_| pump(&owner, surface, inputs, sidecars, config))
            }))
            .unwrap_or(Err(MediaError::Worker));
            // Only headless native macOS needs a worker flush. UIKit layer
            // transactions finish on the main queue, whose run loop owns any
            // enclosing transaction. Never force layout here during close.
            #[cfg(target_os = "macos")]
            autoreleasepool(|_| CATransaction::flush());
            let result = task.unwrap_or_else(|error| renderer_result(Err(error), [Ok(()), Ok(())]));
            if let Ok(close) = owner.command(MediaCommand::Close) {
                let _ = report(&owner, &close, BackendEvent::Closed { result });
            }
        });
        Ok(Self {
            session,
            display,
            audio,
            pip_layer: Default::default(),
            pip,
            comments,
            layer,
            observations,
        })
    }

    /// Returns a distinct +1 native CAMetalLayer reference per call.
    pub fn retained_layer(&self) -> u64 {
        self.layer.export_retained()
    }

    fn pip_sink(&self) -> MediaResult<Arc<pip::Sink>> {
        if self.pip.is_closed() {
            return Err(MediaError::Closed);
        }
        self.pip_layer
            .get_or_init(|| pip::Sink::new().map(Arc::new))
            .clone()
    }

    /// Transfer a distinct +1 AVSampleBufferDisplayLayer reference. The UI
    /// mounts it and owns PiP controls but never enqueues or flushes samples.
    pub fn retained_pip_layer(&self) -> MediaResult<u64> {
        Ok(self.pip_sink()?.export())
    }

    /// Switch the same presenter between display-link and self-timed output.
    pub fn set_pip_enabled(&self, enabled: bool) -> MediaResult<()> {
        let sink = if enabled {
            Some(self.pip_sink()?)
        } else {
            None
        };
        self.pip.send(sink).map_err(|_| MediaError::Closed)
    }

    pub fn observations(&self) -> Observations {
        *self.observations.borrow()
    }

    /// Completes when the presenter has set the output gain target, even before
    /// the first draw. Already submitted audio buffers drain at their old gain.
    pub async fn set_audio(&self, muted: bool, volume: f64) -> MediaResult<()> {
        if !(0.0..=1.0).contains(&volume) {
            return Err(MediaError::InvalidInput);
        }
        if matches!(
            self.session.snapshot().phase,
            MediaPhase::Closing | MediaPhase::Closed
        ) {
            return Err(MediaError::Closed);
        }
        let (applied, ack) = oneshot::channel();
        self.audio
            .send(SetAudio {
                settings: Audio { muted, volume },
                applied,
            })
            .await
            .map_err(|_| MediaError::Closed)?;
        ack.await.map_err(|_| MediaError::Closed)
    }

    /// Queue the latest timeline for this player only. Parsing and presenter
    /// mutation happen on the render worker, including while a seek is opening.
    pub fn set_comments(&self, xml: Option<String>) -> MediaResult<()> {
        if xml.as_ref().is_some_and(|s| s.len() > 8 << 20) {
            return Err(MediaError::InvalidInput);
        }
        if matches!(
            self.session.snapshot().phase,
            MediaPhase::Closing | MediaPhase::Closed
        ) {
            return Err(MediaError::Closed);
        }
        self.comments
            .send(xml.map(Arc::new))
            .map_err(|_| MediaError::Closed)
    }

    /// A newer deadline replaces an unprocessed one, including during a slow open.
    pub fn draw(
        &self,
        width: u32,
        height: u32,
        scale: f64,
        seconds_to_target: f64,
    ) -> MediaResult<()> {
        self.draw_on_display(width, height, scale, seconds_to_target, 0.)
    }

    /// The window owner supplies its screen's potential EDR headroom, or zero
    /// for an unattached layer. The renderer alone selects the active mode.
    pub fn draw_on_display(
        &self,
        width: u32,
        height: u32,
        scale: f64,
        seconds_to_target: f64,
        headroom: f32,
    ) -> MediaResult<()> {
        let mut frame = display(width, height, scale, seconds_to_target)?;
        if !headroom.is_finite() || headroom < 0. {
            return Err(MediaError::InvalidInput);
        }
        frame.headroom = headroom;
        self.display
            .send(Some(frame))
            .map_err(|_| MediaError::Closed)
    }
    pub async fn close(&self) -> MediaResult<MediaCloseResult> {
        self.session.close().await
    }
}

impl Drop for Player {
    fn drop(&mut self) {
        let _ = self.session.command(MediaCommand::Close);
    }
}

fn display(width: u32, height: u32, scale: f64, delay: f64) -> MediaResult<Display> {
    if width == 0
        || height == 0
        || width > 16384
        || height > 16384
        || !(0.1..=10.).contains(&scale)
        || !(0.0..=1.).contains(&delay)
    {
        return Err(MediaError::InvalidInput);
    }
    Ok(Display {
        headroom: 0.,
        width,
        height,
        scale,
        target: Instant::now() + Duration::from_secs_f64(delay),
    })
}

const SIDECAR: &str = "sidecar";

fn public_track_id(kind: TrackKind, id: i64, external: Option<i64>) -> String {
    if kind == TrackKind::Subtitle && Some(id) == external {
        SIDECAR.into()
    } else {
        id.to_string()
    }
}

// One pump owns one version-pinned media session. Keep only its immutable
// format information across seeks, never a source cursor, sample or track ID.
struct SourceFormat {
    capabilities: BackendCapabilities,
    pip_size: (u32, u32),
}

impl SourceFormat {
    fn inspect(reg: &Registration) -> MediaResult<Self> {
        let probe = backend(reg.probe())?;
        let video = probe.video.first().ok_or(MediaError::Unsupported)?;
        let capabilities = BackendCapabilities {
            backend: "liberika".into(),
            platform: std::env::consts::OS.into(),
            kind: MediaKind::Video,
            container: probe.container.format.ok_or(MediaError::Unsupported)?,
            video_codec: video.codec.clone(),
            audio_codec: probe.audio.first().and_then(|a| a.codec.clone()),
            profile: video.profile.clone(),
            output: "Metal".into(),
            hardware_decode: Evidence::Pending,
            seamless_renewal: Evidence::Pending,
            duration_us: probe.duration.map(|t| t.as_micros() as u64),
            tracks: Vec::new(),
        };
        Ok(Self {
            capabilities,
            pip_size: pip::size(video.params.width, video.params.height),
        })
    }
}

struct Renderer {
    runtime: PresenterRuntime,
    external_subtitle: Option<i64>,
    dolby_vision_profile: Option<u8>,
    generation: u64,
    capabilities: BackendCapabilities,
    size: (u32, u32, f64),
    rendered: u64,
    first_report_position_us: Option<u64>,
    #[cfg(all(target_os = "macos", feature = "desktop-probes"))]
    initial_buffering_events: Option<u64>,
    pip_size: (u32, u32),
    pip_frames: u64,
    detached: bool,
    next_capture: Instant,
    applied_intent: Option<PlaybackIntent>,
    missing_seek: bool,
    #[cfg(all(test, target_os = "macos"))]
    open_id: usize,
    _registration: Arc<Registration>,
    _subtitle: Option<Registration>,
}

fn backend<T, E>(result: Result<T, E>) -> MediaResult<T> {
    result.map_err(|_| MediaError::Backend)
}

fn retain_layer(layer: &Layer) -> Retained<objc2_quartz_core::CAMetalLayer> {
    // SAFETY: consume exactly the independent +1 supplied by this export.
    unsafe { Retained::from_raw(layer.export_retained() as *mut objc2_quartz_core::CAMetalLayer) }
        .expect("owned Metal layer")
}

// Keep both the presenter and its SurfaceAttached event stream private. The
// renderer retains synchronously and rolls back if the player rejects attach.
fn attach_layer(
    runtime: &mut PresenterRuntime,
    layer: &Layer,
    (width, height, scale): (u32, u32, f64),
) -> MediaResult<()> {
    let retained = retain_layer(layer);
    let metal = MetalSurfaceHandle::new(Retained::as_ptr(&retained) as u64, width, height, scale);
    backend(runtime.attach_surface(PlatformSurface::Metal(metal)))
}

fn resume_position(target: &PlaybackTarget, observed: Option<u64>) -> Option<u64> {
    target.seek_us.or(observed)
}

impl Renderer {
    fn open(
        layer: &Layer,
        screen: Display,
        update: &Update,
        observed: Option<u64>,
        sidecars: &Sidecars,
        mut runtime: PresenterRuntime,
        source: &mut Option<SourceFormat>,
    ) -> MediaResult<Self> {
        let reg = update.input.clone().ok_or(MediaError::Closed)?;
        let source = match source {
            Some(format) => format,
            None => source.insert(SourceFormat::inspect(&reg)?),
        };
        attach_layer(
            &mut runtime,
            layer,
            (screen.width, screen.height, screen.scale),
        )?;
        backend(runtime.open(reg.request()))?;
        let subtitle = sidecars.subtitle.clone().map(subtitle_reader);
        // Each open assigns a fresh native ID to the same single sidecar.
        // Keep its session ID stable, including while subtitles are disabled.
        let external = subtitle
            .as_ref()
            .map(|text| backend(runtime.add_external_subtitle(text.uri())).map(|track| track.id))
            .transpose()?;
        // Both kinds of track command replace the generation. Apply them
        // before seeking so track transitions cannot reset the restored clock.
        let target = &update.request.target;
        let track = |id: &str| id.parse::<i64>().map_err(|_| MediaError::InvalidInput);
        if let Some(id) = &target.audio_track {
            backend(runtime.select_audio_track(Some(track(id)?)))?;
        }
        let selected = match target.subtitle_track.as_deref() {
            Some(SIDECAR) => Some(external.ok_or(MediaError::InvalidInput)?),
            Some(id) => Some(track(id)?),
            None if update.subtitle_disabled => None,
            None => external,
        };
        if selected.is_some() || update.subtitle_disabled {
            backend(runtime.select_subtitle_track(selected))?;
        }
        let available = runtime.tracks();
        let dolby_vision_profile = available
            .iter()
            .find(|t| t.kind == erika::core::TrackKind::Video)
            .and_then(|t| t.dolby_vision_profile);
        let tracks = available
            .into_iter()
            .filter_map(|t| {
                let kind = match t.kind {
                    erika::core::TrackKind::Audio => TrackKind::Audio,
                    erika::core::TrackKind::Subtitle => TrackKind::Subtitle,
                    _ => return None,
                };
                Some(TrackInfo {
                    id: public_track_id(kind, t.id, external),
                    kind,
                    label: t
                        .title
                        .or(t.language)
                        .filter(|s| {
                            !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control)
                        })
                        .unwrap_or_else(|| t.id.to_string()),
                })
            })
            .collect();
        let capabilities = BackendCapabilities {
            tracks,
            ..source.capabilities.clone()
        };
        if let Some(us) = resume_position(&update.request.target, observed) {
            backend(runtime.seek(Duration::from_micros(us)))?;
        }
        Ok(Self {
            runtime,
            external_subtitle: external,
            generation: update.request.generation,
            capabilities,
            size: (screen.width, screen.height, screen.scale),
            dolby_vision_profile,
            rendered: 0,
            first_report_position_us: None,
            #[cfg(all(target_os = "macos", feature = "desktop-probes"))]
            initial_buffering_events: None,
            pip_size: source.pip_size,
            pip_frames: 0,
            detached: false,
            next_capture: Instant::now(),
            applied_intent: None,
            missing_seek: update.request.target.seek_us.is_some(),
            #[cfg(all(test, target_os = "macos"))]
            open_id: {
                use std::sync::atomic::{AtomicUsize, Ordering};
                static NEXT: AtomicUsize = AtomicUsize::new(1);
                NEXT.fetch_add(1, Ordering::Relaxed)
            },
            _registration: reg,
            _subtitle: subtitle,
        })
    }

    fn apply(&mut self, session: &MediaSession, req: &BackendRequest) -> MediaResult<()> {
        if self.applied_intent.is_none() {
            report(
                session,
                req,
                BackendEvent::Opened {
                    capabilities: self.capabilities.clone(),
                },
            )?;
            // Defaults and external tracks can differ from the requested IDs.
            // Publish only the selection confirmed by this generation's presenter.
            let selected = self.runtime.track_selection();
            report(
                session,
                req,
                BackendEvent::TracksSelected {
                    audio: selected.audio.map(|id| id.to_string()),
                    subtitle: selected
                        .subtitle
                        .map(|id| public_track_id(TrackKind::Subtitle, id, self.external_subtitle)),
                },
            )?;
        }
        let desired = &req.target;
        backend(self.runtime.set_playback_rate(desired.rate))?;
        // A fresh renderer is already parked in Ready. Only a playing or
        // pending Play accepts Pause. A rate change can repeat either intent.
        if desired.intent == PlaybackIntent::Playing {
            // The new decoder can block on remote preroll. Keep the seek
            // parked until presentation or confirmed video EOF so the
            // clock cannot outrun the target picture.
            if self.missing_seek && self.rendered == 0 {
                self.applied_intent = Some(PlaybackIntent::Paused);
                return Ok(());
            }
            if !self.runtime.is_playing() {
                backend(self.runtime.play())?;
            }
        } else if self.applied_intent == Some(PlaybackIntent::Playing) {
            backend(self.runtime.pause())?;
        }
        self.applied_intent = Some(desired.intent);
        Ok(())
    }

    fn tick(
        &mut self,
        session: &MediaSession,
        req: &BackendRequest,
        screen: Display,
        start: Instant,
        layer: &Layer,
        output: Option<&pip::Sink>,
    ) -> MediaResult<Observations> {
        let size = (screen.width, screen.height, screen.scale);
        if output.is_some() && !self.detached {
            // Never wait on nextDrawable for an offscreen/background layer.
            backend(self.runtime.detach_surface())?;
            self.detached = true;
        } else if output.is_none() && self.detached {
            attach_layer(&mut self.runtime, layer, size)?;
            self.detached = false;
            self.size = size;
        } else if !self.detached && size != self.size {
            backend(self.runtime.resize_surface(size.0, size.1, size.2))?;
            self.size = size;
        }
        self.runtime
            .set_output_headroom(screen.headroom, screen.headroom > 0.);
        let stats = backend(
            self.runtime
                .render_tick_at(start.elapsed().as_secs_f64(), screen.target),
        )?;
        if let Some(sink) = output {
            let now = Instant::now();
            if now >= self.next_capture {
                self.next_capture = now + Duration::from_millis(66);
                if sink.push(&mut self.runtime, self.pip_size)? {
                    self.pip_frames += 1;
                }
            }
        }
        let state = self.runtime.runtime_snapshot();
        let mut position_us = state.media_time.as_micros() as u64;
        if let Some(end) = self.capabilities.duration_us {
            position_us = position_us.min(end);
        }
        let presented = stats.rendered_video_frames + self.pip_frames;
        let preview_eof = self.missing_seek && self.runtime.player().seek_preview_reached_eof();
        if presented > self.rendered || preview_eof {
            if self.missing_seek && session.snapshot().phase == MediaPhase::Seeking {
                report(session, req, BackendEvent::Seeked { position_us })?;
                self.missing_seek = false;
            }
            if presented > self.rendered {
                report(session, req, BackendEvent::Presented { position_us })?;
                self.first_report_position_us.get_or_insert(position_us);
                self.rendered = presented;
            }
            if req.target.intent == PlaybackIntent::Playing
                && self.applied_intent == Some(PlaybackIntent::Paused)
            {
                backend(self.runtime.play())?;
                self.applied_intent = Some(PlaybackIntent::Playing);
            }
        }
        let phase = if self.runtime.is_playing() {
            MediaPhase::Playing
        } else if self
            .capabilities
            .duration_us
            .is_some_and(|end| position_us >= end)
        {
            MediaPhase::Ended
        } else {
            MediaPhase::Paused
        };
        report(
            session,
            req,
            BackendEvent::Playback {
                phase,
                position_us,
                rate: req.target.rate,
            },
        )?;
        #[cfg(all(test, target_os = "macos"))]
        let layout = self.runtime.danmaku_frame_layout(state.media_time);
        // Snapshot on the renderer thread. A watch receiver can skip the first
        // picture or an entire stall, so polling the latest phase loses events.
        #[cfg(all(target_os = "macos", feature = "desktop-probes"))]
        let stalls = if state.presented_pictures == 0 {
            0
        } else {
            let n = self.runtime.player().timing_counters().buffering_json()["events"]
                .as_u64()
                .expect("decoder buffering counter");
            n.checked_sub(*self.initial_buffering_events.get_or_insert(n))
                .expect("same playback generation")
        };
        Ok(Observations {
            dolby_vision_profile: self.dolby_vision_profile,
            hdr_input_frames: state.renderer.hdr_source_frames,
            sdr_tonemap_frames: state.renderer.sdr_tonemap_frames,
            hardware_frames: state.renderer.hardware_video_frames,
            software_frames: state.renderer.software_video_frames,
            extended_linear_frames: state.output.extended_linear_frames,
            output_channels: self
                .runtime
                .player()
                .config()
                .playback
                .audio_output
                .channels,
            generation: req.generation,
            frames: self.rendered,
            first_report_position_us: self.first_report_position_us,
            first_picture_us: self
                .runtime
                .first_presented_pts()
                .map(|t| t.as_micros() as u64),
            audio_read: state.audio_output_read_frames,
            audio_queued: state.audio_output_queued_frames as u64,
            danmaku_frames: stats.danmaku_frames,
            subtitle_frames: stats.decoded_subtitle_frames,
            #[cfg(all(target_os = "macos", feature = "desktop-probes"))]
            timing: PlaybackTiming {
                danmaku_passes: state.renderer.danmaku_passes,
                danmaku_vertices: state.renderer.last_danmaku_vertex_count,
                placed_comments: state.current_danmaku_placed_items,
                pictures: state.presented_pictures,
                picture_pts: state.playing_picture_pts,
                gpu: state.renderer.last_gpu_duration,
                received: stats.decoded_video_frames,
                drift: state
                    .playing_picture_pts
                    .zip(state.audio_output_time)
                    .map(|(v, a)| v.abs_diff(a)),
                starved: state.audio_output_underflow_frames,
                ended: phase == MediaPhase::Ended,
                stalls,
            },
            #[cfg(all(test, target_os = "macos"))]
            overlays: tests::Overlays {
                #[cfg(feature = "desktop-probes")]
                comments: cadence::Visible::measure(
                    layout.as_ref(),
                    state.current_danmaku_placed_items,
                ),
                pip_frames: self.pip_frames,
                output_channels: self
                    .runtime
                    .player()
                    .config()
                    .playback
                    .audio_output
                    .channels,
                gain: tests::gain(&mut self.runtime),
                open_id: self.open_id,
                marker: layout.and_then(|layout| layout.items.first()?.text.chars().next()),
                tracks: self.runtime.danmaku_tracks().len(),
                subtitle: !self.runtime.subtitle_text_now().is_empty(),
                sidecar: self
                    .runtime
                    .subtitle_text_now()
                    .iter()
                    .any(|cue| cue.text.trim() == "Sidecar"),
                selected: self.runtime.track_selection().subtitle,
            },
            position_us,
        })
    }

    fn close(mut self) -> [MediaResult<()>; 2] {
        self._registration.cancel();
        let closed = backend(self.runtime.close());
        let detached = if self.detached {
            Ok(())
        } else {
            backend(self.runtime.detach_surface())
        };
        [closed, detached]
    }
}

// At most one playback failure and two independent disposal failures.
// Cancellation of playback must never mask a failure during disposal.
fn renderer_result(playback: MediaResult<()>, cleanup: [MediaResult<()>; 2]) -> MediaCloseResult {
    let mut failures = playback
        .err()
        .filter(|e| {
            !matches!(
                e,
                MediaError::Stale | MediaError::Closed | MediaError::Cancelled
            )
        })
        .into_iter()
        .chain(cleanup.into_iter().filter_map(Result::err));
    MediaCloseResult {
        first_error: failures.next(),
        cleanup_errors: failures.collect(),
        omitted_cleanup_errors: 0,
    }
}

struct PumpInputs {
    updates: watch::Receiver<Option<Update>>,
    frames: watch::Receiver<Option<Display>>,
    stats: watch::Sender<Observations>,
    comments: watch::Receiver<Option<Arc<String>>>,
    audio: mpsc::Receiver<SetAudio>,
    pip: watch::Receiver<Option<Arc<pip::Sink>>>,
}

fn pump(
    session: &Arc<MediaSession>,
    layer: Arc<Layer>,
    inputs: PumpInputs,
    sidecars: Sidecars,
    config: PresenterConfig,
) -> MediaResult<MediaCloseResult> {
    let PumpInputs {
        mut updates,
        mut frames,
        stats,
        mut comments,
        mut audio,
        mut pip,
    } = inputs;
    // The PCM queue normally holds 250 ms. Service it before it drains
    // even when a display notification is late. Never replay missed ticks.
    const AUDIO_INTERVAL: Duration = Duration::from_millis(80);
    enum Wake {
        ServiceAudio,
        Refresh,
        Comments,
        Audio(SetAudio),
    }
    let mut renderer: Option<Renderer> = None;
    let mut source_format = None;
    // A pane can configure audio before mounting its layer. Keep that actual
    // presenter for the first open, without probing media or starting output.
    let mut pending = None;
    let mut settings: Option<Audio> = None;
    let new_runtime = || backend(PresenterRuntime::new(config.clone()));
    let start = Instant::now();
    let mut applied = None;
    let mut output: Option<Arc<pip::Sink>> = None;
    let mut deadline = start;
    let result = loop {
        let foreground_audio = renderer
            .as_ref()
            .is_some_and(|active| active.runtime.foreground_audio_running());
        let wake = Handle::current().block_on(async {
            tokio::select! {
                biased;
                change = updates.changed() => change.ok().map(|_| Wake::Refresh),
                command = audio.recv() => command.map(Wake::Audio),
                change = comments.changed(), if renderer.is_some() => change.ok().map(|_| Wake::Comments),
                change = pip.changed() => change.ok().map(|_| Wake::Refresh),
                frame = frames.changed(), if output.is_none() => frame.ok().map(|_| Wake::Refresh),
                _ = tokio::time::sleep_until(deadline.into()), if output.is_some() || foreground_audio =>
                    Some(if output.is_some() {Wake::Refresh} else {Wake::ServiceAudio}),
            }
        });
        let comments_changed = match wake {
            None => break Ok(()),
            Some(Wake::ServiceAudio) => {
                let state = session.snapshot();
                // A source read advances the state sequence, but not the last
                // backend request. Never hold a watch borrow while pumping.
                let request = updates.borrow().as_ref().map(|u| u.request.sequence);
                if let Some(active) = renderer.as_mut()
                    && active.generation == state.generation
                    && applied == request
                    && state.phase == MediaPhase::Playing
                    && state.desired.intent == PlaybackIntent::Playing
                    && !updates.has_changed().unwrap_or(true)
                {
                    autoreleasepool(|_| active.runtime.service_foreground_audio());
                }
                deadline = Instant::now() + AUDIO_INTERVAL;
                continue;
            }
            Some(Wake::Audio(command)) => {
                if matches!(
                    session.snapshot().phase,
                    MediaPhase::Closing | MediaPhase::Closed
                ) {
                    break Ok(());
                }
                let runtime = match renderer.as_mut() {
                    Some(active) => &mut active.runtime,
                    None => match &mut pending {
                        Some(runtime) => runtime,
                        None => pending.insert(new_runtime()?),
                    },
                };
                command.settings.apply(runtime);
                settings = Some(command.settings);
                #[cfg(all(test, target_os = "macos"))]
                {
                    assert_eq!(runtime.muted(), command.settings.muted);
                    assert_eq!(runtime.volume(), command.settings.volume as f32 as f64);
                    assert_eq!(
                        tests::gain(runtime),
                        if runtime.muted() {
                            0.0
                        } else {
                            runtime.volume() as f32
                        }
                    );
                }
                let _ = command.applied.send(());
                continue;
            }
            Some(Wake::Refresh) => false,
            Some(Wake::Comments) => true,
        };
        let enabled = pip.borrow_and_update().clone();
        if enabled.is_none()
            && let Some(sink) = output.take()
        {
            sink.flush();
        }
        output = enabled;
        // Advance from now, never run a backlog of missed background ticks.
        deadline = Instant::now()
            + if output.is_some() {
                Duration::from_millis(33)
            } else {
                AUDIO_INTERVAL
            };
        let Some(update) = updates.borrow_and_update().clone() else {
            continue;
        };
        let req = &update.request;
        if req.target.intent == PlaybackIntent::Closed {
            break Ok(());
        }
        let frame = match (*frames.borrow_and_update(), output.is_some()) {
            (Some(frame), false) => frame,
            (_, true) => Display {
                headroom: 0.,
                width: 640,
                height: 360,
                scale: 1.,
                target: Instant::now(),
            },
            (None, false) => continue,
        };
        let reopen = renderer
            .as_ref()
            .is_none_or(|r| r.generation != req.generation);
        // Disposal belongs to the owner, even when a newer command or Close
        // superseded the request while the previous renderer was draining.
        if reopen && let Some(previous) = renderer.take() {
            if let Some(sink) = &output {
                sink.flush();
            }
            let result = renderer_result(Ok(()), previous.close());
            if result.first_error.is_some() {
                return Ok(result);
            }
        }
        #[cfg(all(test, target_os = "macos"))]
        let mut frame_object = None;
        // The blocking worker has no AppKit/UIKit event loop. Release
        // temporary Metal and PiP objects before waiting for another frame.
        let step = autoreleasepool(|_| {
            if reopen {
                let mut runtime = match pending.take() {
                    Some(runtime) => runtime,
                    None => new_runtime()?,
                };
                if let Some(settings) = settings {
                    settings.apply(&mut runtime);
                }
                let snapshot = session.snapshot();
                if snapshot.generation != req.generation {
                    return Err(MediaError::Stale);
                }
                renderer = Some(Renderer::open(
                    &layer,
                    frame,
                    &update,
                    snapshot.observed_position_us,
                    &sidecars,
                    runtime,
                    &mut source_format,
                )?);
            }
            let active = renderer.as_mut().ok_or(MediaError::Worker)?;
            if reopen || comments_changed || comments.has_changed().unwrap_or(false) {
                // Never hold a watch borrow across parsing or renderer work.
                let xml = comments.borrow_and_update().clone();
                let timeline = xml
                    .as_ref()
                    .and_then(|s| erika::danmaku::DanmakuTimeline::parse_auto(s).ok());
                if comments.has_changed().unwrap_or(true) {
                    return Ok(());
                }
                // Malformed optional input must not take down playback.
                match timeline {
                    Some(timeline) => active.runtime.set_danmaku_timeline(timeline),
                    None => active.runtime.clear_danmaku(),
                }
            }
            if applied != Some(req.sequence) {
                active.apply(session, req)?;
                applied = Some(req.sequence);
            }
            let snap = session.snapshot();
            if snap.generation != req.generation || updates.has_changed().unwrap_or(true) {
                return Err(MediaError::Stale);
            }
            #[cfg(all(test, target_os = "macos"))]
            if reopen {
                let object = objc2::runtime::NSObject::new();
                frame_object = Some(objc2::rc::Weak::from_retained(&object));
                let _ = Retained::autorelease_ptr(object);
            }
            stats.send_replace(active.tick(
                session,
                req,
                frame,
                start,
                &layer,
                output.as_deref(),
            )?);
            Ok(())
        });
        #[cfg(all(test, target_os = "macos"))]
        if let Some(object) = frame_object {
            assert!(object.load().is_none(), "frame object escaped its tick");
        }
        if let Err(error) = step {
            let now = session.snapshot();
            if now.phase == MediaPhase::Closing {
                break Ok(());
            }
            if now.generation != req.generation
                || error == MediaError::Stale
                || updates.has_changed().unwrap_or(true)
            {
                continue;
            }
            break Err(error);
        }
    };
    if let Some(sink) = output {
        sink.flush();
    }
    let cleanup = renderer.map_or([Ok(()), Ok(())], Renderer::close);
    Ok(renderer_result(result, cleanup))
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;
    use tokio::time::{sleep, timeout};

    #[derive(Clone, Copy, Debug, Default)]
    pub(super) struct Overlays {
        #[cfg(feature = "desktop-probes")]
        pub comments: super::cadence::Visible,
        pub pip_frames: u64,
        pub output_channels: u32,
        pub gain: f32,
        pub open_id: usize,
        pub marker: Option<char>,
        pub tracks: usize,
        pub subtitle: bool,
        pub sidecar: bool,
        pub selected: Option<i64>,
    }

    fn xml(marker: char) -> Option<String> {
        Some(format!(
            r#"<i><d p="0.1,1,25,16777215,0,0,0,101">{marker}</d><d p="6.1,1,25,16777215,0,0,0,102">{marker}</d></i>"#
        ))
    }

    async fn wait(player: &Player, ready: impl Fn(Observations) -> bool) -> Observations {
        let start = Instant::now();
        loop {
            let sample = player.observations();
            if sample.frames > 0 && ready(sample) {
                println!("{sample:?}");
                return sample;
            }
            assert!(
                start.elapsed() < Duration::from_secs(8),
                "timeout: {sample:?}"
            );
            player.draw(640, 360, 1., 1. / 60.).unwrap();
            sleep(Duration::from_millis(12)).await;
        }
    }

    #[test]
    #[ignore = "requires Metal"]
    fn renderer_retains_attached_layer_and_releases_failed_attach() {
        autoreleasepool(|_| {
            let mut runtime = PresenterRuntime::new(PresenterConfig::default()).unwrap();
            let attach = |runtime: &mut PresenterRuntime| {
                let owner = Layer::create();
                let sibling = retain_layer(&owner);
                let weak = objc2::rc::Weak::from_retained(&sibling);
                let result = attach_layer(runtime, &owner, (320, 180, 1.0));
                (weak, result)
            };

            let (layer, result) = attach(&mut runtime);
            result.unwrap();
            assert!(layer.load().is_some());
            runtime.resize_surface(640, 360, 1.0).unwrap();
            let size = layer.load().unwrap().drawableSize();
            assert_eq!((size.width, size.height), (640.0, 360.0));
            runtime.detach_surface().unwrap();
            CATransaction::flush();
            assert!(layer.load().is_none());

            runtime.close().unwrap();
            let (rejected, result) = attach(&mut runtime);
            assert_eq!(result, Err(MediaError::Backend));
            CATransaction::flush();
            assert!(rejected.load().is_none());
        });
    }

    #[test]
    fn renderer_failures_survive_drain() {
        for (playback, first, count) in [
            (Err(MediaError::Worker), MediaError::Worker, 2),
            (Err(MediaError::Cancelled), MediaError::Backend, 1),
            (Ok(()), MediaError::Backend, 1),
        ] {
            let result = renderer_result(
                playback,
                [Err(MediaError::Backend), Err(MediaError::Backend)],
            );
            assert_eq!(result.first_error, Some(first));
            assert_eq!(result.cleanup_errors, vec![MediaError::Backend; count]);
            assert_eq!(result.omitted_cleanup_errors, 0);
        }
    }

    #[tokio::test]
    async fn replacement_cleanup_reaches_an_already_closing_session() {
        let source = LocalFileSource::open(std::env::current_exe().unwrap()).unwrap();
        let session = MediaSession::open(Arc::new(source)).unwrap();
        let _backend = session.attach_backend().unwrap();
        session
            .command(MediaCommand::SelectTrack {
                kind: TrackKind::Subtitle,
                id: None,
            })
            .unwrap();
        session.command(MediaCommand::Close).unwrap();
        assert_eq!(session.snapshot().phase, MediaPhase::Closing);
        let result = renderer_result(Ok(()), [Err(MediaError::Backend), Err(MediaError::Backend)]);
        let close = session.command(MediaCommand::Close).unwrap();
        report(&session, &close, BackendEvent::Closed { result }).unwrap();
        let retained = timeout(Duration::from_secs(5), session.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained.first_error, Some(MediaError::Backend));
        assert_eq!(retained.cleanup_errors, vec![MediaError::Backend]);
        assert_eq!(session.snapshot().budget, Default::default());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal and WEFT_AUDIO_FIXTURES"]
    async fn repeated_five_second_seeks_keep_the_last_picture_and_audio_intent() {
        let path = std::path::PathBuf::from(std::env::var_os("WEFT_AUDIO_FIXTURES").unwrap())
            .join("e1.mp4");
        let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
        let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
        player.set_audio(true, 1.).await.unwrap();
        session.command(MediaCommand::Play).unwrap();
        wait(&player, |s| s.frames > 0).await;
        let format = session.snapshot().capabilities.unwrap();
        for pair in [[5, 10], [5, 0], [5, 10]] {
            let mut last = 0;
            for position in pair {
                last = session
                    .command(MediaCommand::Seek {
                        position_us: position * 1_000_000,
                    })
                    .unwrap()
                    .generation;
                player.draw(640, 360, 1., 1. / 60.).unwrap();
                tokio::time::sleep(Duration::from_millis(35)).await;
            }
            let target = pair[1] * 1_000_000;
            let observed = wait(&player, |s| {
                s.generation == last
                    && s.frames > 0
                    && session.snapshot().phase == MediaPhase::Playing
            })
            .await;
            assert!(observed.first_report_position_us.unwrap().abs_diff(target) < 100_000);
            assert_eq!(session.snapshot().capabilities.as_ref(), Some(&format));
        }
        assert_eq!(player.close().await.unwrap(), MediaCloseResult::default());
        assert_eq!(session.snapshot().budget, Default::default());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal and WEFT_AUDIO_FIXTURES"]
    async fn paused_seek_preserves_intent_and_speed() {
        let path = std::path::PathBuf::from(std::env::var_os("WEFT_AUDIO_FIXTURES").unwrap())
            .join("e1.mp4");
        let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
        let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
        player.set_audio(true, 1.).await.unwrap();
        session.command(MediaCommand::Play).unwrap();
        let playing = wait(&player, |s| s.position_us > 300_000).await;
        assert!(playing.first_report_position_us.unwrap() < 100_000);
        session.command(MediaCommand::Pause).unwrap();
        wait(&player, |_| session.snapshot().phase == MediaPhase::Paused).await;
        session
            .command(MediaCommand::Seek {
                position_us: 9_000_000,
            })
            .unwrap();
        let seek = session
            .command(MediaCommand::Seek {
                position_us: 700_000,
            })
            .unwrap();
        session.command(MediaCommand::SetRate { rate: 2. }).unwrap();
        let paused = wait(&player, |s| {
            s.generation == seek.generation
                && s.position_us.abs_diff(700_000) < 100_000
                && session.snapshot().phase == MediaPhase::Paused
        })
        .await;
        assert!(paused.first_report_position_us.unwrap().abs_diff(700_000) < 100_000);
        session.command(MediaCommand::Play).unwrap();
        wait(&player, |s| s.position_us > 900_000).await;
        session.command(MediaCommand::SetRate { rate: 1. }).unwrap();
        let resumed = wait(&player, |s| {
            s.position_us > 1_300_000 && session.snapshot().observed_rate == Some(1.)
        })
        .await;
        assert_eq!(resumed.generation, seek.generation);
        assert_eq!(
            resumed.first_report_position_us,
            paused.first_report_position_us
        );
        assert_eq!(player.close().await.unwrap(), MediaCloseResult::default());
        assert_eq!(session.snapshot().budget, Default::default());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal and WEFT_AUDIO_FIXTURES"]
    async fn seek_after_last_picture_respects_play_and_pause() {
        const TARGET: u64 = 11_990_000;
        let fixtures = std::path::PathBuf::from(std::env::var_os("WEFT_AUDIO_FIXTURES").unwrap());
        for (name, pause) in [("e1.mp4", false), ("e2.mp4", true)] {
            let source = LocalFileSource::open(fixtures.join(name)).unwrap();
            let session = MediaSession::open(Arc::new(source)).unwrap();
            let player =
                Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
            player.set_audio(true, 1.).await.unwrap();
            session.command(MediaCommand::Play).unwrap();
            wait(&player, |s| s.position_us > 300_000).await;
            if pause {
                session.command(MediaCommand::Pause).unwrap();
                wait(&player, |_| session.snapshot().phase == MediaPhase::Paused).await;
            }
            // The last picture in these 12 s, 30 fps clips precedes TARGET.
            // Unlike wait(), this loop must never require a presented frame.
            let seek = session
                .command(MediaCommand::Seek {
                    position_us: TARGET,
                })
                .unwrap();
            let start = Instant::now();
            let mut paused_samples = 0;
            loop {
                player.draw(640, 360, 1., 1. / 60.).unwrap();
                sleep(Duration::from_millis(12)).await;
                let sample = player.observations();
                let state = session.snapshot();
                assert!(
                    start.elapsed() < Duration::from_secs(8),
                    "{name} {:?}: {sample:?}",
                    state.phase
                );
                if sample.generation != seek.generation {
                    continue;
                }
                assert_eq!(state.generation, seek.generation);
                assert_eq!(state.presented_reports, 0);
                assert_eq!(sample.frames, 0);
                assert_eq!(sample.first_report_position_us, None);
                assert_eq!(sample.first_picture_us, None);
                if pause && paused_samples < 10 {
                    if state.phase == MediaPhase::Seeking {
                        continue;
                    }
                    assert_eq!(state.phase, MediaPhase::Paused);
                    assert_eq!(state.observed_position_us, Some(TARGET));
                    assert_eq!((sample.audio_read, sample.audio_queued), (0, 0));
                    paused_samples += 1;
                    if paused_samples == 10 {
                        session.command(MediaCommand::Play).unwrap();
                    }
                } else if state.phase == MediaPhase::Ended {
                    assert_eq!(state.observed_position_us, Some(12_000_000));
                    // The remaining PCM is shorter than normal startup buffering.
                    // Require consumption by the output, not just a queued tail.
                    if sample.audio_read > 0 {
                        println!("{name} tail: {sample:?}");
                        break;
                    }
                }
            }
            assert_eq!(player.close().await.unwrap(), MediaCloseResult::default());
            assert_eq!(session.snapshot().budget, Default::default());
        }
    }

    // Run with WEFT_SILENT_FIXTURE pointing to a silent 12s video with one
    // optional text subtitle spanning 0.5s to 11.5s. The layer stays offscreen.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal and WEFT_SILENT_FIXTURE"]
    async fn switch_overlays_and_drain() {
        let path = std::env::var_os("WEFT_SILENT_FIXTURE").unwrap();
        assert!(erika::ffmpeg::probe_path(&path).unwrap().audio.is_empty());
        let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
        let player = Player::attach(
            session.clone(),
            640,
            360,
            1.,
            Sidecars {
                comments_xml: xml('A'),
                ..Default::default()
            },
        )
        .unwrap();
        session.command(MediaCommand::Play).unwrap();
        let first = wait(&player, |s| s.overlays.marker == Some('A')).await;
        assert_eq!(
            player.set_comments(Some("x".repeat((8 << 20) + 1))),
            Err(MediaError::InvalidInput)
        );
        player.set_comments(xml('B')).unwrap();
        let second = wait(&player, |s| s.overlays.marker == Some('B')).await;
        player.set_comments(None).unwrap();
        let cleared = wait(&player, |s| {
            s.overlays.tracks == 0 && s.overlays.marker.is_none()
        })
        .await;
        for sample in [second, cleared] {
            assert_eq!(sample.generation, first.generation);
            assert_eq!(sample.overlays.open_id, first.overlays.open_id);
        }
        let id = session
            .snapshot()
            .capabilities
            .unwrap()
            .tracks
            .into_iter()
            .find(|t| t.kind == TrackKind::Subtitle)
            .unwrap()
            .id;
        let select = |id| {
            session
                .command(MediaCommand::SelectTrack {
                    kind: TrackKind::Subtitle,
                    id,
                })
                .unwrap()
                .generation
        };
        let on = select(Some(id));
        wait(&player, |s| s.generation == on && s.overlays.subtitle).await;
        player.set_comments(xml('C')).unwrap();
        wait(&player, |s| {
            s.overlays.marker == Some('C') && s.overlays.subtitle
        })
        .await;
        let seek = session
            .command(MediaCommand::Seek {
                position_us: 6_000_000,
            })
            .unwrap();
        player.set_comments(xml('D')).unwrap();
        player.set_comments(xml('E')).unwrap();
        wait(&player, |s| {
            s.generation == seek.generation
                && s.position_us >= 6_000_000
                && s.overlays.marker == Some('E')
        })
        .await;
        let off = select(None);
        let resumed = wait(&player, |s| s.generation == off).await;
        assert!(
            (6_000_000..7_000_000).contains(&resumed.position_us),
            "{resumed:?}"
        );
        wait(&player, |s| {
            s.generation == off
                && s.position_us >= 6_000_000
                && s.overlays.selected.is_none()
                && !s.overlays.subtitle
                && s.overlays.marker == Some('E')
        })
        .await;
        let result = timeout(Duration::from_secs(5), player.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, Default::default());
        assert_eq!(session.snapshot().budget, Default::default());
        assert_eq!(player.set_comments(None), Err(MediaError::Closed));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal and WEFT_AV_FIXTURES"]
    async fn reports_default_and_changed_tracks_while_paused() {
        let path = std::path::PathBuf::from(std::env::var_os("WEFT_AV_FIXTURES").unwrap())
            .join("multi-ass.mkv");
        let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
        let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
        player.set_audio(true, 1.).await.unwrap();
        session.command(MediaCommand::Play).unwrap();
        wait(&player, |s| s.position_us > 300_000).await;
        session.command(MediaCommand::Pause).unwrap();
        wait(&player, |_| session.snapshot().phase == MediaPhase::Paused).await;
        let initial = session.snapshot();
        let tracks = &initial.capabilities.as_ref().unwrap().tracks;
        let audio: Vec<_> = tracks
            .iter()
            .filter(|t| t.kind == TrackKind::Audio)
            .map(|t| t.id.clone())
            .collect();
        let text = tracks
            .iter()
            .find(|t| t.kind == TrackKind::Subtitle)
            .unwrap();
        assert_eq!(audio.len(), 2);
        assert_eq!(initial.observed_audio_track.as_ref(), Some(&audio[0]));
        for (kind, id) in [
            (TrackKind::Audio, Some(audio[1].clone())),
            (TrackKind::Subtitle, None),
            (TrackKind::Audio, Some(audio[0].clone())),
            (TrackKind::Subtitle, Some(text.id.clone())),
        ] {
            let before = session.snapshot();
            let mut audio = before.observed_audio_track.clone();
            let mut subtitle = before.observed_subtitle_track.clone();
            match kind {
                TrackKind::Audio => audio = id.clone(),
                TrackKind::Subtitle => subtitle = id.clone(),
            }
            let req = session
                .command(MediaCommand::SelectTrack { kind, id })
                .unwrap();
            wait(&player, |s| s.generation == req.generation).await;
            let after = session.snapshot();
            assert_eq!(after.generation, before.generation + 1);
            assert_eq!(after.phase, MediaPhase::Paused);
            assert_eq!(after.observed_audio_track, audio);
            assert_eq!(after.observed_subtitle_track, subtitle);
        }
        assert_eq!(player.close().await.unwrap(), Default::default());
        assert_eq!(session.snapshot().budget, Default::default());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal and WEFT_SILENT_FIXTURE"]
    async fn disable_default_sidecar_without_prior_selection() {
        let path = std::env::var_os("WEFT_SILENT_FIXTURE").unwrap();
        let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
        let player = Player::attach(
            session.clone(),
            640,
            360,
            1.,
            Sidecars {
                subtitle: Some(Arc::new(
                    b"1\n00:00:00,500 --> 00:00:11,500\nSidecar\n\n".to_vec(),
                )),
                ..Default::default()
            },
        )
        .unwrap();
        session.command(MediaCommand::Play).unwrap();
        let seek = session
            .command(MediaCommand::Seek {
                position_us: 6_000_000,
            })
            .unwrap();
        let visible = wait(&player, |s| {
            s.generation == seek.generation && s.overlays.sidecar
        })
        .await;
        assert!(visible.overlays.selected.is_some());
        assert_eq!(
            session.snapshot().observed_subtitle_track.as_deref(),
            Some(SIDECAR)
        );
        let change = |kind, id| {
            session
                .command(MediaCommand::SelectTrack { kind, id })
                .unwrap()
                .generation
        };
        let disabled = change(TrackKind::Subtitle, None);
        let hidden = wait(&player, |s| s.generation == disabled).await;
        assert!(!hidden.overlays.subtitle && hidden.overlays.selected.is_none());
        assert_eq!(session.snapshot().observed_subtitle_track, None);
        assert!(
            (6_000_000..7_000_000).contains(&hidden.position_us),
            "{hidden:?}"
        );
        let audio = change(TrackKind::Audio, None);
        let resumed = wait(&player, |s| s.generation == audio).await;
        assert!(!resumed.overlays.subtitle && resumed.overlays.selected.is_none());
        assert!(
            (6_000_000..7_000_000).contains(&resumed.position_us),
            "{resumed:?}"
        );
        let enabled = change(TrackKind::Subtitle, Some("sidecar".into()));
        wait(&player, |s| {
            s.generation == enabled && s.overlays.sidecar && s.overlays.selected.is_some()
        })
        .await;
        assert_eq!(
            session.snapshot().observed_subtitle_track.as_deref(),
            Some(SIDECAR)
        );
        assert_eq!(
            timeout(Duration::from_secs(5), player.close())
                .await
                .unwrap()
                .unwrap(),
            Default::default()
        );
        assert_eq!(session.snapshot().budget, Default::default());
    }

    pub(super) fn gain(runtime: &mut PresenterRuntime) -> f32 {
        runtime.diagnostics_snapshot()["audio"]["volume"]
            .as_f64()
            .unwrap() as f32
    }

    // Decode real PCM without attaching an audio device. Exercise the same
    // per-buffer gain function as CoreAudio using the presenter's output target.
    fn verify_pcm(name: &str, from: f32, target: f32) {
        use erika::playback::VideoPlaybackEngine;
        let path =
            std::path::PathBuf::from(std::env::var_os("WEFT_AUDIO_FIXTURES").unwrap()).join(name);
        let request = erika::MediaRequest::new(path.to_str().unwrap());
        let mut engine = VideoPlaybackEngine::open(&request, Default::default()).unwrap();
        // Drive both decoders: the demuxer can stop for video backpressure
        // before the first AAC packet has produced a non-silent frame.
        engine.play().unwrap();
        let start = Instant::now();
        let mut frame = loop {
            let _ = engine.tick().unwrap();
            if let Some(audio) = engine.tick_audio().unwrap()
                && audio.frame.samples.iter().any(|v| v.abs() > 0.0001)
            {
                break audio.frame;
            }
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(2));
        };
        assert!(frame.frames > 1 && frame.samples.iter().any(|v| v.abs() > 0.0001));
        let original = frame.samples.clone();
        let channels = frame.format.channels as usize;
        let reached = erika::audio::apply_volume_ramp(
            &mut frame.samples,
            channels,
            from,
            target,
            frame.frames,
        );
        assert_eq!(reached, target);
        for (i, (&sample, input)) in frame.samples.iter().zip(original).enumerate() {
            let progress = (i / channels + 1) as f32 / frame.frames as f32;
            assert!((sample - input * (from + (target - from) * progress)).abs() < 1e-6);
        }
        println!(
            "{name}: {} PCM frames, gain {from} -> {target}",
            frame.frames
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Metal, WEFT_SILENT_FIXTURE and WEFT_AUDIO_FIXTURES"]
    async fn independent_audio_before_draw_and_after_seek() {
        let path = std::env::var_os("WEFT_SILENT_FIXTURE").unwrap();
        assert!(erika::ffmpeg::probe_path(&path).unwrap().audio.is_empty());
        let pane = |channels| {
            let session =
                MediaSession::open(Arc::new(LocalFileSource::open(&path).unwrap())).unwrap();
            Player::attach_with_output_channels(
                session,
                640,
                360,
                1.,
                Sidecars::default(),
                channels,
            )
            .unwrap()
        };
        let (a, b) = (pane(6), pane(8));
        for invalid in [-0.01, 1.01, f64::NAN, f64::INFINITY] {
            assert_eq!(
                a.set_audio(true, invalid).await,
                Err(MediaError::InvalidInput)
            );
        }
        timeout(Duration::from_secs(5), async {
            tokio::try_join!(a.set_audio(true, 1.), b.set_audio(false, 0.25))
        })
        .await
        .unwrap()
        .unwrap();
        for player in [&a, &b] {
            assert_eq!(player.observations().frames, 0);
            player.session.command(MediaCommand::Play).unwrap();
        }
        let first = wait(&a, |_| true).await;
        let other = wait(&b, |_| true).await;
        assert_eq!((first.overlays.gain, other.overlays.gain), (0., 0.25));
        assert_eq!(
            (
                first.overlays.output_channels,
                other.overlays.output_channels
            ),
            (6, 8)
        );
        verify_pcm("e1.mp4", 0., first.overlays.gain);
        verify_pcm("e2.mp4", 0.25, other.overlays.gain);
        a.set_audio(false, 0.5).await.unwrap();
        let changed = wait(&a, |s| s.overlays.gain == 0.5).await;
        assert_eq!(changed.overlays.open_id, first.overlays.open_id);
        verify_pcm("e1.mp4", 0., changed.overlays.gain);
        let unchanged = wait(&b, |s| s.frames > other.frames).await;
        assert_eq!(unchanged.overlays.gain, 0.25);
        b.set_audio(false, 0.).await.unwrap();
        wait(&b, |s| s.overlays.gain == 0.).await;
        b.set_audio(true, 1.).await.unwrap();
        for (player, expected, channels) in [(&a, 0.5, 6), (&b, 0., 8)] {
            let seek = player
                .session
                .command(MediaCommand::Seek {
                    position_us: 6_000_000,
                })
                .unwrap();
            let reopened = wait(player, |s| {
                s.generation == seek.generation && s.position_us >= 6_000_000
            })
            .await;
            assert_eq!(reopened.overlays.gain, expected);
            assert_eq!(reopened.overlays.output_channels, channels);
            assert_eq!(
                timeout(Duration::from_secs(5), player.close())
                    .await
                    .unwrap()
                    .unwrap(),
                Default::default()
            );
            assert_eq!(player.session.snapshot().budget, Default::default());
            assert_eq!(player.set_audio(false, 1.).await, Err(MediaError::Closed));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires macOS 14.4+, Metal and WEFT_SILENT_FIXTURE"]
    async fn pip_layer_without_display_link() {
        use objc2::{msg_send, runtime::AnyObject};
        use std::sync::atomic::Ordering;
        let path = std::env::var_os("WEFT_SILENT_FIXTURE").unwrap();
        assert!(erika::ffmpeg::probe_path(&path).unwrap().audio.is_empty());
        let session = MediaSession::open(Arc::new(LocalFileSource::open(path).unwrap())).unwrap();
        let player = Player::attach(session.clone(), 640, 360, 1., Sidecars::default()).unwrap();
        let raw = player.retained_pip_layer().unwrap();
        // SAFETY: consume precisely the +1 returned to the host.
        let layer = unsafe { Retained::from_raw(raw as *mut AnyObject) }.unwrap();
        let sink = player.pip_sink().unwrap();
        player.set_audio(true, 0.5).await.unwrap();
        session.command(MediaCommand::Play).unwrap();
        let initial = wait(&player, |s| s.overlays.subtitle).await;
        player.set_pip_enabled(true).unwrap();
        let started = Instant::now();
        let until = async |generation: u64, count: u64| {
            loop {
                let sample = player.observations();
                if sample.generation == generation && sample.overlays.pip_frames >= count {
                    println!("{sample:?}");
                    break sample;
                }
                assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "timeout {sample:?} {:?}",
                    session.snapshot().phase
                );
                sleep(Duration::from_millis(12)).await;
            }
        };
        let active = until(initial.generation, 4).await;
        assert_eq!(initial.overlays.open_id, active.overlays.open_id);
        assert!(active.position_us > initial.position_us && active.overlays.subtitle);
        assert_eq!(active.overlays.gain, 0.);
        assert!(started.elapsed() >= Duration::from_millis(190));
        // SAFETY: AVSampleBufferDisplayLayer on macOS 14.4 or newer.
        let ready: bool = unsafe { msg_send![&*layer, isReadyForDisplay] };
        assert!(ready);
        session.command(MediaCommand::Pause).unwrap();
        until(initial.generation, 7).await;
        let before = sink.checksum.load(Ordering::Relaxed);
        player.set_comments(xml('W')).unwrap();
        until(initial.generation, 10).await;
        let with_comments = sink.checksum.load(Ordering::Relaxed);
        player.set_comments(None).unwrap();
        until(initial.generation, 13).await;
        let cleared = sink.checksum.load(Ordering::Relaxed);
        println!("ready={ready} paused pixel sums {before} -> {with_comments} -> {cleared}");
        assert_ne!(before, with_comments);
        assert_eq!(before, cleared);
        session.command(MediaCommand::Play).unwrap();
        player.set_pip_enabled(false).unwrap();
        let normal = wait(&player, |s| {
            s.frames > initial.frames + s.overlays.pip_frames
        })
        .await;
        assert_eq!(normal.overlays.open_id, initial.overlays.open_id);

        // Re-enter PiP, then change the subtitle selection and seek without
        // any further display-link samples. Keep the same exported layer.
        player.set_pip_enabled(true).unwrap();
        until(initial.generation, normal.overlays.pip_frames + 2).await;
        let select = |id| {
            session
                .command(MediaCommand::SelectTrack {
                    kind: TrackKind::Subtitle,
                    id,
                })
                .unwrap()
                .generation
        };
        let id = initial.overlays.selected.unwrap().to_string();
        let selected = select(Some(id));
        let visible = until(selected, 10).await;
        assert!(visible.overlays.subtitle);
        let disabled = select(None);
        let hidden = until(disabled, 10).await;
        assert!(!hidden.overlays.subtitle && hidden.overlays.selected.is_none());
        player.set_comments(xml('Z')).unwrap();
        let seek = session
            .command(MediaCommand::Seek {
                position_us: 6_000_000,
            })
            .unwrap();
        let after = until(seek.generation, 5).await;
        assert!(after.position_us >= 6_000_000);
        assert_eq!(after.overlays.marker, Some('Z'));
        assert_eq!(after.overlays.selected, None);
        assert_eq!(after.overlays.gain, 0.);
        // SAFETY: same retained AVSampleBufferDisplayLayer as before the seek.
        let ready: bool = unsafe { msg_send![&*layer, isReadyForDisplay] };
        assert!(ready);
        assert_eq!(
            timeout(Duration::from_secs(5), player.close())
                .await
                .unwrap()
                .unwrap(),
            Default::default()
        );
        assert_eq!(session.snapshot().budget, Default::default());
        assert_eq!(player.set_pip_enabled(true), Err(MediaError::Closed));
    }
}

#[cfg(all(test, target_os = "macos"))]
#[path = "surround_tests.rs"]
mod surround_tests;

#[cfg(all(test, target_os = "macos", feature = "desktop-probes"))]
#[path = "cadence.rs"]
mod cadence;
