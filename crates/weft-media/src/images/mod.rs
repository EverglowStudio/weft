//! Bounded image planning and lifetimes. Platform adapters own all pixels.
mod geometry;
mod probe;
mod types;
mod work;

pub use geometry::detail_geometry;
pub use types::*;
pub use work::ImageWork;

use crate::{
    BoxStream, CancellationToken, MAX_READ_BYTES, MediaCommand, MediaError, MediaPhase,
    MediaResult, MediaSession, ResourceKind, ResourceLease, WorkPriority,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::watch;

/// Classify the currently supported image containers before attaching any
/// backend. Uses source bytes, never a filename/extension or browser MIME hint.
pub async fn is_image_source(media: &MediaSession) -> MediaResult<bool> {
    let state = media.snapshot();
    let length = state.source.size.min(probe::SIGNATURE_BYTES) as usize;
    if length < 12 {
        return Ok(false);
    }
    let buffer = media
        .read_at(state.generation, 0, length, WorkPriority::Visible)?
        .wait()
        .await?;
    Ok(probe::classify(buffer.bytes()?).is_some())
}

pub struct ImageSession {
    shared: Arc<Shared>,
}

struct Shared {
    media: Arc<MediaSession>,
    core: Mutex<Core>,
    states: watch::Sender<ImageState>,
}

struct Core {
    state: ImageState,
    next_work: u64,
    work: BTreeMap<u64, CancellationToken>,
    input_reserved: bool,
    probe_reserved: bool,
    fit_submitted: bool,
    detail_submitted: bool,
    deadline_us: Option<u64>,
    frame_duration_us: u64,
    completed_loops: u32,
    closing: bool,
}

impl ImageSession {
    /// Takes exclusive image ownership of a source-only MediaSession. Do not
    /// attach a second media backend or issue video commands on this session.
    pub fn open(media: Arc<MediaSession>) -> MediaResult<Arc<Self>> {
        let source = {
            let owner = media.shared.lock();
            let core = owner.hub.state();
            if core.backend_attached {
                return Err(MediaError::InvalidInput);
            }
            core.state.clone()
        };
        if matches!(source.phase, MediaPhase::Closing | MediaPhase::Closed) {
            return Err(MediaError::Closed);
        }
        if source.phase != MediaPhase::Opening || source.capabilities.is_some() {
            return Err(MediaError::InvalidInput);
        }
        let state = ImageState {
            sequence: 1,
            generation: 1,
            source_generation: source.generation,
            source: source.source,
            header: None,
            metadata: None,
            viewport: None,
            phase: ImagePhase::Probing,
            frame_index: 0,
            animating: false,
            submitted: None,
            derivative: None,
            error: None,
            close_complete: false,
            close_error: None,
        };
        let (states, _) = watch::channel(state.clone());
        Ok(Arc::new(Self {
            shared: Arc::new(Shared {
                media,
                states,
                core: Mutex::new(Core {
                    state,
                    next_work: 1,
                    work: BTreeMap::new(),
                    input_reserved: false,
                    probe_reserved: false,
                    fit_submitted: false,
                    detail_submitted: false,
                    deadline_us: None,
                    frame_duration_us: 100_000,
                    completed_loops: 0,
                    closing: false,
                }),
            }),
        }))
    }

    pub fn snapshot(&self) -> ImageState {
        self.shared.lock().state.clone()
    }

    pub fn states(&self) -> BoxStream<'static, ImageState> {
        let mut receiver = self.shared.states.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let state = receiver.borrow_and_update().clone();
                let closed = state.close_complete;
                yield state;
                if closed || receiver.changed().await.is_err() { break; }
            }
        })
    }

    /// Reads at most 256 KiB of ranges through the pinned source. This is metadata probing,
    /// not pixel decoding, corruption validation or successful presentation.
    pub async fn probe(&self) -> MediaResult<ImageState> {
        let state = {
            let core = self.shared.lock();
            core.ensure_open()?;
            if core.state.header.is_some() || core.state.derivative.is_some() {
                return Ok(core.state.clone());
            }
            core.state.clone()
        };
        let result = probe::header(
            &self.shared.media,
            state.source_generation,
            state.source.size,
        )
        .await;
        let mut core = self.shared.lock();
        core.ensure_open()?;
        match result {
            Ok(Some(header)) => {
                if let Some(reason) = probe::reason(&header, state.source.size) {
                    core.derivative(reason, Some(&header));
                } else {
                    core.state.phase = ImagePhase::AwaitingMetadata;
                }
                core.state.header = Some(header);
            }
            Ok(None) => {
                core.derivative(ImageDerivativeReason::MetadataOutsideProbe, None);
            }
            Err(
                error @ (MediaError::Busy
                | MediaError::Cancelled
                | MediaError::Stale
                | MediaError::Closed),
            ) => return Err(error),
            Err(error) => {
                core.state.phase = if error == MediaError::Unsupported {
                    ImagePhase::Unsupported
                } else {
                    ImagePhase::Failed
                };
                core.state.error = Some(error.clone());
                self.shared.publish(&mut core);
                return Err(error);
            }
        }
        self.shared.publish(&mut core);
        Ok(core.state.clone())
    }

    /// One platform input owner. The reservation covers an assembled input,
    /// decoder/Blob copies and transient FFI copies. Release after decoder drain.
    pub fn reserve_input(&self) -> MediaResult<ResourceLease> {
        let mut core = self.shared.lock();
        core.admit_decode()?;
        if core.input_reserved {
            return Err(MediaError::Busy);
        }
        let bytes = core.state.source.size * 3 + 2 * MAX_READ_BYTES as u64;
        let lease = self.shared.media.reserve_resource(
            core.state.source_generation,
            ResourceKind::Compressed,
            bytes,
            WorkPriority::Visible,
        )?;
        core.input_reserved = true;
        Ok(lease)
    }

    /// Browser still-image metadata may require a real decode. Reserve its full
    /// oriented RGBA allocation before createImageBitmap, retain until close.
    pub fn reserve_probe_surface(&self) -> MediaResult<ResourceLease> {
        let mut core = self.shared.lock();
        core.admit_decode()?;
        if core.probe_reserved {
            return Err(MediaError::Busy);
        }
        let header = core.state.header.as_ref().ok_or(MediaError::InvalidInput)?;
        let bytes = geometry::rgba_bytes(header.stored_width, header.stored_height).max(
            geometry::rgba_bytes(header.stored_height, header.stored_width),
        );
        let lease = self.shared.media.reserve_resource(
            core.state.source_generation,
            ResourceKind::Decoded,
            bytes,
            WorkPriority::Visible,
        )?;
        core.probe_reserved = true;
        Ok(lease)
    }

    pub fn configure(&self, metadata: ImageMetadata) -> MediaResult<()> {
        let mut core = self.shared.lock();
        core.admit_decode()?;
        let header = core.state.header.as_ref().ok_or(MediaError::InvalidInput)?;
        let matches = (metadata.width == header.stored_width
            && metadata.height == header.stored_height)
            || (metadata.width == header.stored_height && metadata.height == header.stored_width);
        if !matches
            || metadata.frame_count == 0
            || metadata.frame_count > MAX_IMAGE_FRAMES
            || (header.format != ImageFormat::Gif && metadata.frame_count != 1)
            || metadata.loop_count == Some(0)
        {
            return Err(MediaError::InvalidInput);
        }
        if let Some(existing) = &core.state.metadata {
            return if existing == &metadata {
                Ok(())
            } else {
                Err(MediaError::SourceChanged)
            };
        }
        core.state.metadata = Some(metadata);
        core.state.phase = ImagePhase::Ready;
        self.shared.publish(&mut core);
        Ok(())
    }

    /// Coalesces zoom/pan/resize. Cancellation never returns resident byte budget.
    pub fn set_view(&self, view: ImageViewport) -> MediaResult<ImageState> {
        geometry::validate_view(view)?;
        let mut core = self.shared.lock();
        core.ensure_open()?;
        if core.state.viewport != Some(view) {
            core.invalidate()?;
            core.state.viewport = Some(view);
            self.shared.publish(&mut core);
        }
        Ok(core.state.clone())
    }

    /// The next coalesced pass. Hosts execute this plan without their own
    /// fit/detail or animation state machine.
    pub fn next_pass(&self) -> MediaResult<Option<ImagePass>> {
        let core = self.shared.lock();
        core.admit_decode()?;
        if core.state.metadata.is_none() || core.state.viewport.is_none() {
            return Ok(None);
        }
        if !core.fit_submitted {
            return Ok(Some(ImagePass::Fit));
        }
        if core.detail_submitted {
            return Ok(None);
        }
        let fit = geometry::request(&core.state, ImagePass::Fit)?;
        let detail = geometry::request(&core.state, ImagePass::Detail)?;
        Ok((fit.region != detail.region
            || fit.output_width != detail.output_width
            || fit.output_height != detail.output_height)
            .then_some(ImagePass::Detail))
    }

    pub fn begin_frame(&self, pass: ImagePass) -> MediaResult<ImageWork> {
        let mut core = self.shared.lock();
        core.admit_decode()?;
        if core.work.len() >= MAX_FRAME_RESOURCES {
            return Err(MediaError::Busy);
        }
        if pass == ImagePass::Detail && (!core.fit_submitted || core.detail_submitted) {
            return Err(MediaError::InvalidInput);
        }
        if pass == ImagePass::Fit && core.fit_submitted {
            return Err(MediaError::InvalidInput);
        }
        let request = geometry::request(&core.state, pass)?;
        let metadata = core
            .state
            .metadata
            .as_ref()
            .ok_or(MediaError::InvalidInput)?;
        // Decoder candidate + offscreen sRGB result + submitted canvas/backing.
        // Scratch/internal frame caches and GPU allocations are not hidden here.
        let bytes = geometry::rgba_bytes(metadata.width, metadata.height)
            + 2 * geometry::rgba_bytes(request.output_width, request.output_height);
        let lease = self.shared.media.reserve_resource(
            core.state.source_generation,
            ResourceKind::Decoded,
            bytes,
            WorkPriority::Visible,
        )?;
        let id = core.next_work;
        core.next_work = id.checked_add(1).ok_or(MediaError::Worker)?;
        let cancel = CancellationToken::new();
        core.work.insert(id, cancel.clone());
        core.state.phase = ImagePhase::Decoding;
        self.shared.publish(&mut core);
        Ok(ImageWork::new(
            self.shared.clone(),
            id,
            request,
            cancel,
            lease,
        ))
    }

    /// Host supplies a monotonic clock; Rust decides frame index and repetition.
    /// No Playing state is inferred from intent or this clock.
    pub fn set_animating(&self, animating: bool) -> MediaResult<()> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        core.state.animating = animating;
        core.deadline_us = None;
        self.shared.publish(&mut core);
        Ok(())
    }

    /// Returns true only when a new frame should be decoded. Slow hosts advance
    /// one frame at a time; they do not allocate a catch-up queue.
    pub fn advance(&self, now_us: u64) -> MediaResult<bool> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        let metadata = core
            .state
            .metadata
            .clone()
            .ok_or(MediaError::InvalidInput)?;
        if !core.state.animating || metadata.frame_count <= 1 || !core.fit_submitted {
            return Ok(false);
        }
        let Some(deadline) = core.deadline_us else {
            core.deadline_us = Some(now_us.saturating_add(core.frame_duration_us));
            return Ok(false);
        };
        if now_us < deadline {
            return Ok(false);
        }
        let next = core.state.frame_index + 1;
        if next == metadata.frame_count {
            core.completed_loops = core.completed_loops.saturating_add(1);
            if metadata
                .loop_count
                .is_some_and(|loops| core.completed_loops >= loops)
            {
                core.state.animating = false;
                self.shared.publish(&mut core);
                return Ok(false);
            }
        }
        core.invalidate()?;
        core.state.frame_index = next % metadata.frame_count;
        self.shared.publish(&mut core);
        Ok(true)
    }

    pub fn report_failure(&self, generation: u64, error: MediaError) {
        let mut core = self.shared.lock();
        core.fail(generation, error);
        self.shared.publish(&mut core);
    }

    /// Cancel first, release actual platform objects, then await close().
    pub fn begin_close(&self) {
        self.shared.start_close();
    }

    pub async fn close(&self) -> MediaResult<()> {
        self.begin_close();
        let mut states = self.shared.states.subscribe();
        loop {
            let state = states.borrow_and_update().clone();
            if state.close_complete {
                return state.close_error.map_or(Ok(()), Err);
            }
            states.changed().await.map_err(|_| MediaError::Worker)?;
        }
    }
}

impl Drop for ImageSession {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn publish(&self, core: &mut Core) {
        core.state.sequence = core.state.sequence.saturating_add(1);
        self.states.send_replace(core.state.clone());
    }
    fn start_close(self: &Arc<Self>) {
        {
            let mut core = self.lock();
            if core.closing {
                return;
            }
            core.closing = true;
            if let Err(error) = core.invalidate() {
                core.state.error.get_or_insert(error);
            }
            core.state.animating = false;
            core.state.phase = ImagePhase::Closing;
            self.publish(&mut core);
        }
        // `weft-media` cleanup waits for the actual input/candidate/surface leases.
        let _ = self.media.command(MediaCommand::Close);
        let shared = self.clone();
        drop(weft_core::spawn(async move {
            // Image close remains a scalar projection; media retains the full report.
            let media_error = match shared.media.close().await {
                Ok(report) => report.first_error,
                Err(error) => Some(error),
            };
            let mut core = shared.lock();
            core.state.close_error = core
                .state
                .error
                .clone()
                .filter(|e| *e != MediaError::Unsupported)
                .or(media_error);
            core.state.close_complete = true;
            core.state.phase = ImagePhase::Closed;
            shared.publish(&mut core);
        }));
    }
}

impl Core {
    fn ensure_open(&self) -> MediaResult<()> {
        if self.closing {
            return Err(MediaError::Closed);
        }
        if let Some(error) = &self.state.error {
            return Err(error.clone());
        }
        Ok(())
    }
    fn admit_decode(&self) -> MediaResult<()> {
        self.ensure_open()?;
        if self.state.header.is_none() {
            return Err(MediaError::InvalidInput);
        }
        if self.state.derivative.is_some() {
            return Err(MediaError::Unsupported);
        }
        Ok(())
    }
    fn invalidate(&mut self) -> MediaResult<()> {
        self.state.generation = self
            .state
            .generation
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        for cancel in self.work.values() {
            cancel.cancel();
        }
        self.fit_submitted = false;
        self.detail_submitted = false;
        self.deadline_us = None;
        self.state.submitted = None;
        if self.state.metadata.is_some() {
            self.state.phase = ImagePhase::Ready;
        }
        Ok(())
    }
    fn derivative(&mut self, reason: ImageDerivativeReason, header: Option<&ImageHeader>) {
        self.state.phase = ImagePhase::DerivativeRequired;
        self.state.derivative = Some(ImageDerivativeRequest {
            original: self.state.source.identity.clone(),
            reason,
            frame_index: 0,
            region: header.map(|h| ImageRegion {
                x: 0,
                y: 0,
                width: h.stored_width,
                height: h.stored_height,
            }),
            max_edge: 1024,
            recipe_version: 1,
        });
    }
    fn fail(&mut self, generation: u64, error: MediaError) {
        if matches!(
            error,
            MediaError::Cancelled | MediaError::Stale | MediaError::Busy | MediaError::Closed
        ) {
            return;
        }
        // Old view errors cannot poison a new view. Genuine close/drain errors
        // remain observable, including failures from a cancelled decode.
        if !self.closing && generation != self.state.generation {
            return;
        }
        if self.state.error == Some(MediaError::Unsupported) && error != MediaError::Unsupported {
            self.state.error = Some(error.clone());
        } else {
            self.state.error.get_or_insert(error.clone());
        }
        if !self.closing {
            for cancel in self.work.values() {
                cancel.cancel();
            }
            self.state.phase = if error == MediaError::Unsupported {
                ImagePhase::Unsupported
            } else {
                ImagePhase::Failed
            };
        }
    }
}
