use crate::*;
use futures::FutureExt;
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::watch;

pub struct MediaSession {
    pub(crate) shared: Arc<Shared>,
    pub(crate) source: Arc<dyn MediaSource>,
}

pub(crate) struct Shared {
    pub(crate) core: Mutex<Core>,
    pub(crate) states: watch::Sender<MediaState>,
    pub(crate) requests: watch::Sender<BackendRequest>,
}

pub(crate) struct Core {
    pub(crate) state: MediaState,
    pub(crate) request: BackendRequest,
    pub(crate) next_work: u64,
    pub(crate) active: BTreeMap<u64, ActiveWork>,
    pub(crate) prefetch_compressed: u64,
    pub(crate) prefetch_decoded: u64,
    pub(crate) backend_attached: bool,
    pub(crate) backend_released: bool,
    pub(crate) close_started: bool,
    pub(crate) close_report: MediaCloseResult,
}

pub(crate) struct ActiveWork {
    pub(crate) cancel: CancellationToken,
    pub(crate) priority: WorkPriority,
}

impl MediaSession {
    /// Take exclusive session ownership of a pinned source. Sharing the source
    /// with another session is unsupported: close releases its handles.
    pub fn open(source: Arc<dyn MediaSource>) -> MediaResult<Arc<Self>> {
        let descriptor = source.descriptor();
        descriptor.validate()?;
        let desired = PlaybackTarget {
            intent: PlaybackIntent::Paused,
            seek_us: None,
            rate: 1.0,
            audio_track: None,
            subtitle_track: None,
        };
        let request = BackendRequest {
            sequence: 1,
            generation: 1,
            source: descriptor.clone(),
            target: desired.clone(),
        };
        let state = MediaState {
            sequence: 1,
            generation: 1,
            source: descriptor,
            phase: MediaPhase::Opening,
            desired,
            observed_position_us: None,
            observed_rate: None,
            observed_audio_track: None,
            observed_subtitle_track: None,
            presented_reports: 0,
            capabilities: None,
            source_renewals: 0,
            budget: BudgetUsage::default(),
            error: None,
            close_result: None,
        };
        let (states, _) = watch::channel(state.clone());
        let (requests, _) = watch::channel(request.clone());
        Ok(Arc::new(Self {
            source,
            shared: Arc::new(Shared {
                core: Mutex::new(Core {
                    state,
                    request,
                    next_work: 1,
                    active: BTreeMap::new(),
                    prefetch_compressed: 0,
                    prefetch_decoded: 0,
                    backend_attached: false,
                    backend_released: true,
                    close_started: false,
                    close_report: MediaCloseResult::default(),
                }),
                states,
                requests,
            }),
        }))
    }

    pub fn snapshot(&self) -> MediaState {
        self.shared.lock().state.clone()
    }

    /// Independent coalescing state consumers do not retain the session.
    pub fn states(&self) -> BoxStream<'static, MediaState> {
        let mut receiver = self.shared.states.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let state = receiver.borrow_and_update().clone();
                let closed = state.phase == MediaPhase::Closed;
                yield state;
                if closed || receiver.changed().await.is_err() { break; }
            }
        })
    }

    pub fn command(&self, command: MediaCommand) -> MediaResult<BackendRequest> {
        if command == MediaCommand::Close {
            self.start_close();
            return Ok(self.shared.lock().request.clone());
        }
        let mut core = self.shared.lock();
        core.ensure_open()?;
        let sequence = core
            .request
            .sequence
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        match command {
            MediaCommand::Play => core.request.target.intent = PlaybackIntent::Playing,
            MediaCommand::Pause => core.request.target.intent = PlaybackIntent::Paused,
            MediaCommand::Seek { position_us } => {
                if position_us > i64::MAX as u64
                    || core
                        .state
                        .capabilities
                        .as_ref()
                        .and_then(|caps| caps.duration_us)
                        .is_some_and(|duration| position_us > duration)
                {
                    return Err(MediaError::InvalidInput);
                }
                core.invalidate()?;
                core.request.target.seek_us = Some(position_us);
                core.state.phase = MediaPhase::Seeking;
                core.state.observed_position_us = None;
            }
            MediaCommand::SetRate { rate } => {
                validate_rate(rate)?;
                core.request.target.rate = rate;
            }
            MediaCommand::SelectTrack { kind, id } => {
                validate_track(&core, kind, &id)?;
                let seeking = core.state.phase == MediaPhase::Seeking;
                core.invalidate()?;
                if !seeking {
                    core.request.target.seek_us = None;
                }
                match kind {
                    TrackKind::Audio => core.request.target.audio_track = id,
                    TrackKind::Subtitle => core.request.target.subtitle_track = id,
                }
            }
            MediaCommand::Close => unreachable!(),
        }
        core.request.sequence = sequence;
        self.shared.publish_request(&mut core);
        Ok(core.request.clone())
    }

    /// Cancel and drain; calling this again returns the same retained close result.
    /// Dropping this wait does not abandon cleanup or refund outstanding resources.
    /// Ok delivers the report, including media and cleanup failures. Err only
    /// means this observer could not receive the retained report.
    pub async fn close(&self) -> MediaResult<MediaCloseResult> {
        self.start_close();
        let mut states = self.shared.states.subscribe();
        loop {
            if let Some(result) = states.borrow_and_update().close_result.clone() {
                return Ok(result);
            }
            states.changed().await.map_err(|_| MediaError::Worker)?;
        }
    }

    fn start_close(&self) {
        {
            let mut core = self.shared.lock();
            if core.close_started {
                return;
            }
            core.close_started = true;
            if let Err(error) = core.invalidate() {
                core.record_error(error);
            }
            core.request.sequence = core.request.sequence.saturating_add(1);
            core.request.target.intent = PlaybackIntent::Closed;
            core.state.phase = MediaPhase::Closing;
            self.shared.publish_request(&mut core);
        }
        let shared = self.shared.clone();
        let source = self.source.clone();
        drop(weft_core::spawn(async move {
            let mut states = shared.states.subscribe();
            loop {
                {
                    let core = shared.lock();
                    if core.state.budget.resources == 0
                        && core.active.is_empty()
                        && core.backend_released
                    {
                        break;
                    }
                }
                // The sender belongs to shared for the whole cleanup task.
                if states.changed().await.is_err() {
                    return;
                }
            }
            let result = AssertUnwindSafe(async { source.close().await })
                .catch_unwind()
                .await
                .unwrap_or(Err(MediaError::Worker));
            let mut core = shared.lock();
            if let Err(error) = result {
                core.record_error(error);
            }
            core.state.close_result = Some(core.close_report.clone());
            core.state.phase = MediaPhase::Closed;
            shared.publish(&mut core);
        }));
    }
}

impl Drop for MediaSession {
    fn drop(&mut self) {
        self.start_close();
    }
}

impl Shared {
    pub(crate) fn lock(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(crate) fn publish(&self, core: &mut Core) {
        core.state.sequence = core.state.sequence.saturating_add(1);
        self.states.send_replace(core.state.clone());
    }

    pub(crate) fn publish_request(&self, core: &mut Core) {
        core.state.desired = core.request.target.clone();
        self.requests.send_replace(core.request.clone());
        self.publish(core);
    }

    pub(crate) fn ensure_current(&self, generation: Generation) -> MediaResult<()> {
        let core = self.lock();
        core.ensure_open()?;
        if generation != core.state.generation {
            return Err(MediaError::Stale);
        }
        Ok(())
    }

    pub(crate) fn fail_operation(&self, generation: Generation, error: MediaError) {
        if matches!(
            error,
            MediaError::Cancelled
                | MediaError::Stale
                | MediaError::Busy
                | MediaError::Closed
                | MediaError::Unsupported
        ) {
            return;
        }
        let mut core = self.lock();
        // A superseded operation cannot fail the active generation. Closing has
        // already invalidated every operation, but must retain genuine failures
        // encountered while draining them. Check and record under the same lock.
        if !core.close_started && generation != core.state.generation {
            return;
        }
        core.record_error(error);
        if !core.close_started {
            if let Err(error) = core.invalidate() {
                core.record_error(error);
            }
            core.request.sequence = core.request.sequence.saturating_add(1);
            core.request.target.intent = PlaybackIntent::Paused;
            core.request.target.seek_us = None;
            core.state.phase = MediaPhase::Failed;
            self.publish_request(&mut core);
        } else {
            self.publish(&mut core);
        }
    }
}

impl Core {
    pub(crate) fn ensure_open(&self) -> MediaResult<()> {
        if self.close_started {
            return Err(MediaError::Closed);
        }
        if let Some(error) = &self.close_report.first_error {
            return Err(error.clone());
        }
        if self.state.phase == MediaPhase::Unsupported {
            return Err(MediaError::Unsupported);
        }
        Ok(())
    }

    pub(crate) fn invalidate(&mut self) -> MediaResult<()> {
        let generation = self
            .state
            .generation
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        for work in self.active.values() {
            work.cancel.cancel();
        }
        self.state.generation = generation;
        self.request.generation = generation;
        self.state.presented_reports = 0;
        Ok(())
    }

    pub(crate) fn record_error(&mut self, error: MediaError) {
        if self.close_report.first_error.is_none() {
            self.state.error = Some(error.clone());
            self.close_report.first_error = Some(error);
        } else if self.close_report.cleanup_errors.len() < MAX_MEDIA_CLEANUP_ERRORS {
            self.close_report.cleanup_errors.push(error);
        } else {
            self.close_report.omitted_cleanup_errors =
                self.close_report.omitted_cleanup_errors.saturating_add(1);
        }
    }

    /// The backend report has been validated before entering the accumulator.
    pub(crate) fn record_close_result(&mut self, result: MediaCloseResult) {
        for error in result.first_error.into_iter().chain(result.cleanup_errors) {
            self.record_error(error);
        }
        self.close_report.omitted_cleanup_errors = self
            .close_report
            .omitted_cleanup_errors
            .saturating_add(result.omitted_cleanup_errors);
    }
}

pub(crate) fn validate_rate(rate: f64) -> MediaResult<()> {
    if rate.is_finite() && (0.25..=4.0).contains(&rate) {
        Ok(())
    } else {
        Err(MediaError::InvalidInput)
    }
}

pub(crate) fn validate_track(core: &Core, kind: TrackKind, id: &Option<String>) -> MediaResult<()> {
    if let Some(id) = id {
        types::validate_label(id)?;
        if let Some(caps) = &core.state.capabilities
            && !caps
                .tracks
                .iter()
                .any(|track| track.kind == kind && &track.id == id)
        {
            return Err(MediaError::InvalidInput);
        }
    }
    Ok(())
}
