use crate::session::validate_track;
use crate::*;

impl MediaSession {
    /// Only one backend may attach. It must report actual cleanup even when open
    /// fails. Merely dropping the request stream does not acknowledge disposal.
    pub fn attach_backend(&self) -> MediaResult<BoxStream<'static, BackendRequest>> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        if core.backend_attached {
            return Err(MediaError::Busy);
        }
        core.backend_attached = true;
        core.backend_released = false;
        let mut receiver = self.shared.requests.subscribe();
        Ok(Box::pin(async_stream::stream! {
            loop {
                let request = receiver.borrow_and_update().clone();
                let closing = request.target.intent == PlaybackIntent::Closed;
                yield request;
                if closing || receiver.changed().await.is_err() { break; }
            }
        }))
    }

    /// These are host observations, not claims that `weft-media` decoded or displayed
    /// anything. Synthetic contract tests must not be reported as playback tests.
    pub fn report_backend(&self, report: BackendReport) -> MediaResult<()> {
        let mut core = self.shared.lock();
        if !core.backend_attached {
            return Err(MediaError::InvalidInput);
        }
        if core.state.phase == MediaPhase::Closed {
            return Err(MediaError::Closed);
        }
        if report.generation != core.request.generation || report.sequence != core.request.sequence
        {
            return Err(MediaError::Stale);
        }
        if core.close_started {
            match report.event {
                BackendEvent::Closed { result } => {
                    result.validate()?;
                    if core.backend_released {
                        return Ok(());
                    }
                    core.record_close_result(result);
                    core.backend_released = true;
                    core.state.budget.decoder_scratch_bytes =
                        core.state.budget.decoder_scratch_bytes.map(|_| 0);
                    core.state.budget.gpu_bytes = core.state.budget.gpu_bytes.map(|_| 0);
                }
                BackendEvent::Failed { error } => core.record_error(error),
                _ => return Err(MediaError::Closed),
            }
            self.shared.publish(&mut core);
            return Ok(());
        }
        core.ensure_open()?;
        match report.event {
            BackendEvent::Opened { capabilities } => {
                validate_capabilities(&capabilities)?;
                core.state.capabilities = Some(capabilities);
                if core.state.phase == MediaPhase::Opening {
                    core.state.phase = MediaPhase::Ready;
                }
            }
            BackendEvent::Playback {
                phase,
                position_us,
                rate,
            } => {
                require_opened(&core.state)?;
                validate_position(&core.state, position_us)?;
                if !rate.is_finite() || !(0.0..=4.0).contains(&rate) {
                    return Err(MediaError::InvalidInput);
                }
                if !matches!(
                    phase,
                    MediaPhase::Playing
                        | MediaPhase::Paused
                        | MediaPhase::Buffering
                        | MediaPhase::Ended
                ) {
                    return Err(MediaError::InvalidInput);
                }
                // A playback/time observation does not confirm a pending seek.
                if core.state.phase != MediaPhase::Seeking {
                    core.state.phase = phase;
                }
                core.state.observed_position_us = Some(position_us);
                core.state.observed_rate = Some(rate);
            }
            BackendEvent::Seeked { position_us } => {
                require_opened(&core.state)?;
                validate_position(&core.state, position_us)?;
                if core.state.phase != MediaPhase::Seeking || core.request.target.seek_us.is_none()
                {
                    return Err(MediaError::InvalidInput);
                }
                core.state.observed_position_us = Some(position_us);
                // Play/pause remains backend-observed; seek completion alone is Ready.
                core.state.phase = MediaPhase::Ready;
            }
            BackendEvent::Presented { position_us } => {
                require_opened(&core.state)?;
                validate_position(&core.state, position_us)?;
                core.state.observed_position_us = Some(position_us);
                core.state.presented_reports = core.state.presented_reports.saturating_add(1);
            }
            BackendEvent::TracksSelected { audio, subtitle } => {
                require_opened(&core.state)?;
                validate_track(&core, TrackKind::Audio, &audio)?;
                validate_track(&core, TrackKind::Subtitle, &subtitle)?;
                core.state.observed_audio_track = audio;
                core.state.observed_subtitle_track = subtitle;
            }
            BackendEvent::Resources {
                decoder_scratch_bytes,
                gpu_bytes,
            } => {
                core.state.budget.decoder_scratch_bytes = decoder_scratch_bytes;
                core.state.budget.gpu_bytes = gpu_bytes;
            }
            BackendEvent::Unsupported => core.state.phase = MediaPhase::Unsupported,
            BackendEvent::Failed { error } => {
                core.record_error(error);
                core.invalidate()?;
                core.request.sequence = core.request.sequence.saturating_add(1);
                core.request.target.intent = PlaybackIntent::Paused;
                core.request.target.seek_us = None;
                core.state.phase = MediaPhase::Failed;
                self.shared.publish_request(&mut core);
                return Ok(());
            }
            BackendEvent::Closed { .. } => return Err(MediaError::InvalidInput),
        }
        self.shared.publish(&mut core);
        Ok(())
    }
}

fn require_opened(state: &MediaState) -> MediaResult<()> {
    if state.capabilities.is_none() {
        Err(MediaError::InvalidInput)
    } else {
        Ok(())
    }
}

fn validate_position(state: &MediaState, position_us: u64) -> MediaResult<()> {
    if position_us > i64::MAX as u64
        || state
            .capabilities
            .as_ref()
            .and_then(|caps| caps.duration_us)
            .is_some_and(|duration| position_us > duration)
    {
        Err(MediaError::InvalidInput)
    } else {
        Ok(())
    }
}

fn validate_capabilities(caps: &BackendCapabilities) -> MediaResult<()> {
    for label in [&caps.backend, &caps.platform, &caps.container, &caps.output] {
        types::validate_label(label)?;
    }
    for label in [&caps.video_codec, &caps.audio_codec, &caps.profile]
        .into_iter()
        .flatten()
    {
        types::validate_label(label)?;
    }
    if caps
        .duration_us
        .is_some_and(|value| value > i64::MAX as u64)
        || caps.tracks.len() > 64
    {
        return Err(MediaError::InvalidInput);
    }
    for (index, track) in caps.tracks.iter().enumerate() {
        types::validate_label(&track.id)?;
        types::validate_label(&track.label)?;
        if caps.tracks[..index]
            .iter()
            .any(|other| other.id == track.id && other.kind == track.kind)
        {
            return Err(MediaError::InvalidInput);
        }
    }
    Ok(())
}
