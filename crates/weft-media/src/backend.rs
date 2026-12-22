use crate::rules::{Control, Decisions, Intent, validate_track};
use crate::*;

impl MediaSession {
    /// Only one backend may attach. It must report actual cleanup even when open
    /// fails. Merely dropping the request stream does not acknowledge disposal.
    pub fn attach_backend(&self) -> MediaResult<BoxStream<'static, BackendRequest>> {
        self.shared.send(Intent::Attach)?;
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
        self.shared.send(Intent::Backend(Box::new(report)))
    }
}

impl Control {
    pub fn backend(&mut self, report: BackendReport, cx: &mut Decisions<'_>) -> MediaResult<bool> {
        if !self.backend_attached {
            return Err(MediaError::InvalidInput);
        }
        if self.state.phase == MediaPhase::Closed {
            return Err(MediaError::Closed);
        }
        if report.generation != self.request.generation || report.sequence != self.request.sequence
        {
            return Err(MediaError::Stale);
        }
        if self.closing() {
            match report.event {
                BackendEvent::Closed { result } => {
                    result.validate()?;
                    if self.backend_released {
                        return Ok(false);
                    }
                    self.record_close_result(result);
                    self.backend_released = true;
                    self.state.budget.decoder_scratch_bytes =
                        self.state.budget.decoder_scratch_bytes.map(|_| 0);
                    self.state.budget.gpu_bytes = self.state.budget.gpu_bytes.map(|_| 0);
                }
                BackendEvent::Failed { error } => self.record_error(error),
                _ => return Err(MediaError::Closed),
            }
            return Ok(true);
        }
        self.ensure_open()?;
        match report.event {
            BackendEvent::Opened { capabilities } => {
                validate_capabilities(&capabilities)?;
                self.state.capabilities = Some(capabilities);
                if self.state.phase == MediaPhase::Opening {
                    self.state.phase = MediaPhase::Ready;
                }
            }
            BackendEvent::Playback {
                phase,
                position_us,
                rate,
            } => {
                require_opened(&self.state)?;
                validate_position(&self.state, position_us)?;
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
                if self.state.phase != MediaPhase::Seeking {
                    self.state.phase = phase;
                }
                self.state.observed_position_us = Some(position_us);
                self.state.observed_rate = Some(rate);
            }
            BackendEvent::Seeked { position_us } => {
                require_opened(&self.state)?;
                validate_position(&self.state, position_us)?;
                if self.state.phase != MediaPhase::Seeking || self.request.target.seek_us.is_none()
                {
                    return Err(MediaError::InvalidInput);
                }
                self.state.observed_position_us = Some(position_us);
                // Play/pause remains backend-observed; seek completion alone is Ready.
                self.state.phase = MediaPhase::Ready;
            }
            BackendEvent::Presented { position_us } => {
                require_opened(&self.state)?;
                validate_position(&self.state, position_us)?;
                self.state.observed_position_us = Some(position_us);
                self.state.presented_reports = self.state.presented_reports.saturating_add(1);
            }
            BackendEvent::TracksSelected { audio, subtitle } => {
                require_opened(&self.state)?;
                validate_track(self, TrackKind::Audio, &audio)?;
                validate_track(self, TrackKind::Subtitle, &subtitle)?;
                self.state.observed_audio_track = audio;
                self.state.observed_subtitle_track = subtitle;
            }
            BackendEvent::Resources {
                decoder_scratch_bytes,
                gpu_bytes,
            } => {
                self.state.budget.decoder_scratch_bytes = decoder_scratch_bytes;
                self.state.budget.gpu_bytes = gpu_bytes;
            }
            BackendEvent::Unsupported => self.state.phase = MediaPhase::Unsupported,
            BackendEvent::Failed { error } => self.fail(error, cx),
            BackendEvent::Closed { .. } => return Err(MediaError::InvalidInput),
        }
        Ok(true)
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
