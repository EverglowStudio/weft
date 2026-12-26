//! The media owner is the only authority for admission and resident bytes.
//! A lease has two lifetimes: its operation ends on finish or drain, while
//! the resident bytes remain charged until the external owner releases them.
use crate::*;
use rust_state::{Context, Feature, Input, TaskId};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Control {
    pub state: MediaState,
    pub request: BackendRequest,
    allocations: BTreeMap<TaskId, Allocation>,
    prefetch_compressed: u64,
    prefetch_decoded: u64,
    subtitle_disabled: bool,
    pub backend_attached: bool,
    pub backend_released: bool,
    pub close_report: MediaCloseResult,
    source_close: Option<TaskId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Allocation {
    generation: Generation,
    kind: ResourceKind,
    priority: WorkPriority,
    bytes: u64,
    working: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Intent {
    Command(MediaCommand),
    Attach,
    Backend(Box<BackendReport>),
    Renewed(Generation),
    Failed(Generation, MediaError),
    Reserve(Generation, ResourceKind, u64, WorkPriority),
    Shrink(TaskId, u64),
    Drained { id: TaskId, release: bool },
    Release(TaskId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Work {
    Process(Generation),
    CloseSource(Generation),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Reply {
    Finished {
        generation: Generation,
        release: bool,
    },
    Closed(Generation, MediaResult<()>),
}

pub(crate) type Decisions<'a> = Context<'a, Work, MediaError>;

impl Feature for Control {
    const SCHEMA: &'static str = "weft.media.session.v1";
    type Intent = Intent;
    type Work = Work;
    type ExpectedReply = Work;
    type Reply = Reply;
    type View = Arc<MediaState>;
    type Fact = MediaError;
    type Metric = std::convert::Infallible;

    fn expected(work: &Work) -> Work {
        *work
    }

    fn accepts(&self, id: TaskId, expected: &Work, reply: &Reply) -> bool {
        match (expected, reply) {
            (Work::Process(g), Reply::Finished { generation, .. }) => {
                g == generation
                    && self
                        .allocations
                        .get(&id)
                        .is_some_and(|a| a.working && a.generation == *g)
            }
            (Work::CloseSource(g), Reply::Closed(generation, _)) => {
                g == generation && self.source_close == Some(id)
            }
            _ => false,
        }
    }

    fn view(&self) -> Arc<MediaState> {
        Arc::new(self.state.clone())
    }

    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Decisions<'_>) {
        let sequence = self.request.sequence;
        match self.apply(input, cx) {
            Err(error) => cx.fact(error),
            Ok(false) => return,
            Ok(true) => {
                if self.request.sequence != sequence {
                    self.state.desired = self.request.target.clone();
                }
                self.state.sequence = self.state.sequence.saturating_add(1);
            }
        }
        if self.state.phase == MediaPhase::Closing
            && self.source_close.is_none()
            && self.state.budget.in_flight == 0
            && self.allocations.is_empty()
            && self.backend_released
        {
            self.source_close = Some(cx.run(Work::CloseSource(self.state.generation)));
        }
    }

    fn check(&self) -> Result<(), &'static str> {
        let mut usage = BudgetUsage {
            decoder_scratch_bytes: self.state.budget.decoder_scratch_bytes,
            gpu_bytes: self.state.budget.gpu_bytes,
            ..Default::default()
        };
        let mut prefetch = [0, 0];
        for a in self.allocations.values() {
            usage.resources += 1;
            usage.in_flight += u32::from(a.working);
            if a.priority == WorkPriority::AdjacentPrefetch {
                usage.prefetch_in_flight += u32::from(a.working);
                prefetch[a.kind as usize] += a.bytes;
            }
            match a.kind {
                ResourceKind::Compressed => usage.compressed_bytes += a.bytes,
                ResourceKind::Decoded => usage.decoded_bytes += a.bytes,
            }
        }
        if usage != self.state.budget
            || prefetch != [self.prefetch_compressed, self.prefetch_decoded]
            || usage.compressed_bytes > COMPRESSED_BUDGET_BYTES
            || usage.decoded_bytes > DECODED_BUDGET_BYTES
            || usage.resources as usize > MAX_RESOURCES
            || usage.in_flight as usize > MAX_IN_FLIGHT
            || usage.prefetch_in_flight as usize > MAX_PREFETCH_IN_FLIGHT
        {
            return Err("media.budget");
        }
        if (self.source_close.is_some() || self.state.phase == MediaPhase::Closed)
            && (!self.allocations.is_empty() || !self.backend_released)
        {
            return Err("media.close.dependencies");
        }
        Ok(())
    }
}

impl MediaSession {
    /// A missing track allows the initial backend default until explicitly disabled.
    /// Keep this decision across coalesced requests, including seeks and audio changes.
    pub fn subtitles_disabled(&self, generation: Generation) -> bool {
        let owner = self.shared.lock();
        let control = owner.hub.state();
        control.request.generation == generation && control.subtitle_disabled
    }
}

impl Control {
    fn apply(&mut self, input: &Input<Intent, Reply>, cx: &mut Decisions<'_>) -> MediaResult<bool> {
        let intent = match input {
            Input::Send(intent) => intent,
            Input::Receive { id, reply } => {
                match reply {
                    Reply::Finished { release, .. } => self.finish(*id, *release),
                    Reply::Closed(_, result) => {
                        self.source_close = None;
                        if let Err(error) = result {
                            self.record_error(error.clone());
                        }
                        self.state.close_result = Some(self.close_report.clone());
                        self.state.phase = MediaPhase::Closed;
                    }
                }
                return Ok(true);
            }
        };
        match intent {
            Intent::Command(MediaCommand::Close) => {
                if self.closing() {
                    return Ok(false);
                }
                if let Err(error) = self.invalidate(cx) {
                    self.record_error(error);
                }
                self.request.sequence = self.request.sequence.saturating_add(1);
                self.request.target.intent = PlaybackIntent::Closed;
                self.state.phase = MediaPhase::Closing;
            }
            Intent::Command(command) => self.command(command.clone(), cx)?,
            Intent::Attach => {
                self.ensure_open()?;
                if self.backend_attached {
                    return Err(MediaError::Busy);
                }
                self.backend_attached = true;
                self.backend_released = false;
                return Ok(false);
            }
            Intent::Backend(report) => return self.backend((**report).clone(), cx),
            Intent::Renewed(generation) => {
                self.ensure_current(*generation)?;
                self.state.source_renewals = self.state.source_renewals.saturating_add(1);
            }
            Intent::Failed(generation, error) => {
                if matches!(
                    error,
                    MediaError::Cancelled
                        | MediaError::Stale
                        | MediaError::Busy
                        | MediaError::Closed
                        | MediaError::Unsupported
                ) || self.state.phase == MediaPhase::Closed
                    || (!self.closing() && *generation != self.state.generation)
                {
                    return Ok(false);
                }
                self.fail(error.clone(), cx);
            }
            Intent::Reserve(generation, kind, bytes, priority) => {
                self.reserve(*generation, *kind, *bytes, *priority, cx)?;
            }
            Intent::Shrink(id, bytes) => {
                let Some(a) = self.allocations.get_mut(id) else {
                    return Ok(false);
                };
                if *bytes >= a.bytes {
                    return Ok(false);
                }
                let removed = a.bytes - *bytes;
                a.bytes = *bytes;
                let (kind, priority) = (a.kind, a.priority);
                self.subtract(kind, priority, removed);
            }
            Intent::Drained { id, release } => {
                if !cx.drained(*id) {
                    return Ok(false);
                }
                self.finish(*id, *release);
            }
            Intent::Release(id) => {
                if self.allocations.get(id).is_none_or(|a| a.working) {
                    return Ok(false);
                }
                self.release(*id);
            }
        }
        Ok(true)
    }

    fn reserve(
        &mut self,
        generation: Generation,
        kind: ResourceKind,
        bytes: u64,
        priority: WorkPriority,
        cx: &mut Decisions<'_>,
    ) -> MediaResult<()> {
        if bytes == 0 {
            return Err(MediaError::InvalidInput);
        }
        self.ensure_current(generation)?;
        let limit = match kind {
            ResourceKind::Compressed => COMPRESSED_BUDGET_BYTES,
            ResourceKind::Decoded => DECODED_BUDGET_BYTES,
        };
        let (&mut used, &mut prefetched) = self.counters(kind);
        let budget = &self.state.budget;
        let no_capacity = bytes > limit.saturating_sub(used)
            || budget.in_flight as usize >= MAX_IN_FLIGHT
            || budget.resources as usize >= MAX_RESOURCES;
        let blocked = priority == WorkPriority::AdjacentPrefetch
            && (budget.prefetch_in_flight as usize >= MAX_PREFETCH_IN_FLIGHT
                || bytes > (limit / 2).saturating_sub(prefetched));
        if no_capacity || blocked {
            if priority == WorkPriority::Visible {
                for (&id, a) in &self.allocations {
                    if a.working && a.priority == WorkPriority::AdjacentPrefetch {
                        cx.drain(id);
                    }
                }
            }
            return Err(MediaError::Busy);
        }
        let id = cx.run(Work::Process(generation));
        self.allocations.insert(
            id,
            Allocation {
                generation,
                kind,
                priority,
                bytes,
                working: true,
            },
        );
        self.state.budget.in_flight += 1;
        self.state.budget.resources += 1;
        let (used, prefetched) = self.counters(kind);
        *used += bytes;
        if priority == WorkPriority::AdjacentPrefetch {
            *prefetched += bytes;
            self.state.budget.prefetch_in_flight += 1;
        }
        Ok(())
    }

    fn finish(&mut self, id: TaskId, release: bool) {
        let Some(a) = self.allocations.get_mut(&id) else {
            return;
        };
        if !a.working {
            return;
        }
        a.working = false;
        self.state.budget.in_flight -= 1;
        if a.priority == WorkPriority::AdjacentPrefetch {
            self.state.budget.prefetch_in_flight -= 1;
        }
        if release {
            self.release(id);
        }
    }

    fn release(&mut self, id: TaskId) {
        if let Some(a) = self.allocations.remove(&id) {
            self.subtract(a.kind, a.priority, a.bytes);
            self.state.budget.resources -= 1;
        }
    }

    fn subtract(&mut self, kind: ResourceKind, priority: WorkPriority, bytes: u64) {
        let (used, prefetched) = self.counters(kind);
        *used -= bytes;
        if priority == WorkPriority::AdjacentPrefetch {
            *prefetched -= bytes;
        }
    }

    fn counters(&mut self, kind: ResourceKind) -> (&mut u64, &mut u64) {
        match kind {
            ResourceKind::Compressed => (
                &mut self.state.budget.compressed_bytes,
                &mut self.prefetch_compressed,
            ),
            ResourceKind::Decoded => (
                &mut self.state.budget.decoded_bytes,
                &mut self.prefetch_decoded,
            ),
        }
    }

    pub fn ensure_current(&self, generation: Generation) -> MediaResult<()> {
        self.ensure_open()?;
        if self.state.generation != generation {
            return Err(MediaError::Stale);
        }
        Ok(())
    }

    pub fn closing(&self) -> bool {
        matches!(self.state.phase, MediaPhase::Closing | MediaPhase::Closed)
    }

    pub fn fail(&mut self, error: MediaError, cx: &mut Decisions<'_>) {
        self.record_error(error);
        if !self.closing() {
            if let Err(error) = self.invalidate(cx) {
                self.record_error(error);
            }
            self.request.sequence = self.request.sequence.saturating_add(1);
            self.request.target.intent = PlaybackIntent::Paused;
            self.request.target.seek_us = None;
            self.state.phase = MediaPhase::Failed;
        }
    }

    pub fn new(descriptor: SourceDescriptor) -> Self {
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
        Self {
            state,
            request,
            allocations: BTreeMap::new(),
            prefetch_compressed: 0,
            prefetch_decoded: 0,
            subtitle_disabled: false,
            backend_attached: false,
            backend_released: true,
            close_report: MediaCloseResult::default(),
            source_close: None,
        }
    }

    fn command(&mut self, command: MediaCommand, cx: &mut Decisions<'_>) -> MediaResult<()> {
        self.ensure_open()?;
        let sequence = self
            .request
            .sequence
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        match command {
            MediaCommand::Play => self.request.target.intent = PlaybackIntent::Playing,
            MediaCommand::Pause => self.request.target.intent = PlaybackIntent::Paused,
            MediaCommand::Seek { position_us } => {
                if position_us > i64::MAX as u64
                    || self
                        .state
                        .capabilities
                        .as_ref()
                        .and_then(|caps| caps.duration_us)
                        .is_some_and(|duration| position_us > duration)
                {
                    return Err(MediaError::InvalidInput);
                }
                self.invalidate(cx)?;
                self.request.target.seek_us = Some(position_us);
                self.state.phase = MediaPhase::Seeking;
                self.state.observed_position_us = None;
            }
            MediaCommand::SetRate { rate } => {
                validate_rate(rate)?;
                self.request.target.rate = rate;
            }
            MediaCommand::SelectTrack { kind, id } => {
                validate_track(self, kind, &id)?;
                let seeking = self.state.phase == MediaPhase::Seeking;
                self.invalidate(cx)?;
                if !seeking {
                    self.request.target.seek_us = None;
                }
                match kind {
                    TrackKind::Audio => self.request.target.audio_track = id,
                    TrackKind::Subtitle => {
                        self.subtitle_disabled = id.is_none();
                        self.request.target.subtitle_track = id;
                    }
                }
            }
            MediaCommand::Close => unreachable!(),
        }
        self.request.sequence = sequence;
        Ok(())
    }

    pub(crate) fn ensure_open(&self) -> MediaResult<()> {
        if self.closing() {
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

    pub(crate) fn invalidate(&mut self, cx: &mut Decisions<'_>) -> MediaResult<()> {
        let generation = self
            .state
            .generation
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        for (&id, a) in &self.allocations {
            if a.working {
                cx.drain(id);
            }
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

pub(crate) fn validate_track(
    core: &Control,
    kind: TrackKind,
    id: &Option<String>,
) -> MediaResult<()> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::{Admission, Effect, Hub, Recorder};
    use std::num::NonZeroUsize;

    fn control() -> Control {
        Control::new(SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: "fixture".into(),
                version: "one".into(),
            },
            size: 16,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        })
    }

    #[test]
    fn release_and_backend_ack_must_both_follow_withdrawal_before_source_close() {
        for backend_first in [true, false] {
            let mut tape = Recorder::new(control(), NonZeroUsize::new(24).unwrap());
            let _ = tape.send(Intent::Attach);
            let reserved = tape.send(Intent::Reserve(
                1,
                ResourceKind::Compressed,
                16,
                WorkPriority::Visible,
            ));
            let [
                Effect::Run {
                    id,
                    work: Work::Process(1),
                },
            ] = reserved.step.effects.as_slice()
            else {
                panic!("no lease")
            };
            let id = *id;
            let rejected = tape.receive(id, Reply::Closed(1, Ok(())));
            assert_eq!(rejected.step.admission, Admission::InvalidReply);
            let closing = tape.send(Intent::Command(MediaCommand::Close));
            assert_eq!(closing.view.phase, MediaPhase::Closing);
            assert_eq!(closing.step.effects, [Effect::Cancel { id }]);
            assert!(tape.store().draining().contains(&id));
            let late = tape.receive(
                id,
                Reply::Finished {
                    generation: 1,
                    release: true,
                },
            );
            assert_eq!(late.step.admission, Admission::Stale);
            assert_eq!(late.view.budget.resources, 1);
            let drained = tape.send(Intent::Drained { id, release: false });
            assert_eq!(drained.view.budget.in_flight, 0);
            assert_eq!(drained.view.budget.compressed_bytes, 16);
            let ack = Intent::Backend(Box::new(BackendReport {
                sequence: 2,
                generation: 2,
                event: BackendEvent::Closed {
                    result: MediaCloseResult::default(),
                },
            }));
            let release = Intent::Release(id);
            let (first, second) = if backend_first {
                (ack, release)
            } else {
                (release, ack)
            };
            assert!(tape.send(first).step.effects.is_empty());
            let ready = tape.send(second);
            let [
                Effect::Run {
                    id: close,
                    work: Work::CloseSource(2),
                },
            ] = ready.step.effects.as_slice()
            else {
                panic!("no close")
            };
            assert!(
                tape.send(Intent::Command(MediaCommand::Close))
                    .step
                    .effects
                    .is_empty()
            );
            assert_eq!(
                tape.receive(*close, Reply::Closed(1, Ok(())))
                    .step
                    .admission,
                Admission::InvalidReply
            );
            let closed = tape.receive(*close, Reply::Closed(2, Err(MediaError::Io)));
            assert_eq!(closed.view.phase, MediaPhase::Closed);
            assert_eq!(closed.view.budget, BudgetUsage::default());
            assert_eq!(
                closed.view.close_result.as_ref().unwrap().first_error,
                Some(MediaError::Io)
            );
            assert_eq!(
                tape.finish().replay().unwrap().state.phase,
                MediaPhase::Closed
            );
        }
    }

    #[test]
    fn preemption_stays_charged_until_drain_and_is_idempotent() {
        let mut hub = Hub::new(control());
        let reserve = |bytes, priority| {
            Input::Send(Intent::Reserve(1, ResourceKind::Decoded, bytes, priority))
        };
        let prefetch = hub.apply(reserve(64, WorkPriority::AdjacentPrefetch), 0);
        let [Effect::Run { id, .. }] = prefetch.step.effects.as_slice() else {
            panic!("no prefetch")
        };
        let full = || reserve(DECODED_BUDGET_BYTES, WorkPriority::Visible);
        let busy = hub.apply(full(), 1);
        assert_eq!(busy.step.facts, [MediaError::Busy]);
        assert_eq!(busy.step.effects, [Effect::Cancel { id: *id }]);
        assert_eq!(busy.view.budget.decoded_bytes, 64);
        assert!(hub.apply(full(), 2).step.effects.is_empty());
        let drained = || {
            Input::Send(Intent::Drained {
                id: *id,
                release: true,
            })
        };
        assert_eq!(hub.apply(drained(), 3).view.budget, BudgetUsage::default());
        assert!(!hub.apply(drained(), 4).changed);
        let success = hub.apply(full(), 5);
        let [Effect::Run { id, .. }] = success.step.effects.as_slice() else {
            panic!("no replacement")
        };
        let done = hub.complete(
            *id,
            Reply::Finished {
                generation: 1,
                release: true,
            },
            6,
        );
        assert_eq!(done.view.budget, BudgetUsage::default());
        assert!(hub.store().check().is_ok());
        assert!(hub.pending().is_empty() && hub.draining().is_empty());
    }
}
