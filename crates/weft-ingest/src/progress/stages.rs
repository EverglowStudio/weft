//! Producer-side timers are independent of the coalescing display snapshot.
//! A file writer, its provider and the publication queue may all overlap.
use super::*;
use crate::jobs::{PublicationEffect, PublicationReceipt};
use std::sync::atomic::{AtomicU64, Ordering};
use uuid::Uuid;

pub(super) struct RunTrace {
    job_id: String,
    run_id: Uuid,
    sequence: AtomicU64,
}

impl RunTrace {
    pub(super) fn new(job: &JobKey) -> Self {
        let job_id = match Uuid::parse_str(&job.command_id) {
            Ok(id) if !id.is_nil() && id.to_string() == job.command_id => id.to_string(),
            _ => safe_job_id(job),
        };
        Self {
            job_id,
            run_id: Uuid::now_v7(),
            sequence: AtomicU64::new(0),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Timer {
    id: Uuid,
    started: Instant,
    phase: ProgressPhase,
    operation: &'static str,
}

impl Timer {
    pub(crate) fn start(&self, progress: &ProgressState) {
        self.emit(
            progress,
            ProgressStageState::Running,
            self.started,
            None,
            None,
            None,
        );
    }

    pub(super) fn new(phase: ProgressPhase, operation: &'static str, started: Instant) -> Self {
        Self {
            id: Uuid::now_v7(),
            started,
            phase,
            operation,
        }
    }

    pub(super) fn emit(
        &self,
        progress: &ProgressState,
        state: ProgressStageState,
        now: Instant,
        error: Option<&Error>,
        publication: Option<&PublicationReceipt>,
        source_bytes: Option<u64>,
    ) {
        if !tracing::enabled!(target: "weft.ingest", tracing::Level::INFO) {
            return;
        }
        let shared = &progress.shared;
        let target = progress.target.as_deref().filter(|key| {
            key.len() == 64
                && key
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        });
        let attempt = shared.latest.borrow().attempt;
        let received = shared
            .tracker
            .lock()
            .expect("ingest progress tracker")
            .receipt(progress.target.as_deref())
            .0;
        let interrupted = error.is_some_and(Error::interrupted);
        let failure_kind = error.filter(|_| !interrupted).map(|e| e.failure().kind);
        let effect = publication.map(|receipt| match receipt.effect {
            PublicationEffect::Created => "created",
            PublicationEffect::Updated if receipt.replaced_at_ms.is_some() => "replaced",
            PublicationEffect::Updated => "updated",
            PublicationEffect::Unchanged => "unchanged",
        });
        let ready = publication.is_some_and(|receipt| receipt.object.file.is_some());
        // Release all progress locks before dispatch, including to reentrant subscribers.
        tracing::info!(
            target: "weft.ingest",
            event = "ingest.stage",
            job_id = %shared.trace.job_id,
            run_id = %shared.trace.run_id,
            sequence = shared.trace.sequence.fetch_add(1, Ordering::Relaxed) + 1,
            stage_id = %self.id,
            attempt,
            target_key = target,
            phase = self.phase.to_i32(),
            operation = self.operation,
            stage_state = state.to_i32(),
            duration_ms = elapsed_ms_at(self.started, now),
            received_bytes = received,
            source_download_bytes = source_bytes.filter(|_| state != ProgressStageState::Running),
            failed = error.is_some() && !interrupted,
            interrupted,
            skipped = matches!(self.operation, "publish" | "placement" | "exclude")
                && state == ProgressStageState::Unspecified && error.is_none(),
            unobserved = self.operation == "provider" && state == ProgressStageState::Unspecified && error.is_none(),
            failure_kind = failure_kind.as_ref().map(tracing::field::debug),
            publication_effect = effect,
            ready = ready.then_some(true),
        );
    }
}

#[must_use]
pub(crate) struct Stage {
    progress: ProgressState,
    timer: Timer,
    display: bool,
}

impl ProgressState {
    // Ordinary negative checks emit nothing. Defer the pair until the write
    // fence confirms the skip, retaining the elapsed time of the check.
    pub(crate) fn confirmed_exclusion(&self, checked_at: Instant) {
        let committed_at = Instant::now();
        let timer = Timer::new(ProgressPhase::Publish, "exclude", checked_at);
        timer.start(self);
        timer.emit(
            self,
            ProgressStageState::Unspecified,
            committed_at,
            None,
            None,
            None,
        );
    }

    pub(crate) fn stage(&self, phase: ProgressPhase, operation: &'static str) -> Stage {
        let stage = self.deferred_stage(phase, operation);
        stage.timer.start(self);
        stage
    }

    pub(crate) fn deferred_stage(&self, phase: ProgressPhase, operation: &'static str) -> Stage {
        let timer = Timer::new(phase, operation, Instant::now());
        Stage {
            progress: self.clone(),
            timer,
            display: false,
        }
    }

    pub(crate) fn visible_stage(&self, phase: ProgressPhase, operation: &'static str) -> Stage {
        self.phase(phase, ProgressStageState::Running);
        Stage {
            display: true,
            ..self.stage(phase, operation)
        }
    }
}

impl Stage {
    pub(crate) fn timer(&self) -> Timer {
        self.timer
    }

    pub(crate) fn finish(self, state: ProgressStageState) {
        let now = Instant::now();
        if self.display {
            self.progress.phase(self.timer.phase, state);
        }
        self.timer
            .emit(&self.progress, state, now, None, None, None);
    }

    pub(crate) fn published(self, receipt: Option<&PublicationReceipt>) {
        let state = match receipt {
            Some(r) if r.effect == PublicationEffect::Unchanged => ProgressStageState::Reused,
            Some(_) => ProgressStageState::Finished,
            // An exclusion inside the transaction has no publication receipt.
            None => ProgressStageState::Unspecified,
        };
        self.timer
            .emit(&self.progress, state, Instant::now(), None, receipt, None);
    }

    pub(crate) fn fail(self, error: &Error) {
        self.timer.emit(
            &self.progress,
            ProgressStageState::Unspecified,
            Instant::now(),
            Some(error),
            None,
            None,
        );
    }

    pub(crate) fn result<T>(self, result: &Result<T>) {
        match result {
            Ok(_) => self.finish(ProgressStageState::Finished),
            Err(error) => self.fail(error),
        }
    }

    pub(crate) fn observe_sync<T>(self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        let result = work();
        self.result(&result);
        result
    }

    pub(crate) async fn observe<T, E: Into<Error>>(
        self,
        work: impl Future<Output = std::result::Result<T, E>>,
    ) -> Result<T> {
        let result = work.await.map_err(Into::into);
        self.result(&result);
        result
    }
}

pub(super) struct ProviderTimer {
    identity: ProviderStageIdentity,
    pub(super) timer: Timer,
    pub(super) running: bool,
    pub(super) bytes: Option<u64>,
}

type Transition = (Timer, ProgressStageState, Option<u64>);

impl Tracker {
    // Only the current stage of each live provider call is retained. A lease
    // ending, or a newer stage replacing one, cannot prove business success.
    pub(super) fn provider_events(
        &mut self,
        target: &Option<Arc<str>>,
        update: &ProgressUpdate,
        now: Instant,
    ) -> [Option<Transition>; 2] {
        let mut events = [None, None];
        let (Some(invocation), Some(value)) = (&update.invocation, &update.progress) else {
            return events;
        };
        if !matches!(update.availability, ProgressAvailability::Available) {
            return events;
        }
        let (Some(phase), Some(state)) = (value.phase.as_known(), value.stage_state.as_known())
        else {
            return events;
        };
        let bytes = (phase == ProgressPhase::SourceDownload && value.unit == ProgressUnit::Bytes)
            .then_some(value.completed);
        let identity = ProviderStageIdentity {
            instance_id: invocation.instance_id.clone(),
            attempt: invocation.attempt,
            lease_id: invocation.lease_id,
            stage_instance: value.stage_instance,
        };
        if let Some(previous) = self.provider_timers.get_mut(target) {
            if previous.identity == identity && previous.timer.phase == phase {
                previous.bytes = bytes;
                if previous.running && state != ProgressStageState::Running {
                    previous.running = false;
                    events[0] = Some((previous.timer, state, bytes));
                }
                return events;
            }
            if previous.running {
                events[0] = Some((
                    previous.timer,
                    ProgressStageState::Unspecified,
                    previous.bytes,
                ));
            }
        }
        let timer = Timer::new(phase, "provider", now);
        self.provider_timers.insert(
            target.clone(),
            ProviderTimer {
                identity,
                timer,
                running: state == ProgressStageState::Running,
                bytes,
            },
        );
        events[1] = Some((timer, state, bytes));
        events
    }
}
