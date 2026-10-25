use super::state::{self, Data, REGISTRY, add, lock, next_id, now};
use super::*;
use crate::diagnostics::Outcome;
use std::{
    cell::RefCell,
    sync::{Arc, atomic::Ordering},
};
use tracing::instrument::WithSubscriber;

tokio::task_local! { static ASYNC_CONTEXT: Context; }
thread_local! { static SYNC_CONTEXT: RefCell<Option<Context>> = const { RefCell::new(None) }; }

/// Explicitly propagate across owned spawn/queue/blocking boundaries. An absent
/// context is a no-op; observation capacity never changes business admission.
#[derive(Clone, Default)]
pub struct Context {
    data: Option<Arc<Data>>,
    operation_id: u64,
}

pub fn current() -> Context {
    SYNC_CONTEXT
        .with(|value| value.borrow().clone())
        .unwrap_or_else(|| ASYNC_CONTEXT.try_with(Clone::clone).unwrap_or_default())
}

pub fn phase(phase: Phase, wait: WaitReason) -> PhaseGuard {
    current().phase(phase, wait)
}

pub fn record(counter: Counter, amount: u64) {
    current().record(counter, amount);
}

impl Context {
    pub fn scope<F: Future>(&self, future: F) -> impl Future<Output = F::Output> + use<F> {
        // Box before creating the async state machine: boxing inside an async
        // function would still capture the full child future in its initial state.
        let future = ASYNC_CONTEXT.scope(self.clone(), Box::pin(future));
        let dispatch = self.data.as_ref().map(|data| data.dispatch.clone());
        async move {
            match dispatch {
                Some(dispatch) => future.with_subscriber(dispatch).await,
                None => future.await,
            }
        }
    }

    pub fn scope_sync<T>(&self, operation: impl FnOnce() -> T) -> T {
        struct Reset(Option<Context>);
        impl Drop for Reset {
            fn drop(&mut self) {
                SYNC_CONTEXT.with(|value| *value.borrow_mut() = self.0.clone());
            }
        }
        let _reset = Reset(SYNC_CONTEXT.with(|value| value.replace(Some(self.clone()))));
        match &self.data {
            Some(data) => tracing::dispatcher::with_default(&data.dispatch, operation),
            None => operation(),
        }
    }

    /// Call exactly once after obtaining a durable claim, never from a queried
    /// prediction. A resumed durable attempt counts one retry, not attempt-1.
    pub fn claimed(&self, attempt: u64) {
        if let Some(data) = &self.data {
            data.attempt.store(attempt, Ordering::Relaxed);
            if attempt > 1 {
                self.record(Counter::RetryAttempts, 1);
            }
        }
    }

    pub fn record(&self, counter: Counter, amount: u64) {
        if amount == 0 {
            return;
        }
        if let Some(data) = &self.data {
            add(&data.counters[counter as usize], amount);
            self.progress();
        }
    }

    pub fn progress(&self) {
        if let Some(data) = &self.data {
            let time = now();
            data.progress.fetch_max(time, Ordering::Relaxed);
            let mut active = lock(&data.active);
            if let Some(phase) = active
                .iter_mut()
                .flatten()
                .find(|phase| phase.operation_id == self.operation_id)
            {
                phase.last_progress_us = time;
            }
        }
    }

    pub fn waiting(&self, wait: WaitReason) {
        if let Some(data) = &self.data {
            let mut active = lock(&data.active);
            if let Some(phase) = active
                .iter_mut()
                .flatten()
                .find(|phase| phase.operation_id == self.operation_id)
            {
                phase.wait = wait;
            }
        }
    }

    pub fn phase(&self, phase: Phase, wait: WaitReason) -> PhaseGuard {
        let mut context = self.clone();
        let started = now();
        let parent_id = self.operation_id;
        if let Some(data) = &self.data {
            context.operation_id = next_id();
            add(&data.phases[phase as usize].started, 1);
            let mut active = lock(&data.active);
            if let Some(slot) = active.iter_mut().find(|slot| slot.is_none()) {
                *slot = Some(ActivePhase {
                    operation_id: context.operation_id,
                    parent_id,
                    phase,
                    started_us: started,
                    last_progress_us: started,
                    wait,
                });
            } else {
                add(&data.omitted_active, 1);
            }
        }
        PhaseGuard {
            context,
            parent_id,
            phase,
            started,
            finished: false,
        }
    }
}

/// An observation of an owner, not an owner or cancellation token. Dropping
/// this guard reports unknown/interrupted, never successful drain.
pub struct Task {
    context: Context,
    task_id: u64,
    run_id: u64,
    finished: bool,
}

impl Task {
    /// Reuse a numeric task ID only while the caller still holds its existing
    /// admission entry. No persistent JobKey-to-ID registry is created.
    pub fn begin(kind: TaskKind, previous_task_id: Option<u64>) -> Self {
        let run_id = next_id();
        let task_id = previous_task_id.unwrap_or(run_id);
        let mut registry = lock(&REGISTRY);
        let data = if let Some(slot) = registry.active.iter_mut().find(|slot| slot.is_none()) {
            let data = Arc::new(Data::new(task_id, run_id, kind));
            *slot = Some(data.clone());
            Some(data)
        } else {
            registry.omitted = registry.omitted.saturating_add(1);
            None
        };
        Self {
            context: Context {
                data,
                operation_id: 0,
            },
            task_id,
            run_id,
            finished: false,
        }
    }

    pub fn task_id(&self) -> u64 {
        self.task_id
    }
    pub fn run_id(&self) -> u64 {
        self.run_id
    }
    pub fn context(&self) -> Context {
        self.context.clone()
    }

    pub fn finish(mut self, outcome: Outcome, drained: bool) {
        self.complete(outcome, drained);
    }

    fn complete(&mut self, outcome: Outcome, drained: bool) {
        self.finished = true;
        let Some(data) = &self.context.data else {
            return;
        };
        let snapshot = data.snapshot(Some(outcome), drained);
        {
            let mut registry = lock(&REGISTRY);
            if let Some(slot) = registry
                .active
                .iter_mut()
                .find(|slot| slot.as_ref().is_some_and(|data| data.run_id == self.run_id))
            {
                *slot = None;
            }
            if registry.completed.len() == MAX_COMPLETED_TASKS {
                registry.completed.pop_front();
                registry.evicted = registry.evicted.saturating_add(1);
            }
            registry.completed.push_back(snapshot.clone());
        }
        tracing::dispatcher::with_default(&data.dispatch, || {
            emit_task(&snapshot, "file_io.finished");
            // INFO retains bounded per-phase totals even when DEBUG is disabled
            // or the per-run detail event budget was exhausted.
            for phase in snapshot.phases.iter().filter(|phase| phase.started != 0) {
                tracing::info!(target: "weft.file_io", event = "file_io.phase_summary",
                    task_id = snapshot.task_id, run_id = snapshot.run_id,
                    attempt = snapshot.attempt, phase = ?phase.phase,
                    started = phase.started, succeeded = phase.succeeded,
                    failed = phase.failed, interrupted = phase.interrupted,
                    inclusive_us = phase.inclusive_us, drained = snapshot.drained);
            }
        });
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        if !self.finished {
            self.complete(Outcome::Interrupted, false);
        }
    }
}

pub struct PhaseGuard {
    context: Context,
    parent_id: u64,
    phase: Phase,
    started: u64,
    finished: bool,
}

impl PhaseGuard {
    pub fn context(&self) -> Context {
        self.context.clone()
    }

    pub fn observe<T, E>(
        self,
        future: impl Future<Output = Result<T, E>>,
    ) -> impl Future<Output = Result<T, E>> {
        // Capture the small scoped future, not the unboxed business future.
        let future = self.context.scope(future);
        async move {
            let result = future.await;
            self.finish(if result.is_ok() {
                Outcome::Succeeded
            } else {
                Outcome::Failed
            });
            result
        }
    }

    pub fn observe_sync<T, E>(self, operation: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        let result = self.context.scope_sync(operation);
        self.finish(if result.is_ok() {
            Outcome::Succeeded
        } else {
            Outcome::Failed
        });
        result
    }

    pub fn finish(mut self, outcome: Outcome) {
        self.complete(outcome);
    }

    fn complete(&mut self, outcome: Outcome) {
        self.finished = true;
        let Some(data) = &self.context.data else {
            return;
        };
        let elapsed = now().saturating_sub(self.started);
        let meter = &data.phases[self.phase as usize];
        add(&meter.elapsed, elapsed);
        add(
            match outcome {
                Outcome::Succeeded => &meter.succeeded,
                Outcome::Failed => &meter.failed,
                Outcome::Interrupted => &meter.interrupted,
            },
            1,
        );
        {
            let mut active = lock(&data.active);
            if let Some(slot) = active.iter_mut().find(|slot| {
                slot.as_ref()
                    .is_some_and(|value| value.operation_id == self.context.operation_id)
            }) {
                *slot = None;
            }
        }
        data.progress.fetch_max(now(), Ordering::Relaxed);
        let events = data
            .event_count
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < MAX_PHASE_EVENTS).then_some(count + 1)
            });
        if events.is_err() {
            add(&data.omitted_events, 1);
            return;
        }
        // `weft-host-logging`'s EventLayer intentionally does not inherit span fields.
        tracing::dispatcher::with_default(&data.dispatch, || {
            tracing::debug!(target: "weft.file_io", event = "file_io.phase",
            task_id = data.task_id, run_id = data.run_id,
            attempt = data.attempt.load(Ordering::Relaxed),
            operation_id = self.context.operation_id, parent_id = self.parent_id,
                phase = ?self.phase, outcome = ?outcome, inclusive_us = elapsed);
        });
    }
}

impl Drop for PhaseGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.complete(Outcome::Interrupted);
        }
    }
}

pub(super) fn emit_task(value: &TaskSnapshot, event: &'static str) {
    tracing::info!(target: "weft.file_io", event,
        task_id = value.task_id, run_id = value.run_id, kind = ?value.kind,
        attempt = value.attempt, started_us = value.started_us,
        last_progress_us = value.last_progress_us, elapsed_us = value.elapsed_us,
        outcome = ?value.outcome, drained = value.drained,
        received_bytes = value.count(Counter::ReceivedBytes),
        read_bytes = value.count(Counter::ReadBytes), write_bytes = value.count(Counter::WriteBytes),
        manifest_read_bytes = value.count(Counter::ManifestReadBytes),
        manifest_write_bytes = value.count(Counter::ManifestWriteBytes),
        whole_hash_bytes = value.count(Counter::WholeHashBytes),
        whole_hash_passes = value.count(Counter::WholeHashPasses),
        whole_hash_completed = value.count(Counter::WholeHashCompleted),
        chunk_hash_bytes = value.count(Counter::ChunkHashBytes),
        chunk_hash_passes = value.count(Counter::ChunkHashPasses),
        chunk_hash_completed = value.count(Counter::ChunkHashCompleted),
        copy_passes = value.count(Counter::CopyPasses), retries = value.count(Counter::RetryAttempts),
        dedup_hits = value.count(Counter::DedupHits), remote_acks = value.count(Counter::RemoteAcks),
        remote_ack_scope = "not_applicable",
        omitted_active_phases = value.omitted_active_phases,
        omitted_phase_events = value.omitted_phase_events);
}

/// Called by the existing host-requested diagnostics summary. At most 256
/// events per export; the host logger's own queue/drop bounds still apply.
pub fn emit_snapshot() {
    let snapshot = state::snapshot();
    let mut remaining = 255_usize;
    let mut omitted = 0_u64;
    for task in &snapshot.active {
        emit_task(task, "file_io.active");
        remaining -= 1;
    }
    for task in &snapshot.active {
        for phase in &task.active {
            if remaining == 0 {
                omitted += 1;
                continue;
            }
            remaining -= 1;
            tracing::info!(target: "weft.file_io", event = "file_io.active_phase",
                task_id = task.task_id, run_id = task.run_id, attempt = task.attempt,
                operation_id = phase.operation_id, parent_id = phase.parent_id,
                phase = ?phase.phase, started_us = phase.started_us,
                last_progress_us = phase.last_progress_us, wait = ?phase.wait);
        }
    }
    tracing::info!(target: "weft.file_io", event = "file_io.capacity",
        active = snapshot.active.len(), completed = snapshot.completed.len(),
        omitted_tasks = snapshot.omitted_tasks, evicted_completions = snapshot.evicted_completions,
        omitted_export_phases = omitted);
}
