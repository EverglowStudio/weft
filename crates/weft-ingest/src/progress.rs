use crate::{Error, JobKey, JobRecord, JobState, Result};
use std::{future::Future, sync::Arc};
use tokio::sync::watch;
use weft_plugin_host::{
    Attempt, ProgressAvailability, ProgressReceiver, ProgressSink, ProgressUpdate,
};
use weft_plugin_sdk::{
    PROGRESS_INTERVAL, Progress, ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit,
};

/// Result of the original `weft-ingest` owner, including its completion observer. Outer
/// route/media owners must still await their own close before product success.
#[derive(Clone, Debug)]
pub enum ProgressOutcome {
    Unobserved,
    Running,
    Draining,
    Succeeded,
    Interrupted,
    Failed(Error),
}

impl ProgressOutcome {
    fn terminal(&self) -> bool {
        matches!(
            self,
            Self::Unobserved | Self::Succeeded | Self::Interrupted | Self::Failed(_)
        )
    }
}

#[derive(Clone, Debug)]
pub struct ProgressSnapshot {
    pub job: JobKey,
    pub execution_node_id: String,
    pub attempt: Option<u64>,
    pub target_key: Option<String>,
    pub sequence: u64,
    /// Current display stage. Provider counters and writer receipts are never summed.
    pub stage: Option<Progress>,
    pub provider: Option<ProgressUpdate>,
    pub received_bytes: u64,
    pub received_total: Option<u64>,
    pub durable_state: Option<JobState>,
    pub outcome: ProgressOutcome,
}

/// A coalescing reader of one admitted run. Drop never cancels the run. A new
/// admission/restart requires a fresh runtime lookup; no history is replayed.
pub struct ProgressStream {
    latest: watch::Receiver<ProgressSnapshot>,
    initial: bool,
    terminal: bool,
    next: tokio::time::Instant,
}
impl ProgressStream {
    pub fn latest(&self) -> ProgressSnapshot {
        self.latest.borrow().clone()
    }
    pub async fn message(&mut self) -> Option<ProgressSnapshot> {
        if self.terminal {
            return None;
        }
        if !self.initial {
            self.latest.changed().await.ok()?;
            tokio::time::sleep_until(self.next).await;
        }
        self.initial = false;
        let value = self.latest.borrow_and_update().clone();
        self.terminal = value.outcome.terminal();
        self.next = tokio::time::Instant::now() + PROGRESS_INTERVAL;
        Some(value)
    }
}

#[derive(Clone)]
pub(crate) struct ProgressState(Arc<watch::Sender<ProgressSnapshot>>);
impl ProgressState {
    pub fn new(job: JobKey, node: String, running: bool) -> Self {
        Self(Arc::new(
            watch::channel(ProgressSnapshot {
                job,
                execution_node_id: node,
                attempt: None,
                target_key: None,
                sequence: 0,
                stage: None,
                provider: None,
                received_bytes: 0,
                received_total: None,
                durable_state: None,
                outcome: if running {
                    ProgressOutcome::Running
                } else {
                    ProgressOutcome::Unobserved
                },
            })
            .0,
        ))
    }
    pub fn latest(&self) -> ProgressSnapshot {
        self.0.borrow().clone()
    }
    pub fn control(&self) -> Self {
        let mut snapshot = self.latest();
        snapshot.outcome = ProgressOutcome::Draining;
        snapshot.sequence = snapshot.sequence.saturating_add(1);
        Self(Arc::new(watch::channel(snapshot).0))
    }
    pub fn subscribe(&self) -> ProgressStream {
        ProgressStream {
            latest: self.0.subscribe(),
            initial: true,
            terminal: false,
            next: tokio::time::Instant::now(),
        }
    }
    fn update(&self, update: impl FnOnce(&mut ProgressSnapshot)) {
        self.0.send_modify(|snapshot| {
            update(snapshot);
            snapshot.sequence = snapshot.sequence.saturating_add(1);
        });
    }
    pub fn claimed(&self, attempt: u64) {
        self.update(|s| {
            s.attempt = Some(attempt);
            s.durable_state = Some(JobState::Running);
        });
    }
    pub fn durable(&self, state: JobState) {
        self.update(|s| s.durable_state = Some(state));
    }
    pub fn draining(&self) {
        self.update(|s| {
            if !s.outcome.terminal() {
                s.outcome = ProgressOutcome::Draining;
            }
        });
    }
    pub fn finish(&self, result: &Result<JobRecord>) {
        self.update(|s| {
            if let Ok(record) = result {
                s.durable_state = Some(record.state());
            }
            s.outcome = match result {
                Ok(record) if matches!(record.state(), JobState::Cancelled | JobState::Paused) => {
                    ProgressOutcome::Interrupted
                }
                Ok(_) => ProgressOutcome::Succeeded,
                Err(error) if error.interrupted() => ProgressOutcome::Interrupted,
                Err(error) => ProgressOutcome::Failed(error.clone()),
            };
        });
    }
    pub fn target(&self, target: Option<&str>) {
        self.update(|s| {
            s.target_key = target.map(str::to_owned);
            s.stage = None;
            s.provider = None;
            s.received_bytes = 0;
            s.received_total = None;
        });
    }
    pub fn phase(&self, phase: ProgressPhase, state: ProgressStageState) {
        self.update(|s| {
            let provider_stage = s.provider.as_ref().and_then(|p| p.progress.as_ref());
            let stage_instance = match &s.stage {
                Some(stage)
                    if Some(stage) != provider_stage
                        && stage.phase == phase
                        && stage.unit == ProgressUnit::None
                        && (state != ProgressStageState::Running
                            || stage.stage_state == ProgressStageState::Running) =>
                {
                    stage.stage_instance
                }
                Some(stage) => s.sequence.max(stage.stage_instance).saturating_add(1),
                _ => s.sequence.saturating_add(1),
            };
            // Local stage IDs come from this projection's next sequence, and
            // must not alias a counted provider stage whose unit just changed.
            s.sequence = s.sequence.max(stage_instance.saturating_sub(1));
            s.stage = Some(Progress {
                stage_instance,
                phase: phase.into(),
                unit: ProgressUnit::None.into(),
                total_kind: ProgressTotalKind::Unknown.into(),
                stage_state: state.into(),
                ..Default::default()
            });
        });
    }
    pub fn transfer(&self, completed: u64, total: u64) {
        self.update(|s| {
            s.received_bytes = completed;
            s.received_total = Some(total);
            // Keep the provider's current processing stage through its whole
            // invocation. Writer admission is a separate receipt, not another
            // source download. It never flips the display on each data chunk.
            if s.provider
                .as_ref()
                .is_some_and(|p| !p.finished && p.progress.is_some())
            {
                return;
            }
            let provider_stage = s.provider.as_ref().and_then(|p| p.progress.as_ref());
            let stage_instance = match &s.stage {
                Some(stage)
                    if Some(stage) != provider_stage
                        && stage.phase == ProgressPhase::Transfer
                        && stage.unit == ProgressUnit::Bytes
                        && stage.total == Some(total) =>
                {
                    stage.stage_instance
                }
                Some(stage) => s.sequence.max(stage.stage_instance).saturating_add(1),
                _ => s.sequence.saturating_add(1),
            };
            s.sequence = s.sequence.max(stage_instance.saturating_sub(1));
            s.stage = Some(Progress {
                stage_instance,
                phase: ProgressPhase::Transfer.into(),
                unit: ProgressUnit::Bytes.into(),
                completed,
                total: Some(total),
                total_kind: ProgressTotalKind::Exact.into(),
                stage_state: ProgressStageState::Running.into(),
                ..Default::default()
            });
        });
    }
    pub fn provider_attempt(&self, attempt: &Attempt) -> (Attempt, ProgressReceiver) {
        let (sink, receiver) = ProgressSink::channel();
        self.update(|s| s.provider = None);
        (attempt.with_progress(sink), receiver)
    }
    fn provider(&self, update: ProgressUpdate) {
        self.0.send_if_modified(|s| {
            let Some(invocation) = &update.invocation else {
                return false;
            };
            if s.attempt != Some(invocation.attempt)
                || s.job.request_id().ok().as_ref() != Some(&invocation.request_id)
            {
                return false;
            }
            if let Some(previous) = &s.provider
                && previous.sequence >= update.sequence
            {
                return false;
            }
            if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
                s.stage = None;
            } else if let Some(value) = &update.progress {
                s.stage = Some(value.clone());
            }
            s.provider = Some(update);
            s.sequence = s.sequence.saturating_add(1);
            true
        });
    }
    /// Poll progress inside the original pipeline future. No monitor task, second
    /// start, claim, callback or slot is introduced. The future still owns IO.
    pub async fn observe<T>(
        &self,
        mut receiver: ProgressReceiver,
        work: impl Future<Output = T>,
    ) -> T {
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                value = &mut work => { self.provider(receiver.latest()); return value; },
                Some(value) = receiver.changed() => self.provider(value),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::Invocation;

    #[test]
    fn local_completion_does_not_relabel_a_providers_counted_stage() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "counted".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::new(job, "execution-node".into(), true);
        progress.claimed(1);
        progress.provider(ProgressUpdate {
            invocation: Some(Invocation {
                request_id,
                attempt: 1,
                lease_id: 1,
                instance_id: "instance".into(),
                ..Default::default()
            }),
            sequence: 1,
            progress: Some(Progress {
                stage_instance: 9,
                phase: ProgressPhase::Resolve.into(),
                unit: ProgressUnit::Items.into(),
                completed: 1,
                total: Some(2),
                total_kind: ProgressTotalKind::Exact.into(),
                stage_state: ProgressStageState::Running.into(),
                ..Default::default()
            }),
            availability: ProgressAvailability::Available,
            finished: true,
        });
        progress.phase(ProgressPhase::Resolve, ProgressStageState::Finished);
        let current = progress.latest();
        let sequence = current.sequence;
        let local = current.stage.unwrap();
        let provider = current.provider.unwrap().progress.unwrap();
        assert!(local.stage_instance > provider.stage_instance);
        assert_eq!(local.stage_instance, sequence);
        assert_eq!(local.unit, ProgressUnit::None);
        assert_eq!(provider.unit, ProgressUnit::Items);
        assert_eq!(provider.completed, 1);
        assert_eq!(provider.total, Some(2));
    }
}
