use crate::{Error, JobKey, JobRecord, JobSnapshot, JobState, Result};
use std::{future::Future, sync::Arc};
use tokio::sync::watch;
use weft_plugin_host::{
    Attempt, ProgressAvailability, ProgressReceiver, ProgressSink, ProgressUpdate,
};
use weft_plugin_sdk::{
    Progress, ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit,
};
use weft_storage::jobs::{JobTransfer, SourceTarget};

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
    pub bytes_done_total: u64,
    pub bytes_retried: u64,
    pub bytes_total: Option<u64>,
    pub total_kind: ProgressTotalKind,
    pub targets_done: u64,
    pub targets_known: u64,
    pub targets_final: bool,
    pub restored: bool,
    /// Whole-job percentage, available when a nonzero denominator is known.
    pub percent: Option<u8>,
    pub durable_state: Option<JobState>,
    files_without_size: u64,
    known_bytes: u64,
    pub outcome: ProgressOutcome,
}

impl ProgressSnapshot {
    fn apply_transfer(&mut self, transfer: &JobTransfer, published: u64, has_root: bool) {
        self.bytes_done_total = transfer.bytes_done_total;
        self.bytes_retried = transfer.bytes_retried;
        self.targets_known = transfer.files_known;
        self.targets_done = published;
        self.known_bytes = transfer.known_bytes;
        self.files_without_size = transfer.files_without_size;
        self.targets_final = has_root && transfer.directories_pending == 0;
    }

    /// Reconstruct durable counters without claiming the job or inventing a live provider stage.
    pub fn restored(record: &JobRecord, node: String, transfer: &JobTransfer) -> Self {
        let progress = ProgressState::new(record.key().clone(), node, false);
        progress.update(|s| {
            let (published, has_root) = match record {
                JobRecord::Full(job) => (job.published_files, job.root_target.is_some()),
                JobRecord::Compacting(job) | JobRecord::Compacted(job) => {
                    (job.published_files, true)
                }
            };
            s.durable_state = Some(record.state());
            s.restored = has_root;
            s.apply_transfer(transfer, published, has_root);
        });
        let mut snapshot = progress.latest();
        if record.state() == JobState::Completed {
            snapshot.percent = Some(100);
        }
        snapshot
    }
}

/// A coalescing reader of one admitted run. Drop never cancels the run. A new
/// admission/restart requires a fresh runtime lookup; no history is replayed.
pub struct ProgressStream {
    latest: watch::Receiver<ProgressSnapshot>,
    initial: bool,
    terminal: bool,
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
        }
        self.initial = false;
        let value = self.latest.borrow_and_update().clone();
        self.terminal = value.outcome.terminal();
        Some(value)
    }
}

#[derive(Clone)]
pub(crate) struct ProgressState {
    latest: Arc<watch::Sender<ProgressSnapshot>>,
    target: Option<Arc<str>>,
}
impl ProgressState {
    pub fn new(job: JobKey, node: String, running: bool) -> Self {
        Self {
            target: None,
            latest: Arc::new(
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
                    bytes_done_total: 0,
                    bytes_retried: 0,
                    bytes_total: None,
                    total_kind: ProgressTotalKind::Unknown,
                    targets_done: 0,
                    targets_known: 0,
                    targets_final: false,
                    restored: false,
                    percent: None,
                    files_without_size: 0,
                    known_bytes: 0,
                    durable_state: None,
                    outcome: if running {
                        ProgressOutcome::Running
                    } else {
                        ProgressOutcome::Unobserved
                    },
                })
                .0,
            ),
        }
    }
    pub fn latest(&self) -> ProgressSnapshot {
        self.latest.borrow().clone()
    }
    pub fn control(&self) -> Self {
        let mut snapshot = self.latest();
        snapshot.outcome = ProgressOutcome::Draining;
        snapshot.sequence = snapshot.sequence.saturating_add(1);
        Self {
            latest: Arc::new(watch::channel(snapshot).0),
            target: None,
        }
    }
    pub fn subscribe(&self) -> ProgressStream {
        ProgressStream {
            latest: self.latest.subscribe(),
            initial: true,
            terminal: false,
        }
    }
    pub fn for_target(&self, key: &str) -> Self {
        Self {
            latest: self.latest.clone(),
            target: Some(Arc::from(key)),
        }
    }

    fn select_target(&self, s: &mut ProgressSnapshot) {
        if let Some(key) = self.target.as_deref()
            && s.target_key.as_deref() != Some(key)
        {
            s.target_key = Some(key.into());
            s.stage = None;
            s.provider = None;
            s.received_bytes = 0;
            s.received_total = None;
        }
    }

    fn update(&self, update: impl FnOnce(&mut ProgressSnapshot)) {
        self.latest.send_modify(|snapshot| {
            self.select_target(snapshot);
            update(snapshot);
            snapshot.total_kind = if snapshot.targets_final && snapshot.files_without_size == 0 {
                ProgressTotalKind::Exact
            } else if snapshot.known_bytes != 0 {
                ProgressTotalKind::Estimated
            } else {
                ProgressTotalKind::Unknown
            };
            snapshot.bytes_total = (snapshot.total_kind != ProgressTotalKind::Unknown)
                .then_some(snapshot.known_bytes.max(snapshot.bytes_done_total));
            snapshot.percent = if matches!(snapshot.outcome, ProgressOutcome::Succeeded)
                && snapshot.durable_state == Some(JobState::Completed)
            {
                Some(100)
            } else {
                snapshot
                    .bytes_total
                    .filter(|bytes| *bytes != 0)
                    .map(|bytes| {
                        (u128::from(snapshot.bytes_done_total) * 100 / u128::from(bytes)).min(99)
                            as u8
                    })
            };
            snapshot.sequence = snapshot.sequence.saturating_add(1);
        });
    }
    pub fn queued(&self, job: &JobSnapshot) {
        self.update(|snapshot| {
            snapshot.durable_state = Some(job.state);
            snapshot.apply_transfer(
                &job.transfer,
                job.published_files,
                job.root_target.is_some(),
            );
            snapshot.restored = job.attempt != 0;
        });
    }
    pub fn claimed(&self, job: &JobSnapshot) {
        self.update(|s| {
            s.attempt = Some(job.attempt);
            s.durable_state = Some(JobState::Running);
            s.apply_transfer(
                &job.transfer,
                job.published_files,
                job.root_target.is_some(),
            );
            s.restored = job.attempt > 1;
        });
    }
    pub fn discovered<'a>(&self, targets: impl IntoIterator<Item = &'a SourceTarget>) {
        self.update(|s| {
            for file in targets.into_iter().filter(|target| !target.directory) {
                s.targets_known += 1;
                if let Some(size) = file.size {
                    s.known_bytes += size;
                } else {
                    s.files_without_size += 1;
                }
            }
        });
    }
    pub fn resolved_size(&self, known: u64) {
        self.update(|s| {
            s.files_without_size -= 1;
            s.known_bytes += known;
        });
    }
    pub fn discovered_all(&self) {
        self.update(|s| s.targets_final = true);
    }
    pub fn target_done(&self) {
        self.update(|s| s.targets_done += 1);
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
    pub fn transfer(&self, start: u64, completed: u64, total: Option<u64>, high_water: u64) {
        self.update(|s| {
            let fresh = completed.saturating_sub(start.max(high_water));
            s.bytes_done_total += fresh;
            s.bytes_retried += completed - start - fresh;
            s.received_bytes = completed;
            s.received_total = total;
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
                        && stage.total == total =>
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
                total,
                total_kind: if total.is_some() {
                    ProgressTotalKind::Exact
                } else {
                    ProgressTotalKind::Unknown
                }
                .into(),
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
        self.latest.send_if_modified(|s| {
            let Some(invocation) = &update.invocation else {
                return false;
            };
            if s.attempt != Some(invocation.attempt)
                || s.job.request_id().ok().as_deref() != Some(invocation.request_id.as_str())
            {
                return false;
            }
            if let Some(previous) = &s.provider
                && previous.sequence >= update.sequence
            {
                return false;
            }
            self.select_target(s);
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
        progress.update(|projection| projection.attempt = Some(1));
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
