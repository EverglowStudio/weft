use crate::jobs::{JobTransfer, SourceTarget};
use crate::{Error, JobKey, JobRecord, JobSnapshot, JobState, Result};
use buffa::Enumeration;
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::watch;
use weft_plugin_host::{
    Attempt, ProgressAvailability, ProgressReceiver, ProgressSink, ProgressUpdate,
};
use weft_plugin_sdk::{
    Progress, ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit, ProviderCapacity,
};

const MAX_RETIRED_LEASES: usize = 64;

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

/// Live progress for one active download target slot. Never contains filenames or URLs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveTargetProgress {
    pub target_key: String,
    pub phase: ProgressPhase,
    pub unit: ProgressUnit,
    pub total_kind: ProgressTotalKind,
    pub stage_state: ProgressStageState,
    pub completed: u64,
    pub total: Option<u64>,
    pub received_bytes: u64,
    pub received_total: Option<u64>,
    /// Elapsed milliseconds in this target's current stage.
    pub duration_ms: u64,
}

/// Bounded stage summary separated from active file download slots (`Discover`, `Publish`, `Cleanup`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StageSummary {
    pub phase: ProgressPhase,
    pub stage_state: ProgressStageState,
    pub target_key: Option<String>,
    pub completed: u64,
    pub total: Option<u64>,
    pub duration_ms: u64,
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
    /// Bounded active file download slots, cleanly separated from Discover/Publish/Cleanup.
    pub active_targets: Vec<ActiveTargetProgress>,
    pub discover_stage: Option<StageSummary>,
    pub publish_stage: Option<StageSummary>,
    pub cleanup_stage: Option<StageSummary>,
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
    /// Initial state for a job whose transfer has not been observed.
    pub fn unobserved(job: JobKey, execution_node_id: String) -> Self {
        Self {
            job,
            execution_node_id,
            attempt: None,
            target_key: None,
            sequence: 0,
            stage: None,
            provider: None,
            active_targets: Vec::new(),
            discover_stage: None,
            publish_stage: None,
            cleanup_stage: None,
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
            outcome: ProgressOutcome::Unobserved,
        }
    }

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
        progress.update_snapshot(|s| {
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

fn is_summary_phase(phase: ProgressPhase) -> bool {
    matches!(
        phase,
        ProgressPhase::Discover | ProgressPhase::Publish | ProgressPhase::Cleanup
    )
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LeaseKey {
    target_key: Option<Arc<str>>,
    instance_id: String,
    attempt: u64,
    lease_id: u64,
}

struct ActiveTargetEntry {
    target_key: String,
    phase: ProgressPhase,
    unit: ProgressUnit,
    total_kind: ProgressTotalKind,
    stage_state: ProgressStageState,
    completed: u64,
    total: Option<u64>,
    received_bytes: u64,
    received_total: Option<u64>,
    stage: Option<Progress>,
    provider: Option<ProgressUpdate>,
    stage_started: Instant,
    completed_duration_ms: Option<u64>,
}

impl ActiveTargetEntry {
    fn new(target_key: String) -> Self {
        Self {
            target_key,
            phase: ProgressPhase::Queued,
            unit: ProgressUnit::None,
            total_kind: ProgressTotalKind::Unknown,
            stage_state: ProgressStageState::Running,
            completed: 0,
            total: None,
            received_bytes: 0,
            received_total: None,
            stage: None,
            provider: None,
            stage_started: Instant::now(),
            completed_duration_ms: None,
        }
    }

    fn to_public(&self) -> ActiveTargetProgress {
        ActiveTargetProgress {
            target_key: self.target_key.clone(),
            phase: self.phase,
            unit: self.unit,
            total_kind: self.total_kind,
            stage_state: self.stage_state,
            completed: self.completed,
            total: self.total,
            received_bytes: self.received_bytes,
            received_total: self.received_total,
            duration_ms: self
                .completed_duration_ms
                .unwrap_or_else(|| elapsed_ms(self.stage_started)),
        }
    }
}

struct StageEntry {
    summary: StageSummary,
    started: Instant,
}

#[derive(Default)]
struct Tracker {
    /// Per-(target_key, invocation_lease) provider sequence tracking. Entries are removed on finish.
    active_leases: HashMap<LeaseKey, u64>,
    /// Bounded recent retired leases so late or duplicate terminal frames cannot corrupt state.
    retired_leases: VecDeque<LeaseKey>,
    /// Bounded active file download slots, ordered deterministically by target_key.
    active_targets: BTreeMap<String, ActiveTargetEntry>,
    discover_stage: Option<StageEntry>,
    publish_stage: Option<StageEntry>,
    cleanup_stage: Option<StageEntry>,
    root_stage: Option<(ProgressPhase, ProgressStageState, Instant)>,
}

impl Tracker {
    fn retire_lease(&mut self, key: LeaseKey) {
        self.active_leases.remove(&key);
        if !self.retired_leases.contains(&key) {
            if self.retired_leases.len() >= MAX_RETIRED_LEASES {
                self.retired_leases.pop_front();
            }
            self.retired_leases.push_back(key);
        }
    }

    fn retire_target_leases(&mut self, target_key: &str) {
        let matching: Vec<_> = self
            .active_leases
            .keys()
            .filter(|key| key.target_key.as_deref() == Some(target_key))
            .cloned()
            .collect();
        for key in matching {
            self.retire_lease(key);
        }
    }

    fn sync_active_targets(&self, snapshot: &mut ProgressSnapshot) {
        snapshot.active_targets = self
            .active_targets
            .values()
            .map(ActiveTargetEntry::to_public)
            .collect();
    }

    fn stage_slot_mut(&mut self, phase: ProgressPhase) -> &mut Option<StageEntry> {
        match phase {
            ProgressPhase::Discover => &mut self.discover_stage,
            ProgressPhase::Publish => &mut self.publish_stage,
            ProgressPhase::Cleanup => &mut self.cleanup_stage,
            _ => unreachable!("non-summary phase passed to stage_slot_mut"),
        }
    }

    fn record_summary_stage(
        &mut self,
        phase: ProgressPhase,
        stage_state: ProgressStageState,
        target_key: Option<&str>,
        completed: u64,
        total: Option<u64>,
    ) -> (StageSummary, bool) {
        let slot = self.stage_slot_mut(phase);
        let target_owned = target_key.map(str::to_owned);
        let (started, duration_ms, emit) = match slot.as_ref() {
            Some(existing)
                if existing.summary.phase == phase && existing.summary.target_key == target_owned =>
            {
                let changed = existing.summary.stage_state != stage_state;
                let duration_ms = if stage_state == ProgressStageState::Running && changed {
                    0
                } else {
                    elapsed_ms(existing.started)
                };
                let started = if stage_state == ProgressStageState::Running && changed {
                    Instant::now()
                } else {
                    existing.started
                };
                (started, duration_ms, changed)
            }
            _ => (Instant::now(), 0, true),
        };
        let summary = StageSummary {
            phase,
            stage_state,
            target_key: target_owned,
            completed,
            total,
            duration_ms,
        };
        *slot = Some(StageEntry {
            summary: summary.clone(),
            started,
        });
        (summary, emit)
    }

    fn sync_summary_stages(&self, snapshot: &mut ProgressSnapshot) {
        snapshot.discover_stage = self.discover_stage.as_ref().map(|e| e.summary.clone());
        snapshot.publish_stage = self.publish_stage.as_ref().map(|e| e.summary.clone());
        snapshot.cleanup_stage = self.cleanup_stage.as_ref().map(|e| e.summary.clone());
    }
}

struct StageEvent {
    job_id: String,
    attempt: Option<u64>,
    target_key: Option<String>,
    phase: ProgressPhase,
    stage_state: ProgressStageState,
    duration_ms: u64,
    received_bytes: u64,
}

impl StageEvent {
    fn emit(self) {
        tracing::info!(
            target: "weft.ingest",
            event = "ingest.stage",
            job_id = %self.job_id,
            attempt = self.attempt,
            target_key = self.target_key.as_deref(),
            phase = self.phase.to_i32(),
            stage_state = self.stage_state.to_i32(),
            duration_ms = self.duration_ms,
            received_bytes = self.received_bytes,
        );
    }
}

struct Shared {
    latest: watch::Sender<ProgressSnapshot>,
    tracker: Mutex<Tracker>,
    max_active_targets: usize,
}

/// RAII guard that removes a target from `active_targets` when its download slot exits.
pub(crate) struct ActiveTargetGuard {
    state: ProgressState,
}

impl Drop for ActiveTargetGuard {
    fn drop(&mut self) {
        self.state.finish_target();
    }
}

#[derive(Clone)]
pub(crate) struct ProgressState {
    shared: Arc<Shared>,
    target: Option<Arc<str>>,
}

impl ProgressState {
    pub fn new(job: JobKey, node: String, running: bool) -> Self {
        Self::with_capacity(job, node, running, ProviderCapacity::MAX)
    }

    pub fn with_capacity(
        job: JobKey,
        node: String,
        running: bool,
        max_active_targets: usize,
    ) -> Self {
        let mut initial = ProgressSnapshot::unobserved(job, node);
        if running {
            initial.outcome = ProgressOutcome::Running;
        }
        Self {
            target: None,
            shared: Arc::new(Shared {
                latest: watch::channel(initial).0,
                tracker: Mutex::new(Tracker::default()),
                max_active_targets: max_active_targets.max(1),
            }),
        }
    }

    pub fn latest(&self) -> ProgressSnapshot {
        self.shared.latest.borrow().clone()
    }

    pub fn control(&self) -> Self {
        let mut snapshot = self.latest();
        snapshot.outcome = ProgressOutcome::Draining;
        snapshot.active_targets.clear();
        snapshot.sequence = snapshot.sequence.saturating_add(1);
        Self {
            shared: Arc::new(Shared {
                latest: watch::channel(snapshot).0,
                tracker: Mutex::new(Tracker::default()),
                max_active_targets: self.shared.max_active_targets,
            }),
            target: None,
        }
    }

    pub fn subscribe(&self) -> ProgressStream {
        ProgressStream {
            latest: self.shared.latest.subscribe(),
            initial: true,
            terminal: false,
        }
    }

    pub fn for_target(&self, key: &str) -> Self {
        Self {
            shared: self.shared.clone(),
            target: Some(Arc::from(key)),
        }
    }

    /// Register a file target in `active_targets` until the returned guard drops.
    pub fn begin_active_target(&self, key: &str) -> ActiveTargetGuard {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        if tracker.active_targets.contains_key(key)
            || tracker.active_targets.len() < self.shared.max_active_targets
        {
            tracker
                .active_targets
                .insert(key.to_owned(), ActiveTargetEntry::new(key.to_owned()));
        }
        self.shared.latest.send_modify(|s| {
            tracker.sync_active_targets(s);
            s.sequence = s.sequence.saturating_add(1);
        });
        drop(tracker);
        ActiveTargetGuard {
            state: self.for_target(key),
        }
    }

    /// Remove this scoped target from `active_targets` and retire its active provider leases.
    pub fn finish_target(&self) {
        let Some(key) = self.target.as_deref() else {
            return;
        };
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        let removed = tracker.active_targets.remove(key).is_some();
        tracker.retire_target_leases(key);
        if !removed {
            return;
        }
        self.shared.latest.send_modify(|s| {
            tracker.sync_active_targets(s);
            if s.target_key.as_deref() == Some(key)
                && let Some(next) = tracker.active_targets.values().next()
            {
                focus_snapshot_on_entry(s, next);
            }
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    /// Reset this target's active entry on a per-file retry without disturbing siblings.
    pub fn reset_active_target(&self) {
        let Some(key) = self.target.as_deref() else {
            return;
        };
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        tracker.retire_target_leases(key);
        if let Some(entry) = tracker.active_targets.get_mut(key) {
            *entry = ActiveTargetEntry::new(key.to_owned());
        }
        self.shared.latest.send_modify(|s| {
            tracker.sync_active_targets(s);
            if s.target_key.as_deref() == Some(key) {
                s.stage = None;
                s.provider = None;
                s.received_bytes = 0;
                s.received_total = None;
            }
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    fn update_snapshot(&self, update: impl FnOnce(&mut ProgressSnapshot)) {
        self.shared.latest.send_modify(|snapshot| {
            update(snapshot);
            recompute_totals(snapshot);
            snapshot.sequence = snapshot.sequence.saturating_add(1);
        });
    }

    pub fn queued(&self, job: &JobSnapshot, transfer: &JobTransfer) {
        self.update_snapshot(|snapshot| {
            snapshot.durable_state = Some(job.state);
            snapshot.apply_transfer(transfer, job.published_files, job.root_target.is_some());
            snapshot.restored = job.attempt != 0;
        });
    }

    pub fn claimed(&self, job: &JobSnapshot, transfer: &JobTransfer) {
        self.update_snapshot(|s| {
            s.attempt = Some(job.attempt);
            s.durable_state = Some(JobState::Running);
            s.apply_transfer(transfer, job.published_files, job.root_target.is_some());
            s.restored = job.attempt > 1;
        });
    }

    pub fn discovered<'a>(&self, targets: impl IntoIterator<Item = &'a SourceTarget>) {
        self.update_snapshot(|s| {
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
        self.update_snapshot(|s| {
            s.files_without_size -= 1;
            s.known_bytes += known;
        });
    }

    pub fn discovered_all(&self) {
        self.update_snapshot(|s| s.targets_final = true);
    }

    pub fn target_done(&self) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        if let Some(key) = self.target.as_deref() {
            tracker.active_targets.remove(key);
            tracker.retire_target_leases(key);
        }
        self.shared.latest.send_modify(|s| {
            s.targets_done += 1;
            tracker.sync_active_targets(s);
            if let Some(key) = self.target.as_deref()
                && s.target_key.as_deref() == Some(key)
                && let Some(next) = tracker.active_targets.values().next()
            {
                focus_snapshot_on_entry(s, next);
            }
            recompute_totals(s);
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    pub fn durable(&self, state: JobState) {
        self.update_snapshot(|s| s.durable_state = Some(state));
    }

    pub fn draining(&self) {
        self.update_snapshot(|s| {
            if !s.outcome.terminal() {
                s.outcome = ProgressOutcome::Draining;
            }
        });
    }

    pub fn finish(&self, result: &Result<JobRecord>) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        tracker.active_targets.clear();
        tracker.active_leases.clear();
        self.shared.latest.send_modify(|s| {
            if let Ok(record) = result {
                s.durable_state = Some(record.state());
            }
            s.active_targets.clear();
            s.outcome = match result {
                Ok(record) if matches!(record.state(), JobState::Cancelled | JobState::Paused) => {
                    ProgressOutcome::Interrupted
                }
                Ok(_) => ProgressOutcome::Succeeded,
                Err(error) if error.interrupted() => ProgressOutcome::Interrupted,
                Err(error) => ProgressOutcome::Failed(error.clone()),
            };
            recompute_totals(s);
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    pub fn target(&self, target: Option<&str>) {
        let tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        self.shared.latest.send_modify(|s| {
            if let Some(key) = target {
                if let Some(entry) = tracker.active_targets.get(key) {
                    focus_snapshot_on_entry(s, entry);
                } else if tracker.active_targets.is_empty() {
                    s.target_key = Some(key.to_owned());
                    s.stage = None;
                    s.provider = None;
                    s.received_bytes = 0;
                    s.received_total = None;
                }
            } else if tracker.active_targets.is_empty() {
                s.target_key = None;
                s.stage = None;
                s.provider = None;
                s.received_bytes = 0;
                s.received_total = None;
            }
            recompute_totals(s);
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    pub fn phase(&self, phase: ProgressPhase, state: ProgressStageState) {
        let event = {
            let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
            let mut event = None;
            self.shared.latest.send_modify(|s| {
                if is_summary_phase(phase) {
                    let (summary, emit) = tracker.record_summary_stage(
                        phase,
                        state,
                        self.target.as_deref(),
                        0,
                        None,
                    );
                    tracker.sync_summary_stages(s);
                    if tracker.active_targets.is_empty() {
                        if let Some(key) = self.target.as_deref()
                            && s.target_key.as_deref() != Some(key)
                        {
                            s.target_key = Some(key.to_owned());
                            s.stage = None;
                            s.provider = None;
                        }
                        let local = next_local_phase_progress(s, phase, state);
                        s.stage = Some(local);
                    }
                    if emit {
                        event = Some(StageEvent {
                            job_id: s.job.command_id.clone(),
                            attempt: s.attempt,
                            target_key: summary.target_key,
                            phase,
                            stage_state: state,
                            duration_ms: summary.duration_ms,
                            received_bytes: s.received_bytes,
                        });
                    }
                } else if let Some(key) = self.target.as_deref() {
                    if !tracker.active_targets.contains_key(key)
                        && tracker.active_targets.len() < self.shared.max_active_targets
                    {
                        tracker
                            .active_targets
                            .insert(key.to_owned(), ActiveTargetEntry::new(key.to_owned()));
                    }
                    if let Some(entry) = tracker.active_targets.get_mut(key) {
                        let duration_ms = if entry.phase == phase
                            && state != ProgressStageState::Running
                        {
                            let d = elapsed_ms(entry.stage_started);
                            entry.completed_duration_ms = Some(d);
                            d
                        } else {
                            entry.stage_started = Instant::now();
                            entry.completed_duration_ms =
                                (state != ProgressStageState::Running).then_some(0);
                            0
                        };
                        let stage_instance = next_stage_instance(
                            s.sequence,
                            entry.stage.as_ref(),
                            entry.provider.as_ref().and_then(|p| p.progress.as_ref()),
                            phase,
                            state,
                        );
                        s.sequence = s.sequence.max(stage_instance.saturating_sub(1));
                        let progress = Progress {
                            stage_instance,
                            phase: phase.into(),
                            unit: ProgressUnit::None.into(),
                            total_kind: ProgressTotalKind::Unknown.into(),
                            stage_state: state.into(),
                            ..Default::default()
                        };
                        entry.phase = phase;
                        entry.unit = ProgressUnit::None;
                        entry.total_kind = ProgressTotalKind::Unknown;
                        entry.stage_state = state;
                        entry.completed = 0;
                        entry.total = None;
                        entry.stage = Some(progress);
                        focus_snapshot_on_entry(s, entry);
                        event = Some(StageEvent {
                            job_id: s.job.command_id.clone(),
                            attempt: s.attempt,
                            target_key: Some(key.to_owned()),
                            phase,
                            stage_state: state,
                            duration_ms,
                            received_bytes: entry.received_bytes,
                        });
                    } else {
                        let local = next_local_phase_progress(s, phase, state);
                        s.stage = Some(local);
                        event = Some(StageEvent {
                            job_id: s.job.command_id.clone(),
                            attempt: s.attempt,
                            target_key: Some(key.to_owned()),
                            phase,
                            stage_state: state,
                            duration_ms: 0,
                            received_bytes: s.received_bytes,
                        });
                    }
                    tracker.sync_active_targets(s);
                } else {
                    let duration_ms = match tracker.root_stage {
                        Some((prev_phase, _, started))
                            if prev_phase == phase && state != ProgressStageState::Running =>
                        {
                            let d = elapsed_ms(started);
                            tracker.root_stage = Some((phase, state, started));
                            d
                        }
                        _ => {
                            tracker.root_stage = Some((phase, state, Instant::now()));
                            0
                        }
                    };
                    let local = next_local_phase_progress(s, phase, state);
                    s.stage = Some(local);
                    event = Some(StageEvent {
                        job_id: s.job.command_id.clone(),
                        attempt: s.attempt,
                        target_key: None,
                        phase,
                        stage_state: state,
                        duration_ms,
                        received_bytes: s.received_bytes,
                    });
                }
                recompute_totals(s);
                s.sequence = s.sequence.saturating_add(1);
            });
            event
        };
        if let Some(event) = event {
            event.emit();
        }
    }

    pub fn transfer(&self, start: u64, completed: u64, total: Option<u64>, high_water: u64) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        self.shared.latest.send_modify(|s| {
            let fresh = completed.saturating_sub(start.max(high_water));
            s.bytes_done_total += fresh;
            s.bytes_retried += completed - start - fresh;

            if let Some(key) = self.target.as_deref() {
                if !tracker.active_targets.contains_key(key)
                    && tracker.active_targets.len() < self.shared.max_active_targets
                {
                    tracker
                        .active_targets
                        .insert(key.to_owned(), ActiveTargetEntry::new(key.to_owned()));
                }
                if let Some(entry) = tracker.active_targets.get_mut(key) {
                    entry.received_bytes = completed;
                    entry.received_total = total;
                    // Keep the provider's current processing stage through its whole
                    // invocation. Writer admission is a separate receipt, not another
                    // source download. It never flips the display on each data chunk.
                    let provider_live = entry
                        .provider
                        .as_ref()
                        .is_some_and(|p| !p.finished && p.progress.is_some());
                    if !provider_live {
                        let provider_stage =
                            entry.provider.as_ref().and_then(|p| p.progress.as_ref());
                        let stage_instance = match &entry.stage {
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
                        if entry.phase != ProgressPhase::Transfer {
                            entry.stage_started = Instant::now();
                            entry.completed_duration_ms = None;
                        }
                        let total_kind = if total.is_some() {
                            ProgressTotalKind::Exact
                        } else {
                            ProgressTotalKind::Unknown
                        };
                        entry.phase = ProgressPhase::Transfer;
                        entry.unit = ProgressUnit::Bytes;
                        entry.total_kind = total_kind;
                        entry.stage_state = ProgressStageState::Running;
                        entry.completed = completed;
                        entry.total = total;
                        entry.stage = Some(Progress {
                            stage_instance,
                            phase: ProgressPhase::Transfer.into(),
                            unit: ProgressUnit::Bytes.into(),
                            completed,
                            total,
                            total_kind: total_kind.into(),
                            stage_state: ProgressStageState::Running.into(),
                            ..Default::default()
                        });
                    }
                    focus_snapshot_on_entry(s, entry);
                    tracker.sync_active_targets(s);
                }
            } else {
                s.received_bytes = completed;
                s.received_total = total;
                if !s
                    .provider
                    .as_ref()
                    .is_some_and(|p| !p.finished && p.progress.is_some())
                {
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
                }
            }
            recompute_totals(s);
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    pub fn provider_attempt(&self, attempt: &Attempt) -> (Attempt, ProgressReceiver) {
        let (sink, receiver) = ProgressSink::channel();
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        if let Some(key) = self.target.as_deref()
            && let Some(entry) = tracker.active_targets.get_mut(key)
        {
            entry.provider = None;
        }
        self.shared.latest.send_modify(|s| {
            if s.target_key.as_deref() == self.target.as_deref() {
                s.provider = None;
            }
            s.sequence = s.sequence.saturating_add(1);
        });
        (attempt.with_progress(sink), receiver)
    }

    fn retire_leases(&self, leases: Vec<LeaseKey>) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        for lease in leases {
            tracker.retire_lease(lease);
        }
    }

    fn provider(&self, update: ProgressUpdate) {
        let event = {
            let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
            let mut event = None;
            self.shared.latest.send_if_modified(|s| {
                let Some(invocation) = &update.invocation else {
                    return false;
                };
                if s.attempt != Some(invocation.attempt)
                    || s.job.request_id().ok().as_deref() != Some(invocation.request_id.as_str())
                {
                    return false;
                }
                let lease_key = LeaseKey {
                    target_key: self.target.clone(),
                    instance_id: invocation.instance_id.clone(),
                    attempt: invocation.attempt,
                    lease_id: invocation.lease_id,
                };
                if tracker.retired_leases.contains(&lease_key) {
                    return false;
                }
                if tracker
                    .active_leases
                    .get(&lease_key)
                    .is_some_and(|&prev| prev >= update.sequence)
                {
                    return false;
                }
                if update.finished {
                    tracker.retire_lease(lease_key);
                } else {
                    tracker.active_leases.insert(lease_key, update.sequence);
                }

                // Summary phases (Discover / Publish / Cleanup) never enter active_targets.
                if let Some(value) = &update.progress
                    && let Some(phase) = value.phase.as_known()
                    && is_summary_phase(phase)
                {
                    let stage_state = value
                        .stage_state
                        .as_known()
                        .unwrap_or(ProgressStageState::Running);
                    let (summary, emit) = tracker.record_summary_stage(
                        phase,
                        stage_state,
                        self.target.as_deref(),
                        value.completed,
                        value.total,
                    );
                    tracker.sync_summary_stages(s);
                    if tracker.active_targets.is_empty() {
                        if let Some(key) = self.target.as_deref() {
                            s.target_key = Some(key.to_owned());
                        }
                        if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
                            s.stage = None;
                        } else {
                            s.stage = Some(value.clone());
                        }
                        s.provider = Some(update);
                    }
                    if emit {
                        event = Some(StageEvent {
                            job_id: s.job.command_id.clone(),
                            attempt: s.attempt,
                            target_key: summary.target_key,
                            phase,
                            stage_state,
                            duration_ms: summary.duration_ms,
                            received_bytes: s.received_bytes,
                        });
                    }
                    s.sequence = s.sequence.saturating_add(1);
                    return true;
                }

                if let Some(key) = self.target.as_deref() {
                    if update.finished {
                        // Never re-create a finished target or clobber another active target.
                        let Some(entry) = tracker.active_targets.get_mut(key) else {
                            return false;
                        };
                        let stage_event = apply_provider_to_entry(entry, &update, &s.job.command_id, s.attempt);
                        if s.target_key.as_deref() == Some(key) {
                            focus_snapshot_on_entry(s, entry);
                        }
                        tracker.sync_active_targets(s);
                        event = stage_event;
                        s.sequence = s.sequence.saturating_add(1);
                        return true;
                    }
                    if update.progress.is_none() && !tracker.active_targets.contains_key(key) {
                        if s.target_key.as_deref() == Some(key) {
                            if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
                                s.stage = None;
                            }
                            s.provider = Some(update);
                            s.sequence = s.sequence.saturating_add(1);
                            return true;
                        }
                        return false;
                    }
                    if !tracker.active_targets.contains_key(key)
                        && tracker.active_targets.len() < self.shared.max_active_targets
                    {
                        tracker
                            .active_targets
                            .insert(key.to_owned(), ActiveTargetEntry::new(key.to_owned()));
                    }
                    if let Some(entry) = tracker.active_targets.get_mut(key) {
                        event = apply_provider_to_entry(entry, &update, &s.job.command_id, s.attempt);
                        focus_snapshot_on_entry(s, entry);
                        tracker.sync_active_targets(s);
                        s.sequence = s.sequence.saturating_add(1);
                        return true;
                    }
                    return false;
                }

                // Root-level provider progress (before any target key exists).
                if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
                    s.stage = None;
                } else if let Some(value) = &update.progress {
                    if let Some(phase) = value.phase.as_known() {
                        let state = value
                            .stage_state
                            .as_known()
                            .unwrap_or(ProgressStageState::Running);
                        let (changed, duration_ms) = match tracker.root_stage {
                            Some((prev_phase, prev_state, started)) if prev_phase == phase => {
                                let changed = prev_state != state;
                                let d = if changed && state == ProgressStageState::Running {
                                    0
                                } else {
                                    elapsed_ms(started)
                                };
                                if changed {
                                    tracker.root_stage = Some((
                                        phase,
                                        state,
                                        if state == ProgressStageState::Running {
                                            Instant::now()
                                        } else {
                                            started
                                        },
                                    ));
                                }
                                (changed, d)
                            }
                            _ => {
                                tracker.root_stage = Some((phase, state, Instant::now()));
                                (true, 0)
                            }
                        };
                        if changed {
                            event = Some(StageEvent {
                                job_id: s.job.command_id.clone(),
                                attempt: s.attempt,
                                target_key: None,
                                phase,
                                stage_state: state,
                                duration_ms,
                                received_bytes: s.received_bytes,
                            });
                        }
                    }
                    s.stage = Some(value.clone());
                }
                s.provider = Some(update);
                s.sequence = s.sequence.saturating_add(1);
                true
            });
            event
        };
        if let Some(event) = event {
            event.emit();
        }
    }

    /// Poll progress inside the original pipeline future. No monitor task, second
    /// start, claim, callback or slot is introduced. The future still owns IO.
    pub async fn observe<T>(
        &self,
        mut receiver: ProgressReceiver,
        work: impl Future<Output = T>,
    ) -> T {
        struct LeaseCleanup<'a> {
            state: &'a ProgressState,
            leases: Vec<LeaseKey>,
        }
        impl Drop for LeaseCleanup<'_> {
            fn drop(&mut self) {
                if !self.leases.is_empty() {
                    self.state.retire_leases(std::mem::take(&mut self.leases));
                }
            }
        }
        let mut cleanup = LeaseCleanup {
            state: self,
            leases: Vec::new(),
        };
        let mut record = |update: ProgressUpdate| {
            if let Some(invocation) = &update.invocation {
                let key = LeaseKey {
                    target_key: self.target.clone(),
                    instance_id: invocation.instance_id.clone(),
                    attempt: invocation.attempt,
                    lease_id: invocation.lease_id,
                };
                if !cleanup.leases.contains(&key) {
                    cleanup.leases.push(key);
                }
            }
            self.provider(update);
        };
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                value = &mut work => {
                    record(receiver.latest());
                    return value;
                }
                Some(value) = receiver.changed() => record(value),
            }
        }
    }
}

fn focus_snapshot_on_entry(snapshot: &mut ProgressSnapshot, entry: &ActiveTargetEntry) {
    snapshot.target_key = Some(entry.target_key.clone());
    snapshot.stage = entry.stage.clone();
    snapshot.provider = entry.provider.clone();
    snapshot.received_bytes = entry.received_bytes;
    snapshot.received_total = entry.received_total;
}

fn apply_provider_to_entry(
    entry: &mut ActiveTargetEntry,
    update: &ProgressUpdate,
    job_id: &str,
    attempt: Option<u64>,
) -> Option<StageEvent> {
    let mut event = None;
    if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
        entry.stage = None;
    } else if let Some(value) = &update.progress {
        let phase = value.phase.as_known().unwrap_or(entry.phase);
        let stage_state = value
            .stage_state
            .as_known()
            .unwrap_or(ProgressStageState::Running);
        let unit = value.unit.as_known().unwrap_or(ProgressUnit::None);
        let total_kind = value
            .total_kind
            .as_known()
            .unwrap_or(ProgressTotalKind::Unknown);
        let stage_changed = entry.phase != phase || entry.stage_state != stage_state;
        let duration_ms = if entry.phase == phase {
            if stage_changed && stage_state == ProgressStageState::Running {
                entry.stage_started = Instant::now();
                entry.completed_duration_ms = None;
                0
            } else {
                let d = elapsed_ms(entry.stage_started);
                if stage_state != ProgressStageState::Running {
                    entry.completed_duration_ms = Some(d);
                }
                d
            }
        } else {
            entry.stage_started = Instant::now();
            entry.completed_duration_ms = (stage_state != ProgressStageState::Running).then_some(0);
            0
        };
        entry.phase = phase;
        entry.unit = unit;
        entry.total_kind = total_kind;
        entry.stage_state = stage_state;
        entry.completed = value.completed;
        entry.total = value.total;
        entry.stage = Some(value.clone());
        if stage_changed {
            event = Some(StageEvent {
                job_id: job_id.to_owned(),
                attempt,
                target_key: Some(entry.target_key.clone()),
                phase,
                stage_state,
                duration_ms,
                received_bytes: entry.received_bytes,
            });
        }
    }
    entry.provider = Some(update.clone());
    event
}

fn next_stage_instance(
    sequence: u64,
    current_stage: Option<&Progress>,
    provider_stage: Option<&Progress>,
    phase: ProgressPhase,
    state: ProgressStageState,
) -> u64 {
    match current_stage {
        Some(stage)
            if Some(stage) != provider_stage
                && stage.phase == phase
                && stage.unit == ProgressUnit::None
                && (state != ProgressStageState::Running
                    || stage.stage_state == ProgressStageState::Running) =>
        {
            stage.stage_instance
        }
        Some(stage) => sequence.max(stage.stage_instance).saturating_add(1),
        _ => sequence.saturating_add(1),
    }
}

fn next_local_phase_progress(
    s: &mut ProgressSnapshot,
    phase: ProgressPhase,
    state: ProgressStageState,
) -> Progress {
    let provider_stage = s.provider.as_ref().and_then(|p| p.progress.as_ref());
    let stage_instance = next_stage_instance(s.sequence, s.stage.as_ref(), provider_stage, phase, state);
    // Local stage IDs come from this projection's next sequence, and
    // must not alias a counted provider stage whose unit just changed.
    s.sequence = s.sequence.max(stage_instance.saturating_sub(1));
    Progress {
        stage_instance,
        phase: phase.into(),
        unit: ProgressUnit::None.into(),
        total_kind: ProgressTotalKind::Unknown.into(),
        stage_state: state.into(),
        ..Default::default()
    }
}

fn recompute_totals(snapshot: &mut ProgressSnapshot) {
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
                (u128::from(snapshot.bytes_done_total) * 100 / u128::from(bytes)).min(99) as u8
            })
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::Invocation;

    fn make_update(
        request_id: &str,
        lease_id: u64,
        sequence: u64,
        phase: ProgressPhase,
        completed: u64,
        total: Option<u64>,
        finished: bool,
    ) -> ProgressUpdate {
        ProgressUpdate {
            invocation: Some(Invocation {
                request_id: request_id.to_owned(),
                attempt: 1,
                lease_id,
                instance_id: "instance".into(),
                ..Default::default()
            }),
            sequence,
            progress: Some(Progress {
                stage_instance: 1,
                phase: phase.into(),
                unit: ProgressUnit::Bytes.into(),
                completed,
                total,
                total_kind: if total.is_some() {
                    ProgressTotalKind::Exact
                } else {
                    ProgressTotalKind::Unknown
                }
                .into(),
                stage_state: if finished {
                    ProgressStageState::Finished
                } else {
                    ProgressStageState::Running
                }
                .into(),
                ..Default::default()
            }),
            availability: ProgressAvailability::Available,
            finished,
        }
    }

    #[test]
    fn local_completion_does_not_relabel_a_providers_counted_stage() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "counted".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::new(job, "execution-node".into(), true);
        progress.update_snapshot(|projection| projection.attempt = Some(1));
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

    #[test]
    fn interleaved_targets_dedup_per_target_lease_and_ignore_late_terminal_frames() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "interleaved".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::with_capacity(job, "execution-node".into(), true, 4);
        progress.update_snapshot(|s| s.attempt = Some(1));

        let guard_a = progress.begin_active_target("target-a");
        let guard_b = progress.begin_active_target("target-b");
        let target_a = progress.for_target("target-a");
        let target_b = progress.for_target("target-b");

        // Target A reaches sequence 20 on lease 10.
        target_a.provider(make_update(
            &request_id,
            10,
            20,
            ProgressPhase::SourceDownload,
            200,
            Some(400),
            false,
        ));
        // Target B's sequence 1 on lease 11 MUST NOT be dropped despite Target A being at seq 20!
        target_b.provider(make_update(
            &request_id,
            11,
            1,
            ProgressPhase::Remux,
            50,
            Some(100),
            false,
        ));
        let snap = progress.latest();
        assert_eq!(snap.active_targets.len(), 2);
        let entry_a = snap
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-a")
            .unwrap();
        let entry_b = snap
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-b")
            .unwrap();
        assert_eq!(entry_a.phase, ProgressPhase::SourceDownload);
        assert_eq!(entry_a.completed, 200);
        assert_eq!(entry_b.phase, ProgressPhase::Remux);
        assert_eq!(entry_b.completed, 50);
        assert_eq!(snap.target_key.as_deref(), Some("target-b"));

        // Discover / Publish / Cleanup update separate summaries without polluting active_targets.
        progress
            .for_target("dir-root")
            .phase(ProgressPhase::Discover, ProgressStageState::Running);
        progress
            .for_target("target-prev")
            .phase(ProgressPhase::Publish, ProgressStageState::Finished);
        progress
            .for_target("target-prev")
            .phase(ProgressPhase::Cleanup, ProgressStageState::Finished);
        let snap = progress.latest();
        assert_eq!(snap.active_targets.len(), 2);
        assert_eq!(
            snap.discover_stage.as_ref().map(|s| (s.phase, s.stage_state)),
            Some((ProgressPhase::Discover, ProgressStageState::Running))
        );
        assert_eq!(
            snap.publish_stage.as_ref().map(|s| (s.phase, s.stage_state)),
            Some((ProgressPhase::Publish, ProgressStageState::Finished))
        );
        assert_eq!(
            snap.cleanup_stage.as_ref().map(|s| (s.phase, s.stage_state)),
            Some((ProgressPhase::Cleanup, ProgressStageState::Finished))
        );
        assert_eq!(snap.target_key.as_deref(), Some("target-b"));

        // Target A finishes (lease 10 terminal + guard dropped) -> removed from active_targets.
        target_a.provider(make_update(
            &request_id,
            10,
            21,
            ProgressPhase::SourceDownload,
            400,
            Some(400),
            true,
        ));
        drop(guard_a);
        let before_late = progress.latest();
        assert_eq!(before_late.active_targets.len(), 1);
        assert_eq!(before_late.active_targets[0].target_key, "target-b");
        assert_eq!(before_late.target_key.as_deref(), Some("target-b"));
        assert_eq!(before_late.stage.as_ref().unwrap().completed, 50);

        // Late/duplicate terminal frame for Target A (both retired lease 10 and unseen lease 99)
        // MUST NOT corrupt Target B's snapshot or re-add Target A to active_targets.
        target_a.provider(make_update(
            &request_id,
            10,
            22,
            ProgressPhase::SourceDownload,
            400,
            Some(400),
            true,
        ));
        target_a.provider(ProgressUpdate {
            invocation: Some(Invocation {
                request_id: request_id.clone(),
                attempt: 1,
                lease_id: 99,
                instance_id: "instance".into(),
                ..Default::default()
            }),
            sequence: 1,
            progress: None,
            availability: ProgressAvailability::Unavailable(weft_plugin_host::Error::Closed),
            finished: true,
        });
        let after_late = progress.latest();
        assert_eq!(after_late.sequence, before_late.sequence);
        assert_eq!(after_late.active_targets.len(), 1);
        assert_eq!(after_late.active_targets[0].target_key, "target-b");
        assert_eq!(after_late.target_key.as_deref(), Some("target-b"));
        assert_eq!(after_late.stage.as_ref().unwrap().completed, 50);

        // Target A's lease was removed from active_leases on finish.
        {
            let tracker = progress.shared.tracker.lock().unwrap();
            assert!(!tracker
                .active_leases
                .keys()
                .any(|k| k.target_key.as_deref() == Some("target-a")));
            assert_eq!(tracker.active_leases.len(), 1);
        }

        // Finishing Target B clears active_targets and active_leases completely.
        drop(guard_b);
        let done = progress.latest();
        assert!(done.active_targets.is_empty());
        assert!(progress.shared.tracker.lock().unwrap().active_leases.is_empty());
    }

    #[test]
    fn structured_stage_events_emit_target_key_reused_and_duration_ms() {
        use std::sync::Mutex as StdMutex;
        use tracing::field::{Field, Visit};
        use tracing::{Event, Subscriber};
        use tracing::subscriber::Interest;
        use tracing::Metadata;

        #[derive(Default)]
        struct Recorded {
            fields: BTreeMap<String, String>,
        }
        impl Visit for Recorded {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                self.fields
                    .insert(field.name().to_owned(), format!("{value:?}"));
            }
            fn record_str(&mut self, field: &Field, value: &str) {
                self.fields
                    .insert(field.name().to_owned(), value.to_owned());
            }
            fn record_u64(&mut self, field: &Field, value: u64) {
                self.fields
                    .insert(field.name().to_owned(), value.to_string());
            }
            fn record_i64(&mut self, field: &Field, value: i64) {
                self.fields
                    .insert(field.name().to_owned(), value.to_string());
            }
        }
        struct Capture(Arc<StdMutex<Vec<BTreeMap<String, String>>>>);
        impl Subscriber for Capture {
            fn enabled(&self, meta: &Metadata<'_>) -> bool {
                meta.target() == "weft.ingest"
            }
            fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
                if meta.target() == "weft.ingest" {
                    Interest::always()
                } else {
                    Interest::never()
                }
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &Event<'_>) {
                let mut rec = Recorded::default();
                event.record(&mut rec);
                self.0.lock().unwrap().push(rec.fields);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        let captured = Arc::new(StdMutex::new(Vec::new()));
        let subscriber = Capture(captured.clone());
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "structured-log".into(),
        };
        tracing::subscriber::with_default(subscriber, || {
            let progress = ProgressState::with_capacity(job, "node".into(), true, 4);
            let _guard = progress.begin_active_target("0123456789abcdef");
            let scoped = progress.for_target("0123456789abcdef");
            scoped.phase(ProgressPhase::Seal, ProgressStageState::Reused);
        });

        let events = captured.lock().unwrap();
        assert_eq!(events.len(), 1);
        let fields = &events[0];
        assert_eq!(
            fields.get("target_key").map(String::as_str),
            Some("0123456789abcdef")
        );
        assert_eq!(
            fields.get("stage_state").map(String::as_str),
            Some(ProgressStageState::Reused.to_i32().to_string().as_str())
        );
        assert!(fields.contains_key("duration_ms"));
    }
}
