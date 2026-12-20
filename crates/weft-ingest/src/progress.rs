mod stages;
use crate::jobs::{JobTransfer, SourceTarget};
use crate::{Error, JobKey, JobRecord, JobSnapshot, JobState, Result};
use buffa::Enumeration;
use stages::RunTrace;
pub(crate) use stages::Stage;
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
                JobRecord::CompactingUnsuccessful(job) | JobRecord::CompactedUnsuccessful(job) => {
                    (job.published_files, job.root_target.is_some())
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

const MAX_TRACKED_TARGETS: usize = 256;

fn is_summary_phase(phase: ProgressPhase) -> bool {
    matches!(
        phase,
        ProgressPhase::Discover | ProgressPhase::Publish | ProgressPhase::Cleanup
    )
}

fn elapsed_ms_at(started: Instant, now: Instant) -> u64 {
    u64::try_from(now.saturating_duration_since(started).as_millis()).unwrap_or(u64::MAX)
}

fn elapsed_ms(started: Instant) -> u64 {
    elapsed_ms_at(started, Instant::now())
}

fn safe_job_id(job: &JobKey) -> String {
    job.request_id().unwrap_or_else(|_| {
        let mut hasher = blake3::Hasher::new();
        hasher.update(job.namespace.as_bytes());
        hasher.update(b"\0");
        hasher.update(job.command_id.as_bytes());
        hasher.finalize().to_hex().to_string()
    })
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LeaseKey {
    target_key: Option<Arc<str>>,
    instance_id: String,
    attempt: u64,
    lease_id: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ProviderStageIdentity {
    instance_id: String,
    attempt: u64,
    lease_id: u64,
    stage_instance: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct StageTimerKey {
    phase: ProgressPhase,
    target_key: Option<String>,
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
    provider_stage: Option<ProviderStageIdentity>,
    stage_started: Instant,
    completed_duration_ms: Option<u64>,
}

impl ActiveTargetEntry {
    fn new(target_key: String, now: Instant) -> Self {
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
            provider_stage: None,
            stage_started: now,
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
    provider_stage: Option<ProviderStageIdentity>,
}

#[derive(Default)]
struct Tracker {
    /// Per-(target_key, invocation_lease) provider sequence tracking. Entries are removed on finish.
    active_leases: HashMap<LeaseKey, u64>,
    /// Bounded recent retired leases so late or duplicate terminal frames cannot corrupt state.
    retired_leases: VecDeque<LeaseKey>,
    /// Bounded active file download slots, ordered deterministically by target_key.
    /// Entries are created ONLY by `begin_active_target`.
    active_targets: BTreeMap<String, ActiveTargetEntry>,
    /// Bounded per-target writer receipts so publish/cleanup transitions never mix target bytes.
    target_receipts: HashMap<String, (u64, Option<u64>)>,
    target_receipt_order: VecDeque<String>,
    /// Bounded per-(phase, target_key) start instants so multi-target batches preserve duration_ms.
    stage_starts: HashMap<StageTimerKey, Instant>,
    stage_start_order: VecDeque<StageTimerKey>,
    discover_stage: Option<StageEntry>,
    publish_stage: Option<StageEntry>,
    cleanup_stage: Option<StageEntry>,
    provider_timers: HashMap<Option<Arc<str>>, stages::ProviderTimer>,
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

    fn record_receipt(&mut self, key: &str, bytes: u64, total: Option<u64>) {
        if !self.target_receipts.contains_key(key) {
            while self.target_receipt_order.len() >= MAX_TRACKED_TARGETS {
                if let Some(oldest) = self.target_receipt_order.pop_front() {
                    self.target_receipts.remove(&oldest);
                }
            }
            self.target_receipt_order.push_back(key.to_owned());
        }
        self.target_receipts.insert(key.to_owned(), (bytes, total));
    }

    fn receipt(&self, key: Option<&str>) -> (u64, Option<u64>) {
        key.and_then(|k| self.target_receipts.get(k).copied())
            .unwrap_or((0, None))
    }

    fn record_stage_start(&mut self, key: StageTimerKey, now: Instant) {
        if !self.stage_starts.contains_key(&key) {
            while self.stage_start_order.len() >= MAX_TRACKED_TARGETS {
                if let Some(oldest) = self.stage_start_order.pop_front() {
                    self.stage_starts.remove(&oldest);
                }
            }
            self.stage_start_order.push_back(key.clone());
        }
        self.stage_starts.insert(key, now);
    }

    fn take_stage_start(&mut self, key: &StageTimerKey) -> Option<Instant> {
        let started = self.stage_starts.remove(key);
        if started.is_some() {
            self.stage_start_order.retain(|k| k != key);
        }
        started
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

    #[allow(clippy::too_many_arguments)]
    fn record_summary_stage(
        &mut self,
        phase: ProgressPhase,
        stage_state: ProgressStageState,
        target_key: Option<&str>,
        completed: u64,
        total: Option<u64>,
        provider_stage: Option<ProviderStageIdentity>,
        now: Instant,
    ) {
        let target_owned = target_key.map(str::to_owned);
        let timer_key = StageTimerKey {
            phase,
            target_key: target_owned.clone(),
        };
        let previous = self
            .stage_slot_mut(phase)
            .as_ref()
            .filter(|entry| entry.summary.target_key == target_owned)
            .and_then(|entry| entry.provider_stage.as_ref());
        let identity_changed = provider_stage.is_some() && previous != provider_stage.as_ref();
        let duration_ms = if stage_state == ProgressStageState::Running {
            if !identity_changed && let Some(&existing_start) = self.stage_starts.get(&timer_key) {
                elapsed_ms_at(existing_start, now)
            } else {
                self.record_stage_start(timer_key, now);
                0
            }
        } else {
            self.take_stage_start(&timer_key)
                .filter(|_| !identity_changed)
                .map_or(0, |start| elapsed_ms_at(start, now))
        };
        let summary = StageSummary {
            phase,
            stage_state,
            target_key: target_owned,
            completed,
            total,
            duration_ms,
        };
        *self.stage_slot_mut(phase) = Some(StageEntry {
            summary,
            provider_stage,
        });
    }

    fn sync_summary_stages(&self, snapshot: &mut ProgressSnapshot) {
        snapshot.discover_stage = self.discover_stage.as_ref().map(|e| e.summary.clone());
        snapshot.publish_stage = self.publish_stage.as_ref().map(|e| e.summary.clone());
        snapshot.cleanup_stage = self.cleanup_stage.as_ref().map(|e| e.summary.clone());
    }
}

struct Shared {
    trace: RunTrace,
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
                trace: RunTrace::new(&initial.job),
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
                trace: RunTrace::new(&snapshot.job),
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
            let (received_bytes, received_total) = tracker.receipt(Some(key));
            let mut entry = ActiveTargetEntry::new(key.to_owned(), Instant::now());
            entry.received_bytes = received_bytes;
            entry.received_total = received_total;
            tracker.active_targets.insert(key.to_owned(), entry);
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

    /// Reset this target's active stage and leases on a per-file retry without disturbing siblings
    /// or dropping the target's confirmed writer high-water receipt.
    pub fn reset_active_target(&self) {
        let Some(key) = self.target.as_deref() else {
            return;
        };
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        tracker.retire_target_leases(key);
        let (receipt_bytes, receipt_total) = tracker.receipt(Some(key));
        let (high_water, total) = if let Some(entry) = tracker.active_targets.get_mut(key) {
            let high_water = entry.received_bytes.max(receipt_bytes);
            let total = entry.received_total.or(receipt_total);
            *entry = ActiveTargetEntry::new(key.to_owned(), Instant::now());
            entry.received_bytes = high_water;
            entry.received_total = total;
            (high_water, total)
        } else {
            (receipt_bytes, receipt_total)
        };
        if high_water > 0 || total.is_some() {
            tracker.record_receipt(key, high_water, total);
        }
        self.shared.latest.send_modify(|s| {
            tracker.sync_active_targets(s);
            if s.target_key.as_deref() == Some(key) {
                s.stage = None;
                s.provider = None;
                s.received_bytes = high_water;
                s.received_total = total;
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

    pub fn finish(&self, result: std::result::Result<&JobRecord, &Error>) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        tracker.active_targets.clear();
        tracker.active_leases.clear();
        tracker.target_receipts.clear();
        tracker.target_receipt_order.clear();
        tracker.stage_starts.clear();
        tracker.stage_start_order.clear();
        tracker.provider_timers.clear();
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
                    let (received_bytes, received_total) = tracker.receipt(Some(key));
                    s.target_key = Some(key.to_owned());
                    s.stage = None;
                    s.provider = None;
                    s.received_bytes = received_bytes;
                    s.received_total = received_total;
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
        self.phase_at(phase, state, Instant::now());
    }

    fn phase_at(&self, phase: ProgressPhase, state: ProgressStageState, now: Instant) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        self.shared.latest.send_modify(|s| {
            if is_summary_phase(phase) {
                tracker.record_summary_stage(
                    phase,
                    state,
                    self.target.as_deref(),
                    0,
                    None,
                    None,
                    now,
                );
                let target_receipt = tracker.receipt(self.target.as_deref());
                tracker.sync_summary_stages(s);
                if tracker.active_targets.is_empty() {
                    if let Some(key) = self.target.as_deref() {
                        if s.target_key.as_deref() != Some(key) {
                            s.target_key = Some(key.to_owned());
                            s.stage = None;
                            s.provider = None;
                        }
                        s.received_bytes = target_receipt.0;
                        s.received_total = target_receipt.1;
                    }
                    let local = next_local_phase_progress(s, phase, state);
                    s.stage = Some(local);
                }
            } else if let Some(key) = self.target.as_deref() {
                // Only `begin_active_target` registers slots in `active_targets`.
                if let Some(entry) = tracker.active_targets.get_mut(key) {
                    if entry.phase == phase && state != ProgressStageState::Running {
                        entry.completed_duration_ms = Some(elapsed_ms_at(entry.stage_started, now));
                    } else {
                        entry.stage_started = now;
                        entry.completed_duration_ms =
                            (state != ProgressStageState::Running).then_some(0);
                    }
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
                    entry.provider_stage = None;
                    focus_snapshot_on_entry(s, entry);
                } else {
                    let target_receipt = tracker.receipt(Some(key));
                    if tracker.active_targets.is_empty() {
                        if s.target_key.as_deref() != Some(key) {
                            s.target_key = Some(key.to_owned());
                            s.stage = None;
                            s.provider = None;
                        }
                        s.received_bytes = target_receipt.0;
                        s.received_total = target_receipt.1;
                        let local = next_local_phase_progress(s, phase, state);
                        s.stage = Some(local);
                    }
                }
                tracker.sync_active_targets(s);
            } else {
                s.stage = Some(next_local_phase_progress(s, phase, state));
            }
            recompute_totals(s);
            s.sequence = s.sequence.saturating_add(1);
        });
    }

    pub fn transfer(&self, start: u64, completed: u64, total: Option<u64>, high_water: u64) {
        let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
        self.shared.latest.send_modify(|s| {
            let (prior_high_water, prior_total) = match self.target.as_deref() {
                Some(key) => {
                    let (receipt_bytes, receipt_total) = tracker.receipt(Some(key));
                    let entry = tracker.active_targets.get(key);
                    let entry_bytes = entry.map_or(0, |e| e.received_bytes);
                    let entry_total = entry.and_then(|e| e.received_total);
                    (
                        receipt_bytes.max(entry_bytes),
                        entry_total.or(receipt_total),
                    )
                }
                None => (s.received_bytes, s.received_total),
            };
            let effective_high_water = high_water.max(prior_high_water);
            let span = completed.saturating_sub(start);
            let fresh = completed.saturating_sub(start.max(effective_high_water));
            let retried = span.saturating_sub(fresh);
            s.bytes_done_total = s.bytes_done_total.saturating_add(fresh);
            s.bytes_retried = s.bytes_retried.saturating_add(retried);

            let effective_completed = completed.max(effective_high_water);
            let effective_total = total.or(prior_total);

            if let Some(key) = self.target.as_deref() {
                tracker.record_receipt(key, effective_completed, effective_total);
                // Only `begin_active_target` registers slots in `active_targets`.
                if let Some(entry) = tracker.active_targets.get_mut(key) {
                    entry.received_bytes = effective_completed;
                    entry.received_total = effective_total;
                    // Keep the provider's current processing stage through its whole
                    // invocation. Writer admission is a separate receipt, not another
                    // source download. It never flips the display on each data chunk.
                    let provider_live = entry.provider.as_ref().is_some_and(|p| {
                        !p.finished
                            && p.progress.is_some()
                            && matches!(p.availability, ProgressAvailability::Available)
                    });
                    if !provider_live {
                        let provider_stage =
                            entry.provider.as_ref().and_then(|p| p.progress.as_ref());
                        let stage_instance = match &entry.stage {
                            Some(stage)
                                if Some(stage) != provider_stage
                                    && stage.phase == ProgressPhase::Transfer
                                    && stage.unit == ProgressUnit::Bytes
                                    && stage.total == effective_total =>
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
                        let total_kind = if effective_total.is_some() {
                            ProgressTotalKind::Exact
                        } else {
                            ProgressTotalKind::Unknown
                        };
                        entry.phase = ProgressPhase::Transfer;
                        entry.unit = ProgressUnit::Bytes;
                        entry.total_kind = total_kind;
                        entry.stage_state = ProgressStageState::Running;
                        entry.completed = effective_completed;
                        entry.total = effective_total;
                        entry.provider_stage = None;
                        entry.stage = Some(Progress {
                            stage_instance,
                            phase: ProgressPhase::Transfer.into(),
                            unit: ProgressUnit::Bytes.into(),
                            completed: effective_completed,
                            total: effective_total,
                            total_kind: total_kind.into(),
                            stage_state: ProgressStageState::Running.into(),
                            ..Default::default()
                        });
                    }
                    focus_snapshot_on_entry(s, entry);
                    tracker.sync_active_targets(s);
                } else if tracker.active_targets.is_empty() {
                    if s.target_key.as_deref() != Some(key) {
                        s.target_key = Some(key.to_owned());
                        s.stage = None;
                        s.provider = None;
                    }
                    apply_root_transfer(s, effective_completed, effective_total);
                }
            } else {
                apply_root_transfer(s, effective_completed, effective_total);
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
            entry.provider_stage = None;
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
        self.provider_at(update, Instant::now());
    }

    fn provider_at(&self, update: ProgressUpdate, now: Instant) {
        let mut events = [None, None];
        {
            let mut tracker = self.shared.tracker.lock().expect("ingest progress tracker");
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
                events = tracker.provider_events(&self.target, &update, now);

                // Summary phases (Discover / Publish / Cleanup) never enter active_targets.
                if !matches!(update.availability, ProgressAvailability::Unavailable(_))
                    && let Some(value) = &update.progress
                    && let Some(phase) = value.phase.as_known()
                    && is_summary_phase(phase)
                {
                    let stage_state = value
                        .stage_state
                        .as_known()
                        .unwrap_or(ProgressStageState::Running);
                    let identity = ProviderStageIdentity {
                        instance_id: invocation.instance_id.clone(),
                        attempt: invocation.attempt,
                        lease_id: invocation.lease_id,
                        stage_instance: value.stage_instance,
                    };
                    tracker.record_summary_stage(
                        phase,
                        stage_state,
                        self.target.as_deref(),
                        value.completed,
                        value.total,
                        Some(identity),
                        now,
                    );
                    let target_receipt = tracker.receipt(self.target.as_deref());
                    tracker.sync_summary_stages(s);
                    if tracker.active_targets.is_empty() {
                        if let Some(key) = self.target.as_deref() {
                            if s.target_key.as_deref() != Some(key) {
                                s.target_key = Some(key.to_owned());
                                s.stage = None;
                                s.provider = None;
                            }
                            s.received_bytes = target_receipt.0;
                            s.received_total = target_receipt.1;
                        }
                        s.stage = Some(value.clone());
                        s.provider = Some(update);
                    }
                    s.sequence = s.sequence.saturating_add(1);
                    return true;
                }

                if let Some(key) = self.target.as_deref() {
                    if let Some(entry) = tracker.active_targets.get_mut(key) {
                        apply_provider_to_entry(entry, &update, now);
                        if !update.finished || s.target_key.as_deref() == Some(key) {
                            focus_snapshot_on_entry(s, entry);
                        }
                        tracker.sync_active_targets(s);
                        s.sequence = s.sequence.saturating_add(1);
                        return true;
                    }
                    // Non-active targets (e.g., discovery directory listings reporting Probe or
                    // Resolve, or late frames for a completed target) must NEVER create entries
                    // in `active_targets` or clobber active download slots.
                    if update.finished || !tracker.active_targets.is_empty() {
                        return false;
                    }
                    let target_receipt = tracker.receipt(Some(key));
                    if s.target_key.as_deref() != Some(key) {
                        s.target_key = Some(key.to_owned());
                        s.stage = None;
                        s.provider = None;
                    }
                    s.received_bytes = target_receipt.0;
                    s.received_total = target_receipt.1;
                    if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
                        s.stage = None;
                    } else if let Some(value) = &update.progress {
                        s.stage = Some(value.clone());
                    }
                    s.provider = Some(update);
                    s.sequence = s.sequence.saturating_add(1);
                    return true;
                }

                // Root-level provider progress (before any target key exists).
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
        for (timer, state, bytes) in events.into_iter().flatten() {
            timer.emit(self, state, now, None, None, bytes);
        }
    }

    /// Poll progress inside the original pipeline future. No monitor task, second
    /// start, claim, callback or slot is introduced. The future still owns IO.
    pub async fn observe<T>(
        &self,
        mut receiver: ProgressReceiver,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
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
                    let pending = self.shared.tracker.lock().expect("ingest progress tracker")
                        .provider_timers.remove(&self.target);
                    if let Some(active) = pending.filter(|p| p.running) {
                        active.timer.emit(
                            self, ProgressStageState::Unspecified, Instant::now(),
                            value.as_ref().err(), None, active.bytes,
                        );
                    }
                    return value;
                }
                Some(value) = receiver.changed() => record(value),
            }
        }
    }
}

fn apply_root_transfer(s: &mut ProgressSnapshot, completed: u64, total: Option<u64>) {
    s.received_bytes = completed;
    s.received_total = total;
    if !s.provider.as_ref().is_some_and(|p| {
        !p.finished
            && p.progress.is_some()
            && matches!(p.availability, ProgressAvailability::Available)
    }) {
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

fn focus_snapshot_on_entry(snapshot: &mut ProgressSnapshot, entry: &ActiveTargetEntry) {
    snapshot.target_key = Some(entry.target_key.clone());
    snapshot.stage = entry.stage.clone();
    snapshot.provider = entry.provider.clone();
    snapshot.received_bytes = entry.received_bytes;
    snapshot.received_total = entry.received_total;
}

fn apply_provider_to_entry(entry: &mut ActiveTargetEntry, update: &ProgressUpdate, now: Instant) {
    if matches!(update.availability, ProgressAvailability::Unavailable(_)) {
        // Withdraw stale provider stage counters while keeping writer receipts intact.
        entry.stage = None;
        entry.phase = ProgressPhase::Unspecified;
        entry.unit = ProgressUnit::Unspecified;
        entry.total_kind = ProgressTotalKind::Unspecified;
        entry.stage_state = ProgressStageState::Unspecified;
        entry.completed = 0;
        entry.total = None;
        entry.provider_stage = None;
        entry.completed_duration_ms = Some(0);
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
        let incoming_identity = update.invocation.as_ref().map(|inv| ProviderStageIdentity {
            instance_id: inv.instance_id.clone(),
            attempt: inv.attempt,
            lease_id: inv.lease_id,
            stage_instance: value.stage_instance,
        });
        let identity_changed =
            incoming_identity.is_some() && entry.provider_stage != incoming_identity;
        let stage_changed =
            entry.phase != phase || entry.stage_state != stage_state || identity_changed;
        if !identity_changed && entry.phase == phase {
            if stage_changed && stage_state == ProgressStageState::Running {
                entry.stage_started = now;
                entry.completed_duration_ms = None;
            } else if stage_state != ProgressStageState::Running {
                entry.completed_duration_ms = Some(elapsed_ms_at(entry.stage_started, now));
            }
        } else {
            entry.stage_started = now;
            entry.completed_duration_ms = (stage_state != ProgressStageState::Running).then_some(0);
        }
        entry.phase = phase;
        entry.unit = unit;
        entry.total_kind = total_kind;
        entry.stage_state = stage_state;
        entry.completed = value.completed;
        entry.total = value.total;
        entry.stage = Some(value.clone());
        entry.provider_stage = incoming_identity;
    }
    entry.provider = Some(update.clone());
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
    let stage_instance =
        next_stage_instance(s.sequence, s.stage.as_ref(), provider_stage, phase, state);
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
#[path = "../tests/support/stages.rs"]
mod stage_events;

#[cfg(test)]
mod tests {
    use super::*;
    use stage_events::capture_stage_events;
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
            snap.discover_stage
                .as_ref()
                .map(|s| (s.phase, s.stage_state)),
            Some((ProgressPhase::Discover, ProgressStageState::Running))
        );
        assert_eq!(
            snap.publish_stage
                .as_ref()
                .map(|s| (s.phase, s.stage_state)),
            Some((ProgressPhase::Publish, ProgressStageState::Finished))
        );
        assert_eq!(
            snap.cleanup_stage
                .as_ref()
                .map(|s| (s.phase, s.stage_state)),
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
            assert!(
                !tracker
                    .active_leases
                    .keys()
                    .any(|k| k.target_key.as_deref() == Some("target-a"))
            );
            assert_eq!(tracker.active_leases.len(), 1);
        }

        // Finishing Target B clears active_targets and active_leases completely.
        drop(guard_b);
        let done = progress.latest();
        assert!(done.active_targets.is_empty());
        assert!(
            progress
                .shared
                .tracker
                .lock()
                .unwrap()
                .active_leases
                .is_empty()
        );
    }

    #[test]
    fn retries_keep_attempt_and_admissions_restart_event_sequences_without_exposing_errors() {
        let job = JobKey {
            namespace: "internal".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        };
        let events = capture_stage_events(|| {
            for attempt in [1, 2] {
                let progress = ProgressState::new(job.clone(), "node".into(), true);
                progress.update_snapshot(|snapshot| snapshot.attempt = Some(attempt));
                let scoped = progress.for_target("untrusted");
                scoped
                    .stage(ProgressPhase::Transfer, "transfer")
                    .fail(&Error::Invalid("private-marker"));
                scoped.reset_active_target();
                scoped
                    .stage(ProgressPhase::Transfer, "transfer")
                    .fail(&Error::Cancelled);
            }
        });
        assert_eq!(events.len(), 8);
        assert_ne!(events[0]["run_id"], events[4]["run_id"]);
        for (run, chunk) in events.as_chunks::<4>().0.iter().enumerate() {
            for (i, fields) in chunk.iter().enumerate() {
                assert_eq!(fields["sequence"], (i + 1).to_string());
                assert_eq!(fields["attempt"], (run + 1).to_string());
                assert_eq!(fields["job_id"], job.command_id);
                assert!(!fields.contains_key("target_key"));
                assert!(
                    !fields
                        .values()
                        .any(|v| v.contains("private-marker") || v.contains("untrusted"))
                );
            }
            assert_eq!(chunk[0]["stage_id"], chunk[1]["stage_id"]);
            assert_ne!(chunk[0]["stage_id"], chunk[2]["stage_id"]);
            assert_eq!(chunk[1]["failed"], "true");
            assert_eq!(chunk[1]["stage_state"], "0");
            assert_eq!(chunk[3]["interrupted"], "true");
            assert_eq!(chunk[3]["failed"], "false");
        }
    }

    #[test]
    fn structured_stage_events_log_content_free_job_id_target_key_reused_and_duration_ms() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "https://example.invalid/private-file.bin?token=secret-value".into(),
        };
        let expected_job_id = job.request_id().unwrap();
        let events = capture_stage_events(|| {
            let progress = ProgressState::with_capacity(job, "node".into(), true, 4);
            let scoped = progress.for_target(&"a".repeat(64));
            scoped
                .stage(ProgressPhase::Seal, "ready_reuse")
                .finish(ProgressStageState::Reused);
        });

        assert_eq!(events.len(), 2);
        assert_eq!(events[0]["stage_id"], events[1]["stage_id"]);
        let fields = &events[1];
        assert_eq!(
            fields.get("job_id").map(String::as_str),
            Some(expected_job_id.as_str())
        );
        assert!(
            !fields
                .get("job_id")
                .is_some_and(|v| v.contains("secret-value") || v.contains("private-file"))
        );
        assert_eq!(
            fields.get("target_key").map(String::as_str),
            Some("a".repeat(64).as_str())
        );
        assert_eq!(
            fields.get("stage_state").map(String::as_str),
            Some(ProgressStageState::Reused.to_i32().to_string().as_str())
        );
        assert!(fields.contains_key("duration_ms"));
    }

    #[test]
    fn discovery_listing_provider_progress_never_creates_active_targets_entry() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "discovery-listing".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::with_capacity(job, "node".into(), true, 1);
        progress.update_snapshot(|s| s.attempt = Some(1));

        // Discovery observes a directory via for_target without begin_active_target.
        let dir = progress.for_target("dir-root");
        dir.provider(make_update(
            &request_id,
            1,
            1,
            ProgressPhase::Probe,
            1,
            Some(2),
            false,
        ));
        dir.provider(make_update(
            &request_id,
            1,
            2,
            ProgressPhase::Resolve,
            2,
            Some(2),
            false,
        ));
        assert!(
            progress.latest().active_targets.is_empty(),
            "directory listing Probe/Resolve must never register an active_targets slot"
        );

        // The single active_targets slot remains available for real file downloads.
        let _file_guard = progress.begin_active_target("file-a");
        assert_eq!(progress.latest().active_targets.len(), 1);
        assert_eq!(progress.latest().active_targets[0].target_key, "file-a");

        // Concurrent directory updates still cannot displace or enter active_targets.
        dir.provider(make_update(
            &request_id,
            1,
            3,
            ProgressPhase::Resolve,
            3,
            Some(3),
            false,
        ));
        let snap = progress.latest();
        assert_eq!(snap.active_targets.len(), 1);
        assert_eq!(snap.active_targets[0].target_key, "file-a");
    }

    #[test]
    fn unavailable_provider_clears_public_target_counters_and_preserves_writer_receipt() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "unavailable-target".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::with_capacity(job, "node".into(), true, 2);
        progress.update_snapshot(|s| s.attempt = Some(1));

        let _guard = progress.begin_active_target("target-a");
        let target_a = progress.for_target("target-a");
        target_a.transfer(0, 512, Some(1024), 0);
        target_a.provider(make_update(
            &request_id,
            7,
            1,
            ProgressPhase::SourceDownload,
            256,
            Some(1024),
            false,
        ));
        let before = progress.latest();
        assert_eq!(before.active_targets.len(), 1);
        assert_eq!(
            before.active_targets[0].phase,
            ProgressPhase::SourceDownload
        );
        assert_eq!(before.active_targets[0].completed, 256);
        assert_eq!(before.active_targets[0].total, Some(1024));
        assert_eq!(before.active_targets[0].received_bytes, 512);
        assert_eq!(before.active_targets[0].received_total, Some(1024));

        target_a.provider(ProgressUpdate {
            invocation: Some(Invocation {
                request_id,
                attempt: 1,
                lease_id: 7,
                instance_id: "instance".into(),
                ..Default::default()
            }),
            sequence: 2,
            progress: None,
            availability: ProgressAvailability::Unavailable(weft_plugin_host::Error::Closed),
            finished: false,
        });
        let after = progress.latest();
        assert!(after.stage.is_none());
        assert_eq!(after.received_bytes, 512);
        assert_eq!(after.received_total, Some(1024));
        let entry = &after.active_targets[0];
        assert_eq!(entry.phase, ProgressPhase::Unspecified);
        assert_eq!(entry.unit, ProgressUnit::Unspecified);
        assert_eq!(entry.total_kind, ProgressTotalKind::Unspecified);
        assert_eq!(entry.stage_state, ProgressStageState::Unspecified);
        assert_eq!(entry.completed, 0);
        assert_eq!(entry.total, None);
        assert_eq!(entry.duration_ms, 0);
        assert_eq!(entry.received_bytes, 512);
        assert_eq!(entry.received_total, Some(1024));
    }

    #[test]
    fn publish_keeps_writer_receipts_bound_to_each_target() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "bound-receipts".into(),
        };
        let progress = ProgressState::with_capacity(job, "node".into(), true, 4);
        progress.update_snapshot(|s| s.attempt = Some(1));

        let a = "a".repeat(64);
        let b = "b".repeat(64);
        let c = "c".repeat(64);
        let guard_a = progress.begin_active_target(&a);
        let guard_b = progress.begin_active_target(&b);
        progress.for_target(&a).transfer(0, 111, Some(111), 0);
        progress.for_target(&b).transfer(0, 9999, Some(9999), 0);
        drop(guard_a);
        drop(guard_b);
        assert_eq!(progress.latest().target_key.as_deref(), Some(b.as_str()));
        assert_eq!(progress.latest().received_bytes, 9999);

        let events = capture_stage_events(|| {
            let first = progress
                .for_target(&a)
                .visible_stage(ProgressPhase::Publish, "publish");
            let snap_a = progress.latest();
            assert_eq!(snap_a.target_key.as_deref(), Some(a.as_str()));
            assert_eq!(snap_a.received_bytes, 111);
            assert_eq!(snap_a.received_total, Some(111));

            // A target with no writer transfer must report 0 bytes, never target-a or target-b's bytes.
            let second = progress
                .for_target(&c)
                .visible_stage(ProgressPhase::Publish, "publish");
            let snap_c = progress.latest();
            assert_eq!(snap_c.target_key.as_deref(), Some(c.as_str()));
            assert_eq!(snap_c.received_bytes, 0);
            assert_eq!(snap_c.received_total, None);
            first.finish(ProgressStageState::Finished);
            second.finish(ProgressStageState::Finished);
        });

        assert_eq!(events.len(), 4);
        assert_eq!(events[0]["stage_id"], events[2]["stage_id"]);
        assert_eq!(events[1]["stage_id"], events[3]["stage_id"]);
        assert_ne!(events[0]["stage_id"], events[1]["stage_id"]);
        assert_eq!(
            events[0].get("target_key").map(String::as_str),
            Some(a.as_str())
        );
        assert_eq!(
            events[0].get("received_bytes").map(String::as_str),
            Some("111")
        );
        assert_eq!(
            events[1].get("target_key").map(String::as_str),
            Some(c.as_str())
        );
        assert_eq!(
            events[1].get("received_bytes").map(String::as_str),
            Some("0")
        );
    }

    #[test]
    fn multi_target_publish_batch_preserves_per_target_duration_ms() {
        use std::time::Duration;

        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "batch-publish-duration".into(),
        };
        let progress = ProgressState::with_capacity(job, "node".into(), true, 4);
        progress.update_snapshot(|s| s.attempt = Some(1));

        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(10);
        let t2 = t0 + Duration::from_millis(70);
        let t3 = t0 + Duration::from_millis(95);

        let a = progress.for_target("target-a");
        let b = progress.for_target("target-b");

        let events = capture_stage_events(|| {
            let mut timers = Vec::new();
            for (target, now) in [(&a, t0), (&b, t1)] {
                target.phase_at(ProgressPhase::Publish, ProgressStageState::Running, now);
                let timer = stages::Timer::new(ProgressPhase::Publish, "publish", now);
                timer.start(target);
                timers.push(timer);
            }
            for ((target, now, duration), timer) in
                [(&a, t2, 70), (&b, t3, 85)].into_iter().zip(timers)
            {
                target.phase_at(ProgressPhase::Publish, ProgressStageState::Finished, now);
                timer.emit(target, ProgressStageState::Finished, now, None, None, None);
                assert_eq!(
                    progress.latest().publish_stage.unwrap().duration_ms,
                    duration
                );
            }
        });
        assert_eq!(events[2]["duration_ms"], "70");
        assert_eq!(events[3]["duration_ms"], "85");
        assert!(
            progress
                .shared
                .tracker
                .lock()
                .unwrap()
                .stage_starts
                .is_empty()
        );
    }

    #[test]
    fn provider_stage_instance_change_emits_new_event_and_resets_timer() {
        use std::time::Duration;

        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "stage-instance-reset".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::with_capacity(job, "node".into(), true, 2);
        progress.update_snapshot(|s| s.attempt = Some(1));
        let _guard = progress.begin_active_target("target-a");
        let target_a = progress.for_target("target-a");

        let t0 = Instant::now();
        let t1 = t0 + Duration::from_millis(50);
        let t2 = t0 + Duration::from_millis(60);
        let t3 = t0 + Duration::from_millis(85);

        let update = |sequence: u64,
                      stage_instance: u64,
                      unit: ProgressUnit,
                      completed: u64,
                      total: u64,
                      state: ProgressStageState| ProgressUpdate {
            invocation: Some(Invocation {
                request_id: request_id.clone(),
                attempt: 1,
                lease_id: 3,
                instance_id: "instance".into(),
                ..Default::default()
            }),
            sequence,
            progress: Some(Progress {
                stage_instance,
                phase: ProgressPhase::Resolve.into(),
                unit: unit.into(),
                completed,
                total: Some(total),
                total_kind: ProgressTotalKind::Exact.into(),
                stage_state: state.into(),
                ..Default::default()
            }),
            availability: ProgressAvailability::Available,
            finished: state != ProgressStageState::Running,
        };

        let events = capture_stage_events(|| {
            target_a.provider_at(
                update(1, 1, ProgressUnit::Items, 1, 2, ProgressStageState::Running),
                t0,
            );
            // Same (lease_id, stage_instance) while Running: no duplicate stage event.
            target_a.provider_at(
                update(2, 1, ProgressUnit::Items, 2, 2, ProgressStageState::Running),
                t1,
            );
            // New stage_instance with identical phase + Running state: emits event and resets timer.
            target_a.provider_at(
                update(
                    3,
                    2,
                    ProgressUnit::Bytes,
                    0,
                    100,
                    ProgressStageState::Running,
                ),
                t2,
            );
            // Finishing stage_instance 2 measures only from t2 (25 ms), not t0 (85 ms).
            target_a.provider_at(
                update(
                    4,
                    2,
                    ProgressUnit::Bytes,
                    100,
                    100,
                    ProgressStageState::Finished,
                ),
                t3,
            );
        });

        assert_eq!(events.len(), 4);
        assert_eq!(events[0]["stage_id"], events[1]["stage_id"]);
        assert_eq!(events[2]["stage_id"], events[3]["stage_id"]);
        assert_ne!(events[0]["stage_id"], events[2]["stage_id"]);
        assert_eq!(events[0]["stage_state"], "1");
        assert_eq!(events[1]["stage_state"], "0");
        assert_eq!(events[1]["duration_ms"], "60");
        assert_eq!(events[2]["stage_state"], "1");
        assert_eq!(events[2]["duration_ms"], "0");
        assert_eq!(events[3]["stage_state"], "2");
        assert_eq!(events[3]["duration_ms"], "25");
        assert_eq!(progress.latest().active_targets[0].duration_ms, 25);
    }

    fn test_job_snapshot(key: JobKey, state: JobState, attempt: u64) -> JobSnapshot {
        JobSnapshot {
            request: crate::SubmitJob {
                key,
                publication_scope: "scope".into(),
                target_node: "node".into(),
                plugin_id: "plugin".into(),
                artifact: "artifact".into(),
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "app".into(),
                    workspace_id: "ws".into(),
                },
                parent_item_id: None,
                source: "source".into(),
                incremental: None,
                expected_root: None,
                name: "job".into(),
                max_file_bytes: 1024 * 1024 * 1024,
            },
            request_digest: "digest".into(),
            state,
            paused_by_user: false,
            attempt,
            worker_id: Some("worker".into()),
            lease_until_ms: None,
            revision: 1,
            root_target: Some("root".into()),
            candidate_checkpoint: None,
            confirmed_skips: 0,
            skip_counts: Default::default(),
            targets: 1,
            placements: 0,
            published_files: 0,
            published_bytes: 0,
            failure: None,
        }
    }

    #[test]
    fn d05_retry_regression_40_to_30_to_50_mib_preserves_high_water_and_counts_retried() {
        const MIB: u64 = 1024 * 1024;
        const TOTAL: u64 = 100 * MIB;

        // 1) In-process per-file retry: confirmed 40 MiB -> reset_active_target -> recover 30 MiB
        //    -> stream 30..35 -> 35..45 -> 45..50 MiB while a sibling target stays undisturbed.
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "d05-in-process-retry".into(),
        };
        let progress = ProgressState::with_capacity(job.clone(), "node".into(), true, 4);
        let initial_job = test_job_snapshot(job.clone(), JobState::Running, 1);
        progress.claimed(
            &initial_job,
            &JobTransfer {
                known_bytes: TOTAL + 20 * MIB,
                files_known: 2,
                ..Default::default()
            },
        );
        let _guard_a = progress.begin_active_target("target-a");
        let _guard_b = progress.begin_active_target("target-b");
        let target_a = progress.for_target("target-a");
        let target_b = progress.for_target("target-b");

        // Sibling target B confirms 12 MiB and must never be disturbed by A's retry.
        target_b.transfer(0, 12 * MIB, Some(20 * MIB), 0);

        // Target A confirms 40 MiB across two chunks.
        target_a.transfer(0, 20 * MIB, Some(TOTAL), 0);
        target_a.transfer(20 * MIB, 40 * MIB, Some(TOTAL), 0);
        let confirmed = progress.latest();
        let stage_before_retry = confirmed.stage.as_ref().unwrap().stage_instance;
        assert_eq!(confirmed.bytes_done_total, 52 * MIB);
        assert_eq!(confirmed.bytes_retried, 0);
        assert_eq!(confirmed.received_bytes, 40 * MIB);
        let entry_a = confirmed
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-a")
            .unwrap();
        assert_eq!(entry_a.received_bytes, 40 * MIB);
        assert_eq!(entry_a.completed, 40 * MIB);

        // Per-file retry resets stage/provider/leases without dropping A's 40 MiB high-water
        // or touching sibling B.
        target_a.reset_active_target();
        let after_reset = progress.latest();
        assert_eq!(after_reset.bytes_done_total, 52 * MIB);
        assert_eq!(after_reset.bytes_retried, 0);
        assert_eq!(after_reset.received_bytes, 40 * MIB);
        assert!(after_reset.stage.is_none());
        let entry_a = after_reset
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-a")
            .unwrap();
        assert_eq!(entry_a.received_bytes, 40 * MIB);
        assert_eq!(entry_a.received_total, Some(TOTAL));
        let entry_b = after_reset
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-b")
            .unwrap();
        assert_eq!(entry_b.received_bytes, 12 * MIB);
        assert_eq!(entry_b.completed, 12 * MIB);

        // Recovery settles at 30 MiB on disk while confirmed high-water is 40 MiB.
        target_a.transfer(30 * MIB, 30 * MIB, Some(TOTAL), 40 * MIB);
        let recovered = progress.latest();
        let stage_after_retry = recovered.stage.as_ref().unwrap().stage_instance;
        assert!(stage_after_retry > stage_before_retry);
        assert_eq!(recovered.bytes_done_total, 52 * MIB);
        assert_eq!(recovered.bytes_retried, 0);
        assert_eq!(recovered.received_bytes, 40 * MIB);
        assert_eq!(recovered.stage.as_ref().unwrap().completed, 40 * MIB);
        let entry_a = recovered
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-a")
            .unwrap();
        assert_eq!(entry_a.received_bytes, 40 * MIB);
        assert_eq!(entry_a.completed, 40 * MIB);

        // Partial retry 30 -> 35 MiB: effective completed remains 40 MiB, retried += 5 MiB.
        target_a.transfer(30 * MIB, 35 * MIB, Some(TOTAL), 40 * MIB);
        let partial = progress.latest();
        assert_eq!(
            partial.stage.as_ref().unwrap().stage_instance,
            stage_after_retry
        );
        assert_eq!(partial.bytes_done_total, 52 * MIB);
        assert_eq!(partial.bytes_retried, 5 * MIB);
        assert_eq!(partial.received_bytes, 40 * MIB);
        assert_eq!(partial.stage.as_ref().unwrap().completed, 40 * MIB);
        let entry_a = partial
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-a")
            .unwrap();
        assert_eq!(entry_a.received_bytes, 40 * MIB);
        assert_eq!(entry_a.completed, 40 * MIB);

        // Straddling high-water 35 -> 45 MiB: +5 MiB retried (35..40) and +5 MiB fresh (40..45).
        target_a.transfer(35 * MIB, 45 * MIB, Some(TOTAL), 40 * MIB);
        let crossed = progress.latest();
        assert_eq!(crossed.bytes_done_total, 57 * MIB);
        assert_eq!(crossed.bytes_retried, 10 * MIB);
        assert_eq!(crossed.received_bytes, 45 * MIB);
        assert_eq!(crossed.stage.as_ref().unwrap().completed, 45 * MIB);

        // Advancing beyond high-water 45 -> 50 MiB: +5 MiB fresh, 0 retried.
        target_a.transfer(45 * MIB, 50 * MIB, Some(TOTAL), 40 * MIB);
        let final_snap = progress.latest();
        assert_eq!(final_snap.bytes_done_total, 62 * MIB);
        assert_eq!(final_snap.bytes_retried, 10 * MIB);
        assert_eq!(final_snap.received_bytes, 50 * MIB);
        assert_eq!(final_snap.stage.as_ref().unwrap().completed, 50 * MIB);
        let entry_a = final_snap
            .active_targets
            .iter()
            .find(|t| t.target_key == "target-a")
            .unwrap();
        assert_eq!(entry_a.received_bytes, 50 * MIB);
        assert_eq!(entry_a.completed, 50 * MIB);

        // Inverted / malformed range (completed < start) must neither panic nor shrink counters.
        target_a.transfer(50 * MIB, 30 * MIB, Some(TOTAL), 40 * MIB);
        let after_inverted = progress.latest();
        assert_eq!(after_inverted.bytes_done_total, 62 * MIB);
        assert_eq!(after_inverted.bytes_retried, 10 * MIB);
        assert_eq!(after_inverted.received_bytes, 50 * MIB);
        assert_eq!(after_inverted.stage.as_ref().unwrap().completed, 50 * MIB);

        // 2) Cross-restart / attempt 2 recovery: SQL restored 40 MiB, disk regressed to 30 MiB,
        //    single-step transfer 30 -> 50 MiB must yield effective 50 MiB and +10 MiB retried.
        let restarted = ProgressState::with_capacity(job.clone(), "node".into(), true, 2);
        let attempt2 = test_job_snapshot(job, JobState::Running, 2);
        restarted.claimed(
            &attempt2,
            &JobTransfer {
                bytes_done_total: 40 * MIB,
                bytes_retried: 0,
                known_bytes: TOTAL,
                files_known: 1,
                ..Default::default()
            },
        );
        let _guard = restarted.begin_active_target("target-a");
        let target = restarted.for_target("target-a");
        target.transfer(30 * MIB, 30 * MIB, Some(TOTAL), 40 * MIB);
        let resumed = restarted.latest();
        assert!(resumed.restored);
        assert_eq!(resumed.bytes_done_total, 40 * MIB);
        assert_eq!(resumed.bytes_retried, 0);
        assert_eq!(resumed.received_bytes, 40 * MIB);
        assert_eq!(resumed.active_targets[0].received_bytes, 40 * MIB);
        assert_eq!(resumed.active_targets[0].completed, 40 * MIB);

        target.transfer(30 * MIB, 50 * MIB, Some(TOTAL), 40 * MIB);
        let after = restarted.latest();
        assert_eq!(after.bytes_done_total, 50 * MIB);
        assert_eq!(after.bytes_retried, 10 * MIB);
        assert_eq!(after.received_bytes, 50 * MIB);
        assert_eq!(after.active_targets[0].received_bytes, 50 * MIB);
        assert_eq!(after.active_targets[0].completed, 50 * MIB);
        assert_eq!(after.percent, Some(50));
    }

    #[test]
    fn out_of_order_stale_attempt_and_retired_lease_updates_are_ignored() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "stale-and-ooo".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::with_capacity(job, "node".into(), true, 2);
        progress.update_snapshot(|s| s.attempt = Some(2));
        let _guard = progress.begin_active_target("target-a");
        let target_a = progress.for_target("target-a");

        let make_attempt_update =
            |attempt: u64, req_id: &str, lease_id: u64, sequence: u64, completed: u64| {
                ProgressUpdate {
                    invocation: Some(Invocation {
                        request_id: req_id.to_owned(),
                        attempt,
                        lease_id,
                        instance_id: "instance".into(),
                        ..Default::default()
                    }),
                    sequence,
                    progress: Some(Progress {
                        stage_instance: 1,
                        phase: ProgressPhase::SourceDownload.into(),
                        unit: ProgressUnit::Bytes.into(),
                        completed,
                        total: Some(1000),
                        total_kind: ProgressTotalKind::Exact.into(),
                        stage_state: ProgressStageState::Running.into(),
                        ..Default::default()
                    }),
                    availability: ProgressAvailability::Available,
                    finished: false,
                }
            };

        // Valid attempt 2 frame at sequence 5 establishes live state.
        target_a.provider(make_attempt_update(2, &request_id, 10, 5, 500));
        let baseline = progress.latest();
        assert_eq!(baseline.active_targets[0].completed, 500);

        // Stale attempt 1, wrong request_id, missing invocation, duplicate sequence 5, and
        // out-of-order sequence 3 must ALL be dropped without advancing snapshot.sequence.
        target_a.provider(make_attempt_update(1, &request_id, 10, 99, 10));
        target_a.provider(make_attempt_update(2, "other-request", 10, 6, 600));
        target_a.provider(ProgressUpdate {
            invocation: None,
            sequence: 6,
            progress: None,
            availability: ProgressAvailability::Available,
            finished: false,
        });
        target_a.provider(make_attempt_update(2, &request_id, 10, 5, 100));
        target_a.provider(make_attempt_update(2, &request_id, 10, 3, 200));
        let unchanged = progress.latest();
        assert_eq!(unchanged.sequence, baseline.sequence);
        assert_eq!(unchanged.active_targets[0].completed, 500);

        // Resetting the active target retires lease 10; later frames on lease 10 are rejected,
        // while a new lease 11 on attempt 2 is accepted cleanly.
        target_a.reset_active_target();
        let after_reset = progress.latest();
        target_a.provider(make_attempt_update(2, &request_id, 10, 6, 600));
        assert_eq!(progress.latest().sequence, after_reset.sequence);

        target_a.provider(make_attempt_update(2, &request_id, 11, 1, 700));
        let recovered = progress.latest();
        assert!(recovered.sequence > after_reset.sequence);
        assert_eq!(recovered.active_targets[0].completed, 700);
    }

    #[test]
    fn stage_transitions_and_target_completion_preserve_monotonic_sequence_and_percent_cap() {
        let job = JobKey {
            namespace: "progress-contract".into(),
            command_id: "stage-transitions-complete".into(),
        };
        let request_id = job.request_id().unwrap();
        let progress = ProgressState::with_capacity(job.clone(), "node".into(), true, 4);
        let running_job = test_job_snapshot(job.clone(), JobState::Running, 1);
        progress.claimed(
            &running_job,
            &JobTransfer {
                known_bytes: 200,
                files_known: 2,
                ..Default::default()
            },
        );
        let mut last_seq = progress.latest().sequence;
        let mut assert_seq_grew = |snap: &ProgressSnapshot| {
            assert!(
                snap.sequence > last_seq,
                "sequence did not grow: {} <= {last_seq}",
                snap.sequence
            );
            last_seq = snap.sequence;
        };

        // Discover summary stage does not enter active_targets.
        progress
            .for_target("root")
            .phase(ProgressPhase::Discover, ProgressStageState::Finished);
        let snap = progress.latest();
        assert_seq_grew(&snap);
        assert!(snap.active_targets.is_empty());
        assert_eq!(
            snap.discover_stage
                .as_ref()
                .map(|s| (s.phase, s.stage_state)),
            Some((ProgressPhase::Discover, ProgressStageState::Finished))
        );

        let guard_a = progress.begin_active_target("target-a");
        assert_seq_grew(&progress.latest());
        let guard_b = progress.begin_active_target("target-b");
        assert_seq_grew(&progress.latest());
        let target_a = progress.for_target("target-a");
        let target_b = progress.for_target("target-b");

        // Verify -> SourceDownload -> Transfer -> Seal -> Publish transitions on target A.
        target_a.phase(ProgressPhase::Verify, ProgressStageState::Running);
        let s1 = progress.latest();
        assert_seq_grew(&s1);
        let verify_inst = s1.stage.as_ref().unwrap().stage_instance;

        target_a.provider(make_update(
            &request_id,
            1,
            1,
            ProgressPhase::SourceDownload,
            100,
            Some(100),
            true,
        ));
        let s2 = progress.latest();
        assert_seq_grew(&s2);

        target_a.transfer(0, 100, Some(100), 0);
        let s3 = progress.latest();
        assert_seq_grew(&s3);
        let transfer_inst = s3.stage.as_ref().unwrap().stage_instance;
        assert!(transfer_inst > verify_inst);
        assert_eq!(s3.percent, Some(50));

        target_a.phase(ProgressPhase::Seal, ProgressStageState::Finished);
        let s4 = progress.latest();
        assert_seq_grew(&s4);
        assert!(s4.stage.as_ref().unwrap().stage_instance > transfer_inst);

        target_a.phase(ProgressPhase::Publish, ProgressStageState::Finished);
        let s5 = progress.latest();
        assert_seq_grew(&s5);
        assert_eq!(
            s5.publish_stage.as_ref().map(|s| s.stage_state),
            Some(ProgressStageState::Finished)
        );

        // Completing target A removes it from active_targets, increments targets_done, and
        // refocuses the snapshot onto still-active target B.
        target_b.transfer(0, 100, Some(100), 0);
        assert_seq_grew(&progress.latest());
        target_a.target_done();
        drop(guard_a);
        let s6 = progress.latest();
        assert_seq_grew(&s6);
        assert_eq!(s6.targets_done, 1);
        assert_eq!(s6.active_targets.len(), 1);
        assert_eq!(s6.active_targets[0].target_key, "target-b");
        // Even with 200/200 bytes transferred, percent MUST stay capped at 99% until terminal Completed.
        assert_eq!(s6.bytes_done_total, 200);
        assert_eq!(s6.percent, Some(99));

        target_b.target_done();
        drop(guard_b);
        let before_finish = progress.latest();
        assert_seq_grew(&before_finish);
        assert_eq!(before_finish.targets_done, 2);
        assert!(before_finish.active_targets.is_empty());
        assert_eq!(before_finish.percent, Some(99));

        let completed_record =
            JobRecord::Full(Box::new(test_job_snapshot(job, JobState::Completed, 1)));
        progress.finish(Ok(&completed_record));
        let done = progress.latest();
        assert_seq_grew(&done);
        assert!(matches!(done.outcome, ProgressOutcome::Succeeded));
        assert_eq!(done.durable_state, Some(JobState::Completed));
        assert_eq!(done.percent, Some(100));
    }
}
