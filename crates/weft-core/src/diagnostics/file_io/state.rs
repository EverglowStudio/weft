use crate::diagnostics::Outcome;
use serde::Serialize;
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
};
use web_time::Instant;

pub const MAX_ACTIVE_TASKS: usize = 64;
pub const MAX_ACTIVE_PHASES: usize = 16;
pub const MAX_COMPLETED_TASKS: usize = 64;
pub const MAX_PHASE_EVENTS: u64 = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    Ingest,
    Withdraw,
    Close,
}

/// Inclusive phase durations overlap. Never sum them to infer wall time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Queue,
    Claim,
    Execute,
    ContextPreparation,
    Resolve,
    Discover,
    Download,
    StageWrite,
    RpcDrain,
    DiskDrain,
    Sql,
    Prepare,
    CasQueue,
    CasReady,
    CasImport,
    Copy,
    Verify,
    ManifestPublish,
    ObjectPublish,
    Publish,
    Cleanup,
    HeartbeatDrain,
    CompletionDrain,
    Close,
    RemoteAck,
}

impl Phase {
    pub const ALL: [Self; 25] = [
        Self::Queue,
        Self::Claim,
        Self::Execute,
        Self::ContextPreparation,
        Self::Resolve,
        Self::Discover,
        Self::Download,
        Self::StageWrite,
        Self::RpcDrain,
        Self::DiskDrain,
        Self::Sql,
        Self::Prepare,
        Self::CasQueue,
        Self::CasReady,
        Self::CasImport,
        Self::Copy,
        Self::Verify,
        Self::ManifestPublish,
        Self::ObjectPublish,
        Self::Publish,
        Self::Cleanup,
        Self::HeartbeatDrain,
        Self::CompletionDrain,
        Self::Close,
        Self::RemoteAck,
    ];
}

/// Waiting is a caller-visible boundary, not a guess about a DB/OS/provider's
/// internal scheduling. `None` also covers synchronous computation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    None,
    IngestSlot,
    Provider,
    WriterInput,
    WriterCapacity,
    FileQueue,
    BlockingIo,
    Database,
    OwnedDrain,
}

/// Content IO counts successful read/write return values, including partial IO
/// before an error. It is not physical device traffic. Hash passes count started
/// sequential scans, even if later interrupted; completion is counted separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Counter {
    ReceivedBytes,
    ReadBytes,
    WriteBytes,
    ManifestReadBytes,
    ManifestWriteBytes,
    WholeHashBytes,
    WholeHashPasses,
    WholeHashCompleted,
    ChunkHashBytes,
    ChunkHashPasses,
    ChunkHashCompleted,
    CopyPasses,
    RetryAttempts,
    DedupHits,
    RemoteAcks,
}

pub const COUNTER_COUNT: usize = 15;

#[derive(Debug, Clone, Serialize)]
pub struct ActivePhase {
    pub operation_id: u64,
    pub parent_id: u64,
    pub phase: Phase,
    /// Monotonic microseconds since this process's first file observation.
    pub started_us: u64,
    pub last_progress_us: u64,
    pub wait: WaitReason,
}

#[derive(Debug, Clone, Serialize)]
pub struct PhaseSummary {
    pub phase: Phase,
    pub started: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub interrupted: u64,
    pub inclusive_us: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TaskSnapshot {
    pub task_id: u64,
    pub run_id: u64,
    pub kind: TaskKind,
    /// Zero means no durable claim was obtained. Never predicted from query.
    pub attempt: u64,
    pub started_us: u64,
    pub last_progress_us: u64,
    pub elapsed_us: u64,
    pub outcome: Option<Outcome>,
    /// Set only by the owner after its real joins. Drop always leaves this false.
    pub drained: bool,
    /// Indexed by `Counter as usize`. Fixed size; counters saturate at u64::MAX.
    pub counters: [u64; COUNTER_COUNT],
    pub active: Vec<ActivePhase>,
    pub phases: Vec<PhaseSummary>,
    pub omitted_active_phases: u64,
    pub omitted_phase_events: u64,
}

impl TaskSnapshot {
    pub fn count(&self, counter: Counter) -> u64 {
        self.counters[counter as usize]
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Snapshot {
    pub active: Vec<TaskSnapshot>,
    pub completed: Vec<TaskSnapshot>,
    pub omitted_tasks: u64,
    pub evicted_completions: u64,
}

pub(super) fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    // An observation must not replace a business result after an unrelated panic.
    value.lock().unwrap_or_else(|error| error.into_inner())
}

pub(super) fn add(value: &AtomicU64, amount: u64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |previous| {
        Some(previous.saturating_add(amount))
    });
}

static CLOCK: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
static NEXT_ID: AtomicU64 = AtomicU64::new(1);

pub(super) fn now() -> u64 {
    u64::try_from(CLOCK.elapsed().as_micros()).unwrap_or(u64::MAX)
}

pub(super) fn next_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

pub(super) struct PhaseMeter {
    pub started: AtomicU64,
    pub succeeded: AtomicU64,
    pub failed: AtomicU64,
    pub interrupted: AtomicU64,
    pub elapsed: AtomicU64,
}

impl PhaseMeter {
    const fn new() -> Self {
        Self {
            started: AtomicU64::new(0),
            succeeded: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            interrupted: AtomicU64::new(0),
            elapsed: AtomicU64::new(0),
        }
    }
}

pub(super) struct Data {
    pub dispatch: tracing::Dispatch,
    pub task_id: u64,
    pub run_id: u64,
    pub kind: TaskKind,
    pub attempt: AtomicU64,
    pub started: u64,
    pub progress: AtomicU64,
    pub counters: [AtomicU64; COUNTER_COUNT],
    pub phases: [PhaseMeter; Phase::ALL.len()],
    pub active: Mutex<[Option<ActivePhase>; MAX_ACTIVE_PHASES]>,
    pub omitted_active: AtomicU64,
    pub event_count: AtomicU64,
    pub omitted_events: AtomicU64,
}

impl Data {
    pub fn new(task_id: u64, run_id: u64, kind: TaskKind) -> Self {
        let started = now();
        Self {
            dispatch: tracing::dispatcher::get_default(Clone::clone),
            task_id,
            run_id,
            kind,
            attempt: AtomicU64::new(0),
            started,
            progress: AtomicU64::new(started),
            counters: [const { AtomicU64::new(0) }; COUNTER_COUNT],
            phases: [const { PhaseMeter::new() }; Phase::ALL.len()],
            active: Mutex::new([const { None }; MAX_ACTIVE_PHASES]),
            omitted_active: AtomicU64::new(0),
            event_count: AtomicU64::new(0),
            omitted_events: AtomicU64::new(0),
        }
    }

    pub fn snapshot(&self, outcome: Option<Outcome>, drained: bool) -> TaskSnapshot {
        TaskSnapshot {
            task_id: self.task_id,
            run_id: self.run_id,
            kind: self.kind,
            attempt: self.attempt.load(Ordering::Relaxed),
            started_us: self.started,
            last_progress_us: self.progress.load(Ordering::Relaxed),
            elapsed_us: now().saturating_sub(self.started),
            outcome,
            drained,
            counters: std::array::from_fn(|i| self.counters[i].load(Ordering::Relaxed)),
            active: lock(&self.active).iter().flatten().cloned().collect(),
            phases: Phase::ALL
                .into_iter()
                .map(|phase| {
                    let meter = &self.phases[phase as usize];
                    PhaseSummary {
                        phase,
                        started: meter.started.load(Ordering::Relaxed),
                        succeeded: meter.succeeded.load(Ordering::Relaxed),
                        failed: meter.failed.load(Ordering::Relaxed),
                        interrupted: meter.interrupted.load(Ordering::Relaxed),
                        inclusive_us: meter.elapsed.load(Ordering::Relaxed),
                    }
                })
                .collect(),
            omitted_active_phases: self.omitted_active.load(Ordering::Relaxed),
            omitted_phase_events: self.omitted_events.load(Ordering::Relaxed),
        }
    }
}

pub(super) struct Registry {
    pub active: [Option<Arc<Data>>; MAX_ACTIVE_TASKS],
    pub completed: VecDeque<TaskSnapshot>,
    pub omitted: u64,
    pub evicted: u64,
}

pub(super) static REGISTRY: Mutex<Registry> = Mutex::new(Registry {
    active: [const { None }; MAX_ACTIVE_TASKS],
    completed: VecDeque::new(),
    omitted: 0,
    evicted: 0,
});

/// Bounded, best-effort concurrent view. No IO, user input, errors, or byte
/// samples are retained. Completed summaries are a FIFO, not an audit history.
pub fn snapshot() -> Snapshot {
    let registry = lock(&REGISTRY);
    Snapshot {
        active: registry
            .active
            .iter()
            .flatten()
            .map(|data| data.snapshot(None, false))
            .collect(),
        completed: registry.completed.iter().cloned().collect(),
        omitted_tasks: registry.omitted,
        evicted_completions: registry.evicted,
    }
}
