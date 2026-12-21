use crate::jobs::{
    ClaimInspection, CompletedJobReceipt, JobClaim, JobError, JobKey, JobRecord, JobResult,
    JobSnapshot, JobState, JobStore, SettledJobReceipt, SubmitJob, TargetExclusion,
    UnsuccessfulCompactionPrecheck, validate_lease,
};
use crate::{
    Error, ProgressSnapshot, ProgressStream, Result,
    detached::DetachedFileReader,
    disk::Staging,
    pipeline,
    progress::{ProgressState, Stage},
};
use futures::{
    FutureExt,
    future::{BoxFuture, FusedFuture},
};
use std::{
    collections::{BTreeSet, HashMap},
    io::Read,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use weft_core::task::Owned;
use weft_core::{
    diagnostics::file_io::{self, Phase, Task, TaskKind, WaitReason},
    diagnostics::{Observation, Operation, Outcome},
    managed_files::ManagedFiles,
};
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{
    CancellationToken, MAX_QUEUED, Manifest, ProgressPhase, ProgressStageState, ProviderCapacity,
};
use weft_storage::Store;

tokio::task_local! { static IN_COMPLETION_OBSERVER: (); }

type RunResult<T> = std::result::Result<T, RunFailure>;
type Completion = Owned<RunResult<JobRecord>>;
type SealCompletion = Owned<Result<weft_core::files::FileManifest>>;
type Deactivation = Owned<Result<()>>;

// Keep the claim's settlement proof on the shared result. A later join, reap
// or withdrawal must never infer settlement from the current state of a job.
#[derive(Clone, Debug)]
enum RunFailure {
    Shutdown(Error),
    Settled(Error),
}

impl RunFailure {
    fn error(&self) -> &Error {
        match self {
            Self::Shutdown(error) | Self::Settled(error) => error,
        }
    }

    fn interrupted(&self) -> bool {
        self.error().interrupted()
    }

    fn after_persistence(error: Error, persisted: JobResult<JobSnapshot>) -> Self {
        let ordinary = error.is_provider_failure()
            || matches!(
                error,
                Error::Job(JobError::SourceChanged | JobError::FileSizeLimit { .. })
            );
        match persisted {
            Ok(snapshot)
                if ordinary
                    && snapshot.state == JobState::Failed
                    && snapshot.failure.as_ref() == Some(&error.failure()) =>
            {
                Self::Settled(error)
            }
            Ok(_) | Err(JobError::LeaseLost | JobError::Fenced) => Self::Shutdown(error),
            Err(cleanup) => Self::Shutdown(Error::combine(error, cleanup.into())),
        }
    }
}

impl From<Error> for RunFailure {
    fn from(error: Error) -> Self {
        Self::Shutdown(error)
    }
}

impl From<JobError> for RunFailure {
    fn from(error: JobError) -> Self {
        Error::from(error).into()
    }
}

impl From<RunFailure> for Error {
    fn from(failure: RunFailure) -> Self {
        match failure {
            RunFailure::Shutdown(error) | RunFailure::Settled(error) => error,
        }
    }
}

#[derive(Default)]
struct Failures {
    first: Option<Error>,
    shutdown: Option<Error>,
}

impl Failures {
    fn retain(&mut self, failure: RunFailure) {
        if let RunFailure::Shutdown(error) = &failure {
            self.shutdown.get_or_insert_with(|| error.clone());
        }
        self.first.get_or_insert_with(|| failure.into());
    }
}

type SubmissionRecords = Arc<[JobResult<JobRecord>]>;

struct SubmissionBatch {
    requests: Vec<SubmitJob>,
    records: Owned<Result<SubmissionRecords>>,
}

const PROCESSING_SLOTS: usize = 2;
const PROCESSING_QUEUE: usize = 32;

struct WorkPool {
    running: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
    check: Option<DownloadAdmission>,
}

impl WorkPool {
    fn new(running: usize, waiting: usize, check: Option<DownloadAdmission>) -> Self {
        Self {
            running: Arc::new(Semaphore::new(running)),
            waiting: Arc::new(Semaphore::new(waiting)),
            check,
        }
    }
}

struct RunSlots {
    artifact: Arc<Semaphore>,
    provider: Arc<Semaphore>,
    running: Arc<Semaphore>,
}

type RunPermits = [OwnedSemaphorePermit; 3];

impl RunSlots {
    // Wait for the narrowest limit before consuming shared capacity.
    fn try_acquire(&self) -> Option<RunPermits> {
        Some([
            self.artifact.clone().try_acquire_owned().ok()?,
            self.provider.clone().try_acquire_owned().ok()?,
            self.running.clone().try_acquire_owned().ok()?,
        ])
    }

    async fn acquire(self) -> Result<RunPermits> {
        Ok([
            self.artifact
                .acquire_owned()
                .await
                .map_err(|_| Error::Closed)?,
            self.provider
                .acquire_owned()
                .await
                .map_err(|_| Error::Closed)?,
            self.running
                .acquire_owned()
                .await
                .map_err(|_| Error::Closed)?,
        ])
    }
}

struct QueuedRun {
    waiting: OwnedSemaphorePermit,
    slots: RunSlots,
    ready: Option<(RunPermits, ClaimInspection)>,
    observation: file_io::PhaseGuard,
    stage: Stage,
    check: Option<DownloadAdmission>,
}

/// A host wakeup after an owned attempt/control task has drained. This is not a
/// publication acknowledgment. The callback is fixed at construction and is
/// awaited even when every RunHandle/wait observer has been dropped.
pub type CompletionObserver = Arc<
    dyn Fn() -> BoxFuture<'static, std::result::Result<(), weft_core::ConnectError>> + Send + Sync,
>;

/// A synchronous host resource check after download permits are acquired and
/// before claiming a job. Runs on the blocking pool without a SQL transaction.
/// Return ResourceExhausted to let the caller retry the unclaimed job later.
pub type DownloadAdmission =
    Arc<dyn Fn() -> std::result::Result<(), weft_core::ConnectError> + Send + Sync>;

/// Host-owned preparation after the durable claim exists. Keep any RoutePermit
/// alive through the original RunHandle completion; returned bytes do not own it.
/// The callback must observe cancellation and join its own IO before returning.
pub type ContextPreparation = Arc<
    dyn Fn(
            Attempt,
            CancellationToken,
        ) -> BoxFuture<'static, std::result::Result<Vec<u8>, weft_core::ConnectError>>
        + Send
        + Sync,
>;

enum ContextInput {
    Fixed(Vec<u8>),
    Prepared(ContextPreparation),
    Resumable(ContextPreparation, TargetExclusion),
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Shared with the plugin host and route runtime. Manifests may lower the
    /// number of running jobs for an individual provider.
    pub provider_capacity: ProviderCapacity,
    /// Database-clock claim duration; heartbeat runs every third of this value.
    pub lease_ms: u32,
    /// Provider call timeout. During a Read only validated data renews this budget.
    pub call_timeout: Duration,
    /// Total reserved raw staging bytes, including recoverable files on reopen.
    /// CAS copies need additional filesystem space and report disk-full normally.
    pub max_staging_bytes: u64,
}

impl Config {
    fn max_active(&self) -> usize {
        self.provider_capacity.global() + MAX_QUEUED + PROCESSING_SLOTS + PROCESSING_QUEUE
    }

    fn validate(&self) -> Result<()> {
        validate_lease(self.lease_ms)?;
        if self.call_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(self.call_timeout)
                .is_none()
            || self.max_staging_bytes == 0
            || self.max_staging_bytes > i64::MAX as u64
        {
            return Err(Error::Invalid("invalid deadline or staging budget"));
        }
        Ok(())
    }
}

/// The caller owns Store, ManagedFiles and plugin Host lifetimes. Close ingest
/// first, then Host/ManagedFiles, then the database. Opening releases interrupted
/// claims for this staging directory so the host can resume them.
pub struct IngestRuntime {
    inner: Arc<Inner>,
}

enum WriterState {
    Standby,
    Active {
        generation: u64,
        staging: Arc<Staging>,
        worker_id: String,
        generation_stop: CancellationToken,
        handoff_stop: CancellationToken,
    },
    Deactivating {
        generation: u64,
        staging: Arc<Staging>,
        done: Deactivation,
    },
}

pub(crate) struct Inner {
    pub store: Arc<Store>,
    pub jobs: JobStore,
    public_jobs: JobStore,
    write_gate: Arc<AtomicBool>,
    pub progress_writes: pipeline::ProgressWrites,
    pub files: Arc<ManagedFiles>,
    staging_root: PathBuf,
    writer_state: Mutex<WriterState>,
    next_writer_generation: AtomicU64,
    writer_lifecycle: Arc<tokio::sync::Mutex<()>>,
    detached_file_reader: RwLock<Option<Arc<dyn DetachedFileReader>>>,
    pub config: Config,
    completion: Option<CompletionObserver>,
    node: String,
    stop: CancellationToken,
    downloads: WorkPool,
    processing: WorkPool,
    admission: Mutex<Admission>,
    failures: Mutex<Failures>,
    #[cfg(test)]
    seal_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

#[derive(PartialEq, Eq, Hash)]
enum TransferSlot {
    Publication(String, String, String),
    Reuse(String, String, String, String, String, String),
}

#[derive(Default)]
struct Admission {
    plugin_slots: HashMap<(String, Option<String>), Weak<Semaphore>>,
    publication_slots: HashMap<TransferSlot, Weak<Semaphore>>,
    active: HashMap<JobKey, Active>,
    submissions: Vec<Completion>,
    seals: Vec<SealCompletion>,
    pending_submissions: Option<SubmissionBatch>,
}

impl Admission {
    fn run_slots(
        &mut self,
        manifest: &Manifest,
        capacity: usize,
        running: Arc<Semaphore>,
    ) -> RunSlots {
        self.plugin_slots
            .retain(|_, slots| slots.strong_count() != 0);
        // Executor and process identities must not multiply either quota.
        let mut slots = |artifact, limit| {
            let entry = self
                .plugin_slots
                .entry((manifest.plugin_id.clone(), artifact))
                .or_default();
            entry.upgrade().unwrap_or_else(|| {
                let slots = Arc::new(Semaphore::new(limit));
                *entry = Arc::downgrade(&slots);
                slots
            })
        };
        let limit = manifest
            .max_concurrent_jobs
            .map_or(capacity, |limit| (limit as usize).min(capacity));
        RunSlots {
            artifact: slots(Some(manifest.artifact.clone()), limit),
            provider: slots(None, capacity),
            running,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActiveMode {
    Run,
    Cancelling,
    CompactingCompleted,
    CompactingUnsuccessful,
    ReclaimingStages,
}

struct Active {
    stop: CancellationToken,
    done: Completion,
    mode: ActiveMode,
    observation_task_id: u64,
    progress: ProgressState,
}

/// Dropping an observer never drops a provider/disk task. Durable query remains
/// available; cancel_and_wait or close explicitly stop and join owned work.
#[derive(Clone)]
pub struct RunHandle {
    done: Completion,
    stop: CancellationToken,
    observation_run_id: u64,
    progress: ProgressState,
}
impl RunHandle {
    pub fn progress(&self) -> ProgressStream {
        self.progress.subscribe()
    }

    /// Process-local numeric correlation, never a durable job identity.
    pub fn observation_run_id(&self) -> u64 {
        self.observation_run_id
    }

    pub async fn wait(&self) -> Result<JobSnapshot> {
        Ok(self.done.wait().await?.into_full()?)
    }

    /// Stop only this owned attempt and await its complete provider, disk, SQL
    /// and completion-observer drain. A claimed job becomes Paused through the
    /// existing interrupt path; queued work stays Pending and Completed stays
    /// Completed. Dropping this observer never drops the underlying attempt.
    /// Use IngestRuntime::cancel_and_wait for permanent job cancellation.
    pub async fn pause_and_wait(&self) -> Result<JobSnapshot> {
        self.progress.draining();
        self.stop.cancel();
        self.wait().await
    }
}

impl IngestRuntime {
    pub async fn open(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: impl Into<PathBuf>,
        config: Config,
    ) -> Result<Self> {
        Self::open_with_hooks(store, files, staging_root, config, None, None).await
    }

    pub async fn open_with_completion(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: impl Into<PathBuf>,
        config: Config,
        completion: CompletionObserver,
    ) -> Result<Self> {
        Self::open_with_hooks(store, files, staging_root, config, Some(completion), None).await
    }

    pub async fn open_with_hooks(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: impl Into<PathBuf>,
        config: Config,
        completion: Option<CompletionObserver>,
        download_admission: Option<DownloadAdmission>,
    ) -> Result<Self> {
        let runtime = Self::open_standby(
            store,
            files,
            staging_root,
            config,
            completion,
            download_admission,
        )
        .await?;
        runtime
            .activate_writer(&BTreeSet::new(), &BTreeSet::new())
            .await?;
        Ok(runtime)
    }

    /// Open a read-only standby runtime that validates schema and identity without
    /// acquiring `staging/writer.lock`, sweeping staging files, or recovering worker
    /// leases. Call `activate_writer` on cutover to take writer ownership.
    pub async fn open_standby(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: impl Into<PathBuf>,
        config: Config,
        completion: Option<CompletionObserver>,
        download_admission: Option<DownloadAdmission>,
    ) -> Result<Self> {
        config.validate()?;
        JobStore::validate_schema(store.connection()).await?;
        let jobs = JobStore::new(&store);
        let write_gate = Arc::new(AtomicBool::new(false));
        let public_jobs = jobs.with_write_gate(Arc::clone(&write_gate));
        let node = store.identity().await?;
        Ok(Self {
            inner: Arc::new(Inner {
                store,
                progress_writes: pipeline::ProgressWrites::new(jobs.clone()),
                jobs,
                public_jobs,
                write_gate,
                files,
                staging_root: staging_root.into(),
                writer_state: Mutex::new(WriterState::Standby),
                next_writer_generation: AtomicU64::new(1),
                writer_lifecycle: Arc::new(tokio::sync::Mutex::new(())),
                detached_file_reader: RwLock::new(None),
                completion,
                node,
                stop: CancellationToken::new(),
                downloads: WorkPool::new(
                    config.provider_capacity.global(),
                    MAX_QUEUED,
                    download_admission,
                ),
                config,
                processing: WorkPool::new(PROCESSING_SLOTS, PROCESSING_QUEUE, None),
                admission: Mutex::new(Admission::default()),
                failures: Mutex::default(),
                #[cfg(test)]
                seal_hook: Mutex::new(None),
            }),
        })
    }

    /// Acquire exclusive staging ownership (`staging/writer.lock`), preserve protected
    /// stage families (`.part` and `.chunks`) and `staging/transfers/`, sweep only truly
    /// unrecoverable orphan stages, and recover non-adopted worker jobs before accepting runs.
    pub async fn activate_writer(
        &self,
        protected_stage_names: &BTreeSet<String>,
        skip_worker_recovery: &BTreeSet<JobKey>,
    ) -> Result<()> {
        for key in skip_worker_recovery {
            key.validate()?;
        }
        let _lifecycle = self.inner.writer_lifecycle.lock().await;
        if self.inner.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        {
            let state = self.inner.writer_state.lock().expect("ingest writer state");
            if !matches!(*state, WriterState::Standby) {
                return Err(Error::Invalid("ingest writer is already active"));
            }
        }
        let protected_stems = crate::disk::normalize_protected_stems(protected_stage_names);
        let staging = Staging::open_with_protected(
            self.inner.staging_root.clone(),
            self.inner.config.max_staging_bytes,
            self.inner.files.clone(),
            protected_stage_names.clone(),
        )
        .await?;
        let setup = async {
            for name in staging.names() {
                if protected_stems.contains(crate::disk::stage_stem(&name)) {
                    continue;
                }
                if !self.inner.jobs.stage_recoverable(&name).await? {
                    staging.remove(&name).await?;
                }
            }
            staging.check_budget()?;
            self.inner
                .jobs
                .recover_worker_excluding(
                    &self.inner.node,
                    &staging.worker_id,
                    skip_worker_recovery,
                )
                .await?;
            Ok::<(), Error>(())
        }
        .await;
        if let Err(error) = setup {
            staging.close();
            return Err(error);
        }
        let worker_id = staging.worker_id.clone();
        let generation_stop = self.inner.stop.child_token();
        let handoff_stop = self.inner.stop.child_token();
        let generation = self
            .inner
            .next_writer_generation
            .fetch_add(1, Ordering::AcqRel);
        let mut state = self.inner.writer_state.lock().expect("ingest writer state");
        *state = WriterState::Active {
            generation,
            staging,
            worker_id,
            generation_stop,
            handoff_stop,
        };
        self.inner.write_gate.store(true, Ordering::Release);
        Ok(())
    }

    /// Install or clear a file-level [`DetachedFileReader`] on this runtime.
    pub fn set_detached_file_reader(&self, reader: Option<Arc<dyn DetachedFileReader>>) {
        *self
            .inner
            .detached_file_reader
            .write()
            .expect("ingest detached file reader lock") = reader;
    }

    /// Stop accepting new ingest runs, detach live detached transfers without
    /// cancelling their underlying workers (leaving their durable claims `Running`
    /// for a replacement host to adopt), pause non-detached jobs, drain all tasks
    /// and seals, and release `staging/writer.lock`.
    pub async fn deactivate_writer_for_handoff(&self) -> Result<()> {
        self.deactivate_writer_inner(true).await
    }

    /// Stop accepting new ingest runs, drain in-flight tasks and seals for this
    /// generation, and release `staging/writer.lock` cleanly without permanently
    /// closing the runtime (allowing rollback to re-activate). Cancellation-safe:
    /// dropping this future lets the owned background drain complete and release
    /// `staging/writer.lock`, and any concurrent or retry call awaits the same drain.
    ///
    /// When a [`DetachedFileReader`] is installed, signals `handoff_stop` first so
    /// active detached transfers detach cleanly before cancelling `generation_stop`.
    pub async fn deactivate_writer(&self) -> Result<()> {
        let handoff = self.inner.detached_file_reader().is_some();
        self.deactivate_writer_inner(handoff).await
    }

    async fn deactivate_writer_inner(&self, handoff: bool) -> Result<()> {
        let existing = {
            let state = self.inner.writer_state.lock().expect("ingest writer state");
            match &*state {
                WriterState::Deactivating { done, .. } => Some(done.clone()),
                _ => None,
            }
        };
        if let Some(wait) = existing {
            return wait.wait().await;
        }
        let lifecycle = self.inner.writer_lifecycle.clone().lock_owned().await;
        let done = {
            let mut state = self.inner.writer_state.lock().expect("ingest writer state");
            match std::mem::replace(&mut *state, WriterState::Standby) {
                WriterState::Standby => {
                    self.inner.write_gate.store(false, Ordering::Release);
                    None
                }
                WriterState::Deactivating {
                    generation,
                    staging,
                    done,
                } => {
                    let wait = done.clone();
                    *state = WriterState::Deactivating {
                        generation,
                        staging,
                        done,
                    };
                    drop(lifecycle);
                    Some(wait)
                }
                WriterState::Active {
                    generation,
                    staging,
                    generation_stop,
                    handoff_stop,
                    ..
                } => {
                    self.inner.write_gate.store(false, Ordering::Release);
                    let inner = self.inner.clone();
                    let drain_staging = staging.clone();
                    let done: Deactivation = Owned::observe(
                        async move {
                            let _lifecycle = lifecycle;
                            let (active_jobs, done_tasks, done_seals) = {
                                let admission = inner.admission.lock().expect("ingest admission");
                                let mut active_jobs = Vec::new();
                                for (key, entry) in &admission.active {
                                    if entry.done.completed().is_none() {
                                        entry.progress.draining();
                                        if handoff && entry.mode == ActiveMode::Run {
                                            active_jobs.push((key.clone(), entry.stop.clone()));
                                        }
                                    }
                                    if !handoff {
                                        entry.stop.cancel();
                                    }
                                }
                                let tasks: Vec<_> = admission
                                    .active
                                    .values()
                                    .map(|entry| entry.done.clone())
                                    .chain(admission.submissions.iter().cloned())
                                    .collect();
                                let seals = admission.seals.clone();
                                (active_jobs, tasks, seals)
                            };
                            if handoff {
                                let reader = inner.detached_file_reader();
                                for (key, entry_stop) in active_jobs {
                                    let detachable = match &reader {
                                        Some(reader) => reader.can_detach_for_handoff(&key).await,
                                        None => false,
                                    };
                                    if !detachable {
                                        entry_stop.cancel();
                                    }
                                }
                                handoff_stop.cancel();
                            } else {
                                generation_stop.cancel();
                            }
                            for done in done_tasks {
                                if let Err(error) = done.await
                                    && !error.interrupted()
                                {
                                    inner.retain_failure(error);
                                }
                            }
                            for seal in done_seals {
                                let _ = seal.await;
                            }
                            if handoff {
                                generation_stop.cancel();
                                let admission = inner.admission.lock().expect("ingest admission");
                                for entry in admission.active.values() {
                                    entry.stop.cancel();
                                }
                            }
                            {
                                let mut admission =
                                    inner.admission.lock().expect("ingest admission");
                                inner.reap_completed(&mut admission.active, None);
                                admission
                                    .submissions
                                    .retain(|done| done.completed().is_none());
                                admission.seals.retain(|done| done.completed().is_none());
                            }
                            let closed_staging = {
                                let mut state =
                                    inner.writer_state.lock().expect("ingest writer state");
                                match std::mem::replace(&mut *state, WriterState::Standby) {
                                    WriterState::Deactivating { staging, .. }
                                    | WriterState::Active { staging, .. } => Some(staging),
                                    WriterState::Standby => None,
                                }
                            };
                            if let Some(staging) = closed_staging {
                                staging.close();
                            } else {
                                drain_staging.close();
                            }
                            drop(_lifecycle);
                            Ok(())
                        },
                        || Err(Error::Closed),
                    );
                    *state = WriterState::Deactivating {
                        generation,
                        staging,
                        done: done.clone(),
                    };
                    Some(done)
                }
            }
        };
        match done {
            Some(wait) => wait.wait().await,
            None => Ok(()),
        }
    }

    /// Open `path` once with `O_NOFOLLOW`, stream its exact bytes directly into an
    /// owned CAS staging writer while computing SHA-256 and byte count, and seal
    /// into CAS only when `observed_size == expected_size && observed_sha256 == expected_sha256`.
    /// Registered under the writer admission gate so `deactivate_writer` and `close`
    /// drain all active seals before releasing `staging/writer.lock`.
    pub async fn seal_staged_file(
        &self,
        path: &Path,
        expected_size: u64,
        expected_sha256: &str,
    ) -> Result<weft_core::files::FileManifest> {
        self.inner.ensure_writer_active()?;
        if matches!(
            self.inner.files.store().writer_fence(),
            weft_core::files::FileWriterFence::ReadOnly
        ) {
            return Err(Error::Fenced);
        }
        validate_seal_inputs(expected_size, expected_sha256)?;
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            self.inner.ensure_writer_active()?;
            admission.seals.retain(|done| done.completed().is_none());
            if admission.seals.len() >= self.inner.config.max_active() {
                return Err(Error::Capacity);
            }
            let inner = self.inner.clone();
            let path = path.to_path_buf();
            let expected_hash = expected_sha256.to_owned();
            let task = tokio::spawn(async move {
                inner
                    .run_seal_staged_file(path, expected_size, expected_hash, None)
                    .await
            });
            let done: SealCompletion =
                Owned::observe(async move { task.await? }, || Err(Error::Closed));
            admission.seals.push(done.clone());
            done
        };
        // Admission and registration share the deactivation/close gate. Dropping this
        // observer leaves the owned seal task tracked until drain completes.
        done.await
    }

    /// Current admitted run only. Durable query remains authoritative; after
    /// reap/restart the fine-grained projection is explicitly Unobserved.
    pub fn progress(&self, key: &JobKey) -> Result<ProgressSnapshot> {
        Ok(self.progress_state(key)?.latest())
    }

    pub fn watch_progress(&self, key: &JobKey) -> Result<ProgressStream> {
        Ok(self.progress_state(key)?.subscribe())
    }

    fn progress_state(&self, key: &JobKey) -> Result<ProgressState> {
        key.validate()?;
        Ok(self
            .inner
            .admission
            .lock()
            .expect("ingest admission")
            .active
            .get(key)
            .map(|entry| entry.progress.clone())
            .unwrap_or_else(|| ProgressState::new(key.clone(), self.inner.node.clone(), false)))
    }

    #[allow(clippy::misnamed_getters)]
    pub fn jobs(&self) -> &JobStore {
        &self.inner.public_jobs
    }

    /// Bytes currently reserved by unsealed staging files in this runtime.
    pub fn reserved_staging_bytes(&self) -> u64 {
        let state = self.inner.writer_state.lock().expect("ingest writer state");
        match &*state {
            WriterState::Active { staging, .. } | WriterState::Deactivating { staging, .. } => {
                staging.reserved_bytes()
            }
            WriterState::Standby => 0,
        }
    }

    /// Queued and running attempts count until their owned work is drained.
    pub fn active_attempts(&self) -> usize {
        self.inner
            .admission
            .lock()
            .expect("ingest admission")
            .active
            .values()
            .filter(|attempt| attempt.done.completed().is_none())
            .count()
    }

    pub async fn submit(&self, request: SubmitJob) -> Result<JobRecord> {
        self.inner.ensure_writer_active()?;
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            self.inner.ensure_writer_active()?;
            if request.target_node != self.inner.node {
                return Err(Error::Invalid("job belongs to another node"));
            }
            request.validate()?;
            admission.submissions.retain(|done| match done.completed() {
                None => true,
                Some(result) => {
                    if let Err(error) = result {
                        self.inner.retain_failure(error);
                    }
                    false
                }
            });
            if admission.submissions.len() >= MAX_QUEUED {
                return Err(Error::Capacity);
            }
            let batch = admission.pending_submissions.get_or_insert_with(|| {
                let inner = self.inner.clone();
                let task = tokio::spawn(async move { inner.submit_pending().await });
                SubmissionBatch {
                    requests: Vec::new(),
                    records: Owned::observe(async move { task.await? }, || Err(Error::Closed)),
                }
            });
            let index = batch.requests.len();
            batch.requests.push(request);
            let records = batch.records.clone();
            let done: Completion =
                Owned::observe(async move { Ok(records.await?[index].clone()?) }, || {
                    Err(Error::Closed.into())
                });
            admission.submissions.push(done.clone());
            done
        };
        // Admission and registration share the close gate. Dropping this
        // observer leaves the owned SQL task and its result tracked by close.
        done.await.map_err(Error::from)
    }

    /// Explicit start/resume. Supply the chosen registration and fresh context
    /// on every attempt. Neither context nor provider metadata is persisted.
    pub async fn start(
        &self,
        key: &JobKey,
        plugin: PluginHandle,
        context: Vec<u8>,
    ) -> Result<RunHandle> {
        if context.len() > weft_plugin_sdk::MAX_CONTROL_BYTES {
            return Err(Error::Capacity);
        }
        self.start_inner(
            key,
            plugin,
            ContextInput::Fixed(context),
            &self.inner.downloads,
        )
        .await
    }

    /// Run a trusted local processing worker against an existing CAS source.
    /// Its publication uses the ordinary durable job and its own bounded pool.
    pub async fn start_processing(&self, key: &JobKey, plugin: PluginHandle) -> Result<RunHandle> {
        self.start_inner(
            key,
            plugin,
            ContextInput::Fixed(Vec::new()),
            &self.inner.processing,
        )
        .await
    }

    /// Prepare transient context using the actual claim's invocation. Preparation
    /// shares the attempt's heartbeat, cancellation and owned cleanup lifetime.
    pub async fn start_with_context(
        &self,
        key: &JobKey,
        plugin: PluginHandle,
        prepare: ContextPreparation,
    ) -> Result<RunHandle> {
        self.start_inner(
            key,
            plugin,
            ContextInput::Prepared(prepare),
            &self.inner.downloads,
        )
        .await
    }

    /// Run a read-only import with live exclusions. A confirmed process exit
    /// pauses the job after cleanup and returns ProviderLost to its owner.
    pub async fn start_resumable(
        &self,
        key: &JobKey,
        plugin: PluginHandle,
        prepare: ContextPreparation,
        exclusion: TargetExclusion,
    ) -> Result<RunHandle> {
        self.start_inner(
            key,
            plugin,
            ContextInput::Resumable(prepare, exclusion),
            &self.inner.downloads,
        )
        .await
    }

    /// Resume an already-adopted `Running` claim without calling `JobStore::claim`
    /// (preserving its exact `attempt` number and durable progress) while attaching
    /// the caller's live `TargetExclusion` policy.
    pub async fn start_adopted_resumable(
        &self,
        claim: JobClaim,
        plugin: PluginHandle,
        prepare: ContextPreparation,
        exclusion: TargetExclusion,
    ) -> Result<RunHandle> {
        let _ = self.inner.active_writer()?;
        let claim = self
            .inner
            .public_jobs
            .bind_lease_with_exclusion(&claim.lease_proof(), exclusion)
            .await?;
        let snapshot = claim.snapshot().clone();
        let transfer = claim.transfer().clone();
        let key = snapshot.request.key.clone();
        if snapshot.request.target_node != self.inner.node
            || snapshot.request.plugin_id != plugin.manifest().plugin_id
            || snapshot.request.artifact != plugin.manifest().artifact
        {
            return Err(Error::Invalid("job registration or node differs"));
        }
        if snapshot.state != JobState::Running || snapshot.attempt < 1 {
            return Err(JobError::LeaseLost.into());
        }
        let file_use = self.inner.files.acquire_use().await?;
        let pool = &self.inner.downloads;
        let slots = self
            .inner
            .admission
            .lock()
            .expect("ingest admission")
            .run_slots(
                plugin.manifest(),
                self.inner.config.provider_capacity.per_provider(),
                pool.running.clone(),
            );
        let ready_permits = slots.try_acquire();
        let mut admission = self.inner.admission.lock().expect("ingest admission");
        if self.inner.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let (_, _, generation_stop, handoff_stop) = self.inner.active_writer()?;
        let active = &mut admission.active;
        let previous_task_id = active
            .get(&key)
            .map(|entry| entry.observation_task_id)
            .filter(|id| *id != 0);
        self.inner.reap_completed(active, None);
        if active.contains_key(&key) {
            return Err(JobError::Conflict.into());
        }
        if active.len() >= self.inner.config.max_active() {
            return Err(Error::Capacity);
        }
        let queued = pool
            .waiting
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let stop = generation_stop.child_token();
        let inner = self.inner.clone();
        let task_stop = stop.clone();
        let progress = ProgressState::with_capacity(
            key.clone(),
            self.inner.node.clone(),
            true,
            self.inner.config.provider_capacity.per_provider(),
        );
        progress.queued(&snapshot, &transfer);
        progress.phase(ProgressPhase::Queued, ProgressStageState::Running);
        let task_progress = progress.clone();
        let queued_stage = progress.deferred_stage(ProgressPhase::Queued, "queue");
        let queued_event = queued_stage.timer();
        let observation = Task::begin(TaskKind::Ingest, previous_task_id);
        let observation_task_id = observation.task_id();
        let observation_run_id = observation.run_id();
        let observed = observation.context();
        let queue = observed.phase(Phase::Queue, WaitReason::IngestSlot);
        let (start_tx, start_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = start_rx.await;
            let result = observed
                .scope(async {
                    let result = inner
                        .clone()
                        .execute_adopted(
                            claim,
                            plugin,
                            ContextInput::Resumable(prepare, exclusion),
                            task_stop,
                            handoff_stop,
                            queued,
                            slots,
                            ready_permits,
                            queue,
                            queued_stage,
                            &task_progress,
                        )
                        .await;
                    if let Ok(snapshot) = &result {
                        task_progress.durable(snapshot.state);
                    }
                    task_progress.draining();
                    let result = inner
                        .completed(result.map(Box::new).map(JobRecord::Full))
                        .await;
                    task_progress.finish(public_result(&result));
                    drop(file_use);
                    result
                })
                .await;
            observation.finish(outcome(public_result(&result)), true);
            result
        });
        let done = tracked_completion(task, progress.clone(), &self.inner);
        active.insert(
            key,
            Active {
                stop: stop.clone(),
                done: done.clone(),
                mode: ActiveMode::Run,
                observation_task_id,
                progress: progress.clone(),
            },
        );
        drop(admission);
        queued_event.start(&progress);
        let _ = start_tx.send(());
        Ok(RunHandle {
            done,
            stop,
            observation_run_id,
            progress,
        })
    }

    async fn start_inner(
        &self,
        key: &JobKey,
        plugin: PluginHandle,
        context: ContextInput,
        pool: &WorkPool,
    ) -> Result<RunHandle> {
        let _ = self.inner.active_writer()?;
        // Acquire CAS use before opening a job transaction. Only an immediately runnable
        // job retains its inspection through claim; waiting workers hold no SQL connection.
        let file_use = self.inner.files.acquire_use().await?;
        let slots = self
            .inner
            .admission
            .lock()
            .expect("ingest admission")
            .run_slots(
                plugin.manifest(),
                self.inner.config.provider_capacity.per_provider(),
                pool.running.clone(),
            );
        // A host check can do filesystem IO. Only the unchecked fast path
        // retains its SQL inspection through claim.
        let permits = if pool.check.is_some() {
            None
        } else {
            slots.try_acquire()
        };
        let (record, transfer, ready) = if let Some(permits) = permits {
            let (record, transfer, tx) = self.inner.jobs.query_for_claim(key).await?;
            (record, transfer, Some((permits, tx)))
        } else {
            let (record, transfer) = self.inner.jobs.query_with_transfer(key).await?;
            (record, transfer, None)
        };
        let snapshot = record.into_full()?;
        if snapshot.request.target_node != self.inner.node
            || snapshot.request.plugin_id != plugin.manifest().plugin_id
            || snapshot.request.artifact != plugin.manifest().artifact
        {
            return Err(Error::Invalid("job registration or node differs"));
        }
        let mut admission = self.inner.admission.lock().expect("ingest admission");
        if self.inner.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let (_, worker_id, generation_stop, handoff_stop) = self.inner.active_writer()?;
        let active = &mut admission.active;
        let previous_task_id = active
            .get(key)
            .map(|entry| entry.observation_task_id)
            .filter(|id| *id != 0);
        self.inner.reap_completed(active, None);
        if active.contains_key(key) {
            return Err(JobError::Conflict.into());
        }
        if snapshot.state == JobState::Cancelled {
            return Err(JobError::LeaseLost.into());
        }
        if active.len() >= self.inner.config.max_active() {
            return Err(Error::Capacity);
        }
        let queued = pool
            .waiting
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let check = pool.check.clone();
        let stop = generation_stop.child_token();
        let inner = self.inner.clone();
        let task_key = key.clone();
        let task_stop = stop.clone();
        let progress = ProgressState::with_capacity(
            key.clone(),
            self.inner.node.clone(),
            true,
            self.inner.config.provider_capacity.per_provider(),
        );
        progress.queued(&snapshot, &transfer);
        progress.phase(ProgressPhase::Queued, ProgressStageState::Running);
        let task_progress = progress.clone();
        let queued_stage = progress.deferred_stage(ProgressPhase::Queued, "queue");
        let queued_event = queued_stage.timer();
        let observation = Task::begin(TaskKind::Ingest, previous_task_id);
        let observation_task_id = observation.task_id();
        let observation_run_id = observation.run_id();
        let observed = observation.context();
        // Start before spawn so executor scheduling and the actual slot wait
        // both belong to queue time, even when no subscriber is installed.
        let queue = observed.phase(Phase::Queue, WaitReason::IngestSlot);
        let (start_tx, start_rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = start_rx.await;
            let result = observed
                .scope(async {
                    // The original task owns the admission guard even before its first poll,
                    // through slot/claim, provider/disk/SQL joins and completion below.
                    let result = if snapshot.state == JobState::Completed {
                        queued_stage.finish(ProgressStageState::Finished);
                        task_progress
                            .stage(ProgressPhase::Publish, "replay")
                            .finish(ProgressStageState::Reused);
                        task_progress.phase(ProgressPhase::Publish, ProgressStageState::Reused);
                        queue.finish(Outcome::Succeeded);
                        drop((queued, ready));
                        Ok(snapshot)
                    } else {
                        inner
                            .clone()
                            .execute(
                                task_key,
                                worker_id,
                                plugin,
                                context,
                                task_stop,
                                handoff_stop,
                                QueuedRun {
                                    waiting: queued,
                                    slots,
                                    ready,
                                    observation: queue,
                                    stage: queued_stage,
                                    check,
                                },
                                &task_progress,
                            )
                            .await
                    };
                    if let Ok(snapshot) = &result {
                        task_progress.durable(snapshot.state);
                    }
                    task_progress.draining();
                    let result = inner
                        .completed(result.map(Box::new).map(JobRecord::Full))
                        .await;
                    task_progress.finish(public_result(&result));
                    drop(file_use);
                    result
                })
                .await;
            observation.finish(outcome(public_result(&result)), true);
            result
        });
        let done = tracked_completion(task, progress.clone(), &self.inner);
        active.insert(
            key.clone(),
            Active {
                stop: stop.clone(),
                done: done.clone(),
                mode: ActiveMode::Run,
                observation_task_id,
                progress: progress.clone(),
            },
        );
        // Release Inner.admission before emitting the Queued stage event so a
        // synchronous tracing subscriber calling progress()/active_attempts()
        // never deadlocks, then release the spawned task after emission.
        drop(admission);
        queued_event.start(&progress);
        let _ = start_tx.send(());
        Ok(RunHandle {
            done,
            stop,
            observation_run_id,
            progress,
        })
    }

    /// A manual pause revokes the claim before draining the local worker.
    pub async fn pause_by_user(&self, key: &JobKey) -> Result<JobRecord> {
        self.inner.ensure_writer_active()?;
        let record = self.inner.jobs.pause_by_user(key).await?;
        let done = self
            .inner
            .admission
            .lock()
            .expect("ingest admission")
            .active
            .get(key)
            .map(|active| {
                active.stop.cancel();
                active.done.clone()
            });
        if let Some(done) = done
            && let Err(error) = done.await
            && !error.interrupted()
        {
            return Err(error.into());
        }
        Ok(record)
    }

    /// Commit permanent withdrawal before signalling the worker. On a SQL
    /// failure, pause the local attempt, join it and retain recoverable scratch.
    pub async fn cancel_and_wait(&self, key: &JobKey) -> Result<JobRecord> {
        key.validate()?;
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            self.inner.ensure_writer_active()?;
            let active = &mut admission.active;
            if active.get(key).is_some_and(|entry| {
                matches!(
                    entry.mode,
                    ActiveMode::CompactingCompleted | ActiveMode::CompactingUnsuccessful
                ) && entry.done.completed().is_none()
            }) {
                return Err(JobError::Conflict.into());
            }
            if let Some(entry) = active
                .get(key)
                .filter(|entry| entry.mode == ActiveMode::Cancelling)
                && !matches!(entry.done.completed(), Some(Err(_)))
            {
                entry.done.clone()
            } else {
                // A completed failure can include scratch cleanup failure.
                // Retry withdrawal/cleanup while retaining its prior error.
                self.inner.reap_completed(active, Some(key));
                if !active.contains_key(key) && active.len() >= self.inner.config.max_active() {
                    return Err(Error::Capacity);
                }
                let previous = active.get(key);
                let progress = previous
                    .map(|entry| entry.progress.control())
                    .unwrap_or_else(|| {
                        ProgressState::new(key.clone(), self.inner.node.clone(), true)
                    });
                progress.draining();
                let task_progress = progress.clone();
                let stop = previous.map(|entry| entry.stop.clone()).unwrap_or_default();
                let worker = previous.map(|entry| (entry.stop.clone(), entry.done.clone()));
                let inner = self.inner.clone();
                let task_key = key.clone();
                let observation = Task::begin(
                    TaskKind::Withdraw,
                    previous
                        .map(|entry| entry.observation_task_id)
                        .filter(|id| *id != 0),
                );
                let observation_task_id = observation.task_id();
                let observed = observation.context();
                let task = tokio::spawn(async move {
                    let result = observed
                        .scope(async {
                            let result = inner
                                .clone()
                                .withdraw(task_key, worker, &task_progress)
                                .await;
                            let result = inner.completed(result).await;
                            task_progress.finish(public_result(&result));
                            result
                        })
                        .await;
                    observation.finish(outcome(public_result(&result)), true);
                    result
                });
                let done = tracked_completion(task, progress.clone(), &self.inner);
                active.insert(
                    key.clone(),
                    Active {
                        stop,
                        done: done.clone(),
                        mode: ActiveMode::Cancelling,
                        observation_task_id,
                        progress,
                    },
                );
                done
            }
        };
        // The owned control task, including SQL and scratch cleanup, remains
        // tracked if this observer is dropped. Close awaits the same join.
        done.await.map_err(Error::from)
    }

    /// Explicit owned compaction joins the entire prior completion, including its
    /// observer, before reclaiming scratch or SQL detail. Do not call from that
    /// same job's completion observer (it would wait for itself).
    pub async fn compact_completed(&self, key: &JobKey) -> Result<CompletedJobReceipt> {
        if IN_COMPLETION_OBSERVER.try_with(|_| ()).is_ok() {
            return Err(Error::Invalid(
                "compaction cannot join from a completion observer",
            ));
        }
        key.validate()?;
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            self.inner.ensure_writer_active()?;
            let active = &mut admission.active;
            if let Some(entry) = active
                .get(key)
                .filter(|e| e.mode == ActiveMode::CompactingCompleted)
                && matches!(
                    entry.done.completed(),
                    None | Some(Ok(JobRecord::Compacted(_)))
                )
            {
                entry.done.clone()
            } else {
                self.inner.reap_completed(active, Some(key));
                if !active.contains_key(key) && active.len() >= self.inner.config.max_active() {
                    return Err(Error::Capacity);
                }
                let progress = ProgressState::with_capacity(
                    key.clone(),
                    self.inner.node.clone(),
                    true,
                    self.inner.config.provider_capacity.per_provider(),
                );
                progress.draining();
                let task_progress = progress.clone();
                // Each previous compaction already joined the original worker.
                let previous = active
                    .get(key)
                    .filter(|e| e.mode != ActiveMode::CompactingCompleted)
                    .map(|e| e.done.clone());
                let observation_task_id = active.get(key).map_or(0, |e| e.observation_task_id);
                let inner = self.inner.clone();
                let task_key = key.clone();
                let task = tokio::spawn(async move {
                    let joined = match previous {
                        Some(previous) => previous.await.map(|_| ()),
                        None => Ok(()),
                    };
                    let result = async {
                        // Completed SQL state can precede the final observer. Await its
                        // actual completion; never replace/drop the executing owner.
                        match inner.jobs.query(&task_key).await? {
                            JobRecord::Full(v) if v.state == JobState::Completed => {
                                if JobStore::projections_pending(inner.store.connection(), &v)
                                    .await?
                                {
                                    return Ok(JobRecord::Full(v));
                                }
                                inner
                                    .remove_withdrawn_stages(&task_key, &task_progress)
                                    .await?
                            }
                            JobRecord::Compacting(_) | JobRecord::Compacted(_) => {}
                            JobRecord::CompactingUnsuccessful(_)
                            | JobRecord::CompactedUnsuccessful(_) => {
                                return Err(JobError::Conflict.into());
                            }
                            JobRecord::Full(_) => {
                                return Err(Error::Invalid("only completed jobs can be compacted"));
                            }
                        }
                        Ok(JobRecord::Compacted(
                            inner.jobs.compact_completed(&task_key).await?,
                        ))
                    }
                    .await;
                    let result = match (joined, result) {
                        (Ok(()), result) => result.map_err(RunFailure::from),
                        (Err(primary), Ok(_)) => Err(primary),
                        (Err(primary), Err(cleanup)) => {
                            Err(Error::combine(primary.into(), cleanup).into())
                        }
                    };
                    // Pending projection leaves the completed job intact. Only an
                    // attempted compaction or an actual worker failure notifies the observer.
                    let result = match result {
                        Ok(JobRecord::Full(_)) => result,
                        result => inner.completed(result).await,
                    };
                    task_progress.finish(public_result(&result));
                    result
                });
                let done = tracked_completion(task, progress.clone(), &self.inner);
                active.insert(
                    key.clone(),
                    Active {
                        stop: CancellationToken::new(),
                        done: done.clone(),
                        mode: ActiveMode::CompactingCompleted,
                        observation_task_id,
                        progress,
                    },
                );
                done
            }
        };
        match done.await? {
            JobRecord::Compacted(v) => Ok(v),
            JobRecord::Full(_) => Err(JobError::Invalid("file projections are pending").into()),
            _ => Err(JobError::Schema.into()),
        }
    }

    /// Explicit owned compaction for a permanently settled unsuccessful job
    /// (`settled_full`, `archived_unsuccessful`, or an interrupted `compacting_*`
    /// / already `compacted_unsuccessful` replay). Joins any active local worker,
    /// removes withdrawn local stage files when `target_node == local_node`, and
    /// then compacts SQL detail rows and releases the job's quota charge.
    ///
    /// Rejects re-entry from `CompletionObserver`, and explicitly rejects `"full"`
    /// and `"full_retained"` jobs with `JobError::Conflict` without disturbing any
    /// live worker or local stage files.
    pub async fn compact_unsuccessful(&self, key: &JobKey) -> Result<SettledJobReceipt> {
        if IN_COMPLETION_OBSERVER.try_with(|_| ()).is_ok() {
            return Err(Error::Invalid(
                "compaction cannot join from a completion observer",
            ));
        }
        key.validate()?;
        if self.inner.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let expected_generation = self.inner.active_writer_generation()?;
        let (precheck, verified_fence) = self
            .inner
            .public_jobs
            .unsuccessful_compaction_precheck(key, &self.inner.node)
            .await?;
        match precheck {
            UnsuccessfulCompactionPrecheck::Eligible { .. } => {}
            UnsuccessfulCompactionPrecheck::Ineligible => return Err(JobError::Conflict.into()),
        }
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            if self.inner.active_writer_generation()? != expected_generation
                || self.inner.public_jobs.writer_fence() != verified_fence
            {
                return Err(Error::Fenced);
            }
            let active = &mut admission.active;
            if let Some(entry) = active
                .get(key)
                .filter(|e| e.mode == ActiveMode::CompactingUnsuccessful)
                && matches!(
                    entry.done.completed(),
                    None | Some(Ok(JobRecord::CompactedUnsuccessful(_)))
                )
            {
                entry.done.clone()
            } else {
                self.inner.reap_completed(active, Some(key));
                if !active.contains_key(key) && active.len() >= self.inner.config.max_active() {
                    return Err(Error::Capacity);
                }
                let progress = ProgressState::with_capacity(
                    key.clone(),
                    self.inner.node.clone(),
                    true,
                    self.inner.config.provider_capacity.per_provider(),
                );
                progress.draining();
                let task_progress = progress.clone();
                let previous = active
                    .get(key)
                    .filter(|e| e.mode != ActiveMode::CompactingUnsuccessful)
                    .map(|entry| {
                        if entry.mode == ActiveMode::Run {
                            entry.stop.cancel();
                        }
                        entry.done.clone()
                    });
                let observation_task_id = active.get(key).map_or(0, |e| e.observation_task_id);
                let inner = self.inner.clone();
                let task_key = key.clone();
                let task = tokio::spawn(async move {
                    if let Some(previous) = previous
                        && let Err(error) = previous.await
                        && !error.interrupted()
                    {
                        inner.retain_failure(error);
                    }
                    let result: RunResult<JobRecord> = async {
                        if !inner.writer_generation_matches(expected_generation)
                            || inner.store.writer_fence() != verified_fence
                        {
                            return Err(JobError::Fenced.into());
                        }
                        if let UnsuccessfulCompactionPrecheck::Eligible {
                            target_node,
                            compacted: false,
                        } = inner
                            .jobs
                            .unsuccessful_compaction_precheck_with_fence(
                                &task_key,
                                &inner.node,
                                &verified_fence,
                            )
                            .await?
                            && target_node == inner.node
                        {
                            inner
                                .remove_withdrawn_stages(&task_key, &task_progress)
                                .await?;
                        }
                        let receipt = inner
                            .jobs
                            .compact_unsuccessful_with_fence(&task_key, &verified_fence)
                            .await?;
                        Ok(JobRecord::CompactedUnsuccessful(Box::new(receipt)))
                    }
                    .await;
                    if let Err(error) = &result
                        && !error.interrupted()
                    {
                        inner.retain_failure(error.clone());
                    }
                    task_progress.finish(public_result(&result));
                    result
                });
                let done = tracked_completion(task, progress.clone(), &self.inner);
                active.insert(
                    key.clone(),
                    Active {
                        stop: CancellationToken::new(),
                        done: done.clone(),
                        mode: ActiveMode::CompactingUnsuccessful,
                        observation_task_id,
                        progress,
                    },
                );
                done
            }
        };
        match done.await? {
            JobRecord::CompactedUnsuccessful(v) => Ok(*v),
            _ => Err(JobError::Schema.into()),
        }
    }

    /// Returns `(plugin_id, request_id)` pairs for jobs that can still be claimed
    /// or resumed on this database, so route attempt fences for those jobs are preserved.
    pub async fn claimable_route_attempts(&self) -> Result<Vec<(String, String)>> {
        Ok(self.inner.jobs.claimable_route_attempts().await?)
    }

    /// Reclaim unsealed staging scratch files for a permanently settled unsuccessful
    /// or cancelled job owned by this node. Joins any still-draining local worker
    /// before removing scratch files so the staging reservation is freed immediately
    /// without waiting for a restart. Fail-closed: returns `Ok(false)` without
    /// touching files when the job is absent, targets another node, or remains
    /// claimable (such as a credential-paused retry). Do not call from that same
    /// job's completion observer.
    pub async fn reclaim_settled_stages(&self, key: &JobKey) -> Result<bool> {
        if IN_COMPLETION_OBSERVER.try_with(|_| ()).is_ok() {
            return Err(Error::Invalid(
                "stage reclaim cannot join from a completion observer",
            ));
        }
        key.validate()?;
        if !self
            .inner
            .jobs
            .is_settled_unsuccessful_for_node(key, &self.inner.node)
            .await?
        {
            return Ok(false);
        }
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            self.inner.ensure_writer_active()?;
            let active = &mut admission.active;
            if let Some(entry) = active
                .get(key)
                .filter(|e| e.mode == ActiveMode::ReclaimingStages)
                && matches!(entry.done.completed(), None | Some(Ok(_)))
            {
                entry.done.clone()
            } else {
                self.inner.reap_completed(active, Some(key));
                if !active.contains_key(key) && active.len() >= self.inner.config.max_active() {
                    return Err(Error::Capacity);
                }
                let progress = ProgressState::with_capacity(
                    key.clone(),
                    self.inner.node.clone(),
                    true,
                    self.inner.config.provider_capacity.per_provider(),
                );
                progress.draining();
                let task_progress = progress.clone();
                let (stop, previous) = match active.get(key) {
                    Some(entry) => {
                        entry.stop.cancel();
                        (entry.stop.clone(), Some(entry.done.clone()))
                    }
                    None => (CancellationToken::new(), None),
                };
                let observation_task_id = active.get(key).map_or(0, |e| e.observation_task_id);
                let inner = self.inner.clone();
                let task_key = key.clone();
                let task = tokio::spawn(async move {
                    if let Some(previous) = previous
                        && let Err(error) = previous.await
                        && !error.interrupted()
                    {
                        inner.retain_failure(error);
                    }
                    let result: RunResult<JobRecord> = async {
                        if inner
                            .jobs
                            .is_settled_unsuccessful_for_node(&task_key, &inner.node)
                            .await?
                        {
                            inner
                                .remove_withdrawn_stages(&task_key, &task_progress)
                                .await?;
                        }
                        Ok(inner.jobs.query(&task_key).await?)
                    }
                    .await;
                    if let Err(error) = &result
                        && !error.interrupted()
                    {
                        inner.retain_failure(error.clone());
                    }
                    task_progress.finish(public_result(&result));
                    result
                });
                let done = tracked_completion(task, progress.clone(), &self.inner);
                active.insert(
                    key.clone(),
                    Active {
                        stop,
                        done: done.clone(),
                        mode: ActiveMode::ReclaimingStages,
                        observation_task_id,
                        progress,
                    },
                );
                done
            }
        };
        done.await?;
        Ok(true)
    }

    pub fn begin_close(&self) {
        self.inner.write_gate.store(false, Ordering::Release);
        let admission = self.inner.admission.lock().expect("ingest admission");
        for entry in admission.active.values() {
            if entry.done.completed().is_none() {
                entry.progress.draining();
            }
        }
        self.inner.stop.cancel();
    }

    /// Cancellation-safe shared joins. Close pauses live jobs for explicit
    /// resume; a durable withdrawal remains Cancelled. SQL publication already
    /// holding the job lock finishes before pause/withdrawal can return.
    pub async fn close(&self) -> Result<()> {
        self.drain(|failures| &failures.first).await
    }

    /// Perform the same complete drain as close, reporting the first fault
    /// other than an ordinary job failure confirmed by its own SQL commit.
    pub async fn close_for_shutdown(&self) -> Result<()> {
        self.drain(|failures| &failures.shutdown).await
    }

    async fn drain(&self, select: fn(&Failures) -> &Option<Error>) -> Result<()> {
        self.begin_close();
        let _lifecycle = self.inner.writer_lifecycle.lock().await;
        let observation = Task::begin(TaskKind::Close, None);
        let observed = observation.context();
        let result = observed
            .scope(
                observed
                    .phase(Phase::Close, WaitReason::OwnedDrain)
                    .observe(async {
                        let (done_tasks, done_seals) = {
                            let admission = self.inner.admission.lock().expect("ingest admission");
                            let tasks: Vec<_> = admission
                                .active
                                .values()
                                .map(|entry| entry.done.clone())
                                .chain(admission.submissions.iter().cloned())
                                .collect();
                            let seals = admission.seals.clone();
                            (tasks, seals)
                        };
                        for done in done_tasks {
                            if let Err(error) = done.await
                                && !error.interrupted()
                            {
                                self.inner.retain_failure(error);
                            }
                        }
                        for seal in done_seals {
                            let _ = seal.await;
                        }
                        let staging = {
                            let mut state =
                                self.inner.writer_state.lock().expect("ingest writer state");
                            match std::mem::replace(&mut *state, WriterState::Standby) {
                                WriterState::Active { staging, .. }
                                | WriterState::Deactivating { staging, .. } => Some(staging),
                                WriterState::Standby => None,
                            }
                        };
                        if let Some(staging) = staging {
                            staging.close();
                        }
                        // Owned tasks retain their final business/notification error before
                        // completing. Do not replace the first one with HashMap join order.
                        let failures = self.inner.failures.lock().expect("ingest failures");
                        select(&failures).clone().map_or(Ok(()), Err)
                    }),
            )
            .await;
        observation.finish(outcome(result.as_ref()), true);
        result
    }
}

impl Drop for IngestRuntime {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Inner {
    pub(crate) fn detached_file_reader(&self) -> Option<Arc<dyn DetachedFileReader>> {
        self.detached_file_reader
            .read()
            .expect("ingest detached file reader lock")
            .clone()
    }

    pub(crate) fn staging(&self) -> Result<Arc<Staging>> {
        let state = self.writer_state.lock().expect("ingest writer state");
        match &*state {
            WriterState::Active { staging, .. } | WriterState::Deactivating { staging, .. } => {
                Ok(staging.clone())
            }
            WriterState::Standby => Err(Error::Fenced),
        }
    }

    pub(crate) async fn seal_detached_staged_file(
        &self,
        path: &Path,
        expected_size: u64,
        expected_sha256: &str,
        disk_stop: &weft_core::CancellationToken,
    ) -> Result<weft_core::files::FileManifest> {
        if matches!(
            self.files.store().writer_fence(),
            weft_core::files::FileWriterFence::ReadOnly
        ) {
            return Err(Error::Fenced);
        }
        validate_seal_inputs(expected_size, expected_sha256)?;
        self.run_seal_staged_file(
            path.to_path_buf(),
            expected_size,
            expected_sha256.to_owned(),
            Some(disk_stop.clone()),
        )
        .await
    }

    async fn run_seal_staged_file(
        &self,
        path: PathBuf,
        expected_size: u64,
        expected_hash: String,
        cancel: Option<weft_core::CancellationToken>,
    ) -> Result<weft_core::files::FileManifest> {
        let cas_stop = weft_core::CancellationToken::new();
        let watcher_done = CancellationToken::new();
        let stop_watcher = {
            let runtime_stop = self.stop.clone();
            let cas_stop = cas_stop.clone();
            let watcher_stop = watcher_done.clone();
            tokio::spawn(async move {
                let extra_cancel = async {
                    match cancel {
                        Some(token) => token.cancelled().await,
                        None => futures::future::pending::<()>().await,
                    }
                };
                tokio::select! {
                    biased;
                    _ = watcher_stop.cancelled() => {}
                    _ = runtime_stop.cancelled() => {
                        cas_stop.cancel();
                    }
                    _ = extra_cancel => {
                        cas_stop.cancel();
                    }
                }
            })
        };

        let recovery_path = self
            .files
            .store()
            .root()
            .join("staging")
            .join(format!("seal-{}.tmp", uuid::Uuid::now_v7()));
        let cleanup = RecoveryFileCleanup::new(recovery_path.clone());

        let result = async {
            let files = self.files.clone();
            let stream_stop = cas_stop.clone();
            let stream_recovery = recovery_path.clone();
            #[cfg(test)]
            let test_hook = self.seal_hook.lock().expect("ingest seal hook").clone();

            let owned =
                tokio::task::spawn_blocking(move || -> Result<weft_core::files::OwnedFile> {
                    if stream_stop.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let mut file =
                        weft_core::files::open_regular_nofollow(&path).map_err(seal_open_error)?;
                    let open_meta = file.metadata()?;
                    if open_meta.len() != expected_size {
                        return Err(Error::SourceChanged);
                    }
                    let mut writer = files.create_owned_file(&stream_recovery, expected_size)?;
                    #[cfg(test)]
                    if let Some(hook) = test_hook {
                        hook();
                    }
                    let mut hasher = crate::sha256::Sha256::new();
                    let mut buf = vec![0u8; 64 * 1024];
                    let mut observed_size = 0u64;
                    loop {
                        if stream_stop.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        let n = match file.read(&mut buf) {
                            Ok(n) => n,
                            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {
                                continue;
                            }
                            Err(error) => return Err(error.into()),
                        };
                        if n == 0 {
                            break;
                        }
                        let next = observed_size
                            .checked_add(n as u64)
                            .ok_or(Error::SourceChanged)?;
                        if next > expected_size {
                            return Err(Error::SourceChanged);
                        }
                        writer
                            .write(&buf[..n], &stream_stop)
                            .map_err(seal_file_error)?;
                        hasher.update(&buf[..n]);
                        observed_size = next;
                    }
                    if observed_size != expected_size || hasher.finalize_hex() != expected_hash {
                        return Err(Error::SourceChanged);
                    }
                    let owned = writer.finish(&stream_stop).map_err(seal_file_error)?;
                    Ok(owned)
                })
                .await??;

            let manifest = self
                .files
                .seal_owned_stream_cancellable(owned, cas_stop.clone())
                .await
                .map_err(seal_managed_error)?;
            if manifest.size != expected_size {
                return Err(Error::SourceChanged);
            }
            Ok(manifest)
        }
        .await;

        cleanup.remove().await;
        watcher_done.cancel();
        let _ = stop_watcher.await;
        result
    }

    fn active_writer_generation(&self) -> Result<u64> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let state = self.writer_state.lock().expect("ingest writer state");
        match &*state {
            WriterState::Active { generation, .. } => Ok(*generation),
            WriterState::Standby | WriterState::Deactivating { .. } => Err(Error::Fenced),
        }
    }

    fn writer_generation_matches(&self, expected: u64) -> bool {
        let state = self.writer_state.lock().expect("ingest writer state");
        matches!(
            *state,
            WriterState::Active { generation, .. } | WriterState::Deactivating { generation, .. }
                if generation == expected
        )
    }

    fn active_writer(
        &self,
    ) -> Result<(Arc<Staging>, String, CancellationToken, CancellationToken)> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let state = self.writer_state.lock().expect("ingest writer state");
        match &*state {
            WriterState::Active {
                staging,
                worker_id,
                generation_stop,
                handoff_stop,
                ..
            } => Ok((
                staging.clone(),
                worker_id.clone(),
                generation_stop.clone(),
                handoff_stop.clone(),
            )),
            WriterState::Standby | WriterState::Deactivating { .. } => Err(Error::Fenced),
        }
    }

    fn ensure_writer_active(&self) -> Result<()> {
        self.active_writer().map(|_| ())
    }

    /// Coordinate local writers of one ledger object, including files whose
    /// version can only be resolved by Describe. This grants no reuse rights:
    /// every waiter rechecks its own owner, version and Ready proof.
    pub(crate) fn publication_slot(&self, request: &SubmitJob, target: &str) -> Arc<Semaphore> {
        self.transfer_slot(TransferSlot::Publication(
            request.key.namespace.clone(),
            request.publication_scope.clone(),
            target.to_owned(),
        ))
    }

    pub(crate) fn reuse_slot(
        &self,
        request: &SubmitJob,
        version: &str,
        identity: String,
    ) -> Arc<Semaphore> {
        self.transfer_slot(TransferSlot::Reuse(
            request.key.namespace.clone(),
            request.space.app_id.clone(),
            request.space.workspace_id.clone(),
            request.plugin_id.clone(),
            version.to_owned(),
            identity,
        ))
    }

    fn transfer_slot(&self, key: TransferSlot) -> Arc<Semaphore> {
        let mut admission = self.admission.lock().expect("ingest admission");
        let slots = &mut admission.publication_slots;
        slots.retain(|_, slot| slot.strong_count() != 0);
        let entry = slots.entry(key).or_default();
        entry.upgrade().unwrap_or_else(|| {
            let permit = Arc::new(Semaphore::new(1));
            *entry = Arc::downgrade(&permit);
            permit
        })
    }

    async fn submit_pending(&self) -> Result<SubmissionRecords> {
        // Drain the requests already admitted together. No timer delays a lone submit.
        let requests = self
            .admission
            .lock()
            .expect("ingest admission")
            .pending_submissions
            .take()
            .expect("registered submission batch")
            .requests;
        let result = self.jobs.submit_batch(&requests).await;
        let error = match &result {
            Ok(records) => records.iter().find_map(|record| record.as_ref().err()),
            Err(error) => Some(error),
        };
        if let Some(error) = error {
            self.retain_failure(error.clone().into());
        }
        Ok(result?.into())
    }

    async fn completed(&self, result: RunResult<JobRecord>) -> RunResult<JobRecord> {
        // No admission, SQL, or failure lock is held across this external callback.
        let notification = match &self.completion {
            Some(completion) => file_io::phase(Phase::CompletionDrain, WaitReason::OwnedDrain)
                .observe(IN_COMPLETION_OBSERVER.scope((), completion()))
                .await
                .map_err(|error| Error::Completion(Arc::new(error))),
            None => Ok(()),
        };
        let result = match (result, notification) {
            (Ok(snapshot), Ok(())) => Ok(snapshot),
            (Err(error), Ok(())) => Err(error),
            (Ok(_), Err(error)) => Err(error.into()),
            (Err(error), Err(notification)) => {
                Err(Error::combine(error.into(), notification).into())
            }
        };
        if let Err(error) = &result
            && !error.interrupted()
        {
            self.retain_failure(error.clone());
        }
        result
    }

    fn retain_failure(&self, failure: RunFailure) {
        self.failures
            .lock()
            .expect("ingest failures")
            .retain(failure);
    }

    fn reap_completed(&self, active: &mut HashMap<JobKey, Active>, retain: Option<&JobKey>) {
        active.retain(|key, entry| {
            if retain == Some(key) {
                return true;
            }
            match entry.done.completed() {
                None => true,
                Some(result) => {
                    if let Err(error) = result
                        && !error.interrupted()
                    {
                        self.retain_failure(error);
                    }
                    false
                }
            }
        });
    }

    async fn withdraw(
        self: Arc<Self>,
        key: JobKey,
        worker: Option<(CancellationToken, Completion)>,
        progress: &ProgressState,
    ) -> RunResult<JobRecord> {
        let cancelled = file_io::phase(Phase::Sql, WaitReason::Database)
            .observe(self.jobs.cancel(&key))
            .await
            .map_err(Error::from);
        if let Ok(record) = &cancelled {
            progress.durable(record.state());
        }
        let joined = match worker {
            Some((stop, worker)) => {
                // Even a completed job can have a stale local attempt waiting
                // for a permit. On SQL failure this requests only a local pause.
                stop.cancel();
                file_io::phase(Phase::Execute, WaitReason::OwnedDrain)
                    .observe(worker.wait())
                    .await
                    .map(|_| ())
            }
            None => Ok(()),
        };
        // Business failure does not make joined scratch unsafe to reclaim.
        // Withdrawal must be durable first; preserve every cleanup failure.
        let cleanup = if matches!(&cancelled, Ok(snapshot) if snapshot.state() == JobState::Cancelled)
        {
            self.remove_withdrawn_stages(&key, progress).await
        } else {
            Ok(())
        };
        let result = match (cancelled, joined) {
            (Ok(snapshot), Ok(())) => Ok(snapshot),
            (Ok(snapshot), Err(error)) if error.interrupted() => Ok(snapshot),
            (Ok(_), Err(error)) => Err(error),
            (Err(error), Ok(())) => Err(error.into()),
            (Err(error), Err(join)) if join.interrupted() => Err(error.into()),
            (Err(error), Err(join)) => Err(Error::combine(error, join.into()).into()),
        };
        match (result, cleanup) {
            (Ok(snapshot), Ok(())) => Ok(snapshot),
            (Err(error), Ok(())) => Err(error),
            (Ok(_), Err(error)) => Err(error.into()),
            (Err(error), Err(cleanup)) => Err(Error::combine(error.into(), cleanup).into()),
        }
    }

    async fn remove_withdrawn_stages(&self, key: &JobKey, progress: &ProgressState) -> Result<()> {
        let mut after = String::new();
        let mut first_error: Option<Error> = None;
        loop {
            let page = self
                .jobs
                .targets(key, &after, crate::jobs::MAX_PAGE)
                .await?;
            if page.is_empty() {
                break;
            }
            for target in &page {
                let mut transfer_settled = true;
                if let Some(reader) = self.detached_file_reader()
                    && let Some(transfer_id) = reader.active_transfer_id(key, &target.key).await
                {
                    let settled = if target.item_id.is_some() {
                        // Already durably published: reconcile lost publication ack
                        // instead of aborting a published transfer.
                        reader.ack_published(&transfer_id).await
                    } else {
                        reader.abort_transfer(&transfer_id).await
                    };
                    if let Err(error) = settled {
                        transfer_settled = false;
                        first_error = Some(match first_error {
                            None => error,
                            Some(prev) => Error::combine(prev, error),
                        });
                    }
                }
                if transfer_settled && let Some(name) = &target.stage_name {
                    let staging = self.staging()?;
                    let scoped = progress.for_target(&target.key);
                    if let Err(error) = scoped
                        .visible_stage(ProgressPhase::Cleanup, "withdraw")
                        .observe(
                            file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                                .observe(staging.remove(name)),
                        )
                        .await
                    {
                        first_error = Some(match first_error {
                            None => error,
                            Some(prev) => Error::combine(prev, error),
                        });
                    }
                }
            }
            after = page.last().expect("nonempty target page").key.clone();
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_adopted(
        self: Arc<Self>,
        claim: JobClaim,
        plugin: PluginHandle,
        context: ContextInput,
        stop: CancellationToken,
        handoff_stop: CancellationToken,
        waiting: OwnedSemaphorePermit,
        slots: RunSlots,
        ready_permits: Option<RunPermits>,
        observation_phase: file_io::PhaseGuard,
        queued_stage: Stage,
        progress: &ProgressState,
    ) -> RunResult<JobSnapshot> {
        let queue_result = queued_stage
            .observe(observation_phase.observe(async {
                if let Some(permits) = ready_permits {
                    if self.stop.is_cancelled() || stop.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    if handoff_stop.is_cancelled() {
                        return Err(Error::HandedOff);
                    }
                    return Ok(permits);
                }
                let queue_beat_stop = CancellationToken::new();
                let beat_inner = self.clone();
                let beat_claim = claim.clone();
                let beat_stop = queue_beat_stop.clone();
                let beat_task = tokio::spawn(async move {
                    let period = Duration::from_millis(u64::from(beat_inner.config.lease_ms) / 3);
                    // Renew immediately on queue entry in case part of the adopted
                    // lease elapsed before `start_adopted_resumable`, then every lease/3.
                    let mut deadline = tokio::time::Instant::now();
                    loop {
                        tokio::select! { biased;
                            _ = beat_stop.cancelled() => return Ok::<(), Error>(()),
                            _ = tokio::time::sleep_until(deadline) => {},
                        }
                        deadline = tokio::time::Instant::now() + period;
                        beat_inner
                            .jobs
                            .heartbeat(&beat_claim, beat_inner.config.lease_ms)
                            .await?;
                    }
                });
                let beat_done = async move { beat_task.await? }.fuse();
                tokio::pin!(beat_done);
                let result = tokio::select! { biased;
                    _ = self.stop.cancelled() => Err(Error::Cancelled),
                    _ = stop.cancelled() => Err(Error::Cancelled),
                    _ = handoff_stop.cancelled() => Err(Error::HandedOff),
                    beat = &mut beat_done => Err(beat.err().unwrap_or(Error::Cancelled)),
                    permits = slots.acquire() => permits,
                };
                queue_beat_stop.cancel();
                let beat_drain = if !beat_done.is_terminated() {
                    file_io::phase(Phase::HeartbeatDrain, WaitReason::OwnedDrain)
                        .observe(beat_done)
                        .await
                } else {
                    Ok(())
                };
                match (result, beat_drain) {
                    (Ok(permits), Ok(())) => Ok(permits),
                    (Ok(_), Err(beat_err)) => Err(beat_err),
                    (Err(err), Ok(())) => Err(err),
                    (Err(err), Err(beat_err)) if !err.interrupted() && !beat_err.interrupted() => {
                        Err(Error::combine(err, beat_err))
                    }
                    (Err(err), Err(beat_err)) if err.interrupted() && !beat_err.interrupted() => {
                        Err(beat_err)
                    }
                    (Err(err), Err(_)) => Err(err),
                }
            }))
            .await;
        let _permits = match queue_result {
            Ok(permits) => permits,
            Err(Error::HandedOff) => {
                let can_handoff = match self.detached_file_reader() {
                    Some(reader) => {
                        let job_key = &claim.snapshot().request.key;
                        reader.can_detach_for_handoff(job_key).await
                            && reader.has_live_transfer(job_key).await
                    }
                    None => false,
                };
                if can_handoff {
                    return Err(RunFailure::Settled(Error::HandedOff));
                }
                return Err(self
                    .persist_failure(&claim, progress, Error::Cancelled)
                    .await);
            }
            Err(error) => {
                return Err(self.persist_failure(&claim, progress, error).await);
            }
        };
        drop(waiting);
        file_io::current().claimed(claim.snapshot().attempt);
        progress.claimed(claim.snapshot(), claim.transfer());
        let observation = Observation::begin(Operation::JobAttempt);
        let result = file_io::phase(Phase::Execute, WaitReason::None)
            .observe(self.run_claim(&claim, &plugin, context, &stop, &handoff_stop, progress))
            .await;
        observation.finish(outcome(public_result(&result)));
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute(
        self: Arc<Self>,
        key: JobKey,
        worker: String,
        plugin: PluginHandle,
        context: ContextInput,
        stop: CancellationToken,
        handoff_stop: CancellationToken,
        queued: QueuedRun,
        progress: &ProgressState,
    ) -> RunResult<JobSnapshot> {
        // A slow provider may queue for its own limit without occupying host capacity.
        let (_permits, inspection) = queued
            .stage
            .observe(queued.observation.observe(async {
                tokio::select! { biased;
                    _ = self.stop.cancelled() => Err(Error::Cancelled),
                    _ = stop.cancelled() => Err(Error::Cancelled),
                    _ = handoff_stop.cancelled() => Err(Error::Cancelled),
                    permits = async {
                        if let Some((permits, tx)) = queued.ready {
                            return Ok((permits, Some(tx)));
                        }
                        Ok((queued.slots.acquire().await?, None))
                    } => permits,
                }
            }))
            .await?;
        drop(queued.waiting);
        if let Some(check) = queued.check {
            progress
                .stage(ProgressPhase::Queued, "admission")
                .observe(async {
                    let result = tokio::task::spawn_blocking(move || check()).await?;
                    if self.stop.is_cancelled()
                        || stop.is_cancelled()
                        || handoff_stop.is_cancelled()
                    {
                        return Err(Error::Cancelled);
                    }
                    result.map_err(|error| Error::DownloadAdmission(Arc::new(error)))
                })
                .await?;
        }
        if self.stop.is_cancelled() || stop.is_cancelled() || handoff_stop.is_cancelled() {
            return Err(Error::Cancelled.into());
        }
        let claim_stage = progress.stage(ProgressPhase::Queued, "claim");
        let claim = file_io::phase(Phase::Claim, WaitReason::Database)
            .observe(async {
                let claim = match inspection {
                    Some(tx) => {
                        self.jobs
                            .claim_inspected(tx, &self.node, &worker, self.config.lease_ms)
                            .await?
                    }
                    None => {
                        self.jobs
                            .claim(&key, &self.node, &worker, self.config.lease_ms)
                            .await?
                    }
                };
                file_io::current().claimed(claim.snapshot().attempt);
                Ok::<_, JobError>(claim)
            })
            .await
            .map_err(Error::from);
        let claim = match claim {
            Ok(claim) => claim,
            Err(error) => {
                claim_stage.fail(&error);
                return Err(error.into());
            }
        };
        let claim = match &context {
            ContextInput::Resumable(_, exclusion) => claim.with_target_exclusion(*exclusion),
            _ => claim,
        };
        progress.claimed(claim.snapshot(), claim.transfer());
        claim_stage.finish(ProgressStageState::Finished);
        let observation = Observation::begin(Operation::JobAttempt);
        let result = file_io::phase(Phase::Execute, WaitReason::None)
            .observe(self.run_claim(&claim, &plugin, context, &stop, &handoff_stop, progress))
            .await;
        observation.finish(outcome(public_result(&result)));
        result
    }

    async fn run_claim(
        self: &Arc<Self>,
        claim: &JobClaim,
        plugin: &PluginHandle,
        context: ContextInput,
        stop: &CancellationToken,
        handoff_stop: &CancellationToken,
        progress: &ProgressState,
    ) -> RunResult<JobSnapshot> {
        let resumable = matches!(context, ContextInput::Resumable(..));
        let attempt = Attempt::new(
            claim.snapshot().request.key.request_id()?,
            claim.snapshot().attempt,
        )
        .map_err(Error::from)?;
        let disk_stop = weft_core::CancellationToken::new();
        let context_stop = CancellationToken::new();
        // Only cancelled during in-flight ContextPreparation; never revokes
        // already-acquired route leases on handoff after preparation completes.
        let prepare_stop = context_stop.child_token();
        let prepare_active = Arc::new(AtomicBool::new(false));
        let work_prepare_active = prepare_active.clone();
        // Stopping sibling writers after a file failure must preserve the route
        // lease until the host observes that failure and joins the attempt.
        let writer_stop = context_stop.child_token();
        let (renewed, mut renewals) = tokio::sync::watch::channel(tokio::time::Instant::now());
        let work = async {
            let context = match context {
                ContextInput::Fixed(bytes) => bytes,
                ContextInput::Prepared(prepare) | ContextInput::Resumable(prepare, _) => {
                    attempt.ensure_current()?;
                    struct PrepareFlightGuard(Arc<AtomicBool>);
                    impl Drop for PrepareFlightGuard {
                        fn drop(&mut self) {
                            self.0.store(false, Ordering::Release);
                        }
                    }
                    work_prepare_active.store(true, Ordering::Release);
                    let _prepare_guard = PrepareFlightGuard(work_prepare_active.clone());
                    progress
                        .stage(ProgressPhase::Resolve, "context")
                        .observe(async {
                            file_io::phase(Phase::ContextPreparation, WaitReason::Provider)
                                .observe(prepare(attempt.clone(), prepare_stop.clone()))
                                .await
                                .map_err(|error| Error::ContextPreparation(Arc::new(error)))
                        })
                        .await?
                }
            };
            if context.len() > weft_plugin_sdk::MAX_CONTROL_BYTES {
                return Err(Error::Capacity);
            }
            // A callback can finish successfully after cancellation was signalled.
            // That must never authorize the first Resolve or any later provider IO.
            attempt.ensure_current()?;
            let result = pipeline::run(
                self,
                (claim, &renewed),
                plugin,
                &context,
                (&attempt, progress),
                &disk_stop,
                &writer_stop,
                handoff_stop,
            )
            .await;
            // Reaping can take longer than the entire lease. Keep the heartbeat
            // and cancellation select active until the supervisor has answered.
            if resumable && result.as_ref().is_err_and(Error::provider_disconnected) {
                tokio::select! { biased;
                    _ = context_stop.cancelled() => return Err(Error::Cancelled),
                    _ = handoff_stop.cancelled() => return Err(Error::Cancelled),
                    exit = tokio::time::timeout(Duration::from_millis(500), plugin.wait_exit()) => {
                        if matches!(exit, Ok(Err(weft_plugin_host::Error::Crashed(_)))) {
                            return Err(Error::ProviderLost);
                        }
                    }
                }
            }
            result
        };
        tokio::pin!(work);
        let heartbeat_stop = CancellationToken::new();
        let heartbeat_inner = self.clone();
        let heartbeat_claim = claim.clone();
        let beat_stop = heartbeat_stop.clone();
        // A separate task keeps the pipeline pollable while heartbeat waits on
        // its SQL transaction. Awaiting heartbeat inside the pipeline select
        // would deadlock if the pipeline currently held the same job lock.
        let beat_task = tokio::spawn(async move {
            let period = Duration::from_millis(u64::from(heartbeat_inner.config.lease_ms) / 3);
            // The claim just committed a full lease. Renew after one third of it.
            let mut deadline = tokio::time::Instant::now() + period;
            loop {
                tokio::select! { biased;
                    _ = beat_stop.cancelled() => return Ok::<(), Error>(()),
                    changed = renewals.changed() => {
                        changed.map_err(|_| Error::Invalid("checkpoint lease monitor closed"))?;
                        deadline = *renewals.borrow_and_update() + period;
                        continue;
                    },
                    _ = tokio::time::sleep_until(deadline) => {},
                }
                deadline = tokio::time::Instant::now() + period;
                heartbeat_inner
                    .jobs
                    .heartbeat(&heartbeat_claim, heartbeat_inner.config.lease_ms)
                    .await?;
            }
        });
        let beat_done = async move { beat_task.await? }.fuse();
        tokio::pin!(beat_done);
        let mut interrupted: Option<Error> = None;
        let mut handed_off = false;
        let result = loop {
            tokio::select! { biased;
                _ = self.stop.cancelled(), if interrupted.is_none() => { interrupted = Some(Error::Cancelled); },
                _ = stop.cancelled(), if interrupted.is_none() => { interrupted = Some(Error::Cancelled); },
                _ = handoff_stop.cancelled(), if interrupted.is_none() && !handed_off => {
                    handed_off = true;
                    progress.draining();
                    attempt.cancel();
                    if prepare_active.load(Ordering::Acquire) {
                        prepare_stop.cancel();
                    }
                    heartbeat_stop.cancel();
                    if self.detached_file_reader().is_none() {
                        disk_stop.cancel();
                        context_stop.cancel();
                    }
                },
                result = &mut beat_done, if interrupted.is_none() && !handed_off => {
                    interrupted = Some(result.err().unwrap_or(Error::Cancelled));
                },
                result = &mut work => break result,
            }
            if interrupted.is_some() {
                progress.draining();
                attempt.cancel();
                disk_stop.cancel();
                context_stop.cancel();
                prepare_stop.cancel();
                heartbeat_stop.cancel();
            }
        };
        // Once cancellation begins, keep polling work through RPC cleanup and
        // all disk/SQL joins. Never drop a transaction or import future here.
        heartbeat_stop.cancel();
        if !beat_done.is_terminated()
            && let Err(error) = file_io::phase(Phase::HeartbeatDrain, WaitReason::OwnedDrain)
                .observe(beat_done)
                .await
            && ((interrupted.is_none() && !handed_off) || !error.interrupted())
        {
            interrupted = Some(error);
        }
        let can_handoff_detached = match self.detached_file_reader() {
            Some(reader) => {
                let job_key = &claim.snapshot().request.key;
                reader.can_detach_for_handoff(job_key).await
                    && reader.has_live_transfer(job_key).await
            }
            None => false,
        };
        if interrupted.is_none()
            && can_handoff_detached
            && (handed_off || matches!(result, Err(Error::HandedOff)))
        {
            // Leave the durable PG claim Running for the replacement host to adopt;
            // neither pause nor fail the job on clean detached handoff.
            return Err(RunFailure::Settled(Error::HandedOff));
        }
        let result = match result {
            Err(Error::HandedOff) => Err(Error::Cancelled),
            other => other,
        };
        if interrupted.is_none() && matches!(result, Err(Error::ProviderLost)) {
            let paused = self.jobs.pause(claim).await?;
            progress.durable(paused.state);
            return Err(Error::ProviderLost.into());
        }
        let error = match (result, interrupted) {
            (Ok(()), None) => match file_io::phase(Phase::Sql, WaitReason::Database)
                .observe(self.jobs.complete(claim))
                .await
            {
                Ok(snapshot) => return Ok(snapshot),
                Err(error) => error.into(),
            },
            (Err(error), Some(heartbeat)) if !error.interrupted() && !heartbeat.interrupted() => {
                Error::combine(error, heartbeat)
            }
            (Err(error), _) if !error.interrupted() => error,
            (_, Some(error)) => error,
            (Err(error), None) => error,
        };
        Err(self.persist_failure(claim, progress, error).await)
    }

    async fn persist_failure(
        &self,
        claim: &JobClaim,
        progress: &ProgressState,
        error: Error,
    ) -> RunFailure {
        let persisted = if error.interrupted() {
            file_io::phase(Phase::Sql, WaitReason::Database)
                .observe(self.jobs.pause(claim))
                .await
        } else {
            file_io::phase(Phase::Sql, WaitReason::Database)
                .observe(self.jobs.fail(claim, error.failure()))
                .await
        };
        if let Ok(snapshot) = &persisted {
            progress.durable(snapshot.state);
        }
        RunFailure::after_persistence(error, persisted)
    }
}

struct RecoveryFileCleanup(Option<PathBuf>);

impl RecoveryFileCleanup {
    fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    async fn remove(mut self) {
        if let Some(path) = self.0.take() {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = std::fs::remove_file(&path);
            })
            .await;
        }
    }
}

impl Drop for RecoveryFileCleanup {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn validate_seal_inputs(expected_size: u64, expected_sha256: &str) -> Result<()> {
    if expected_sha256.len() != 64
        || !expected_sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error::Invalid(
            "expected_sha256 must be 64 lowercase hexadecimal characters",
        ));
    }
    if expected_size > weft_core::files::MAX_FILE_SIZE {
        return Err(Error::Invalid("staged file size exceeds maximum"));
    }
    Ok(())
}

fn seal_open_error(error: weft_core::files::FileError) -> Error {
    match error {
        weft_core::files::FileError::Invalid(message) => Error::Invalid(message),
        weft_core::files::FileError::Io(io_err) => io_err.into(),
        other => seal_file_error(other),
    }
}

fn seal_file_error(error: weft_core::files::FileError) -> Error {
    match error {
        weft_core::files::FileError::Cancelled => Error::Cancelled,
        other => Error::from(weft_core::managed_files::ManagedFileError::from(other)),
    }
}

fn seal_managed_error(error: weft_core::managed_files::ManagedFileError) -> Error {
    match error {
        weft_core::managed_files::ManagedFileError::File(
            weft_core::files::FileError::Cancelled,
        ) => Error::Cancelled,
        other => Error::from(other),
    }
}

fn public_result<T>(result: &RunResult<T>) -> std::result::Result<&T, &Error> {
    result.as_ref().map_err(RunFailure::error)
}

fn outcome<T>(result: std::result::Result<&T, &Error>) -> Outcome {
    match result {
        Ok(_) => Outcome::Succeeded,
        Err(error) if error.interrupted() => Outcome::Interrupted,
        Err(_) => Outcome::Failed,
    }
}

fn tracked_completion(
    task: tokio::task::JoinHandle<RunResult<JobRecord>>,
    progress: ProgressState,
    inner: &Arc<Inner>,
) -> Completion {
    let owner = Arc::downgrade(inner);
    Owned::observe(
        async move {
            match task.await {
                Ok(result) => result,
                Err(error) => {
                    // A panicking worker bypassed completed(). Record it before
                    // waking its observers, independently of later reap order.
                    let failure = RunFailure::Shutdown(Error::from(error));
                    if let Some(inner) = owner.upgrade() {
                        inner.retain_failure(failure.clone());
                    }
                    let result: RunResult<JobRecord> = Err(failure);
                    progress.finish(public_result(&result));
                    result
                }
            }
        },
        || Err(Error::Closed.into()),
    )
}

#[cfg(test)]
#[path = "runtime_shutdown.rs"]
mod shutdown;

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn versions_share_provider_capacity_and_executors_share_artifact_capacity() {
        let mut admission = Admission::default();
        let global = Arc::new(Semaphore::new(12));
        let mut slots = |artifact: &str, instance: &str, limit| {
            admission.run_slots(
                &Manifest {
                    plugin_id: "provider".into(),
                    artifact: artifact.into(),
                    instance_id: instance.into(),
                    max_concurrent_jobs: limit,
                    ..Default::default()
                },
                4,
                global.clone(),
            )
        };
        let old = slots("v1", "old", None);
        let first = old.try_acquire().unwrap();
        let new = slots("v2", "a", Some(1)).try_acquire().unwrap();
        let other_executor = slots("v2", "b", Some(1));
        assert!(other_executor.try_acquire().is_none());
        let mut queued = Box::pin(other_executor.acquire());
        assert!(futures::poll!(&mut queued).is_pending());

        // Queuing on v2 must leave the two remaining provider permits to v1.
        let second = old.try_acquire().unwrap();
        let third = old.try_acquire().unwrap();
        assert!(old.try_acquire().is_none());
        drop(new);
        let resumed = futures::poll!(&mut queued);
        assert!(matches!(resumed, std::task::Poll::Ready(Ok(_))));
        assert!(old.try_acquire().is_none());
        drop((first, second, third, resumed));
        assert_eq!(global.available_permits(), 12);
    }
}
