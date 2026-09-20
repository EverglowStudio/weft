use crate::{Error, Result, disk::Staging, pipeline};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use weft_core::{
    diagnostics::{Observation, Operation, Outcome},
    managed_files::ManagedFiles,
};
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{CancellationToken, HOST_SLOTS, MAX_QUEUED};
use weft_storage::{
    Store,
    jobs::{
        JobClaim, JobError, JobKey, JobSnapshot, JobState, JobStore, SubmitJob, validate_lease,
    },
};

type Completion = Shared<BoxFuture<'static, Result<JobSnapshot>>>;

/// A host wakeup after an owned attempt/control task has drained. This is not a
/// publication acknowledgment. The callback is fixed at construction and is
/// awaited even when every RunHandle/wait observer has been dropped.
pub type CompletionObserver = Arc<
    dyn Fn() -> BoxFuture<'static, std::result::Result<(), weft_core::ConnectError>> + Send + Sync,
>;

#[derive(Clone, Debug)]
pub struct Config {
    /// Database-clock claim duration; heartbeat runs every third of this value.
    pub lease_ms: u32,
    /// Each Connect call has this deadline, including Read backpressure. It is
    /// not a total job deadline; long videos may use a correspondingly long call.
    pub call_timeout: Duration,
    /// Total reserved raw staging bytes, including recoverable files on reopen.
    /// CAS copies need additional filesystem space and report disk-full normally.
    pub max_staging_bytes: u64,
}

impl Config {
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
/// first, then Host/ManagedFiles, then the database. No implicit recovery runs.
pub struct IngestRuntime {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub store: Arc<Store>,
    pub jobs: JobStore,
    pub files: Arc<ManagedFiles>,
    pub staging: Arc<Staging>,
    pub config: Config,
    completion: Option<CompletionObserver>,
    node: String,
    worker: String,
    stop: CancellationToken,
    slots: Arc<Semaphore>,
    queue: Arc<Semaphore>,
    admission: Mutex<Admission>,
    failure: Mutex<Option<Error>>,
}

#[derive(Default)]
struct Admission {
    active: HashMap<JobKey, Active>,
    submissions: Vec<Completion>,
}

struct Active {
    stop: CancellationToken,
    done: Completion,
    cancelling: bool,
}

/// Dropping an observer never drops a provider/disk task. Durable query remains
/// available; cancel_and_wait or close explicitly stop and join owned work.
#[derive(Clone)]
pub struct RunHandle {
    done: Completion,
}
impl RunHandle {
    pub async fn wait(&self) -> Result<JobSnapshot> {
        self.done.clone().await
    }
}

impl IngestRuntime {
    pub async fn open(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: impl Into<PathBuf>,
        config: Config,
    ) -> Result<Self> {
        Self::open_inner(store, files, staging_root.into(), config, None).await
    }

    pub async fn open_with_completion(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: impl Into<PathBuf>,
        config: Config,
        completion: CompletionObserver,
    ) -> Result<Self> {
        Self::open_inner(store, files, staging_root.into(), config, Some(completion)).await
    }

    async fn open_inner(
        store: Arc<Store>,
        files: Arc<ManagedFiles>,
        staging_root: PathBuf,
        config: Config,
        completion: Option<CompletionObserver>,
    ) -> Result<Self> {
        config.validate()?;
        let jobs = JobStore::new(&store);
        let staging = Staging::open(staging_root, config.max_staging_bytes).await?;
        for name in staging.names() {
            if !jobs.stage_recoverable(&name).await? {
                staging.remove(&name).await?;
            }
        }
        staging.check_budget()?;
        let node = store.identity().await?;
        Ok(Self {
            inner: Arc::new(Inner {
                store,
                jobs,
                files,
                staging,
                config,
                completion,
                node,
                worker: uuid::Uuid::new_v4().to_string(),
                stop: CancellationToken::new(),
                slots: Arc::new(Semaphore::new(HOST_SLOTS)),
                queue: Arc::new(Semaphore::new(MAX_QUEUED)),
                admission: Mutex::new(Admission::default()),
                failure: Mutex::new(None),
            }),
        })
    }

    pub fn jobs(&self) -> &JobStore {
        &self.inner.jobs
    }

    pub async fn submit(&self, request: SubmitJob) -> Result<JobSnapshot> {
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            if request.target_node != self.inner.node {
                return Err(Error::Invalid("job belongs to another node"));
            }
            request.validate()?;
            admission
                .submissions
                .retain(|done| match done.clone().now_or_never() {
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
            let inner = self.inner.clone();
            let task = tokio::spawn(async move {
                let result = inner.jobs.submit(request).await.map_err(Error::from);
                if let Err(error) = &result {
                    inner.retain_failure(error.clone());
                }
                result
            });
            let done = async move { task.await? }.boxed().shared();
            admission.submissions.push(done.clone());
            done
        };
        // Admission and registration share the close gate. Dropping this
        // observer leaves the owned SQL task and its result tracked by close.
        done.await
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
        let snapshot = self.inner.jobs.query(key).await?;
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
        let active = &mut admission.active;
        self.inner.reap_completed(active, None);
        if active.contains_key(key) {
            return Err(JobError::Conflict.into());
        }
        if snapshot.state == JobState::Cancelled {
            return Err(JobError::LeaseLost.into());
        }
        if active.len() >= HOST_SLOTS + MAX_QUEUED {
            return Err(Error::Capacity);
        }
        let queued = self
            .inner
            .queue
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let stop = CancellationToken::new();
        let inner = self.inner.clone();
        let task_key = key.clone();
        let task_stop = stop.clone();
        let task = tokio::spawn(async move {
            let result = if snapshot.state == JobState::Completed {
                drop(queued);
                Ok(snapshot)
            } else {
                inner
                    .clone()
                    .execute(task_key, plugin, context, task_stop, queued)
                    .await
            };
            inner.completed(result).await
        });
        let done = async move { task.await? }.boxed().shared();
        active.insert(
            key.clone(),
            Active {
                stop,
                done: done.clone(),
                cancelling: false,
            },
        );
        Ok(RunHandle { done })
    }

    pub async fn cancel_and_wait(&self, key: &JobKey) -> Result<JobSnapshot> {
        key.validate()?;
        let done = {
            let mut admission = self.inner.admission.lock().expect("ingest admission");
            if self.inner.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let active = &mut admission.active;
            if let Some(entry) = active.get(key).filter(|entry| entry.cancelling)
                && !matches!(entry.done.clone().now_or_never(), Some(Err(_)))
            {
                entry.done.clone()
            } else {
                // A completed failure can include scratch cleanup failure.
                // Retry withdrawal/cleanup while retaining its prior error.
                self.inner.reap_completed(active, Some(key));
                if !active.contains_key(key) && active.len() >= HOST_SLOTS + MAX_QUEUED {
                    return Err(Error::Capacity);
                }
                let (stop, worker) = match active.get(key) {
                    Some(entry) => {
                        entry.stop.cancel();
                        (entry.stop.clone(), Some(entry.done.clone()))
                    }
                    None => (CancellationToken::new(), None),
                };
                let inner = self.inner.clone();
                let task_key = key.clone();
                let task = tokio::spawn(async move {
                    let result = inner.clone().withdraw(task_key, worker).await;
                    inner.completed(result).await
                });
                let done = async move { task.await? }.boxed().shared();
                active.insert(
                    key.clone(),
                    Active {
                        stop,
                        done: done.clone(),
                        cancelling: true,
                    },
                );
                done
            }
        };
        // The owned control task, including SQL and scratch cleanup, remains
        // tracked if this observer is dropped. Close awaits the same join.
        done.await
    }

    pub fn begin_close(&self) {
        let _admission = self.inner.admission.lock().expect("ingest admission");
        self.inner.stop.cancel();
    }

    /// Cancellation-safe shared joins. Close pauses live jobs for explicit
    /// resume; a durable withdrawal remains Cancelled. SQL publication already
    /// holding the job lock finishes before pause/withdrawal can return.
    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        let done: Vec<_> = {
            let admission = self.inner.admission.lock().expect("ingest admission");
            admission
                .active
                .values()
                .map(|entry| entry.done.clone())
                .chain(admission.submissions.iter().cloned())
                .collect()
        };
        for done in done {
            if let Err(error) = done.await
                && !error.interrupted()
            {
                self.inner.retain_failure(error);
            }
        }
        self.inner.staging.close();
        // Owned tasks retain their final business/notification error before
        // completing. Do not replace the first one with HashMap join order.
        if let Some(error) = self.inner.failure.lock().expect("ingest failure").clone() {
            return Err(error);
        }
        Ok(())
    }
}

impl Drop for IngestRuntime {
    fn drop(&mut self) {
        self.begin_close();
    }
}

impl Inner {
    async fn completed(&self, result: Result<JobSnapshot>) -> Result<JobSnapshot> {
        // No admission, SQL, or failure lock is held across this external callback.
        let notification = match &self.completion {
            Some(completion) => completion()
                .await
                .map_err(|error| Error::Completion(Arc::new(error))),
            None => Ok(()),
        };
        let result = match (result, notification) {
            (Ok(snapshot), Ok(())) => Ok(snapshot),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(error), Err(notification)) => Err(Error::combine(error, notification)),
        };
        if let Err(error) = &result
            && !error.interrupted()
        {
            self.retain_failure(error.clone());
        }
        result
    }

    fn retain_failure(&self, error: Error) {
        let mut failure = self.failure.lock().expect("ingest failure");
        if failure.is_none() {
            *failure = Some(error);
        }
    }

    fn reap_completed(&self, active: &mut HashMap<JobKey, Active>, retain: Option<&JobKey>) {
        active.retain(|key, entry| {
            if retain == Some(key) {
                return true;
            }
            match entry.done.clone().now_or_never() {
                None => true,
                Some(result) => {
                    if let Err(error) = result
                        && !error.interrupted()
                    {
                        let mut failure = self.failure.lock().expect("ingest failure");
                        if failure.is_none() {
                            *failure = Some(error);
                        }
                    }
                    false
                }
            }
        });
    }

    async fn withdraw(
        self: Arc<Self>,
        key: JobKey,
        worker: Option<Completion>,
    ) -> Result<JobSnapshot> {
        let cancelled = self.jobs.cancel(&key).await.map_err(Error::from);
        let joined = match worker {
            Some(worker) => worker.await.map(|_| ()),
            None => Ok(()),
        };
        // Business failure does not make joined scratch unsafe to reclaim.
        // Withdrawal must be durable first; preserve every cleanup failure.
        let cleanup = if matches!(&cancelled, Ok(snapshot) if snapshot.state == JobState::Cancelled)
        {
            self.remove_withdrawn_stages(&key).await
        } else {
            Ok(())
        };
        let result = match (cancelled, joined) {
            (Ok(snapshot), Ok(())) => Ok(snapshot),
            (Ok(snapshot), Err(error)) if error.interrupted() => Ok(snapshot),
            (Ok(_), Err(error)) => Err(error),
            (Err(error), Ok(())) => Err(error),
            (Err(error), Err(join)) if join.interrupted() => Err(error),
            (Err(error), Err(join)) => Err(Error::combine(error, join)),
        };
        match (result, cleanup) {
            (Ok(snapshot), Ok(())) => Ok(snapshot),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(error), Err(cleanup)) => Err(Error::combine(error, cleanup)),
        }
    }

    async fn remove_withdrawn_stages(&self, key: &JobKey) -> Result<()> {
        let mut after = String::new();
        loop {
            let page = self
                .jobs
                .targets(key, &after, weft_storage::jobs::MAX_PAGE)
                .await?;
            if page.is_empty() {
                return Ok(());
            }
            for target in &page {
                if let Some(name) = &target.stage_name {
                    self.staging.remove(name).await?;
                }
            }
            after = page.last().expect("nonempty target page").key.clone();
        }
    }

    async fn execute(
        self: Arc<Self>,
        key: JobKey,
        plugin: PluginHandle,
        context: Vec<u8>,
        stop: CancellationToken,
        queued: OwnedSemaphorePermit,
    ) -> Result<JobSnapshot> {
        let _slot = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::Cancelled),
            _ = stop.cancelled() => return Err(Error::Cancelled),
            slot = self.slots.acquire() => slot.map_err(|_| Error::Closed)?,
        };
        drop(queued);
        let claim = self
            .jobs
            .claim(&key, &self.node, &self.worker, self.config.lease_ms)
            .await?;
        let observation = Observation::begin(Operation::JobAttempt);
        let result = self.run_claim(&claim, &plugin, &context, &stop).await;
        observation.finish(match &result {
            Ok(_) => Outcome::Succeeded,
            Err(error) if error.interrupted() => Outcome::Interrupted,
            Err(_) => Outcome::Failed,
        });
        result
    }

    async fn run_claim(
        self: &Arc<Self>,
        claim: &JobClaim,
        plugin: &PluginHandle,
        context: &[u8],
        stop: &CancellationToken,
    ) -> Result<JobSnapshot> {
        let attempt = Attempt::new(
            claim.snapshot().request.key.request_id()?,
            claim.snapshot().attempt,
        )?;
        let disk_stop = weft_core::CancellationToken::new();
        let writer_stop = CancellationToken::new();
        let work = pipeline::run(
            self,
            claim,
            plugin,
            context,
            &attempt,
            &disk_stop,
            &writer_stop,
        );
        tokio::pin!(work);
        let heartbeat_stop = CancellationToken::new();
        let heartbeat_inner = self.clone();
        let heartbeat_claim = claim.clone();
        let beat_stop = heartbeat_stop.clone();
        // A separate task keeps the pipeline pollable while heartbeat waits on
        // its SQL transaction. Awaiting heartbeat inside the pipeline select
        // would deadlock if the pipeline currently held the same job lock.
        let beat_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(
                u64::from(heartbeat_inner.config.lease_ms) / 3,
            ));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! { biased;
                    _ = beat_stop.cancelled() => return Ok::<(), Error>(()),
                    _ = interval.tick() => {},
                }
                heartbeat_inner
                    .jobs
                    .heartbeat(&heartbeat_claim, heartbeat_inner.config.lease_ms)
                    .await?;
            }
        });
        let mut beat_done = async move { beat_task.await? }.boxed().shared();
        let mut interrupted: Option<Error> = None;
        let result = loop {
            tokio::select! { biased;
                _ = self.stop.cancelled(), if interrupted.is_none() => { interrupted = Some(Error::Cancelled); },
                _ = stop.cancelled(), if interrupted.is_none() => { interrupted = Some(Error::Cancelled); },
                result = &mut beat_done, if interrupted.is_none() => {
                    interrupted = Some(result.err().unwrap_or(Error::Cancelled));
                },
                result = &mut work => break result,
            }
            if interrupted.is_some() {
                attempt.cancel();
                disk_stop.cancel();
                writer_stop.cancel();
                heartbeat_stop.cancel();
            }
        };
        // Once cancellation begins, keep polling work through RPC cleanup and
        // all disk/SQL joins. Never drop a transaction or import future here.
        heartbeat_stop.cancel();
        if let Err(error) = beat_done.await
            && interrupted.is_none()
        {
            interrupted = Some(error);
        }
        let error = match (result, interrupted) {
            (Ok(()), None) => match self.jobs.complete(claim).await {
                Ok(snapshot) => return Ok(snapshot),
                Err(error) => error.into(),
            },
            (Err(error), _) if !error.interrupted() => error,
            (_, Some(error)) => error,
            (Err(error), None) => error,
        };
        let persisted = if error.interrupted() {
            self.jobs.pause(claim).await
        } else {
            self.jobs.fail(claim, error.failure()).await
        };
        match persisted {
            Ok(_) | Err(JobError::LeaseLost) => Err(error),
            Err(cleanup) => Err(Error::combine(error, cleanup.into())),
        }
    }
}
