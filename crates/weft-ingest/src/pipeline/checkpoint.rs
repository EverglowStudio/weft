#[cfg(test)]
use crate::fixture_store;
use crate::jobs::{
    JobCheckpoints, JobClaim, JobResult, JobStore, TargetSnapshot, TransferCheckpoint,
};
use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, Interval, MissedTickBehavior},
};
use weft_storage::items::ItemFile;

const INTERVAL: Duration = Duration::from_secs(2);
const GROUP_WINDOW: Duration = Duration::from_millis(2);
const MAX_LAG: usize = 64 * 1024 * 1024;

struct ProgressWrite {
    claim: Arc<JobClaim>,
    updates: Vec<TransferCheckpoint>,
    lease_ms: u32,
    reply: oneshot::Sender<JobResult<()>>,
}

impl ProgressWrite {
    async fn commit(self, jobs: &JobStore) {
        let result = jobs
            .progress_batch(&self.claim, &self.updates, Some(self.lease_ms))
            .await;
        let _ = self.reply.send(result);
    }
}

/// Job workers share SQL commits but own their own prepare transactions and byte credits.
#[derive(Clone)]
pub(crate) struct ProgressWrites {
    jobs: JobStore,
    opened: Instant,
    pending: Arc<Mutex<Vec<ProgressWrite>>>,
    pressure: watch::Sender<()>,
}

impl ProgressWrites {
    pub(crate) fn new(jobs: JobStore) -> Self {
        Self {
            jobs,
            opened: Instant::now(),
            pending: Default::default(),
            pressure: watch::channel(()).0,
        }
    }

    // All job timers land on the same clock boundaries, including jobs started later.
    fn interval(&self) -> Interval {
        let elapsed = self.opened.elapsed().as_secs();
        let next = (elapsed / INTERVAL.as_secs() + 1) * INTERVAL.as_secs();
        let mut interval =
            tokio::time::interval_at(self.opened + Duration::from_secs(next), INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        interval
    }

    async fn write(
        &self,
        claim: &Arc<JobClaim>,
        updates: Vec<TransferCheckpoint>,
        lease_ms: u32,
    ) -> Result<()> {
        let (reply, receive) = oneshot::channel();
        let start = {
            let mut pending = self.pending.lock().expect("pending checkpoint writes");
            let start = pending.is_empty();
            pending.push(ProgressWrite {
                claim: claim.clone(),
                updates,
                lease_ms,
                reply,
            });
            start
        };
        if start {
            let writer = self.clone();
            tokio::spawn(async move { writer.commit().await });
        }
        Ok(receive
            .await
            .map_err(|_| Error::Invalid("progress writer ended"))??)
    }

    async fn commit(self) {
        tokio::time::sleep(GROUP_WINDOW).await;
        let mut writes =
            std::mem::take(&mut *self.pending.lock().expect("pending checkpoint writes"));
        if writes.len() == 1 {
            writes.pop().expect("single write").commit(&self.jobs).await;
            return;
        }
        let batch = writes
            .iter()
            .map(|write| JobCheckpoints {
                claim: &write.claim,
                updates: &write.updates,
                renew_ms: write.lease_ms,
            })
            .collect::<Vec<_>>();
        let outcomes = match self.jobs.progress_for_jobs(&batch).await {
            Ok(outcomes) => outcomes,
            Err(error) => {
                for write in writes {
                    let _ = write.reply.send(Err(error.clone()));
                }
                return;
            }
        };
        for (write, outcome) in writes.into_iter().zip(outcomes) {
            if let Some(result) = outcome {
                let _ = write.reply.send(result);
            } else {
                // A locked or superseded row must not delay the other jobs' replies.
                let jobs = self.jobs.clone();
                tokio::spawn(async move { write.commit(&jobs).await });
            }
        }
    }
}

enum Event {
    Received {
        target: Arc<str>,
        stage: Arc<str>,
        end: u64,
        credit: OwnedSemaphorePermit,
    },
    Prepare {
        target: String,
        file: ItemFile,
        reply: oneshot::Sender<(TargetSnapshot, bool)>,
    },
    Flush(Option<oneshot::Sender<()>>),
    Pressure,
}

/// One outstanding byte budget for all targets in the job.
/// Credits return after commit, even when several streams fill the budget together.
/// A closed channel interrupts producers. The pipeline joins the worker for its SQL result.
pub(super) struct Checkpoints {
    tx: mpsc::Sender<Event>,
    budget: Arc<Semaphore>,
}

impl Checkpoints {
    pub fn start(
        writes: &ProgressWrites,
        claim: JobClaim,
        lease_ms: u32,
        renewed: watch::Sender<Instant>,
        target_concurrency: usize,
    ) -> (Self, JoinHandle<Result<()>>) {
        let (tx, rx) = mpsc::channel(target_concurrency);
        let budget = Arc::new(Semaphore::new(MAX_LAG));
        let worker_budget = budget.clone();
        let writes = writes.clone();
        let worker = tokio::spawn(async move {
            let result = run(
                writes,
                Arc::new(claim),
                rx,
                lease_ms,
                renewed,
                &worker_budget,
            )
            .await;
            worker_budget.close();
            result
        });
        (Self { tx, budget }, worker)
    }

    pub async fn reserve(&self, bytes: usize) -> Result<OwnedSemaphorePermit> {
        let bytes = u32::try_from(bytes).map_err(|_| Error::Capacity)?;
        match self.budget.clone().try_acquire_many_owned(bytes) {
            Ok(credit) => Ok(credit),
            Err(TryAcquireError::Closed) => Err(Error::Cancelled),
            Err(TryAcquireError::NoPermits) => {
                self.send(Event::Pressure).await?;
                self.budget
                    .clone()
                    .acquire_many_owned(bytes)
                    .await
                    .map_err(|_| Error::Cancelled)
            }
        }
    }

    pub async fn received(
        &self,
        target: &Arc<str>,
        stage: &Arc<str>,
        end: u64,
        credit: OwnedSemaphorePermit,
    ) -> Result<()> {
        self.send(Event::Received {
            target: target.clone(),
            stage: stage.clone(),
            end,
            credit,
        })
        .await
    }

    pub async fn prepare(&self, target: String, file: ItemFile) -> Result<(TargetSnapshot, bool)> {
        let (reply, receive) = oneshot::channel();
        self.send(Event::Prepare {
            target,
            file,
            reply,
        })
        .await?;
        receive.await.map_err(|_| Error::Cancelled)
    }

    pub async fn flush(&self) -> Result<()> {
        let (reply, receive) = oneshot::channel();
        self.send(Event::Flush(Some(reply))).await?;
        receive.await.map_err(|_| Error::Cancelled)
    }

    async fn send(&self, event: Event) -> Result<()> {
        self.tx.send(event).await.map_err(|_| Error::Cancelled)
    }
}

async fn run(
    writes: ProgressWrites,
    claim: Arc<JobClaim>,
    mut rx: mpsc::Receiver<Event>,
    lease_ms: u32,
    renewed: watch::Sender<Instant>,
    budget: &Semaphore,
) -> Result<()> {
    let mut interval = writes.interval();
    let mut pressure = writes.pressure.subscribe();
    let mut pending = BTreeMap::new();
    let mut credits: Option<OwnedSemaphorePermit> = None;
    loop {
        let event = tokio::select! {
            biased;
            _ = interval.tick() => Some(Event::Flush(None)),
            _ = pressure.changed() => Some(Event::Flush(None)),
            event = rx.recv() => event,
        };
        let closed = event.is_none();
        let event = match event {
            Some(Event::Received {
                target,
                stage,
                end,
                credit,
            }) => {
                pending.insert((target, stage), end);
                let held = match &mut credits {
                    Some(held) => {
                        held.merge(credit);
                        held.num_permits()
                    }
                    None => {
                        let held = credit.num_permits();
                        credits = Some(credit);
                        held
                    }
                };
                if held < MAX_LAG {
                    continue;
                }
                Event::Pressure
            }
            Some(event) => event,
            None => Event::Flush(None),
        };
        let event = if matches!(event, Event::Pressure) {
            if pending.is_empty() {
                continue;
            }
            // A job nearing its byte limit starts the next group write. Other jobs
            // can commit their pending bytes before reaching their own limits.
            writes.pressure.send_replace(());
            pressure.mark_unchanged();
            Event::Flush(None)
        } else {
            event
        };
        let batch = std::mem::take(&mut pending)
            .into_iter()
            .map(|((target, stage), bytes)| TransferCheckpoint {
                target: target.to_string(),
                stage: stage.to_string(),
                bytes,
            })
            .collect::<Vec<_>>();
        // Use the start of the write as a conservative database-clock bound.
        let started = Instant::now();
        let has_progress = !batch.is_empty();
        match event {
            Event::Prepare {
                target,
                file,
                reply,
            } => {
                let prepared = super::sql(
                    writes
                        .jobs
                        .prepare_with_progress(&claim, &target, file, &batch, lease_ms),
                )
                .await;
                match prepared {
                    Ok(prepared) => {
                        let _ = reply.send(prepared);
                    }
                    Err(error) => {
                        budget.close();
                        // Preparation rolled back. Retain received progress while the claim is live.
                        let flush = flush_batch(&writes, &claim, batch, lease_ms).await;
                        return Err(super::with_cleanup(error.into(), flush.err()));
                    }
                }
            }
            Event::Flush(reply) => {
                flush_batch(&writes, &claim, batch, lease_ms).await?;
                if let Some(reply) = reply {
                    let _ = reply.send(());
                }
            }
            Event::Received { .. } | Event::Pressure => unreachable!(),
        }
        if has_progress {
            renewed.send_replace(started);
        }
        drop(credits.take());
        if closed {
            return Ok(());
        }
    }
}

async fn flush_batch(
    writes: &ProgressWrites,
    claim: &Arc<JobClaim>,
    batch: Vec<TransferCheckpoint>,
    lease_ms: u32,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    super::sql(writes.write(claim, batch, lease_ms)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::{JobError, JobKey, SourceTarget, SubmitJob};
    use futures::future::join_all;
    use weft_storage::items::ItemSpaceKey;

    fn request(node: &str, max_file_bytes: u64) -> SubmitJob {
        let id = uuid::Uuid::now_v7().to_string();
        SubmitJob {
            key: JobKey {
                namespace: "flush-contract".into(),
                command_id: id.clone(),
            },
            publication_scope: id.clone(),
            target_node: node.into(),
            plugin_id: "fixture".into(),
            artifact: "fixture".into(),
            space: ItemSpaceKey {
                app_id: "fixture".into(),
                workspace_id: id,
            },
            parent_item_id: None,
            source: "file".into(),
            incremental: None,
            expected_root: None,
            name: "file".into(),
            max_file_bytes,
        }
    }

    #[tokio::test]
    async fn checkpoint_failure_interrupts_producers_and_returns_its_cause_to_the_owner() {
        let root = tempfile::tempdir().unwrap();
        let store =
            fixture_store::open(&format!("sqlite:{}", root.path().join("jobs.db").display()))
                .await
                .unwrap();
        let jobs = JobStore::new(&store);
        let node = store.identity().await.unwrap();
        let writes = ProgressWrites::new(jobs.clone());
        for withdraw in [true, false] {
            let request = request(&node, 1);
            jobs.submit(request.clone()).await.unwrap();
            let claim = jobs
                .claim(&request.key, &node, "worker", 60_000)
                .await
                .unwrap();
            if withdraw {
                jobs.cancel(&request.key).await.unwrap();
            }
            let (checkpoints, worker) = Checkpoints::start(
                &writes,
                claim,
                60_000,
                watch::channel(Instant::now()).0,
                weft_plugin_sdk::ProviderCapacity::DEFAULT.per_provider(),
            );
            let credit = checkpoints.reserve(1).await.unwrap();
            checkpoints
                .received(&Arc::from("missing"), &Arc::from("part"), 1, credit)
                .await
                .unwrap();
            assert!(matches!(checkpoints.flush().await, Err(Error::Cancelled)));
            let result = worker.await.unwrap();
            if withdraw {
                assert!(matches!(result, Err(Error::Job(JobError::LeaseLost))));
            } else {
                assert!(matches!(result, Err(Error::Job(JobError::NotFound))));
            }
            // A producer finishing its own cancellation can flush after the worker has exited.
            assert!(matches!(checkpoints.flush().await, Err(Error::Cancelled)));
            assert!(matches!(
                checkpoints.reserve(1).await,
                Err(Error::Cancelled)
            ));
        }
    }

    async fn measure_eight_jobs(url: &str) {
        const JOBS: usize = 8;
        const FRAMES: usize = 128;
        const BYTES: usize = 4096;
        let store = fixture_store::open(url).await.unwrap();
        let jobs = JobStore::new(&store);
        let writes = ProgressWrites::new(jobs.clone());
        let node = store.identity().await.unwrap();
        let mut prepared = Vec::new();
        for _ in 0..JOBS {
            let request = request(&node, (FRAMES * BYTES) as u64);
            jobs.submit(request.clone()).await.unwrap();
            let claim = jobs
                .claim(&request.key, &node, "flush-worker", 60_000)
                .await
                .unwrap();
            let target = jobs
                .record_root(
                    &claim,
                    SourceTarget {
                        id: "file".into(),
                        name: "file".into(),
                        version: "v1".into(),
                        size: Some(request.max_file_bytes),
                        public_metadata: Vec::new(),
                        directory: false,
                    },
                )
                .await
                .unwrap();
            jobs.pin_publication(&claim, &target.key).await.unwrap();
            jobs.start_staging(&claim, &target.key, "fixture.part")
                .await
                .unwrap();
            let before = jobs
                .query(&request.key)
                .await
                .unwrap()
                .into_full()
                .unwrap()
                .revision;
            prepared.push((request, claim, Arc::from(target.key), before));
        }
        let started = Instant::now();
        let work = prepared
            .into_iter()
            .map(|(request, claim, target, before)| {
                let jobs = jobs.clone();
                let writes = writes.clone();
                async move {
                    let (checkpoints, worker) = Checkpoints::start(
                        &writes,
                        claim.clone(),
                        60_000,
                        watch::channel(Instant::now()).0,
                        weft_plugin_sdk::ProviderCapacity::DEFAULT.per_provider(),
                    );
                    let stage = Arc::from("fixture.part");
                    for n in 1..=FRAMES {
                        let credit = checkpoints.reserve(BYTES).await.unwrap();
                        checkpoints
                            .received(&target, &stage, (n * BYTES) as u64, credit)
                            .await
                            .unwrap();
                    }
                    jobs.heartbeat(&claim, 60_000).await.unwrap();
                    // All credits can return only after the timed SQL commit.
                    let credit = tokio::time::timeout(
                        Duration::from_secs(10),
                        checkpoints
                            .budget
                            .clone()
                            .acquire_many_owned(MAX_LAG as u32),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    let (record, transfer) = jobs.query_with_transfer(&request.key).await.unwrap();
                    assert_eq!(transfer.bytes_done_total, (FRAMES * BYTES) as u64);
                    drop(credit);
                    drop(checkpoints);
                    worker.await.unwrap().unwrap();
                    let progress_commits = record.into_full().unwrap().revision - before;
                    assert_eq!(progress_commits, 1);
                    progress_commits
                }
            });
        let revisions: u64 = join_all(work).await.into_iter().sum();
        let duration = started.elapsed().as_secs_f64();
        assert_eq!(revisions, JOBS as u64);
        println!(
            "CHECKPOINT jobs={JOBS} frames={} progress_revisions={revisions} seconds={duration:.5}",
            JOBS * FRAMES
        );
        drop(jobs);
        store.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sqlite_coalesces_eight_jobs() {
        let directory = tempfile::tempdir().unwrap();
        measure_eight_jobs(&format!(
            "sqlite:{}",
            directory.path().join("jobs.db").display()
        ))
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn max_lag_64_mib_blocks_reserve_while_sql_is_held_then_commits_and_unblocks() {
        use weft_storage::{Store, sea_orm::ConnectionTrait};

        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", directory.path().join("jobs.db").display());
        let store = fixture_store::open(&url).await.unwrap();
        store
            .connection()
            .execute_unprepared("PRAGMA busy_timeout = 60000")
            .await
            .unwrap();
        let node = store.identity().await.unwrap();
        let jobs = JobStore::new(&store);
        let writes = ProgressWrites::new(jobs.clone());
        let request = request(&node, MAX_LAG as u64 * 4);
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &node, "lag-worker", 60_000)
            .await
            .unwrap();
        let target = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "file-0".into(),
                    name: "file-0".into(),
                    version: "v1".into(),
                    size: Some(MAX_LAG as u64 * 4),
                    directory: false,
                    public_metadata: Default::default(),
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &target.key).await.unwrap();
        jobs.start_staging(&claim, &target.key, "fixture.part")
            .await
            .unwrap();

        let blocker_store = Store::open_existing(&url).await.unwrap();
        let blocker_jobs = JobStore::new(&blocker_store);
        let observer_store = Store::open_existing(&url).await.unwrap();
        let observer_jobs = JobStore::new(&observer_store);

        let (checkpoints, worker) = Checkpoints::start(
            &writes,
            claim,
            60_000,
            watch::channel(Instant::now()).0,
            weft_plugin_sdk::ProviderCapacity::DEFAULT.per_provider(),
        );
        let target_key: Arc<str> = Arc::from(target.key);
        let stage: Arc<str> = Arc::from("fixture.part");

        // Hold SQLite's WAL write lock on a separate connection before filling MAX_LAG.
        let held = blocker_jobs.begin().await.unwrap();
        const CHUNK: usize = 256 * 1024;
        const CHUNKS_TO_CAP: usize = MAX_LAG / CHUNK;
        for n in 1..=CHUNKS_TO_CAP {
            let credit = checkpoints.reserve(CHUNK).await.unwrap();
            checkpoints
                .received(&target_key, &stage, (n * CHUNK) as u64, credit)
                .await
                .unwrap();
        }

        // The 64 MiB + 256 KiB reservation MUST block until SQLite commits the held lag.
        let mut next_reserve = Box::pin(checkpoints.reserve(CHUNK));
        assert!(
            tokio::time::timeout(Duration::from_millis(150), &mut next_reserve)
                .await
                .is_err(),
            "reserve past 64 MiB MAX_LAG must block while SQL commit is held"
        );
        let before = observer_jobs.targets(&request.key, "", 16).await.unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before[0].staged_bytes, 0);

        // Releasing the SQL lock must immediately commit 64 MiB and unblock reserve.
        held.rollback().await.unwrap();
        let next_credit = tokio::time::timeout(Duration::from_secs(5), next_reserve)
            .await
            .expect("reserve must unblock once SQL commit lands")
            .unwrap();
        let after = observer_jobs.targets(&request.key, "", 16).await.unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].staged_bytes, MAX_LAG as u64);

        drop(next_credit);
        drop(checkpoints);
        worker.await.unwrap().unwrap();
        drop(observer_jobs);
        drop(blocker_jobs);
        drop(writes);
        drop(jobs);
        observer_store.close().await.unwrap();
        blocker_store.close().await.unwrap();
        store.close().await.unwrap();
    }

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires an isolated PostgreSQL database"]
    async fn postgres_coalesces_eight_jobs() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        fixture_store::migrate(&url).await.unwrap();
        measure_eight_jobs(&url).await;
    }
}
