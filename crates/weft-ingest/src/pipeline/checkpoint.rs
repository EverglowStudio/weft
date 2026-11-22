use crate::{Error, Result};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};
use weft_storage::{
    items::ItemFile,
    jobs::{JobClaim, JobStore, TargetSnapshot, TransferCheckpoint},
};

const INTERVAL: Duration = Duration::from_secs(2);
const MAX_LAG: usize = 64 * 1024 * 1024;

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
        reply: oneshot::Sender<Result<(TargetSnapshot, bool)>>,
    },
    Flush(Option<oneshot::Sender<Result<()>>>),
}

/// One SQL flusher and one outstanding byte budget for every target in the job.
/// Credits return after commit, even when several streams fill the budget together.
pub(super) struct Checkpoints {
    tx: mpsc::Sender<Event>,
    budget: Arc<Semaphore>,
}

impl Checkpoints {
    pub fn start(
        jobs: JobStore,
        claim: JobClaim,
        lease_ms: u32,
        renewed: watch::Sender<Instant>,
    ) -> (Self, JoinHandle<Result<()>>) {
        let (tx, rx) = mpsc::channel(super::TARGET_CONCURRENCY);
        let budget = Arc::new(Semaphore::new(MAX_LAG));
        let worker_budget = budget.clone();
        let worker = tokio::spawn(async move {
            let result = run(jobs, claim, rx, lease_ms, renewed).await;
            worker_budget.close();
            result
        });
        (Self { tx, budget }, worker)
    }

    pub async fn reserve(&self, bytes: usize) -> Result<OwnedSemaphorePermit> {
        let bytes = u32::try_from(bytes).map_err(|_| Error::Capacity)?;
        match self.budget.clone().try_acquire_many_owned(bytes) {
            Ok(credit) => Ok(credit),
            Err(TryAcquireError::Closed) => Err(Error::Invalid("progress flusher ended")),
            Err(TryAcquireError::NoPermits) => {
                self.send(Event::Flush(None)).await?;
                self.budget
                    .clone()
                    .acquire_many_owned(bytes)
                    .await
                    .map_err(|_| Error::Invalid("progress flusher ended"))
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
        receive
            .await
            .map_err(|_| Error::Invalid("progress flusher ended"))?
    }

    pub async fn flush(&self) -> Result<()> {
        let (reply, receive) = oneshot::channel();
        self.send(Event::Flush(Some(reply))).await?;
        receive
            .await
            .map_err(|_| Error::Invalid("progress flusher ended"))?
    }

    async fn send(&self, event: Event) -> Result<()> {
        self.tx
            .send(event)
            .await
            .map_err(|_| Error::Invalid("progress flusher ended"))
    }
}

async fn run(
    jobs: JobStore,
    claim: JobClaim,
    mut rx: mpsc::Receiver<Event>,
    lease_ms: u32,
    renewed: watch::Sender<Instant>,
) -> Result<()> {
    let mut interval = tokio::time::interval_at(Instant::now() + INTERVAL, INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut pending = BTreeMap::new();
    let mut credits: Option<OwnedSemaphorePermit> = None;
    loop {
        let event = tokio::select! {
            biased;
            _ = interval.tick() => Some(Event::Flush(None)),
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
                // Every completed transfer window is a durable boundary.
                if held < MAX_LAG && !end.is_multiple_of(MAX_LAG as u64) {
                    continue;
                }
                Event::Flush(None)
            }
            Some(event) => event,
            None => Event::Flush(None),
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
        match event {
            Event::Prepare {
                target,
                file,
                reply,
            } => {
                let prepared =
                    super::sql(jobs.prepare_with_progress(&claim, &target, file, &batch, lease_ms))
                        .await;
                if let Err(error) = prepared {
                    // Preparation rolled back. Retain received progress on errors just as at a
                    // failed provider EOF, while the current attempt is still authorized.
                    let flush = if batch.is_empty() {
                        Ok(())
                    } else {
                        super::sql(jobs.progress_batch(&claim, &batch, Some(lease_ms))).await
                    };
                    let error = super::with_cleanup(error.into(), flush.err().map(Error::from));
                    let _ = reply.send(Err(error.clone()));
                    return Err(error);
                }
                let _ = reply.send(prepared.map_err(Error::from));
            }
            Event::Flush(reply) => {
                let result = if batch.is_empty() {
                    Ok(())
                } else {
                    super::sql(jobs.progress_batch(&claim, &batch, Some(lease_ms)))
                        .await
                        .map_err(Error::from)
                };
                if let Some(reply) = reply {
                    let _ = reply.send(result.clone());
                }
                result?;
            }
            Event::Received { .. } => unreachable!(),
        }
        if !batch.is_empty() {
            renewed.send_replace(started);
        }
        drop(credits.take());
        if closed {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::join_all;
    use weft_storage::{
        Store,
        items::ItemSpaceKey,
        jobs::{JobKey, SourceTarget, SubmitJob},
    };

    async fn measure_eight_jobs(url: &str) {
        const JOBS: usize = 8;
        const FRAMES: usize = 128;
        const BYTES: usize = 4096;
        let store = Store::open(url).await.unwrap();
        let jobs = JobStore::new(&store);
        let node = store.identity().await.unwrap();
        let mut prepared = Vec::new();
        for _ in 0..JOBS {
            let id = uuid::Uuid::now_v7().to_string();
            let request = SubmitJob {
                key: JobKey {
                    namespace: "flush-contract".into(),
                    command_id: id.clone(),
                },
                publication_scope: id.clone(),
                target_node: node.clone(),
                plugin_id: "fixture".into(),
                artifact: "fixture".into(),
                space: ItemSpaceKey {
                    app_id: "fixture".into(),
                    workspace_id: id,
                },
                parent_item_id: None,
                source: "file".into(),
                expected_root: None,
                name: "file".into(),
                max_file_bytes: (FRAMES * BYTES) as u64,
            };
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
                async move {
                    let (checkpoints, worker) = Checkpoints::start(
                        jobs.clone(),
                        claim.clone(),
                        60_000,
                        watch::channel(Instant::now()).0,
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

    #[cfg(feature = "postgres")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires an isolated PostgreSQL database"]
    async fn postgres_coalesces_eight_jobs() {
        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        Store::migrate(&url).await.unwrap();
        measure_eight_jobs(&url).await;
    }
}
