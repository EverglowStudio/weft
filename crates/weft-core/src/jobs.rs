//! Workers owned by the node execute bounded jobs with controlled steps.
//! Job lifetimes are independent of the UI; all database operations bypass the Owner execution queue.
pub use weft_storage::jobs::{
    JobChanges, JobClaim, JobError, JobFailure, JobKey, JobResult, JobSnapshot, JobState, JobStore,
    SubmitJob,
};

#[cfg(not(target_arch = "wasm32"))]
pub use native::{JobRuntime, JobRuntimeConfig};

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use super::*;
    use crate::diagnostics::{Observation, Operation, Outcome};
    use futures::{
        FutureExt,
        future::{BoxFuture, Shared},
    };
    use std::time::Duration;
    use tokio::sync::{Mutex, watch};
    use uniffi_core::async_runtime::{CancellationToken, TaskHandle};
    use weft_storage::jobs::{validate_id, validate_lease};

    #[derive(Clone, Debug)]
    pub struct JobRuntimeConfig {
        pub target_node: String,
        pub worker_id: String,
        pub concurrency: u32,
        pub lease_ms: u32,
        pub poll_ms: u32,
    }

    impl JobRuntimeConfig {
        pub fn validate(&self) -> Result<(), JobError> {
            validate_id(&self.target_node)?;
            validate_id(&self.worker_id)?;
            validate_lease(self.lease_ms)?;
            if !(1..=16).contains(&self.concurrency) || !(10..=1000).contains(&self.poll_ms) {
                return Err(JobError::InvalidRequest);
            }
            Ok(())
        }
    }

    pub struct JobRuntime {
        stop: CancellationToken,
        failure: watch::Receiver<Option<JobError>>,
        // This mutex only guards shutdown and waiting; it does not serialize job execution.
        tasks: Mutex<Vec<Shared<BoxFuture<'static, Result<(), JobError>>>>>,
    }

    impl JobRuntime {
        pub fn start(store: JobStore<'static>, config: JobRuntimeConfig) -> Result<Self, JobError> {
            config.validate()?;
            // Establish local subscriptions for all workers before starting any worker.
            let signals = (0..config.concurrency)
                .map(|_| store.subscribe())
                .collect::<Result<Vec<_>, _>>()?;
            let stop = CancellationToken::new();
            let (failure, failed) = watch::channel(None);
            let tasks = signals
                .into_iter()
                .map(|signal| {
                    let worker =
                        crate::spawn(run(store.clone(), config.clone(), stop.clone(), signal));
                    // Notify the host immediately; it owns service shutdown and log flushing.
                    let task = crate::spawn(supervise(worker, stop.clone(), failure.clone()));
                    async move { task.wait().await.map_err(|_| JobError::WorkerStopped)? }
                        .boxed()
                        .shared()
                })
                .collect();
            Ok(Self {
                stop,
                failure: failed,
                tasks: Mutex::new(tasks),
            })
        }

        /// Subscribe to the first fatal worker failure. Normal close emits no failure.
        /// Hosts must observe this signal and close their service; this library never exits the process.
        pub fn failure(&self) -> watch::Receiver<Option<JobError>> {
            self.failure.clone()
        }

        /// Cooperatively stop and await all workers before Owner closes the shared connection pool.
        /// Allow SQL operations already in progress to finish without cancelling persistent jobs.
        pub async fn close(&self) -> Result<(), JobError> {
            self.stop.cancel();
            let tasks = self.tasks.lock().await;
            let mut error = None;
            // Preserve the shared wait state even if the caller drops the close future.
            // Subsequent close calls still await all workers and receive each worker's result.
            for task in tasks.iter() {
                let result = task.clone().await;
                if let Err(next) = result {
                    error.get_or_insert(next);
                }
            }
            match error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
    }

    impl Drop for JobRuntime {
        fn drop(&mut self) {
            self.stop.cancel();
        }
    }

    async fn supervise(
        worker: TaskHandle<Result<(), JobError>>,
        stop: CancellationToken,
        failure: watch::Sender<Option<JobError>>,
    ) -> Result<(), JobError> {
        let result = worker.wait().await.unwrap_or(Err(JobError::WorkerStopped));
        if let Err(error) = &result {
            if !stop.is_cancelled() {
                failure.send_if_modified(|first| {
                    if first.is_some() {
                        return false;
                    }
                    *first = Some(error.clone());
                    true
                });
                stop.cancel();
                // JobError variants contain only fixed categories, never database URLs or SQL.
                tracing::error!(event = "job.worker.failed", error = %error);
            }
        }
        result
    }

    async fn retry_delay(stop: &CancellationToken, delay_ms: u64) -> bool {
        tokio::select! {
            biased;
            _ = stop.cancelled() => false,
            _ = crate::sleep(Duration::from_millis(delay_ms)) => true,
        }
    }

    async fn run(
        store: JobStore<'static>,
        config: JobRuntimeConfig,
        stop: CancellationToken,
        mut signal: JobChanges,
    ) -> Result<(), JobError> {
        let mut backoff_ms = 100;
        loop {
            if stop.is_cancelled() {
                return Ok(());
            }
            // Do not cancel a database future in the middle of a transaction.
            let (phase, outcome) = match store
                .claim(&config.target_node, &config.worker_id, config.lease_ms)
                .await
            {
                Ok(Some(claim)) => {
                    let observation = Observation::begin(Operation::JobAttempt);
                    let result = execute(&store, &claim, &config, &stop).await;
                    observation.finish(if result.is_err() {
                        Outcome::Failed
                    } else if stop.is_cancelled() {
                        Outcome::Interrupted
                    } else {
                        Outcome::Succeeded
                    });
                    ("execution", result.map(|_| true))
                }
                Ok(None) => ("claim", Ok(false)),
                Err(error) => ("claim", Err(error)),
            };
            // If lease renewal, advancement, or completion failed during execution, the old claim has been dropped by this point.
            // The commit outcome may be unknown; rescan and let database leases and fencing determine which jobs can be claimed.
            match outcome {
                Err(JobError::Database) => {
                    if backoff_ms == 100 && !stop.is_cancelled() {
                        tracing::warn!(
                            event = "job.worker.retry",
                            phase,
                            retry_ms = backoff_ms,
                            error = "database"
                        );
                    }
                    if !retry_delay(&stop, backoff_ms).await {
                        return Ok(());
                    }
                    backoff_ms = (backoff_ms * 2).min(2000);
                    continue;
                }
                Err(JobError::LeaseLost) => {
                    backoff_ms = 100;
                    continue;
                }
                Err(error) => return Err(error),
                Ok(executed) => {
                    backoff_ms = 100;
                    if executed {
                        continue;
                    }
                }
            }
            // PG also requires polling because lease expiry does not emit NOTIFY.
            // Local signals coalesce commits and only indicate invalidation; they do not carry job state.
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(()),
                _ = signal.changed() => {},
                _ = crate::sleep(Duration::from_millis(u64::from(config.poll_ms))) => {},
            }
        }
    }

    async fn execute(
        store: &JobStore<'_>,
        claim: &JobClaim,
        config: &JobRuntimeConfig,
        stop: &CancellationToken,
    ) -> Result<(), JobError> {
        let mut snapshot = claim.snapshot().clone();
        loop {
            if stop.is_cancelled() {
                return Ok(());
            }
            if snapshot.state == JobState::CancelRequested
                || snapshot.completed_steps == snapshot.steps
            {
                store.complete(claim).await?;
                return Ok(());
            }
            // Controlled steps use bounded delays and do not execute arbitrary user code.
            // Recovery only repeats steps whose checkpoints have not been committed.
            let step = crate::sleep(Duration::from_millis(u64::from(snapshot.step_ms)));
            tokio::pin!(step);
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => return Ok(()),
                    _ = &mut step => break,
                    _ = crate::sleep(Duration::from_millis(u64::from(config.lease_ms / 3))) => {
                        snapshot = store.heartbeat(claim, config.lease_ms).await?;
                        if snapshot.state == JobState::CancelRequested {
                            store.complete(claim).await?;
                            return Ok(());
                        }
                    },
                }
            }
            snapshot = store.advance(claim, snapshot.completed_steps).await?;
            // Renew leases between short steps too: their cumulative duration may exceed the lease
            // without ever triggering a heartbeat within an individual step.
            if snapshot.state != JobState::CancelRequested
                && snapshot.completed_steps < snapshot.steps
            {
                snapshot = store.heartbeat(claim, config.lease_ms).await?;
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[tokio::test]
        async fn fatal_worker_notifies_host_and_stops_peers_without_exiting() {
            let stop = CancellationToken::new();
            let peer_stop = stop.clone();
            let peer = crate::spawn(async move {
                peer_stop.cancelled().await;
            });
            let (sender, mut receiver) = watch::channel(None);
            let worker = crate::spawn(async { Err(JobError::Schema) });
            let monitor = crate::spawn(supervise(worker, stop.clone(), sender));
            tokio::time::timeout(Duration::from_secs(2), receiver.changed())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(*receiver.borrow(), Some(JobError::Schema));
            assert_eq!(monitor.wait().await.unwrap(), Err(JobError::Schema));
            assert!(stop.is_cancelled());
            tokio::time::timeout(Duration::from_secs(2), peer.wait())
                .await
                .unwrap()
                .unwrap();
        }

        #[tokio::test]
        async fn worker_panic_is_a_failure_but_normal_close_is_not() {
            let (sender, receiver) = watch::channel(None);
            let worker = crate::spawn(async { panic!("worker test panic") });
            assert_eq!(
                supervise(worker, CancellationToken::new(), sender).await,
                Err(JobError::WorkerStopped)
            );
            assert_eq!(*receiver.borrow(), Some(JobError::WorkerStopped));

            let (sender, receiver) = watch::channel(None);
            let stop = CancellationToken::new();
            stop.cancel();
            assert_eq!(
                supervise(crate::spawn(async { Ok(()) }), stop, sender).await,
                Ok(())
            );
            assert_eq!(*receiver.borrow(), None);
        }
    }
}
