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
    use futures::{
        FutureExt,
        future::{BoxFuture, Shared},
    };
    use std::time::Duration;
    use tokio::sync::Mutex;
    use uniffi_core::async_runtime::CancellationToken;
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
            let tasks = signals
                .into_iter()
                .map(|signal| {
                    let worker =
                        crate::spawn(run(store.clone(), config.clone(), stop.clone(), signal));
                    let closing = stop.clone();
                    // Observe results immediately instead of waiting until close to discover that a worker has exited.
                    // run recovers from database errors; other errors or panics must make the node exit with a failure.
                    let task = crate::spawn(async move {
                        let result = worker.wait().await.unwrap_or(Err(JobError::WorkerStopped));
                        if let Err(error) = &result {
                            if !closing.is_cancelled() {
                                fail_service(error);
                            }
                        }
                        result
                    });
                    async move { task.wait().await.map_err(|_| JobError::WorkerStopped)? }
                        .boxed()
                        .shared()
                })
                .collect();
            Ok(Self {
                stop,
                tasks: Mutex::new(tasks),
            })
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

    fn fail_service(error: &JobError) -> ! {
        use std::io::Write;
        // JobError contains no database URL or SQL; a logging failure must not prevent the service from exiting.
        let _ = writeln!(
            std::io::stderr(),
            "fatal persistent job worker failure: {error}"
        );
        std::process::exit(1)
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
                Ok(Some(claim)) => (
                    "execution",
                    execute(&store, &claim, &config, &stop).await.map(|_| true),
                ),
                Ok(None) => ("claim", Ok(false)),
                Err(error) => ("claim", Err(error)),
            };
            // If lease renewal, advancement, or completion failed during execution, the old claim has been dropped by this point.
            // The commit outcome may be unknown; rescan and let database leases and fencing determine which jobs can be claimed.
            match outcome {
                Err(JobError::Database) => {
                    if backoff_ms == 100 && !stop.is_cancelled() {
                        use std::io::Write;
                        let _ = writeln!(
                            std::io::stderr(),
                            "persistent job worker database error during {phase}; retrying fresh claims with bounded backoff"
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
}
