//! Multi-observer completion of eagerly started work. Cancellation requests
//! stop admission; the worker publishes completion only after its resources drain.
use crate::{CancellationToken, ConnectError};
use futures::{FutureExt, channel::oneshot, future::Shared};
use rust_runtime::{
    CleanupFailure, SendOutsideWasm, SharedTask, SyncOutsideWasm, TaskError, TaskOutcome,
    current_context,
};
use std::sync::{Arc, OnceLock};

#[derive(Clone)]
enum Observation<T> {
    Tracked(Shared<oneshot::Receiver<T>>),
    Worker(SharedTask<T>),
}

#[derive(Clone)]
pub struct Owned<T> {
    stop: CancellationToken,
    done: Observation<T>,
    lost: fn() -> T,
    loss: Arc<OnceLock<T>>,
}

/// The producer of one completion. Dropping it without publishing wakes all
/// waiters with the task's loss result.
pub struct Completion<T>(oneshot::Sender<T>);

impl<T> Completion<T> {
    pub fn finish(self, value: T) {
        let _ = self.0.send(value);
    }
}

impl<T: Clone + SendOutsideWasm + SyncOutsideWasm + 'static> Owned<T> {
    /// Bind observers to an operation admitted by an existing task tracker.
    pub fn channel(stop: CancellationToken, lost: fn() -> T) -> (Completion<T>, Self) {
        let (publish, done) = oneshot::channel();
        (
            Completion(publish),
            Self {
                stop,
                done: Observation::Tracked(done.shared()),
                lost,
                loss: Arc::new(OnceLock::new()),
            },
        )
    }

    /// The worker observes the supplied stop token at its own shutdown boundary.
    /// Completion includes the runtime cleanup registered by the worker.
    pub fn spawn(
        stop: CancellationToken,
        work: impl Future<Output = T> + SendOutsideWasm + 'static,
        lost: fn() -> T,
    ) -> Self {
        Self {
            stop,
            done: Observation::Worker(crate::spawn(work).shared()),
            lost,
            loss: Arc::new(OnceLock::new()),
        }
    }

    /// Observe work whose operation already owns its cancellation mechanism.
    pub fn observe(
        work: impl Future<Output = T> + SendOutsideWasm + 'static,
        lost: fn() -> T,
    ) -> Self {
        Self::spawn(CancellationToken::new(), work, lost)
    }

    pub fn shutdown(&self) {
        self.stop.cancel();
    }

    pub async fn close(&self) -> T {
        self.shutdown();
        self.wait().await
    }

    pub fn completed(&self) -> Option<T> {
        self.wait().now_or_never()
    }

    /// Project a task or cleanup panic to the same retained loss for all
    /// observers. Use `wait_outcome` for the committed value and release report.
    pub async fn wait(&self) -> T {
        let outcome = self.wait_outcome().await;
        if let Ok(value) = outcome.business
            && !matches!(outcome.cleanup, Err(CleanupFailure::Panicked))
        {
            return value;
        }
        self.loss.get_or_init(self.lost).clone()
    }

    /// Observe both phases before domain loss projection. An external tracker
    /// confirms its own drain by publishing through `Completion::finish`.
    pub async fn wait_outcome(&self) -> TaskOutcome<T> {
        match &self.done {
            Observation::Worker(worker) => worker.wait().await,
            Observation::Tracked(done) => match done.clone().await {
                Ok(value) => TaskOutcome {
                    business: Ok(value),
                    cleanup: Ok(()),
                },
                Err(_) => TaskOutcome {
                    business: Err(TaskError::ExecutorStopped),
                    cleanup: Err(CleanupFailure::ExecutorStopped),
                },
            },
        }
    }
}

impl<T: Clone + SendOutsideWasm + SyncOutsideWasm + 'static> std::future::IntoFuture for Owned<T> {
    type Output = T;
    #[cfg(not(target_arch = "wasm32"))]
    type IntoFuture = futures::future::BoxFuture<'static, T>;
    #[cfg(target_arch = "wasm32")]
    type IntoFuture = futures::future::LocalBoxFuture<'static, T>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move { self.wait().await })
    }
}

/// Both phases are retained independently. A domain boundary can project them
/// into a single error without discarding the second cause.
#[derive(Clone, Debug)]
pub struct Outcome<T, E> {
    pub business: Result<T, E>,
    pub cleanup: Result<(), E>,
}

impl<T, E> Outcome<T, E> {
    pub fn into_result(self, both: impl FnOnce(E, E) -> E) -> Result<T, E> {
        match (self.business, self.cleanup) {
            (value, Ok(())) => value,
            (Ok(_), Err(error)) => Err(error),
            (Err(business), Err(cleanup)) => Err(both(business, cleanup)),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("operation and cleanup failed")]
pub struct TaskFailures {
    #[source]
    pub business: ConnectError,
    pub cleanup: ConnectError,
}

impl TaskFailures {
    pub fn combine(business: ConnectError, cleanup: ConnectError) -> ConnectError {
        business.clone().with_source(Self { business, cleanup })
    }
}

impl<T> Outcome<T, ConnectError> {
    pub fn connect_result(self) -> Result<T, ConnectError> {
        self.into_result(TaskFailures::combine)
    }
}

impl<T, E> Owned<Outcome<T, E>>
where
    T: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
    E: Clone + SendOutsideWasm + SyncOutsideWasm + 'static,
{
    /// Drive cleanup even when work panics. A cooperative stop cannot abort an
    /// in-flight business operation or its cleanup.
    pub fn with_cleanup(
        stop: CancellationToken,
        work: impl Future<Output = Result<T, E>> + SendOutsideWasm + 'static,
        cleanup: impl Future<Output = Result<(), E>> + SendOutsideWasm + 'static,
        failed: fn(TaskError) -> E,
        lost: fn() -> Outcome<T, E>,
    ) -> Self {
        Self::spawn(
            stop,
            async move {
                let work = crate::spawn(work).wait_outcome().await;
                let release = crate::spawn(cleanup).wait_outcome().await;
                // A child can report a failed runtime release independently of
                // either domain result. Both children have already drained.
                if let Err(error) = work.cleanup.and(release.cleanup) {
                    current_context()
                        .expect("owned coordinator has a call context")
                        .defer_cleanup_result(std::future::ready(Err(error)))
                        .expect("coordinator is still running");
                }
                Outcome {
                    business: work.business.map_err(failed).flatten(),
                    cleanup: release.business.map_err(failed).flatten(),
                }
            },
            lost,
        )
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn tracked_finish_and_producer_loss_survive_dropped_observers() {
        let stop = CancellationToken::new();
        let (publish, task) = Owned::channel(stop.clone(), uuid::Uuid::now_v7);
        let mut wait = Box::pin(task.wait());
        assert!(futures::poll!(&mut wait).is_pending());
        drop(wait);
        assert!(!stop.is_cancelled());
        let value = uuid::Uuid::now_v7();
        publish.finish(value);
        assert_eq!(task.completed(), Some(value));
        assert_eq!(task.clone().await, value);
        assert_eq!(task.close().await, value);
        assert!(stop.is_cancelled());

        let (publish, task) = Owned::channel(CancellationToken::new(), uuid::Uuid::now_v7);
        let other = task.clone();
        drop(publish);
        let loss = task.completed().unwrap();
        assert_eq!(other.wait().await, loss);
        assert_eq!(task.close().await, loss);
    }

    #[test]
    fn executor_shutdown_is_observable_before_the_first_wait() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let task =
            runtime.block_on(async { Owned::observe(std::future::pending(), uuid::Uuid::now_v7) });
        drop(runtime);
        let loss = task.completed().unwrap();
        let outcome = futures::executor::block_on(task.wait_outcome());
        assert_eq!(outcome.business, Err(TaskError::ExecutorStopped));
        assert!(matches!(
            outcome.cleanup,
            Err(CleanupFailure::ExecutorStopped)
        ));
        assert_eq!(futures::executor::block_on(task.close()), loss);
    }

    #[tokio::test]
    async fn close_waits_for_registered_runtime_cleanup() {
        let stop = CancellationToken::new();
        let worker_stop = stop.clone();
        let (entered, waiting) = oneshot::channel();
        let (release, proceed) = oneshot::channel();
        let task = Owned::spawn(
            stop,
            async move {
                rust_runtime::current_context()
                    .unwrap()
                    .defer_cleanup(async move {
                        entered.send(()).unwrap();
                        proceed.await.unwrap();
                    })
                    .unwrap();
                worker_stop.cancelled().await;
                42
            },
            || 0,
        );
        let mut closing = Box::pin(task.close());
        assert!(futures::poll!(&mut closing).is_pending());
        waiting.await.unwrap();
        assert!(task.completed().is_none());
        assert!(futures::poll!(&mut closing).is_pending());
        drop(closing);
        let other = task.clone();
        let mut observing = Box::pin(other.wait());
        assert!(futures::poll!(&mut observing).is_pending());
        release.send(()).unwrap();
        assert_eq!(observing.await, 42);
        assert_eq!(task.close().await, 42);
    }

    #[tokio::test]
    async fn a_registered_cleanup_panic_publishes_one_loss_to_every_observer() {
        let task = Owned::observe(
            async {
                rust_runtime::current_context()
                    .unwrap()
                    .defer_cleanup(async {
                        panic!("registered cleanup failed");
                    })
                    .unwrap();
                None
            },
            || Some(uuid::Uuid::now_v7()),
        );
        let (a, b) = tokio::join!(task.wait(), task.close());
        assert!(a.is_some());
        assert_eq!(a, b);
        assert_eq!(task.completed(), Some(a));
        let outcome = task.wait_outcome().await;
        assert_eq!(outcome.business, Ok(None));
        assert!(matches!(outcome.cleanup, Err(CleanupFailure::Panicked)));
    }

    #[tokio::test]
    async fn shutdown_drains_and_retains_both_failures_for_every_observer() {
        let stop = CancellationToken::new();
        let worker = stop.clone();
        let (entered, in_cleanup) = oneshot::channel();
        let (release, drain) = oneshot::channel();
        let (ack, confirmation) = oneshot::channel::<()>();
        let task = Owned::with_cleanup(
            stop,
            async move {
                current_context()
                    .unwrap()
                    .defer_cleanup_result(confirmation)
                    .unwrap();
                worker.cancelled().await;
                Err::<(), _>("business")
            },
            async move {
                entered.send(()).unwrap();
                drain.await.unwrap();
                Err("cleanup")
            },
            |_| "task lost",
            || Outcome {
                business: Err("worker lost"),
                cleanup: Err("cleanup lost"),
            },
        );
        task.shutdown();
        drop(ack);
        in_cleanup.await.unwrap();
        assert!(task.completed().is_none());
        assert!(futures::poll!(Box::pin(task.wait())).is_pending());
        release.send(()).unwrap();
        for outcome in [
            task.wait().await,
            task.close().await,
            task.completed().unwrap(),
        ] {
            assert_eq!(
                (outcome.business, outcome.cleanup),
                (Err("business"), Err("cleanup"))
            );
        }
        let Err(CleanupFailure::Reported(child)) = task.wait_outcome().await.cleanup else {
            panic!("missing child cleanup failure");
        };
        assert!(child.source().unwrap().is::<oneshot::error::RecvError>());
    }
}
