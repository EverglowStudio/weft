//! Multi-observer completion of eagerly started work. Cancellation requests
//! stop admission; the worker publishes completion only after its resources drain.
use crate::{CancellationToken, ConnectError};
use tokio::sync::watch;
use uniffi_core::async_runtime::{SendOutsideWasm, SyncOutsideWasm, TaskError};

#[derive(Clone)]
pub struct Owned<T> {
    stop: CancellationToken,
    done: watch::Receiver<Option<T>>,
    lost: fn() -> T,
}

/// The producer of one completion. Dropping it without publishing wakes all
/// waiters with the task's loss result.
pub struct Completion<T>(watch::Sender<Option<T>>);

impl<T> Completion<T> {
    pub fn finish(self, value: T) {
        self.0.send_replace(Some(value));
    }
}

impl<T: Clone + SendOutsideWasm + SyncOutsideWasm + 'static> Owned<T> {
    /// Bind observers to an operation admitted by an existing task tracker.
    pub fn channel(stop: CancellationToken, lost: fn() -> T) -> (Completion<T>, Self) {
        let (publish, done) = watch::channel(None);
        (Completion(publish), Self { stop, done, lost })
    }

    pub fn spawn(
        stop: CancellationToken,
        work: impl Future<Output = T> + SendOutsideWasm + 'static,
        lost: fn() -> T,
    ) -> Self {
        let (publish, owned) = Self::channel(stop, lost);
        crate::spawn(async move {
            publish.finish(work.await);
        });
        owned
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
        let stopped = self.done.has_changed().is_err();
        self.done
            .borrow()
            .clone()
            .or_else(|| stopped.then(self.lost))
    }

    pub async fn wait(&self) -> T {
        let mut done = self.done.clone();
        loop {
            if let Some(value) = done.borrow_and_update().clone() {
                return value;
            }
            if done.changed().await.is_err() {
                return (self.lost)();
            }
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

impl<T> Outcome<T, ConnectError> {
    pub fn connect_result(self) -> Result<T, ConnectError> {
        self.into_result(|business, cleanup| {
            business
                .clone()
                .with_source(TaskFailures { business, cleanup })
        })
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
                let business = crate::spawn(work)
                    .wait()
                    .await
                    .map_err(failed)
                    .and_then(|value| value);
                let cleanup = crate::spawn(cleanup)
                    .wait()
                    .await
                    .map_err(failed)
                    .and_then(|value| value);
                Outcome { business, cleanup }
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
    async fn shutdown_drains_and_retains_both_failures_for_every_observer() {
        let stop = CancellationToken::new();
        let worker = stop.clone();
        let (entered, in_cleanup) = oneshot::channel();
        let (release, drain) = oneshot::channel();
        let task = Owned::with_cleanup(
            stop,
            async move {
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
    }
}
