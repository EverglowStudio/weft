use crate::{Error, QUEUE_CAPACITY, Result, Task};
use futures::{FutureExt, future::BoxFuture};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};
use weft_core::task::Owned;

type Work = Box<dyn FnOnce() -> BoxFuture<'static, Result<()>> + Send>;

/// The owner can acknowledge a logical rejection after callback reply cleanup
/// or before a generation request issues any syscall. The generic queue never
/// classifies catalog errors as recoverable.
pub(crate) struct Completion<T> {
    pub logical: Result<T>,
    pub fatal: Result<()>,
}

impl<T> Completion<T> {
    pub(crate) fn ordinary(logical: Result<T>) -> Self {
        let fatal = logical.as_ref().map(|_| ()).map_err(Clone::clone);
        Self { logical, fatal }
    }
}

struct Inner {
    admission: Mutex<Option<mpsc::Sender<Work>>>,
    done: Owned<Result<()>>,
}

/// Syscalls and callbacks use separate queues: a syscall can synchronously wait
/// for its FSKit callback, so that callback must never wait behind the syscall.
#[derive(Clone)]
pub(crate) struct Queue(Arc<Inner>);

impl Queue {
    pub(crate) fn new() -> Self {
        let (send, receive) = mpsc::channel(QUEUE_CAPACITY);
        let worker = tokio::spawn(run(receive));
        let done = Owned::observe(async move { worker.await? }, || Err(Error::Closed));
        Self(Arc::new(Inner {
            admission: Mutex::new(Some(send)),
            done,
        }))
    }

    #[cfg(test)]
    pub(crate) fn submit<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: FnOnce() -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.submit_owned(move || async move { Completion::ordinary(work().await) }.boxed())
    }

    pub(crate) fn submit_owned<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: FnOnce() -> BoxFuture<'static, Completion<T>> + Send + 'static,
    {
        let (reply, receive) = oneshot::channel();
        let work: Work = Box::new(move || {
            async move {
                // Own the entire future regardless of the observer's lifetime.
                // Join also turns a task panic into a retained close failure.
                let result = match tokio::spawn(async move { work().await }).await {
                    Ok(result) => result,
                    Err(error) => Completion::ordinary(Err(Error::from(error))),
                };
                let _ = reply.send(result.logical);
                result.fatal
            }
            .boxed()
        });
        // Only nonblocking admission is serialized with close. No SQL, syscall,
        // callback, user future, or await runs under this mutex.
        let admission = self.0.admission.lock().unwrap_or_else(|p| p.into_inner());
        admission
            .as_ref()
            .ok_or(Error::Closed)?
            .try_send(work)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Capacity,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })?;
        Ok(Task { receive })
    }

    pub(crate) fn begin_close(&self) {
        self.0
            .admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
    }

    /// Drop the only sender, then join every admitted operation. A lost observer
    /// is not cancellation and a timeout is not evidence that work has drained.
    pub(crate) async fn close(&self) -> Result<()> {
        self.begin_close();
        self.0.done.clone().await
    }
}

async fn run(mut receive: mpsc::Receiver<Work>) -> Result<()> {
    let mut failure = None;
    while let Some(work) = receive.recv().await {
        if let Err(error) = work().await {
            failure.get_or_insert(error);
        }
    }
    failure.map_or(Ok(()), Err)
}

#[cfg(test)]
#[path = "queue_tests.rs"]
mod tests;
