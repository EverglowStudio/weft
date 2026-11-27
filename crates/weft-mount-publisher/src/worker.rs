use crate::{
    Error, Result, Task,
    queue::{Completion as CallbackCompletion, Queue},
};
use futures::future::BoxFuture;
use std::sync::{Arc, Mutex};
use weft_core::task::Owned;

type Completion = Owned<Result<()>>;

struct Inner {
    syscalls: Queue,
    callbacks: Queue,
    closing: Mutex<Option<Completion>>,
}

/// Callback admission remains open while already accepted syscalls drain.
/// Otherwise close could deadlock the filesystem call it is trying to join.
#[derive(Clone)]
pub(crate) struct Worker(Arc<Inner>);

impl Worker {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Inner {
            syscalls: Queue::new(),
            callbacks: Queue::new(),
            closing: Mutex::new(None),
        }))
    }

    #[cfg(test)]
    pub(crate) fn submit<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: FnOnce() -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.0.syscalls.submit(work)
    }

    pub(crate) fn submit_owned<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: FnOnce() -> BoxFuture<'static, CallbackCompletion<T>> + Send + 'static,
    {
        self.0.syscalls.submit_owned(work)
    }

    #[cfg(test)]
    pub(crate) fn callback<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: FnOnce() -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.0.callbacks.submit(work)
    }

    pub(crate) fn callback_owned<T, F>(&self, work: F) -> Result<Task<T>>
    where
        T: Send + 'static,
        F: FnOnce() -> BoxFuture<'static, CallbackCompletion<T>> + Send + 'static,
    {
        self.0.callbacks.submit_owned(work)
    }

    pub(crate) fn begin_close(&self) {
        let mut closing = self.0.closing.lock().unwrap_or_else(|p| p.into_inner());
        if closing.is_some() {
            return;
        }
        self.0.syscalls.begin_close();
        let syscalls = self.0.syscalls.clone();
        let callbacks = self.0.callbacks.clone();
        // Start the join now: dropping an observer of close must not leave the
        // callback queue admitting work forever after the syscall queue ends.
        let task = tokio::spawn(async move {
            let calls = syscalls.close().await;
            let replies = callbacks.close().await;
            Error::combine(calls, replies)
        });
        *closing = Some(Owned::observe(async move { task.await? }, || {
            Err(Error::Closed)
        }));
    }

    pub(crate) async fn close(&self) -> Result<()> {
        self.begin_close();
        let completion = self
            .0
            .closing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .expect("begin_close installs the owned completion")
            .clone();
        completion.await
    }
}

#[cfg(test)]
#[path = "worker_tests.rs"]
mod tests;
