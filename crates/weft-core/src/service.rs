//! A bounded actor owns the single database and serializes domain storage operations.
use crate::stats::Stats;
use connectrpc::ConnectError;
use futures::StreamExt;
use std::sync::{Arc, Mutex, atomic::Ordering};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{self as rt, CancellationToken, TaskHandle};
use weft_storage::{Store, StoreError};

/// Storage futures run inside the owning actor; browser SQLite stays in its local realm.
#[cfg(not(target_arch = "wasm32"))]
pub type StorageFuture<'a, T> = futures::future::BoxFuture<'a, T>;
#[cfg(target_arch = "wasm32")]
pub type StorageFuture<'a, T> = futures::future::LocalBoxFuture<'a, T>;

type StorageOperation = Box<dyn for<'a> FnOnce(&'a Store) -> StorageFuture<'a, bool> + Send>;
pub(crate) enum Operation {
    Document(crate::documents::Command),
    Pairing(crate::document_sync::Command),
    Storage(StorageOperation),
}

pub struct Owner {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) job_store: crate::jobs::JobStore<'static>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) job_runtime: tokio::sync::Mutex<Option<crate::jobs::JobRuntime>>,
    pub(crate) tx: mpsc::Sender<Operation>,
    pub(crate) change_version: watch::Receiver<u64>,
    changes: watch::Receiver<Result<(), ConnectError>>,
    identity: String,
    pub(crate) document_peers: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<crate::document_sync::PeerSession>>,
    >,
    done: watch::Receiver<Option<Result<(), ConnectError>>>,
    pub(crate) stop: CancellationToken,
    task: Mutex<Option<TaskHandle<()>>>,
    pub stats: Arc<Stats>,
}
impl Owner {
    pub fn lifetime(&self) -> CancellationToken {
        self.stop.clone()
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    /// Changes are wakeups, not durable acknowledgements; errors and reconnection remain observable.
    pub fn changes(&self) -> watch::Receiver<Result<(), ConnectError>> {
        self.changes.clone()
    }
    pub async fn migrate(database_url: &str) -> Result<(), ConnectError> {
        Store::migrate(database_url).await.map_err(storage_error)
    }
    pub async fn open(database_url: &str) -> Result<Arc<Self>, ConnectError> {
        let store = Store::open(database_url).await.map_err(storage_error)?;
        #[cfg(not(target_arch = "wasm32"))]
        let job_store = store.jobs();
        let changes = store.changes().await.map_err(storage_error)?;
        let identity = store.identity().await.map_err(storage_error)?;
        let (tx, mut rx) = mpsc::channel(16);
        let (changed, change_version) = watch::channel(0u64);
        let (events, notifications) = watch::channel(Ok(()));
        let (completed, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let task = rt::spawn(async move {
            // Retain the listener future across actor requests, including LISTEN reconnection.
            let mut changes =
                Box::pin(futures::stream::unfold(changes, |mut changes| async move {
                    let result = changes.changed().await.map_err(storage_error);
                    Some((result, changes))
                }));
            loop {
                let operation = tokio::select! { biased;
                    _ = cancellation.cancelled() => break,
                    Some(event) = changes.next() => {
                        let _previous = events.send_replace(event);
                        changed.send_modify(|n| *n = n.wrapping_add(1));
                        continue;
                    },
                    operation = rx.recv() => match operation { Some(v) => v, None => break },
                };
                let mutated = match operation {
                    Operation::Document(command) => {
                        crate::documents::execute(&store, command).await
                    }
                    Operation::Pairing(command) => {
                        crate::document_sync::execute(&store, command).await;
                        false
                    }
                    Operation::Storage(operation) => operation(&store).await,
                };
                if mutated {
                    let _previous = events.send_replace(Ok(()));
                    changed.send_modify(|n| *n = n.wrapping_add(1));
                }
            }
            drop(changes);
            completed.send_replace(Some(store.close().await.map_err(storage_error)));
        });
        let owner = Arc::new(Self {
            #[cfg(not(target_arch = "wasm32"))]
            job_store,
            #[cfg(not(target_arch = "wasm32"))]
            job_runtime: Default::default(),
            tx,
            change_version,
            changes: notifications,
            identity,
            document_peers: Default::default(),
            done,
            stop,
            task: Mutex::new(Some(task)),
            stats: Arc::new(Stats::default()),
        });
        if let Err(error) = owner.restore_document_peers().await {
            let _ = owner.close().await;
            return Err(error);
        }
        Ok(owner)
    }
    /// Execute within the database actor; cancellation skips queued work but never interrupts a started operation.
    pub async fn storage<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, Result<T, ConnectError>> + Send + 'static,
    {
        self.storage_inner(operation, false).await
    }
    /// As storage, publishing a local change wakeup after a successful mutation.
    pub async fn storage_write<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, Result<T, ConnectError>> + Send + 'static,
    {
        self.storage_inner(operation, true).await
    }
    async fn storage_inner<T, F>(&self, operation: F, write: bool) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, Result<T, ConnectError>> + Send + 'static,
    {
        self.ensure_open()?;
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Operation::Storage(Box::new(move |store| {
                Box::pin(async move {
                    if reply.is_closed() {
                        return false;
                    }
                    let result = operation(store).await;
                    let changed = write && result.is_ok();
                    let _ = reply.send(result);
                    changed
                })
            })))
            .await
            .map_err(|_| closed())?;
        receive.await.map_err(|_| closed())?
    }
    pub(crate) fn ensure_open(&self) -> Result<(), ConnectError> {
        if self.stop.is_cancelled() || self.stats.closed.load(Ordering::Relaxed) {
            Err(closed())
        } else {
            Ok(())
        }
    }
    pub async fn close(&self) -> Result<(), ConnectError> {
        self.stats.closed.store(true, Ordering::Relaxed);
        #[cfg(not(target_arch = "wasm32"))]
        let worker_error = self.close_job_workers().await.err();
        self.stop.cancel();
        self.close_document_peers().await;
        let mut done = self.done.clone();
        let result = loop {
            if let Some(result) = done.borrow().clone() {
                break result;
            }
            done.changed().await.map_err(|_| closed())?;
        };
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            let _ = task.wait().await;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(error) = worker_error {
            return Err(error);
        }
        result
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
fn closed() -> ConnectError {
    ConnectError::failed_precondition("owner is closed")
}
pub fn storage_error(error: StoreError) -> ConnectError {
    let message = error.to_string();
    match error {
        StoreError::InvalidDatabase => ConnectError::invalid_argument(message),
        StoreError::Schema => ConnectError::failed_precondition(message),
        StoreError::Database | StoreError::BrowserStorage => ConnectError::unavailable(message),
    }
}
#[cfg(test)]
mod tests;
