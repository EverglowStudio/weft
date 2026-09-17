//! Bounded database actor: all entry points share persistent storage; publish snapshots and replies only after a successful commit.
use crate::{proto::weft::v1::*, stats::Stats};
use connectrpc::ConnectError;
use futures::{StreamExt, stream::BoxStream};
use std::sync::{Arc, Mutex, atomic::Ordering};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{self as rt, CancellationToken, TaskHandle};
use weft_storage::{Store, StoreError};

pub const MAX_BYTES: usize = 65_536;
pub const MAX_RECEIPTS: usize = 1_024;
type Reply<T> = oneshot::Sender<Result<T, ConnectError>>;
pub(crate) enum Operation {
    Replica(crate::replica::Command),
    Document(crate::documents::Command),
    Pairing(crate::document_sync::Command),
    Query(Reply<CounterSnapshot>),
    Add(String, i64, Reply<CounterSnapshot>),
}

pub struct Owner {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) job_store: crate::jobs::JobStore<'static>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) job_runtime: tokio::sync::Mutex<Option<crate::jobs::JobRuntime>>,
    pub(crate) proxy_watches: Arc<crate::proxy_watch::ProxyWatches>,
    pub(crate) tx: mpsc::Sender<Operation>,
    pub(crate) replica_changed: watch::Receiver<u64>,
    pub(crate) syncs:
        tokio::sync::Mutex<std::collections::HashMap<String, Arc<crate::sync::PeerSession>>>,
    pub(crate) document_peers: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<crate::document_sync::PeerSession>>,
    >,
    latest: watch::Receiver<Result<CounterSnapshot, ConnectError>>,
    done: watch::Receiver<Option<Result<(), ConnectError>>>,
    pub(crate) stop: CancellationToken,
    task: Mutex<Option<TaskHandle<()>>>,
    pub stats: Arc<Stats>,
}
impl Owner {
    /// Child services close with the database Owner and do not own a separate database lifetime.
    pub fn lifetime(&self) -> CancellationToken {
        self.stop.clone()
    }

    pub async fn migrate(database_url: &str) -> Result<(), ConnectError> {
        Store::migrate(database_url).await.map_err(storage_error)
    }
    pub async fn open(database_url: &str) -> Result<Arc<Self>, ConnectError> {
        Self::open_inner(
            database_url,
            #[cfg(test)]
            tests::Hooks::default(),
        )
        .await
    }
    async fn open_inner(
        database_url: &str,
        #[cfg(test)] hooks: tests::Hooks,
    ) -> Result<Arc<Self>, ConnectError> {
        let store = Store::open(database_url).await.map_err(storage_error)?;
        #[cfg(not(target_arch = "wasm32"))]
        let job_store = store.jobs();
        let changes = store.changes().await.map_err(storage_error)?;
        let initial = store.query().await.map(convert).map_err(storage_error)?;
        let (tx, mut rx) = mpsc::channel(16);
        let (updates, latest) = watch::channel(Ok(initial));
        let (replica_updates, replica_changed) = watch::channel(0u64);
        let (completed, done) = watch::channel(None);
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let stats = Arc::new(Stats::default());
        let task = rt::spawn(async move {
            // unfold retains the current changed future, including the Ok(None) path during SQLx reconnection.
            // select drops only the next() borrow; business requests do not cancel reconnection or the recovery signal.
            let mut changes = Box::pin(futures::stream::unfold(changes, |mut changes| {
                #[cfg(test)]
                let hooks = hooks.clone();
                async move {
                    #[cfg(test)]
                    if let Some(source) = &hooks.changes {
                        let event = source.lock().await.recv().await.unwrap();
                        let _ = event.entered.send(());
                        let _ = event.resume.await;
                        return Some((Ok(()), changes));
                    }
                    let result = changes.changed().await;
                    Some((result, changes))
                }
            }));
            // Retry snapshot reads after publishing an error; the timer retains its progress across other business requests.
            let mut retry: Option<futures::future::BoxFuture<'static, ()>> = None;
            loop {
                let operation = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => break,
                    Some(changed) = changes.next() => {
                        replica_updates.send_modify(|n| *n = n.wrapping_add(1));
                        let snapshot = match changed {
                            Ok(()) => {
                                let result = read_snapshot(
                                    &store,
                                    #[cfg(test)]
                                    &hooks,
                                ).await;
                                retry = result.is_err().then(|| crate::sleep(REFRESH_RETRY));
                                result
                            }
                            Err(error) => {
                                // Wait for successful LISTEN reestablishment to trigger a refresh; do not poll the database while disconnected.
                                retry = None;
                                Err(storage_error(error))
                            }
                        };
                        publish(&updates, snapshot);
                        continue;
                    },
                    _ = async { retry.as_mut().unwrap().await }, if retry.is_some() => {
                        let result = read_snapshot(
                            &store,
                            #[cfg(test)]
                            &hooks,
                        ).await;
                        retry = result.is_err().then(|| crate::sleep(REFRESH_RETRY));
                        publish(&updates, result);
                        continue;
                    },
                    operation = rx.recv() => match operation { Some(v) => v, None => break },
                };
                match operation {
                    Operation::Document(command) => {
                        if crate::documents::execute(&store, command).await {
                            replica_updates.send_modify(|n| *n = n.wrapping_add(1));
                        }
                    }
                    Operation::Pairing(command) => {
                        crate::document_sync::execute(&store, command).await;
                    }
                    Operation::Replica(command) => {
                        if crate::replica::execute(&store, command).await {
                            replica_updates.send_modify(|n| *n = n.wrapping_add(1));
                        }
                    }
                    Operation::Query(reply) => {
                        if reply.is_closed() {
                            continue;
                        }
                        let result = read_snapshot(
                            &store,
                            #[cfg(test)]
                            &hooks,
                        )
                        .await;
                        // Restore the cache after Query publishes an error too, without relying on another notification or query.
                        retry = result.is_err().then(|| crate::sleep(REFRESH_RETRY));
                        publish(&updates, result.clone());
                        let _ = reply.send(result);
                    }
                    Operation::Add(id, delta, reply) => {
                        // Cancellation is allowed before execution; once a transaction starts, commit or roll back even if the caller leaves.
                        // If the result is uncertain, the caller can look up the receipt using the original commandId; writes are not retried automatically.
                        if reply.is_closed() {
                            continue;
                        }
                        let result = store
                            .add(id, delta, MAX_RECEIPTS)
                            .await
                            .map(convert)
                            .map_err(storage_error);
                        if let Ok(snapshot) = &result {
                            // Duplicate commands return old receipts; do not let the latest subscription regress to an older version.
                            publish(&updates, Ok(snapshot.clone()));
                        }
                        let _ = reply.send(result);
                    }
                }
            }
            // Drop the retained future and its listener connection before awaiting pool shutdown.
            drop(changes);
            let result = store.close().await.map_err(storage_error);
            completed.send_replace(Some(result));
            // Release all queued replies and snapshot senders; close the database before the OPFS handles.
        });
        let owner = Arc::new(Self {
            #[cfg(not(target_arch = "wasm32"))]
            job_store,
            #[cfg(not(target_arch = "wasm32"))]
            job_runtime: Default::default(),
            proxy_watches: crate::proxy_watch::ProxyWatches::new(stop.clone()),
            tx,
            replica_changed,
            syncs: Default::default(),
            document_peers: Default::default(),
            latest,
            done,
            stop,
            task: Mutex::new(Some(task)),
            stats,
        });
        if let Err(error) = owner.restore_document_peers().await {
            let _ = owner.close().await;
            return Err(error);
        }
        Ok(owner)
    }
    pub async fn query(&self, delay_ms: u32) -> Result<CounterSnapshot, ConnectError> {
        self.ensure_open()?;
        if delay_ms > 60_000 {
            return Err(ConnectError::invalid_argument("delay exceeds 60 seconds"));
        }
        if delay_ms != 0 {
            crate::sleep(std::time::Duration::from_millis(delay_ms.into())).await;
        }
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Operation::Query(tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())?
    }
    pub async fn add(&self, id: String, delta: i64) -> Result<CounterSnapshot, ConnectError> {
        self.ensure_open()?;
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Operation::Add(id, delta, tx))
            .await
            .map_err(|_| closed())?;
        rx.await.map_err(|_| closed())?
    }
    pub fn echo(&self, data: Vec<u8>) -> Result<Vec<u8>, ConnectError> {
        self.ensure_open()?;
        if data.len() > MAX_BYTES {
            return Err(ConnectError::resource_exhausted(
                "echo limit is 65536 bytes",
            ));
        }
        Ok(data)
    }
    pub fn watch(
        &self,
        fail_after: u32,
    ) -> BoxStream<'static, Result<CounterSnapshot, ConnectError>> {
        let receiver = self.latest.clone();
        let stop = self.stop.clone();
        let guard = self.stats.watch();
        Box::pin(futures::stream::unfold(
            (receiver, true, 0u32, stop, guard, false),
            move |(mut rx, first, count, stop, guard, ended)| async move {
                if ended {
                    return None;
                }
                if fail_after != 0 && count >= fail_after {
                    return Some((
                        Err(ConnectError::resource_exhausted(
                            "watch probe terminal error",
                        )),
                        (rx, false, count, stop, guard, true),
                    ));
                }
                if stop.is_cancelled() {
                    return None;
                }
                if !first {
                    let changed = tokio::select! { biased; _ = stop.cancelled() => return None, changed = rx.changed() => changed };
                    if changed.is_err() {
                        return None;
                    }
                }
                let value = rx.borrow_and_update().clone();
                let ended = value.is_err();
                Some((value, (rx, false, count + 1, stop, guard, ended)))
            },
        ))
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
        self.proxy_watches.close().await;
        for session in self.syncs.lock().await.values() {
            session.stop().await;
        }
        // All concurrent close calls await the same database cleanup; do not return a successful ACK early.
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

fn convert(value: weft_storage::Snapshot) -> CounterSnapshot {
    CounterSnapshot {
        owner_id: value.owner_id,
        value: value.value,
        revision: value.revision,
        ..Default::default()
    }
}
fn publish(
    updates: &watch::Sender<Result<CounterSnapshot, ConnectError>>,
    value: Result<CounterSnapshot, ConnectError>,
) {
    let advance = match (&*updates.borrow(), &value) {
        (Ok(previous), Ok(next)) => next.revision > previous.revision,
        _ => true,
    };
    if advance {
        let _ = updates.send_replace(value);
    }
}
pub(crate) fn storage_error(error: StoreError) -> ConnectError {
    let message = error.to_string();
    match error {
        StoreError::InvalidCommand
        | StoreError::Overflow
        | StoreError::InvalidDatabase
        | StoreError::InvalidWorkspace
        | StoreError::InvalidOperation
        | StoreError::InvalidReplica
        | StoreError::InvalidPage => ConnectError::invalid_argument(message),
        StoreError::Conflict | StoreError::CursorConflict => ConnectError::already_exists(message),
        StoreError::Capacity => ConnectError::resource_exhausted(message),
        StoreError::Schema => ConnectError::failed_precondition(message),
        StoreError::Database | StoreError::BrowserStorage => ConnectError::unavailable(message),
    }
}

const REFRESH_RETRY: std::time::Duration = std::time::Duration::from_millis(250);

async fn read_snapshot(
    store: &Store,
    #[cfg(test)] hooks: &tests::Hooks,
) -> Result<CounterSnapshot, ConnectError> {
    #[cfg(test)]
    {
        hooks.reads.fetch_add(1, Ordering::SeqCst);
        if hooks.fail_read.swap(false, Ordering::SeqCst) {
            return Err(storage_error(StoreError::Database));
        }
    }
    store.query().await.map(convert).map_err(storage_error)
}

#[cfg(test)]
mod tests;
