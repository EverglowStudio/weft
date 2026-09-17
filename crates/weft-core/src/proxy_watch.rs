//! Identical remote snapshot subscriptions within one Owner share an upstream connection; each consumer still cancels independently.
//! Share only unlimited snapshot streams without deadlines; do not merge commands or streams with termination probes.
use crate::{ConnectError, proto::weft::v1::*};
use futures::{StreamExt, stream::BoxStream};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use uniffi_core::async_runtime::{CancellationToken, TaskHandle};

type SnapshotStream<T> = BoxStream<'static, Result<T, ConnectError>>;
type Key = (String, String);
const MAX_KEYS: usize = 64;

pub(crate) struct ProxyWatches {
    pub counter: Pool<CounterSnapshot>,
    pub replica: Pool<ReplicaSnapshot>,
    pub sync: Pool<SyncStatus>,
    pub stop: CancellationToken,
}
impl ProxyWatches {
    pub fn new(stop: CancellationToken) -> Arc<Self> {
        Arc::new(Self {
            counter: Pool::new(),
            replica: Pool::new(),
            sync: Pool::new(),
            stop,
        })
    }
    pub async fn close(&self) {
        self.stop.cancel();
        self.counter.close().await;
        self.replica.close().await;
        self.sync.close().await;
    }
}

pub(crate) struct Pool<T> {
    entries: tokio::sync::Mutex<HashMap<Key, Arc<Hub<T>>>>,
}
impl<T: Clone + Send + Sync + 'static> Pool<T> {
    fn new() -> Self {
        Self {
            entries: Default::default(),
        }
    }

    pub async fn subscribe(
        &self,
        key: Key,
        owner_stop: CancellationToken,
        source: impl FnOnce() -> SnapshotStream<T>,
    ) -> Result<SnapshotStream<T>, ConnectError> {
        let mut entries = self.entries.lock().await;
        if owner_stop.is_cancelled() {
            return Err(ConnectError::failed_precondition("proxy owner is closed"));
        }
        if let Some(hub) = entries.get(&key) {
            if let Some(lease) = hub.lease() {
                return Ok(lease.stream(owner_stop));
            }
            // The last consumer has already cancelled: wait for the old Fetch reader to be released before reopening the same logical stream.
            hub.finish().await;
            entries.remove(&key);
        }
        entries.retain(|_, hub| !*hub.done.borrow());
        if entries.len() >= MAX_KEYS {
            return Err(ConnectError::resource_exhausted(
                "proxy watch key limit reached",
            ));
        }
        let (updates, latest) = watch::channel(None);
        let (completed, done) = watch::channel(false);
        let stop = CancellationToken::new();
        let hub = Arc::new(Hub {
            latest,
            done,
            stop: stop.clone(),
            readers: Mutex::new(1),
            task: Mutex::new(None),
        });
        let cancelled = owner_stop.clone();
        let mut source = source();
        let task = crate::spawn(async move {
            loop {
                let item = tokio::select! { biased;
                    _ = cancelled.cancelled() => break,
                    _ = stop.cancelled() => break,
                    item = source.next() => item,
                };
                let Some(item) = item else {
                    break;
                };
                let terminal = item.is_err();
                updates.send_replace(Some(item));
                if terminal {
                    break;
                }
            }
            // Release the network body before publishing local completion; this is not a peer cleanup ACK.
            drop(source);
            drop(updates);
            completed.send_replace(true);
        });
        *hub.task.lock().unwrap() = Some(task);
        entries.insert(key, hub.clone());
        Ok(Lease(hub).stream(owner_stop))
    }

    async fn close(&self) {
        let mut entries = self.entries.lock().await;
        for hub in entries.values() {
            hub.stop.cancel();
        }
        for hub in entries.values() {
            hub.finish().await;
        }
        entries.clear();
    }
}
struct Hub<T> {
    latest: watch::Receiver<Option<Result<T, ConnectError>>>,
    done: watch::Receiver<bool>,
    stop: CancellationToken,
    readers: Mutex<usize>,
    task: Mutex<Option<TaskHandle<()>>>,
}
impl<T> Hub<T> {
    fn lease(self: &Arc<Self>) -> Option<Lease<T>> {
        let mut readers = self.readers.lock().unwrap();
        // Use the same lock as the final Lease release to avoid reusing a producer whose cancellation has begun.
        if self.stop.is_cancelled() || *self.done.borrow() {
            return None;
        }
        *readers += 1;
        Some(Lease(self.clone()))
    }
    async fn finish(&self) {
        let mut done = self.done.clone();
        while !*done.borrow_and_update() {
            if done.changed().await.is_err() {
                break;
            }
        }
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            let _ = task.wait().await;
        }
    }
}
impl<T> Drop for Hub<T> {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
struct Lease<T>(Arc<Hub<T>>);
impl<T: Clone + Send + Sync + 'static> Lease<T> {
    fn stream(self, owner_stop: CancellationToken) -> SnapshotStream<T> {
        let mut receiver = self.0.latest.clone();
        Box::pin(async_stream::stream! {
            let _lease = self;
            loop {
                if owner_stop.is_cancelled() { break; }
                let item = receiver.borrow_and_update().clone();
                if let Some(item) = item {
                    let terminal = item.is_err();
                    yield item;
                    if terminal { break; }
                }
                tokio::select! { biased;
                    _ = owner_stop.cancelled() => break,
                    next = receiver.changed() => if next.is_err() { break; },
                }
            }
        })
    }
}
impl<T> Drop for Lease<T> {
    fn drop(&mut self) {
        let mut readers = self.0.readers.lock().unwrap();
        *readers -= 1;
        if *readers == 0 {
            self.0.stop.cancel();
        }
    }
}
