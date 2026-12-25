//! A bounded actor owns the single database and serializes domain storage operations.
use crate::stats::Stats;
use connectrpc::ConnectError;
use futures::StreamExt;
use rust_runtime::CancellationToken;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::Mutex;
use std::sync::{Arc, atomic::Ordering};
use tokio::sync::{mpsc, oneshot, watch};
use weft_storage::{Store, StoreError};

/// Storage futures run inside the owning actor; browser SQLite stays in its local realm.
#[cfg(not(target_arch = "wasm32"))]
pub type StorageFuture<'a, T> = futures::future::BoxFuture<'a, T>;
#[cfg(target_arch = "wasm32")]
pub type StorageFuture<'a, T> = futures::future::LocalBoxFuture<'a, T>;

type StorageOperation = Box<dyn for<'a> FnOnce(&'a Store) -> StorageFuture<'a, bool> + Send>;
pub(crate) enum Operation {
    Pairing(crate::pairing::Command),
    Storage(StorageOperation),
}

/// A host service that must stop admitting work and drain before storage closes.
#[cfg(not(target_arch = "wasm32"))]
pub trait OwnerCloseHook: std::any::Any + Send + Sync {
    fn begin_close(&self);
    fn close(&self) -> StorageFuture<'_, Result<(), ConnectError>>;
}

#[cfg(not(target_arch = "wasm32"))]
struct ReadLaneInner {
    semaphore: Arc<tokio::sync::Semaphore>,
    closed: std::sync::atomic::AtomicBool,
    active: std::sync::atomic::AtomicUsize,
    drained: tokio::sync::Notify,
    #[cfg(test)]
    max_permits: u32,
}

/// RAII guard for an admitted concurrent storage read. Releases the permit and
/// decrements the in-flight counter on drop, waking shutdown drain when zero.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) struct ReadLaneGuard {
    lane: Arc<ReadLaneInner>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for ReadLaneGuard {
    fn drop(&mut self) {
        self.permit.take();
        if self.lane.active.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.lane.drained.notify_waiters();
        }
    }
}

/// A bounded lane for concurrent storage reads outside the serialized actor.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub(crate) struct ReadLane(Arc<ReadLaneInner>);

#[cfg(not(target_arch = "wasm32"))]
impl ReadLane {
    fn new(max_permits: u32) -> Self {
        Self(Arc::new(ReadLaneInner {
            semaphore: Arc::new(tokio::sync::Semaphore::new(max_permits as usize)),
            closed: std::sync::atomic::AtomicBool::new(false),
            active: std::sync::atomic::AtomicUsize::new(0),
            drained: tokio::sync::Notify::new(),
            #[cfg(test)]
            max_permits,
        }))
    }

    pub(crate) async fn acquire(
        &self,
        stop: &CancellationToken,
        closed_flag: &std::sync::atomic::AtomicBool,
    ) -> Result<ReadLaneGuard, ConnectError> {
        if self.0.closed.load(Ordering::SeqCst)
            || stop.is_cancelled()
            || closed_flag.load(Ordering::Acquire)
        {
            return Err(closed());
        }
        let permit = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(closed()),
            permit = self.0.semaphore.clone().acquire_owned() => {
                permit.map_err(|_| closed())?
            }
        };
        // Register in-flight execution before re-checking `closed` (SeqCst) so
        // `begin_close`/`drain` (set `closed`, close semaphore, load `active`)
        // cannot observe `active == 0` while this read proceeds into storage.
        self.0.active.fetch_add(1, Ordering::SeqCst);
        let guard = ReadLaneGuard {
            lane: Arc::clone(&self.0),
            permit: Some(permit),
        };
        if self.0.closed.load(Ordering::SeqCst)
            || stop.is_cancelled()
            || closed_flag.load(Ordering::Acquire)
        {
            drop(guard);
            return Err(closed());
        }
        Ok(guard)
    }

    pub(crate) fn begin_close(&self) {
        self.0.closed.store(true, Ordering::SeqCst);
        self.0.semaphore.close();
    }

    pub(crate) async fn drain(&self) {
        self.begin_close();
        loop {
            let notified = self.0.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.0.active.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn max_permits(&self) -> u32 {
        self.0.max_permits
    }
}

pub struct Owner {
    pub(crate) body_activities: Arc<crate::items::BodyActivities>,
    pub(crate) body_sync_queues: Arc<crate::item_body_sync::observation::BodySyncQueues>,
    #[cfg(not(target_arch = "wasm32"))]
    managed_files: Mutex<Option<Arc<crate::managed_files::ManagedFiles>>>,
    #[cfg(not(target_arch = "wasm32"))]
    item_file_runtime: Mutex<Option<Arc<crate::item_files::ItemFileRuntime>>>,
    #[cfg(not(target_arch = "wasm32"))]
    close_hooks: Mutex<Vec<Arc<dyn OwnerCloseHook>>>,
    pub(crate) sync_extensions: watch::Sender<Vec<Arc<dyn crate::item_sync::SyncRoundExtension>>>,
    pub(crate) item_pull_pause: Arc<crate::item_sync::PullPauseRegistry>,
    pub(crate) auto_select_bodies: watch::Sender<Option<crate::items::BodySelectionPolicy>>,
    pub(crate) tx: mpsc::Sender<Operation>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) read_handle: weft_storage::ItemReadHandle,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) file_auth_reads: ReadLane,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) item_reads: ReadLane,
    pub(crate) change_version: watch::Receiver<u64>,
    changes: watch::Receiver<Result<(), ConnectError>>,
    identity: String,
    pub(crate) item_peers: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<crate::item_sync::ItemPeerSession>>,
    >,
    pub(crate) route_pairings: Vec<String>,
    pub(crate) route_in_use: std::sync::atomic::AtomicBool,
    done: crate::task::Owned<Result<(), ConnectError>>,
    pub(crate) stop: CancellationToken,
    pub stats: Arc<Stats>,
}
impl Owner {
    /// Observe this Owner's body schedulers without retaining the Owner or tasks.
    /// A retained observer remains readable after close/drop. Drained only covers
    /// body entries; externally owned RouteSessions must finish their own close.
    pub fn body_sync_queue_observer(&self) -> crate::BodySyncQueueObserver {
        self.body_sync_queues.observer()
    }

    /// Configure automatic body selection reconciliation for background body sync.
    /// Defaults to `None` (manual `item_body_select`). Setting `Some(policy)` immediately
    /// wakes active body sync loops to reconcile alive body items and deleted tombstones.
    pub fn set_auto_select_bodies(
        &self,
        policy: Option<crate::items::BodySelectionPolicy>,
    ) -> Result<(), ConnectError> {
        self.ensure_open()?;
        if let Some(ref policy) = policy {
            policy.validate()?;
        }
        let _ = self.auto_select_bodies.send_replace(policy);
        Ok(())
    }

    /// Return the active automatic body selection policy, if configured.
    pub fn auto_select_bodies(&self) -> Option<crate::items::BodySelectionPolicy> {
        self.auto_select_bodies.borrow().clone()
    }
    pub fn lifetime(&self) -> CancellationToken {
        self.stop.clone()
    }
    pub fn identity(&self) -> &str {
        &self.identity
    }
    /// Returns whether `(space, pairing_id)` was reserved as an explicit route pairing at open time.
    pub fn has_route_pairing(&self, space: &crate::items::ItemSpaceKey, pairing_id: &str) -> bool {
        crate::pairing::map_key(&space.app_id, &space.workspace_id, pairing_id)
            .is_ok_and(|key| self.route_pairings.contains(&key))
    }
    /// Changes are wakeups, not durable acknowledgements; errors and reconnection remain observable.
    pub fn changes(&self) -> watch::Receiver<Result<(), ConnectError>> {
        self.changes.clone()
    }
    pub async fn migrate(database_url: &str) -> Result<(), ConnectError> {
        Store::migrate(database_url).await.map_err(storage_error)
    }
    pub async fn open(database_url: &str) -> Result<Arc<Self>, ConnectError> {
        Self::open_with_route_pairings(database_url, Vec::new()).await
    }
    /// Native service open never initializes or repairs an existing database.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_existing(database_url: &str) -> Result<Arc<Self>, ConnectError> {
        Self::open_existing_with_route(database_url, None).await
    }
    /// Strictly reopen, reserving explicitly routed peer IDs before automatic Pair recovery.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_existing_with_route(
        database_url: &str,
        route: Option<&crate::peer::RouteConfig>,
    ) -> Result<Arc<Self>, ConnectError> {
        let keys = route
            .map(|config| config.pairing_keys())
            .transpose()
            .map_err(|_| ConnectError::invalid_argument("invalid route configuration"))?
            .unwrap_or_default();
        let store = Store::open_existing(database_url)
            .await
            .map_err(storage_error)?;
        Self::start(store, keys).await
    }
    pub(crate) async fn open_with_route_pairings(
        database_url: &str,
        route_pairings: Vec<String>,
    ) -> Result<Arc<Self>, ConnectError> {
        let store = Store::open(database_url).await.map_err(storage_error)?;
        Self::start(store, route_pairings).await
    }
    async fn start(store: Store, route_pairings: Vec<String>) -> Result<Arc<Self>, ConnectError> {
        let prepared = async {
            let changes = store.changes().await?;
            let identity = store.identity().await?;
            Ok::<_, StoreError>((changes, identity))
        }
        .await;
        let (changes, identity) = match prepared {
            Ok(prepared) => prepared,
            Err(primary) => {
                // The preparation scope drops Changes before close waits for its
                // listener checkout to return. The caller owns this entire future.
                let error = match store.close().await {
                    Ok(()) => primary,
                    Err(cleanup) => StoreError::Cleanup {
                        primary: Box::new(primary),
                        cleanup: Box::new(cleanup),
                    },
                };
                return Err(storage_error(error));
            }
        };
        #[cfg(not(target_arch = "wasm32"))]
        let (read_handle, file_auth_reads, item_reads, actor_file_auth_reads, actor_item_reads) = {
            let read_handle = store.read_handle();
            let (file_auth_permits, item_read_permits) = if !read_handle.concurrent_reads() {
                (0, 0)
            } else if read_handle.backend() == weft_storage::sea_orm::DbBackend::Postgres {
                // Budget: 1 LISTEN + 1 actor + 6 auth + 4 item reads = 12 <= 16.
                (6, 4)
            } else {
                // Budget: 2 auth + 2 item reads = 4 == SQLITE_READ_POOL_MAX_CONNECTIONS.
                (2, 2)
            };
            let file_auth_reads = ReadLane::new(file_auth_permits);
            let item_reads = ReadLane::new(item_read_permits);
            let actor_file_auth_reads = file_auth_reads.clone();
            let actor_item_reads = item_reads.clone();
            (
                read_handle,
                file_auth_reads,
                item_reads,
                actor_file_auth_reads,
                actor_item_reads,
            )
        };
        let (tx, mut rx) = mpsc::channel(16);
        let (changed, change_version) = watch::channel(0u64);
        let (events, notifications) = watch::channel(Ok(()));
        let stop = CancellationToken::new();
        let cancellation = stop.clone();
        let done = crate::task::Owned::spawn(
            stop.clone(),
            async move {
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
                        Operation::Pairing(command) => {
                            crate::pairing::execute(&store, command).await;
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
                // Close both concurrent read lanes and wait for every admitted read
                // to finish before closing the shared database pools, even if
                // Owner::close() was dropped mid-flight or Owner was dropped directly.
                #[cfg(not(target_arch = "wasm32"))]
                {
                    actor_file_auth_reads.drain().await;
                    actor_item_reads.drain().await;
                }
                store.close().await.map_err(storage_error)
            },
            || Err(closed()),
        );
        let owner = Arc::new(Self {
            body_activities: Arc::new(Default::default()),
            body_sync_queues: Arc::new(Default::default()),
            #[cfg(not(target_arch = "wasm32"))]
            managed_files: Mutex::new(None),
            #[cfg(not(target_arch = "wasm32"))]
            item_file_runtime: Mutex::new(None),
            #[cfg(not(target_arch = "wasm32"))]
            close_hooks: Default::default(),
            sync_extensions: watch::channel(Vec::new()).0,
            item_pull_pause: Arc::new(crate::item_sync::PullPauseRegistry::default()),
            auto_select_bodies: watch::channel(None).0,
            tx,
            #[cfg(not(target_arch = "wasm32"))]
            read_handle,
            #[cfg(not(target_arch = "wasm32"))]
            file_auth_reads,
            #[cfg(not(target_arch = "wasm32"))]
            item_reads,
            change_version,
            changes: notifications,
            identity,
            item_peers: Default::default(),
            route_pairings,
            route_in_use: Default::default(),
            done,
            stop,
            stats: Arc::new(Stats::default()),
        });
        if let Err(error) = owner.restore_item_peers().await {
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
    /// Wake existing observers after a caller has committed through this
    /// Owner's shared database connection. This is invalidation, not a durable
    /// receipt. The actor serializes it with close; it creates no task or pool.
    pub async fn notify_storage_changed(&self) -> Result<(), ConnectError> {
        self.storage_write(|_| Box::pin(async { Ok(()) })).await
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
    /// Run a file authorization read on its dedicated concurrent lane when backed
    /// by a concurrent read pool (PostgreSQL or file-backed SQLite WAL), falling
    /// back to the serialized actor on single-connection in-memory SQLite or wasm32.
    pub(crate) async fn run_file_auth_read<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a weft_storage::ItemReadHandle,
            ) -> StorageFuture<'a, Result<T, ConnectError>>
            + Send
            + 'static,
    {
        self.ensure_open()?;
        #[cfg(target_arch = "wasm32")]
        {
            self.storage(move |store| {
                let handle = store.read_handle();
                Box::pin(async move { operation(&handle).await })
            })
            .await
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if !self.read_handle.concurrent_reads() {
                return self
                    .storage(move |store| {
                        let handle = store.read_handle();
                        Box::pin(async move { operation(&handle).await })
                    })
                    .await;
            }
            let permit = self
                .file_auth_reads
                .acquire(&self.stop, &self.stats.closed)
                .await?;
            let result = operation(&self.read_handle).await;
            drop(permit);
            result
        }
    }
    pub fn ensure_open(&self) -> Result<(), ConnectError> {
        if self.stop.is_cancelled() || self.stats.closed.load(Ordering::Acquire) {
            Err(closed())
        } else {
            Ok(())
        }
    }
    /// Attach a host service before launching its worker. Registration is serialized with shutdown.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn register_close_hook<H: OwnerCloseHook>(&self, hook: Arc<H>) -> Result<(), ConnectError> {
        let mut hooks = self.close_hooks.lock().unwrap();
        self.ensure_open()?;
        if hooks
            .iter()
            .any(|entry| entry.as_ref().type_id() == std::any::TypeId::of::<H>())
        {
            return Err(ConnectError::already_exists(
                "host service already attached",
            ));
        }
        hooks.push(hook);
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn close_hook<H: OwnerCloseHook>(&self) -> Option<Arc<H>> {
        self.close_hooks.lock().unwrap().iter().find_map(|entry| {
            let hook: Arc<dyn std::any::Any + Send + Sync> = entry.clone();
            hook.downcast::<H>().ok()
        })
    }

    /// Publish the actor wakeup only when the committed operation changed durable state.
    pub async fn storage_changed<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, Result<(T, bool), ConnectError>>
            + Send
            + 'static,
    {
        self.item_access().submit_changed(operation).await
    }

    pub fn storage_error(error: StoreError) -> ConnectError {
        storage_error(error)
    }

    pub async fn close(&self) -> Result<(), ConnectError> {
        self.stats.closed.store(true, Ordering::Release);
        #[cfg(not(target_arch = "wasm32"))]
        let hooks = {
            let hooks = self.close_hooks.lock().unwrap().clone();
            for hook in &hooks {
                hook.begin_close();
            }
            hooks
        };
        #[cfg(not(target_arch = "wasm32"))]
        let selections = {
            let selections = self.item_file_runtime.lock().unwrap().clone();
            if let Some(runtime) = &selections {
                runtime.begin_close();
            }
            selections
        };
        #[cfg(not(target_arch = "wasm32"))]
        let files = {
            let files = self.managed_files.lock().unwrap().clone();
            if let Some(files) = &files {
                files.begin_close();
            }
            files
        };
        #[cfg(not(target_arch = "wasm32"))]
        let hook_error = {
            let mut first = None;
            for hook in hooks {
                if let Err(error) = hook.close().await {
                    first.get_or_insert(error);
                }
            }
            first
        };
        #[cfg(not(target_arch = "wasm32"))]
        let selection_error = match selections {
            Some(runtime) => runtime.close().await.err(),
            None => None,
        };
        #[cfg(not(target_arch = "wasm32"))]
        let file_error = match files {
            Some(files) => files.close().await.err(),
            None => None,
        };
        self.body_sync_queues.begin_close();
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.file_auth_reads.begin_close();
            self.item_reads.begin_close();
        }
        self.stop.cancel();
        self.close_item_peers().await;
        // Drain every admitted concurrent read (the actor also drains before store.close()).
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.file_auth_reads.drain().await;
            self.item_reads.drain().await;
        }
        let result = self.done.wait().await;
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(error) = hook_error {
            return Err(error);
        }
        #[cfg(not(target_arch = "wasm32"))]
        if file_error.is_some() {
            return Err(ConnectError::unavailable("file worker shutdown failed"));
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(error) = selection_error {
            return Err(error);
        }
        result
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        #[cfg(not(target_arch = "wasm32"))]
        for hook in self.close_hooks.get_mut().unwrap().iter() {
            hook.begin_close();
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(runtime) = self.item_file_runtime.get_mut().unwrap().as_ref() {
            runtime.begin_close();
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(files) = self.managed_files.get_mut().unwrap().as_ref() {
            files.begin_close();
        }
        self.stats.closed.store(true, Ordering::Release);
        self.body_sync_queues.begin_close();
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.file_auth_reads.begin_close();
            self.item_reads.begin_close();
        }
        self.stop.cancel();
    }
}
#[cfg(not(target_arch = "wasm32"))]
impl Owner {
    /// Attach the node's CAS once. Open FileStore on a blocking worker before calling this.
    pub fn attach_files(&self, store: crate::files::FileStore) -> Result<(), ConnectError> {
        let mut slot = self.managed_files.lock().unwrap();
        let mut selections = self.item_file_runtime.lock().unwrap();
        self.ensure_open()?;
        if slot.is_some() {
            return Err(ConnectError::already_exists("files already attached"));
        }
        let files = Arc::new(crate::managed_files::ManagedFiles::new(store));
        *selections = Some(Arc::new(crate::item_files::ItemFileRuntime::start(
            self,
            files.clone(),
        )));
        *slot = Some(files);
        Ok(())
    }
    pub fn files(&self) -> Result<Arc<crate::managed_files::ManagedFiles>, ConnectError> {
        let slot = self.managed_files.lock().unwrap();
        self.ensure_open()?;
        slot.clone()
            .ok_or_else(|| ConnectError::failed_precondition("files are not attached"))
    }
    /// Hosts select this failure signal alongside their listener and shutdown signal.
    /// Call after attach_files; normal shutdown and an unconfigured CAS remain pending.
    pub async fn item_file_worker_failure(&self) -> ConnectError {
        let mut failure = self
            .item_file_runtime
            .lock()
            .unwrap()
            .as_ref()
            .map(|runtime| runtime.failure());
        if let Some(failure) = failure.as_mut() {
            loop {
                if let Some(error) = failure.borrow_and_update().clone() {
                    return error;
                }
                if failure.changed().await.is_err() {
                    if !self.stats.closed.load(Ordering::Relaxed) && !self.stop.is_cancelled() {
                        return ConnectError::unavailable("Item file worker stopped unexpectedly");
                    }
                    break;
                }
            }
        }
        futures::future::pending().await
    }
}
fn closed() -> ConnectError {
    ConnectError::failed_precondition("owner is closed")
}
pub fn storage_error(error: StoreError) -> ConnectError {
    let message = error.to_string();
    let mapped = match error {
        StoreError::InvalidDatabase => ConnectError::invalid_argument(message),
        StoreError::Schema | StoreError::Fenced => ConnectError::failed_precondition(message),
        StoreError::Database(_) | StoreError::BrowserStorage | StoreError::Cleanup { .. } => {
            ConnectError::unavailable(message)
        }
    };
    mapped.with_source(error)
}
#[cfg(test)]
mod error_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod startup_tests;
#[cfg(test)]
mod tests;
