//! Native composition of the catalog, pinned cache, writeback and publisher.
//! The bridge is kept alive until actual native replies and publisher calls drain.

mod callbacks;
mod derived;
mod generation;
mod handles;
mod inspection;
#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
mod inventory;
mod live;
mod native_items;
mod process;
mod retirement;
mod service;
mod snapshot;
mod writeback;
pub use derived::DerivedRuleSwitchReuse;
#[cfg(target_os = "macos")]
pub use inventory::{is_owned_mount, require_unmounted};
pub use process::identity as extension_process_identity;
pub use writeback::WritebackPage;

use crate::{Error, FileHost, Result, Services};
use futures::{FutureExt, future::BoxFuture};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};
use tokio::sync::{Notify, Semaphore, watch};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{instrument::WithSubscriber, subscriber::NoSubscriber};
use weft_core::{files::FileStore, service::Owner};
use weft_file_cache::{CacheError, CacheLimits, FileCache, ReadPeer};
use weft_mount_bridge::{ExtensionProcess, FileSystemType, MountSession};
use weft_mount_catalog::{ActiveEntries, CatalogStore, EntryLease, MountConfig};
use weft_mount_publisher::{MountedSession, Publisher};
use weft_storage::{DatabaseBackend, DatabaseError, Store};
use weft_writeback::{Limits, Writeback};

pub(crate) type Opening = weft_core::task::Owned<Result<Arc<MountHost>>>;
type Completion = weft_core::task::Owned<Result<()>>;
type DerivedBoundary = tokio::sync::Mutex<()>;
#[cfg(test)]
type TestDerivedSwitch = Arc<
    dyn Fn(
            CatalogStore,
            weft_mount_catalog::GenerationSwitch,
        ) -> BoxFuture<'static, Result<weft_mount_catalog::GenerationPublication>>
        + Send
        + Sync,
>;
pub const MAX_HANDLES: usize = 1024;
pub const MAX_METADATA_OPERATIONS: usize = weft_mount_bridge::MAX_METADATA_OPERATIONS;
pub const MAX_READ_OPERATIONS: usize = weft_mount_bridge::MAX_READ_OPERATIONS;
pub const MAX_OPERATIONS: usize = MAX_METADATA_OPERATIONS;
pub const MAX_REPLIES: usize = 128;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OperationLane {
    Metadata,
    Read,
}

// This target is safe to aggregate independently of ordinary host logs.
fn resource_failure(source: &'static str, error: &Error, a: usize, b: usize) {
    let weft_mount_bridge::MountError::Failure { code, .. } = snapshot::error(error.clone());
    tracing::warn!(target: "weft::mount_resource", source, code = ?code, a, b);
}

fn capacity(source: &'static str, used: usize, limit: usize) -> Error {
    resource_failure(source, &Error::Capacity, used, limit);
    Error::Capacity
}

// Observe only this pool's direct Catalog failure. Do not peel Publisher or
// nested errors to attribute them here, and never format a raw database cause.
fn database_failure(
    entry: &'static str,
    op: &'static str,
    scope: &'static str,
    elapsed: Duration,
    error: &Error,
) {
    let Error::Catalog(weft_mount_catalog::CatalogError::Database(error)) = error else {
        return;
    };
    let diagnostic = DatabaseError::from(error.as_ref().clone());
    let sqlite_code = diagnostic
        .code()
        .filter(|code| code.backend() == DatabaseBackend::Sqlite)
        .and_then(|code| code.value().parse::<i32>().ok());
    tracing::warn!(target: "weft::db_failure",
        entry,
        op,
        pool = "platform",
        scope,
        elapsed_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
        db_category = diagnostic.category().as_str(),
        sqlite_code,
    );
}

fn cache_failure(error: &Error) -> Option<&CacheError> {
    match error {
        Error::Cache(cache) => Some(cache),
        Error::Writeback(weft_writeback::Error::Cache(cache)) => Some(cache),
        _ => None,
    }
}

fn is_fd_exhausted_io(io: &std::io::Error) -> bool {
    matches!(
        io.raw_os_error(),
        Some(nix::libc::EMFILE | nix::libc::ENFILE)
    )
}

fn is_fd_exhausted_cache(cache: &CacheError) -> bool {
    match cache {
        CacheError::Io(io) => is_fd_exhausted_io(io),
        CacheError::Source(source) => matches!(
            source.as_ref(),
            weft_core::files::FileError::Io(io) if is_fd_exhausted_io(io)
        ),
        _ => false,
    }
}

pub(super) fn is_fd_exhausted(error: &Error) -> bool {
    match error {
        Error::Io(io) => is_fd_exhausted_io(io),
        Error::Files(managed) => matches!(
            managed.as_ref(),
            weft_core::managed_files::ManagedFileError::File(
                weft_core::files::FileError::Io(io)
            ) if is_fd_exhausted_io(io)
        ),
        Error::Cache(cache) => is_fd_exhausted_cache(cache),
        Error::Writeback(weft_writeback::Error::Cache(cache)) => is_fd_exhausted_cache(cache),
        _ => false,
    }
}

/// Explicit node-local configuration. The catalog root Item must already exist.
#[derive(Clone)]
pub struct MountOptions {
    /// Must match the selected extension package and actual OS mount type.
    pub filesystem_type: FileSystemType,
    pub catalog: MountConfig,
    pub cache: CacheLimits,
    pub writeback: Limits,
    pub uid: u32,
    pub gid: u32,
    pub volume_name: String,
    /// The existing authenticated connection, used only for non-local fixed versions.
    pub remote: Option<ReadPeer>,
    /// The fixed product adapter on this mount's Owner/Store; None for an
    /// authoritative-only mount. Required again when reopening derived state.
    pub derived_namespace: Option<Arc<dyn weft_mount_catalog::DerivedNamespace>>,
}

struct NativeSession {
    session: MountSession,
    process: ExtensionProcess,
    ready: bool,
    attached: Option<MountedSession>,
    path: Option<PathBuf>,
    drained: bool,
    detaching: bool,
}

struct Admission {
    closing: bool,
    session: Option<NativeSession>,
}

struct Inner {
    options: MountOptions,
    root: PathBuf,
    owner: Arc<Owner>,
    store: Arc<Store>,
    files: FileStore,
    catalog: CatalogStore,
    cache: Arc<FileCache>,
    writeback: Writeback,
    publisher: Publisher,
    active: ActiveEntries,
    admission: Mutex<Admission>,
    requests: TaskTracker,
    cleanup_requests: TaskTracker,
    slots: Arc<Semaphore>,
    read_slots: Arc<Semaphore>,
    callbacks: callbacks::Registry,
    handles: Mutex<BTreeMap<String, Arc<handles::Handle>>>,
    pending_opens: Mutex<BTreeMap<String, handles::PendingOpen>>,
    items: Mutex<native_items::NativeItems>,
    retirements: tokio::sync::Mutex<BTreeMap<String, retirement::Progress>>,
    root_pin: Mutex<Option<EntryLease>>,
    directory_leases: Mutex<BTreeMap<String, generation::DirectoryLease>>,
    generation_readers: Mutex<BTreeMap<String, weft_core::files::FileReader>>,
    derived_refresh: tokio::sync::RwLock<()>,
    derived_boundaries: Mutex<BTreeMap<String, Weak<DerivedBoundary>>>,
    derived_failure: watch::Sender<Option<Error>>,
    directory_changes: watch::Sender<live::DirectoryChanges>,
    live_publications: live::Publications,
    derived_blocked: Mutex<derived::BlockedInputs>,
    #[cfg(test)]
    test_fail_retire_unlinks: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    test_derived_switch: Mutex<Option<TestDerivedSwitch>>,
    /// Ordinary snapshots and dirty mutations share one ordering point. No
    /// publisher syscall or native completion wait ever acquires this gate.
    snapshots: Arc<tokio::sync::RwLock<()>>,
    snapshot_sequence: std::sync::atomic::AtomicU64,
    lifecycle: tokio::sync::Mutex<()>,
    wake: Notify,
    native_changed: Notify,
    scheduler_stop: CancellationToken,
    process_stop: CancellationToken,
    background: TaskTracker,
    supervisor: TaskTracker,
    failure: watch::Sender<Option<Error>>,
    host_failure: watch::Sender<Option<Error>>,
    preparing_unmount: Mutex<Option<Completion>>,
    closing: Mutex<Option<Completion>>,
}

pub struct MountHost {
    inner: Arc<Inner>,
}

impl FileHost {
    /// Explicitly create a new catalog/writeback domain. This is never a migration.
    pub async fn initialize_mount(&self, options: MountOptions) -> Result<Arc<MountHost>> {
        self.mount(options, true).await
    }

    /// Validate the existing domain and recover `weft-writeback` before accepting callbacks.
    pub async fn open_mount(&self, options: MountOptions) -> Result<Arc<MountHost>> {
        self.mount(options, false).await
    }

    async fn mount(&self, options: MountOptions, initialize: bool) -> Result<Arc<MountHost>> {
        let opening = {
            let _close = self.done.lock().expect("host close");
            self.ensure_open()?;
            let mut slot = self.services.mount.lock().expect("mount initialization");
            if let Some(previous) = slot.as_ref()
                && (initialize
                    || !matches!(previous.completed(), Some(Ok(mount)) if mount.detached_cleanly()))
            {
                return Err(Error::Conflict);
            }
            let services = self.services.clone();
            let task = tokio::spawn(async move {
                let result = MountHost::open(services.clone(), options, initialize).await;
                if let Err(error) = &result {
                    services.mount_failure.send_replace(Some(error.clone()));
                }
                result
            });
            let opening =
                weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
            *slot = Some(opening.clone());
            opening
        };
        opening.await
    }
}

impl MountHost {
    async fn open(
        services: Arc<Services>,
        options: MountOptions,
        initialize: bool,
    ) -> Result<Arc<Self>> {
        if options.volume_name.is_empty() || options.volume_name.len() > 255 {
            return Err(Error::Invalid("volume name"));
        }
        let store = services.platform.as_ref().expect("opened Store").clone();
        let owner = services.owner.as_ref().expect("opened Owner").clone();
        let files = services.file_store.as_ref().expect("same CAS").clone();
        let catalog = if initialize {
            let catalog = CatalogStore::initialize(&store).await?;
            let tx = catalog.begin().await?;
            match weft_writeback::create_schema(&tx).await {
                Ok(()) => tx
                    .commit()
                    .await
                    .map_err(|e| Error::Database(Arc::new(e)))?,
                Err(error) => {
                    let result = Err(Error::from(error));
                    return Error::combine(
                        result,
                        tx.rollback()
                            .await
                            .map_err(|e| Error::Database(Arc::new(e))),
                    );
                }
            }
            catalog
        } else {
            let catalog = CatalogStore::open(&store).await?;
            weft_writeback::validate_schema(store.connection()).await?;
            catalog
        };
        let catalog = catalog.with_derived_namespace(options.derived_namespace.clone());
        let file_use = Arc::new(
            services
                .files
                .as_ref()
                .expect("attached CAS")
                .acquire_use()
                .await
                .map_err(writeback_use_error)?,
        );
        let paths = services.clone();
        let (cache_path, dirty_path) = tokio::task::spawn_blocking(move || {
            paths
                .layout
                .as_ref()
                .expect("layout")
                .mount_paths(initialize)
        })
        .await??;
        let limits = options.cache;
        // The library's UDS readers and native handles share one disk owner.
        // Native Detach drains its handles while the host keeps serving reads.
        let (active_limits, cache) = services
            .read_cache
            .get_or_try_init(|| async move {
                let cache =
                    tokio::task::spawn_blocking(move || FileCache::open(cache_path, limits))
                        .await??;
                Ok::<_, Error>((limits, Arc::new(cache)))
            })
            .await?;
        if *active_limits != limits {
            return Err(Error::Invalid(
                "read cache limits changed during host lifetime",
            ));
        }
        let cache = cache.clone();
        let writeback = Writeback::open(
            store.clone(),
            files.clone(),
            dirty_path,
            options.writeback.clone(),
            file_use.clone(),
        )
        .await?;
        // `weft-writeback`'s synchronous startup recovery has really completed on the second pool.
        let setup = async {
            refresh(&owner).await?;
            let publisher = Publisher::open(owner.clone(), options.catalog.clone()).await?;
            if let Err(error) = catalog
                .configure_attributes(&options.catalog.mount_id, options.uid, options.gid)
                .await
            {
                return Error::combine(
                    Err(error.into()),
                    publisher.close().await.map_err(Into::into),
                );
            }
            Ok(publisher)
        }
        .await;
        let publisher = match setup {
            Ok(value) => value,
            Err(error) => {
                return Error::combine(Err(error), writeback.close().await.map_err(Into::into));
            }
        };
        let inner = Arc::new(Inner {
            options,
            root: services.layout.as_ref().expect("layout").root.clone(),
            owner,
            store,
            files,
            catalog,
            cache,
            writeback,
            publisher,
            active: ActiveEntries::new(1 + MAX_HANDLES + weft_mount_bridge::MAX_DIRECTORY_LEASES)?,
            admission: Mutex::new(Admission {
                closing: false,
                session: None,
            }),
            requests: TaskTracker::new(),
            cleanup_requests: TaskTracker::new(),
            slots: Arc::new(Semaphore::new(MAX_METADATA_OPERATIONS)),
            read_slots: Arc::new(Semaphore::new(MAX_READ_OPERATIONS)),
            callbacks: callbacks::Registry::new(),
            handles: Mutex::new(BTreeMap::new()),
            pending_opens: Mutex::new(BTreeMap::new()),
            items: Mutex::default(),
            root_pin: Mutex::new(None),
            directory_leases: Mutex::new(BTreeMap::new()),
            retirements: Default::default(),
            generation_readers: Mutex::new(BTreeMap::new()),
            derived_refresh: tokio::sync::RwLock::new(()),
            derived_boundaries: Mutex::default(),
            derived_failure: watch::channel(None).0,
            directory_changes: watch::channel(Default::default()).0,
            live_publications: live::Publications::default(),
            derived_blocked: Mutex::new(BTreeMap::new()),
            #[cfg(test)]
            test_fail_retire_unlinks: Default::default(),
            #[cfg(test)]
            test_derived_switch: Mutex::new(None),
            snapshots: Arc::new(tokio::sync::RwLock::new(())),
            snapshot_sequence: std::sync::atomic::AtomicU64::new(0),
            lifecycle: tokio::sync::Mutex::new(()),
            wake: Notify::new(),
            native_changed: Notify::new(),
            scheduler_stop: CancellationToken::new(),
            process_stop: CancellationToken::new(),
            background: TaskTracker::new(),
            supervisor: TaskTracker::new(),
            failure: watch::channel(None).0,
            host_failure: services.mount_failure.clone(),
            preparing_unmount: Mutex::new(None),
            closing: Mutex::new(None),
        });
        // Open all durable frozen-generation pins before admitting native work.
        let inputs = async {
            inner.pin_existing_generations().await?;
            inner.recover_derived().await
        }
        .await;
        if let Err(error) = inputs {
            inner.fail(error.clone());
            let cleanup = inner.begin_close().await;
            return Error::combine(Err(error), cleanup);
        }
        // The opening task does not inherit a library caller's scoped dispatch.
        // Preserve an existing application subscriber for both refresh lanes.
        let logging = services.logging.as_ref().expect("opened logging");
        let dispatch = tracing::dispatcher::get_default(|current| {
            if current.is::<NoSubscriber>() {
                logging.dispatch()
            } else {
                current.clone()
            }
        });
        inner
            .background
            .spawn(inner.clone().run().with_subscriber(dispatch));
        Ok(Arc::new(Self { inner }))
    }

    pub fn begin_close(&self) {
        drop(self.inner.begin_close());
    }

    /// Stop and join publication before requesting the actual OS unmount. Native
    /// control requests remain admitted; no detach or process exit is implied.
    /// Dropping this observer does not cancel the shared owned drain.
    pub async fn prepare_unmount(&self) -> Result<()> {
        self.inner.begin_prepare_unmount().await
    }

    /// The caller prepares publication, keeps Connect alive, then requests native
    /// unmount/detach before awaiting this complete resource drain.
    /// A disconnected process without exit evidence deliberately keeps this pending.
    pub async fn close(&self) -> Result<()> {
        self.inner.begin_close().await
    }

    pub async fn wait_failure(&self) -> Error {
        failure(self.inner.failure.subscribe()).await
    }

    /// Observe only an authenticated native Detach. This is the start of
    /// quiescence, not proof that the owned close completed successfully.
    pub async fn wait_native_detach(&self) {
        loop {
            let changed = self.inner.native_changed.notified();
            if self.detaching() {
                return;
            }
            changed.await;
        }
    }

    fn detaching(&self) -> bool {
        self.inner
            .admission
            .lock()
            .expect("mount admission")
            .session
            .as_ref()
            .is_some_and(|native| native.detaching)
    }

    fn detached_cleanly(&self) -> bool {
        self.detaching()
            && matches!(
                self.inner
                    .closing
                    .lock()
                    .expect("mount close")
                    .as_ref()
                    .and_then(Completion::completed),
                Some(Ok(()))
            )
    }

    /// Keeps the exact mounted read cache and its live reader pins visible to
    /// the product's local maintenance owner.
    pub fn read_cache(&self) -> Arc<FileCache> {
        self.inner.cache.clone()
    }

    /// Recover accepted `weft-writeback` operations with the existing runtime, then wake Owner.
    pub async fn recover_writeback(&self) -> Result<()> {
        self.inner
            .owned(None, |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let _order = inner.snapshots.write().await;
                    let result = inner
                        .writeback
                        .recover(file_use.clone())?
                        .wait()
                        .await
                        .map_err(Error::from);
                    Error::combine(result, refresh(&inner.owner).await)
                }
                .boxed()
            })
            .await
    }
}

impl Drop for MountHost {
    fn drop(&mut self) {
        if tokio::runtime::Handle::try_current().is_ok() {
            drop(self.inner.begin_close());
        }
    }
}

impl Inner {
    // Called only outside ordering/lifecycle/SQL/admission locks. One original
    // owned operation holds this Arc; each `weft-writeback` Job clones the same FileUse.
    async fn acquire_writeback_use(&self) -> Result<Arc<weft_core::files::FileUse>> {
        self.owner
            .files()?
            .acquire_use()
            .await
            .map(Arc::new)
            .map_err(writeback_use_error)
    }

    fn check_session(&self, session: &MountSession, ordinary: bool) -> Result<()> {
        let gate = self.admission.lock().expect("mount admission");
        let native = gate.session.as_ref().ok_or(Error::Stale)?;
        if native.session != *session || native.drained {
            return Err(Error::Stale);
        }
        if ordinary && gate.closing {
            return Err(Error::Closed);
        }
        Ok(())
    }

    async fn owned<T, F>(self: &Arc<Self>, session: Option<MountSession>, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.owned_with_policy(session, true, work).await
    }

    async fn owned_nonfatal<T, F>(
        self: &Arc<Self>,
        session: Option<MountSession>,
        work: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.owned_with_policy(session, false, work).await
    }

    async fn owned_with_policy<T, F>(
        self: &Arc<Self>,
        session: Option<MountSession>,
        fatal: bool,
        work: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        let task = {
            let gate = self.admission.lock().expect("mount admission");
            if let Some(session) = session {
                let native = gate.session.as_ref().ok_or(Error::Stale)?;
                if native.session != session || native.drained {
                    return Err(Error::Stale);
                }
            }
            if gate.closing {
                return Err(Error::Closed);
            }
            let permit = self.slots.clone().try_acquire_owned().map_err(|_| {
                capacity(
                    "host_operations",
                    MAX_METADATA_OPERATIONS,
                    MAX_METADATA_OPERATIONS,
                )
            })?;
            let inner = self.clone();
            let operation = self.clone();
            let worker = tokio::spawn(async move { work(operation).await });
            self.requests.spawn(async move {
                let _permit = permit;
                let result = worker.await.map_err(Error::from).and_then(|result| result);
                if fatal && let Err(error) = &result {
                    inner.retain_if_fatal(error);
                }
                result
            })
        };
        task.await?
    }

    /// Pure read-only operations run on a lane-specific semaphore and cancel
    /// immediately when the RPC observer future is dropped, while remaining
    /// tracked in `requests` so `MountHost::close` joins every worker cleanly.
    async fn owned_cancellable<T, F>(
        self: &Arc<Self>,
        session: Option<MountSession>,
        lane: OperationLane,
        work: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>, weft_core::CancellationToken) -> BoxFuture<'static, Result<T>>
            + Send
            + 'static,
    {
        let (task, cancel) = {
            let gate = self.admission.lock().expect("mount admission");
            if let Some(session) = session {
                let native = gate.session.as_ref().ok_or(Error::Stale)?;
                if native.session != session || native.drained {
                    return Err(Error::Stale);
                }
            }
            if gate.closing {
                return Err(Error::Closed);
            }
            let permit = match lane {
                OperationLane::Metadata => {
                    self.slots.clone().try_acquire_owned().map_err(|_| {
                        capacity(
                            "host_operations",
                            MAX_METADATA_OPERATIONS,
                            MAX_METADATA_OPERATIONS,
                        )
                    })?
                }
                OperationLane::Read => {
                    self.read_slots.clone().try_acquire_owned().map_err(|_| {
                        capacity(
                            "host_read_operations",
                            MAX_READ_OPERATIONS,
                            MAX_READ_OPERATIONS,
                        )
                    })?
                }
            };
            let cancel = weft_core::CancellationToken::new();
            let worker_cancel = cancel.clone();
            let inner = self.clone();
            let operation = self.clone();
            let worker = tokio::spawn(async move { work(operation, worker_cancel).await });
            let task = self.requests.spawn(async move {
                let _permit = permit;
                let result = worker.await.map_err(Error::from).and_then(|result| result);
                if let Err(error) = &result {
                    inner.retain_if_fatal(error);
                }
                result
            });
            (task, cancel)
        };
        let guard = cancel.drop_guard();
        let result = task.await?;
        drop(guard.disarm());
        result
    }

    /// Dedicated non-starving cleanup lane for handle close. Never contends
    /// with ordinary metadata or read semaphores and stays admitted until the
    /// native session detaches or exits.
    async fn owned_cleanup<T, F>(self: &Arc<Self>, session: MountSession, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        let task = {
            let gate = self.admission.lock().expect("mount admission");
            let native = gate.session.as_ref().ok_or(Error::Stale)?;
            if native.session != session || native.drained || native.detaching {
                return Err(Error::Stale);
            }
            if self.cleanup_requests.is_closed() {
                return Err(Error::Closed);
            }
            let inner = self.clone();
            let operation = self.clone();
            let worker = tokio::spawn(async move { work(operation).await });
            self.cleanup_requests.spawn(async move {
                let result = worker.await.map_err(Error::from).and_then(|result| result);
                if let Err(error) = &result {
                    inner.retain_if_fatal(error);
                }
                result
            })
        };
        task.await?
    }

    fn fail(&self, error: Error) {
        self.admission.lock().expect("mount admission").closing = true;
        for channel in [&self.failure, &self.host_failure] {
            channel.send_if_modified(|first| {
                if first.is_some() {
                    false
                } else {
                    *first = Some(error.clone());
                    true
                }
            });
        }
        self.scheduler_stop.cancel();
        self.publisher.begin_close();
    }

    fn retain_if_fatal(&self, error: &Error) {
        if is_fd_exhausted(error) {
            return;
        }
        if cache_failure(error).is_some_and(|cache| {
            cache.remote_file_missing()
                || cache.remote_file_denied()
                || cache.remote_unavailable()
                || cache.peer_identity_failure().is_some()
        }) {
            return;
        }
        if !matches!(
            error,
            Error::Closed
                | Error::Cancelled
                | Error::Capacity
                | Error::Conflict
                | Error::Stale
                | Error::Invalid(_)
                | Error::Catalog(
                    weft_mount_catalog::CatalogError::NotFound
                        | weft_mount_catalog::CatalogError::Conflict
                        | weft_mount_catalog::CatalogError::StaleDirectory
                        | weft_mount_catalog::CatalogError::Invalid
                        | weft_mount_catalog::CatalogError::Capacity
                        | weft_mount_catalog::CatalogError::NotDirectory
                        | weft_mount_catalog::CatalogError::NotFile
                        | weft_mount_catalog::CatalogError::NotEmpty
                        | weft_mount_catalog::CatalogError::AlreadyExists
                        | weft_mount_catalog::CatalogError::NoAttribute
                        | weft_mount_catalog::CatalogError::AttributeTooLarge
                        | weft_mount_catalog::CatalogError::NameTooLong
                        | weft_mount_catalog::CatalogError::PermissionDenied
                        | weft_mount_catalog::CatalogError::AuthorityUnavailable
                        | weft_mount_catalog::CatalogError::Unsupported
                        | weft_mount_catalog::CatalogError::Item(
                            weft_storage::items::ItemError::Capacity
                                | weft_storage::items::ItemError::Conflict
                                | weft_storage::items::ItemError::StaleVersion
                                | weft_storage::items::ItemError::InvalidVersion
                        )
                )
                | Error::Cache(
                    weft_file_cache::CacheError::Busy | weft_file_cache::CacheError::Cancelled
                )
                | Error::Writeback(
                    weft_writeback::Error::Capacity
                        | weft_writeback::Error::Conflict
                        | weft_writeback::Error::Busy
                        | weft_writeback::Error::Cancelled
                        | weft_writeback::Error::Invalid(_)
                )
                | Error::Publisher(
                    weft_mount_publisher::Error::CallbackMismatch
                        | weft_mount_publisher::Error::Capacity
                        | weft_mount_publisher::Error::Invalid(_)
                        | weft_mount_publisher::Error::Closed
                        | weft_mount_publisher::Error::Unmounted
                )
        ) {
            self.fail(error.clone());
        }
    }

    async fn run(self: Arc<Self>) {
        if self.options.derived_namespace.is_none() {
            self.run_maintenance(None).await;
            return;
        }
        let (mount_state, mounted) = watch::channel(false);
        tokio::join!(
            self.run_maintenance(Some(mount_state)),
            self.run_foreground_refresh(mounted),
        );
    }

    async fn run_foreground_refresh(&self, mut mounted: watch::Receiver<bool>) {
        let mut changes = self.owner.changes();
        let mut slots = self.catalog.derived_slot_available();
        let mut round = derived::RefreshLane::Foreground.round();
        loop {
            tokio::select! {
                biased;
                _ = self.scheduler_stop.cancelled() => return,
                changed = mounted.changed() => {
                    if changed.is_err() { return; }
                },
                _ = slots.changed() => {},
                changed = changes.changed() => {
                    if changed.is_err() { return; }
                    if changes.borrow_and_update().is_err() { return; }
                }
            }
            loop {
                let active = *mounted.borrow();
                if !active
                    || self.scheduler_stop.is_cancelled()
                    || !self.refresh_step(&mut round).await
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
    }

    async fn refresh_step(&self, round: &mut derived::RefreshRound) -> bool {
        let started = Instant::now();
        match self.refresh_derived(round).await {
            Ok(derived::DerivedRefreshStep::Idle) => false,
            Ok(derived::DerivedRefreshStep::More) => true,
            Ok(derived::DerivedRefreshStep::BoundaryFailed { error, more }) => {
                database_failure(
                    "maintenance",
                    "refresh_derived",
                    "maintenance_work",
                    started.elapsed(),
                    &error,
                );
                self.derived_failure.send_replace(Some(error));
                more
            }
            Err(error) => {
                database_failure(
                    "maintenance",
                    "refresh_derived",
                    "maintenance_work",
                    started.elapsed(),
                    &error,
                );
                self.derived_failure.send_replace(Some(error));
                false
            }
        }
    }

    async fn run_maintenance(self: &Arc<Self>, mount_state: Option<watch::Sender<bool>>) {
        let mut changes = self.owner.changes();
        let mut slots = self.catalog.derived_slot_available();
        let mut round = derived::RefreshLane::Background.round();
        let inspector = self.inspector();
        loop {
            tokio::select! {
                biased;
                _ = self.scheduler_stop.cancelled() => break,
                _ = self.wake.notified() => {},
                _ = slots.changed() => {},
                changed = changes.changed() => {
                    if changed.is_err() { self.fail(Error::Closed); break; }
                    if let Err(error) = changes.borrow_and_update().clone() { self.fail(error.into()); break; }
                }
            }
            loop {
                if self.scheduler_stop.is_cancelled() {
                    return;
                }
                let result = {
                    #[cfg(test)]
                    let simulated = self
                        .test_derived_switch
                        .lock()
                        .expect("test derived switch")
                        .is_some();
                    #[cfg(not(test))]
                    let simulated = false;
                    if simulated {
                        Ok((true, false))
                    } else {
                        match self.publisher.reconcile_with_inspector(inspector.clone()) {
                            Ok(task) => task
                                .wait()
                                .await
                                .map(|progress| (progress.mounted, progress.more)),
                            Err(error) => Err(error),
                        }
                    }
                };
                match result {
                    Ok((mounted, more)) => {
                        if let Some(state) = &mount_state {
                            state.send_if_modified(|current| {
                                let changed = *current != mounted;
                                *current = mounted;
                                changed
                            });
                        }
                        let derived_more = mounted && self.refresh_step(&mut round).await;
                        if mounted && (more || derived_more) {
                            tokio::task::yield_now().await;
                        } else {
                            break;
                        }
                    }
                    Err(error) => {
                        self.fail(error.into());
                        return;
                    }
                }
            }
        }
    }

    fn begin_prepare_unmount(self: &Arc<Self>) -> Completion {
        let mut preparing = self.preparing_unmount.lock().expect("prepare unmount");
        if let Some(done) = preparing.as_ref() {
            return done.clone();
        }
        self.scheduler_stop.cancel();
        self.background.close();
        let inner = self.clone();
        let task = tokio::spawn(async move {
            // Join any Attach which passed admission before preparation began.
            // Later Attach calls reject under this same lifecycle ordering.
            // Never hold that gate while publisher callbacks/replies drain.
            drop(inner.lifecycle.lock().await);
            inner.background.wait().await;
            // `weft-mount-publisher` joins accepted syscalls, then actual native replies, and only
            // then drops its root descriptor. Keep every bridge path alive here.
            inner.publisher.close().await.map_err(Error::from)
        });
        let done = weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
        *preparing = Some(done.clone());
        done
    }

    fn begin_close(self: &Arc<Self>) -> Completion {
        let mut closing = self.closing.lock().expect("mount close");
        if let Some(done) = closing.as_ref() {
            return done.clone();
        }
        self.admission.lock().expect("mount admission").closing = true;
        self.requests.close();
        let prepared = self.begin_prepare_unmount();
        let inner = self.clone();
        let task = tokio::spawn(async move { inner.drain(prepared).await });
        let done = weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost);
        *closing = Some(done.clone());
        done
    }

    async fn drain(self: Arc<Self>, prepared: Completion) -> Result<()> {
        self.requests.wait().await;
        let mut result = prepared.await;
        {
            let _admission = self.admission.lock().expect("mount admission");
            self.callbacks.seal();
        }
        // Neither transport loss nor a clock can discharge the native ownership.
        loop {
            let changed = self.native_changed.notified();
            let drained = {
                let admission = self.admission.lock().expect("mount admission");
                if let Some(native) = admission.session.as_ref() {
                    native.drained || native.detaching
                } else {
                    true
                }
            };
            if drained {
                break;
            }
            changed.await;
        }
        self.callbacks.drain().await;
        {
            let _admission = self.admission.lock().expect("mount admission");
            self.cleanup_requests.close();
        }
        self.cleanup_requests.wait().await;
        self.process_stop.cancel();
        self.supervisor.close();
        self.supervisor.wait().await;
        // Acquisition failure must not skip any close/drain cleanup. The Arc,
        // when acquired, remains in this original owned drain until its tail.
        let file_use = self.acquire_writeback_use().await;
        result = Error::combine(result, self.close_handles(&file_use).await);
        self.items.lock().expect("native items").clear();
        self.root_pin.lock().expect("session root").take();
        self.directory_leases
            .lock()
            .expect("directory leases")
            .clear();
        self.generation_readers
            .lock()
            .expect("generation readers")
            .clear();
        if file_use.is_ok() {
            // Native leases have drained. Release their retired owners now;
            // bounded pruning can continue on the next open/refresh.
            let retirement = self.retire_derived().await.map(|_| ());
            result = Error::combine(result, retirement);
        }
        result = Error::combine(result, self.active.close().await.map_err(Into::into));
        result = Error::combine(result, self.writeback.close().await.map_err(Into::into));
        if let Some(native) = self
            .admission
            .lock()
            .expect("mount admission")
            .session
            .as_mut()
        {
            native.drained = true;
        }
        if let Some(error) = self.failure.borrow().clone() {
            result = Error::combine(Err(error), result);
        }
        result
    }
}

async fn refresh(owner: &Owner) -> Result<()> {
    owner.storage_write(|_| Box::pin(async { Ok(()) })).await?;
    Ok(())
}

async fn failure(mut receiver: watch::Receiver<Option<Error>>) -> Error {
    loop {
        if let Some(error) = receiver.borrow_and_update().clone() {
            return error;
        }
        if receiver.changed().await.is_err() {
            return Error::Closed;
        }
    }
}

pub(crate) async fn wait_failure(services: &Services) -> Error {
    failure(services.mount_failure.subscribe()).await
}

// Keep pre-admission CAS/managed-queue refusals in the existing retryable
// categories; an exclusive release must not poison the entire mount.
fn writeback_use_error(error: weft_core::managed_files::ManagedFileError) -> Error {
    use weft_core::managed_files::{MANAGED_FILE_QUEUE_CAPACITY, ManagedFileError};
    let (source, error, bound) = match error {
        ManagedFileError::Capacity => (
            "writeback_use_queue",
            Error::Capacity,
            MANAGED_FILE_QUEUE_CAPACITY,
        ),
        ManagedFileError::File(weft_core::files::FileError::Busy) => (
            "writeback_use_cas_lock",
            Error::Writeback(weft_writeback::Error::Busy),
            0,
        ),
        ManagedFileError::File(error) => (
            "writeback_use_file",
            weft_writeback::Error::from(error).into(),
            0,
        ),
        ManagedFileError::Closed => ("writeback_use_closed", Error::Closed, 0),
        error => ("writeback_use_worker", error.into(), 0),
    };
    resource_failure(source, &error, bound, bound);
    error
}

#[cfg(test)]
mod database_failure_tests {
    use super::*;
    use serde_json::{Value, json};
    use weft_host_logging::{ACTIVE_FILE, Counts, Logging};
    use weft_mount_catalog::CatalogError;
    use weft_storage::sea_orm::{ConnAcquireErr, DbErr, RuntimeErr};

    #[tokio::test]
    async fn direct_catalog_database_failures_have_only_anonymous_source_fields() {
        let directory = tempfile::tempdir().unwrap();
        let logging = Logging::open(directory.path(), "weft::db_failure=warn").unwrap();
        let cases = [
            (
                "native",
                "get",
                "native_work",
                DbErr::ConnectionAcquire(ConnAcquireErr::Timeout),
                "pool_timeout",
            ),
            (
                "native_callback",
                "callback_delivery",
                "delivery_work",
                DbErr::Query(RuntimeErr::Internal(
                    "SELECT private_name FROM /private_path".into(),
                )),
                "query",
            ),
            (
                "maintenance",
                "refresh_derived",
                "maintenance_work",
                DbErr::Exec(RuntimeErr::Internal("5".into())),
                "execution",
            ),
        ];
        tracing::dispatcher::with_default(&logging.dispatch(), || {
            for (entry, op, scope, cause, _) in &cases {
                let cause = Arc::new(cause.clone());
                let error = Error::Catalog(CatalogError::Database(cause.clone()));
                database_failure(entry, op, scope, Duration::from_micros(17), &error);
                let Error::Catalog(CatalogError::Database(retained)) = error else {
                    panic!("the original error must remain intact");
                };
                assert!(Arc::ptr_eq(&cause, &retained));
            }
        });
        assert_eq!(logging.close().await.unwrap(), Counts::default());
        let output = std::fs::read_to_string(directory.path().join(ACTIVE_FILE)).unwrap();
        let records: Vec<Value> = output
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(records.len(), cases.len());
        for (record, (entry, op, scope, _, category)) in records.iter().zip(&cases) {
            assert_eq!(record["target"], "weft::db_failure");
            assert_eq!(record["level"], "WARN");
            assert_eq!(
                record["fields"],
                json!({
                    "entry": entry,
                    "op": op,
                    "pool": "platform",
                    "scope": scope,
                    "elapsed_us": 17,
                    "db_category": category,
                })
            );
        }
        assert!(!output.contains("private_name"));
        assert!(!output.contains("private_path"));
        assert!(!output.contains("SELECT"));
    }

    #[tokio::test]
    async fn publisher_and_nested_database_failures_do_not_emit_host_source_rows() {
        let directory = tempfile::tempdir().unwrap();
        let logging = Logging::open(directory.path(), "weft::db_failure=warn").unwrap();
        let cause = Arc::new(DbErr::ConnectionAcquire(ConnAcquireErr::Timeout));
        let direct = Error::Catalog(CatalogError::Database(cause.clone()));
        let errors = [
            Error::Publisher(weft_mount_publisher::Error::Catalog(
                CatalogError::Database(cause.clone()),
            )),
            Error::Catalog(CatalogError::Rollback {
                primary: Box::new(CatalogError::Database(cause.clone())),
                rollback: cause.clone(),
            }),
            Error::Cleanup {
                cause: Arc::new(direct),
                cleanup: Arc::new(Error::Closed),
            },
            Error::Database(cause),
            Error::Catalog(CatalogError::NotFound),
            Error::Closed,
        ];
        tracing::dispatcher::with_default(&logging.dispatch(), || {
            for error in &errors {
                for (entry, op, scope) in [
                    ("native", "get", "native_work"),
                    ("native_callback", "callback_delivery", "delivery_work"),
                    ("maintenance", "refresh_derived", "maintenance_work"),
                ] {
                    database_failure(entry, op, scope, Duration::from_micros(17), error);
                }
            }
        });
        assert_eq!(logging.close().await.unwrap(), Counts::default());
        assert!(
            std::fs::read(directory.path().join(ACTIVE_FILE))
                .unwrap()
                .is_empty()
        );
    }
}
