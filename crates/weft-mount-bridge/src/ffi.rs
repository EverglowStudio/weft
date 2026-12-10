//! The generated foreign interface retains the actual native reply object.
//! Rust owns the task from Begin through native completion and Complete.
use crate::{
    client::{Validate, bound},
    *,
};
use futures::{FutureExt, future::BoxFuture};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore};
use weft_core::task::Owned;

mod completion;
mod directory;
mod items;
#[cfg(test)]
mod resource_tests;

use completion::{FailureStage, ReplyFailures};

const MAX_CLOSE_CONCURRENCY: usize = 64;
const MAX_RECLAIM_CONCURRENCY: usize = 16;
const MAX_DIRECTORY_CLEANUP_CONCURRENCY: usize = MAX_DIRECTORY_LEASES;

type Completion = Owned<Result<()>>;
type NativeKey = (u64, u64);

fn native_key(snapshot: &Snapshot) -> NativeKey {
    (snapshot.entry.file_id, snapshot.native_incarnation)
}

fn check_native_mutation(actual: &ActualCallback, mutation: &MutationResult) -> Result<()> {
    match actual {
        ActualCallback::Create { .. } => Ok(()),
        ActualCallback::Rename {
            file_id,
            native_incarnation,
            over_file_id,
            over_native_incarnation,
            ..
        } => {
            if native_key(&mutation.item) != (*file_id, *native_incarnation)
                || mutation.over_item.as_ref().map(native_key)
                    != (*over_file_id).zip(*over_native_incarnation)
            {
                return Err(stale());
            }
            Ok(())
        }
        ActualCallback::Remove {
            file_id,
            native_incarnation,
            ..
        } => {
            if native_key(&mutation.item) != (*file_id, *native_incarnation) {
                return Err(stale());
            }
            Ok(())
        }
    }
}

#[uniffi::export(foreign)]
pub trait NativeReply: Send + Sync {
    /// Return only after invoking the real FSKit reply exactly once, leaving the
    /// attribute/reclaim lock and releasing this handler's cleanup captures.
    fn deliver(&self, delivery: CallbackDelivery) -> BoxFuture<'_, Result<()>>;
}

impl From<uniffi::UnexpectedUniFFICallbackError> for MountError {
    fn from(_: uniffi::UnexpectedUniFFICallbackError) -> Self {
        Self::new(FailureCode::ReplyLost, "native reply callback failed")
    }
}

#[derive(uniffi::Object)]
pub struct ReplyTask {
    completion: Completion,
}
#[uniffi::export]
impl ReplyTask {
    /// Observation only. Dropping it cannot cancel native delivery or Complete.
    pub async fn wait(&self) -> Result<()> {
        self.completion.wait().await
    }
}

#[derive(Clone)]
struct AttributesVersion {
    owners: usize,
    sequence: u64,
    attributes: Attributes,
}

struct NativeItem {
    identity: ItemIdentity,
    native_incarnation: u64,
    retain_id: String,
    kind: EntryKind,
    close_epoch: AtomicU64,
    io: AsyncMutex<ItemIo>,
}

impl NativeItem {
    fn key(&self) -> NativeKey {
        (self.identity.file_id, self.native_incarnation)
    }

    fn target(&self, session: MountSession) -> ItemRequest {
        ItemRequest {
            session,
            item: self.identity.clone(),
            native_incarnation: self.native_incarnation,
        }
    }

    fn check(&self, snapshot: &Snapshot) -> Result<()> {
        if self.key() != native_key(snapshot)
            || self.kind != snapshot.entry.kind
            || (self.kind != EntryKind::File
                && self.identity.occurrence_id != snapshot.entry.occurrence_id)
        {
            return Err(stale());
        }
        Ok(())
    }
}

// Only native lease ownership, never catalog or publication state. A slot is
// reserved before a token-producing RPC so synchronous rejection can always
// queue the incoming token without allocating beyond the native lease budget.
struct NativeRetain {
    item: ItemIdentity,
    native_incarnation: u64,
    native_id: Option<u64>,
}
struct HandleSlot {
    id: String,
    opened: bool,
}

impl HandleSlot {
    fn open_id(&self) -> Option<&str> {
        self.opened.then_some(self.id.as_str())
    }
}

#[derive(Default)]
struct ItemIo {
    read: Option<HandleSlot>,
    write: Option<HandleSlot>,
    pending_read_open: Option<Owned<Result<String>>>,
    closed: bool,
    reclaiming: bool,
    reclaimed: bool,
}

struct DirectoryCallback {
    native_id: u64,
    generation: String,
}

struct DirectoryCheckpoint {
    generation: String,
    native_id: u64,
    verifier: u64,
    start: u64,
    end: u64,
    // Request cursor of the page that produced the rows, after any empty steps.
    after: String,
    through: String,
    dots: bool,
    has_more: bool,
}

struct Enumeration {
    checkpoint: DirectoryCheckpoint,
    rows: Vec<Snapshot>,
}

#[derive(Default)]
struct State {
    next_native: u64,
    items: BTreeMap<u64, Arc<NativeItem>>,
    // Reclaim detaches this index synchronously, before asynchronous I/O cleanup.
    // Retired items remain in `items` and consume budget until their exact drain.
    current_items: BTreeMap<NativeKey, u64>,
    retains: BTreeMap<String, NativeRetain>,
    retain_reservations: usize,
    // Received but not bound to an FSItem, including surplus tokens awaiting ACK.
    unadopted: usize,
    releases: BTreeSet<String>,
    released_retains: VecDeque<String>,
    retain_release: Option<Completion>,
    // Aliases share attributes within one native incarnation. A remote version
    // can neither promote an old reader's size nor redirect its fixed identity.
    high: BTreeMap<NativeKey, AttributesVersion>,
    idle_high: BTreeSet<(u64, NativeKey)>,
    enumeration_sequence: u64,
    enumerations: VecDeque<Enumeration>,
    evicted_pages: VecDeque<DirectoryCheckpoint>,
    directory_callbacks: BTreeMap<String, DirectoryCallback>,
    pending: usize,
    read_pending: usize,
    cleanup_pending: usize,
    stopping: bool,
    detached: bool,
    reply_failure: ReplyFailures,
    close: Option<Completion>,
}

struct Inner {
    client: MountClient,
    info: Mutex<MountInfo>,
    state: Mutex<State>,
    changed: Notify,
    close_slots: Arc<Semaphore>,
    reclaim_slots: Arc<Semaphore>,
    directory_cleanup_slots: Arc<Semaphore>,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(|poison| poison.into_inner())
}
fn stale() -> MountError {
    MountError::new(
        FailureCode::Stale,
        "native item or directory cookie is retired",
    )
}
fn capacity() -> MountError {
    MountError::new(
        FailureCode::Capacity,
        "native bridge resource limit reached",
    )
}
// Only fixed source labels and counts cross the native diagnostics boundary.
fn resource_error(
    code: FailureCode,
    source: &'static str,
    used: usize,
    limit: usize,
) -> MountError {
    MountError::new(code, format!("resource {source} {used} {limit}"))
}

// Keep host protocol/transport failures distinct from local page checks. No
// RPC error text, identity or cursor is copied into the diagnostic.
fn page_error(error: MountError, source: &'static str) -> MountError {
    let MountError::Failure { code, message } = error;
    if code == FailureCode::InvalidDirectoryCookie {
        return MountError::new(code, message);
    }
    let source = match message.as_str() {
        "directory page parent mismatch" => "bridge_page_parent",
        "directory page target mismatch" => "bridge_page_target",
        "mount request/response exceeds its contract"
        | "missing or invalid mount protocol field" => "bridge_page_wire",
        _ => source,
    };
    resource_error(code, source, 0, 0)
}
fn closed() -> MountError {
    MountError::new(FailureCode::Closed, "native mount admission is closed")
}
fn cancelled() -> MountError {
    MountError::new(FailureCode::Unavailable, "native read operation cancelled")
}
fn handle_closed() -> MountError {
    MountError::new(FailureCode::Conflict, "native handle closed")
}
fn task_error() -> MountError {
    MountError::new(
        FailureCode::ReplyLost,
        "owned mount task stopped before reporting its result",
    )
}
fn uuid() -> String {
    uuid::Uuid::now_v7().to_string()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lane {
    Metadata,
    Read,
    Cleanup,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CleanupLane {
    Close,
    Reclaim,
    Directory,
}

struct Work {
    inner: Arc<Inner>,
    lane: Lane,
}
impl Drop for Work {
    fn drop(&mut self) {
        let mut state = lock(&self.inner.state);
        match self.lane {
            Lane::Metadata => state.pending -= 1,
            Lane::Read => state.read_pending -= 1,
            Lane::Cleanup => state.cleanup_pending -= 1,
        }
        drop(state);
        self.inner.changed.notify_waiters();
    }
}

impl Inner {
    fn session(&self) -> MountSession {
        lock(&self.info).session.clone()
    }
    fn item(&self, native_id: u64) -> Result<Arc<NativeItem>> {
        lock(&self.state)
            .items
            .get(&native_id)
            .cloned()
            .ok_or_else(stale)
    }
    fn target(&self, native_id: u64) -> Result<ItemRequest> {
        Ok(self.item(native_id)?.target(self.session()))
    }
    fn handle(&self, handle_id: String) -> HandleRequest {
        HandleRequest {
            session: self.session(),
            handle_id,
        }
    }
    fn admit(self: &Arc<Self>, lane: Lane, callback: bool) -> Result<Work> {
        let mut state = lock(&self.state);
        // Already captured native publisher callbacks may finish during drain.
        if state.stopping && !callback {
            return Err(closed());
        }
        match lane {
            Lane::Metadata => {
                if state.pending >= MAX_METADATA_OPERATIONS {
                    return Err(resource_error(
                        FailureCode::Capacity,
                        "bridge_pending",
                        state.pending,
                        MAX_METADATA_OPERATIONS,
                    ));
                }
                state.pending += 1;
            }
            Lane::Read => {
                if state.read_pending >= MAX_READ_OPERATIONS {
                    return Err(resource_error(
                        FailureCode::Capacity,
                        "bridge_read_pending",
                        state.read_pending,
                        MAX_READ_OPERATIONS,
                    ));
                }
                state.read_pending += 1;
            }
            Lane::Cleanup => {
                unreachable!("cleanup operations admit through owned_cleanup")
            }
        }
        Ok(Work {
            inner: self.clone(),
            lane,
        })
    }
    async fn drained(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let drained = {
                let state = lock(&self.state);
                state.pending == 0 && state.read_pending == 0 && state.cleanup_pending == 0
            };
            if drained {
                return;
            }
            changed.await;
        }
    }
    fn admit_cleanup_work(self: &Arc<Self>) -> Work {
        lock(&self.state).cleanup_pending += 1;
        Work {
            inner: self.clone(),
            lane: Lane::Cleanup,
        }
    }
    fn spawn_retain_drain(self: &Arc<Self>) {
        let guard = self.admit_cleanup_work();
        let inner = self.clone();
        let _ = weft_core::spawn(async move {
            let _guard = guard;
            let _ = inner.drain_retains().await;
        });
    }
    /// Cleanup work admitted by the native layer (final close, retired reclaim,
    /// directory lease end) never rejects with `Capacity`; each cleanup lane
    /// queues asynchronously behind bounded HTTP/2 concurrency and drains
    /// cleanly before detach.
    fn owned_cleanup<F>(self: &Arc<Self>, lane: CleanupLane, work: F) -> Completion
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let guard = self.admit_cleanup_work();
        let semaphore = match lane {
            CleanupLane::Close => self.close_slots.clone(),
            CleanupLane::Reclaim => self.reclaim_slots.clone(),
            CleanupLane::Directory => self.directory_cleanup_slots.clone(),
        };
        let inner = self.clone();
        let task = weft_core::spawn(async move {
            let _guard = guard;
            let _permit = semaphore
                .acquire_owned()
                .await
                .expect("cleanup concurrency semaphore open");
            let result = AssertUnwindSafe(work)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(task_error()));
            if let Err(error) = &result {
                inner.record_failure(FailureStage::BridgeCleanup, error);
            }
            result
        });
        Owned::observe(
            async move { task.wait().await.map_err(|_| task_error())? },
            || Err(task_error()),
        )
    }
    fn owned<T, F>(
        self: &Arc<Self>,
        callback: bool,
        work: F,
    ) -> Result<BoxFuture<'static, Result<T>>>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        let guard = self.admit(Lane::Metadata, callback)?;
        let owner = self.clone();
        let task = weft_core::spawn(async move {
            let _guard = guard;
            match AssertUnwindSafe(work).catch_unwind().await {
                Ok(result) => result,
                Err(_) => {
                    let error = task_error();
                    owner.record_failure(FailureStage::BridgeCleanup, &error);
                    Err(error)
                }
            }
        });
        Ok(async move { task.wait().await.map_err(|_| task_error())? }.boxed())
    }
    /// Read-only work whose cancellation token fires synchronously when the
    /// UniFFI observer future is dropped, dropping the in-flight Connect RPC
    /// while still keeping lane accounting accurate until the worker exits.
    fn owned_cancellable<T, F>(
        self: &Arc<Self>,
        lane: Lane,
        work: F,
    ) -> Result<BoxFuture<'static, Result<T>>>
    where
        T: Send + 'static,
        F: FnOnce(weft_core::CancellationToken) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        let guard = self.admit(lane, false)?;
        let owner = self.clone();
        let cancel = weft_core::CancellationToken::new();
        let worker_cancel = cancel.clone();
        let task = weft_core::spawn(async move {
            let _guard = guard;
            match AssertUnwindSafe(work(worker_cancel)).catch_unwind().await {
                Ok(result) => result,
                Err(_) => {
                    let error = task_error();
                    owner.record_failure(FailureStage::BridgeCleanup, &error);
                    Err(error)
                }
            }
        });
        Ok(async move {
            struct CancelOnDrop {
                cancel: weft_core::CancellationToken,
                armed: bool,
            }
            impl Drop for CancelOnDrop {
                fn drop(&mut self) {
                    if self.armed {
                        self.cancel.cancel();
                    }
                }
            }
            let mut drop_guard = CancelOnDrop {
                cancel,
                armed: true,
            };
            let result = task.wait().await.map_err(|_| task_error())?;
            drop_guard.armed = false;
            result
        }
        .boxed())
    }
}

#[derive(uniffi::Object)]
pub struct MountBridge {
    inner: Arc<Inner>,
}

impl MountBridge {
    pub(crate) fn new(client: MountClient, info: MountInfo) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(Inner {
                client,
                info: Mutex::new(info),
                state: Mutex::new(State::default()),
                changed: Notify::new(),
                close_slots: Arc::new(Semaphore::new(MAX_CLOSE_CONCURRENCY)),
                reclaim_slots: Arc::new(Semaphore::new(MAX_RECLAIM_CONCURRENCY)),
                directory_cleanup_slots: Arc::new(Semaphore::new(MAX_DIRECTORY_CLEANUP_CONCURRENCY)),
            }),
        })
    }
    async fn owned<T, F>(&self, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        self.inner.owned(false, work)?.await
    }
    async fn owned_cancellable<T, F>(&self, lane: Lane, work: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(weft_core::CancellationToken) -> BoxFuture<'static, Result<T>> + Send + 'static,
    {
        self.inner.owned_cancellable(lane, work)?.await
    }
}

/// Resource URLs carry only a numeric loopback origin plus explicit credentials
/// and mount identity. Credentials never become Debug output or a request path.
fn resource(value: &str, expected: &FileSystemType) -> Result<(String, String, String)> {
    let parsed =
        url::Url::parse(value).map_err(|_| MountError::invalid("invalid mount resource URL"))?;
    bound(
        parsed.scheme() == expected.as_str()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.fragment().is_none()
            && matches!(parsed.path(), "" | "/"),
    )?;
    let address: std::net::IpAddr = parsed
        .host_str()
        .ok_or_else(|| MountError::invalid("missing loopback host"))?
        .trim_matches(['[', ']'])
        .parse()
        .map_err(|_| MountError::invalid("numeric loopback host required"))?;
    bound(address.is_loopback())?;
    let port = parsed
        .port()
        .filter(|v| *v != 0)
        .ok_or_else(|| MountError::invalid("explicit port required"))?;
    let mut token = None;
    let mut mount = None;
    for (key, value) in parsed.query_pairs() {
        let slot = match key.as_ref() {
            "token" => &mut token,
            "mount" => &mut mount,
            _ => return Err(MountError::invalid("unknown resource parameter")),
        };
        if slot.replace(value.into_owned()).is_some() {
            return Err(MountError::invalid("duplicate resource parameter"));
        }
    }
    let token = token.ok_or_else(|| MountError::invalid("missing resource credential"))?;
    let mount = mount.ok_or_else(|| MountError::invalid("missing mount identity"))?;
    bound(!mount.is_empty() && mount.len() <= 128)?;
    let authority = match address {
        std::net::IpAddr::V4(v) => format!("{v}:{port}"),
        std::net::IpAddr::V6(v) => format!("[{v}]:{port}"),
    };
    Ok((format!("http://{authority}/"), token, mount))
}

#[uniffi::export]
impl MountBridge {
    #[uniffi::constructor]
    pub async fn connect(
        resource_url: String,
        filesystem_type: String,
        process: ExtensionProcess,
    ) -> Result<Arc<Self>> {
        let expected = FileSystemType::parse(filesystem_type)?;
        let (origin, token, mount_id) = resource(&resource_url, &expected)?;
        let client = MountClient::authenticated_loopback(&origin, &token)?;
        // Construction also belongs to Rust once accepted; an observer cannot
        // interrupt bootstrap halfway through registration of the real process.
        weft_core::spawn(async move {
            let info = client
                .bootstrap(BootstrapRequest {
                    mount_id: mount_id.clone(),
                    process,
                })
                .await?;
            if info.session.mount_id != mount_id {
                return Err(stale());
            }
            Ok(Self::new(client, info))
        })
        .wait()
        .await
        .map_err(|_| task_error())?
    }

    pub fn info(&self) -> MountInfo {
        lock(&self.inner.info).clone()
    }
    pub async fn bootstrap(&self) -> Result<MountInfo> {
        Ok(self.info())
    }
    pub fn cached_statistics(&self) -> VolumeStatistics {
        lock(&self.inner.info).statistics.clone()
    }
    pub async fn native_ready(&self) -> Result<()> {
        let inner = self.inner.clone();
        self.owned(async move { inner.client.native_ready(inner.session()).await })
            .await
    }
    /// Only the external supervisor calls this after proving OS mount success.
    pub async fn attach(&self, request: AttachRequest) -> Result<MountInfo> {
        let inner = self.inner.clone();
        self.owned(async move {
            let value = inner.client.attach(request).await?;
            if value.session != inner.session() {
                return Err(stale());
            }
            *lock(&inner.info) = value.clone();
            Ok(value)
        })
        .await
    }
    pub async fn statistics(&self) -> Result<VolumeStatistics> {
        let inner = self.inner.clone();
        self.owned(async move {
            let value = inner.client.statistics(inner.session()).await?;
            lock(&inner.info).statistics = value.clone();
            Ok(value)
        })
        .await
    }

    pub async fn watch_live_directories(&self, after: u64) -> Result<NativeDirectoryChanges> {
        let inner = self.inner.clone();
        self.owned_cancellable(Lane::Metadata, move |cancel| {
            async move {
                let change = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(cancelled()),
                    result = inner.client.watch_live_directories(WatchLiveDirectoriesRequest {
                        session: inner.session(),
                        after,
                    }) => result?,
                };
                let native_ids = if change.revision != after && change.first_alias != 0 {
                    lock(&inner.state)
                        .items
                        .iter()
                        .filter(|(_, item)| {
                            item.kind == EntryKind::Directory
                                && (item.identity.occurrence_id >= change.first_alias
                                    || change.roots.contains(&item.identity.occurrence_id))
                        })
                        .map(|(&id, _)| id)
                        .collect()
                } else {
                    Vec::new()
                };
                Ok(NativeDirectoryChanges {
                    revision: change.revision,
                    native_ids,
                })
            }
            .boxed()
        })
        .await
    }
    pub async fn synchronize(&self) -> Result<()> {
        let inner = self.inner.clone();
        self.owned(async move { inner.client.synchronize(inner.session()).await })
            .await
    }

    /// Native admission is already stopped. Retained replies continue until
    /// their actual completion; transport is closed only after host detach.
    pub async fn detach(&self) -> Result<()> {
        let completion = {
            let mut state = lock(&self.inner.state);
            if let Some(done) = &state.close {
                done.clone()
            } else {
                state.stopping = true;
                let inner = self.inner.clone();
                let task = weft_core::spawn(async move {
                    inner.drained().await;
                    // Escaped native handlers have finished. Unclaimed query
                    // DTOs (including dropped observers) no longer need a pin.
                    inner.release_unclaimed_retains();
                    let _ = inner.drain_retains().await;
                    let directory_leases: Vec<_> = lock(&inner.state)
                        .directory_callbacks
                        .keys()
                        .cloned()
                        .collect();
                    for lease_id in directory_leases {
                        let result = inner
                            .client
                            .end_directory(EndDirectoryRequest {
                                session: inner.session(),
                                lease_id: lease_id.clone(),
                            })
                            .await;
                        let mut state = lock(&inner.state);
                        match result {
                            Ok(()) => {
                                state.directory_callbacks.remove(&lease_id);
                            }
                            Err(error) => state
                                .reply_failure
                                .record(FailureStage::BridgeCleanup, error),
                        }
                    }
                    let detached = inner.client.detach(inner.session()).await;
                    // Host failure must stay observable; do not close the only
                    // completion transport before successful host drain.
                    if detached.is_ok() {
                        let items: Vec<_> = lock(&inner.state).items.values().cloned().collect();
                        for item in items {
                            item.close_epoch.fetch_add(1, Ordering::AcqRel);
                            let mut io = item.io.lock().await;
                            io.closed = true;
                            io.pending_read_open = None;
                            io.read = None;
                            io.write = None;
                        }
                        {
                            let mut state = lock(&inner.state);
                            state.detached = true;
                            state.retains.clear();
                            state.releases.clear();
                            state.unadopted = 0;
                        }
                        inner.client.close_transport().await;
                    }
                    let native = lock(&inner.state).reply_failure.error();
                    match (native, detached) {
                        (Some(error), _) => Err(error),
                        (None, result) => result,
                    }
                });
                let done = Owned::observe(
                    async move { task.wait().await.map_err(|_| task_error())? },
                    || Err(task_error()),
                );
                state.close = Some(done.clone());
                done
            }
        };
        completion.await
    }

    /// Explicit abnormal-disconnect notification, never a success substitute for
    /// reply completion. The host retains its error and pending registry slots.
    pub async fn disconnect(&self) -> Result<()> {
        let inner = self.inner.clone();
        lock(&inner.state).stopping = true;
        weft_core::spawn(async move { inner.client.disconnect(inner.session()).await })
            .wait()
            .await
            .map_err(|_| task_error())?
    }

    pub async fn capture_callback(&self, actual: ActualCallback) -> Result<Option<CallbackTicket>> {
        let inner = self.inner.clone();
        self.inner
            .owned(true, async move {
                inner
                    .client
                    .capture_callback(CaptureCallbackRequest {
                        session: inner.session(),
                        actual,
                    })
                    .await
            })?
            .await
    }

    #[uniffi::method(callback(path = "argument[2]", retention = retained, threading = may_cross_thread, reentrancy = allowed))]
    pub fn callback(
        &self,
        ticket: CallbackTicket,
        actual: ActualCallback,
        reply: Arc<dyn NativeReply>,
    ) -> Result<Arc<ReplyTask>> {
        let inner = self.inner.clone();
        let begin = BeginCallbackRequest {
            session: inner.session(),
            reply_id: uuid(),
            ticket,
            actual,
        };
        begin.validate()?;
        let work = self.inner.owned(true, async move {
            let mut failures = ReplyFailures::default();
            let fetched = match inner.reserve_retain() {
                Err(error) => Err(error),
                Ok(reservation) => match inner.client.begin_callback(begin.clone()).await {
                    Ok(delivery) => {
                        let retained = match &delivery {
                            CallbackDelivery::Applied { mutation, .. } => {
                                reservation.receive(&mutation.item).and_then(|()| {
                                    let result = check_native_mutation(&begin.actual, mutation);
                                    if result.is_err() {
                                        inner.release_snapshot(&mutation.item);
                                    }
                                    result
                                })
                            }
                            CallbackDelivery::Failed { .. } => Ok(()),
                        };
                        retained.map(|()| delivery)
                    }
                    Err(error) => Err(error),
                },
            };
            let delivery = match &fetched {
                Ok(delivery) => delivery.clone(),
                Err(error) => {
                    failures.record(FailureStage::Begin, error.clone());
                    inner.record_failure(FailureStage::Begin, error);
                    CallbackDelivery::Failed {
                        error: error.clone(),
                    }
                }
            };
            // Await the foreign future itself. Creating it is not native drain.
            let native = AssertUnwindSafe(async { reply.deliver(delivery).await })
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(task_error()));
            drop(reply);
            if let Err(error) = &native {
                failures.record(FailureStage::NativeReply, error.clone());
                inner.record_failure(FailureStage::NativeReply, error);
            }
            if let Ok(CallbackDelivery::Applied { mutation, .. }) = &fetched {
                // A foreign throw before retain/select must still release the
                // incoming token. Adopted native owners keep their original pin.
                inner.release_snapshot(&mutation.item);
            }
            let released = inner.drain_retains().await;
            if let Err(error) = &released {
                failures.record(FailureStage::RetainDrain, error.clone());
                inner.record_failure(FailureStage::RetainDrain, error);
            }
            let outcome = match failures.error() {
                Some(error) => NativeReplyOutcome::Failed { error },
                None => NativeReplyOutcome::Replied,
            };
            let completed = inner
                .client
                .complete_callback(CompleteCallbackRequest { begin, outcome })
                .await;
            if let Err(error) = &completed {
                failures.record(FailureStage::Complete, error.clone());
                inner.record_failure(FailureStage::Complete, error);
            }
            // Replied means the real positive OR negative native block and its
            // cleanup completed. Only the host's typed slot/Task may accept a
            // logical rejection; ordinary SQL failures still fail Complete.
            // No failure is inferred from or forgiven by DTO error code/text.
            failures.error().map_or(Ok(()), Err)
        })?;
        Ok(Arc::new(ReplyTask {
            completion: Owned::observe(work, || Err(task_error())),
        }))
    }
}
