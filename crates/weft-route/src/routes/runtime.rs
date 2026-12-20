use super::{
    CancellationToken, ProviderCapacity, RemoteRouteEngineHandle, RouteCatalog, RouteCatalogState,
    RouteClient, RouteEndpoint, RouteEngineConfig, RouteEngineLauncher, RouteError, RouteLease,
    engine::{Engine, EngineSource},
};
use crate::storage::{MAX_ROUTE_REQUESTS, RouteStore, RouteStoreError, validate_route_id};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::PathBuf,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use weft_core::service::{Owner, OwnerCloseHook, StorageFuture};

pub const MAX_QUEUED_LEASES: usize = 128;
const RECENT_CLAIM_WINDOW: usize = (MAX_ROUTE_REQUESTS / 2) as usize;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteSelection {
    Direct,
    Node(String),
    Pool(String),
}
#[derive(Clone, Debug)]
pub struct AcquireRoute {
    pub plugin_id: String,
    pub request_id: String,
    pub attempt: u64,
    pub selection: RouteSelection,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteStatus {
    /// Highest reserved generation; existing leases retain their original generation.
    pub generation: u64,
    pub active_leases: usize,
    pub queued_leases: usize,
    pub draining: bool,
    pub closed: bool,
    pub failure: Option<RouteError>,
}

/// Route lease detached from a host's [`RouteRuntime`] so active proxy
/// connections survive host handoff/exit and are cleaned up once the transfer
/// settles.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DetachedRouteLease {
    pub lease: RouteLease,
    pub engine_pid: Option<u32>,
    pub engine_pgid: Option<u32>,
    pub directory: Option<PathBuf>,
    pub extra_socket_dir: Option<PathBuf>,
    #[serde(default)]
    pub trusted_root: Option<PathBuf>,
    #[serde(default)]
    pub marker_token: Option<String>,
    #[serde(default)]
    pub process_start_id: Option<String>,
    #[serde(default)]
    pub remote_engine: Option<RemoteRouteEngineHandle>,
}

impl DetachedRouteLease {
    /// Safely terminate the detached proxy engine (if any) and remove its
    /// verified private generation directories. Fails closed if process
    /// identity or ownership markers cannot be verified. Idempotent if already
    /// exited or removed.
    pub async fn cleanup(&self) {
        self.cleanup_with_launcher(None).await;
    }

    /// Safely terminate the detached proxy engine (using `launcher` when a
    /// [`RemoteRouteEngineHandle`] is attached) and remove its verified private
    /// generation directories.
    pub async fn cleanup_with_launcher(&self, launcher: Option<&dyn RouteEngineLauncher>) {
        super::engine::cleanup_detached(self, launcher).await;
    }

    /// Blocking counterpart to [`Self::cleanup`] for synchronous teardown paths.
    pub fn cleanup_blocking(&self) {
        super::engine::cleanup_detached_blocking(self);
    }
}

/// Armed ownership guard for transferring a [`DetachedRouteLease`] across the
/// actor oneshot channel. If the caller cancels `detach_for_handoff` after the
/// actor sends the reply (dropping the oneshot receiver before consuming it),
/// `Drop` triggers detached cleanup instead of orphaning the proxy process.
struct PendingDetachedLease {
    lease: Option<DetachedRouteLease>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
}

impl PendingDetachedLease {
    fn armed(lease: DetachedRouteLease, launcher: Option<Arc<dyn RouteEngineLauncher>>) -> Self {
        Self {
            lease: Some(lease),
            launcher,
        }
    }

    fn into_lease(mut self) -> DetachedRouteLease {
        self.lease
            .take()
            .expect("pending detached lease already consumed")
    }
}

impl Drop for PendingDetachedLease {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            let launcher = self.launcher.take();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    lease.cleanup_with_launcher(launcher.as_deref()).await;
                });
            } else {
                if let (Some(launcher), Some(remote)) =
                    (launcher.as_ref(), lease.remote_engine.as_ref())
                {
                    launcher.start_stop(remote);
                }
                std::thread::spawn(move || {
                    lease.cleanup_blocking();
                });
            }
        }
    }
}

/// Dropping a permit revokes its clients. Explicit proxy release also reaps its
/// dedicated engine, including outbound handshakes absent from the controller tracker.
pub struct RoutePermit {
    lease: RouteLease,
    cancellation: CancellationToken,
    release: Option<mpsc::Sender<Command>>,
}
impl RoutePermit {
    pub fn lease(&self) -> &RouteLease {
        &self.lease
    }
    pub fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }
    pub fn client(&self) -> Result<RouteClient, weft_route_client::RouteClientError> {
        RouteClient::new(self.lease.clone(), self.cancellation.clone())
    }
    pub async fn release(self) -> Result<(), RouteError> {
        self.release_inner(false).await
    }
    /// Release the lease and retire its persisted attempt fence once reaped.
    /// Safe only for single-shot ephemeral requests whose `request_id` cannot be
    /// replayed after completion.
    pub async fn release_and_retire(self) -> Result<(), RouteError> {
        self.release_inner(true).await
    }
    /// Detach the active lease from the host runtime for rolling handoff without
    /// cancelling the lease or terminating its proxy engine. The caller becomes
    /// responsible for invoking [`DetachedRouteLease::cleanup`] once the
    /// transferred work settles.
    pub async fn detach_for_handoff(mut self) -> Result<DetachedRouteLease, RouteError> {
        let tx = self
            .release
            .as_ref()
            .ok_or(RouteError::Unavailable)?
            .clone();
        let (reply, receive) = oneshot::channel();
        tx.send(Command::DetachForHandoff {
            id: self.lease.lease_id.clone(),
            reply,
        })
        .await
        .map_err(|_| RouteError::Unavailable)?;
        // Command is queued for the actor; disarm Drop so it neither cancels the
        // lease nor races with a Release command. If this future is cancelled
        // before receiving the reply, `PendingDetachedLease::drop` (or the
        // actor's send-error path) cleans up the detached proxy automatically.
        self.release = None;
        receive
            .await
            .map_err(|_| RouteError::Unavailable)?
            .map(PendingDetachedLease::into_lease)
    }
    async fn release_inner(mut self, retire: bool) -> Result<(), RouteError> {
        self.cancellation.cancel();
        let Some(tx) = self.release.take() else {
            return Ok(());
        };
        let (reply, receive) = oneshot::channel();
        let retire = retire.then(|| {
            (
                self.lease.plugin_id.clone(),
                self.lease.request_id.clone(),
                self.lease.attempt,
            )
        });
        tx.send(Command::Release {
            id: self.lease.lease_id.clone(),
            retire,
            reply: Some(reply),
        })
        .await
        .map_err(|_| RouteError::Unavailable)?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }
}
impl Drop for RoutePermit {
    fn drop(&mut self) {
        if let Some(tx) = self.release.take() {
            self.cancellation.cancel();
            let _ = tx.try_send(Command::Release {
                id: self.lease.lease_id.clone(),
                retire: None,
                reply: None,
            });
        }
    }
}

pub struct RouteRuntime {
    tx: mpsc::Sender<Command>,
    admission: Arc<Semaphore>,
    stop: CancellationToken,
    claim_seq: Arc<AtomicU64>,
    status: watch::Receiver<RouteStatus>,
    done: weft_core::task::Owned<Result<(), RouteError>>,
}

struct Pending {
    request: AcquireRoute,
    cancellation: CancellationToken,
    reply: oneshot::Sender<Result<RoutePermit, RouteError>>,
    _admission: OwnedSemaphorePermit,
}
struct Active {
    lease: RouteLease,
    cancellation: CancellationToken,
    caller: CancellationToken,
}
enum Command {
    Acquire(Pending),
    Release {
        id: String,
        retire: Option<(String, String, u64)>,
        reply: Option<oneshot::Sender<Result<(), RouteError>>>,
    },
    DetachForHandoff {
        id: String,
        reply: oneshot::Sender<Result<PendingDetachedLease, RouteError>>,
    },
    RetireAttempt {
        plugin_id: String,
        request_id: String,
        max_attempt: u64,
        reply: oneshot::Sender<Result<bool, RouteError>>,
    },
    PruneAttempts {
        keep: Vec<(String, String)>,
        watermark: u64,
        reply: oneshot::Sender<Result<u64, RouteError>>,
    },
    Stage(RouteCatalog, oneshot::Sender<Result<(), RouteError>>),
    Import {
        subscription_id: String,
        url: String,
        bytes: Vec<u8>,
        first_port: u16,
        reply: oneshot::Sender<Result<(), RouteError>>,
    },
    Pool(super::RoutePool, oneshot::Sender<Result<(), RouteError>>),
    Enable(String, bool, oneshot::Sender<Result<(), RouteError>>),
    Reload(oneshot::Sender<Result<(), RouteError>>),
    Watch(
        String,
        oneshot::Sender<Result<CancellationToken, RouteError>>,
    ),
}

impl RouteRuntime {
    fn prepare(
        owner: &Arc<Owner>,
        options: Option<EngineSource>,
        launcher: Option<Arc<dyn RouteEngineLauncher>>,
        capacity: ProviderCapacity,
    ) -> (
        Arc<Self>,
        oneshot::Receiver<Result<(), RouteError>>,
        impl std::future::Future<Output = ()> + Send + use<>,
    ) {
        let (tx, rx) = mpsc::channel(MAX_QUEUED_LEASES);
        let (status_tx, status) = watch::channel(RouteStatus {
            generation: 0,
            active_leases: 0,
            queued_leases: 0,
            draining: false,
            closed: false,
            failure: None,
        });
        let (ready_tx, ready) = oneshot::channel();
        let stop = CancellationToken::new();
        let (done_tx, done) =
            weft_core::task::Owned::channel(weft_core::CancellationToken::new(), || {
                Err(RouteError::Engine)
            });
        let claim_seq = Arc::new(AtomicU64::new(0));
        let runtime = Arc::new(Self {
            tx: tx.clone(),
            admission: Arc::new(Semaphore::new(MAX_QUEUED_LEASES)),
            stop: stop.clone(),
            claim_seq: claim_seq.clone(),
            status,
            done,
        });
        let owner = Arc::downgrade(owner);
        let worker = async move {
            let mut actor = Actor {
                owner,
                options,
                launcher,
                capacity,
                tx: tx.downgrade(),
                rx,
                stop,
                state: None,
                admission_suspended: false,
                validation: None,
                engines: BTreeMap::new(),
                failure: None,
                finished: VecDeque::new(),
                active: BTreeMap::new(),
                pending: VecDeque::new(),
                claim_seq,
                evicted_through_seq: 0,
                recent_claims: VecDeque::new(),
                recent_seq: HashMap::new(),
                status: status_tx,
            };
            let initialized = actor.rebuild().await;
            let _ = ready_tx.send(initialized.clone());
            let result = match initialized {
                Ok(()) => actor.run().await,
                Err(error) => Err(error),
            };
            let result = match result {
                Err(RouteError::Cancelled) if actor.stop.is_cancelled() => Ok(()),
                result => result,
            };
            actor.stop.cancel();
            for (_, lease) in std::mem::take(&mut actor.active) {
                lease.cancellation.cancel();
            }
            for pending in actor.pending.drain(..) {
                let _ = pending.reply.send(Err(RouteError::Cancelled));
            }
            actor.rx.close();
            // Dropping queued commands releases admission and wakes every waiting response.
            while actor.rx.try_recv().is_ok() {}
            let shutdown = actor.close_engines().await;
            let result = shutdown.and(result).and(actor.failure.map_or(Ok(()), Err));
            actor.status.send_modify(|status| {
                status.closed = true;
                status.active_leases = 0;
                status.queued_leases = 0;
                status.failure = result.clone().err();
            });
            done_tx.finish(result);
        };
        (runtime, ready, worker)
    }

    pub async fn acquire(
        &self,
        request: AcquireRoute,
        cancellation: CancellationToken,
    ) -> Result<RoutePermit, RouteError> {
        let cancellation = cancellation.child_token();
        let cancelled_on_drop = cancellation.clone().drop_guard();
        validate_route_id(&request.plugin_id)?;
        validate_route_id(&request.request_id)?;
        if request.attempt == 0 || request.attempt > i64::MAX as u64 {
            return Err(RouteError::Invalid);
        }
        match &request.selection {
            RouteSelection::Direct => {}
            RouteSelection::Node(id) | RouteSelection::Pool(id) => validate_route_id(id)?,
        }
        let admission = self
            .admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| RouteError::Capacity)?;
        let (reply, receive) = oneshot::channel();
        let pending = Pending {
            request,
            cancellation: cancellation.clone(),
            reply,
            _admission: admission,
        };
        tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(RouteError::Unavailable),
            _ = cancellation.cancelled() => return Err(RouteError::Cancelled),
            result = self.tx.send(Command::Acquire(pending)) => result.map_err(|_| RouteError::Unavailable)?,
        }
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => Err(RouteError::Unavailable),
            _ = cancellation.cancelled() => Err(RouteError::Cancelled),
            result = receive => result.map_err(|_| RouteError::Unavailable)?,
        };
        if result.is_ok() {
            let _ = cancelled_on_drop.disarm();
        }
        result
    }

    pub async fn stage_catalog(&self, catalog: RouteCatalog) -> Result<(), RouteError> {
        catalog.validate()?;
        let (reply, receive) = oneshot::channel();
        self.send(Command::Stage(catalog, reply)).await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    /// Parsing and catalog replacement are serialized with pool changes and stop operations.
    /// Hosts without an engine store imported nodes disabled, preserving the direct switch.
    pub async fn import_subscription(
        &self,
        subscription_id: String,
        url: String,
        bytes: Vec<u8>,
        first_port: u16,
    ) -> Result<(), RouteError> {
        if bytes.len() > super::MAX_SUBSCRIPTION_BYTES {
            return Err(RouteError::Invalid);
        }
        let (reply, receive) = oneshot::channel();
        self.send(Command::Import {
            subscription_id,
            url,
            bytes,
            first_port,
            reply,
        })
        .await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    pub async fn put_pool(&self, pool: super::RoutePool) -> Result<(), RouteError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Pool(pool, reply)).await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    pub async fn set_enabled(&self, node_id: String, enabled: bool) -> Result<(), RouteError> {
        validate_route_id(&node_id)?;
        let (reply, receive) = oneshot::channel();
        self.send(Command::Enable(node_id, enabled, reply)).await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    /// Re-read the committed route catalog from storage and reconcile in-memory
    /// active/candidate state and live engines with it. Call after re-promoting
    /// a previously demoted host so subsequent edits never overwrite another
    /// writer's committed catalog.
    pub async fn reload_from_store(&self) -> Result<(), RouteError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Reload(reply)).await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    pub async fn release(&self, lease_id: String) -> Result<(), RouteError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Release {
            id: lease_id,
            retire: None,
            reply: Some(reply),
        })
        .await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    /// IPC consumers must forward this revocation to the RouteClient token.
    pub async fn watch_lease(&self, lease_id: String) -> Result<CancellationToken, RouteError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::Watch(lease_id, reply)).await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    /// Retire a persisted route attempt fence after the owning request has permanently settled.
    /// Never removes an attempt belonging to a currently active lease or a newer attempt number.
    pub async fn retire_attempt(
        &self,
        plugin_id: String,
        request_id: String,
        max_attempt: u64,
    ) -> Result<bool, RouteError> {
        validate_route_id(&plugin_id)?;
        validate_route_id(&request_id)?;
        if max_attempt == 0 || max_attempt > i64::MAX as u64 {
            return Err(RouteError::Invalid);
        }
        let (reply, receive) = oneshot::channel();
        self.send(Command::RetireAttempt {
            plugin_id,
            request_id,
            max_attempt,
            reply,
        })
        .await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    /// Snapshot the monotonic claim watermark before building a `keep` list for
    /// [`Self::prune_attempts_except`] so any attempt claimed during that scan is protected.
    pub fn attempt_watermark(&self) -> u64 {
        self.claim_seq.load(Ordering::Acquire)
    }

    /// Reclaim persisted route attempt fences except `keep`, any currently active or queued
    /// leases, and any attempts claimed after `watermark`.
    /// Fails closed (`Ok(0)`) if more than `MAX_ROUTE_REQUESTS / 2` claims elapsed since `watermark`.
    pub async fn prune_attempts_except(
        &self,
        keep: Vec<(String, String)>,
        watermark: u64,
    ) -> Result<u64, RouteError> {
        let (reply, receive) = oneshot::channel();
        self.send(Command::PruneAttempts {
            keep,
            watermark,
            reply,
        })
        .await?;
        receive.await.map_err(|_| RouteError::Unavailable)?
    }

    async fn send(&self, command: Command) -> Result<(), RouteError> {
        tokio::select! { biased;
            _ = self.stop.cancelled() => Err(RouteError::Unavailable),
            result = self.tx.send(command) => result.map_err(|_| RouteError::Unavailable),
        }
    }
    pub fn status(&self) -> watch::Receiver<RouteStatus> {
        self.status.clone()
    }
    pub fn begin_close(&self) {
        self.stop.cancel();
    }
    pub async fn close(&self) -> Result<(), RouteError> {
        self.begin_close();
        self.done.wait().await
    }
    pub async fn failure(&self) -> RouteError {
        let mut status = self.status.clone();
        loop {
            let snapshot = status.borrow_and_update().clone();
            if let Some(error) = snapshot.failure {
                return error;
            }
            if snapshot.closed {
                return futures::future::pending().await;
            }
            if status.changed().await.is_err() {
                return RouteError::Engine;
            }
        }
    }
}
impl Drop for RouteRuntime {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn has_enabled_proxy(catalog: &RouteCatalog) -> bool {
    catalog.nodes.iter().any(|node| node.enabled)
}

fn requires_engine(state: &RouteCatalogState) -> bool {
    // Even a disabled candidate must not mask an active proxy configuration.
    has_enabled_proxy(&state.active) || state.candidate.as_ref().is_some_and(has_enabled_proxy)
}

struct Actor {
    capacity: ProviderCapacity,
    owner: Weak<Owner>,
    options: Option<EngineSource>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
    tx: mpsc::WeakSender<Command>,
    rx: mpsc::Receiver<Command>,
    stop: CancellationToken,
    state: Option<RouteCatalogState>,
    admission_suspended: bool,
    validation: Option<Engine>,
    engines: BTreeMap<String, Engine>,
    failure: Option<RouteError>,
    finished: VecDeque<(String, Result<(), RouteError>)>,
    active: BTreeMap<String, Active>,
    pending: VecDeque<Pending>,
    claim_seq: Arc<AtomicU64>,
    evicted_through_seq: u64,
    recent_claims: VecDeque<(String, String)>,
    recent_seq: HashMap<(String, String), u64>,
    status: watch::Sender<RouteStatus>,
}
impl Actor {
    fn owner(&self) -> Result<Arc<Owner>, RouteError> {
        self.owner.upgrade().ok_or(RouteError::Unavailable)
    }

    async fn rebuild(&mut self) -> Result<(), RouteError> {
        if !self.active.is_empty() {
            return Err(RouteError::Invalid);
        }
        if self.stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let state = self
            .owner()?
            .storage_changed(|store| {
                Box::pin(async move {
                    let result = store.route_reserve_generation().await;
                    let changed = result.is_ok();
                    Ok((result, changed))
                })
            })
            .await
            .map_err(|_| {
                if self.stop.is_cancelled() {
                    RouteError::Cancelled
                } else {
                    RouteError::Storage
                }
            })??;
        self.state = Some(state.clone());
        self.publish();
        self.close_engines().await?;
        // Validation runs only after every lease process has been reaped. It is
        // not retained as a pool or used to serve a subsequent business request.
        let catalog = state.candidate.as_ref().unwrap_or(&state.active);
        if self.options.is_none() && requires_engine(&state) {
            return Err(RouteError::Unavailable);
        }
        if let Some(options) = &self.options
            && !catalog.nodes.is_empty()
        {
            self.validation = Some(
                options
                    .start_validation(self.launcher.as_ref(), catalog, &self.stop)
                    .await?,
            );
            self.close_engines().await?;
        }
        if self.stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let state = self
            .owner()?
            .storage_changed(move |store| {
                Box::pin(async move {
                    let result = store.route_activate_catalog(&state).await;
                    let changed = result.is_ok();
                    Ok((result, changed))
                })
            })
            .await
            .map_err(|_| {
                if self.stop.is_cancelled() {
                    RouteError::Cancelled
                } else {
                    RouteError::Storage
                }
            })??;
        self.state = Some(state);
        self.publish();
        Ok(())
    }

    fn publish(&self) {
        self.status.send_modify(|status| {
            status.generation = self.state.as_ref().map_or(0, |state| state.generation);
            status.draining = self
                .state
                .as_ref()
                .is_some_and(|state| state.candidate.is_some());
            status.active_leases = self.active.len();
            status.queued_leases = self.pending.len();
        });
    }

    async fn run(&mut self) -> Result<(), RouteError> {
        let mut tick = tokio::time::interval(Duration::from_millis(25));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Ok(()),
                _ = tick.tick() => {},
                command = self.rx.recv() => match command {
                    Some(command) => self.handle(command).await?,
                    None => return Ok(()),
                },
            }
            if self.stop.is_cancelled() {
                return Ok(());
            }
            let mut exited = Vec::new();
            for (id, engine) in &mut self.engines {
                if !matches!(engine.exited().await, Ok(false)) {
                    exited.push(id.clone());
                }
            }
            for id in exited {
                self.reap_lease(&id, false).await?;
                self.record_failure(RouteError::Engine);
            }
            let cancelled: Vec<_> = self
                .active
                .iter()
                .filter(|(_, active)| {
                    active.cancellation.is_cancelled() || active.caller.is_cancelled()
                })
                .map(|(id, _)| id.clone())
                .collect();
            for id in cancelled {
                if let Err(error) = self.release(&id).await {
                    if error == RouteError::Shutdown {
                        return Err(error);
                    }
                    self.record_failure(error);
                }
            }
            self.pending.retain(|pending| {
                !pending.reply.is_closed() && !pending.cancellation.is_cancelled()
            });
            if !self.admission_suspended
                && self
                    .state
                    .as_ref()
                    .is_some_and(|state| state.candidate.is_some())
                && self.active.is_empty()
            {
                self.rebuild().await?;
            }
            if !self.admission_suspended
                && self
                    .state
                    .as_ref()
                    .is_some_and(|state| state.candidate.is_none())
            {
                self.schedule().await?;
            }
            self.publish();
        }
    }

    async fn handle(&mut self, command: Command) -> Result<(), RouteError> {
        match command {
            Command::Acquire(pending) => {
                if self.admission_suspended
                    || (self.options.is_none()
                        && pending.request.selection != RouteSelection::Direct)
                {
                    let _ = pending.reply.send(Err(RouteError::Unavailable));
                } else {
                    self.pending.push_back(pending);
                }
            }
            Command::Release { id, retire, reply } => {
                let result = self.release(&id).await;
                let fatal = matches!(result, Err(RouteError::Shutdown | RouteError::Storage));
                if let Err(error) = &result {
                    self.record_failure(error.clone());
                }
                if fatal {
                    self.fail_closed().await;
                }
                let final_result = if result.is_ok()
                    && let Some((plugin_id, request_id, max_attempt)) = retire
                {
                    self.retire_attempt(&plugin_id, &request_id, max_attempt)
                        .await
                        .map(|_| ())
                } else {
                    result.clone()
                };
                if let Some(reply) = reply {
                    let _ = reply.send(final_result);
                }
                if fatal {
                    result?;
                }
            }
            Command::DetachForHandoff { id, reply } => {
                let already_cancelled = self.active.get(&id).is_some_and(|active| {
                    active.cancellation.is_cancelled() || active.caller.is_cancelled()
                });
                if reply.is_closed() || already_cancelled {
                    let result = self.release(&id).await;
                    let fatal = matches!(result, Err(RouteError::Shutdown | RouteError::Storage));
                    if let Err(error) = &result {
                        self.record_failure(error.clone());
                    }
                    if fatal {
                        self.fail_closed().await;
                    }
                    let _ = reply.send(Err(RouteError::Unavailable));
                    if fatal {
                        result?;
                    }
                    return Ok(());
                }
                let launcher = self.launcher.clone();
                let result = self
                    .detach_for_handoff(&id)
                    .map(|detached| PendingDetachedLease::armed(detached, launcher.clone()));
                if let Err(Ok(pending)) = reply.send(result) {
                    let detached = pending.into_lease();
                    tokio::spawn(async move {
                        detached.cleanup_with_launcher(launcher.as_deref()).await;
                    });
                }
            }
            Command::RetireAttempt {
                plugin_id,
                request_id,
                max_attempt,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                let result = self
                    .retire_attempt(&plugin_id, &request_id, max_attempt)
                    .await;
                let _ = reply.send(result);
            }
            Command::PruneAttempts {
                keep,
                watermark,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                let result = self.prune_attempts(keep, watermark).await;
                let _ = reply.send(result);
            }
            Command::Watch(id, reply) => {
                let _ = reply.send(
                    self.active
                        .get(&id)
                        .map(|active| active.cancellation.clone())
                        .ok_or(RouteError::Unavailable),
                );
            }
            Command::Stage(catalog, reply) => {
                if reply.is_closed() {
                    return Ok(());
                }
                let result = if self.admission_suspended {
                    Err(RouteError::Unavailable)
                } else {
                    self.stage(catalog).await
                };
                let _ = reply.send(result);
            }
            Command::Import {
                subscription_id,
                url,
                bytes,
                first_port,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                if self.admission_suspended {
                    let _ = reply.send(Err(RouteError::Unavailable));
                    return Ok(());
                }
                let state = self.state.as_ref().ok_or(RouteError::Storage)?;
                let catalog = super::parse_subscription(
                    state.candidate.as_ref().unwrap_or(&state.active),
                    &subscription_id,
                    &url,
                    &bytes,
                    first_port,
                );
                let result = match catalog {
                    Ok(mut catalog) => {
                        if self.options.is_none() {
                            for node in &mut catalog.nodes {
                                if node.subscription_id == subscription_id {
                                    node.enabled = false;
                                }
                            }
                        }
                        self.stage(catalog).await
                    }
                    Err(error) => Err(error),
                };
                let _ = reply.send(result);
            }
            Command::Pool(pool, reply) => {
                if reply.is_closed() {
                    return Ok(());
                }
                if self.admission_suspended {
                    let _ = reply.send(Err(RouteError::Unavailable));
                    return Ok(());
                }
                let state = self.state.as_ref().ok_or(RouteError::Storage)?;
                let mut catalog = state.candidate.as_ref().unwrap_or(&state.active).clone();
                catalog.pools.retain(|prior| prior.id != pool.id);
                catalog.pools.push(pool);
                let result = self.stage(catalog).await;
                let _ = reply.send(result);
            }
            Command::Enable(id, enabled, reply) => {
                if reply.is_closed() {
                    return Ok(());
                }
                if self.admission_suspended {
                    let _ = reply.send(Err(RouteError::Unavailable));
                    return Ok(());
                }
                let result = self.enable(&id, enabled).await;
                let fatal = matches!(result, Err(RouteError::Shutdown | RouteError::Storage));
                if let Err(
                    error @ (RouteError::Controller
                    | RouteError::Engine
                    | RouteError::Shutdown
                    | RouteError::Storage),
                ) = &result
                {
                    self.record_failure(error.clone());
                }
                if fatal {
                    self.fail_closed().await;
                }
                let _ = reply.send(result.clone());
                if fatal {
                    result?;
                }
            }
            Command::Reload(reply) => {
                if reply.is_closed() {
                    return Ok(());
                }
                let result = self.reload_from_store().await;
                let fatal = matches!(
                    result,
                    Err(RouteError::Shutdown
                        | RouteError::Storage
                        | RouteError::Engine
                        | RouteError::Artifact)
                );
                if let Err(
                    error @ (RouteError::Controller
                    | RouteError::Engine
                    | RouteError::Artifact
                    | RouteError::Shutdown
                    | RouteError::Storage),
                ) = &result
                {
                    self.record_failure(error.clone());
                }
                if fatal {
                    self.fail_closed().await;
                }
                let _ = reply.send(result.clone());
                if fatal {
                    result?;
                }
            }
        }
        Ok(())
    }

    async fn stage(&mut self, catalog: RouteCatalog) -> Result<(), RouteError> {
        catalog.validate()?;
        if let Some(source) = &self.options {
            source.validate_catalog(&catalog)?;
        } else if has_enabled_proxy(&catalog) {
            return Err(RouteError::Unavailable);
        }
        let direct_only = self.options.is_none();
        let copy = catalog.clone();
        self.owner()?
            .storage_changed(move |store| {
                Box::pin(async move {
                    // Check inside the owner operation so an already staged proxy
                    // configuration cannot be overwritten by a stale direct host.
                    if direct_only {
                        let current = match store.route_catalog().await {
                            Ok(current) => current,
                            Err(error) => return Ok((Err(RouteError::from(error)), false)),
                        };
                        if requires_engine(&current) {
                            return Ok((Err(RouteError::Unavailable), false));
                        }
                    }
                    let result = store
                        .route_stage_catalog(copy)
                        .await
                        .map_err(RouteError::from);
                    let changed = result.is_ok();
                    Ok((result, changed))
                })
            })
            .await
            .map_err(|_| RouteError::Storage)??;
        self.state.as_mut().ok_or(RouteError::Storage)?.candidate = Some(catalog);
        Ok(())
    }

    async fn enable(&mut self, id: &str, enabled: bool) -> Result<(), RouteError> {
        let state = self.state.as_mut().ok_or(RouteError::Storage)?;
        if id != "direct"
            && ((enabled && self.options.is_none())
                || !state.active.nodes.iter().any(|node| node.id == id))
        {
            return Err(RouteError::Unavailable);
        }
        if !enabled {
            if id == "direct" {
                state.active.direct_enabled = false;
            } else if let Some(node) = state.active.nodes.iter_mut().find(|node| node.id == id) {
                node.enabled = false;
            }
            for active in self.active.values() {
                if active.lease.node_id == id {
                    active.cancellation.cancel();
                }
            }
        }
        let key = id.to_owned();
        let state = self
            .owner()?
            .storage_write(move |store| {
                Box::pin(async move { Ok(store.route_set_enabled(&key, enabled).await) })
            })
            .await
            .map_err(|_| RouteError::Storage)??;
        self.state = Some(state);
        let mut result = Ok(());
        if !enabled {
            let ids: Vec<_> = self
                .active
                .iter()
                .filter(|(_, active)| active.lease.node_id == id)
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                if let Err(error) = self.reap_lease(&id, true).await {
                    // Reap every affected lease even if one controller is unavailable.
                    if result.is_ok() || error == RouteError::Shutdown {
                        result = Err(error);
                    }
                }
            }
        }
        result
    }

    fn suspend_admission(&mut self) {
        self.admission_suspended = true;
        for pending in self.pending.drain(..) {
            let _ = pending.reply.send(Err(RouteError::Unavailable));
        }
        self.publish();
    }

    async fn reload_from_store(&mut self) -> Result<(), RouteError> {
        let result = self.reload_from_store_inner().await;
        match result {
            Ok(()) => {
                self.admission_suspended = false;
                Ok(())
            }
            Err(error) => {
                self.suspend_admission();
                Err(error)
            }
        }
    }

    async fn reload_from_store_inner(&mut self) -> Result<(), RouteError> {
        if self.stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let fresh = self
            .owner()?
            .storage(|store| Box::pin(async move { Ok(store.route_catalog().await) }))
            .await
            .map_err(|_| {
                if self.stop.is_cancelled() {
                    RouteError::Cancelled
                } else {
                    RouteError::Storage
                }
            })??;
        if self.options.is_none() && requires_engine(&fresh) {
            if !fresh.active.direct_enabled {
                let stale_direct: Vec<String> = self
                    .active
                    .iter()
                    .filter(|(_, active)| active.lease.node_id == "direct")
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in &stale_direct {
                    if let Some(active) = self.active.get(id) {
                        active.cancellation.cancel();
                    }
                }
                for id in stale_direct {
                    let _ = self.reap_lease(&id, true).await;
                }
            }
            return Err(RouteError::Unavailable);
        }
        if let Some(source) = &self.options {
            source.validate_catalog(&fresh.active)?;
            if let Some(candidate) = &fresh.candidate {
                source.validate_catalog(candidate)?;
            }
        }
        let previous_active = self.state.as_ref().map(|state| &state.active);
        let stale_leases: Vec<String> = self
            .active
            .iter()
            .filter_map(|(id, active)| {
                let valid = if active.lease.node_id == "direct" {
                    fresh.active.direct_enabled
                } else {
                    let prev_node = previous_active.and_then(|catalog| {
                        catalog
                            .nodes
                            .iter()
                            .find(|node| node.id == active.lease.node_id)
                    });
                    fresh
                        .active
                        .nodes
                        .iter()
                        .find(|node| node.id == active.lease.node_id)
                        .is_some_and(|node| {
                            node.enabled
                                && node.revision == active.lease.node_revision
                                && prev_node.is_none_or(|prev| prev == node)
                        })
                };
                (!valid).then(|| id.clone())
            })
            .collect();
        for id in &stale_leases {
            if let Some(active) = self.active.get(id) {
                active.cancellation.cancel();
            }
        }
        let mut reap_result = Ok(());
        for id in stale_leases {
            if let Err(error) = self.reap_lease(&id, true).await
                && (reap_result.is_ok() || error == RouteError::Shutdown)
            {
                reap_result = Err(error);
            }
        }
        if let Some(engine) = self.validation.as_mut() {
            match engine.close().await {
                Ok(()) => self.validation = None,
                Err(error) if reap_result.is_ok() || error == RouteError::Shutdown => {
                    reap_result = Err(error);
                }
                Err(_) => {}
            }
        }
        reap_result?;
        if fresh.candidate.is_some() && self.active.is_empty() {
            self.rebuild().await?;
        } else {
            self.state = Some(fresh);
            self.publish();
        }
        Ok(())
    }

    async fn fail_closed(&mut self) {
        self.stop.cancel();
        for active in self.active.values() {
            active.cancellation.cancel();
        }
        // The supervisor retries/reports shutdown failure before publishing terminal status.
        let _ = self.close_engines().await;
    }

    fn record_failure(&mut self, error: RouteError) {
        if self.failure.is_none() {
            self.failure = Some(error);
            self.status
                .send_modify(|status| status.failure = self.failure.clone());
        }
    }

    async fn close_engines(&mut self) -> Result<(), RouteError> {
        let mut result = Ok(());
        if let Some(engine) = self.validation.as_mut() {
            match engine.close().await {
                Ok(()) => self.validation = None,
                Err(error) => result = Err(error),
            }
        }
        let mut reaped = Vec::new();
        for (id, engine) in &mut self.engines {
            match engine.close().await {
                Ok(()) => reaped.push(id.clone()),
                Err(error) => result = Err(error),
            }
        }
        for id in reaped {
            self.engines.remove(&id);
        }
        result
    }

    async fn reap_lease(&mut self, id: &str, reject: bool) -> Result<(), RouteError> {
        let Some(active) = self.active.get(id) else {
            return Ok(());
        };
        active.cancellation.cancel();
        if let RouteEndpoint::Mixed { address } = active.lease.endpoint {
            let engine = self.engines.get_mut(id).ok_or(RouteError::Engine)?;
            let control = if reject {
                engine
                    .controller
                    .reject_tracked(&active.lease.node_id, address.port())
                    .await
            } else {
                Ok(())
            };
            // Even an empty tracker misses in-flight dial/TLS. Only process exit
            // establishes strong release, without touching another lease's engine.
            engine.close().await?;
            self.engines.remove(id);
            self.active.remove(id);
            self.remember_reaped(id, control.clone());
            return control;
        }
        self.active.remove(id);
        self.remember_reaped(id, Ok(()));
        Ok(())
    }

    fn remember_reaped(&mut self, id: &str, result: Result<(), RouteError>) {
        if self.finished.len() == MAX_QUEUED_LEASES {
            self.finished.pop_front();
        }
        self.finished.push_back((id.to_owned(), result));
    }

    fn detach_for_handoff(&mut self, id: &str) -> Result<DetachedRouteLease, RouteError> {
        let active = self.active.remove(id).ok_or(RouteError::Unavailable)?;
        if let Some(engine) = self.engines.remove(id) {
            let detached = engine.detach();
            Ok(DetachedRouteLease {
                lease: active.lease,
                engine_pid: detached.engine_pid,
                engine_pgid: detached.engine_pgid,
                directory: Some(detached.directory),
                extra_socket_dir: detached.extra_socket_dir,
                trusted_root: Some(detached.trusted_root),
                marker_token: Some(detached.marker_token),
                process_start_id: detached.process_start_id,
                remote_engine: detached.remote_engine,
            })
        } else {
            Ok(DetachedRouteLease {
                lease: active.lease,
                engine_pid: None,
                engine_pgid: None,
                directory: None,
                extra_socket_dir: None,
                trusted_root: None,
                marker_token: None,
                process_start_id: None,
                remote_engine: None,
            })
        }
    }

    async fn release(&mut self, id: &str) -> Result<(), RouteError> {
        if !self.active.contains_key(id) {
            if let Some((_, result)) = self
                .finished
                .iter()
                .rev()
                .find(|(finished, _)| finished == id)
            {
                return result.clone();
            }
            // A prior asynchronous cleanup failure must not become an idempotent success.
            return self.failure.clone().map_or(Ok(()), Err);
        }
        self.reap_lease(id, true).await
    }

    fn resolve(&self, selection: &RouteSelection) -> Result<(String, String), RouteError> {
        let state = self.state.as_ref().ok_or(RouteError::Storage)?;
        let id = match selection {
            RouteSelection::Direct if state.active.direct_enabled => {
                return Ok(("direct".into(), "direct-v1".into()));
            }
            RouteSelection::Direct => return Err(RouteError::Unavailable),
            RouteSelection::Node(id) => id,
            RouteSelection::Pool(id) => {
                &state
                    .active
                    .pools
                    .iter()
                    .find(|pool| &pool.id == id)
                    .ok_or(RouteError::Unavailable)?
                    .selected_node
            }
        };
        let node = state
            .active
            .nodes
            .iter()
            .find(|node| &node.id == id && node.enabled)
            .ok_or(RouteError::Unavailable)?;
        Ok((node.id.clone(), node.revision.clone()))
    }

    fn has_slot(&self, pending: &Pending) -> bool {
        let Ok((node, _)) = self.resolve(&pending.request.selection) else {
            return true;
        };
        let replaces = |active: &&Active| {
            active.lease.plugin_id == pending.request.plugin_id
                && active.lease.request_id == pending.request.request_id
        };
        if self
            .active
            .values()
            .filter(replaces)
            .any(|active| active.lease.attempt >= pending.request.attempt)
        {
            return true;
        }
        let remaining: Vec<_> = self
            .active
            .values()
            .filter(|active| !replaces(active))
            .collect();
        remaining.len() < self.capacity.global()
            && remaining
                .iter()
                .filter(|active| active.lease.plugin_id == pending.request.plugin_id)
                .count()
                < self.capacity.per_provider()
            && (node == "direct"
                || remaining
                    .iter()
                    .filter(|active| active.lease.node_id == node)
                    .count()
                    < self.capacity.per_provider())
    }

    async fn schedule(&mut self) -> Result<(), RouteError> {
        while let Some(index) = self
            .pending
            .iter()
            .position(|pending| self.has_slot(pending))
        {
            let Some(pending) = self.pending.remove(index) else {
                break;
            };
            if pending.reply.is_closed() || pending.cancellation.is_cancelled() {
                continue;
            }
            let result = self.grant(&pending).await;
            let fatal = matches!(result, Err(RouteError::Shutdown | RouteError::Storage));
            if let Err(
                error @ (RouteError::Controller
                | RouteError::Engine
                | RouteError::Artifact
                | RouteError::Shutdown
                | RouteError::Storage),
            ) = &result
            {
                self.record_failure(error.clone());
            }
            if fatal {
                let error = result.err().unwrap_or(RouteError::Engine);
                self.fail_closed().await;
                let _ = pending.reply.send(Err(error.clone()));
                return Err(error);
            }
            let _ = pending.reply.send(result);
            if self.stop.is_cancelled() {
                break;
            }
        }
        Ok(())
    }

    async fn reserve_generation(&mut self) -> Result<u64, RouteError> {
        let state = self
            .owner()?
            .storage_changed(|store| {
                Box::pin(async move {
                    let result = store.route_reserve_generation().await;
                    let changed = result.is_ok();
                    Ok((result, changed))
                })
            })
            .await
            .map_err(|_| {
                if self.stop.is_cancelled() {
                    RouteError::Cancelled
                } else {
                    RouteError::Storage
                }
            })??;
        let current = self.state.as_ref().ok_or(RouteError::Storage)?;
        if state.active != current.active || state.candidate != current.candidate {
            return Err(RouteError::Storage);
        }
        let generation = state.generation;
        self.state = Some(state);
        Ok(generation)
    }

    fn live_pending_keys(&self) -> impl Iterator<Item = (&str, &str)> {
        self.pending
            .iter()
            .filter(|pending| !pending.reply.is_closed() && !pending.cancellation.is_cancelled())
            .map(|pending| {
                (
                    pending.request.plugin_id.as_str(),
                    pending.request.request_id.as_str(),
                )
            })
    }

    fn touch_recent(&mut self, plugin_id: &str, request_id: &str) {
        let seq = self.claim_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let key = (plugin_id.to_owned(), request_id.to_owned());
        if self.recent_seq.insert(key.clone(), seq).is_some() {
            if let Some(pos) = self.recent_claims.iter().position(|entry| entry == &key) {
                self.recent_claims.remove(pos);
            }
            self.recent_claims.push_back(key);
            return;
        }
        while self.recent_claims.len() >= RECENT_CLAIM_WINDOW {
            if let Some(evicted) = self.recent_claims.pop_front()
                && let Some(evicted_seq) = self.recent_seq.remove(&evicted)
            {
                self.evicted_through_seq = self.evicted_through_seq.max(evicted_seq);
            }
        }
        self.recent_claims.push_back(key);
    }

    fn remove_recent(&mut self, plugin_id: &str, request_id: &str) {
        let key = (plugin_id.to_owned(), request_id.to_owned());
        if self.recent_seq.remove(&key).is_some() {
            self.recent_claims.retain(|entry| entry != &key);
        }
    }

    fn protected_attempts(&self) -> Vec<(String, String)> {
        let mut seen = HashSet::new();
        let mut protected = Vec::new();
        for active in self.active.values() {
            let key = (
                active.lease.plugin_id.clone(),
                active.lease.request_id.clone(),
            );
            if seen.insert(key.clone()) {
                protected.push(key);
            }
        }
        for (plugin_id, request_id) in self.live_pending_keys() {
            let key = (plugin_id.to_owned(), request_id.to_owned());
            if seen.insert(key.clone()) {
                protected.push(key);
            }
        }
        let max_protected = (MAX_ROUTE_REQUESTS - 1) as usize;
        for key in self.recent_claims.iter().rev() {
            if protected.len() >= max_protected {
                break;
            }
            if seen.insert(key.clone()) {
                protected.push(key.clone());
            }
        }
        protected
    }

    async fn retire_attempt(
        &mut self,
        plugin_id: &str,
        request_id: &str,
        max_attempt: u64,
    ) -> Result<bool, RouteError> {
        validate_route_id(plugin_id)?;
        validate_route_id(request_id)?;
        if max_attempt == 0 || max_attempt > i64::MAX as u64 {
            return Err(RouteError::Invalid);
        }
        if self.stop.is_cancelled() {
            return Err(RouteError::Unavailable);
        }
        if self.active.values().any(|active| {
            active.lease.plugin_id == plugin_id && active.lease.request_id == request_id
        }) || self
            .live_pending_keys()
            .any(|(plugin, request)| plugin == plugin_id && request == request_id)
        {
            return Ok(false);
        }
        let owner = self.owner()?;
        let plugin = plugin_id.to_owned();
        let request = request_id.to_owned();
        let write = owner.storage_write(move |store| {
            Box::pin(async move {
                Ok(store
                    .route_retire_attempt(&plugin, &request, max_attempt)
                    .await)
            })
        });
        let deleted = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(RouteError::Unavailable),
            result = write => result.map_err(|_| {
                if self.stop.is_cancelled() {
                    RouteError::Unavailable
                } else {
                    RouteError::Storage
                }
            })??,
        };
        if deleted {
            self.remove_recent(plugin_id, request_id);
        }
        Ok(deleted)
    }

    async fn prune_attempts(
        &mut self,
        keep: Vec<(String, String)>,
        watermark: u64,
    ) -> Result<u64, RouteError> {
        if self.stop.is_cancelled() {
            return Err(RouteError::Unavailable);
        }
        if self.evicted_through_seq > watermark {
            return Ok(0);
        }
        let mut seen = HashSet::new();
        let mut protected = Vec::with_capacity(keep.len() + self.active.len() + self.pending.len());
        for key in keep {
            if seen.insert(key.clone()) {
                protected.push(key);
            }
        }
        for active in self.active.values() {
            let key = (
                active.lease.plugin_id.clone(),
                active.lease.request_id.clone(),
            );
            if seen.insert(key.clone()) {
                protected.push(key);
            }
        }
        for (plugin_id, request_id) in self.live_pending_keys() {
            let key = (plugin_id.to_owned(), request_id.to_owned());
            if seen.insert(key.clone()) {
                protected.push(key);
            }
        }
        for (key, &seq) in &self.recent_seq {
            if seq > watermark && seen.insert(key.clone()) {
                protected.push(key.clone());
            }
        }
        let owner = self.owner()?;
        let protected_for_store = protected.clone();
        let write = owner.storage_write(move |store| {
            Box::pin(async move {
                Ok(store
                    .route_prune_attempts_except(&protected_for_store)
                    .await)
            })
        });
        let deleted = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(RouteError::Unavailable),
            result = write => result.map_err(|_| {
                if self.stop.is_cancelled() {
                    RouteError::Unavailable
                } else {
                    RouteError::Storage
                }
            })??,
        };
        let mut retained_deque = VecDeque::with_capacity(self.recent_claims.len());
        for entry in self.recent_claims.drain(..) {
            if seen.contains(&entry) {
                retained_deque.push_back(entry);
            } else if let Some(evicted_seq) = self.recent_seq.remove(&entry) {
                self.evicted_through_seq = self.evicted_through_seq.max(evicted_seq);
            }
        }
        self.recent_claims = retained_deque;
        Ok(deleted)
    }

    async fn grant(&mut self, pending: &Pending) -> Result<RoutePermit, RouteError> {
        if self.admission_suspended {
            return Err(RouteError::Unavailable);
        }
        let (node_id, revision) = self.resolve(&pending.request.selection)?;
        let request = pending.request.clone();
        let owner = self.owner()?;
        let claim = owner.storage_write(move |store| {
            Box::pin(async move {
                // Preserve the typed fencing error without exposing database diagnostics.
                Ok(store
                    .route_claim_attempt(&request.plugin_id, &request.request_id, request.attempt)
                    .await)
            })
        });
        let result = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(RouteError::Cancelled),
            _ = pending.cancellation.cancelled() => return Err(RouteError::Cancelled),
            result = claim => result.map_err(|_| RouteError::Storage)?,
        };
        let result = match result {
            Err(RouteStoreError::Capacity) => {
                let protected = self.protected_attempts();
                let protected_set: HashSet<(String, String)> = protected.iter().cloned().collect();
                let request = pending.request.clone();
                let reclaim = owner.storage_write(move |store| {
                    Box::pin(async move {
                        Ok(store
                            .route_claim_attempt_reclaiming(
                                &request.plugin_id,
                                &request.request_id,
                                request.attempt,
                                &protected,
                                MAX_ROUTE_REQUESTS / 2,
                            )
                            .await)
                    })
                });
                let reclaimed = tokio::select! { biased;
                    _ = self.stop.cancelled() => return Err(RouteError::Cancelled),
                    _ = pending.cancellation.cancelled() => return Err(RouteError::Cancelled),
                    result = reclaim => result.map_err(|_| RouteError::Storage)?,
                };
                if reclaimed.is_ok() {
                    let mut retained_deque = VecDeque::with_capacity(self.recent_claims.len());
                    for entry in self.recent_claims.drain(..) {
                        if protected_set.contains(&entry) {
                            retained_deque.push_back(entry);
                        } else if let Some(evicted_seq) = self.recent_seq.remove(&entry) {
                            self.evicted_through_seq = self.evicted_through_seq.max(evicted_seq);
                        }
                    }
                    self.recent_claims = retained_deque;
                }
                reclaimed
            }
            other => other,
        };
        result?;
        self.touch_recent(&pending.request.plugin_id, &pending.request.request_id);
        let superseded: Vec<_> = self
            .active
            .iter()
            .filter(|(_, active)| {
                active.lease.plugin_id == pending.request.plugin_id
                    && active.lease.request_id == pending.request.request_id
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in superseded {
            self.release(&id).await?;
        }
        let cancellation = self.stop.child_token();
        let cancelled_on_drop = cancellation.clone().drop_guard();
        let caller = pending.cancellation.clone();
        let linked = cancellation.clone();
        tokio::spawn(async move {
            tokio::select! { biased;
                _ = caller.cancelled() => linked.cancel(),
                _ = linked.cancelled() => {},
            }
        });
        if cancellation.is_cancelled()
            || pending.cancellation.is_cancelled()
            || pending.reply.is_closed()
        {
            return Err(RouteError::Cancelled);
        }
        let lease_id = uuid::Uuid::now_v7().to_string();
        let (endpoint, generation) = if node_id == "direct" {
            (
                RouteEndpoint::Direct,
                self.state.as_ref().ok_or(RouteError::Storage)?.generation,
            )
        } else {
            // Capacity is checked before spawn; a superseded process was already reaped.
            // The single supervisor awaits -t, launch, readiness and cancellation cleanup.
            let generation = self.reserve_generation().await?;
            let catalog = &self.state.as_ref().ok_or(RouteError::Storage)?.active;
            let source = self.options.as_ref().ok_or(RouteError::Unavailable)?;
            let (engine, address) = source
                .start_lease(self.launcher.as_ref(), catalog, &node_id, &cancellation)
                .await?;
            self.engines.insert(lease_id.clone(), engine);
            (RouteEndpoint::Mixed { address }, generation)
        };
        let lease = RouteLease {
            plugin_id: pending.request.plugin_id.clone(),
            request_id: pending.request.request_id.clone(),
            attempt: pending.request.attempt,
            lease_id,
            node_id,
            node_revision: revision,
            engine_generation: generation,
            endpoint,
        };
        self.active.insert(
            lease.lease_id.clone(),
            Active {
                lease: lease.clone(),
                cancellation: cancellation.clone(),
                caller: pending.cancellation.clone(),
            },
        );
        if let Some(engine) = self.engines.get(&lease.lease_id)
            && let Err(error) = engine.controller.select(&lease.node_id, true).await
        {
            self.reap_lease(&lease.lease_id, false).await?;
            return Err(error);
        }
        if cancellation.is_cancelled()
            || pending.cancellation.is_cancelled()
            || pending.reply.is_closed()
        {
            self.reap_lease(&lease.lease_id, false).await?;
            return Err(RouteError::Cancelled);
        }
        let _ = cancelled_on_drop.disarm();
        Ok(RoutePermit {
            lease,
            cancellation,
            release: Some(self.tx.upgrade().ok_or(RouteError::Unavailable)?),
        })
    }
}

impl OwnerCloseHook for RouteRuntime {
    fn begin_close(&self) {
        self.begin_close();
    }
    fn close(&self) -> StorageFuture<'_, Result<(), weft_core::ConnectError>> {
        Box::pin(async move {
            self.close()
                .await
                .map_err(|error| weft_core::ConnectError::unavailable(error.to_string()))
        })
    }
}

/// Verified standby route state that checked the artifact and catalog read-only
/// without mutating storage or attaching active routing.
pub struct StandbyRoutes {
    owner: Arc<Owner>,
    options: Option<EngineSource>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
    capacity: ProviderCapacity,
    catalog: RouteCatalogState,
}

impl StandbyRoutes {
    /// Read-only route catalog snapshot observed during standby verification.
    pub fn catalog(&self) -> &RouteCatalogState {
        &self.catalog
    }

    /// Promote standby routes into an active [`RouteRuntime`] by running
    /// `Actor::rebuild()` and attaching the close hook to the owner.
    pub async fn activate(self) -> Result<Arc<RouteRuntime>, weft_core::ConnectError> {
        attach_route_source_with_launcher(&self.owner, self.options, self.launcher, self.capacity)
            .await
    }
}

impl RouteRuntime {
    /// Alias for [`attach_routes_standby`].
    pub async fn open_standby(
        owner: &Arc<Owner>,
        options: Option<RouteEngineConfig>,
        capacity: ProviderCapacity,
    ) -> Result<StandbyRoutes, RouteError> {
        attach_routes_standby(owner, options, capacity).await
    }

    /// Alias for [`attach_routes_standby_with_launcher`].
    pub async fn open_standby_with_launcher(
        owner: &Arc<Owner>,
        options: Option<RouteEngineConfig>,
        launcher: Option<Arc<dyn RouteEngineLauncher>>,
        capacity: ProviderCapacity,
    ) -> Result<StandbyRoutes, RouteError> {
        attach_routes_standby_with_launcher(owner, options, launcher, capacity).await
    }
}

pub async fn attach_routes(
    owner: &Arc<Owner>,
    options: Option<RouteEngineConfig>,
    capacity: ProviderCapacity,
) -> Result<Arc<RouteRuntime>, weft_core::ConnectError> {
    attach_routes_with_launcher(owner, options, None, capacity).await
}

/// Attach routes using an optional external [`RouteEngineLauncher`] for
/// spawning and stopping proxy engines outside the host process.
pub async fn attach_routes_with_launcher(
    owner: &Arc<Owner>,
    options: Option<RouteEngineConfig>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
    capacity: ProviderCapacity,
) -> Result<Arc<RouteRuntime>, weft_core::ConnectError> {
    attach_route_source_with_launcher(owner, options.map(EngineSource::Mihomo), launcher, capacity)
        .await
}

/// Verify the route artifact and catalog read-only for a standby host without
/// writing `route_reserve_generation` or `route_activate_catalog` to storage.
pub async fn attach_routes_standby(
    owner: &Arc<Owner>,
    options: Option<RouteEngineConfig>,
    capacity: ProviderCapacity,
) -> Result<StandbyRoutes, RouteError> {
    attach_routes_standby_with_launcher(owner, options, None, capacity).await
}

/// Standby counterpart to [`attach_routes_with_launcher`].
pub async fn attach_routes_standby_with_launcher(
    owner: &Arc<Owner>,
    options: Option<RouteEngineConfig>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
    capacity: ProviderCapacity,
) -> Result<StandbyRoutes, RouteError> {
    attach_route_source_standby_with_launcher(
        owner,
        options.map(EngineSource::Mihomo),
        launcher,
        capacity,
    )
    .await
}

#[cfg(test)]
pub(super) async fn attach_route_source_standby(
    owner: &Arc<Owner>,
    options: Option<EngineSource>,
    capacity: ProviderCapacity,
) -> Result<StandbyRoutes, RouteError> {
    attach_route_source_standby_with_launcher(owner, options, None, capacity).await
}

pub(super) async fn attach_route_source_standby_with_launcher(
    owner: &Arc<Owner>,
    options: Option<EngineSource>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
    capacity: ProviderCapacity,
) -> Result<StandbyRoutes, RouteError> {
    owner.ensure_open().map_err(|_| RouteError::Unavailable)?;
    if owner.close_hook::<RouteRuntime>().is_some() {
        return Err(RouteError::Invalid);
    }
    let catalog = owner
        .storage(|store| Box::pin(async move { Ok(store.route_catalog().await) }))
        .await
        .map_err(|_| RouteError::Storage)??;
    if options.is_none() && requires_engine(&catalog) {
        return Err(RouteError::Unavailable);
    }
    if let Some(source) = &options {
        source.verify_standby_artifact().await?;
        source.validate_catalog(&catalog.active)?;
        if let Some(candidate) = &catalog.candidate {
            source.validate_catalog(candidate)?;
        }
    }
    Ok(StandbyRoutes {
        owner: owner.clone(),
        options,
        launcher,
        capacity,
        catalog,
    })
}

#[cfg(test)]
pub(super) async fn attach_route_source(
    owner: &Arc<Owner>,
    options: Option<EngineSource>,
    capacity: ProviderCapacity,
) -> Result<Arc<RouteRuntime>, weft_core::ConnectError> {
    attach_route_source_with_launcher(owner, options, None, capacity).await
}

pub(super) async fn attach_route_source_with_launcher(
    owner: &Arc<Owner>,
    options: Option<EngineSource>,
    launcher: Option<Arc<dyn RouteEngineLauncher>>,
    capacity: ProviderCapacity,
) -> Result<Arc<RouteRuntime>, weft_core::ConnectError> {
    owner.ensure_open()?;
    let (runtime, ready, worker) = RouteRuntime::prepare(owner, options, launcher, capacity);
    owner.register_close_hook(runtime.clone())?;
    drop(weft_core::spawn(worker));
    let cancelled_on_drop = runtime.stop.clone().drop_guard();
    if let Err(error) = ready.await.unwrap_or(Err(RouteError::Engine)) {
        let shutdown = runtime.close().await;
        return Err(super::connect_error(shutdown.err().unwrap_or(error)));
    }
    if let Err(error) = owner.ensure_open() {
        let _ = runtime.close().await;
        return Err(error);
    }
    let _ = cancelled_on_drop.disarm();
    Ok(runtime)
}

pub fn routes(owner: &Owner) -> Result<Arc<RouteRuntime>, weft_core::ConnectError> {
    owner.ensure_open()?;
    owner
        .close_hook::<RouteRuntime>()
        .ok_or_else(|| weft_core::ConnectError::failed_precondition("routes are not attached"))
}

pub async fn route_catalog(owner: &Owner) -> Result<RouteCatalogState, weft_core::ConnectError> {
    owner
        .storage(|store| {
            Box::pin(async move {
                store
                    .route_catalog()
                    .await
                    .map_err(|error| super::connect_error(error.into()))
            })
        })
        .await
}

pub async fn route_worker_failure(owner: &Owner) -> weft_core::ConnectError {
    match owner.close_hook::<RouteRuntime>() {
        Some(runtime) => super::connect_error(runtime.failure().await),
        None => futures::future::pending().await,
    }
}
