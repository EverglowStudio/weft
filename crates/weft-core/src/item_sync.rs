//! Organization and selected-body loops close as one pairing or verified route.
use crate::{
    ConnectError,
    client::{Backend, Client},
    items::{ItemAccess, ItemSpaceKey},
    proto::weft::items::v1::{ItemServiceClient, PairRequest, PeerRequest, PeerStatus},
    service::Owner,
};
use futures::stream::BoxStream;
mod organization;
use organization::cycle;
pub(crate) use organization::cycle_client;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::watch;
use uniffi_core::async_runtime::{CancellationToken, TaskHandle};
use weft_storage::pairings::PairingRecord;

#[derive(Default)]
struct SpacePullGateState {
    pausers: usize,
    active_pulls: usize,
}

struct SpacePullGate {
    state: Mutex<SpacePullGateState>,
    paused: watch::Sender<bool>,
    active_pulls: watch::Sender<usize>,
}

impl SpacePullGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(SpacePullGateState::default()),
            paused: watch::channel(false).0,
            active_pulls: watch::channel(0).0,
        }
    }
}

/// Per-space coordination allowing long-running unpinned read phases (such as
/// full derived view rebuilds) to pause background remote item pulls without
/// blocking local reads, outbound pushes, or sibling sync extensions.
#[derive(Default)]
pub(crate) struct PullPauseRegistry {
    gates: Mutex<HashMap<(String, String), Arc<SpacePullGate>>>,
}

impl PullPauseRegistry {
    fn gate(&self, space: &ItemSpaceKey) -> Arc<SpacePullGate> {
        let mut gates = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            gates
                .entry((space.app_id.clone(), space.workspace_id.clone()))
                .or_insert_with(|| Arc::new(SpacePullGate::new())),
        )
    }

    pub(crate) async fn pause(&self, space: &ItemSpaceKey) -> RemoteItemPullPauseGuard {
        let gate = self.gate(space);
        let mut active_rx = {
            let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
            state.pausers += 1;
            if state.pausers == 1 {
                let _ = gate.paused.send_replace(true);
            }
            gate.active_pulls.subscribe()
        };
        // Construct the guard before awaiting so cancellation immediately releases the pause.
        let guard = RemoteItemPullPauseGuard { gate };
        while *active_rx.borrow_and_update() > 0 {
            if active_rx.changed().await.is_err() {
                break;
            }
        }
        guard
    }

    pub(crate) fn is_paused(&self, space: &ItemSpaceKey) -> bool {
        let gates = self.gates.lock().unwrap_or_else(|e| e.into_inner());
        gates
            .get(&(space.app_id.clone(), space.workspace_id.clone()))
            .is_some_and(|gate| {
                gate.state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pausers
                    > 0
            })
    }

    pub(crate) fn try_begin_pull(&self, space: &ItemSpaceKey) -> Option<ActiveRemotePullGuard> {
        let gate = self.gate(space);
        {
            let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.pausers > 0 {
                return None;
            }
            state.active_pulls += 1;
            let _ = gate.active_pulls.send_replace(state.active_pulls);
        }
        Some(ActiveRemotePullGuard { gate })
    }

    pub(crate) fn watch_paused(&self, space: &ItemSpaceKey) -> watch::Receiver<bool> {
        self.gate(space).paused.subscribe()
    }
}

/// Active pause guard returned by [`Owner::pause_remote_item_pull`].
/// Dropping this guard resumes remote item pulls for the space once all guards drop.
pub struct RemoteItemPullPauseGuard {
    gate: Arc<SpacePullGate>,
}

impl Drop for RemoteItemPullPauseGuard {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap_or_else(|e| e.into_inner());
        state.pausers = state.pausers.saturating_sub(1);
        if state.pausers == 0 {
            let _ = self.gate.paused.send_replace(false);
        }
    }
}

pub(crate) struct ActiveRemotePullGuard {
    gate: Arc<SpacePullGate>,
}

impl Drop for ActiveRemotePullGuard {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active_pulls = state.active_pulls.saturating_sub(1);
        let _ = self.gate.active_pulls.send_replace(state.active_pulls);
    }
}

/// Provenance of the peer transport that started a sync round extension.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncPeerOrigin {
    /// Ordinary stored `weft_pairing` peer (`ItemPeerSession`).
    StoredPairing,
    /// Verified `RouteSession::open_with_item_sync` backed by stored `weft_pairing`.
    StoredRoute,
    /// Verified `RouteSession::open_fixed_with_item_sync` backed by host-supplied HTTPS credentials.
    FixedRoute,
}

/// An optional domain joins the existing authenticated organization connection.
pub trait SyncRoundExtension: std::any::Any + Send + Sync {
    fn start(
        &self,
        space: &ItemSpaceKey,
        pairing: &str,
        actual_node: Option<&str>,
        origin: SyncPeerOrigin,
    ) -> Box<dyn SyncRoundParticipant>;
}

pub trait SyncRoundParticipant: Send {
    fn step<'a>(
        &'a mut self,
        remote: &'a Client,
    ) -> futures::future::BoxFuture<'a, Result<bool, ConnectError>>;
}

impl Owner {
    /// Install once per owner. Existing and restored peer sessions see the registration.
    pub fn register_sync_extension<E: SyncRoundExtension>(
        &self,
        extension: Arc<E>,
    ) -> Result<(), ConnectError> {
        self.ensure_open()?;
        self.sync_extensions.send_if_modified(|current| {
            if current
                .iter()
                .any(|entry| entry.as_ref().type_id() == std::any::TypeId::of::<E>())
            {
                return false;
            }
            current.push(extension);
            true
        });
        Ok(())
    }

    /// Pause background remote organization pulls for `space` and wait until any
    /// in-flight pull round finishes. Dropping the returned guard immediately wakes
    /// active sync loops. Cancel-safe if the returned future is dropped early.
    pub async fn pause_remote_item_pull(
        &self,
        space: &ItemSpaceKey,
    ) -> RemoteItemPullPauseGuard {
        self.item_pull_pause.pause(space).await
    }

    /// Returns whether background remote organization pulls for `space` are currently paused.
    pub fn is_remote_item_pull_paused(&self, space: &ItemSpaceKey) -> bool {
        self.item_pull_pause.is_paused(space)
    }
}

pub(crate) struct ItemPeerSession {
    pub(crate) state: watch::Receiver<PeerStatus>,
    stop: CancellationToken,
    done: watch::Receiver<bool>,
    task: Mutex<Option<TaskHandle<()>>>,
}
impl ItemPeerSession {
    pub(crate) fn start(owner: Weak<Owner>, record: PairingRecord) -> Arc<Self> {
        let initial = PeerStatus {
            pairing_id: record.id.clone(),
            peer: record.base_url.clone(),
            phase: if record.enabled {
                "Connecting"
            } else {
                "Disabled"
            }
            .into(),
            ..Default::default()
        };
        let (publish, state) = watch::channel(initial.clone());
        let (complete, done) = watch::channel(!record.enabled);
        let stop = CancellationToken::new();
        let session = Arc::new(Self {
            state,
            stop: stop.clone(),
            done,
            task: Mutex::new(None),
        });
        if record.enabled {
            let task = crate::spawn(async move {
                if let Some(strong) = owner.upgrade() {
                    let access = strong.item_access();
                    drop(strong);
                    let (organization, mut org_state) = watch::channel(initial.clone());
                    let (bodies, mut body_state) = watch::channel(initial);
                    let aggregate = async {
                        loop {
                            let org = org_state.borrow_and_update().clone();
                            let body = body_state.borrow_and_update().clone();
                            let current = combined(&org, &body);
                            publish.send_if_modified(|old| {
                                if *old == current {
                                    false
                                } else {
                                    *old = current;
                                    true
                                }
                            });
                            tokio::select! { biased;
                                _ = stop.cancelled() => break,
                                _ = access.stop.cancelled() => break,
                                result = org_state.changed() => { if result.is_err() { break; } },
                                result = body_state.changed() => { if result.is_err() { break; } },
                            }
                        }
                    };
                    futures::join!(
                        run_loop(access.clone(), &record, &organization, &stop, false),
                        run_loop(access.clone(), &record, &bodies, &stop, true),
                        aggregate,
                    );
                }
                publish.send_modify(|state| state.phase = "Closed".into());
                complete.send_replace(true);
            });
            *session.task.lock().unwrap() = Some(task);
        }
        session
    }
    pub(crate) async fn close(&self) {
        self.stop.cancel();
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
impl Drop for ItemPeerSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Run both domains on one verified connection. The route owns reconnection and
/// closes this Client; a domain failure drops its sibling before returning.
pub(crate) async fn sync_client(
    access: ItemAccess,
    remote: Client,
    space: ItemSpaceKey,
    stop: CancellationToken,
    pairing_id: String,
    actual_node: String,
    origin: SyncPeerOrigin,
) -> Result<(), ConnectError> {
    let (organization, _) = watch::channel(PeerStatus::default());
    let (bodies, _) = watch::channel(PeerStatus::default());
    tokio::select! { biased;
        _ = stop.cancelled() => Ok(()),
        _ = access.stop.cancelled() => Ok(()),
        _ = remote.stop.cancelled() => Ok(()),
        result = cycle_client(access.clone(), &remote, &space, &organization, &stop, (&pairing_id, Some(&actual_node), origin)) => result,
        result = crate::item_body_sync::cycle_client(access.clone(), &remote, &space, &bodies, &stop) => result,
    }
}

fn combined(organization: &PeerStatus, body: &PeerStatus) -> PeerStatus {
    let mut result = organization.clone();
    result.durable_batches = organization
        .durable_batches
        .saturating_add(body.durable_batches);
    let rank = |phase: &str| match phase {
        "Reconnecting" => 4,
        "Connecting" => 3,
        "PendingDependencies" => 2,
        _ => 1,
    };
    if rank(&body.phase) > rank(&organization.phase) {
        result.phase = body.phase.clone();
        result.error = body.error.clone();
    }
    result
}
async fn run_loop(
    access: ItemAccess,
    record: &PairingRecord,
    publish: &watch::Sender<PeerStatus>,
    stop: &CancellationToken,
    body: bool,
) {
    loop {
        if stop.is_cancelled() || access.stop.is_cancelled() {
            break;
        }
        let result = if body {
            crate::item_body_sync::cycle(access.clone(), record, publish, stop).await
        } else {
            cycle(access.clone(), record, publish, stop).await
        };
        if stop.is_cancelled() || access.stop.is_cancelled() {
            break;
        }
        publish.send_modify(|state| {
            state.phase = "Reconnecting".into();
            state.error = result
                .err()
                .map(|error| format!("{:?}", error.code))
                .unwrap_or_else(|| "Unavailable".into());
        });
        tokio::select! { biased;
            _ = stop.cancelled() => break,
            _ = access.stop.cancelled() => break,
            _ = crate::sleep(Duration::from_millis(300)) => {},
        }
    }
}
impl Client {
    pub async fn item_pair(&self, request: PairRequest) -> Result<PeerStatus, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.item_pair(request).await,
                Backend::Rpc(rpc) => Ok(ItemServiceClient::new(
                    rpc.transport.clone(),
                    rpc.config().clone(),
                )
                .pair(request)
                .await?
                .into_owned()),
            }
        })
        .await
    }
    pub fn item_watch_peer(
        &self,
        request: PeerRequest,
    ) -> BoxStream<'static, Result<PeerStatus, ConnectError>> {
        let client = self.clone();
        self.shared_watch(async move {
            match &client.backend {
                Backend::Direct(owner) => Ok(owner.item_watch_peer(request)),
                Backend::Rpc(rpc) => {
                    let mut response = ItemServiceClient::new(rpc.transport.clone(), rpc.config().clone()).watch_peer(request).await?;
                    Ok(Box::pin(async_stream::try_stream! {
                        while let Some(value) = response.message().await? { yield value.to_owned_message(); }
                    }) as BoxStream<'static, Result<PeerStatus, ConnectError>>)
                }
            }
        })
    }
}
