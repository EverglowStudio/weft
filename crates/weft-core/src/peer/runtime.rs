use super::{
    DiscoveryEvent, DiscoveryKind, MAX_CANDIDATES, MAX_DISCOVERY_QUEUE, RouteConfig, RouteError,
    RouteKind, RoutePhase, RouteStatus,
    config::{Credentials, discovery_allowed, validate_origin},
    discovery::{matches_scope, validate_identity},
    transport_error,
};
use crate::task::Owned;
use crate::{
    ConnectError,
    client::Client,
    items::{ItemAccess, ItemSpaceKey},
    proto::weft::peers::v1::PeerIdentity,
    service::Owner,
};
use futures::{FutureExt, future::BoxFuture, stream::BoxStream};
use rust_runtime::CancellationToken;
use std::{
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, Weak, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot, watch};
use web_time::Instant;
use weft_storage::pairings::{PairingRecord, PairingRoute};

pub const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);
pub const HEALTH_INTERVAL: Duration = Duration::from_secs(2);
pub const SWITCHBACK_INTERVAL: Duration = Duration::from_secs(5);
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);
const FIRST_BACKOFF: Duration = Duration::from_millis(500);

/// A verified Client with a shared cancellation lifetime. Do not call
/// `Client::independent` to outlive this route. Never automatically replay a
/// business operation when this lease is retired; its outcome may be unknown.
#[derive(Clone)]
pub struct RouteLease {
    pub generation: u64,
    pub kind: RouteKind,
    pub target_node_id: String,
    pub identity: PeerIdentity,
    /// A validated origin; it contains no bearer token or URL credentials.
    pub origin: String,
    client: Client,
}
impl RouteLease {
    pub fn client(&self) -> Client {
        self.client.clone()
    }
}

/// Owns one worker, one probe at a time, and the current Client. Status streams
/// coalesce to the latest state (one slot); inputs reject overflow synchronously.
pub struct RouteSession {
    commands: mpsc::Sender<Command>,
    state: watch::Receiver<RouteStatus>,
    current: Arc<Mutex<Option<RouteLease>>>,
    configuration: Arc<Mutex<RouteConfig>>,
    stop: CancellationToken,
    owner_stop: CancellationToken,
    completion: Owned<Result<(), RouteError>>,
}

enum Command {
    BeginDiscovery(oneshot::Sender<Result<u64, RouteError>>),
    Discovery(DiscoveryEvent),
    Failed(u64, RouteError),
}

impl RouteSession {
    /// Open a verified route without starting Item replication.
    pub async fn open(owner: &Arc<Owner>, config: RouteConfig) -> Result<Self, RouteError> {
        Self::open_inner(owner, config, None).await
    }

    /// Synchronize organization and selected bodies over each verified lease.
    /// Both loops share its Client and end before a replacement lease starts.
    pub async fn open_with_item_sync(
        owner: &Arc<Owner>,
        config: RouteConfig,
    ) -> Result<Self, RouteError> {
        Self::open_inner(
            owner,
            config,
            Some((
                owner.item_access(),
                crate::item_sync::SyncPeerOrigin::StoredRoute,
            )),
        )
        .await
    }

    /// Replicate the credential's own workspace over a host-configured HTTPS peer.
    /// Every connection goes through normal route identity verification. The host
    /// owns the credentials and supplies them again on reopen, so an ordinary
    /// Owner open cannot restore this mount's session from the pairing store.
    pub async fn open_fixed_with_item_sync(
        owner: &Arc<Owner>,
        config: RouteConfig,
        peer: PairingRecord,
    ) -> Result<Self, RouteError> {
        if config.pairing_keys()? != owner.route_pairings
            || config.cloud.is_some()
            || config.scope.app_id != peer.app_id
            || config.scope.workspace_id != peer.workspace_id
            || config.lan_pairing_id != peer.id
        {
            return Err(RouteError::PairingUnavailable);
        }
        if !peer.enabled || peer.route != PairingRoute::Https {
            return Err(RouteError::PairingUnavailable);
        }
        peer.validate().map_err(|_| RouteError::InvalidInput)?;
        let probe = crate::pairing::client(&peer).map_err(|_| RouteError::InvalidInput)?;
        probe.close().await;
        let credentials = Credentials {
            lan: peer,
            cloud: None,
        };
        Self::start(
            owner,
            config,
            credentials,
            Some((
                owner.item_access(),
                crate::item_sync::SyncPeerOrigin::FixedRoute,
            )),
        )
    }

    async fn open_inner(
        owner: &Arc<Owner>,
        config: RouteConfig,
        sync: Option<(ItemAccess, crate::item_sync::SyncPeerOrigin)>,
    ) -> Result<Self, RouteError> {
        if config.pairing_keys()? != owner.route_pairings {
            return Err(RouteError::PairingUnavailable);
        }
        let credentials = config.credentials(owner).await?;
        Self::start(owner, config, credentials, sync)
    }

    fn start(
        owner: &Arc<Owner>,
        config: RouteConfig,
        credentials: Credentials,
        sync: Option<(ItemAccess, crate::item_sync::SyncPeerOrigin)>,
    ) -> Result<Self, RouteError> {
        owner.ensure_open().map_err(|_| RouteError::Closed)?;
        if owner.route_in_use.swap(true, Ordering::AcqRel) {
            return Err(RouteError::Capacity);
        }
        let reservation = Reservation(Arc::downgrade(owner));
        let (commands, receive) = mpsc::channel(MAX_DISCOVERY_QUEUE);
        let current = Arc::new(Mutex::new(None));
        let stop = CancellationToken::new();
        let owner_stop = owner.lifetime();
        let initial = RouteStatus {
            phase: RoutePhase::Connecting,
            generation: 0,
            target_node_id: config.target_node_id.clone(),
            route: None,
            connected_node_id: None,
            service_generation: None,
            last_error: None,
            candidates: 0,
            attempt_in_flight: false,
        };
        let (publish, state) = watch::channel(initial);
        let mut worker = Worker::new(
            config,
            credentials,
            current.clone(),
            publish,
            stop.clone(),
            owner_stop.clone(),
            sync,
        );
        let configuration = worker.configuration.clone();
        let completion = Owned::spawn(
            stop.clone(),
            async move {
                let _reservation = reservation;
                let result = AssertUnwindSafe(worker.run(receive))
                    .catch_unwind()
                    .await
                    .unwrap_or(Err(RouteError::WorkerStopped));
                worker.cleanup().await;
                worker.publish.send_modify(|state| {
                    state.phase = if result.is_ok() {
                        RoutePhase::Closed
                    } else {
                        RoutePhase::Failed
                    };
                    state.last_error = result.err();
                    state.attempt_in_flight = false;
                });
                result
            },
            || Err(RouteError::WorkerStopped),
        );
        Ok(Self {
            commands,
            state,
            current,
            configuration,
            stop,
            owner_stop,
            completion,
        })
    }

    pub fn status(&self) -> RouteStatus {
        self.state.borrow().clone()
    }

    /// Persist this explicit snapshot in the host's private configuration after
    /// a Connected update. Only authenticated LAN origins enter its bounded
    /// cache; TXT records and unverified candidates never become durable trust.
    pub fn configuration(&self) -> RouteConfig {
        self.configuration.lock().unwrap().clone()
    }

    pub fn watch(&self) -> BoxStream<'static, RouteStatus> {
        let mut state = self.state.clone();
        Box::pin(async_stream::stream! {
            loop {
                let value = state.borrow_and_update().clone();
                let terminal = matches!(value.phase, RoutePhase::Closed | RoutePhase::Failed);
                yield value;
                if terminal || state.changed().await.is_err() { break; }
            }
        })
    }

    pub fn current(&self) -> Option<RouteLease> {
        if self.stop.is_cancelled() || self.owner_stop.is_cancelled() {
            return None;
        }
        self.current
            .lock()
            .unwrap()
            .as_ref()
            .filter(|lease| !lease.client.lifetime().is_cancelled())
            .cloned()
    }

    /// Restarting discovery fences every callback and pending result from the old
    /// browser. Configured origins and the verified connection remain usable.
    pub async fn begin_discovery(&self) -> Result<u64, RouteError> {
        let (send, receive) = oneshot::channel();
        tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(RouteError::Closed),
            _ = self.owner_stop.cancelled() => return Err(RouteError::Closed),
            result = self.commands.send(Command::BeginDiscovery(send)) => result.map_err(|_| RouteError::Closed)?,
        }
        receive.await.map_err(|_| RouteError::Closed)?
    }

    pub fn discovery_event(&self, event: DiscoveryEvent) -> Result<(), RouteError> {
        event.validate()?;
        self.submit(Command::Discovery(event))
    }

    /// A caller may report a failed request using its lease's generation. A late
    /// failure from a retired lease cannot tear down a newer working connection.
    pub fn report_failure(&self, generation: u64, error: RouteError) -> Result<(), RouteError> {
        self.submit(Command::Failed(generation, error))
    }

    fn submit(&self, command: Command) -> Result<(), RouteError> {
        if self.stop.is_cancelled() || self.owner_stop.is_cancelled() {
            return Err(RouteError::Closed);
        }
        self.commands
            .try_send(command)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => RouteError::Capacity,
                mpsc::error::TrySendError::Closed(_) => RouteError::Closed,
            })
    }

    pub async fn close(&self) -> Result<(), RouteError> {
        self.stop.cancel();
        self.completion.wait().await
    }
}
impl Drop for RouteSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

struct Reservation(Weak<Owner>);
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(owner) = self.0.upgrade() {
            owner.route_in_use.store(false, Ordering::Release);
        }
    }
}

struct Candidate {
    /// None identifies a configured seed; discovery keys are opaque system IDs.
    service_id: Option<String>,
    revision: u64,
    browser: u64,
    kind: RouteKind,
    advertised: Option<String>,
    origins: Vec<String>,
    address: usize,
    failures: u32,
    retry_at: Instant,
}
struct Active {
    lease: RouteLease,
    candidate: u64,
    health_at: Instant,
    sync: Option<BoxFuture<'static, Result<(), ConnectError>>>,
}
#[derive(Clone, Copy)]
enum Purpose {
    Connect,
    Health(u64),
}
struct Attempt {
    candidate: u64,
    browser: u64,
    kind: RouteKind,
    purpose: Purpose,
    client: Client,
    result: BoxFuture<'static, Result<PeerIdentity, RouteError>>,
}

struct Worker {
    config: RouteConfig,
    credentials: Credentials,
    candidates: Vec<Candidate>,
    next_revision: u64,
    browser: u64,
    sequence: u64,
    route_generation: u64,
    attempt: Option<Attempt>,
    active: Option<Active>,
    lan_replay: Arc<tokio::sync::Mutex<crate::item_sync::Replay>>,
    cloud_replay: Arc<tokio::sync::Mutex<crate::item_sync::Replay>>,
    sync: Option<(ItemAccess, crate::item_sync::SyncPeerOrigin)>,
    current: Arc<Mutex<Option<RouteLease>>>,
    configuration: Arc<Mutex<RouteConfig>>,
    publish: watch::Sender<RouteStatus>,
    stop: CancellationToken,
    owner_stop: CancellationToken,
    switchback_at: Instant,
    recovering_lan: bool,
    prefer_cloud: bool,
}
impl Worker {
    fn new(
        config: RouteConfig,
        credentials: Credentials,
        current: Arc<Mutex<Option<RouteLease>>>,
        publish: watch::Sender<RouteStatus>,
        stop: CancellationToken,
        owner_stop: CancellationToken,
        sync: Option<(ItemAccess, crate::item_sync::SyncPeerOrigin)>,
    ) -> Self {
        let now = Instant::now();
        let mut origins = vec![credentials.lan.base_url.clone()];
        for origin in &config.cached_lan_origins {
            if !origins.contains(origin) {
                origins.push(origin.clone());
            }
        }
        let mut candidates = vec![Candidate {
            service_id: None,
            revision: 1,
            browser: 0,
            kind: RouteKind::Lan,
            advertised: None,
            origins,
            address: 0,
            failures: 0,
            retry_at: now,
        }];
        if let Some(cloud) = &credentials.cloud {
            candidates.push(Candidate {
                service_id: None,
                revision: 2,
                browser: 0,
                kind: RouteKind::Cloud,
                advertised: None,
                origins: vec![cloud.base_url.clone()],
                address: 0,
                failures: 0,
                retry_at: now,
            });
        }
        Self {
            configuration: Arc::new(Mutex::new(config.clone())),
            config,
            credentials,
            candidates,
            next_revision: 2,
            browser: 0,
            sequence: 0,
            route_generation: 0,
            attempt: None,
            active: None,
            lan_replay: Default::default(),
            cloud_replay: Default::default(),
            sync,
            current,
            publish,
            stop,
            owner_stop,
            switchback_at: now,
            recovering_lan: false,
            prefer_cloud: false,
        }
    }

    async fn run(&mut self, mut receive: mpsc::Receiver<Command>) -> Result<(), RouteError> {
        loop {
            if self.stop.is_cancelled() || self.owner_stop.is_cancelled() {
                break;
            }
            if self.attempt.is_none() {
                self.start_next();
            }
            self.publish_state(None);
            let delay = self.next_delay();
            let active = &mut self.active;
            let attempt = &mut self.attempt;
            tokio::select! { biased;
                _ = self.stop.cancelled() => break,
                _ = self.owner_stop.cancelled() => break,
                // Apply queued removals/restarts before accepting a ready HTTP
                // response; system callbacks that already arrived own the fence.
                command = receive.recv() => match command {
                    Some(command) => self.command(command).await?,
                    None => break,
                },
                result = async {
                    match active.as_mut().and_then(|active| active.sync.as_mut()) {
                        Some(sync) => sync.as_mut().await,
                        None => futures::future::pending().await,
                    }
                } => self.sync_finished(result).await?,
                result = async {
                    match attempt.as_mut() {
                        Some(attempt) => attempt.result.as_mut().await,
                        None => futures::future::pending().await,
                    }
                } => self.finish(result).await?,
                _ = async {
                    match delay {
                        Some(delay) => crate::sleep(delay).await,
                        None => futures::future::pending().await,
                    }
                } => {},
            }
        }
        Ok(())
    }

    async fn sync_finished(&mut self, result: Result<(), ConnectError>) -> Result<(), RouteError> {
        let generation = self
            .active
            .as_ref()
            .ok_or(RouteError::WorkerStopped)?
            .lease
            .generation;
        // An ended domain cannot reconnect by itself. Retire both loops and let
        // the route worker verify identity again before any further replication.
        let error = result
            .err()
            .map_or(RouteError::Unavailable, transport_error);
        self.command(Command::Failed(generation, error)).await
    }

    async fn command(&mut self, command: Command) -> Result<(), RouteError> {
        match command {
            Command::BeginDiscovery(reply) => {
                if reply.is_closed() {
                    return Ok(());
                }
                self.browser = self.browser.checked_add(1).ok_or(RouteError::Capacity)?;
                self.sequence = 0;
                self.candidates.retain(|c| c.service_id.is_none());
                self.cancel_stale_attempt().await;
                let _ = reply.send(Ok(self.browser));
            }
            Command::Discovery(event) => {
                if event.generation != self.browser || event.sequence <= self.sequence {
                    return Ok(());
                }
                self.sequence = event.sequence;
                if let Err(error) = self.discovery(event.kind) {
                    self.publish_state(Some(error));
                }
                self.cancel_stale_attempt().await;
            }
            Command::Failed(generation, error) => {
                if self
                    .active
                    .as_ref()
                    .is_some_and(|a| a.lease.generation == generation)
                {
                    self.cancel_attempt().await;
                    if let Some(active) = &self.active {
                        let candidate = active.candidate;
                        self.prefer_cloud = active.lease.kind == RouteKind::Lan;
                        self.failed_candidate(candidate);
                    }
                    self.retire().await?;
                    self.publish_state(Some(error));
                }
            }
        }
        Ok(())
    }

    fn discovery(&mut self, event: DiscoveryKind) -> Result<(), RouteError> {
        match event {
            DiscoveryKind::Resolved {
                service_id,
                identity,
                mut origins,
            } => {
                // Validate matching/trust before replacing any cached hint.
                if !matches_scope(&identity, &self.config.scope)
                    || identity.node_id != self.config.target_node_id
                    || !discovery_allowed(&self.credentials.lan)
                {
                    return Ok(());
                }
                for origin in &origins {
                    validate_origin(origin, &self.credentials.lan)?;
                }
                origins.sort();
                origins.dedup();
                let old = self
                    .candidates
                    .iter()
                    .position(|c| c.service_id.as_ref() == Some(&service_id));
                if let Some(index) = old {
                    let candidate = &self.candidates[index];
                    if candidate.advertised.as_ref() == Some(&identity.service_generation)
                        && candidate.origins == origins
                    {
                        return Ok(());
                    }
                } else if self.candidates.len() == MAX_CANDIDATES {
                    return Err(RouteError::Capacity);
                }
                self.next_revision = self
                    .next_revision
                    .checked_add(1)
                    .ok_or(RouteError::Capacity)?;
                let candidate = Candidate {
                    service_id: Some(service_id),
                    revision: self.next_revision,
                    browser: self.browser,
                    kind: RouteKind::Lan,
                    advertised: Some(identity.service_generation),
                    origins,
                    address: 0,
                    failures: 0,
                    retry_at: Instant::now(),
                };
                match old {
                    Some(index) => self.candidates[index] = candidate,
                    None => self.candidates.push(candidate),
                }
            }
            DiscoveryKind::Removed { service_id } => {
                self.candidates
                    .retain(|c| c.service_id.as_ref() != Some(&service_id));
                // mDNS expiry is not proof of a failed authenticated connection.
            }
            DiscoveryKind::NetworkChanged => {
                if let Some(active) = &mut self.active {
                    active.health_at = Instant::now();
                }
                // Do not reset backoff or switchback limits on repeated path events.
            }
            DiscoveryKind::Failed => return Err(RouteError::Unavailable),
        }
        Ok(())
    }

    fn start_next(&mut self) {
        let now = Instant::now();
        if let Some(active) = &self.active {
            if active.health_at <= now {
                self.attempt = Some(self.probe(
                    active.lease.client.clone(),
                    active.candidate,
                    0,
                    active.lease.kind,
                    Purpose::Health(active.lease.generation),
                    Some(active.lease.identity.service_generation.clone()),
                ));
                return;
            }
            if active.lease.kind == RouteKind::Lan || now < self.switchback_at {
                return;
            }
        }
        let cloud_current = self.active.is_some();
        let preferred = if self.prefer_cloud && !cloud_current {
            RouteKind::Cloud
        } else {
            RouteKind::Lan
        };
        let index = self
            .candidates
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                c.retry_at <= now
                    && (!cloud_current || c.kind == RouteKind::Lan)
                    && (c.kind != RouteKind::Lan
                        || !self.recovering_lan
                        || now >= self.switchback_at)
            })
            .min_by_key(|(_, c)| (c.kind != preferred, c.retry_at, c.revision))
            .map(|(index, _)| index);
        let Some(index) = index else {
            return;
        };
        let candidate = &self.candidates[index];
        let mut record = match candidate.kind {
            RouteKind::Lan => self.credentials.lan.clone(),
            RouteKind::Cloud => self.credentials.cloud.as_ref().unwrap().clone(),
        };
        record.base_url = candidate.origins[candidate.address].clone();
        let revision = candidate.revision;
        if candidate.kind == RouteKind::Lan && self.recovering_lan {
            self.switchback_at = now + SWITCHBACK_INTERVAL;
        }
        match crate::pairing::client(&record) {
            Ok(client) => {
                self.attempt = Some(self.probe(
                    client,
                    revision,
                    candidate.browser,
                    candidate.kind,
                    Purpose::Connect,
                    candidate.advertised.clone(),
                ))
            }
            Err(_) => {
                self.failed_candidate(revision);
                self.publish_state(Some(RouteError::InvalidInput));
            }
        }
    }

    fn probe(
        &self,
        client: Client,
        candidate: u64,
        browser: u64,
        kind: RouteKind,
        purpose: Purpose,
        expected_generation: Option<String>,
    ) -> Attempt {
        let scope = self.config.scope.clone();
        let node = match kind {
            RouteKind::Lan => self.config.target_node_id.clone(),
            RouteKind::Cloud => self.config.cloud.as_ref().unwrap().node_id.clone(),
        };
        let probe = client.clone();
        let result = Box::pin(async move {
            let identity = crate::timeout(ATTEMPT_TIMEOUT, probe.peer_identity(scope.clone()))
                .await
                .map_err(|_| RouteError::Timeout)?
                .map_err(transport_error)?;
            validate_identity(&identity)?;
            if !matches_scope(&identity, &scope) {
                return Err(RouteError::ScopeMismatch);
            }
            if identity.node_id != node {
                return Err(RouteError::NodeMismatch);
            }
            if expected_generation
                .as_ref()
                .is_some_and(|g| g != &identity.service_generation)
            {
                return Err(RouteError::GenerationMismatch);
            }
            Ok(identity)
        });
        Attempt {
            candidate,
            browser,
            kind,
            purpose,
            client,
            result,
        }
    }

    fn stale(&self, attempt: &Attempt) -> bool {
        match attempt.purpose {
            Purpose::Health(generation) => !self
                .active
                .as_ref()
                .is_some_and(|a| a.lease.generation == generation),
            Purpose::Connect => {
                !self
                    .candidates
                    .iter()
                    .any(|c| c.revision == attempt.candidate)
                    || (attempt.browser != 0 && attempt.browser != self.browser)
            }
        }
    }

    async fn cancel_stale_attempt(&mut self) {
        if self.attempt.as_ref().is_some_and(|a| self.stale(a)) {
            self.cancel_attempt().await;
        }
    }

    async fn cancel_attempt(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            let health = matches!(attempt.purpose, Purpose::Health(_));
            drop(attempt.result);
            if !health {
                attempt.client.close().await;
            }
        }
    }

    async fn finish(&mut self, result: Result<PeerIdentity, RouteError>) -> Result<(), RouteError> {
        let attempt = self.attempt.take().unwrap();
        let stale = self.stale(&attempt);
        drop(attempt.result);
        if stale {
            if matches!(attempt.purpose, Purpose::Connect) {
                attempt.client.close().await;
            }
            return Ok(());
        }
        match (attempt.purpose, result) {
            (Purpose::Health(_), Ok(_)) => {
                if let Some(active) = &mut self.active {
                    active.health_at = Instant::now() + HEALTH_INTERVAL;
                }
            }
            (Purpose::Connect, Ok(identity)) => {
                let origin = self
                    .candidates
                    .iter()
                    .find(|c| c.revision == attempt.candidate)
                    .map(|c| c.origins[c.address].clone())
                    .ok_or(RouteError::WorkerStopped)?;
                if attempt.kind == RouteKind::Lan && origin != self.credentials.lan.base_url {
                    let mut configuration = self.configuration.lock().unwrap();
                    configuration
                        .cached_lan_origins
                        .retain(|cached| cached != &origin);
                    configuration.cached_lan_origins.insert(0, origin.clone());
                    configuration
                        .cached_lan_origins
                        .truncate(super::MAX_ADDRESSES - 1);
                    if let Some(seed) = self
                        .candidates
                        .iter_mut()
                        .find(|c| c.kind == RouteKind::Lan && c.service_id.is_none())
                    {
                        seed.origins = std::iter::once(self.credentials.lan.base_url.clone())
                            .chain(configuration.cached_lan_origins.iter().cloned())
                            .collect();
                        seed.address = 1;
                        seed.failures = 0;
                        seed.retry_at = Instant::now();
                    }
                }
                self.route_generation = self
                    .route_generation
                    .checked_add(1)
                    .ok_or(RouteError::Capacity)?;
                let lease = RouteLease {
                    generation: self.route_generation,
                    kind: attempt.kind,
                    target_node_id: self.config.target_node_id.clone(),
                    identity,
                    origin,
                    client: attempt.client,
                };
                if let Some(previous) = self.active.take() {
                    previous.lease.client.lifetime().cancel();
                    drop(previous.sync);
                    self.current.lock().unwrap().take();
                    previous.lease.client.close().await;
                }
                let sync = self.sync.as_ref().map(|(access, origin)| {
                    let (pairing, replay) = match lease.kind {
                        RouteKind::Lan => (&self.config.lan_pairing_id, &self.lan_replay),
                        RouteKind::Cloud => (
                            &self
                                .config
                                .cloud
                                .as_ref()
                                .expect("verified cloud route has configuration")
                                .pairing_id,
                            &self.cloud_replay,
                        ),
                    };
                    crate::item_sync::sync_client(
                        access.clone(),
                        lease.client(),
                        ItemSpaceKey {
                            app_id: self.config.scope.app_id.clone(),
                            workspace_id: self.config.scope.workspace_id.clone(),
                        },
                        self.stop.clone(),
                        (pairing.clone(), lease.identity.clone(), *origin),
                        replay.clone(),
                    )
                    .boxed()
                });
                self.active = Some(Active {
                    lease: lease.clone(),
                    candidate: attempt.candidate,
                    health_at: Instant::now() + HEALTH_INTERVAL,
                    sync,
                });
                *self.current.lock().unwrap() = Some(lease);
                if attempt.kind == RouteKind::Cloud {
                    self.switchback_at = Instant::now() + SWITCHBACK_INTERVAL;
                }
                self.recovering_lan = attempt.kind == RouteKind::Cloud;
                if let Some(candidate) = self
                    .candidates
                    .iter_mut()
                    .find(|c| c.revision == attempt.candidate)
                {
                    candidate.failures = 0;
                    candidate.retry_at = Instant::now();
                }
                self.prefer_cloud = false;
                // Retain the last typed failure across a successful fallback so
                // a coalescing subscriber can still explain the route change.
                self.publish_state(None);
            }
            (_, Err(error)) => {
                self.failed_candidate(attempt.candidate);
                match attempt.purpose {
                    Purpose::Health(_) => {
                        self.retire().await?;
                    }
                    Purpose::Connect => {
                        attempt.client.close().await;
                    }
                }
                self.prefer_cloud = attempt.kind == RouteKind::Lan && self.active.is_none();
                self.publish_state(Some(error));
            }
        }
        Ok(())
    }

    fn failed_candidate(&mut self, revision: u64) {
        if let Some(candidate) = self.candidates.iter_mut().find(|c| c.revision == revision) {
            candidate.failures = candidate.failures.saturating_add(1);
            candidate.address = (candidate.address + 1) % candidate.origins.len();
            candidate.retry_at = Instant::now() + backoff(candidate.failures);
        }
    }

    async fn retire(&mut self) -> Result<(), RouteError> {
        if let Some(active) = self.active.take() {
            active.lease.client.lifetime().cancel();
            drop(active.sync);
            self.current.lock().unwrap().take();
            self.route_generation = self
                .route_generation
                .checked_add(1)
                .ok_or(RouteError::Capacity)?;
            self.publish_state(None);
            active.lease.client.close().await;
        }
        Ok(())
    }

    fn publish_state(&self, error: Option<RouteError>) {
        let active = self.active.as_ref().map(|a| &a.lease);
        self.publish.send_if_modified(|status| {
            let next = RouteStatus {
                phase: if active.is_some() {
                    RoutePhase::Connected
                } else if self.route_generation == 0
                    && status.last_error.is_none()
                    && error.is_none()
                {
                    RoutePhase::Connecting
                } else {
                    RoutePhase::Reconnecting
                },
                generation: self.route_generation,
                target_node_id: self.config.target_node_id.clone(),
                route: active.map(|a| a.kind),
                connected_node_id: active.map(|a| a.identity.node_id.clone()),
                service_generation: active.map(|a| a.identity.service_generation.clone()),
                last_error: error.or(status.last_error),
                candidates: self.candidates.len() as u32,
                attempt_in_flight: self.attempt.is_some(),
            };
            if *status == next {
                false
            } else {
                *status = next;
                true
            }
        });
    }

    fn next_delay(&self) -> Option<Duration> {
        if self.attempt.is_some() {
            return None;
        }
        let now = Instant::now();
        let mut next = self.active.as_ref().map(|a| a.health_at);
        if !self
            .active
            .as_ref()
            .is_some_and(|a| a.lease.kind == RouteKind::Lan)
        {
            let candidate = self
                .candidates
                .iter()
                .filter(|c| self.active.is_none() || c.kind == RouteKind::Lan)
                .map(|c| {
                    if c.kind == RouteKind::Lan && self.recovering_lan {
                        c.retry_at.max(self.switchback_at)
                    } else {
                        c.retry_at
                    }
                })
                .min();
            next = next.into_iter().chain(candidate).min();
        }
        next.map(|next| next.saturating_duration_since(now))
    }

    async fn cleanup(&mut self) {
        self.cancel_attempt().await;
        let _ = self.retire().await;
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        if let Some(attempt) = &self.attempt {
            attempt.client.lifetime().cancel();
        }
        if let Some(active) = &self.active {
            active.lease.client.lifetime().cancel();
        }
        self.current.lock().unwrap().take();
    }
}

fn backoff(failures: u32) -> Duration {
    FIRST_BACKOFF
        .saturating_mul(1 << failures.saturating_sub(1).min(6))
        .min(MAX_BACKOFF)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_delay_grows_and_stays_bounded() {
        assert_eq!(backoff(1), FIRST_BACKOFF);
        assert_eq!(backoff(2), Duration::from_secs(1));
        assert_eq!(backoff(100), MAX_BACKOFF);
        assert_eq!(backoff(u32::MAX), MAX_BACKOFF);
    }
}
