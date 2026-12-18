#![cfg(not(target_arch = "wasm32"))]
//! Real authenticated HTTP/TLS contract tests. Bonjour radio discovery is a
//! separate Apple host acceptance test; these fixtures never bypass TLS trust.
mod support;
use connectrpc::{RequestContext, ServiceRequest, ServiceResult};
use futures::StreamExt;
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener, sync::Notify};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{ApplyItems, GetItem, ItemBodyKey, ItemMutation, ItemRef, ItemSpaceKey},
    lan::{self, AccessConfig, LanConfig},
    peer::{
        CloudRoute, DiscoveryEvent, DiscoveryKind, MAX_ADDRESSES, MAX_CANDIDATES, PeerScope,
        PeerService, RouteConfig, RouteError, RouteKind, RoutePhase, RouteSession, RouteStatus,
        SWITCHBACK_INTERVAL,
    },
    proto::weft::peers::v1::{
        IdentifyRequest, PeerIdentity, PeerService as PeerRpc, PeerServiceExt,
    },
    rpc,
    service::Owner,
};
use weft_storage::pairings::{PairingRecord, PairingRoute};

const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const WRONG_TOKEN: &str = "1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

fn scope() -> PeerScope {
    PeerScope {
        app_id: "aster".into(),
        workspace_id: "aster-local".into(),
    }
}

#[derive(Default)]
struct Gate {
    blocked: AtomicBool,
    calls: AtomicUsize,
    release: Notify,
}
impl Gate {
    fn block(&self) {
        self.blocked.store(true, Ordering::SeqCst);
    }
    fn unblock(&self) {
        self.blocked.store(false, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}
#[derive(Clone)]
struct FaultService {
    service: PeerService,
    gate: Arc<Gate>,
}
#[allow(refining_impl_trait)]
impl PeerRpc for FaultService {
    async fn identify(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, IdentifyRequest>,
    ) -> ServiceResult<PeerIdentity> {
        self.gate.calls.fetch_add(1, Ordering::SeqCst);
        loop {
            let ready = self.gate.release.notified();
            if !self.gate.blocked.load(Ordering::SeqCst) {
                break;
            }
            ready.await;
        }
        self.service.identify(ctx, request).await
    }
}

struct Node {
    owner: Arc<Owner>,
    service: PeerService,
    cert: String,
    key: String,
    address: SocketAddr,
    tls: bool,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
    gate: Arc<Gate>,
}
impl Node {
    async fn new(tls: bool, names: &[&str]) -> Self {
        let rcgen::CertifiedKey { cert, signing_key } = rcgen::generate_simple_self_signed(
            names.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let mut node = Self {
            service: PeerService::new(owner.clone(), scope()).unwrap(),
            owner,
            cert: cert.pem(),
            key: signing_key.serialize_pem(),
            address: listener.local_addr().unwrap(),
            tls,
            stop: CancellationToken::new(),
            task: None,
            gate: Arc::new(Gate::default()),
        };
        node.serve(listener);
        node
    }
    fn url(&self) -> String {
        format!(
            "{}://{}",
            if self.tls { "https" } else { "http" },
            self.address
        )
    }
    fn serve(&mut self, listener: TcpListener) {
        self.stop = CancellationToken::new();
        let handler = Arc::new(FaultService {
            service: self.service.clone(),
            gate: self.gate.clone(),
        });
        let router = PeerServiceExt::register(
            handler,
            rpc::router(rpc::Handler::scoped_owner(
                self.owner.clone(),
                false,
                Arc::new(|_, _| Ok(())),
            )),
        );
        let service = rpc::configured_service(router);
        let stop = self.stop.clone();
        self.task = Some(if self.tls {
            let config =
                LanConfig::from_pem(self.cert.as_bytes(), self.key.as_bytes(), TOKEN).unwrap();
            tokio::spawn(lan::serve_lan_service(listener, service, stop, config))
        } else {
            tokio::spawn(lan::serve_ssh_loopback_service(
                listener,
                service,
                stop,
                AccessConfig::new(TOKEN).unwrap(),
            ))
        });
    }
    async fn stop_listener(&mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            tokio::time::timeout(Duration::from_secs(4), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }
    async fn restart(&mut self) {
        self.stop_listener().await;
        self.service = PeerService::new(self.owner.clone(), scope()).unwrap();
        self.serve(TcpListener::bind(self.address).await.unwrap());
    }
    async fn close(mut self) {
        self.stop_listener().await;
        self.owner.close().await.unwrap();
    }
    fn pairing(&self, id: &str) -> PairingRecord {
        PairingRecord {
            id: id.into(),
            app_id: scope().app_id,
            workspace_id: scope().workspace_id,
            base_url: self.url(),
            trusted_cert_pem: if self.tls {
                self.cert.clone()
            } else {
                String::new()
            },
            bearer_token: TOKEN.into(),
            route: if self.tls {
                PairingRoute::Https
            } else {
                PairingRoute::SshLoopback
            },
            enabled: true,
        }
    }
    fn event(&self, generation: u64, sequence: u64, id: &str) -> DiscoveryEvent {
        DiscoveryEvent {
            generation,
            sequence,
            kind: DiscoveryKind::Resolved {
                service_id: id.into(),
                identity: self.service.identity(),
                origins: vec![self.url()],
            },
        }
    }
}

async fn save(owner: &Owner, record: PairingRecord) {
    owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(record)
                    .await
                    .map_err(|_| weft_core::ConnectError::internal("test pairing"))?;
                Ok(())
            })
        })
        .await
        .unwrap();
}
fn config(lan: &Node, cloud: Option<&Node>) -> RouteConfig {
    RouteConfig {
        scope: scope(),
        target_node_id: lan.owner.identity().into(),
        lan_pairing_id: "lan".into(),
        cloud: cloud.map(|cloud| CloudRoute {
            pairing_id: "cloud".into(),
            node_id: cloud.owner.identity().into(),
        }),
        cached_lan_origins: vec![],
    }
}
async fn session(lan: &Node, cloud: Option<&Node>) -> (Arc<Owner>, RouteSession) {
    let owner = Owner::open_with_route("sqlite::memory:", &config(lan, cloud))
        .await
        .unwrap();
    save(&owner, lan.pairing("lan")).await;
    if let Some(cloud) = cloud {
        save(&owner, cloud.pairing("cloud")).await;
    }
    let route = RouteSession::open(&owner, config(lan, cloud))
        .await
        .unwrap();
    (owner, route)
}
async fn wait_status(
    route: &RouteSession,
    predicate: impl Fn(&RouteStatus) -> bool,
) -> RouteStatus {
    tokio::time::timeout(Duration::from_secs(18), async {
        let mut stream = route.watch();
        while let Some(status) = stream.next().await {
            if predicate(&status) {
                return status;
            }
        }
        panic!("route closed before the expected state");
    })
    .await
    .expect("route state deadline")
}
async fn wait_calls(gate: &Gate, expected: usize) {
    tokio::time::timeout(Duration::from_secs(12), async {
        while gate.calls.load(Ordering::SeqCst) < expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn item_space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: scope().app_id,
        workspace_id: scope().workspace_id,
    }
}

async fn edit_document(client: &Client, key: &ItemBodyKey, command: &str, value: &str) {
    client
        .item_apply(ApplyItems {
            space: key.space.clone(),
            command_id: command.into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(key.item_id.clone()),
                title: value.into(),
            }],
        })
        .await
        .unwrap();
    client
        .item_body_edit(support::edit(key, command, None, value))
        .await
        .unwrap();
}

// All writes below enter only the local Owner. Only the route's actual sync
// loops can carry them to the TLS peer; these helpers never import/copy batches.
async fn replicated(owner: &Owner, key: &ItemBodyKey, expected: &str) {
    tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            let item = owner
                .item_get(GetItem {
                    space: key.space.clone(),
                    item_id: key.item_id.clone(),
                })
                .await;
            let body = owner.item_body_get(key.clone()).await.unwrap();
            if item.is_ok_and(|item| item.summary.title == expected)
                && body.text.as_deref() == Some(expected)
                && body.state.pending == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("verified route did not replicate both Item metadata and body");
}

async fn absent(owner: &Owner, key: &ItemBodyKey) {
    assert_eq!(
        owner
            .item_get(GetItem {
                space: key.space.clone(),
                item_id: key.item_id.clone(),
            })
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::NotFound
    );
    assert_eq!(
        owner.item_body_get(key.clone()).await.unwrap().state.head,
        0
    );
}

fn retired(client: &Client) {
    assert!(client.lifetime().is_cancelled());
    assert!(client.stats.closed.load(Ordering::Relaxed));
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn verified_tls_route_starts_real_organization_and_body_sync_after_identity() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    lan.gate.block();
    let config = config(&lan, None);
    let owner = Owner::open_with_route("sqlite::memory:", &config)
        .await
        .unwrap();
    save(&owner, lan.pairing("lan")).await;
    let local = Client::direct(owner.clone());
    let key = support::create_document(&local, &item_space(), "before-identity").await;
    edit_document(&local, &key, "queued-edit", "queued").await;
    let route = RouteSession::open_with_item_sync(&owner, config)
        .await
        .unwrap();
    wait_calls(&lan.gate, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(route.current().is_none());
    absent(&lan.owner, &key).await;

    lan.gate.unblock();
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    replicated(&lan.owner, &key, "queued").await;
    let lease = route.current().unwrap();
    assert!(lease.client().stats.watches.load(Ordering::Relaxed) > 0);

    // Mutating after the handshake exercises ongoing synchronization, not only
    // initial catch-up or a direct RPC sent through a verified Client.
    edit_document(&local, &key, "online-edit", "after verification").await;
    replicated(&lan.owner, &key, "after verification").await;
    let remote_ui = Client::direct(lan.owner.clone());
    edit_document(&remote_ui, &key, "peer-edit", "back from peer").await;
    replicated(&owner, &key, "back from peer").await;
    assert_eq!(route.current().unwrap().generation, lease.generation);

    route.close().await.unwrap();
    retired(&lease.client());
    local.close().await;
    remote_ui.close().await;
    owner.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
async fn host_configured_https_sync_recovers_without_persisting_a_pair() {
    async fn wait_title(owner: &Owner, key: &ItemBodyKey, title: &str) {
        let mut changes = owner.changes();
        let request = GetItem {
            space: key.space.clone(),
            item_id: key.item_id.clone(),
        };
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                changes.borrow_and_update().clone().unwrap();
                match owner.item_get(request.clone()).await {
                    Ok(item) if item.summary.title == title => return,
                    Ok(_) => (),
                    Err(error) if error.code == weft_core::ErrorCode::NotFound => (),
                    Err(error) => panic!("local Item query failed: {error}"),
                }
                changes.changed().await.unwrap();
            }
        })
        .await
        .expect("metadata did not reach the client");
    }
    let mut nas = Node::new(true, &["127.0.0.1"]).await;
    let configuration = config(&nas, None);
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("client.db").display()
    );
    Owner::migrate(&database).await.unwrap();
    let remote = Client::direct(nas.owner.clone());
    let key = support::create_document(&remote, &item_space(), "imported").await;
    edit_document(&remote, &key, "initial", "existing member").await;

    let open = async || {
        Owner::open_existing_with_route(&database, Some(&configuration))
            .await
            .unwrap()
    };
    let local = open().await;
    let mut wrong = configuration.clone();
    wrong.target_node_id = "different-node".into();
    let rejected = RouteSession::open_fixed_with_item_sync(&local, wrong, nas.pairing("lan"))
        .await
        .unwrap();
    wait_status(&rejected, |status| {
        status.last_error == Some(RouteError::NodeMismatch)
    })
    .await;
    absent(&local, &key).await;
    rejected.close().await.unwrap();

    let route =
        RouteSession::open_fixed_with_item_sync(&local, configuration.clone(), nas.pairing("lan"))
            .await
            .unwrap();
    wait_title(&local, &key, "existing member").await;
    assert_eq!(
        local.item_body_get(key.clone()).await.unwrap().state.head,
        0
    );
    let first = route.current().unwrap();
    nas.restart().await;
    wait_status(&route, |status| {
        status.phase == RoutePhase::Connected && status.generation > first.generation
    })
    .await;
    edit_document(&remote, &key, "incremental", "after reconnect").await;
    wait_title(&local, &key, "after reconnect").await;
    route.close().await.unwrap();
    retired(&first.client());
    local.close().await.unwrap();

    let local = open().await;
    assert!(matches!(
        RouteSession::open_with_item_sync(&local, configuration.clone()).await,
        Err(RouteError::PairingUnavailable)
    ));
    let route = RouteSession::open_fixed_with_item_sync(&local, configuration, nas.pairing("lan"))
        .await
        .unwrap();
    edit_document(&remote, &key, "later", "after strict reopen").await;
    wait_title(&local, &key, "after strict reopen").await;
    route.close().await.unwrap();
    local.close().await.unwrap();
    remote.close().await;
    nas.close().await;
}

#[tokio::test]
async fn route_generation_stops_old_sync_while_old_tls_peer_remains_available() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let cloud = Node::new(true, &["127.0.0.1"]).await;
    let config = config(&lan, Some(&cloud));
    let owner = Owner::open_with_route("sqlite::memory:", &config)
        .await
        .unwrap();
    save(&owner, lan.pairing("lan")).await;
    save(&owner, cloud.pairing("cloud")).await;
    let local = Client::direct(owner.clone());
    let key = support::create_document(&local, &item_space(), "route-switch").await;
    edit_document(&local, &key, "initial-edit", "on LAN").await;
    let route = RouteSession::open_with_item_sync(&owner, config)
        .await
        .unwrap();
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    replicated(&lan.owner, &key, "on LAN").await;
    let old = route.current().unwrap();
    assert!(old.client().stats.watches.load(Ordering::Relaxed) > 0);

    // Keep Item RPCs on the old TLS server alive. Block only re-verification so
    // an independent stale synchronizer would still leak the following writes.
    lan.gate.block();
    route
        .report_failure(old.generation, RouteError::Unavailable)
        .unwrap();
    let next = wait_status(&route, |s| s.route == Some(RouteKind::Cloud)).await;
    assert!(next.generation > old.generation);
    retired(&old.client());
    let current = route.current().unwrap();
    edit_document(&local, &key, "cloud-edit", "on cloud").await;
    replicated(&cloud.owner, &key, "on cloud").await;
    let added = support::create_document(&local, &item_space(), "after-switch").await;
    edit_document(&local, &added, "new-body", "cloud only").await;
    replicated(&cloud.owner, &added, "cloud only").await;

    // Observe longer than a body polling interval with the old Item endpoint
    // still reachable. Neither its metadata nor its body may receive new data.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let old_endpoint = Client::peer(&lan.url(), &lan.cert, TOKEN).unwrap();
    assert_eq!(
        old_endpoint
            .item_get(GetItem {
                space: key.space.clone(),
                item_id: key.item_id.clone(),
            })
            .await
            .unwrap()
            .summary
            .title,
        "on LAN"
    );
    assert_eq!(
        old_endpoint
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("on LAN")
    );
    absent(&lan.owner, &added).await;
    retired(&old.client());
    assert_eq!(route.current().unwrap().generation, current.generation);

    route.close().await.unwrap();
    retired(&current.client());
    old_endpoint.close().await;
    local.close().await;
    owner.close().await.unwrap();
    lan.gate.unblock();
    lan.close().await;
    cloud.close().await;
}

#[tokio::test]
async fn authenticated_but_wrong_node_cannot_start_either_sync_domain() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let mut config = config(&lan, None);
    config.target_node_id = "different-execution-node".into();
    let owner = Owner::open_with_route("sqlite::memory:", &config)
        .await
        .unwrap();
    save(&owner, lan.pairing("lan")).await;
    let local = Client::direct(owner.clone());
    let key = support::create_document(&local, &item_space(), "unverified").await;
    edit_document(&local, &key, "private-edit", "must stay local").await;
    let route = RouteSession::open_with_item_sync(&owner, config)
        .await
        .unwrap();
    wait_status(&route, |s| s.last_error == Some(RouteError::NodeMismatch)).await;
    wait_calls(&lan.gate, 2).await;
    assert!(route.current().is_none());
    absent(&lan.owner, &key).await;
    route.close().await.unwrap();
    local.close().await;
    owner.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
async fn tls_lan_failure_cloud_fallback_and_rate_limited_lan_recovery() {
    let mut lan = Node::new(true, &["127.0.0.1"]).await;
    let cloud = Node::new(true, &["127.0.0.1"]).await;
    let (owner, route) = session(&lan, Some(&cloud)).await;
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    let original = route.current().unwrap();
    assert_eq!(
        original
            .client()
            .peer_identity(scope())
            .await
            .unwrap()
            .node_id,
        lan.owner.identity()
    );
    lan.stop_listener().await;
    let cloud_status = wait_status(&route, |s| s.route == Some(RouteKind::Cloud)).await;
    let on_cloud = tokio::time::Instant::now();
    assert_eq!(cloud_status.target_node_id, lan.owner.identity());
    assert_eq!(
        cloud_status.connected_node_id.as_deref(),
        Some(cloud.owner.identity())
    );
    assert!(original.client().lifetime().is_cancelled());
    assert!(original.client().peer_identity(scope()).await.is_err());
    lan.restart().await;
    let browser = route.begin_discovery().await.unwrap();
    route
        .discovery_event(lan.event(browser, 1, "same-name._weft-peer._tcp.local/1"))
        .unwrap();
    // Repeated path hints cannot bypass the five-second switchback budget.
    for sequence in 2..10 {
        route
            .discovery_event(DiscoveryEvent {
                generation: browser,
                sequence,
                kind: DiscoveryKind::NetworkChanged,
            })
            .unwrap();
    }
    let restored = wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    assert!(on_cloud.elapsed() >= SWITCHBACK_INTERVAL.saturating_sub(Duration::from_millis(100)));
    assert!(restored.generation > cloud_status.generation);
    assert_eq!(
        restored.service_generation.as_deref(),
        Some(lan.service.identity().service_generation.as_str())
    );
    route
        .report_failure(original.generation, RouteError::Unavailable)
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(route.current().unwrap().generation, restored.generation);
    route.close().await.unwrap();
    assert_eq!(route.status().phase, RoutePhase::Closed);
    owner.close().await.unwrap();
    lan.close().await;
    cloud.close().await;
}

#[tokio::test]
async fn cloud_outage_and_discovery_reset_do_not_clear_configured_lan() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let mut cloud = Node::new(true, &["127.0.0.1"]).await;
    cloud.stop_listener().await;
    let (owner, route) = session(&lan, Some(&cloud)).await;
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    let lease = route.current().unwrap();
    let old_browser = route.begin_discovery().await.unwrap();
    let browser = route.begin_discovery().await.unwrap();
    route
        .discovery_event(lan.event(old_browser, 99, "stale"))
        .unwrap();
    route
        .discovery_event(lan.event(browser, 1, "same-name"))
        .unwrap();
    let mut wrong_workspace = lan.event(browser, 2, "same-name");
    if let DiscoveryKind::Resolved { identity, .. } = &mut wrong_workspace.kind {
        identity.workspace_id = "another".into();
    }
    route.discovery_event(wrong_workspace).unwrap();
    let mut wrong_node = lan.event(browser, 3, "same-name");
    if let DiscoveryKind::Resolved { identity, .. } = &mut wrong_node.kind {
        identity.node_id = "other-node".into();
    }
    route.discovery_event(wrong_node).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(route.status().candidates, 3);
    assert_eq!(route.current().unwrap().generation, lease.generation);
    assert_eq!(
        lease.client().peer_identity(scope()).await.unwrap().node_id,
        lan.owner.identity()
    );
    route.close().await.unwrap();
    owner.close().await.unwrap();
    lan.close().await;
    cloud.close().await;
}

#[tokio::test]
async fn persisted_pairings_and_explicit_config_reopen_without_cloud_or_discovery() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let cloud = Node::new(true, &["127.0.0.1"]).await;
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("peer.db").display()
    );
    let owner = Owner::open(&database).await.unwrap();
    save(&owner, lan.pairing("lan")).await;
    save(&owner, cloud.pairing("cloud")).await;
    let encoded = serde_json::to_vec(&config(&lan, Some(&cloud))).unwrap();
    owner.close().await.unwrap();
    cloud.close().await;
    let configuration: RouteConfig = serde_json::from_slice(&encoded).unwrap();
    let reopened = Owner::open_with_route(&database, &configuration)
        .await
        .unwrap();
    let direct = Client::direct(reopened.clone());
    assert_eq!(
        direct
            .via_pair("aster", "aster-local", "lan")
            .await
            .err()
            .unwrap()
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    assert_eq!(
        direct
            .item_pair(weft_core::proto::weft::items::v1::PairRequest {
                scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
                    app_id: "aster".into(),
                    workspace_id: "aster-local".into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: "lan".into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::FailedPrecondition
    );
    let mut fixed = direct.item_watch_peer(weft_core::proto::weft::items::v1::PeerRequest {
        scope: Some(weft_core::proto::weft::items::v1::ItemSpaceKey {
            app_id: "aster".into(),
            workspace_id: "aster-local".into(),
            ..Default::default()
        })
        .into(),
        pairing_id: "lan".into(),
        ..Default::default()
    });
    assert_eq!(
        fixed.next().await.unwrap().unwrap_err().code,
        weft_core::ErrorCode::NotFound
    );
    drop(fixed);
    direct.close().await;
    let route = RouteSession::open(&reopened, configuration).await.unwrap();
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    assert_eq!(
        route
            .current()
            .unwrap()
            .client()
            .peer_identity(scope())
            .await
            .unwrap()
            .node_id,
        lan.owner.identity()
    );
    route.close().await.unwrap();
    reopened.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
async fn real_tls_rejects_wrong_token_untrusted_certificate_hostname_and_node() {
    for case in ["token", "certificate", "hostname", "node", "workspace"] {
        let names = if case == "hostname" {
            vec!["wrong.example"]
        } else {
            vec!["127.0.0.1"]
        };
        let lan = Node::new(true, &names).await;
        let cloud = Node::new(true, &["127.0.0.1"]).await;
        let mut record = lan.pairing("lan");
        let mut config = config(&lan, Some(&cloud));
        match case {
            "token" => record.bearer_token = WRONG_TOKEN.into(),
            "certificate" => record.trusted_cert_pem = cloud.cert.clone(),
            "node" => config.target_node_id = "incorrect-stable-node".into(),
            "workspace" => {
                config.scope.workspace_id = "other-space".into();
                record.workspace_id = "other-space".into();
            }
            _ => {}
        }
        let owner = Owner::open_with_route("sqlite::memory:", &config)
            .await
            .unwrap();
        save(&owner, record).await;
        let mut cloud_record = cloud.pairing("cloud");
        cloud_record.workspace_id = config.scope.workspace_id.clone();
        save(&owner, cloud_record).await;
        let route = RouteSession::open(&owner, config).await.unwrap();
        let status = wait_status(&route, |s| s.last_error.is_some() || s.route.is_some()).await;
        assert_ne!(status.route, Some(RouteKind::Lan), "{case}");
        let expected = match case {
            "token" => RouteError::Unauthenticated,
            "node" => RouteError::NodeMismatch,
            "workspace" => RouteError::ScopeMismatch,
            _ => RouteError::Unavailable,
        };
        assert_eq!(status.last_error, Some(expected), "{case}");
        if case != "workspace" {
            wait_status(&route, |s| s.route == Some(RouteKind::Cloud)).await;
        }
        route.close().await.unwrap();
        owner.close().await.unwrap();
        lan.close().await;
        cloud.close().await;
    }
}

#[tokio::test]
async fn authenticated_http_loopback_keeps_node_checks_and_never_accepts_plaintext_discovery() {
    let lan = Node::new(false, &["127.0.0.1"]).await;
    let (owner, route) = session(&lan, None).await;
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    assert_eq!(
        route
            .current()
            .unwrap()
            .client()
            .peer_identity(scope())
            .await
            .unwrap()
            .node_id,
        lan.owner.identity()
    );
    let browser = route.begin_discovery().await.unwrap();
    assert_eq!(
        route.discovery_event(lan.event(browser, 1, "plaintext")),
        Err(RouteError::InvalidInput)
    );
    let wrong = Client::authenticated_loopback(&lan.url(), WRONG_TOKEN).unwrap();
    assert_eq!(
        wrong.peer_identity(scope()).await.unwrap_err().code,
        weft_core::ErrorCode::Unauthenticated
    );
    wrong.close().await;
    route.close().await.unwrap();
    owner.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
async fn delayed_tls_result_is_fenced_after_browser_restart_and_service_removal() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    lan.gate.block();
    let owner = Owner::open_with_route("sqlite::memory:", &config(&lan, None))
        .await
        .unwrap();
    // Hold an unused listener without serving TLS, so the configured seed cannot
    // masquerade as the discovered route and cannot be rebound by another test.
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut record = lan.pairing("lan");
    record.base_url = format!("https://{}", unused.local_addr().unwrap());
    save(&owner, record).await;
    let route = RouteSession::open(&owner, config(&lan, None))
        .await
        .unwrap();
    let browser = route.begin_discovery().await.unwrap();
    route
        .discovery_event(lan.event(browser, 1, "same-name"))
        .unwrap();
    wait_calls(&lan.gate, 1).await;
    let second = route.begin_discovery().await.unwrap();
    lan.gate.unblock();
    route
        .discovery_event(lan.event(browser, 2, "same-name"))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(route.current().is_none());
    lan.gate.block();
    route
        .discovery_event(lan.event(second, 1, "same-name"))
        .unwrap();
    wait_calls(&lan.gate, 2).await;
    route
        .discovery_event(DiscoveryEvent {
            generation: second,
            sequence: 2,
            kind: DiscoveryKind::Removed {
                service_id: "same-name".into(),
            },
        })
        .unwrap();
    // Completion races a queued removal. The removal must own the fence even
    // when its command and the HTTP response become ready in the same turn.
    lan.gate.unblock();
    wait_status(&route, |s| s.candidates == 1).await;
    route
        .discovery_event(lan.event(second, 1, "same-name"))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(route.current().is_none());
    route
        .discovery_event(lan.event(second, 3, "same-name"))
        .unwrap();
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    let directory = tempfile::tempdir().unwrap();
    let configuration_path = directory.path().join("route.json");
    std::fs::write(
        &configuration_path,
        serde_json::to_vec(&route.configuration()).unwrap(),
    )
    .unwrap();
    assert_eq!(route.configuration().cached_lan_origins, [lan.url()]);
    route.close().await.unwrap();
    let recovered = RouteSession::open(
        &owner,
        serde_json::from_slice(&std::fs::read(configuration_path).unwrap()).unwrap(),
    )
    .await
    .unwrap();
    wait_status(&recovered, |s| s.route == Some(RouteKind::Lan)).await;
    assert_eq!(recovered.current().unwrap().origin, lan.url());
    recovered.close().await.unwrap();
    owner.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
async fn wrong_advertised_generation_cannot_replace_healthy_cloud() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let cloud = Node::new(true, &["127.0.0.1"]).await;
    let owner = Owner::open_with_route("sqlite::memory:", &config(&lan, Some(&cloud)))
        .await
        .unwrap();
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut record = lan.pairing("lan");
    record.base_url = format!("https://{}", unused.local_addr().unwrap());
    save(&owner, record).await;
    save(&owner, cloud.pairing("cloud")).await;
    let route = RouteSession::open(&owner, config(&lan, Some(&cloud)))
        .await
        .unwrap();
    wait_status(&route, |s| s.route == Some(RouteKind::Cloud)).await;
    let lease = route.current().unwrap();
    let browser = route.begin_discovery().await.unwrap();
    let mut event = lan.event(browser, 1, "same-name");
    if let DiscoveryKind::Resolved { identity, .. } = &mut event.kind {
        identity.service_generation = "retired-generation".into();
    }
    route.discovery_event(event).unwrap();
    wait_status(&route, |s| {
        s.last_error == Some(RouteError::GenerationMismatch)
    })
    .await;
    assert_eq!(route.current().unwrap().generation, lease.generation);
    assert_eq!(
        lease.client().peer_identity(scope()).await.unwrap().node_id,
        cloud.owner.identity()
    );
    route.close().await.unwrap();
    owner.close().await.unwrap();
    lan.close().await;
    cloud.close().await;
}

#[tokio::test]
async fn candidate_and_event_bounds_keep_the_verified_client_and_close_is_repeatable() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let (owner, route) = session(&lan, None).await;
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    let lease = route.current().unwrap();
    let browser = route.begin_discovery().await.unwrap();
    for index in 1..MAX_CANDIDATES {
        route
            .discovery_event(lan.event(browser, index as u64, &format!("service-{index}")))
            .unwrap();
        wait_status(&route, |s| s.candidates as usize == index + 1).await;
    }
    route
        .discovery_event(lan.event(browser, MAX_CANDIDATES as u64, "overflow"))
        .unwrap();
    wait_status(&route, |s| s.last_error == Some(RouteError::Capacity)).await;
    assert_eq!(route.status().candidates as usize, MAX_CANDIDATES);
    let mut oversize = lan.event(browser, 99, "addresses");
    if let DiscoveryKind::Resolved { origins, .. } = &mut oversize.kind {
        *origins = vec![lan.url(); MAX_ADDRESSES + 1];
    }
    assert_eq!(route.discovery_event(oversize), Err(RouteError::Capacity));
    assert_eq!(route.current().unwrap().generation, lease.generation);
    route.close().await.unwrap();
    route.close().await.unwrap();
    assert!(lease.client().lifetime().is_cancelled());
    assert!(route.current().is_none());
    assert_eq!(
        route.discovery_event(lan.event(browser, 100, "closed")),
        Err(RouteError::Closed)
    );
    owner.close().await.unwrap();
    lan.close().await;
}

#[tokio::test]
async fn close_cancels_a_pending_real_tls_probe_without_waiting_for_its_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let configuration = RouteConfig {
        scope: scope(),
        target_node_id: "configured-node".into(),
        lan_pairing_id: "lan".into(),
        cloud: None,
        cached_lan_origins: vec![],
    };
    let owner = Owner::open_with_route("sqlite::memory:", &configuration)
        .await
        .unwrap();
    save(
        &owner,
        PairingRecord {
            id: "lan".into(),
            app_id: scope().app_id,
            workspace_id: scope().workspace_id,
            base_url: format!("https://{}", listener.local_addr().unwrap()),
            trusted_cert_pem: String::new(),
            bearer_token: TOKEN.into(),
            route: PairingRoute::Https,
            enabled: true,
        },
    )
    .await;
    let route = RouteSession::open(&owner, configuration).await.unwrap();
    let (_socket, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(route.status().attempt_in_flight);
    tokio::time::timeout(Duration::from_secs(1), route.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(route.status().phase, RoutePhase::Closed);
    assert!(!route.status().attempt_in_flight);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn disabled_pairing_cannot_connect_and_owner_shutdown_stops_the_route() {
    let lan = Node::new(true, &["127.0.0.1"]).await;
    let owner = Owner::open_with_route("sqlite::memory:", &config(&lan, None))
        .await
        .unwrap();
    let mut disabled = lan.pairing("lan");
    disabled.enabled = false;
    save(&owner, disabled).await;
    assert!(matches!(
        RouteSession::open(&owner, config(&lan, None)).await,
        Err(RouteError::PairingUnavailable)
    ));
    assert_eq!(lan.gate.calls.load(Ordering::SeqCst), 0);
    save(&owner, lan.pairing("lan")).await;
    let route = RouteSession::open(&owner, config(&lan, None))
        .await
        .unwrap();
    wait_status(&route, |s| s.route == Some(RouteKind::Lan)).await;
    assert!(matches!(
        RouteSession::open(&owner, config(&lan, None)).await,
        Err(RouteError::Capacity)
    ));
    let lease = route.current().unwrap();
    owner.close().await.unwrap();
    wait_status(&route, |s| s.phase == RoutePhase::Closed).await;
    route.close().await.unwrap();
    assert!(lease.client().lifetime().is_cancelled());
    lan.close().await;
}

#[test]
fn bounded_bonjour_txt_is_decoded_in_rust_and_rejects_ambiguous_identity() {
    let txt = b"\x09app=aster\x15workspace=aster-local\x09node=node\x0egeneration=one";
    let event =
        DiscoveryEvent::bonjour_resolved(1, 1, "name.local/1".into(), txt, "machine.local.", 8443)
            .unwrap();
    match event.kind {
        DiscoveryKind::Resolved {
            identity, origins, ..
        } => {
            assert_eq!(identity.node_id, "node");
            assert_eq!(origins, ["https://machine.local:8443"]);
        }
        _ => panic!("resolved event expected"),
    }
    let mut duplicate = txt.to_vec();
    duplicate.extend_from_slice(b"\x09APP=other");
    assert!(
        DiscoveryEvent::bonjour_resolved(1, 2, "name".into(), &duplicate, "machine.local", 8443)
            .is_err()
    );
    assert!(
        DiscoveryEvent::bonjour_resolved(
            1,
            2,
            "name".into(),
            &txt[..txt.len() - 1],
            "machine.local",
            8443
        )
        .is_err()
    );
    assert!(
        DiscoveryEvent::bonjour_resolved(1, 2, "name".into(), txt, "user@machine.local", 8443)
            .is_err()
    );
}
