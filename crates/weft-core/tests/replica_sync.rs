//! D08: the shared engine over real HTTPS, with offline writes on both sides, forwarding, recovery, and Rust stream cleanup.
use futures::StreamExt;
use std::{
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{
    client::Client,
    lan::{self, LanConfig},
    proto::weft::v1::*,
    service::Owner,
    sync,
};
const WORKSPACE: &str = "lan-demo";
const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
struct Node {
    owner: Arc<Owner>,
    url: String,
    cert: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Node {
    async fn new(url: &str) -> Self {
        let address = std::env::var("WEFT_TEST_LAN_IP").unwrap_or_else(|_| "127.0.0.1".into());
        let identity = rcgen::generate_simple_self_signed(vec![address.clone()]).unwrap();
        let cert = identity.cert.pem();
        let key = identity.signing_key.serialize_pem();
        let listener = TcpListener::bind(format!("{address}:0")).await.unwrap();
        let address = format!("https://{}", listener.local_addr().unwrap());
        let owner = Owner::open(url).await.unwrap();
        let stop = CancellationToken::new();
        let config = LanConfig::from_pem(cert.as_bytes(), key.as_bytes(), TOKEN).unwrap();
        let task = tokio::spawn(lan::serve_lan(
            listener,
            owner.clone(),
            stop.clone(),
            config,
        ));
        Self {
            owner,
            url: address,
            cert,
            stop,
            task,
        }
    }
    fn client(&self) -> Client {
        Client::peer(&self.url, &self.cert, TOKEN).unwrap()
    }
    fn config(&self) -> SyncConfigRequest {
        SyncConfigRequest {
            workspace_id: WORKSPACE.into(),
            base_url: self.url.clone(),
            trusted_cert_pem: self.cert.clone(),
            bearer_token: TOKEN.into(),
            enabled: true,
            ..Default::default()
        }
    }
    async fn stop(self) {
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
        self.owner.close().await.unwrap();
    }
}
async fn add(owner: &Arc<Owner>, id: &str, delta: i64) {
    owner
        .replica_add(ReplicaAddRequest {
            workspace_id: WORKSPACE.into(),
            operation_id: id.into(),
            delta,
            ..Default::default()
        })
        .await
        .unwrap();
}
async fn total(owner: &Arc<Owner>, expected: &str) {
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut states = owner.replica_watch(WORKSPACE);
        loop {
            if states.next().await.unwrap().unwrap().total == expected {
                break;
            }
        }
    })
    .await
    .unwrap();
}
async fn offline(owner: &Arc<Owner>) {
    owner
        .sync_configure(SyncConfigRequest {
            workspace_id: WORKSPACE.into(),
            enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_three_replicas_merge_offline_facts_and_forward_imported_changes() {
    let a = Node::new("sqlite::memory:").await;
    let b = Node::new("sqlite::memory:").await;
    let c = Node::new("sqlite::memory:").await;
    add(&a.owner, "a-offline", i64::MAX).await;
    add(&b.owner, "b-offline", i64::MAX).await;
    add(&c.owner, "c-offline", -3).await;
    let expected = (2 * i128::from(i64::MAX) - 3).to_string();
    // A and C connect only to B; there is no central directory, public discovery, UDP, or central account.
    a.owner.sync_configure(b.config()).await.unwrap();
    c.owner.sync_configure(b.config()).await.unwrap();
    for node in [&a, &b, &c] {
        total(&node.owner, &expected).await;
    }
    offline(&a.owner).await;
    offline(&c.owner).await;
    add(&a.owner, "a-offline-2", -i64::MAX).await;
    add(&c.owner, "c-offline-2", -i64::MAX).await;
    assert_ne!(
        a.owner.replica_query(WORKSPACE).await.unwrap().total,
        b.owner.replica_query(WORKSPACE).await.unwrap().total
    );
    a.owner.sync_configure(b.config()).await.unwrap();
    c.owner.sync_configure(b.config()).await.unwrap();
    for node in [&a, &b, &c] {
        total(&node.owner, "-3").await;
    }
    let started = Instant::now();
    add(&a.owner, "live-through-b", 10).await;
    total(&c.owner, "7").await;
    println!(
        "D08_TLS_A_B_C_COMMIT_TO_C_MS={}",
        started.elapsed().as_millis()
    );
    for node in [&a, &b, &c] {
        assert_eq!(node.owner.replica_query(WORKSPACE).await.unwrap().head, 6);
    }
    offline(&a.owner).await;
    offline(&c.owner).await;
    a.stop().await;
    b.stop().await;
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_cursors_reopen_and_reconcile_lost_reply_without_duplicate_facts() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("local.db").display());
    let a = Owner::open(&database).await.unwrap();
    let b = Node::new("sqlite::memory:").await;
    let remote = b.client();
    add(&a, "only-a", 2).await;
    add(&b.owner, "only-b", 3).await;
    sync::reconcile(&a, &remote, WORKSPACE).await.unwrap();
    let before = a.replica_query(WORKSPACE).await.unwrap();
    assert_eq!(before.total, "5");
    let remote_id = b.owner.replica_query(WORKSPACE).await.unwrap().replica_id;
    let cursor = a
        .replica_cursor(ReplicaCursorRequest {
            workspace_id: WORKSPACE.into(),
            remote_replica_id: remote_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .through;
    assert_eq!(cursor, 2);
    a.close().await.unwrap();
    let a = Owner::open(&database).await.unwrap();
    assert_eq!(a.replica_query(WORKSPACE).await.unwrap(), before);
    assert_eq!(
        a.replica_cursor(ReplicaCursorRequest {
            workspace_id: WORKSPACE.into(),
            remote_replica_id: remote_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .through,
        cursor
    );
    // Resend an operation whose commit succeeded but whose response was lost; return the current projection without adding another fact.
    add(&a, "only-a", 2).await;
    sync::reconcile(&a, &remote, WORKSPACE).await.unwrap();
    assert_eq!(a.replica_query(WORKSPACE).await.unwrap(), before);
    assert_eq!(b.owner.replica_query(WORKSPACE).await.unwrap().head, 2);
    remote.close().await;
    a.close().await.unwrap();
    b.stop().await;
}

#[tokio::test]
async fn all_replica_streams_release_dormant_readers_on_client_close() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let mut facts = client.replica_watch(WORKSPACE);
    let mut status = client.sync_watch(WORKSPACE);
    facts.next().await.unwrap().unwrap();
    status.next().await.unwrap().unwrap();
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 2);
    assert!(client.close().await);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert!(facts.next().await.is_none());
    assert!(status.next().await.is_none());
    assert!(client.replica_watch(WORKSPACE).next().await.is_none());
    assert!(client.sync_watch(WORKSPACE).next().await.is_none());
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    owner.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_durable_peer_bridges_two_sqlite_replicas_over_tls() {
    let database = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    Owner::migrate(&database).await.unwrap();
    let central = Node::new(&database).await;
    let a = Owner::open("sqlite::memory:").await.unwrap();
    let c = Owner::open("sqlite::memory:").await.unwrap();
    let workspace = format!("pg-{}", uuid::Uuid::new_v4());
    Client::direct(a.clone())
        .replica_add(&workspace, "from-a".into(), 3)
        .await
        .unwrap();
    Client::direct(c.clone())
        .replica_add(&workspace, "from-c".into(), 5)
        .await
        .unwrap();
    let peer = central.client();
    sync::reconcile(&a, &peer, &workspace).await.unwrap();
    sync::reconcile(&c, &peer, &workspace).await.unwrap();
    sync::reconcile(&a, &peer, &workspace).await.unwrap();
    let saved = central.owner.replica_query(&workspace).await.unwrap();
    assert_eq!(saved.total, "8");
    assert_eq!(saved.head, 2);
    for replica in [&a, &c] {
        assert_eq!(replica.replica_query(&workspace).await.unwrap().total, "8");
    }
    // A second PG service instance sees the same log, identity, and projection without a global in-memory singleton.
    let second = Owner::open(&database).await.unwrap();
    assert_eq!(second.replica_query(&workspace).await.unwrap(), saved);
    second.close().await.unwrap();
    peer.close().await;
    a.close().await.unwrap();
    c.close().await.unwrap();
    central.stop().await;
}
