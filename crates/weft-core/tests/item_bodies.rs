//! Item metadata and independently selected text over actual HTTP Connect and MessagePort.
#![cfg(not(target_arch = "wasm32"))]
mod support;
use futures::{StreamExt, stream::BoxStream};
use rust_runtime::CancellationToken;
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::net::TcpListener;
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};
const TOKEN: &str = "test-only-item-body-token-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(12);
type States<T> = BoxStream<'static, Result<T, ConnectError>>;
fn scope() -> ItemSpaceKey {
    support::space(&uuid::Uuid::now_v7().to_string())
}
struct Node {
    owner: Arc<Owner>,
    url: String,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}
impl Node {
    async fn open(database: &str) -> Self {
        let owner = Owner::open(database).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner.clone(),
            Arc::new(|_, _| Ok(())),
            stop.clone(),
            AccessConfig::new(TOKEN).unwrap(),
        ));
        Self {
            owner,
            url,
            stop,
            task: Some(task),
        }
    }
    fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }
    fn pairing(&self, scope: &ItemSpaceKey, enabled: bool) -> pb::PairRequest {
        pb::PairRequest {
            pairing_id: "bridge".into(),
            scope: Some(pb::ItemSpaceKey {
                app_id: scope.app_id.clone(),
                workspace_id: scope.workspace_id.clone(),
                ..Default::default()
            })
            .into(),
            base_url: self.url.clone(),
            bearer_token: TOKEN.into(),
            ssh_loopback: true,
            enabled,
            ..Default::default()
        }
    }
    async fn close(mut self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        close_owner(&self.owner).await;
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.stop.cancel();
        // Do not leave a listener behind on assertion failure; the normal path has already awaited server shutdown.
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
async fn matching<T>(states: &mut States<T>, predicate: impl Fn(&T) -> bool) -> T {
    tokio::time::timeout(WAIT, async {
        loop {
            let value = states
                .next()
                .await
                .expect("state stream ended before expected state")
                .expect("state stream failed");
            if predicate(&value) {
                return value;
            }
        }
    })
    .await
    .expect("expected state was not published")
}
async fn text(owner: &Owner, key: &ItemBodyKey, expected: &str) -> ItemBodySnapshot {
    matching(&mut owner.item_body_watch(key.clone()), |state| {
        state.text.as_deref() == Some(expected) && state.state.pending == 0
    })
    .await
}
fn peer(scope: &ItemSpaceKey) -> pb::PeerRequest {
    pb::PeerRequest {
        pairing_id: "bridge".into(),
        scope: Some(pb::ItemSpaceKey {
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}
async fn phase(owner: &Arc<Owner>, scope: &ItemSpaceKey, expected: &str) -> pb::PeerStatus {
    matching(&mut owner.item_watch_peer(peer(scope)), |s| {
        s.phase == expected
    })
    .await
}
async fn metadata(owner: &Owner, key: &ItemBodyKey) {
    tokio::time::timeout(WAIT, async {
        loop {
            if owner
                .item_get(GetItem {
                    space: key.space.clone(),
                    item_id: key.item_id.clone(),
                })
                .await
                .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("organization did not discover Item");
}
async fn idle(owner: &Arc<Owner>) {
    tokio::time::timeout(WAIT, async {
        while owner.stats.watches.load(Ordering::Relaxed) != 0
            || owner.stats.calls.load(Ordering::Relaxed) != 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Owner producers did not release after client/peer close");
}
async fn close_owner(owner: &Arc<Owner>) {
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    assert!(owner.stats.closed.load(Ordering::Relaxed));
    idle(owner).await;
}
async fn ended<T>(states: &mut States<T>) {
    assert!(
        tokio::time::timeout(WAIT, states.next())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn port_body_large_response_reassembles_bounded_frames_and_rejects_oversized_request() {
    use std::sync::atomic::AtomicUsize;
    use weft_core::port::Endpoint;

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (caller, mut requests) = Endpoint::new(None, 81).unwrap();
    let (server, mut responses) = Endpoint::new(Some(owner.clone()), 81).unwrap();
    let server_weak = Arc::downgrade(&server);
    let caller_weak = Arc::downgrade(&caller);
    let largest_response_frame = Arc::new(AtomicUsize::new(0));
    let frame_size = largest_response_frame.clone();
    let request_pump = tokio::spawn(async move {
        while let Some(bytes) = requests.recv().await {
            let Some(server) = server_weak.upgrade() else {
                break;
            };
            server.receive(bytes).unwrap();
        }
    });
    let response_pump = tokio::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            frame_size.fetch_max(bytes.len(), Ordering::Relaxed);
            let Some(caller) = caller_weak.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    });
    let client = Client::port(caller.clone());
    large_body_rpc_contract(&client).await;
    assert!(
        tokio::time::timeout(WAIT, caller.wait_idle())
            .await
            .unwrap()
    );
    let frame_bytes = largest_response_frame.load(Ordering::Relaxed);
    // The total response exceeds 64 KiB, but each frame, including its envelope, stays within the bounded chunk size.
    assert!(frame_bytes > 16 * 1024 && frame_bytes < 32 * 1024 + 512);
    assert_eq!(caller.stats.buffered.load(Ordering::Relaxed), 0);
    assert!(client.close().await);
    assert!(tokio::time::timeout(WAIT, caller.close()).await.unwrap());
    assert!(server.stats.closed.load(Ordering::Relaxed));
    tokio::time::timeout(WAIT, request_pump)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, response_pump)
        .await
        .unwrap()
        .unwrap();
    idle(&owner).await;
    close_owner(&owner).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_body_context_pending_durable_receipts_and_restart() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("pending.db").display());
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let writer = Client::direct(source.clone());
    let space = scope();
    let key = support::create_document(&writer, &space, "create").await;
    let initial = writer.item_body_get(key.clone()).await.unwrap();
    writer
        .item_body_edit(support::edit(&key, "one", None, "前因"))
        .await
        .unwrap();
    writer
        .item_body_edit(support::edit(&key, "two", None, "前因 + 后继 🦀"))
        .await
        .unwrap();
    let batches = support::bodies(&writer, &key).await.entries;
    assert_eq!(batches.len(), 3);
    let fork = Owner::open("sqlite::memory:").await.unwrap();
    let fork_client = Client::direct(fork.clone());
    support::copy_organization(&writer, &fork_client, &space).await;
    fork_client
        .item_body_import_many(support::imports(&key, &batches[..1]))
        .await
        .unwrap();
    fork_client
        .item_body_edit(support::edit(&key, "branch-one", None, "other"))
        .await
        .unwrap();
    fork_client
        .item_body_edit(support::edit(&key, "branch-two", None, "other pending"))
        .await
        .unwrap();
    let branch = support::bodies(&fork_client, &key).await.entries;
    let receiver = Node::open(&database).await;
    let http = receiver.client();
    let anonymous = Client::http(&receiver.url).unwrap();
    assert_eq!(
        anonymous.item_body_get(key.clone()).await.unwrap_err().code,
        ErrorCode::Unauthenticated
    );
    anonymous.close().await;
    assert_eq!(
        http.item_pair(receiver.pairing(&space, false))
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        http.item_body_select(SelectItemBody {
            key: key.clone(),
            selected: true
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::PermissionDenied
    );
    let missing = http.item_body_get(key.clone()).await.unwrap();
    assert_eq!(missing.state.availability, ItemBodyAvailability::NotLoaded);
    assert_eq!(missing.text, None);
    assert_eq!(missing.state.peer_id, None);
    let mut states = http.item_body_watch(key.clone());
    matching(&mut states, |s| s.state.head == 0).await;
    let pending = http
        .item_body_import_many(support::imports(&key, &batches[2..]))
        .await
        .unwrap();
    assert!(
        pending.receipts[0].durable
            && !pending.receipts[0].applied
            && !pending.receipts[0].duplicate
    );
    assert_eq!(pending.receipts[0].sequence, 1);
    let published = matching(&mut states, |s| s.state.head == 1).await;
    assert_eq!(
        published.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert_eq!(published.text, None);
    assert!(!published.state.selected);
    http.item_body_import_many(support::imports(&key, &branch[2..]))
        .await
        .unwrap();
    let saved = http.item_body_get(key.clone()).await.unwrap();
    assert_eq!(saved.state.pending, 2);
    http.close().await;
    ended(&mut states).await;
    receiver.close().await;
    let receiver = Node::open(&database).await;
    let http = receiver.client();
    assert_eq!(http.item_body_get(key.clone()).await.unwrap(), saved);
    let duplicate = http
        .item_body_import_many(support::imports(&key, &batches[2..]))
        .await
        .unwrap();
    assert!(duplicate.receipts[0].duplicate && !duplicate.receipts[0].applied);
    let mut wrong = support::imports(&key, &batches[..1]);
    wrong.entries[0].schema_version = weft_storage::items::ITEM_BODY_SCHEMA_VERSION + 1;
    assert!(http.item_body_import_many(wrong).await.is_err());
    let other = support::create_document(&writer, &space, "other").await;
    let mut wrong = support::imports(&key, &batches[..1]);
    wrong.entries[0].key = other;
    assert!(http.item_body_import_many(wrong).await.is_err());
    let mut conflict = support::imports(&key, &batches[..1]);
    conflict.entries[0].batch_id = batches[2].batch_id.clone();
    assert_eq!(
        http.item_body_import_many(conflict).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(http.item_body_get(key.clone()).await.unwrap(), saved);
    let applied = http
        .item_body_import_many(support::imports(&key, &batches[..2]))
        .await
        .unwrap();
    assert!(applied.receipts.iter().all(|r| r.durable && r.applied));
    let state = http.item_body_get(key.clone()).await.unwrap();
    assert_eq!(state.text.as_deref(), Some("前因 + 后继 🦀"));
    assert_eq!(state.state.pending, 1);
    assert!(!state.state.selected);
    assert_eq!(state.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(
        http.item_body_rebuild(key.clone()).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        receiver.owner.item_body_rebuild(key.clone()).await.unwrap(),
        state
    );
    let retry = http
        .item_body_import_many(support::imports(&key, &batches[2..]))
        .await
        .unwrap();
    assert!(retry.receipts[0].duplicate && retry.receipts[0].applied);
    assert_eq!(retry.receipts[0].sequence, 1);
    let raw = support::bodies(&http, &key).await;
    assert_eq!(raw.entries[0].bytes, batches[2].bytes);
    assert_eq!(raw.entries[0].key, key);
    // Same bytes under another batch ID remain separately durable.
    let mut same_raw = support::imports(&key, &batches[..1]);
    same_raw.entries[0].batch_id = "another-initialization".into();
    let receipt = http.item_body_import_many(same_raw).await.unwrap();
    assert!(!receipt.receipts[0].duplicate && receipt.receipts[0].durable);
    // Read/import before organization arrival never manufacture an Item or select it.
    assert_eq!(
        http.item_get(GetItem {
            space: space.clone(),
            item_id: key.item_id.clone()
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        http.item_snapshot(GetItem {
            space: space.clone(),
            item_id: key.item_id.clone()
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::NotFound
    );
    support::copy_organization(&writer, &http, &space).await;
    assert_eq!(
        http.item_get(GetItem {
            space,
            item_id: key.item_id.clone()
        })
        .await
        .unwrap()
        .body_ref,
        Some(key.item_id.clone())
    );
    assert_eq!(initial.text.as_deref(), Some(""));
    http.close().await;
    receiver.close().await;
    writer.close().await;
    fork_client.close().await;
    close_owner(&fork).await;
    close_owner(&source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_body_import_many_is_atomic_bounded_and_recovers_pending_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("batch.db").display());
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let writer = Client::direct(source.clone());
    let key = support::create_document(&writer, &scope(), "create").await;
    for (id, body) in [("one", "前因"), ("two", "前因 + 结果 🦀")] {
        writer
            .item_body_edit(support::edit(&key, id, None, body))
            .await
            .unwrap();
    }
    let batches = support::bodies(&writer, &key).await.entries;
    let request = |indexes: &[usize]| {
        support::imports(
            &key,
            &indexes
                .iter()
                .map(|&i| batches[i].clone())
                .collect::<Vec<_>>(),
        )
    };
    let receiver = Node::open(&database).await;
    let http = receiver.client();
    let pending = http.item_body_import_many(request(&[2, 1])).await.unwrap();
    assert!(pending.receipts.iter().all(|r| r.durable && !r.applied));
    let saved = http.item_body_get(key.clone()).await.unwrap();
    assert_eq!((saved.state.head, saved.state.pending), (2, 2));
    http.close().await;
    receiver.close().await;
    let receiver = Node::open(&database).await;
    let http = receiver.client();
    assert_eq!(http.item_body_get(key.clone()).await.unwrap(), saved);
    let mut invalid = request(&[0, 2]);
    invalid.entries[1].batch_id = "invalid-tail".into();
    invalid.entries[1].bytes = vec![0, 1, 2];
    assert!(http.item_body_import_many(invalid).await.is_err());
    assert_eq!(http.item_body_get(key.clone()).await.unwrap(), saved);
    assert_eq!(
        http.item_body_import_many(request(&[]))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        http.item_body_import_many(request(&[0; 65]))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut oversized = request(&[0]);
    oversized.entries[0].bytes = vec![0; MAX_ITEM_BODY_BATCH_BYTES + 1];
    assert_eq!(
        http.item_body_import_many(oversized)
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut conflict = request(&[0, 2]);
    conflict.entries[1].bytes = batches[0].bytes.clone();
    assert_eq!(
        http.item_body_import_many(conflict).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(http.item_body_get(key.clone()).await.unwrap(), saved);
    let result = http
        .item_body_import_many(request(&[0, 2, 1]))
        .await
        .unwrap();
    assert!(result.receipts.iter().all(|r| r.durable && r.applied));
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| (r.sequence, r.duplicate))
            .collect::<Vec<_>>(),
        [(3, false), (1, true), (2, true)]
    );
    let final_snapshot = http.item_body_get(key.clone()).await.unwrap();
    assert_eq!(final_snapshot.text.as_deref(), Some("前因 + 结果 🦀"));
    assert_eq!(final_snapshot.state.pending, 0);
    let duplicate = http.item_body_import_many(request(&[0; 64])).await.unwrap();
    assert!(
        duplicate
            .receipts
            .iter()
            .all(|r| r.duplicate && r.durable && r.applied && r.sequence == 3)
    );
    http.close().await;
    receiver.close().await;
    let reopened = Owner::open(&database).await.unwrap();
    assert_eq!(reopened.item_body_get(key).await.unwrap(), final_snapshot);
    close_owner(&reopened).await;
    writer.close().await;
    close_owner(&source).await;
}

async fn three_owner_contract(database: &str) {
    let directory = tempfile::tempdir().unwrap();
    let a_database = format!("sqlite:{}", directory.path().join("a.db").display());
    let c_database = format!("sqlite:{}", directory.path().join("c.db").display());
    let bridge = Node::open(database).await;
    let bridge_ui = bridge.client();
    let a = Owner::open(&a_database).await.unwrap();
    let c = Owner::open(&c_database).await.unwrap();
    let a_ui = Client::direct(a.clone());
    let c_ui = Client::direct(c.clone());
    let space = scope();
    let key = support::create_document(&a_ui, &space, "shared").await;
    a_ui.item_body_edit(support::edit(&key, "base", None, "base"))
        .await
        .unwrap();
    a_ui.item_pair(bridge.pairing(&space, true)).await.unwrap();
    c_ui.item_pair(bridge.pairing(&space, true)).await.unwrap();
    metadata(&c, &key).await;
    assert_eq!(
        c_ui.item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .availability,
        ItemBodyAvailability::NotLoaded
    );
    c_ui.item_body_select(SelectItemBody {
        key: key.clone(),
        selected: true,
    })
    .await
    .unwrap();
    let base = text(&c, &key, "base").await;
    assert!(
        !bridge_ui
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    a_ui.item_pair(bridge.pairing(&space, false)).await.unwrap();
    c_ui.item_pair(bridge.pairing(&space, false)).await.unwrap();
    let (one, two, three) = tokio::join!(
        a_ui.item_body_edit(support::edit(
            &key,
            "offline-a",
            Some(base.state.applied_version.clone()),
            "A-base"
        )),
        bridge_ui.item_body_edit(support::edit(
            &key,
            "offline-b",
            Some(base.state.applied_version.clone()),
            "base-B"
        )),
        c_ui.item_body_edit(support::edit(
            &key,
            "offline-c",
            Some(base.state.applied_version.clone()),
            "base-C"
        )),
    );
    assert!(
        one.unwrap().receipt.durable
            && two.unwrap().receipt.durable
            && three.unwrap().receipt.durable
    );
    a_ui.item_pair(bridge.pairing(&space, true)).await.unwrap();
    c_ui.item_pair(bridge.pairing(&space, true)).await.unwrap();
    let complete = |s: &ItemBodySnapshot| {
        s.state.pending == 0
            && s.text
                .as_ref()
                .is_some_and(|t| t.contains("A-base") && t.contains("-B") && t.contains("-C"))
    };
    let left = matching(&mut a.item_body_watch(key.clone()), complete).await;
    let middle = matching(&mut bridge.owner.item_body_watch(key.clone()), complete).await;
    let right = matching(&mut c.item_body_watch(key.clone()), complete).await;
    assert_eq!(left.text, middle.text);
    assert_eq!(middle.text, right.text);
    assert_eq!(left.state.applied_version, right.state.applied_version);
    assert_eq!(
        (left.state.head, middle.state.head, right.state.head),
        (5, 5, 5)
    );
    let origin = support::bodies(&a_ui, &key).await;
    let forwarded = support::bodies(&c_ui, &key).await;
    for batch in &origin.entries {
        let at_c = forwarded
            .entries
            .iter()
            .find(|other| other.batch_id == batch.batch_id)
            .unwrap();
        assert_eq!(at_c.bytes, batch.bytes);
        assert_eq!(at_c.key, batch.key);
    }
    let ack = bridge_ui
        .item_body_import_many(support::imports(&key, &origin.entries[..1]))
        .await
        .unwrap();
    assert!(ack.receipts[0].durable && ack.receipts[0].applied && ack.receipts[0].duplicate);
    // Discovery moves through organization metadata. Selection alone opts a leaf
    // into the independent body stream; the bridge need not select it.
    let fresh = support::create_document(&a_ui, &space, "fresh").await;
    a_ui.item_body_edit(support::edit(
        &fresh,
        "new-body",
        None,
        "目录发现 → A → B → C",
    ))
    .await
    .unwrap();
    metadata(&c, &fresh).await;
    assert_eq!(
        c_ui.item_body_get(fresh.clone())
            .await
            .unwrap()
            .state
            .availability,
        ItemBodyAvailability::NotLoaded
    );
    c_ui.item_body_select(SelectItemBody {
        key: fresh.clone(),
        selected: true,
    })
    .await
    .unwrap();
    text(&c, &fresh, "目录发现 → A → B → C").await;
    let foreign_space = ItemSpaceKey {
        app_id: "other-app".into(),
        ..space.clone()
    };
    let foreign = support::create_document(&a_ui, &foreign_space, "private").await;
    a_ui.item_body_edit(support::edit(&foreign, "private", None, "other app"))
        .await
        .unwrap();
    assert_eq!(
        c_ui.item_get(GetItem {
            space: foreign.space.clone(),
            item_id: foreign.item_id.clone()
        })
        .await
        .unwrap_err()
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        c_ui.item_body_get(foreign)
            .await
            .unwrap()
            .state
            .availability,
        ItemBodyAvailability::NotLoaded
    );
    let a_saved = a_ui.item_body_get(fresh.clone()).await.unwrap();
    let c_saved = c_ui.item_body_get(fresh.clone()).await.unwrap();
    a_ui.close().await;
    c_ui.close().await;
    close_owner(&a).await;
    close_owner(&c).await;
    idle(&bridge.owner).await;
    bridge_ui
        .item_body_edit(support::edit(
            &fresh,
            "while-away",
            None,
            "三节点恢复后同步选择",
        ))
        .await
        .unwrap();
    let a = Owner::open(&a_database).await.unwrap();
    let c = Owner::open(&c_database).await.unwrap();
    let a_restored = text(&a, &fresh, "三节点恢复后同步选择").await;
    let c_restored = text(&c, &fresh, "三节点恢复后同步选择").await;
    assert_eq!(
        a_restored.state.applied_version,
        c_restored.state.applied_version
    );
    assert_eq!(a_restored.state.peer_id, a_saved.state.peer_id);
    assert_eq!(c_restored.state.peer_id, c_saved.state.peer_id);
    assert!(a_restored.state.selected && c_restored.state.selected);
    close_owner(&a).await;
    close_owner(&c).await;
    bridge_ui.close().await;
    bridge.close().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_owners_merge_offline_bodies_and_select_discovered_items_through_http_bridge() {
    three_owner_contract("sqlite::memory:").await;
}
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_owner_bridges_two_sqlite_owners_over_http_connect() {
    let database = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(database.starts_with("postgres:") || database.starts_with("postgresql:"));
    Owner::migrate(&database).await.unwrap();
    three_owner_contract(&database).await;
}
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_separate_owner_watch_observes_body_commit() {
    let database = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Owner::migrate(&database).await.unwrap();
    let writer = Owner::open(&database).await.unwrap();
    let writer_client = Client::direct(writer.clone());
    let reader = Node::open(&database).await;
    let http = reader.client();
    let key = support::create_document(&writer_client, &scope(), "cross-owner-watch").await;
    let mut states = http.item_body_watch(key.clone());
    let initial = matching(&mut states, |s| s.state.head == 1).await;
    let mut version = initial.state.applied_version;
    for step in 1..=2 {
        let ack = writer
            .item_body_edit(support::edit(
                &key,
                &format!("cross-owner-{step}"),
                Some(version),
                &format!("another Owner view {step}"),
            ))
            .await
            .unwrap();
        let published = matching(&mut states, |s| s.state.head == 1 + step).await;
        assert_eq!(published, ack.snapshot);
        version = published.state.applied_version;
    }
    http.close().await;
    ended(&mut states).await;
    writer_client.close().await;
    close_owner(&writer).await;
    reader.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paired_owners_restore_credentials_enabled_state_and_persistent_selection() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("paired.db").display());
    let remote = Node::open("sqlite::memory:").await;
    let owner = Owner::open(&database).await.unwrap();
    let client = Client::direct(owner.clone());
    let space = scope();
    let key = support::create_document(&client, &space, "create").await;
    client
        .item_body_edit(support::edit(&key, "one", None, "first"))
        .await
        .unwrap();
    client
        .item_pair(remote.pairing(&space, true))
        .await
        .unwrap();
    text(&remote.owner, &key, "first").await;
    phase(&owner, &space, "Ready").await;
    let mut invalid = remote.pairing(&space, true);
    invalid.bearer_token = "short".into();
    assert!(client.item_pair(invalid).await.is_err());
    phase(&owner, &space, "Ready").await;
    client
        .item_pair(remote.pairing(&space, false))
        .await
        .unwrap();
    phase(&owner, &space, "Disabled").await;
    client
        .item_body_edit(support::edit(&key, "offline", None, "offline"))
        .await
        .unwrap();
    client.close().await;
    close_owner(&owner).await;
    let owner = Owner::open(&database).await.unwrap();
    assert_eq!(
        owner
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("offline")
    );
    assert_eq!(
        remote
            .owner
            .item_body_get(key.clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("first")
    );
    let client = Client::direct(owner.clone());
    client
        .item_pair(remote.pairing(&space, true))
        .await
        .unwrap();
    text(&remote.owner, &key, "offline").await;
    client
        .item_body_select(SelectItemBody {
            key: key.clone(),
            selected: false,
        })
        .await
        .unwrap();
    remote
        .owner
        .item_body_edit(support::edit(&key, "remote", None, "retained remotely"))
        .await
        .unwrap();
    client.close().await;
    close_owner(&owner).await;
    let owner = Owner::open(&database).await.unwrap();
    let retained = owner.item_body_get(key.clone()).await.unwrap();
    assert!(!retained.state.selected);
    assert_eq!(retained.text.as_deref(), Some("offline"));
    owner
        .item_body_select(SelectItemBody {
            key: key.clone(),
            selected: true,
        })
        .await
        .unwrap();
    text(&owner, &key, "retained remotely").await;
    close_owner(&owner).await;
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_direct_and_http_clients_releases_dormant_item_body_readers() {
    let node = Node::open("sqlite::memory:").await;
    let space = scope();
    let direct = Client::direct(node.owner.clone());
    let key = support::create_document(&direct, &space, "watch-cleanup").await;
    direct.item_pair(node.pairing(&space, false)).await.unwrap();
    let mut body = direct.item_body_watch(key.clone());
    let mut organization = direct.item_watch(space.clone());
    let mut peer_state = direct.item_watch_peer(peer(&space));
    matching(&mut body, |_| true).await;
    matching(&mut organization, |_| true).await;
    matching(&mut peer_state, |s| s.phase == "Disabled").await;
    assert_eq!(direct.stats.watches.load(Ordering::Relaxed), 3);
    assert!(tokio::time::timeout(WAIT, direct.close()).await.unwrap());
    assert_eq!(direct.stats.watches.load(Ordering::Relaxed), 0);
    ended(&mut body).await;
    ended(&mut organization).await;
    ended(&mut peer_state).await;
    ended(&mut direct.item_body_watch(key.clone())).await;
    ended(&mut direct.item_watch(space.clone())).await;
    ended(&mut direct.item_watch_peer(peer(&space))).await;
    idle(&node.owner).await;
    let http = node.client();
    let mut body = http.item_body_watch(key.clone());
    let mut organization = http.item_watch(space);
    matching(&mut body, |_| true).await;
    matching(&mut organization, |_| true).await;
    assert_eq!(http.stats.watches.load(Ordering::Relaxed), 2);
    assert!(!tokio::time::timeout(WAIT, http.close()).await.unwrap());
    assert_eq!(http.stats.watches.load(Ordering::Relaxed), 0);
    ended(&mut body).await;
    ended(&mut organization).await;
    idle(&node.owner).await;
    assert_eq!(node.owner.item_body_get(key).await.unwrap().state.head, 1);
    node.close().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_all_external_clients_and_paired_owner_releases_owner_and_remote_watch() {
    let remote = Node::open("sqlite::memory:").await;
    let space = scope();
    let (weak, lifetime, key) = {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let weak = Arc::downgrade(&owner);
        let lifetime = owner.lifetime();
        let client = Client::direct(owner.clone());
        let retained = client.clone();
        let key = support::create_document(&client, &space, "drop-active-pair").await;
        client
            .item_body_edit(support::edit(
                &key,
                "before-drop",
                None,
                "active paired owner",
            ))
            .await
            .unwrap();
        client
            .item_pair(remote.pairing(&space, true))
            .await
            .unwrap();
        text(&remote.owner, &key, "active paired owner").await;
        phase(&owner, &space, "Ready").await;
        assert!(remote.owner.stats.watches.load(Ordering::Relaxed) > 0);
        drop(owner);
        drop(client);
        assert!(weak.upgrade().is_some());
        assert!(!lifetime.is_cancelled());
        drop(retained);
        (weak, lifetime, key)
    };
    tokio::time::timeout(WAIT, async {
        while weak.upgrade().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pairing retained Owner");
    tokio::time::timeout(WAIT, lifetime.cancelled())
        .await
        .unwrap();
    idle(&remote.owner).await;
    assert!(!remote.owner.stats.closed.load(Ordering::Relaxed));
    assert_eq!(
        remote
            .owner
            .item_body_get(key)
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("active paired owner")
    );
    remote.close().await;
}

async fn large_body_rpc_contract(client: &Client) {
    use buffa::Message;
    let space = scope();
    let key = support::create_document(client, &space, "large").await;
    let title = format!("{}!", "题".repeat(341));
    assert_eq!(title.len(), 1024);
    let title_request = |title: String| ApplyItems {
        space: space.clone(),
        command_id: "title-boundary".into(),
        expected_version: None,
        mutations: vec![ItemMutation::SetTitle {
            item: ItemRef::Id(key.item_id.clone()),
            title,
        }],
    };
    assert_eq!(
        client
            .item_apply(title_request(format!("{title}x")))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    client
        .item_apply(title_request(title.clone()))
        .await
        .unwrap();
    let mut current = client.item_body_get(key.clone()).await.unwrap();
    for size in [24 * 1024, 48 * 1024, 64 * 1024] {
        let body = format!("{}{}", "界".repeat(size / 3), "x".repeat(size % 3));
        assert_eq!(body.len(), size);
        let ack = client
            .item_body_edit(support::edit(
                &key,
                &format!("grow-{size}"),
                Some(current.state.applied_version),
                &body,
            ))
            .await
            .unwrap();
        assert!(ack.receipt.durable && ack.receipt.applied && !ack.receipt.duplicate);
        let wire = pb::BodyMutationResult::try_from(ack.clone()).unwrap();
        assert!(wire.encode_to_vec().len() < 1024 * 1024);
        current = ack.snapshot;
        assert_eq!(current.text.as_deref(), Some(body.as_str()));
        assert_eq!(client.item_body_get(key.clone()).await.unwrap(), current);
        assert_eq!(
            client
                .item_snapshot(GetItem {
                    space: space.clone(),
                    item_id: key.item_id.clone()
                })
                .await
                .unwrap()
                .item
                .summary
                .title,
            title
        );
    }
    assert_eq!(current.text.as_ref().unwrap().len(), 64 * 1024);
    assert!(
        pb::BodySnapshot::try_from(current.clone())
            .unwrap()
            .encode_to_vec()
            .len()
            > 64 * 1024
    );
    let mut states = client.item_body_watch(key.clone());
    assert_eq!(
        matching(&mut states, |s| s.state.head == current.state.head).await,
        current
    );
    assert_eq!(
        client
            .item_body_edit(support::edit(
                &key,
                "retry-boundary",
                Some(current.state.applied_version.clone()),
                &"x".repeat(MAX_ITEM_BODY_BYTES + 1)
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let oversized = support::edit(
        &key,
        "retry-boundary",
        Some(current.state.applied_version.clone()),
        &"x".repeat(MAX_ITEM_BODY_PROTO_MESSAGE),
    );
    let wire = pb::BodyEditRequest {
        key: Some(pb::BodyKey {
            space: Some(pb::ItemSpaceKey {
                app_id: space.app_id,
                workspace_id: space.workspace_id,
                ..Default::default()
            })
            .into(),
            item_id: key.item_id.clone(),
            ..Default::default()
        })
        .into(),
        command_id: oversized.command_id.clone(),
        has_expected_version: true,
        text: oversized.text.clone(),
        ..Default::default()
    };
    assert!(wire.encode_to_vec().len() > MAX_ITEM_BODY_PROTO_MESSAGE);
    let error = client.item_body_edit(oversized).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    assert!(
        error
            .message
            .as_deref()
            .is_some_and(|message| message.contains("request")),
        "expected transport rejection: {error:?}"
    );
    assert_eq!(client.item_body_get(key.clone()).await.unwrap(), current);
    let ack = client
        .item_body_edit(support::edit(
            &key,
            "retry-boundary",
            Some(current.state.applied_version.clone()),
            current.text.as_deref().unwrap(),
        ))
        .await
        .unwrap();
    assert!(ack.receipt.durable && ack.receipt.applied && !ack.receipt.duplicate);
    assert_eq!(ack.snapshot.state.head, current.state.head + 1);
    assert_eq!(
        ack.snapshot.state.applied_version,
        current.state.applied_version
    );
    assert_eq!(ack.snapshot.text, current.text);
    assert_eq!(
        matching(&mut states, |s| s.state.head == ack.snapshot.state.head).await,
        ack.snapshot
    );
    drop(states);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_body_large_text_title_and_request_body_limits() {
    let node = Node::open("sqlite::memory:").await;
    let client = node.client();
    large_body_rpc_contract(&client).await;
    client.close().await;
    idle(&node.owner).await;
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selection_availability_independent_versions_and_deleted_command_retry() {
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let writer = Client::direct(source.clone());
    let space = scope();
    let key = support::create_document(&writer, &space, "one").await;
    let other = support::create_document(&writer, &space, "two").await;
    let initial = writer.item_body_get(key.clone()).await.unwrap();
    assert_eq!(initial.state.availability, ItemBodyAvailability::Ready);
    assert!(!initial.state.selected);
    assert_eq!(initial.text.as_deref(), Some(""));
    let destination = Owner::open("sqlite::memory:").await.unwrap();
    let reader = Client::direct(destination.clone());
    support::copy_organization(&writer, &reader, &space).await;
    let missing = reader.item_body_get(key.clone()).await.unwrap();
    assert_eq!(missing.state.availability, ItemBodyAvailability::NotLoaded);
    assert_eq!(missing.text, None);
    assert_eq!(support::bodies(&reader, &key).await.state, missing.state);
    let awaiting = reader
        .item_body_select(SelectItemBody {
            key: key.clone(),
            selected: true,
        })
        .await
        .unwrap();
    assert_eq!(
        awaiting.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert!(awaiting.selected);
    assert_eq!(
        reader
            .item_body_edit(support::edit(&key, "not-ready", None, "wrong"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    reader
        .item_body_import_many(support::imports(
            &key,
            &support::bodies(&writer, &key).await.entries,
        ))
        .await
        .unwrap();
    let ready = reader.item_body_get(key.clone()).await.unwrap();
    assert_eq!(ready.text.as_deref(), Some(""));
    assert!(ready.state.selected);
    reader
        .item_body_select(SelectItemBody {
            key: key.clone(),
            selected: false,
        })
        .await
        .unwrap();
    assert!(
        !reader
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    writer
        .item_body_edit(support::edit(&other, "other-edit", None, "other"))
        .await
        .unwrap();
    writer
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "rename".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(key.item_id.clone()),
                title: "renamed".into(),
            }],
        })
        .await
        .unwrap();
    let request = support::edit(
        &key,
        "protected",
        Some(initial.state.applied_version),
        "saved",
    );
    let saved = writer.item_body_edit(request.clone()).await.unwrap();
    assert!(saved.snapshot.state.selected);
    assert_eq!(
        writer
            .item_body_edit(support::edit(
                &key,
                "empty-is-not-none",
                Some(vec![]),
                "stale"
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let delete = |command: &str, mutation: ItemMutation| ApplyItems {
        space: space.clone(),
        command_id: command.into(),
        expected_version: None,
        mutations: vec![mutation],
    };
    writer
        .item_apply(delete(
            "delete",
            ItemMutation::Delete {
                item: ItemRef::Id(key.item_id.clone()),
            },
        ))
        .await
        .unwrap();
    assert!(
        writer
            .item_body_edit(support::edit(&key, "new-while-deleted", None, "forbidden"))
            .await
            .is_err()
    );
    let retry = writer.item_body_edit(request).await.unwrap();
    assert!(retry.receipt.duplicate && retry.receipt.durable);
    assert_eq!(retry.receipt.sequence, saved.receipt.sequence);
    reader
        .item_body_edit(support::edit(&key, "remote-while-deleted", None, "remote"))
        .await
        .unwrap();
    let remote_raw = support::bodies(&reader, &key).await;
    writer
        .item_body_import_many(support::imports(&key, &remote_raw.entries))
        .await
        .unwrap();
    assert!(
        writer
            .item_body_get(key.clone())
            .await
            .unwrap()
            .state
            .selected
    );
    writer
        .item_apply(delete(
            "restore",
            ItemMutation::Restore {
                item: ItemRef::Id(key.item_id.clone()),
            },
        ))
        .await
        .unwrap();
    let restored = writer
        .item_snapshot(GetItem {
            space: space.clone(),
            item_id: key.item_id.clone(),
        })
        .await
        .unwrap();
    assert!(restored.item.summary.alive);
    assert_eq!(restored.item.body_ref, Some(key.item_id));
    writer.close().await;
    reader.close().await;
    close_owner(&source).await;
    close_owner(&destination).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unrelated_body_edits_do_not_publish_metadata_or_another_body_until_heartbeat() {
    let node = Node::open("sqlite::memory:").await;
    let client = node.client();
    let space = scope();
    let a = support::create_document(&client, &space, "a").await;
    let b = support::create_document(&client, &space, "b").await;
    client
        .item_body_edit(support::edit(&a, "large", None, &"x".repeat(64 * 1024)))
        .await
        .unwrap();
    let mut organization = client.item_watch(space);
    let org = matching(&mut organization, |_| true).await;
    let mut body = client.item_body_watch(a.clone());
    let snapshot = matching(&mut body, |_| true).await;
    let local = Client::direct(node.owner.clone());
    let mut updates = [
        local.item_body_updates(a.clone()),
        client.item_body_updates(a.clone()),
    ];
    for stream in &mut updates {
        assert_eq!(matching(stream, |_| true).await.as_ref(), Some(&snapshot));
    }
    for i in 0..8 {
        client
            .item_body_edit(support::edit(&b, &format!("b-{i}"), None, &i.to_string()))
            .await
            .unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), organization.next())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), body.next())
            .await
            .is_err()
    );
    assert_eq!(matching(&mut organization, |_| true).await, org);
    assert_eq!(matching(&mut body, |_| true).await, snapshot);
    for stream in &mut updates {
        assert_eq!(matching(stream, |_| true).await, None);
    }
    node.owner
        .item_body_select(SelectItemBody {
            key: a,
            selected: false,
        })
        .await
        .unwrap();
    let selected = matching(&mut body, |s| !s.state.selected).await;
    assert_eq!(selected.state.head, snapshot.state.head);
    assert_eq!(selected.text, snapshot.text);
    for stream in &mut updates {
        assert_eq!(
            matching(stream, Option::is_some).await.as_ref(),
            Some(&selected)
        );
    }
    local.close().await;
    client.close().await;
    for stream in &mut updates {
        ended(stream).await;
    }
    ended(&mut body).await;
    ended(&mut organization).await;
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_body_sync_crosses_header_pages_without_selecting_the_bridge() {
    let bridge = Node::open("sqlite::memory:").await;
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let space = scope();
    let created = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "many-bodies".into(),
            expected_version: None,
            mutations: (0..MAX_ITEM_PAGE + 2)
                .map(|n| support::create(&format!("document-{n}"), "empty document"))
                .collect(),
        })
        .await
        .unwrap();
    let mut keys = created
        .created_items
        .values()
        .map(|id| ItemBodyKey {
            space: space.clone(),
            item_id: id.clone(),
        })
        .collect::<Vec<_>>();
    keys.sort();
    let unselected = keys.pop().unwrap();
    for key in &keys {
        client
            .item_body_select(SelectItemBody {
                key: key.clone(),
                selected: true,
            })
            .await
            .unwrap();
    }
    let first = client
        .item_body_selected(ListItemBodies {
            space: space.clone(),
            after: String::new(),
            limit: MAX_ITEM_PAGE,
        })
        .await
        .unwrap();
    assert_eq!(first.entries.len(), MAX_ITEM_PAGE as usize);
    assert!(first.has_more);
    let second = client
        .item_body_selected(ListItemBodies {
            space: space.clone(),
            after: first.through,
            limit: MAX_ITEM_PAGE,
        })
        .await
        .unwrap();
    assert_eq!(second.entries.len(), 1);
    assert!(!second.has_more);
    assert_eq!(second.entries[0].key, *keys.last().unwrap());
    client
        .item_pair(bridge.pairing(&space, true))
        .await
        .unwrap();
    let mut status = owner.item_watch_peer(peer(&space));
    tokio::time::timeout(Duration::from_secs(45), async {
        while status.next().await.unwrap().unwrap().phase != "Ready" {}
    })
    .await
    .expect("selected body sweep did not finish both pages");
    drop(status);
    for key in keys {
        let received = bridge.owner.item_body_get(key).await.unwrap();
        assert_eq!(received.text.as_deref(), Some(""));
        assert!(!received.state.selected);
    }
    let ignored = bridge
        .owner
        .item_body_get(unselected.clone())
        .await
        .unwrap();
    assert_eq!(ignored.state.availability, ItemBodyAvailability::NotLoaded);
    assert!(
        bridge
            .owner
            .item_get(GetItem {
                space: space.clone(),
                item_id: unselected.item_id
            })
            .await
            .is_ok()
    );
    assert!(
        bridge
            .owner
            .item_body_selected(ListItemBodies {
                space,
                after: String::new(),
                limit: MAX_ITEM_PAGE
            })
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    // Only the organization watch remains resident, independent of body count.
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 1);
    assert_eq!(bridge.owner.stats.watches.load(Ordering::Relaxed), 1);
    client.close().await;
    close_owner(&owner).await;
    bridge.close().await;
}
