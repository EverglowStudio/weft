//! D10-E02: the contract between Owner, the generated DocumentService, and real HTTP Connect.
//! Do not call Store/Loro directly; Owner edits generate updates. Run PG tests only against an explicitly specified isolated fixture.
#![cfg(not(target_arch = "wasm32"))]

use futures::{StreamExt, stream::BoxStream};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::net::TcpListener;
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    lan::{self, AccessConfig},
    proto::weft::documents::v1::*,
    service::Owner,
};

const TOKEN: &str = "test-only-document-token-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(12);
type States<T> = BoxStream<'static, Result<T, ConnectError>>;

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
    fn pairing(&self, scope: &DocumentScope, enabled: bool) -> PairRequest {
        PairRequest {
            pairing_id: "bridge".into(),
            scope: Some(scope.clone()).into(),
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
fn scope() -> DocumentScope {
    DocumentScope {
        app_id: "aster".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
        ..Default::default()
    }
}
fn key(scope: &DocumentScope, id: &str) -> DocumentKey {
    DocumentKey {
        app_id: scope.app_id.clone(),
        workspace_id: scope.workspace_id.clone(),
        document_id: id.into(),
        ..Default::default()
    }
}
fn edit(key: &DocumentKey, id: &str, version: &[PeerVersion], text: &str) -> EditRequest {
    EditRequest {
        key: Some(key.clone()).into(),
        command_id: id.into(),
        expected_version: version.to_vec(),
        text: text.into(),
        title: "文档 📝".into(),
        ..Default::default()
    }
}
fn import(key: &DocumentKey, update: &DocumentUpdate) -> ImportRequest {
    ImportRequest {
        key: Some(key.clone()).into(),
        batch_id: update.batch_id.clone(),
        update: update.update.clone(),
        schema_version: 1,
        ..Default::default()
    }
}
fn page(key: &DocumentKey) -> PageRequest {
    PageRequest {
        key: Some(key.clone()).into(),
        limit: 64,
        ..Default::default()
    }
}
fn catalog(scope: &DocumentScope) -> CatalogRequest {
    CatalogRequest {
        scope: Some(scope.clone()).into(),
        limit: 64,
        ..Default::default()
    }
}
fn peer(scope: &DocumentScope) -> PeerRequest {
    PeerRequest {
        pairing_id: "bridge".into(),
        scope: Some(scope.clone()).into(),
        ..Default::default()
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
async fn text(owner: &Arc<Owner>, key: &DocumentKey, expected: &str) -> DocumentSnapshot {
    matching(&mut owner.doc_watch(key.clone()), |s| {
        s.text == expected && s.pending == 0
    })
    .await
}
async fn phase(owner: &Arc<Owner>, scope: &DocumentScope, expected: &str) -> PeerStatus {
    matching(&mut owner.doc_watch_peer(peer(scope)), |s| {
        s.phase == expected
    })
    .await
}
fn same_document(left: &DocumentSnapshot, right: &DocumentSnapshot) {
    assert_eq!(left.key, right.key);
    assert_eq!(left.text, right.text);
    assert_eq!(left.title, right.title);
    assert_eq!(left.version, right.version);
    assert_eq!(left.pending, right.pending);
    assert_eq!(left.schema_version, 1);
    assert_eq!(right.schema_version, 1);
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
async fn paired_owners_restore_credentials_enabled_state_and_offline_edits_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("paired.db").display());
    let remote = Node::open("sqlite::memory:").await;
    let remote_client = remote.client();
    let scope = scope();
    let key = key(&scope, "shared");
    remote_client
        .doc_edit(edit(&key, "base", &[], "base"))
        .await
        .unwrap();
    let local = Owner::open(&database).await.unwrap();
    let ui = Client::direct(local.clone());
    ui.doc_pair(remote.pairing(&scope, true)).await.unwrap();
    let base = text(&local, &key, "base").await;
    phase(&local, &scope, "Ready").await;
    assert_ne!(
        base.replica_id,
        remote_client
            .doc_query(key.clone())
            .await
            .unwrap()
            .replica_id
    );

    ui.doc_pair(remote.pairing(&scope, false)).await.unwrap();
    phase(&local, &scope, "Disabled").await;
    idle(&remote.owner).await;
    let left_request = edit(&key, "offline-left", &base.version, "A-base");
    let right_request = edit(&key, "offline-right", &base.version, "base-B");
    let (left, right) = tokio::join!(
        ui.doc_edit(left_request.clone()),
        remote_client.doc_edit(right_request)
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert!(left.durable && left.applied && right.durable && right.applied);
    assert_ne!(
        left.snapshot.as_option().unwrap().text,
        right.snapshot.as_option().unwrap().text
    );
    ui.close().await;
    close_owner(&local).await;

    // Disabled is persisted too: restarting must not silently reconnect and overwrite offline drafts.
    let local = Owner::open(&database).await.unwrap();
    let ui = Client::direct(local.clone());
    // Startup installs only enabled PeerSessions. Disabled records remain in persistent storage,
    // so via_pair should report disabled, not pairing not found; no fabricated running session is needed.
    let disabled = ui
        .via_pair(&scope.app_id, &scope.workspace_id, "bridge")
        .await
        .err()
        .expect("persisted disabled pairing must not create a routed client");
    assert_eq!(disabled.code, ErrorCode::FailedPrecondition);
    assert_eq!(disabled.message.as_deref(), Some("pairing is disabled"));
    idle(&remote.owner).await;
    let reopened = ui.doc_query(key.clone()).await.unwrap();
    assert_eq!(reopened.replica_id, base.replica_id);
    assert_eq!(reopened.text, "A-base");
    assert_eq!(
        remote_client.doc_query(key.clone()).await.unwrap().text,
        "base-B"
    );
    let retry = ui.doc_edit(left_request).await.unwrap();
    assert!(retry.duplicate && retry.durable && retry.applied);
    assert_eq!(retry.batch_id, left.batch_id);
    ui.doc_pair(remote.pairing(&scope, true)).await.unwrap();
    let merged = text(&local, &key, "A-base-B").await;
    let remote_merged = text(&remote.owner, &key, "A-base-B").await;
    same_document(&merged, &remote_merged);
    assert_eq!(merged.head, 3);
    assert_eq!(remote_merged.head, 3);

    // Closing the UI does not close the Owner's pairing sync task.
    ui.close().await;
    remote_client
        .doc_edit(edit(
            &key,
            "ui-away",
            &remote_merged.version,
            "A-base-B! 🦀",
        ))
        .await
        .unwrap();
    let before_restart = text(&local, &key, "A-base-B! 🦀").await;
    close_owner(&local).await; // Keep the enabled configuration without disabling it first.
    idle(&remote.owner).await;
    let current = remote_client.doc_query(key.clone()).await.unwrap();
    remote_client
        .doc_edit(edit(
            &key,
            "owner-away",
            &current.version,
            "A-base-B! 🦀 restored",
        ))
        .await
        .unwrap();

    let local = Owner::open(&database).await.unwrap(); // No second Pair call.
    let restored = text(&local, &key, "A-base-B! 🦀 restored").await;
    assert_eq!(restored.replica_id, before_restart.replica_id);
    assert_eq!(restored.head, 5);
    let status = phase(&local, &scope, "Ready").await;
    assert!(status.durable_batches > 0);
    assert!(status.error.is_empty());
    let ui = Client::direct(local.clone());
    // Pass only the pairing identifier; the reopened Owner reads credentials from persistent storage.
    let via_pair = ui
        .via_pair(&scope.app_id, &scope.workspace_id, "bridge")
        .await
        .unwrap();
    same_document(&restored, &via_pair.doc_query(key.clone()).await.unwrap());
    assert_eq!(ui.doc_rebuild(key.clone()).await.unwrap(), restored);
    via_pair.close().await;
    ui.close().await;
    close_owner(&local).await;
    idle(&remote.owner).await;
    remote_client.close().await;
    remote.close().await;
}

async fn three_owner_contract(bridge_database: &str) {
    let bridge = Node::open(bridge_database).await;
    let directory = tempfile::tempdir().unwrap();
    let a_database = format!("sqlite:{}", directory.path().join("a.db").display());
    let c_database = format!("sqlite:{}", directory.path().join("c.db").display());
    let a = Owner::open(&a_database).await.unwrap();
    let c = Owner::open(&c_database).await.unwrap();
    let a_ui = Client::direct(a.clone());
    let c_ui = Client::direct(c.clone());
    let bridge_ui = bridge.client();
    let scope = scope();
    let key = key(&scope, "shared");
    bridge_ui
        .doc_edit(edit(&key, "base", &[], "base"))
        .await
        .unwrap();
    // A and C know only B's address; there is no direct connection between A and C.
    a_ui.doc_pair(bridge.pairing(&scope, true)).await.unwrap();
    c_ui.doc_pair(bridge.pairing(&scope, true)).await.unwrap();
    let a_base = text(&a, &key, "base").await;
    let c_base = text(&c, &key, "base").await;
    a_ui.doc_pair(bridge.pairing(&scope, false)).await.unwrap();
    c_ui.doc_pair(bridge.pairing(&scope, false)).await.unwrap();
    idle(&bridge.owner).await;
    let a_edit = edit(&key, "offline-a", &a_base.version, "A-base");
    let b_edit = edit(&key, "offline-b", &a_base.version, "base-B");
    let c_edit = edit(&key, "offline-c", &c_base.version, "base-C");
    let (ar, br, cr) = tokio::join!(
        a_ui.doc_edit(a_edit),
        bridge_ui.doc_edit(b_edit),
        c_ui.doc_edit(c_edit)
    );
    assert!(ar.unwrap().durable && br.unwrap().durable && cr.unwrap().durable);
    a_ui.doc_pair(bridge.pairing(&scope, true)).await.unwrap();
    c_ui.doc_pair(bridge.pairing(&scope, true)).await.unwrap();
    let complete = |s: &DocumentSnapshot| {
        s.pending == 0
            && s.text.contains("A-base")
            && s.text.contains("-B")
            && s.text.contains("-C")
    };
    let left = matching(&mut a.doc_watch(key.clone()), complete).await;
    let middle = matching(&mut bridge.owner.doc_watch(key.clone()), complete).await;
    let right = matching(&mut c.doc_watch(key.clone()), complete).await;
    same_document(&left, &middle);
    same_document(&middle, &right);
    assert_eq!((left.head, middle.head, right.head), (4, 4, 4));
    let origin = a_ui.doc_page(page(&key)).await.unwrap();
    let forwarded = c_ui.doc_page(page(&key)).await.unwrap();
    for batch in &origin.updates {
        let batch_at_c = forwarded
            .updates
            .iter()
            .find(|b| b.batch_id == batch.batch_id)
            .expect("A batch must retain its id at C");
        assert_eq!(batch.update, batch_at_c.update);
    }
    let ack = bridge_ui
        .doc_import(import(&key, &origin.updates[0]))
        .await
        .unwrap();
    assert!(ack.durable && ack.applied && ack.duplicate);
    assert_eq!(ack.snapshot.as_option().unwrap().head, 4);

    // Documents added after pairing must be discovered through the catalog; do not query or create the document on C before waiting.
    let fresh = self::key(&scope, "new-on-a");
    let mut discovery = c_ui.doc_watch_catalog(scope.clone());
    matching(&mut discovery, |s| {
        s.documents
            .iter()
            .any(|d| d.key.as_option().unwrap().document_id == "shared")
    })
    .await;
    a_ui.doc_edit(edit(&fresh, "new-doc", &[], "目录发现 → A → B → C"))
        .await
        .unwrap();
    let found = matching(&mut discovery, |s| {
        s.documents
            .iter()
            .any(|d| d.key.as_option().unwrap().document_id == "new-on-a" && d.head > 0)
    })
    .await;
    assert_eq!(found.documents.len(), 2);
    text(&c, &fresh, "目录发现 → A → B → C").await;
    let foreign = DocumentKey {
        app_id: "trove".into(),
        ..fresh.clone()
    };
    a_ui.doc_edit(edit(&foreign, "private", &[], "other app"))
        .await
        .unwrap();
    let mut foreign_scope = scope.clone();
    foreign_scope.app_id = "trove".into();
    assert!(
        c_ui.doc_catalog(catalog(&foreign_scope))
            .await
            .unwrap()
            .documents
            .is_empty()
    );
    drop(discovery);
    let a_saved = a_ui.doc_query(fresh.clone()).await.unwrap();
    let c_saved = c_ui.doc_query(fresh.clone()).await.unwrap();
    a_ui.close().await;
    c_ui.close().await;
    close_owner(&a).await;
    close_owner(&c).await;
    idle(&bridge.owner).await;
    let middle = bridge_ui.doc_query(fresh.clone()).await.unwrap();
    bridge_ui
        .doc_edit(edit(
            &fresh,
            "while-leaves-away",
            &middle.version,
            "三节点恢复后自动发现",
        ))
        .await
        .unwrap();
    // Reopen both leaf nodes together, restoring only persisted configuration without calling Pair again.
    let a = Owner::open(&a_database).await.unwrap();
    let c = Owner::open(&c_database).await.unwrap();
    let a_restored = text(&a, &fresh, "三节点恢复后自动发现").await;
    let c_restored = text(&c, &fresh, "三节点恢复后自动发现").await;
    same_document(&a_restored, &c_restored);
    assert_eq!(a_restored.replica_id, a_saved.replica_id);
    assert_eq!(c_restored.replica_id, c_saved.replica_id);
    assert_eq!((a_restored.head, c_restored.head), (2, 2));
    close_owner(&a).await;
    close_owner(&c).await;
    idle(&bridge.owner).await;
    bridge_ui.close().await;
    bridge.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_owners_merge_offline_text_and_discover_new_documents_through_http_bridge() {
    three_owner_contract("sqlite::memory:").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_connect_reports_per_batch_durable_applied_and_recovers_pending_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("receiver.db").display());
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let writer = Client::direct(source.clone());
    let scope = scope();
    let key = key(&scope, "causal");
    let first = writer
        .doc_edit(edit(&key, "one", &[], "前因"))
        .await
        .unwrap();
    writer
        .doc_edit(edit(
            &key,
            "two",
            &first.snapshot.as_option().unwrap().version,
            "前因 + 后继 🦀",
        ))
        .await
        .unwrap();
    let batches = writer.doc_page(page(&key)).await.unwrap().updates;
    assert_eq!(batches.len(), 2);
    // Pending updates from an independent writer demonstrate that ACK.applied does not mean pending==0 for the entire document.
    let other_key = self::key(&scope, "independent-source");
    let other_first = writer
        .doc_edit(edit(&other_key, "other-one", &[], "other"))
        .await
        .unwrap();
    writer
        .doc_edit(edit(
            &other_key,
            "other-two",
            &other_first.snapshot.as_option().unwrap().version,
            "other pending",
        ))
        .await
        .unwrap();
    let unrelated = writer.doc_page(page(&other_key)).await.unwrap().updates;

    let receiver = Node::open(&database).await;
    let http = receiver.client();
    let anonymous = Client::http(&receiver.url).unwrap();
    assert_eq!(
        anonymous.doc_query(key.clone()).await.unwrap_err().code,
        ErrorCode::Unauthenticated
    );
    anonymous.close().await;
    assert_eq!(
        http.doc_pair(receiver.pairing(&scope, false))
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let mut states = http.doc_watch(key.clone());
    matching(&mut states, |s| s.head == 0).await;
    let pending = http.doc_import(import(&key, &batches[1])).await.unwrap();
    assert!(pending.durable && !pending.applied && !pending.duplicate);
    assert_eq!(pending.sequence, 1);
    let published = matching(&mut states, |s| s.head == 1 && s.pending == 1).await;
    assert_eq!(&published, pending.snapshot.as_option().unwrap());
    assert!(published.version.is_empty());
    assert!(published.text.is_empty());
    http.doc_import(import(&key, &unrelated[1])).await.unwrap();
    let identity = published.replica_id;
    http.close().await;
    ended(&mut states).await;
    idle(&receiver.owner).await;
    receiver.close().await;

    let receiver = Node::open(&database).await;
    let http = receiver.client();
    let mut states = http.doc_watch(key.clone());
    let restored = matching(&mut states, |s| s.head == 2 && s.pending == 2).await;
    assert_eq!(restored.replica_id, identity);
    let duplicate = http.doc_import(import(&key, &batches[1])).await.unwrap();
    assert!(duplicate.duplicate && duplicate.durable && !duplicate.applied);
    assert_eq!(duplicate.sequence, 1);
    let mut wrong_schema = import(&key, &batches[0]);
    wrong_schema.schema_version = 2;
    assert_eq!(
        http.doc_import(wrong_schema).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    let mut conflict = import(&key, &batches[0]);
    conflict.batch_id = batches[1].batch_id.clone();
    assert_eq!(
        http.doc_import(conflict).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(http.doc_query(key.clone()).await.unwrap(), restored);
    let predecessor = http.doc_import(import(&key, &batches[0])).await.unwrap();
    assert!(predecessor.durable && predecessor.applied);
    let applied = matching(&mut states, |s| s.head == 3 && s.pending == 1).await;
    assert_eq!(applied.text, "前因 + 后继 🦀");
    assert_eq!(&applied, predecessor.snapshot.as_option().unwrap());
    let retry = http.doc_import(import(&key, &batches[1])).await.unwrap();
    assert!(retry.duplicate && retry.durable && retry.applied);
    assert_eq!(retry.sequence, 1);
    assert_eq!(retry.snapshot.as_option().unwrap().pending, 1);
    let forwarded = http.doc_page(page(&key)).await.unwrap();
    assert_eq!(forwarded.updates[0].batch_id, batches[1].batch_id);
    assert_eq!(forwarded.updates[0].update, batches[1].update);
    assert_eq!(
        http.doc_rebuild(key.clone()).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    // Rebuild is a local maintenance capability; do not allow it through the remote interface for testing.
    assert_eq!(
        receiver.owner.doc_rebuild(key.clone()).await.unwrap(),
        applied
    );
    assert_eq!(http.doc_query(key.clone()).await.unwrap(), applied);
    http.close().await;
    ended(&mut states).await;
    idle(&receiver.owner).await;
    receiver.close().await;
    writer.close().await;
    close_owner(&source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_import_many_is_atomic_bounded_and_recovers_pending_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("batch.db").display());
    let source = Owner::open("sqlite::memory:").await.unwrap();
    let writer = Client::direct(source.clone());
    let key = key(&scope(), "batch");
    let mut current = writer.doc_query(key.clone()).await.unwrap();
    for (id, body) in [
        ("one", "前因"),
        ("two", "前因 + 中间"),
        ("three", "前因 + 中间 + 结果 🦀"),
    ] {
        current = writer
            .doc_edit(edit(&key, id, &current.version, body))
            .await
            .unwrap()
            .snapshot
            .into_option()
            .unwrap();
    }
    let updates = writer.doc_page(page(&key)).await.unwrap().updates;
    assert_eq!(updates.len(), 3);
    let request = |indexes: &[usize]| ImportManyRequest {
        key: Some(key.clone()).into(),
        updates: indexes
            .iter()
            .map(|&i| ImportEntry {
                batch_id: updates[i].batch_id.clone(),
                update: updates[i].update.clone(),
                ..Default::default()
            })
            .collect(),
        schema_version: 1,
        ..Default::default()
    };

    let receiver = Node::open(&database).await;
    let http = receiver.client();
    let pending = http.doc_import_many(request(&[2, 1])).await.unwrap();
    assert_eq!(pending.receipts.len(), 2);
    assert!(
        pending
            .receipts
            .iter()
            .all(|r| r.durable && !r.applied && !r.duplicate)
    );
    let saved = pending.snapshot.into_option().unwrap();
    assert_eq!(saved.head, 2);
    assert_eq!(saved.pending, 2);
    http.close().await;
    idle(&receiver.owner).await;
    receiver.close().await;

    let receiver = Node::open(&database).await;
    let http = receiver.client();
    assert_eq!(http.doc_query(key.clone()).await.unwrap(), saved);
    let mut invalid = request(&[0]);
    invalid.updates.push(ImportEntry {
        batch_id: "invalid-tail".into(),
        update: vec![0, 1, 2].into(),
        ..Default::default()
    });
    assert_eq!(
        http.doc_import_many(invalid).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(http.doc_query(key.clone()).await.unwrap(), saved);
    let mut wrong_schema = request(&[0]);
    wrong_schema.schema_version = 2;
    assert_eq!(
        http.doc_import_many(wrong_schema).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        http.doc_import_many(request(&[])).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        http.doc_import_many(request(&[0; 65]))
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let mut too_large = request(&[0]);
    too_large.updates[0].update = vec![0; 48 * 1024 + 1].into();
    assert_eq!(
        http.doc_import_many(too_large).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let mut conflict = request(&[0, 2]);
    conflict.updates[1].update = updates[0].update.clone();
    assert_eq!(
        http.doc_import_many(conflict).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(http.doc_query(key.clone()).await.unwrap(), saved);

    let mut states = http.doc_watch(key.clone());
    matching(&mut states, |s| s.head == 2).await;
    let result = http.doc_import_many(request(&[0, 2, 1])).await.unwrap();
    assert!(result.receipts.iter().all(|r| r.durable && r.applied));
    assert_eq!(
        result
            .receipts
            .iter()
            .map(|r| (r.sequence, r.duplicate))
            .collect::<Vec<_>>(),
        [(3, false), (1, true), (2, true)]
    );
    let final_snapshot = result.snapshot.into_option().unwrap();
    assert_eq!(final_snapshot.text, current.text);
    assert_eq!(final_snapshot.version, current.version);
    assert_eq!(final_snapshot.pending, 0);
    assert_eq!(matching(&mut states, |s| s.head == 3).await, final_snapshot);
    let duplicate = http.doc_import_many(request(&[0; 64])).await.unwrap();
    assert_eq!(duplicate.receipts.len(), 64);
    assert!(
        duplicate
            .receipts
            .iter()
            .all(|r| r.duplicate && r.durable && r.applied && r.sequence == 3)
    );
    assert_eq!(duplicate.snapshot.as_option(), Some(&final_snapshot));
    http.close().await;
    ended(&mut states).await;
    idle(&receiver.owner).await;
    receiver.close().await;
    let reopened = Owner::open(&database).await.unwrap();
    assert_eq!(reopened.doc_query(key).await.unwrap(), final_snapshot);
    close_owner(&reopened).await;
    writer.close().await;
    close_owner(&source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_direct_and_http_clients_releases_dormant_document_state_readers() {
    let node = Node::open("sqlite::memory:").await;
    let scope = scope();
    let key = key(&scope, "watch-cleanup");
    let direct = Client::direct(node.owner.clone());
    direct.doc_pair(node.pairing(&scope, false)).await.unwrap();
    let mut document = direct.doc_watch(key.clone());
    let mut directory = direct.doc_watch_catalog(scope.clone());
    let mut peer_state = direct.doc_watch_peer(peer(&scope));
    matching(&mut document, |_| true).await;
    matching(&mut directory, |_| true).await;
    matching(&mut peer_state, |s| s.phase == "Disabled").await;
    assert_eq!(direct.stats.watches.load(Ordering::Relaxed), 3);
    // These streams remain alive but are no longer polled; close must actively clean up their internal readers.
    assert!(tokio::time::timeout(WAIT, direct.close()).await.unwrap());
    assert_eq!(direct.stats.watches.load(Ordering::Relaxed), 0);
    ended(&mut document).await;
    ended(&mut directory).await;
    ended(&mut peer_state).await;
    ended(&mut direct.doc_watch(key.clone())).await;
    ended(&mut direct.doc_watch_catalog(scope.clone())).await;
    ended(&mut direct.doc_watch_peer(peer(&scope))).await;
    idle(&node.owner).await;

    let http = node.client();
    let mut document = http.doc_watch(key.clone());
    let mut directory = http.doc_watch_catalog(scope.clone());
    matching(&mut document, |_| true).await;
    matching(&mut directory, |_| true).await;
    assert_eq!(http.stats.watches.load(Ordering::Relaxed), 2);
    assert!(
        !tokio::time::timeout(WAIT, http.close()).await.unwrap(),
        "HTTP does not provide a remote cleanup ACK"
    );
    assert_eq!(http.stats.watches.load(Ordering::Relaxed), 0);
    ended(&mut document).await;
    ended(&mut directory).await;
    idle(&node.owner).await; // Observe the server separately; a returned HTTP close does not prove server cleanup.
    assert_eq!(node.owner.doc_query(key).await.unwrap().head, 0);
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_all_external_clients_and_paired_owner_releases_owner_and_remote_watch() {
    let remote = Node::open("sqlite::memory:").await;
    let scope = scope();
    let key = key(&scope, "drop-active-pair");
    let (weak, lifetime) = {
        // There are no additional local Owner holders such as HTTP listeners, only these explicit external handles.
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let weak = Arc::downgrade(&owner);
        let lifetime = owner.lifetime();
        let ui = Client::direct(owner.clone());
        let retained_client = ui.clone();
        ui.doc_edit(edit(&key, "before-drop", &[], "active paired owner"))
            .await
            .unwrap();
        ui.doc_pair(remote.pairing(&scope, true)).await.unwrap();
        text(&remote.owner, &key, "active paired owner").await;
        phase(&owner, &scope, "Ready").await;
        tokio::time::timeout(WAIT, async {
            while remote.owner.stats.watches.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("pairing must establish a real remote catalog watch before drop");

        drop(owner);
        drop(ui);
        // A live external Client legitimately retains Owner; Owner is not expected to be released yet.
        assert!(weak.upgrade().is_some());
        assert!(!lifetime.is_cancelled());
        drop(retained_client);
        // Do not call Owner::close/Client::close, disable Pair, or shut down the peer server.
        // The helpers above have released all temporary state subscriptions; the returned Weak/token does not own Owner.
        (weak, lifetime)
    };
    tokio::time::timeout(WAIT, async {
        loop {
            // Do not retain the temporary strong reference from upgrade across an await.
            let owner_dropped = weak.upgrade().is_none();
            if owner_dropped {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("background pairing must not retain its own Owner after all external handles drop");
    tokio::time::timeout(WAIT, lifetime.cancelled())
        .await
        .expect("Owner drop must cancel its lifetime");
    idle(&remote.owner).await;
    assert!(!remote.owner.stats.closed.load(Ordering::Relaxed));
    assert_eq!(
        remote.owner.doc_query(key).await.unwrap().text,
        "active paired owner"
    );
    remote.close().await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DOCUMENT_DATABASE_URL PostgreSQL fixture"]
async fn postgres_owner_bridges_two_sqlite_owners_over_http_connect() {
    let database = std::env::var("WEFT_TEST_DOCUMENT_DATABASE_URL")
        .expect("explicit isolated PostgreSQL document fixture");
    assert!(database.starts_with("postgres:") || database.starts_with("postgresql:"));
    Owner::migrate(&database).await.unwrap();
    three_owner_contract(&database).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated WEFT_TEST_DOCUMENT_DATABASE_URL PostgreSQL fixture"]
async fn postgres_separate_owner_watch_observes_document_commit() {
    let database = std::env::var("WEFT_TEST_DOCUMENT_DATABASE_URL")
        .expect("explicit isolated PostgreSQL document fixture");
    assert!(database.starts_with("postgres:") || database.starts_with("postgresql:"));
    Owner::migrate(&database).await.unwrap();
    let writer = Owner::open(&database).await.unwrap();
    let reader = Node::open(&database).await;
    let http = reader.client();
    let scope = scope();
    let key = key(&scope, "cross-owner-watch");
    let mut states = http.doc_watch(key.clone());
    let initial = matching(&mut states, |s| s.head == 0).await;
    let mut version = initial.version;
    // The second commit rules out an accidental pass caused by the initial LISTEN readiness signal triggering a single refresh.
    for step in 1..=2 {
        let ack = writer
            .doc_edit(edit(
                &key,
                &format!("cross-owner-{step}"),
                &version,
                &format!("another Owner view {step}"),
            ))
            .await
            .unwrap();
        let published = matching(&mut states, |s| s.head == step).await;
        assert_eq!(&published, ack.snapshot.as_option().unwrap());
        version = published.version;
    }
    http.close().await;
    ended(&mut states).await;
    close_owner(&writer).await;
    reader.close().await;
}

// Test the RPC size contract with one document and actual protobuf lengths, without constructing a maximum peers-by-catalog fixture.
async fn large_document_rpc_contract(client: &Client, key: &DocumentKey) {
    use buffa::Message;

    const REQUEST_BYTES: usize = weft_core::items::MAX_ITEM_MESSAGE;
    const RESPONSE_BYTES: usize = 1024 * 1024;
    let title = format!("{}!", "题".repeat(341));
    assert_eq!(title.len(), 1024);
    let mut current = client.doc_query(key.clone()).await.unwrap();
    for size in [24 * 1024, 48 * 1024, 64 * 1024] {
        // Append at most 24 KiB per batch to avoid conflating the raw batch limit with the RPC body limit.
        let body = format!("{}{}", "界".repeat(size / 3), "x".repeat(size % 3));
        assert_eq!(body.len(), size);
        let mut request = edit(key, &format!("grow-{size}"), &current.version, &body);
        request.title = title.clone();
        assert!(request.encode_to_vec().len() < REQUEST_BYTES);
        let ack = client.doc_edit(request).await.unwrap();
        assert!(ack.durable && ack.applied && !ack.duplicate);
        assert!(ack.encode_to_vec().len() < RESPONSE_BYTES);
        current = ack.snapshot.as_option().unwrap().clone();
        assert_eq!(current.text, body);
        assert_eq!(current.title, title);
        assert_eq!(client.doc_query(key.clone()).await.unwrap(), current);
    }
    assert_eq!(current.text.len(), 64 * 1024);
    assert!(current.encode_to_vec().len() > 64 * 1024);
    assert!(!current.version.is_empty());
    let mut states = client.doc_watch(key.clone());
    let published = matching(&mut states, |s| s.head == current.head).await;
    assert_eq!(published, current);

    let mut too_much_text = edit(
        key,
        "retry-boundary",
        &current.version,
        &format!("{}x", current.text),
    );
    too_much_text.title = title.clone();
    assert!(too_much_text.encode_to_vec().len() < REQUEST_BYTES);
    assert_eq!(
        client.doc_edit(too_much_text).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let mut too_much_title = edit(key, "retry-boundary", &current.version, &current.text);
    too_much_title.title = format!("{title}x");
    assert!(too_much_title.encode_to_vec().len() < REQUEST_BYTES);
    assert_eq!(
        client.doc_edit(too_much_title).await.unwrap_err().code,
        ErrorCode::ResourceExhausted
    );

    let oversized = edit(
        key,
        "retry-boundary",
        &current.version,
        &"x".repeat(REQUEST_BYTES),
    );
    let wire_len = oversized.encode_to_vec().len();
    assert!(wire_len > REQUEST_BYTES && wire_len < REQUEST_BYTES + 1024);
    let error = client.doc_edit(oversized).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ResourceExhausted);
    // Request body errors from both Router and Port contain request; storage capacity errors do not.
    assert!(
        error
            .message
            .as_deref()
            .is_some_and(|message| message.contains("request")),
        "expected transport body rejection, got {error:?}"
    );
    assert_eq!(client.doc_query(key.clone()).await.unwrap(), current);

    let mut retry = edit(key, "retry-boundary", &current.version, &current.text);
    retry.title = current.title.clone();
    let ack = client.doc_edit(retry).await.unwrap();
    assert!(ack.durable && ack.applied && !ack.duplicate);
    let saved = ack.snapshot.as_option().unwrap();
    assert_eq!(saved.head, current.head + 1);
    assert_eq!(saved.version, current.version);
    assert_eq!(saved.text, current.text);
    assert_eq!(saved.title, current.title);
    assert_eq!(
        matching(&mut states, |s| s.head == saved.head).await,
        *saved
    );
    drop(states);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_document_large_text_title_and_request_body_limits() {
    let node = Node::open("sqlite::memory:").await;
    let client = node.client();
    large_document_rpc_contract(&client, &key(&scope(), "http-boundary")).await;
    client.close().await;
    idle(&node.owner).await;
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn port_document_large_response_reassembles_bounded_frames_and_rejects_oversized_request() {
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
    large_document_rpc_contract(&client, &key(&scope(), "port-boundary")).await;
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
