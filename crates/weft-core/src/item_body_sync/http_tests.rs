//! Real HTTP calls through the generated dispatcher, with faults after SQL commit.
use super::*;
use crate::{proto::weft::items::v1 as pb, rpc, service::Owner};
use buffa::Message;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{net::TcpListener, task::JoinSet};
use tower::Service;

const WAIT: Duration = Duration::from_secs(40);
#[derive(Default)]
struct Observed {
    calls: BTreeMap<String, usize>,
    bytes: BTreeMap<String, usize>,
    pages: Vec<String>,
}
#[derive(Default)]
struct Trace {
    observed: Mutex<Observed>,
    lose_ack: AtomicBool,
    reorder_ack: AtomicBool,
    hold_page: AtomicBool,
    page_entered: tokio::sync::Notify,
    release_page: tokio::sync::Notify,
}
struct Node {
    owner: Arc<Owner>,
    client: Client,
    url: String,
    trace: Arc<Trace>,
    dispatch: Arc<Mutex<Arc<Owner>>>,
    retired: Vec<Arc<Owner>>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}
impl Node {
    async fn open(url: &str) -> Self {
        let owner = Owner::open(url).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let dispatch = Arc::new(Mutex::new(owner.clone()));
        let routed = dispatch.clone();
        let trace = Arc::new(Trace::default());
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let metrics = trace.clone();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! { biased;
                    _ = cancel.cancelled() => break,
                    Some(_) = connections.join_next() => {},
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        let routed = routed.clone();
                        let metrics = metrics.clone();
                        let cancelled = cancel.clone();
                        connections.spawn(async move {
                            let handler = hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
                                let mut service = rpc::service(rpc::Handler::Owner {
                                    owner: routed.lock().unwrap().clone(), allow_proxy: false,
                                });
                                let trace = metrics.clone();
                                async move {
                                    let method = request.uri().path().rsplit('/').next().unwrap().to_owned();
                                    let (parts, body) = request.into_parts();
                                    let raw = body.collect().await.unwrap().to_bytes();
                                    {
                                        let mut observed = trace.observed.lock().unwrap();
                                        *observed.calls.entry(method.clone()).or_default() += 1;
                                        if method == "BodyPage" {
                                            let page = pb::BodyPageRequest::decode_from_slice(&raw).unwrap();
                                            observed.pages.push(page.key.into_option().unwrap().item_id);
                                        }
                                    }
                                    if method == "BodyPage" && trace.hold_page.swap(false, Ordering::SeqCst) {
                                        trace.page_entered.notify_one();
                                        trace.release_page.notified().await;
                                    }
                                    let response = service.call(http::Request::from_parts(parts, Full::new(raw))).await.unwrap();
                                    let (parts, body) = response.into_parts();
                                    let mut raw = body.collect().await.unwrap().to_bytes();
                                    if method == "BodyImportMany" && trace.lose_ack.swap(false, Ordering::SeqCst) {
                                        return Err(std::io::Error::other("fixture dropped durable ACK"));
                                    }
                                    if method == "BodyImportMany" && trace.reorder_ack.swap(false, Ordering::SeqCst) {
                                        let mut ack = pb::BodyImportResult::decode_from_slice(&raw).unwrap();
                                        assert!(ack.receipts.len() >= 2);
                                        ack.receipts.swap(0, 1);
                                        raw = Bytes::from(ack.encode_to_vec());
                                    }
                                    *trace.observed.lock().unwrap().bytes.entry(method).or_default() += raw.len();
                                    Ok::<_, std::io::Error>(http::Response::from_parts(parts, Full::new(raw)))
                                }
                            });
                            let builder = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
                            let connection = builder.serve_connection(hyper_util::rt::TokioIo::new(socket), handler);
                            tokio::pin!(connection);
                            tokio::select! { _ = cancelled.cancelled() => {}, _ = &mut connection => {} }
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Self {
            owner,
            client: Client::http(&url).unwrap(),
            url,
            trace,
            dispatch,
            retired: Vec::new(),
            stop,
            task,
        }
    }
    async fn replace_empty(&mut self) {
        let replacement = Owner::open("sqlite::memory:").await.unwrap();
        *self.dispatch.lock().unwrap() = replacement.clone();
        // Requests admitted before replacement may finish on the old store.
        self.retired
            .push(std::mem::replace(&mut self.owner, replacement));
    }
    async fn close(self) {
        self.client.close().await;
        self.stop.cancel();
        self.task.await.unwrap();
        self.owner.close().await.unwrap();
        for owner in self.retired {
            owner.close().await.unwrap();
        }
        assert_eq!(self.owner.stats.calls.load(Ordering::Relaxed), 0);
    }
}
fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}
async fn create(owner: &Owner, space: &ItemSpaceKey, count: usize) -> Vec<ItemBodyKey> {
    let result = owner
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: "seed".into(),
            expected_version: None,
            mutations: (0..count)
                .map(|i| ItemMutation::Create {
                    types: vec![
                        if i == count - 1 {
                            "test:message"
                        } else {
                            "test:document"
                        }
                        .into(),
                    ],
                    temp_id: i.to_string(),
                    kind: if i == count - 1 {
                        ItemContentKind::Structured
                    } else {
                        ItemContentKind::Text
                    },
                    title: i.to_string(),
                    properties: Default::default(),
                    file: None,
                })
                .collect(),
        })
        .await
        .unwrap();
    (0..count)
        .map(|i| ItemBodyKey {
            space: space.clone(),
            item_id: result.created_items[&i.to_string()].clone(),
        })
        .collect()
}
async fn organization(source: &Owner, destination: &Owner, space: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                epoch: epoch.clone(),
                after,
                limit: MAX_ITEM_PAGE,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        for entry in page.entries {
            let result = destination
                .item_receive_manifest(ReceiveItemManifest {
                    space: space.clone(),
                    manifest: entry.manifest.clone(),
                })
                .await
                .unwrap();
            assert_eq!(result.receipts.len(), 1);
            let mut receipt = result.receipts[0].clone();
            for part in &entry.manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(GetItemFragment {
                            space: space.clone(),
                            batch_id: entry.batch_id.clone(),
                            doc_id: part.doc_id.clone(),
                            offset,
                        })
                        .await
                        .unwrap()
                        .expect("source organization fragment");
                    let ack = destination
                        .item_receive_fragment(ReceiveItemFragment {
                            space: space.clone(),
                            chunk,
                        })
                        .await
                        .unwrap();
                    assert!(ack.durable);
                    receipt = ack.operation.expect("persisted manifest");
                }
            }
            assert!(receipt.durable && receipt.applied);
        }
        after = page.through;
        if !page.has_more {
            break;
        }
    }
}
async fn selected(owner: &Owner, keys: &[ItemBodyKey]) {
    for key in keys {
        owner
            .item_body_select(SelectItemBody {
                key: key.clone(),
                selected: true,
            })
            .await
            .unwrap();
    }
}
struct Running {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<Result<(), ConnectError>>,
    state: watch::Receiver<PeerStatus>,
}
impl Running {
    fn start(owner: &Owner, remote: &Node, space: &ItemSpaceKey) -> Self {
        let record = PairingRecord {
            id: "http-body-fixture".into(),
            app_id: space.app_id.clone(),
            workspace_id: space.workspace_id.clone(),
            base_url: remote.url.clone(),
            bearer_token: "test-only-body-token-0123456789abcdef".into(),
            trusted_cert_pem: String::new(),
            route: weft_storage::pairings::PairingRoute::SshLoopback,
            enabled: true,
        };
        let (publish, state) = watch::channel(PeerStatus::default());
        let stop = CancellationToken::new();
        let cancel = stop.clone();
        let access = owner.item_access();
        let task = tokio::spawn(async move { cycle(access, &record, &publish, &cancel).await });
        Self { stop, task, state }
    }
    async fn ready(&mut self) {
        tokio::time::timeout(WAIT, async {
            loop {
                if self.state.borrow_and_update().phase == "Ready" {
                    break;
                }
                self.state.changed().await.unwrap();
            }
        })
        .await
        .expect("body synchronization did not reach Ready");
    }
    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
fn random_text() -> String {
    let mut value = 0x9e3779b97f4a7c15u64;
    (0..1024 * 1024 / 4)
        .map(|_| {
            value ^= value << 13;
            value ^= value >> 7;
            value ^= value << 17;
            char::from_u32(0x10000 + (value % 0x100000) as u32).unwrap()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_many_idle_bodies_use_batched_headers_and_active_window_precedes_history() {
    let remote = Node::open("sqlite::memory:").await;
    let local = Owner::open("sqlite::memory:").await.unwrap();
    let space = space();
    let keys = create(&remote.owner, &space, 280).await;
    let active = keys.last().unwrap();
    let text = random_text();
    remote
        .owner
        .item_body_mutate(MutateItemBody {
            key: active.clone(),
            command_id: "large".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "output".into(),
                value: ItemBodyValue::Text(text.clone()),
            }],
        })
        .await
        .unwrap();
    organization(&remote.owner, &local, &space).await;
    selected(&local, &keys).await;
    let lease = local.item_body_activity(vec![active.clone()]).unwrap();
    let mut running = Running::start(&local, &remote, &space);
    running.ready().await;
    let snapshot = local.item_body_get(active.clone()).await.unwrap();
    assert_eq!(
        snapshot.structured,
        Some(ItemBodyValue::Map(
            [("output".into(), ItemBodyValue::Text(text))].into()
        ))
    );
    let headers = local
        .item_body_states(ReadItemBodyStates {
            space: space.clone(),
            item_ids: keys[..128].iter().map(|k| k.item_id.clone()).collect(),
        })
        .await
        .unwrap();
    assert!(
        headers
            .entries
            .iter()
            .all(|s| s.availability == ItemBodyAvailability::Ready)
    );
    {
        let trace = remote.trace.observed.lock().unwrap();
        assert!(trace.pages.iter().take(2).any(|id| id == &active.item_id));
        assert!(keys.iter().all(|key| trace.pages.contains(&key.item_id)));
        assert_eq!(trace.calls.get("BodyGet"), None);
        assert_eq!(trace.calls.get("BodyState"), None);
    }
    // Drain writes caused by the final transfer, then measure more than two idle polls.
    tokio::time::sleep(POLL + Duration::from_millis(200)).await;
    let before = remote.trace.observed.lock().unwrap().calls.clone();
    tokio::time::sleep(POLL * 2 + Duration::from_millis(200)).await;
    let after = remote.trace.observed.lock().unwrap().calls.clone();
    for method in [
        "BodyGet",
        "BodyState",
        "BodyStates",
        "BodyPage",
        "BodyImportMany",
    ] {
        assert_eq!(
            before.get(method),
            after.get(method),
            "idle {method} must not scale with selected bodies"
        );
    }
    let polls = after.get("BodyChanges").unwrap() - before.get("BodyChanges").unwrap();
    assert!((2..=4).contains(&polls), "bounded space polls: {polls}");
    let prior_bytes = *remote
        .trace
        .observed
        .lock()
        .unwrap()
        .bytes
        .get("BodyPage")
        .unwrap();
    let changed = remote
        .owner
        .item_body_mutate(MutateItemBody {
            key: active.clone(),
            command_id: "small-delta".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::TextInsert {
                path: vec![ItemBodyPathSegment::Key("output".into())],
                index: 0,
                text: "increment🔧".into(),
            }],
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if local
                .item_body_state(active.clone())
                .await
                .unwrap()
                .applied_version
                == changed.snapshot.state.applied_version
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    running.ready().await;
    let delta_bytes = remote.trace.observed.lock().unwrap().bytes["BodyPage"] - prior_bytes;
    assert!(
        delta_bytes > 0 && delta_bytes < 4096,
        "active cursor retained: {delta_bytes}"
    );
    local
        .item_body_select(SelectItemBody {
            key: active.clone(),
            selected: false,
        })
        .await
        .unwrap();
    let skipped = remote
        .owner
        .item_body_mutate(MutateItemBody {
            key: active.clone(),
            command_id: "while-deselected".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "offline".into(),
                value: ItemBodyValue::Bool(true),
            }],
        })
        .await
        .unwrap();
    // Let the global remote cursor consume this header while the local body is
    // deselected; reselect must query fresh heads even without another edit.
    tokio::time::sleep(POLL * 2 + Duration::from_millis(200)).await;
    assert_ne!(
        local
            .item_body_state(active.clone())
            .await
            .unwrap()
            .applied_version,
        skipped.snapshot.state.applied_version
    );
    local
        .item_body_select(SelectItemBody {
            key: active.clone(),
            selected: true,
        })
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if local
                .item_body_state(active.clone())
                .await
                .unwrap()
                .applied_version
                == skipped.snapshot.state.applied_version
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("reselection must not reuse a skipped remote head");
    // Single and batch state work over actual JSON and protobuf, with no body payload.
    let json = pb::ItemServiceClient::new(
        connectrpc::client::HttpClient::plaintext(),
        connectrpc::client::ClientConfig::new(remote.url.parse().unwrap()).json(),
    );
    let state = json
        .body_state(pb::BodyKey {
            space: Some(pb::ItemSpaceKey {
                app_id: space.app_id.clone(),
                workspace_id: space.workspace_id.clone(),
                ..Default::default()
            })
            .into(),
            item_id: active.item_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(
        state.head,
        remote
            .owner
            .item_body_state(active.clone())
            .await
            .unwrap()
            .head
    );
    assert!(remote.trace.observed.lock().unwrap().bytes["BodyState"] < 4096);
    assert_eq!(
        remote
            .client
            .item_body_state(active.clone())
            .await
            .unwrap()
            .availability,
        ItemBodyAvailability::Ready
    );
    drop(lease);
    assert!(local.body_activities.keys(&space).is_empty());
    running.close().await;
    local.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_lost_and_reordered_ack_replays_after_reopen_and_cancellation_drains() {
    let dir = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", dir.path().join("source.db").display());
    let local = Owner::open(&database).await.unwrap();
    let observer = local.body_sync_queue_observer();
    let window = observer.begin_window().unwrap();
    let remote = Node::open("sqlite::memory:").await;
    let passive = remote.owner.body_sync_queue_observer();
    let space = space();
    let keys = create(&local, &space, 2).await;
    local
        .item_body_edit(EditItemBody {
            key: keys[0].clone(),
            command_id: "offline".into(),
            expected_version: None,
            text: "before offline 中文🦀".into(),
        })
        .await
        .unwrap();
    remote.trace.lose_ack.store(true, Ordering::SeqCst);
    let run = Running::start(&local, &remote, &space);
    assert!(
        tokio::time::timeout(WAIT, run.task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    let durable = remote.owner.item_body_state(keys[0].clone()).await.unwrap();
    assert!(durable.head >= 2);
    assert_eq!(observer.snapshot().resident.total(), 0);
    assert!(observer.snapshot().total_high_water > 0);
    local.close().await.unwrap();
    assert_eq!(
        observer.snapshot().lifecycle,
        crate::BodySyncQueueLifecycle::Drained
    );
    assert_eq!(
        window.snapshot().state,
        crate::BodySyncWindowState::OwnerDrained
    );
    assert_eq!(window.snapshot().resident.total(), 0);
    let local = Owner::open(&database).await.unwrap();
    let observer = local.body_sync_queue_observer();
    let window = observer.begin_window().unwrap();
    remote.trace.reorder_ack.store(true, Ordering::SeqCst);
    let run = Running::start(&local, &remote, &space);
    let error = tokio::time::timeout(WAIT, run.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, crate::ErrorCode::DataLoss);
    assert_eq!(
        remote
            .owner
            .item_body_state(keys[0].clone())
            .await
            .unwrap()
            .head,
        durable.head
    );
    let mut running = Running::start(&local, &remote, &space);
    running.ready().await;
    assert_eq!(
        remote
            .owner
            .item_body_get(keys[0].clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("before offline 中文🦀")
    );
    running.close().await;
    // A response held in flight must not prevent closing the selected-body task.
    // Raw bodies can precede organization. Copy metadata before the remote edit.
    organization(&local, &remote.owner, &space).await;
    remote
        .owner
        .item_body_edit(EditItemBody {
            key: keys[0].clone(),
            command_id: "later".into(),
            expected_version: None,
            text: "latest 中文🦀".into(),
        })
        .await
        .unwrap();
    remote.trace.hold_page.store(true, Ordering::SeqCst);
    let running = Running::start(&local, &remote, &space);
    tokio::time::timeout(WAIT, remote.trace.page_entered.notified())
        .await
        .unwrap();
    assert!(observer.snapshot().resident.owned_active > 0);
    tokio::time::timeout(Duration::from_secs(5), running.close())
        .await
        .unwrap();
    assert_eq!(observer.snapshot().resident.total(), 0);
    assert_eq!(
        observer.snapshot().lifecycle,
        crate::BodySyncQueueLifecycle::Open
    );
    remote.trace.release_page.notify_one();
    let mut running = Running::start(&local, &remote, &space);
    running.ready().await;
    assert_eq!(
        local
            .item_body_get(keys[0].clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("latest 中文🦀")
    );
    running.close().await;
    assert_eq!(observer.snapshot().resident.total(), 0);
    assert!(observer.snapshot().total_high_water > 0);
    local.close().await.unwrap();
    assert_eq!(
        observer.snapshot().lifecycle,
        crate::BodySyncQueueLifecycle::Drained
    );
    assert_eq!(
        window.snapshot().state,
        crate::BodySyncWindowState::OwnerDrained
    );
    assert_eq!(window.snapshot().resident.total(), 0);
    assert_eq!(passive.snapshot().total_high_water, 0);
    remote.close().await;
    assert_eq!(
        passive.snapshot().lifecycle,
        crate::BodySyncQueueLifecycle::Drained
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_hot_body_yields_each_page_to_history_and_watch_leases_are_bounded() {
    use futures::StreamExt;
    let remote = Node::open("sqlite::memory:").await;
    let local = Owner::open("sqlite::memory:").await.unwrap();
    let space = space();
    let keys = create(&remote.owner, &space, 5).await;
    for i in 0..145 {
        remote
            .owner
            .item_body_edit(EditItemBody {
                key: keys[0].clone(),
                command_id: format!("hot-{i}"),
                expected_version: None,
                text: format!("stream 中文🦀 {i}"),
            })
            .await
            .unwrap();
    }
    organization(&remote.owner, &local, &space).await;
    selected(&local, &keys).await;
    let mut watch = local.item_body_watch(keys[0].clone());
    let preparing = watch.next().await.unwrap().unwrap();
    assert_eq!(
        preparing.state.availability,
        ItemBodyAvailability::AwaitingInitialization
    );
    assert_eq!(local.body_activities.keys(&space), vec![keys[0].clone()]);
    let mut running = Running::start(&local, &remote, &space);
    running.ready().await;
    {
        let trace = remote.trace.observed.lock().unwrap();
        assert!(trace.pages.iter().take(2).any(|id| id == &keys[0].item_id));
        assert!(trace.pages.iter().take(2).any(|id| id != &keys[0].item_id));
        assert!(
            trace
                .pages
                .iter()
                .filter(|id| *id == &keys[0].item_id)
                .count()
                >= 3
        );
    }
    assert_eq!(
        local
            .item_body_get(keys[0].clone())
            .await
            .unwrap()
            .text
            .as_deref(),
        Some("stream 中文🦀 144")
    );
    for key in &keys {
        assert_eq!(
            local
                .item_body_state(key.clone())
                .await
                .unwrap()
                .availability,
            ItemBodyAvailability::Ready
        );
    }
    running.close().await;
    let duplicate = local.item_body_activity(vec![keys[0].clone()]).unwrap();
    drop(watch);
    assert_eq!(local.body_activities.keys(&space).len(), 1);
    drop(duplicate);
    assert!(local.body_activities.keys(&space).is_empty());
    let priority_keys: Vec<_> = (0..MAX_ITEM_BODY_HEADS)
        .map(|i| ItemBodyKey {
            space: space.clone(),
            item_id: uuid::Uuid::from_u128(i as u128 + 1).to_string(),
        })
        .collect();
    let full = local.item_body_activity(priority_keys.clone()).unwrap();
    assert!(
        local
            .item_body_activity(vec![ItemBodyKey {
                space: space.clone(),
                item_id: uuid::Uuid::from_u128(9999).to_string()
            }])
            .is_err()
    );
    assert_eq!(local.body_activities.keys(&space).len(), 128);
    drop(full);
    assert!(local.body_activities.keys(&space).is_empty());
    local.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_replaced_empty_source_resets_cursor_and_reconciles_selected_bodies() {
    let mut remote = Node::open("sqlite::memory:").await;
    let local = Owner::open("sqlite::memory:").await.unwrap();
    let space = space();
    let keys = create(&local, &space, 1).await;
    let changed = local
        .item_body_mutate(MutateItemBody {
            key: keys[0].clone(),
            command_id: "before-replacement".into(),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "content".into(),
                value: ItemBodyValue::Text("持久消息🦀".into()),
            }],
        })
        .await
        .unwrap();
    let mut running = Running::start(&local, &remote, &space);
    running.ready().await;
    let before = remote
        .client
        .item_body_changes(PageItemBodyChanges {
            space: space.clone(),
            after: None,
            limit: 128,
        })
        .await
        .unwrap();
    assert!(!before.through.epoch.is_empty());
    remote.replace_empty().await;
    let reset = remote
        .client
        .item_body_changes(PageItemBodyChanges {
            space: space.clone(),
            after: Some(before.through),
            limit: 128,
        })
        .await
        .unwrap();
    assert!(reset.reset);
    assert!(reset.entries.is_empty());
    tokio::time::timeout(WAIT, async {
        loop {
            if remote
                .owner
                .item_body_state(keys[0].clone())
                .await
                .unwrap()
                .applied_version
                == changed.snapshot.state.applied_version
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("empty reset must trigger selected-set reconciliation");
    assert_eq!(
        remote
            .owner
            .item_body_get(keys[0].clone())
            .await
            .unwrap()
            .structured,
        changed.snapshot.structured
    );
    running.close().await;
    local.close().await.unwrap();
    remote.close().await;
}
