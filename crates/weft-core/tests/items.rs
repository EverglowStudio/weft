//! Item commands, pairing recovery and large metadata pages use real Connect transports.
#![cfg(not(target_arch = "wasm32"))]
use futures::StreamExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    port::Endpoint,
    proto::weft::items::v1::{ItemSpaceKey as PairScope, PairRequest},
    service::Owner,
};
const TOKEN: &str = "item-fixture-token-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

struct Node {
    owner: Arc<Owner>,
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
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
            task,
        }
    }
    fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }
    fn pair(&self, key: &ItemSpaceKey, enabled: bool) -> PairRequest {
        PairRequest {
            pairing_id: "items".into(),
            scope: Some(PairScope {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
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
    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.owner.close().await.unwrap();
        assert_eq!(self.owner.stats.watches.load(Ordering::Relaxed), 0);
    }
}
fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}
fn create(temp: &str, kind: ItemContentKind, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        types: match kind {
            ItemContentKind::Metadata => vec![DIRECTORY_TYPE.into()],
            ItemContentKind::Text => vec!["weft:document".into()],
            ItemContentKind::Structured => vec!["weft:message".into()],
            ItemContentKind::File => vec!["weft:file".into()],
        },
        title: title.into(),
        properties: BTreeMap::new(),
        file: (kind == ItemContentKind::File).then(|| ItemFile {
            hash: blake3::hash(b"content").to_hex().to_string(),
            size: 7,
            media_type: "text/plain".into(),
        }),
    }
}
fn temp(id: &str) -> ItemRef {
    ItemRef::Temp(id.into())
}
fn link(id: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: Vec::new(),
        name: id.into(),
        order: ItemOrderTarget::End,
        temp_id: id.into(),
        parent,
        child,
        properties: BTreeMap::new(),
    }
}
fn command(space: &ItemSpaceKey, id: &str, mutations: Vec<ItemMutation>) -> ApplyItems {
    ApplyItems {
        space: space.clone(),
        command_id: id.into(),
        expected_version: None,
        mutations,
    }
}
fn listing(space: &ItemSpaceKey, id: Option<String>, after: &str, limit: u32) -> ListItems {
    ListItems {
        space: space.clone(),
        item_id: id,
        after: after.into(),
        limit,
    }
}
async fn converge(left: &Owner, right: &Owner, key: &ItemSpaceKey) -> ItemSpaceState {
    tokio::time::timeout(WAIT, async {
        loop {
            let a = left.item_state(key.clone()).await.unwrap();
            let b = right.item_state(key.clone()).await.unwrap();
            if a.applied_version == b.applied_version
                && a.item_count == b.item_count
                && a.edge_count == b.edge_count
                && a.pending == 0
                && b.pending == 0
            {
                return a;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("paired Item journals did not converge")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_commands_queries_relations_versions_and_dormant_watch_cleanup() {
    let node = Node::open("sqlite::memory:").await;
    let client = node.client();
    let key = key();
    let request = command(
        &key,
        "seed",
        vec![
            create("root", ItemContentKind::Metadata, "导入目录"),
            create("other", ItemContentKind::Metadata, "另一个父"),
            create("doc", ItemContentKind::Text, "笔记"),
            create("file", ItemContentKind::File, "example.txt"),
            link("rd", temp("root"), temp("doc")),
            link("rf", temp("root"), temp("file")),
            link("of", temp("other"), temp("file")),
        ],
    );
    let ack = client.item_apply(request.clone()).await.unwrap();
    assert!(ack.receipt.durable && ack.receipt.applied && !ack.receipt.duplicate);
    let retry = client.item_apply(request).await.unwrap();
    assert!(retry.receipt.duplicate);
    assert_eq!(retry.created_items, ack.created_items);
    let root = ack.created_items["root"].clone();
    let file = ack.created_items["file"].clone();
    let doc = ack.created_items["doc"].clone();
    let first = client
        .item_children(listing(&key, Some(root.clone()), "", 1))
        .await
        .unwrap();
    assert!(first.has_more);
    let second = client
        .item_children(listing(&key, Some(root.clone()), &first.through, 1))
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_ne!(
        first.entries[0].edge.as_ref().unwrap().id,
        second.entries[0].edge.as_ref().unwrap().id
    );
    assert_eq!(
        client
            .item_parents(listing(&key, Some(file.clone()), "", 128))
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    assert_eq!(
        client
            .item_get(GetItem {
                space: key.clone(),
                item_id: doc.clone()
            })
            .await
            .unwrap()
            .body_ref
            .as_deref(),
        Some(doc.as_str())
    );
    let mut changed = command(
        &key,
        "body",
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(doc.clone()),
            title: "updated title".into(),
        }],
    );
    changed.expected_version = Some(ack.state.applied_version.clone());
    let updated = client.item_apply(changed).await.unwrap();
    let body = ItemBodyKey {
        space: key.clone(),
        item_id: doc.clone(),
    };
    let body_result = client
        .item_body_edit(EditItemBody {
            key: body,
            command_id: "body".into(),
            expected_version: None,
            text: "updated body".into(),
        })
        .await
        .unwrap();
    assert_eq!(body_result.snapshot.text.as_deref(), Some("updated body"));
    let mut stale = command(
        &key,
        "stale",
        vec![ItemMutation::SetTitle {
            item: ItemRef::Id(doc),
            title: "lost update".into(),
        }],
    );
    stale.expected_version = Some(ack.state.applied_version);
    assert_eq!(
        client.item_apply(stale).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    let mut states = client.item_watch(key.clone());
    assert_eq!(states.next().await.unwrap().unwrap(), updated.state);
    let unlinked = client
        .item_apply(command(
            &key,
            "unlink",
            vec![ItemMutation::Unlink {
                edge_id: ack.created_edges["rf"].clone(),
            }],
        ))
        .await
        .unwrap();
    assert_eq!(unlinked.state.edge_count, 2);
    assert_eq!(
        client
            .item_children(listing(&key, Some(root), "", 128))
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    assert!(
        client
            .item_get(GetItem {
                space: key,
                item_id: file
            })
            .await
            .unwrap()
            .summary
            .alive
    );
    client.close().await;
    assert!(states.next().await.is_none());
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_property_null_and_removal_have_distinct_values_and_receipts() {
    let node = Node::open("sqlite::memory:").await;
    let client = node.client();
    let key = key();
    let created = client
        .item_apply(command(
            &key,
            "seed-null",
            vec![create("doc", ItemContentKind::Text, "null")],
        ))
        .await
        .unwrap();
    let id = created.created_items["doc"].clone();
    let get = GetItem {
        space: key.clone(),
        item_id: id.clone(),
    };
    let change = |value| ItemMutation::SetProperty {
        item: ItemRef::Id(id.clone()),
        key: "nullable".into(),
        value,
    };
    let set = command(
        &key,
        "set-null",
        vec![change(Some(serde_json::Value::Null))],
    );
    let ack = client.item_apply(set.clone()).await.unwrap();
    assert!(ack.receipt.durable && ack.receipt.applied);
    assert_eq!(
        client
            .item_get(get.clone())
            .await
            .unwrap()
            .properties
            .get("nullable"),
        Some(&serde_json::Value::Null)
    );
    assert!(client.item_apply(set).await.unwrap().receipt.duplicate);
    assert_eq!(
        client
            .item_apply(command(&key, "set-null", vec![change(None)]))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    let removed = client
        .item_apply(command(&key, "remove-null", vec![change(None)]))
        .await
        .unwrap();
    assert!(removed.receipt.durable && removed.receipt.applied);
    assert!(
        !client
            .item_get(get)
            .await
            .unwrap()
            .properties
            .contains_key("nullable")
    );
    client.close().await;
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_prediction_matches_sqlite_and_binds_the_whole_command() {
    let scope = key();
    let declaration = |command_id: &'static str, indexed| {
        let mut schema = schema::SchemaSet::new(command_id);
        schema.item_type("app:record").named_property(
            "tag".into(),
            ItemPropertyDefinition {
                name: "app:tag".into(),
                value_index: indexed,
                value_type: ItemSchemaValueType::String,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            },
        );
        schema
    };
    let schema = declaration("app:schema:v1", true);
    let expected = schema.created_items(scope.clone()).unwrap();
    for other in [
        schema.created_items(key()).unwrap(),
        declaration("app:schema:v2", true)
            .created_items(scope.clone())
            .unwrap(),
        declaration("app:schema:v1", false)
            .created_items(scope.clone())
            .unwrap(),
    ] {
        for name in ["schema-0", "tag"] {
            assert_ne!(expected[name], other[name]);
        }
    }

    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let result = client
        .item_apply(schema.command(scope.clone()).unwrap())
        .await
        .unwrap();
    assert_eq!(result.created_items, expected);
    for item_id in expected.into_values() {
        let item = client
            .item_get(GetItem {
                space: scope.clone(),
                item_id: item_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(item.summary.id, item_id);
    }
    client.close().await;
    owner.close().await.unwrap();
}

#[test]
fn schema_prediction_rejects_ordinary_commands_and_invalid_declarations() {
    let scope = key();
    let ordinary = command(
        &scope,
        "ordinary",
        vec![create("root", ItemContentKind::Metadata, "root")],
    );
    assert_eq!(ordinary.schema_items(), Err(ItemError::InvalidMutation));
    let mut conditional = schema::SchemaSet::directories()
        .command(scope.clone())
        .unwrap();
    conditional.expected_version = Some(vec![]);
    assert_eq!(conditional.schema_items(), Err(ItemError::InvalidMutation));

    let mut schema = schema::SchemaSet::new("app:schema");
    assert_eq!(
        schema.created_items(scope.clone()).unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    for i in 0..=MAX_ITEM_MUTATIONS / 2 {
        schema.item_type(&format!("app:type-{i}"));
    }
    assert_eq!(
        schema.created_items(scope).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_pairing_merges_offline_items_properties_and_edges_then_reopens() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("local.db").display());
    let remote = Node::open("sqlite::memory:").await;
    let local = Owner::open(&database).await.unwrap();
    let ui = Client::direct(local.clone());
    let key = key();
    let seed = ui
        .item_apply(command(
            &key,
            "seed",
            vec![
                create("root", ItemContentKind::Metadata, "root"),
                create("doc", ItemContentKind::Text, "shared"),
                link("edge", temp("root"), temp("doc")),
            ],
        ))
        .await
        .unwrap();
    let body = ItemBodyKey {
        space: key.clone(),
        item_id: seed.created_items["doc"].clone(),
    };
    ui.item_body_select(SelectItemBody {
        key: body.clone(),
        selected: true,
    })
    .await
    .unwrap();
    ui.item_pair(remote.pair(&key, true)).await.unwrap();
    converge(&local, &remote.owner, &key).await;
    body_text(&remote.owner, &body, "").await;
    ui.item_pair(remote.pair(&key, false)).await.unwrap();
    let document = seed.created_items["doc"].clone();
    let root = seed.created_items["root"].clone();
    ui.item_apply(command(
        &key,
        "offline-local",
        vec![
            ItemMutation::SetProperty {
                item: ItemRef::Id(document.clone()),
                key: "local".into(),
                value: Some(serde_json::json!(7)),
            },
            create("folder", ItemContentKind::Metadata, "offline folder"),
            link("parent", temp("folder"), ItemRef::Id(document.clone())),
        ],
    ))
    .await
    .unwrap();
    let remote_client = remote.client();
    remote_client
        .item_body_edit(EditItemBody {
            key: body.clone(),
            command_id: "offline-body".into(),
            expected_version: None,
            text: "remote edit".into(),
        })
        .await
        .unwrap();
    remote_client
        .item_apply(command(
            &key,
            "offline-remote",
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(document.clone()),
                    key: "remote".into(),
                    value: Some(serde_json::json!({"tag":"merged"})),
                },
                link("cycle", ItemRef::Id(document.clone()), ItemRef::Id(root)),
            ],
        ))
        .await
        .unwrap();
    ui.item_pair(remote.pair(&key, true)).await.unwrap();
    let state = converge(&local, &remote.owner, &key).await;
    assert_eq!((state.item_count, state.edge_count), (3, 3));
    let request = GetItem {
        space: key.clone(),
        item_id: document.clone(),
    };
    let result = ui.item_get(request.clone()).await.unwrap();
    body_text(&local, &body, "remote edit").await;
    assert_eq!(result.body_ref.as_deref(), Some(document.as_str()));
    assert_eq!(result.properties["local"], serde_json::json!(7));
    assert_eq!(
        result.properties["remote"],
        serde_json::json!({"tag":"merged"})
    );
    assert_eq!(
        remote_client.item_get(request.clone()).await.unwrap(),
        result
    );
    ui.close().await;
    local.close().await.unwrap();
    let reopened = Owner::open(&database).await.unwrap();
    remote_client
        .item_apply(command(
            &key,
            "after-reopen",
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(document),
                title: "after restart".into(),
            }],
        ))
        .await
        .unwrap();
    converge(&reopened, &remote.owner, &key).await;
    assert_eq!(
        reopened.item_get(request).await.unwrap().summary.title,
        "after restart"
    );
    remote_client.close().await;
    reopened.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn message_port_large_item_batch_keeps_stream_frames_bounded_and_closes() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (caller, mut requests) = Endpoint::new(None, 83).unwrap();
    let (server, mut responses) = Endpoint::new(Some(owner.clone()), 83).unwrap();
    let largest = Arc::new(AtomicUsize::new(0));
    let weak_server = Arc::downgrade(&server);
    let request_pump = tokio::spawn(async move {
        while let Some(bytes) = requests.recv().await {
            let Some(server) = weak_server.upgrade() else {
                break;
            };
            server.receive(bytes).unwrap();
        }
    });
    let weak_caller = Arc::downgrade(&caller);
    let maximum = largest.clone();
    let response_pump = tokio::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            maximum.fetch_max(bytes.len(), Ordering::Relaxed);
            let Some(caller) = weak_caller.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    });
    let client = Client::port(caller.clone());
    let key = key();
    let mut mutations = vec![create("root", ItemContentKind::Metadata, "root")];
    for i in 0..300 {
        let id = format!("f{i}");
        mutations.push(create(
            &id,
            ItemContentKind::Metadata,
            &format!("{i}{}", "长标题".repeat(50)),
        ));
        mutations.push(link(&format!("e{i}"), temp("root"), temp(&id)));
    }
    assert!(serde_json::to_vec(&mutations).unwrap().len() > 96 * 1024);
    let ack = client
        .item_apply(command(&key, "bulk", mutations))
        .await
        .unwrap();
    assert_eq!(ack.state.item_count, 301);
    let root = ack.created_items["root"].clone();
    let mut after = String::new();
    let mut ids = BTreeSet::new();
    loop {
        let page = client
            .item_children(listing(&key, Some(root.clone()), &after, 128))
            .await
            .unwrap();
        for entry in page.entries {
            assert!(ids.insert(entry.item.id));
        }
        after = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(ids.len(), 300);
    let mut states = client.item_watch(key);
    assert_eq!(states.next().await.unwrap().unwrap().item_count, 301);
    assert!(largest.load(Ordering::Relaxed) < 32 * 1024 + 512);
    assert!(client.close().await);
    assert!(states.next().await.is_none());
    assert_eq!(caller.stats.buffered.load(Ordering::Relaxed), 0);
    assert!(tokio::time::timeout(WAIT, caller.close()).await.unwrap());
    tokio::time::timeout(WAIT, request_pump)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, response_pump)
        .await
        .unwrap()
        .unwrap();
    owner.close().await.unwrap();
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an explicitly isolated PostgreSQL database"]
async fn postgres_item_pairing_notifies_a_second_owner_and_sqlite_converges() {
    let database = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated database URL");
    Owner::migrate(&database).await.unwrap();
    let remote = Node::open(&database).await;
    let reader = Owner::open(&database).await.unwrap();
    let local = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(local.clone());
    let key = key();
    let mut changes = reader.item_watch(key.clone());
    assert_eq!(changes.next().await.unwrap().unwrap().head, 0);
    let ack = client
        .item_apply(command(
            &key,
            "sqlite",
            vec![
                create("root", ItemContentKind::Metadata, "shared"),
                create("doc", ItemContentKind::Text, "PG"),
                link("edge", temp("root"), temp("doc")),
            ],
        ))
        .await
        .unwrap();
    client.item_pair(remote.pair(&key, true)).await.unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if changes.next().await.unwrap().unwrap().item_count == 2 {
                break;
            }
        }
    })
    .await
    .expect("PG committed notification did not reach the second Owner");
    converge(&local, &remote.owner, &key).await;
    let id = ack.created_items["doc"].clone();
    let body = ItemBodyKey {
        space: key.clone(),
        item_id: id,
    };
    client
        .item_body_select(SelectItemBody {
            key: body.clone(),
            selected: true,
        })
        .await
        .unwrap();
    body_text(&reader, &body, "").await;
    reader
        .item_body_edit(EditItemBody {
            key: body.clone(),
            command_id: "second-owner".into(),
            expected_version: None,
            text: "from another PG pool".into(),
        })
        .await
        .unwrap();
    body_text(&local, &body, "from another PG pool").await;
    drop(changes);
    client.close().await;
    local.close().await.unwrap();
    reader.close().await.unwrap();
    remote.close().await;
}

async fn body_text(owner: &Owner, key: &ItemBodyKey, expected: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            let body = owner.item_body_get(key.clone()).await.unwrap();
            if body.text.as_deref() == Some(expected) && body.state.pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("selected body did not converge");
}
