//! Cross-workspace isolation across one shared Owner for ItemService and RelayService.
#![cfg(not(target_arch = "wasm32"))]

use connectrpc::client::{ClientConfig, HttpClient};
use futures::StreamExt;
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode,
    client::Client,
    items::*,
    proto::weft::{items::v1 as pb, relay::v1 as relay_pb},
    relay::*,
    rpc::{self, Handler},
    server,
    service::Owner,
};

const WAIT: Duration = Duration::from_secs(10);

struct ServerNode {
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl ServerNode {
    async fn start(handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(server::serve_tcp_service(
            listener,
            rpc::service(handler),
            stop.clone(),
        ));
        Self { url, stop, task }
    }

    fn client(&self) -> Client {
        Client::http(&self.url).unwrap()
    }

    fn item_rpc(&self, headers: &[(&str, &str)]) -> pb::ItemServiceClient<HttpClient> {
        let mut config = ClientConfig::new(self.url.parse().unwrap())
            .with_default_max_message_size(MAX_ITEM_MESSAGE)
            .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2);
        for (name, value) in headers {
            config = config.with_default_header(*name, *value);
        }
        pb::ItemServiceClient::new(HttpClient::plaintext(), config)
    }

    fn relay_rpc(&self, headers: &[(&str, &str)]) -> relay_pb::RelayServiceClient<HttpClient> {
        let mut config = ClientConfig::new(self.url.parse().unwrap())
            .with_default_max_message_size(MAX_RELAY_MESSAGE_BYTES)
            .with_default_element_memory_limit(MAX_RELAY_MESSAGE_BYTES * 2);
        for (name, value) in headers {
            config = config.with_default_header(*name, *value);
        }
        relay_pb::RelayServiceClient::new(HttpClient::plaintext(), config)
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

struct SeededSpace {
    key: ItemSpaceKey,
    root_id: String,
    child_id: String,
    text_id: String,
    structured_id: String,
    file_id: String,
    edge_id: String,
    intent_command_id: String,
    intent: ItemCommandIntent,
    batch_id: String,
    doc_id: String,
    manifest: ItemManifest,
    chunk: ItemFragmentChunk,
    body_batch: ItemBodyBatch,
    relay_target: RelayTarget,
    relay_envelope: RelayEnvelope,
    relay_receipt: RelayReceipt,
}

fn space(app_id: &str, workspace_id: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: app_id.into(),
        workspace_id: workspace_id.into(),
    }
}

fn wire_space(key: &ItemSpaceKey) -> pb::ItemSpaceKey {
    pb::ItemSpaceKey {
        app_id: key.app_id.clone(),
        workspace_id: key.workspace_id.clone(),
        ..Default::default()
    }
}

fn wire_item_key(key: &ItemSpaceKey, id: &str) -> pb::ItemKey {
    pb::ItemKey {
        space: Some(wire_space(key)).into(),
        id: id.into(),
        ..Default::default()
    }
}

fn wire_body_key(key: &ItemSpaceKey, item_id: &str) -> pb::BodyKey {
    pb::BodyKey {
        space: Some(wire_space(key)).into(),
        item_id: item_id.into(),
        ..Default::default()
    }
}

fn props(value: serde_json::Value) -> ItemProperties {
    value
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn all_items_query() -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::default(),
        order: vec![],
    }
}

fn assert_denied<T: std::fmt::Debug>(result: Result<T, ConnectError>, label: &str) {
    let err = result.unwrap_err();
    assert_eq!(
        err.code,
        ErrorCode::PermissionDenied,
        "{label} should fail with PermissionDenied, got {err:?}"
    );
}

macro_rules! assert_stream_denied {
    ($result:expr, $label:expr) => {{
        match $result {
            Err(err) => assert_eq!(
                err.code,
                ErrorCode::PermissionDenied,
                "{} should fail with PermissionDenied, got {err:?}",
                $label
            ),
            Ok(mut stream) => match tokio::time::timeout(WAIT, stream.message()).await.unwrap() {
                Err(err) => assert_eq!(
                    err.code,
                    ErrorCode::PermissionDenied,
                    "{} stream should fail with PermissionDenied, got {err:?}",
                    $label
                ),
                Ok(Some(_)) => {
                    panic!(
                        "{} yielded a stream message instead of PermissionDenied",
                        $label
                    )
                }
                Ok(None) => panic!("{} ended cleanly instead of PermissionDenied", $label),
            },
        }
    }};
}

async fn seed_space(owner: &Arc<Owner>, key: ItemSpaceKey, label: &str) -> SeededSpace {
    let direct = Client::direct(owner.clone());
    let created = direct
        .item_apply(ApplyItems {
            space: key.clone(),
            command_id: format!("seed-{label}"),
            expected_version: None,
            mutations: vec![
                ItemMutation::Create {
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["fixture:folder".into()],
                    title: format!("Root {label}"),
                    properties: props(json!({"label": label})),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "child".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["fixture:note".into()],
                    title: format!("Child {label}"),
                    properties: props(json!({"label": label, "score": 42})),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "text".into(),
                    kind: ItemContentKind::Text,
                    types: vec!["fixture:doc".into()],
                    title: format!("Text {label}"),
                    properties: BTreeMap::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "structured".into(),
                    kind: ItemContentKind::Structured,
                    types: vec!["fixture:sheet".into()],
                    title: format!("Structured {label}"),
                    properties: BTreeMap::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec!["fixture:asset".into()],
                    title: format!("File {label}"),
                    properties: BTreeMap::new(),
                    file: Some(ItemFile {
                        hash: "a".repeat(64),
                        size: 16,
                        media_type: "application/octet-stream".into(),
                    }),
                },
                ItemMutation::Link {
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("child".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    properties: BTreeMap::new(),
                    order: ItemOrderTarget::End,
                    name: format!("child-{label}"),
                },
            ],
        })
        .await
        .unwrap();

    let root_id = created.created_items["root"].clone();
    let child_id = created.created_items["child"].clone();
    let text_id = created.created_items["text"].clone();
    let structured_id = created.created_items["structured"].clone();
    let file_id = created.created_items["file"].clone();
    let edge_id = created.created_edges["edge"].clone();

    let intent_command_id = format!("intent-{label}");
    let intent = ItemCommandIntent {
        operation: "fixture:touch".into(),
        content_digest: [7u8; 32],
    };
    direct
        .item_apply_intent(ApplyItemIntent {
            command: ApplyItems {
                space: key.clone(),
                command_id: intent_command_id.clone(),
                expected_version: None,
                mutations: vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(child_id.clone()),
                    title: format!("Child {label} v2"),
                }],
            },
            intent: intent.clone(),
            outcome: b"ok".to_vec(),
        })
        .await
        .unwrap();

    let text_key = ItemBodyKey {
        space: key.clone(),
        item_id: text_id.clone(),
    };
    direct
        .item_body_edit(EditItemBody {
            key: text_key.clone(),
            command_id: format!("body-edit-{label}"),
            expected_version: None,
            text: format!("body content {label}"),
        })
        .await
        .unwrap();
    direct
        .item_body_select(SelectItemBody {
            key: text_key.clone(),
            selected: true,
        })
        .await
        .unwrap();
    let body_page = direct
        .item_body_page(PageItemBody {
            key: text_key.clone(),
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();
    let body_batch = body_page.entries[0].clone();

    let structured_key = ItemBodyKey {
        space: key.clone(),
        item_id: structured_id.clone(),
    };
    direct
        .item_body_mutate(MutateItemBody {
            key: structured_key,
            command_id: format!("body-mutate-{label}"),
            expected_version: None,
            mutations: vec![ItemBodyMutation::MapSet {
                path: vec![],
                key: "owner".into(),
                value: ItemBodyValue::Text(label.into()),
            }],
        })
        .await
        .unwrap();

    let raw_page = direct
        .item_page(PageItems {
            space: key.clone(),
            epoch: None,
            after: 0,
            limit: 16,
        })
        .await
        .unwrap();
    let first_batch = raw_page.entries[0].clone();
    let batch_id = first_batch.batch_id;
    let manifest = first_batch.manifest;
    let doc_id = manifest.parts[0].doc_id.clone();
    let chunk = direct
        .item_fragment(GetItemFragment {
            space: key.clone(),
            batch_id: batch_id.clone(),
            doc_id: doc_id.clone(),
            offset: 0,
        })
        .await
        .unwrap()
        .unwrap();

    let relay_target = RelayTarget {
        app_id: key.app_id.clone(),
        workspace_id: key.workspace_id.clone(),
        node_id: format!("node-{label}"),
    };
    let relay_envelope = RelayEnvelope::new(
        relay_target.clone(),
        format!("relay-cmd-{label}"),
        b"ctx".to_vec(),
        format!("payload-{label}").into_bytes(),
    )
    .unwrap();
    let relay_receipt = direct.relay_submit(relay_envelope.clone()).await.unwrap();

    SeededSpace {
        key,
        root_id,
        child_id,
        text_id,
        structured_id,
        file_id,
        edge_id,
        intent_command_id,
        intent,
        batch_id,
        doc_id,
        manifest,
        chunk,
        body_batch,
        relay_target,
        relay_envelope,
        relay_receipt,
    }
}

async fn assert_item_graph_rpcs_denied(client: &Client, target: &SeededSpace, tag: &str) {
    assert_denied(
        client
            .item_apply(ApplyItems {
                space: target.key.clone(),
                command_id: format!("forged-write-{tag}"),
                expected_version: None,
                mutations: vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(target.child_id.clone()),
                    title: "Tampered".into(),
                }],
            })
            .await,
        &format!("apply({tag})"),
    );
    assert_denied(
        client
            .item_apply_intent(ApplyItemIntent {
                command: ApplyItems {
                    space: target.key.clone(),
                    command_id: format!("forged-intent-{tag}"),
                    expected_version: None,
                    mutations: vec![ItemMutation::SetTitle {
                        item: ItemRef::Id(target.child_id.clone()),
                        title: "Tampered Intent".into(),
                    }],
                },
                intent: target.intent.clone(),
                outcome: b"tampered".to_vec(),
            })
            .await,
        &format!("apply_intent({tag})"),
    );
    assert_denied(
        client
            .item_replay_intent(QueryItemIntent {
                space: target.key.clone(),
                command_id: target.intent_command_id.clone(),
                intent: target.intent.clone(),
            })
            .await,
        &format!("replay_intent({tag})"),
    );
    assert_denied(
        client
            .item_get(GetItem {
                space: target.key.clone(),
                item_id: target.child_id.clone(),
            })
            .await,
        &format!("get({tag})"),
    );
    assert_denied(
        client
            .item_snapshot(GetItem {
                space: target.key.clone(),
                item_id: target.child_id.clone(),
            })
            .await,
        &format!("snapshot({tag})"),
    );
    assert_denied(
        client
            .item_children(ListItems {
                space: target.key.clone(),
                item_id: Some(target.root_id.clone()),
                after: String::new(),
                limit: 16,
            })
            .await,
        &format!("children({tag})"),
    );
    assert_denied(
        client
            .item_parents(ListItems {
                space: target.key.clone(),
                item_id: Some(target.child_id.clone()),
                after: String::new(),
                limit: 16,
            })
            .await,
        &format!("parents({tag})"),
    );
    assert_denied(
        client
            .item_children_window(ChildrenWindow {
                space: target.key.clone(),
                anchor: ItemChildrenAnchor::Entry {
                    parent_id: target.root_id.clone(),
                    entry_id: target.edge_id.clone(),
                },
                limit: 16,
            })
            .await,
        &format!("children_window({tag})"),
    );
    assert_denied(
        client
            .item_query(QueryItems {
                space: target.key.clone(),
                query: all_items_query(),
                after: String::new(),
                limit: 16,
            })
            .await,
        &format!("query({tag})"),
    );
    assert_denied(
        client
            .item_query_page(QueryItemPage {
                space: target.key.clone(),
                request: ItemQueryPageRequest {
                    query: all_items_query(),
                    paths: vec![],
                    after: String::new(),
                    limit: 16,
                },
            })
            .await,
        &format!("query_page({tag})"),
    );
    assert_denied(
        client
            .item_schema_issues(PageItemSchemaIssues {
                space: target.key.clone(),
                after: String::new(),
                limit: 16,
            })
            .await,
        &format!("schema_issues({tag})"),
    );
}

async fn assert_item_selection_and_date_rpcs_denied(
    item_rpc: &pb::ItemServiceClient<HttpClient>,
    target: &SeededSpace,
    tag: &str,
) {
    let raw_space = Some(wire_space(&target.key));
    assert_denied(
        item_rpc
            .first_related(pb::FirstRelatedRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("first_related({tag})"),
    );
    assert_denied(
        item_rpc
            .source_children(pb::SourceChildrenRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("source_children({tag})"),
    );
    assert_denied(
        item_rpc
            .source_children_explain(pb::SourceChildrenExplainRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("source_children_explain({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_group_lookup(pb::SelectionGroupLookupRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_group_lookup({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_date_groups(pb::SelectionDateGroupsRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_date_groups({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_groups(pb::SelectionGroupsRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_groups({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_members(pb::SelectionMembersRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_members({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_count(pb::SelectionCountRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_count({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_assertions(pb::SelectionAssertionsRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_assertions({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_assertion_count(pb::SelectionAssertionCountRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_assertion_count({tag})"),
    );
    assert_denied(
        item_rpc
            .assertion_groups(pb::AssertionGroupsRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("assertion_groups({tag})"),
    );
    assert_denied(
        item_rpc
            .assertion_group_lookup(pb::AssertionGroupLookupRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("assertion_group_lookup({tag})"),
    );
    assert_denied(
        item_rpc
            .assertion_date_groups(pb::AssertionDateGroupsRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("assertion_date_groups({tag})"),
    );
    assert_denied(
        item_rpc
            .selection_explain(pb::SelectionExplainRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("selection_explain({tag})"),
    );
    assert_denied(
        item_rpc
            .properties(pb::PropertiesRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("properties({tag})"),
    );
    assert_denied(
        item_rpc
            .date_groups(pb::DateGroupsRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("date_groups({tag})"),
    );
    assert_denied(
        item_rpc
            .date_members(pb::DateMembersRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("date_members({tag})"),
    );
    assert_denied(
        item_rpc
            .date_count(pb::DateCountRequest {
                space: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("date_count({tag})"),
    );
    assert_denied(
        item_rpc
            .date_explain(pb::DateExplainRequest {
                space: raw_space.into(),
                ..Default::default()
            })
            .await,
        &format!("date_explain({tag})"),
    );
}

async fn assert_item_org_and_watch_rpcs_denied(
    client: &Client,
    item_rpc: &pb::ItemServiceClient<HttpClient>,
    ws_a: &SeededSpace,
    target: &SeededSpace,
    tag: &str,
) {
    let raw_space = Some(wire_space(&target.key));
    assert_denied(
        client.item_state(target.key.clone()).await,
        &format!("state({tag})"),
    );
    assert_denied(
        client
            .item_page(PageItems {
                space: target.key.clone(),
                epoch: None,
                after: 0,
                limit: 16,
            })
            .await,
        &format!("page({tag})"),
    );
    assert_denied(
        client
            .item_manifest(GetItemManifest {
                space: target.key.clone(),
                batch_id: target.batch_id.clone(),
            })
            .await,
        &format!("manifest({tag})"),
    );
    assert_denied(
        client
            .item_fragment(GetItemFragment {
                space: target.key.clone(),
                batch_id: target.batch_id.clone(),
                doc_id: target.doc_id.clone(),
                offset: 0,
            })
            .await,
        &format!("fragment({tag})"),
    );
    assert_denied(
        client
            .item_receive_manifest(ReceiveItemManifest {
                space: target.key.clone(),
                manifest: target.manifest.clone(),
            })
            .await,
        &format!("receive_manifest({tag})"),
    );
    assert_denied(
        item_rpc
            .receive_manifest(pb::ReceiveManifestRequest {
                space: Some(wire_space(&ws_a.key)).into(),
                manifest: Some(pb::OrganizationManifest {
                    space: raw_space.clone().into(),
                    batch_id: target.batch_id.clone(),
                    schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
                    ..Default::default()
                })
                .into(),
                schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
                ..Default::default()
            })
            .await,
        &format!("receive_manifest_nested({tag})"),
    );
    assert_denied(
        client
            .item_receive_fragment(ReceiveItemFragment {
                space: target.key.clone(),
                chunk: target.chunk.clone(),
            })
            .await,
        &format!("receive_fragment({tag})"),
    );
    assert_denied(
        client
            .item_pending(PendingItems {
                space: target.key.clone(),
                after: String::new(),
                limit: 16,
            })
            .await,
        &format!("pending({tag})"),
    );
    assert_denied(
        client
            .item_recover(RecoverItems {
                space: target.key.clone(),
                limit: 16,
            })
            .await,
        &format!("recover({tag})"),
    );
    assert_denied(
        client
            .item_changes(PageItems {
                space: target.key.clone(),
                epoch: None,
                after: 0,
                limit: 16,
            })
            .await,
        &format!("changes({tag})"),
    );
    assert_denied(
        client.item_rebuild(target.key.clone()).await,
        &format!("rebuild({tag})"),
    );
    assert_stream_denied!(
        item_rpc.watch(wire_space(&target.key)).await,
        format!("watch({tag})")
    );
    let mut client_watch = client.item_watch(target.key.clone());
    assert_denied(
        tokio::time::timeout(WAIT, client_watch.next())
            .await
            .unwrap()
            .unwrap(),
        &format!("client watch({tag})"),
    );
    assert_denied(
        item_rpc
            .pair(pb::PairRequest {
                pairing_id: "peer-1".into(),
                scope: raw_space.clone().into(),
                ..Default::default()
            })
            .await,
        &format!("pair({tag})"),
    );
    assert_stream_denied!(
        item_rpc
            .watch_peer(pb::PeerRequest {
                pairing_id: "peer-1".into(),
                scope: raw_space.into(),
                ..Default::default()
            })
            .await,
        format!("watch_peer({tag})")
    );
}

async fn assert_item_file_and_body_rpcs_denied(
    client: &Client,
    item_rpc: &pb::ItemServiceClient<HttpClient>,
    ws_a: &SeededSpace,
    target: &SeededSpace,
    tag: &str,
) {
    assert_denied(
        client
            .item_file_state(GetItem {
                space: target.key.clone(),
                item_id: target.file_id.clone(),
            })
            .await,
        &format!("file_state({tag})"),
    );
    assert_denied(
        client
            .item_select_file(SelectItemFile {
                key: GetItem {
                    space: target.key.clone(),
                    item_id: target.file_id.clone(),
                },
                source_pairing_id: None,
                selected: true,
            })
            .await,
        &format!("select_file({tag})"),
    );
    assert_stream_denied!(
        item_rpc
            .watch_file(wire_item_key(&target.key, &target.file_id))
            .await,
        format!("watch_file({tag})")
    );
    let mut client_watch_file = client.item_watch_file(GetItem {
        space: target.key.clone(),
        item_id: target.file_id.clone(),
    });
    assert_denied(
        tokio::time::timeout(WAIT, client_watch_file.next())
            .await
            .unwrap()
            .unwrap(),
        &format!("client watch_file({tag})"),
    );

    let target_text_key = ItemBodyKey {
        space: target.key.clone(),
        item_id: target.text_id.clone(),
    };
    assert_denied(
        client.item_body_state(target_text_key.clone()).await,
        &format!("body_state({tag})"),
    );
    assert_denied(
        client
            .item_body_states(ReadItemBodyStates {
                space: target.key.clone(),
                item_ids: vec![target.text_id.clone()],
            })
            .await,
        &format!("body_states({tag})"),
    );
    assert_denied(
        client
            .item_body_changes(PageItemBodyChanges {
                space: target.key.clone(),
                after: None,
                limit: 16,
            })
            .await,
        &format!("body_changes({tag})"),
    );
    assert_denied(
        client.item_body_get(target_text_key.clone()).await,
        &format!("body_get({tag})"),
    );
    assert_denied(
        client
            .item_body_edit(EditItemBody {
                key: target_text_key.clone(),
                command_id: format!("forged-body-edit-{tag}"),
                expected_version: None,
                text: "tampered body".into(),
            })
            .await,
        &format!("body_edit({tag})"),
    );
    assert_denied(
        client
            .item_body_mutate(MutateItemBody {
                key: ItemBodyKey {
                    space: target.key.clone(),
                    item_id: target.structured_id.clone(),
                },
                command_id: format!("forged-body-mutate-{tag}"),
                expected_version: None,
                mutations: vec![ItemBodyMutation::MapSet {
                    path: vec![],
                    key: "owner".into(),
                    value: ItemBodyValue::Text("tampered".into()),
                }],
            })
            .await,
        &format!("body_mutate({tag})"),
    );
    assert_denied(
        client
            .item_body_select(SelectItemBody {
                key: target_text_key.clone(),
                selected: false,
            })
            .await,
        &format!("body_select({tag})"),
    );
    assert_denied(
        client
            .item_body_import_many(ImportItemBody {
                key: target_text_key.clone(),
                entries: vec![ItemBodyImport {
                    key: target_text_key.clone(),
                    schema_version: target.body_batch.schema_version,
                    batch_id: target.body_batch.batch_id.clone(),
                    bytes: target.body_batch.bytes.clone(),
                }],
            })
            .await,
        &format!("body_import_many({tag})"),
    );
    assert_denied(
        item_rpc
            .body_import_many(pb::BodyImportRequest {
                key: Some(wire_body_key(&ws_a.key, &ws_a.text_id)).into(),
                entries: vec![pb::BodyImportEntry {
                    key: Some(wire_body_key(&target.key, &target.text_id)).into(),
                    schema_version: target.body_batch.schema_version,
                    batch_id: target.body_batch.batch_id.clone(),
                    update: target.body_batch.bytes.clone(),
                    ..Default::default()
                }],
                ..Default::default()
            })
            .await,
        &format!("body_import_many_nested({tag})"),
    );
    assert_denied(
        client
            .item_body_page(PageItemBody {
                key: target_text_key.clone(),
                after: 0,
                limit: 16,
            })
            .await,
        &format!("body_page({tag})"),
    );
    assert_denied(
        client
            .item_body_selected(ListItemBodies {
                space: target.key.clone(),
                after: String::new(),
                limit: 16,
            })
            .await,
        &format!("body_selected({tag})"),
    );
    assert_denied(
        client.item_body_rebuild(target_text_key.clone()).await,
        &format!("body_rebuild({tag})"),
    );
    assert_stream_denied!(
        item_rpc
            .body_watch(wire_body_key(&target.key, &target.text_id))
            .await,
        format!("body_watch({tag})")
    );
    let mut client_body_watch = client.item_body_watch(target_text_key);
    assert_denied(
        tokio::time::timeout(WAIT, client_body_watch.next())
            .await
            .unwrap()
            .unwrap(),
        &format!("client body_watch({tag})"),
    );
}

async fn assert_relay_rpcs_denied(
    client: &Client,
    relay_rpc: &relay_pb::RelayServiceClient<HttpClient>,
    target: &SeededSpace,
    tag: &str,
) {
    let safe_tag = tag.replace('/', "-");
    let forged_relay = RelayEnvelope::new(
        target.relay_target.clone(),
        format!("forged-relay-{safe_tag}"),
        b"forged".to_vec(),
        b"forged".to_vec(),
    )
    .unwrap();
    assert_denied(
        client.relay_submit(forged_relay).await,
        &format!("relay_submit({tag})"),
    );
    assert_denied(
        client
            .relay_query(target.relay_envelope.command.clone())
            .await,
        &format!("relay_query({tag})"),
    );
    assert_denied(
        client
            .relay_withdraw(target.relay_envelope.command.clone())
            .await,
        &format!("relay_withdraw({tag})"),
    );
    assert_denied(
        client
            .relay_pull(PullRelay {
                target: target.relay_target.clone(),
                after: 0,
                limit: 16,
            })
            .await,
        &format!("relay_pull({tag})"),
    );
    assert_denied(
        client
            .relay_acknowledge(AcknowledgeRelay {
                command: target.relay_envelope.command.clone(),
                revision: target.relay_receipt.revision,
            })
            .await,
        &format!("relay_acknowledge({tag})"),
    );
    assert_denied(
        relay_rpc
            .pull(relay_pb::PullRelay {
                target: Some(target.relay_target.clone().into()).into(),
                after: 0,
                limit: 16,
                ..Default::default()
            })
            .await,
        &format!("relay_pull_wire({tag})"),
    );
}

#[tokio::test]
async fn scoped_owner_blocks_all_cross_workspace_item_and_relay_rpcs() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let ws_a = seed_space(&owner, space("app-alpha", "ws-a"), "A").await;
    let ws_b = seed_space(&owner, space("app-alpha", "ws-b"), "B").await;
    let ws_c = seed_space(&owner, space("app-beta", "ws-a"), "C").await;

    let direct = Client::direct(owner.clone());
    let state_b_before = direct.item_state(ws_b.key.clone()).await.unwrap();
    let child_b_before = direct
        .item_get(GetItem {
            space: ws_b.key.clone(),
            item_id: ws_b.child_id.clone(),
        })
        .await
        .unwrap();
    let body_b_before = direct
        .item_body_get(ItemBodyKey {
            space: ws_b.key.clone(),
            item_id: ws_b.text_id.clone(),
        })
        .await
        .unwrap();
    let structured_b_before = direct
        .item_body_get(ItemBodyKey {
            space: ws_b.key.clone(),
            item_id: ws_b.structured_id.clone(),
        })
        .await
        .unwrap();
    let relay_b_before = direct
        .relay_query(ws_b.relay_envelope.command.clone())
        .await
        .unwrap();

    let server = ServerNode::start(Handler::for_workspace(
        owner.clone(),
        false,
        "app-alpha",
        "ws-a",
    ))
    .await;
    let client = server.client();
    let item_rpc = server.item_rpc(&[]);
    let relay_rpc = server.relay_rpc(&[]);

    // Authorized Workspace A reads, writes, watches, bodies, and relay all succeed.
    assert_eq!(
        client
            .item_get(GetItem {
                space: ws_a.key.clone(),
                item_id: ws_a.child_id.clone(),
            })
            .await
            .unwrap()
            .summary
            .title,
        "Child A v2"
    );
    assert_eq!(
        client.item_state(ws_a.key.clone()).await.unwrap().key,
        ws_a.key
    );
    assert_eq!(
        client
            .item_query(QueryItems {
                space: ws_a.key.clone(),
                query: all_items_query(),
                after: String::new(),
                limit: 16,
            })
            .await
            .unwrap()
            .entries
            .len(),
        5
    );
    let mut watch_a = client.item_watch(ws_a.key.clone());
    let initial_a = tokio::time::timeout(WAIT, watch_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(initial_a.key, ws_a.key);
    drop(watch_a);
    let mut body_watch_a = client.item_body_watch(ItemBodyKey {
        space: ws_a.key.clone(),
        item_id: ws_a.text_id.clone(),
    });
    let initial_body_a = tokio::time::timeout(WAIT, body_watch_a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(initial_body_a.text.as_deref(), Some("body content A"));
    drop(body_watch_a);
    client
        .item_apply(ApplyItems {
            space: ws_a.key.clone(),
            command_id: "allowed-write-a".into(),
            expected_version: None,
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(ws_a.child_id.clone()),
                title: "Child A v3".into(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        client
            .relay_query(ws_a.relay_envelope.command.clone())
            .await
            .unwrap(),
        ws_a.relay_receipt
    );

    // Every single ItemService and RelayService RPC targeting Workspace B (different workspace_id)
    // and Workspace C (same workspace_id, different app_id) MUST fail with PermissionDenied.
    for target in [&ws_b, &ws_c] {
        let tag = format!("{}/{}", target.key.app_id, target.key.workspace_id);
        Box::pin(assert_item_graph_rpcs_denied(&client, target, &tag)).await;
        Box::pin(assert_item_selection_and_date_rpcs_denied(
            &item_rpc, target, &tag,
        ))
        .await;
        Box::pin(assert_item_org_and_watch_rpcs_denied(
            &client, &item_rpc, &ws_a, target, &tag,
        ))
        .await;
        Box::pin(assert_item_file_and_body_rpcs_denied(
            &client, &item_rpc, &ws_a, target, &tag,
        ))
        .await;
        Box::pin(assert_relay_rpcs_denied(&client, &relay_rpc, target, &tag)).await;
    }

    // Verify Workspace B's persisted state, versions, bodies, and relay receipt are completely untouched.
    assert_eq!(
        direct.item_state(ws_b.key.clone()).await.unwrap(),
        state_b_before
    );
    assert_eq!(
        direct
            .item_get(GetItem {
                space: ws_b.key.clone(),
                item_id: ws_b.child_id.clone(),
            })
            .await
            .unwrap(),
        child_b_before
    );
    assert_eq!(
        direct
            .item_body_get(ItemBodyKey {
                space: ws_b.key.clone(),
                item_id: ws_b.text_id.clone(),
            })
            .await
            .unwrap(),
        body_b_before
    );
    assert_eq!(
        direct
            .item_body_get(ItemBodyKey {
                space: ws_b.key.clone(),
                item_id: ws_b.structured_id.clone(),
            })
            .await
            .unwrap(),
        structured_b_before
    );
    assert_eq!(
        direct
            .relay_query(ws_b.relay_envelope.command.clone())
            .await
            .unwrap(),
        relay_b_before
    );

    client.close().await;
    direct.close().await;
    server.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn local_scoped_owner_blocks_cross_workspace_local_ops_and_pair_proxy_headers() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let ws_a = seed_space(&owner, space("app-alpha", "ws-a"), "A").await;
    let ws_b = seed_space(&owner, space("app-alpha", "ws-b"), "B").await;

    let server = ServerNode::start(Handler::for_workspace(
        owner.clone(),
        true,
        "app-alpha",
        "ws-a",
    ))
    .await;
    let client = server.client();
    let item_rpc = server.item_rpc(&[]);

    // Local-only mutations succeed on Workspace A.
    let selected_a = client
        .item_body_select(SelectItemBody {
            key: ItemBodyKey {
                space: ws_a.key.clone(),
                item_id: ws_a.text_id.clone(),
            },
            selected: false,
        })
        .await
        .unwrap();
    assert!(!selected_a.selected);
    let rebuilt_a = client
        .item_body_rebuild(ItemBodyKey {
            space: ws_a.key.clone(),
            item_id: ws_a.text_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(rebuilt_a.text.as_deref(), Some("body content A"));
    let file_state_a = client
        .item_select_file(SelectItemFile {
            key: GetItem {
                space: ws_a.key.clone(),
                item_id: ws_a.file_id.clone(),
            },
            source_pairing_id: None,
            selected: false,
        })
        .await
        .unwrap();
    assert!(!file_state_a.selected);

    // Local-only RPCs targeting Workspace B fail with PermissionDenied (not NotFound/InvalidArgument).
    assert_denied(
        client
            .item_select_file(SelectItemFile {
                key: GetItem {
                    space: ws_b.key.clone(),
                    item_id: ws_b.file_id.clone(),
                },
                source_pairing_id: None,
                selected: true,
            })
            .await,
        "local select_file(B)",
    );
    assert_denied(
        client
            .item_body_select(SelectItemBody {
                key: ItemBodyKey {
                    space: ws_b.key.clone(),
                    item_id: ws_b.text_id.clone(),
                },
                selected: false,
            })
            .await,
        "local body_select(B)",
    );
    assert_denied(
        client
            .item_body_rebuild(ItemBodyKey {
                space: ws_b.key.clone(),
                item_id: ws_b.text_id.clone(),
            })
            .await,
        "local body_rebuild(B)",
    );
    assert_denied(
        item_rpc
            .pair(pb::PairRequest {
                pairing_id: "peer-b".into(),
                scope: Some(wire_space(&ws_b.key)).into(),
                ..Default::default()
            })
            .await,
        "local pair(B)",
    );
    assert_stream_denied!(
        item_rpc
            .watch_peer(pb::PeerRequest {
                pairing_id: "peer-b".into(),
                scope: Some(wire_space(&ws_b.key)).into(),
                ..Default::default()
            })
            .await,
        "local watch_peer(B)"
    );

    // Workspace A body with a cross-workspace `x-weft-pair` proxy header MUST fail with PermissionDenied.
    let cross_pair_rpc = server.item_rpc(&[("x-weft-pair", "app-alpha/ws-b/peer-b")]);
    assert_denied(
        cross_pair_rpc.state(wire_space(&ws_a.key)).await,
        "x-weft-pair targeting workspace B",
    );

    // Workspace B's body selection state was never altered.
    let direct = Client::direct(owner.clone());
    assert!(
        direct
            .item_body_state(ItemBodyKey {
                space: ws_b.key.clone(),
                item_id: ws_b.text_id.clone(),
            })
            .await
            .unwrap()
            .selected
    );

    client.close().await;
    direct.close().await;
    server.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn dynamic_authorizer_stacked_authorizers_empty_scope_and_scoped_client_fail_closed() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let ws_a = seed_space(&owner, space("app-alpha", "ws-a"), "A").await;
    let ws_b = seed_space(&owner, space("app-alpha", "ws-b"), "B").await;

    // 1. Dynamic header-driven authorizer on one shared Owner.
    let dynamic_handler = Handler::scoped_owner(
        owner.clone(),
        false,
        Arc::new(|ctx, key| {
            let header = ctx
                .header("x-test-workspace")
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| ConnectError::permission_denied("missing workspace grant"))?;
            if key.app_id == "app-alpha" && key.workspace_id == header {
                Ok(())
            } else {
                Err(ConnectError::permission_denied("workspace grant mismatch"))
            }
        }),
    );
    let dynamic = ServerNode::start(dynamic_handler).await;
    let rpc_a = dynamic.item_rpc(&[("x-test-workspace", "ws-a")]);
    let rpc_b = dynamic.item_rpc(&[("x-test-workspace", "ws-b")]);
    let rpc_none = dynamic.item_rpc(&[]);

    assert!(rpc_a.state(wire_space(&ws_a.key)).await.is_ok());
    assert_denied(
        rpc_a.state(wire_space(&ws_b.key)).await,
        "dynamic grant A -> B",
    );
    assert!(rpc_b.state(wire_space(&ws_b.key)).await.is_ok());
    assert_denied(
        rpc_b.state(wire_space(&ws_a.key)).await,
        "dynamic grant B -> A",
    );
    assert_denied(
        rpc_none.state(wire_space(&ws_a.key)).await,
        "dynamic missing grant -> A",
    );
    assert_denied(
        rpc_none.state(wire_space(&ws_b.key)).await,
        "dynamic missing grant -> B",
    );

    // 2. Stacked `with_space_authorizer` composes fail-closed: both checks must succeed.
    let stacked = ServerNode::start(
        Handler::for_workspace(owner.clone(), false, "app-alpha", "ws-a").with_space_authorizer(
            Arc::new(|ctx, _key| {
                if ctx.header("x-extra-ok").and_then(|v| v.to_str().ok()) == Some("yes") {
                    Ok(())
                } else {
                    Err(ConnectError::permission_denied("missing extra header"))
                }
            }),
        ),
    )
    .await;
    assert_denied(
        stacked.item_rpc(&[]).state(wire_space(&ws_a.key)).await,
        "stacked missing outer header",
    );
    assert!(
        stacked
            .item_rpc(&[("x-extra-ok", "yes")])
            .state(wire_space(&ws_a.key))
            .await
            .is_ok()
    );
    assert_denied(
        stacked
            .item_rpc(&[("x-extra-ok", "yes")])
            .state(wire_space(&ws_b.key))
            .await,
        "stacked outer passes but inner rejects B",
    );

    // 3. Empty configured scope in `for_workspace` fails closed even on empty input.
    let empty_cfg = ServerNode::start(Handler::for_workspace(
        owner.clone(),
        false,
        "app-alpha",
        "",
    ))
    .await;
    let empty_rpc = empty_cfg.item_rpc(&[]);
    assert_denied(
        empty_rpc.state(wire_space(&ws_a.key)).await,
        "empty config rejects A",
    );
    assert_denied(
        empty_rpc
            .state(pb::ItemSpaceKey {
                app_id: "app-alpha".into(),
                workspace_id: String::new(),
                ..Default::default()
            })
            .await,
        "empty config rejects matching empty workspace_id",
    );

    // 4. `Handler::Client` wrapped with `with_space_authorizer` also enforces isolation.
    let direct = Client::direct(owner.clone());
    let scoped_owner_handler = Handler::for_workspace(owner.clone(), false, "app-alpha", "ws-a");
    assert!(scoped_owner_handler.owner().is_some());
    let scoped_client_handler =
        Handler::Client(direct.clone()).with_space_authorizer(Arc::new(|_ctx, key| {
            if key.app_id == "app-alpha" && key.workspace_id == "ws-a" {
                Ok(())
            } else {
                Err(ConnectError::permission_denied("client proxy denied"))
            }
        }));
    assert!(scoped_client_handler.owner().is_none());
    let scoped_client = ServerNode::start(scoped_client_handler).await;
    assert!(
        scoped_client
            .item_rpc(&[])
            .state(wire_space(&ws_a.key))
            .await
            .is_ok()
    );
    assert_denied(
        scoped_client
            .item_rpc(&[])
            .state(wire_space(&ws_b.key))
            .await,
        "scoped client proxy rejects B",
    );

    // 5. Connect JSON codec also enforces space authorization and fails closed on missing fields.
    let json_rpc = pb::ItemServiceClient::new(
        HttpClient::plaintext(),
        ClientConfig::new(scoped_client.url.parse().unwrap())
            .json()
            .with_default_max_message_size(MAX_ITEM_MESSAGE)
            .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2),
    );
    assert!(json_rpc.state(wire_space(&ws_a.key)).await.is_ok());
    assert_denied(
        json_rpc.state(wire_space(&ws_b.key)).await,
        "json codec state(B)",
    );
    assert_denied(
        json_rpc.get(wire_item_key(&ws_b.key, &ws_b.child_id)).await,
        "json codec get(B)",
    );
    assert_eq!(
        json_rpc
            .get(pb::ItemKey {
                space: None.into(),
                id: ws_b.child_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        scoped_client
            .relay_rpc(&[])
            .pull(relay_pb::PullRelay {
                target: None.into(),
                after: 0,
                limit: 16,
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    direct.close().await;
    scoped_client.close().await;
    empty_cfg.close().await;
    stacked.close().await;
    dynamic.close().await;
    owner.close().await.unwrap();
}
