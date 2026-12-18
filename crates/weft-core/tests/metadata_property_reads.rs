//! Real Owner calls through Direct, protobuf Connect and JSON Connect.
#![cfg(not(target_arch = "wasm32"))]

use connectrpc::client::{ClientConfig, HttpClient};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};

const TOKEN: &str = "property-read-fixture-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

struct Node {
    owner: Arc<Owner>,
    direct: Client,
    http: Client,
    url: String,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Node {
    async fn open() -> Self {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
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
            direct: Client::direct(owner.clone()),
            http: Client::authenticated_loopback(&url, TOKEN).unwrap(),
            owner,
            url,
            stop,
            task,
        }
    }

    fn config(&self, json: bool) -> ClientConfig {
        let config = ClientConfig::new(self.url.parse().unwrap())
            .with_default_max_message_size(MAX_ITEM_MESSAGE)
            .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2)
            .with_default_header("authorization", format!("Bearer {TOKEN}"));
        if json { config.json() } else { config }
    }

    async fn page(&self, request: &ReadItemProperties) -> ItemPropertiesPage {
        let page = self.owner.item_properties(request.clone()).await.unwrap();
        assert_eq!(
            self.direct.item_properties(request.clone()).await.unwrap(),
            page
        );
        assert_eq!(
            self.http.item_properties(request.clone()).await.unwrap(),
            page
        );
        let json_client = pb::ItemServiceClient::new(HttpClient::plaintext(), self.config(true));
        let received: ItemPropertiesPage = json_client
            .properties(wire(request))
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(received, page);
        page
    }

    async fn failure(&self, request: &ReadItemProperties, code: ErrorCode) {
        assert_eq!(
            self.owner
                .item_properties(request.clone())
                .await
                .unwrap_err()
                .code,
            code
        );
        for client in [&self.direct, &self.http] {
            assert_eq!(
                client
                    .item_properties(request.clone())
                    .await
                    .unwrap_err()
                    .code,
                code
            );
        }
        let json_client = pb::ItemServiceClient::new(HttpClient::plaintext(), self.config(true));
        assert_eq!(
            json_client
                .properties(wire(request))
                .await
                .unwrap_err()
                .code,
            code
        );
    }

    async fn close(self, request: ReadItemProperties) {
        for client in [&self.http, &self.direct] {
            tokio::time::timeout(WAIT, client.close()).await.unwrap();
        }
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, self.owner.clone().close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            self.owner.item_properties(request).await.unwrap_err().code,
            ErrorCode::FailedPrecondition
        );
    }
}

fn wire(request: &ReadItemProperties) -> pb::PropertiesRequest {
    pb::PropertiesRequest {
        space: Some(pb::ItemSpaceKey {
            app_id: request.space.app_id.clone(),
            workspace_id: request.space.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        request_json: serde_json::to_vec(&request.request).unwrap(),
        ..Default::default()
    }
}

fn create(name: &str, values: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: name.into(),
        properties: serde_json::from_value(values).unwrap(),
        file: None,
    }
}

fn apply(space: &ItemSpaceKey, id: &str, mutations: Vec<ItemMutation>) -> ApplyItems {
    ApplyItems {
        space: space.clone(),
        command_id: id.into(),
        expected_version: None,
        mutations,
    }
}

async fn seed(node: &Node) -> (ReadItemProperties, String, String) {
    let space = ItemSpaceKey {
        app_id: "property-read-core".into(),
        workspace_id: "contract".into(),
    };
    let made = node
        .direct
        .item_apply(apply(
            &space,
            "seed",
            vec![
                create("parent", json!({})),
                create(
                    "item",
                    json!({"nested": {"null": null, "list": [1, "x", {"y": u64::MAX}]}}),
                ),
                ItemMutation::Link {
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("parent".into()),
                    child: ItemRef::Temp("item".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    name: "item".into(),
                    order: ItemOrderTarget::End,
                    properties: serde_json::from_value(
                        json!({"nested": {"null": null, "list": [2]}}),
                    )
                    .unwrap(),
                },
            ],
        ))
        .await
        .unwrap();
    let item = made.created_items["item"].clone();
    let parent = made.created_items["parent"].clone();
    let edge = made.created_edges["edge"].clone();
    let edited = node
        .direct
        .item_apply(apply(
            &space,
            "text-and-raw",
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(item.clone()),
                mutations: vec![
                    ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "text".into(),
                        value: ItemPropertyValue::Text("hello text".into()),
                    },
                    ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "raw".into(),
                        value: ItemPropertyValue::Atomic(json!([null, {"n": u64::MAX}])),
                    },
                ],
            }],
        ))
        .await
        .unwrap();
    (
        ReadItemProperties {
            space,
            request: ItemPropertyReadRequest {
                owners: vec![
                    ItemPropertyOwner::Item { id: item.clone() },
                    ItemPropertyOwner::Edge { id: edge },
                ],
                paths: vec![
                    vec!["nested".into()],
                    vec!["nested".into(), "null".into()],
                    vec!["missing".into()],
                    vec!["text".into()],
                    vec!["raw".into()],
                ],
                expected: (&edited.state).into(),
            },
        },
        item,
        parent,
    )
}

#[tokio::test]
async fn properties_real_owner_direct_protobuf_json_and_close() {
    let node = Node::open().await;
    let (mut request, item, parent) = seed(&node).await;
    let page = node.page(&request).await;
    assert_eq!(page.version, request.request.expected);
    assert_eq!(page.entries[0].values[1].value, Some(Value::Null));
    assert_eq!(page.entries[0].values[2].value, None);
    assert_eq!(page.entries[0].values[3].value, Some(json!("hello text")));
    assert_eq!(
        page.entries[0].values[4].value,
        Some(json!([null, {"n": u64::MAX}]))
    );
    assert_eq!(
        page.entries[1].values[0].value,
        Some(json!({"null": null, "list": [2]}))
    );

    // Select a real SQL member page, then change its source before hydration.
    let selected = node
        .direct
        .item_children(ListItems {
            space: request.space.clone(),
            item_id: Some(parent.clone()),
            after: String::new(),
            limit: 128,
        })
        .await
        .unwrap();
    assert_eq!(selected.entries[0].item.id, item);
    let changed = node
        .direct
        .item_apply(apply(
            &request.space,
            "change-after-page",
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(item.clone()),
                key: "new".into(),
                value: Some(json!(true)),
            }],
        ))
        .await
        .unwrap();
    node.failure(&request, ErrorCode::Aborted).await;
    request.request.expected = (&changed.state).into();
    assert_eq!(node.page(&request).await.version, request.request.expected);
    let mut missing = request.clone();
    missing.request.owners.push(ItemPropertyOwner::Item {
        id: uuid::Uuid::now_v7().to_string(),
    });
    node.failure(&missing, ErrorCode::NotFound).await;

    // A visible Edge becomes unavailable when either canonical endpoint dies.
    let deleted = node
        .direct
        .item_apply(apply(
            &request.space,
            "delete-parent",
            vec![ItemMutation::Delete {
                item: ItemRef::Id(parent),
            }],
        ))
        .await
        .unwrap();
    node.failure(&request, ErrorCode::Aborted).await;
    request.request.expected = (&deleted.state).into();
    node.failure(&request, ErrorCode::NotFound).await;
    node.close(request).await;
}

#[tokio::test]
async fn strict_wire_input_and_raw_bounds_match_both_codecs() {
    let node = Node::open().await;
    let (request, _, _) = seed(&node).await;
    for json_codec in [false, true] {
        let client = pb::ItemServiceClient::new(HttpClient::plaintext(), node.config(json_codec));
        for pointer in ["", "/owners/0", "/expected"] {
            let mut value = serde_json::to_value(&request.request).unwrap();
            value
                .pointer_mut(pointer)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert("unexpected".into(), json!(true));
            let mut invalid = wire(&request);
            invalid.request_json = serde_json::to_vec(&value).unwrap();
            assert_eq!(
                client.properties(invalid).await.unwrap_err().code,
                ErrorCode::InvalidArgument
            );
        }
    }
    let mut excessive = request.clone();
    excessive.request.owners = vec![request.request.owners[0].clone(); 129];
    node.failure(&excessive, ErrorCode::InvalidArgument).await;
    excessive = request.clone();
    excessive.request.paths = vec![vec!["missing".into()]; 33];
    node.failure(&excessive, ErrorCode::InvalidArgument).await;
    excessive = request.clone();
    excessive.request.paths = vec![vec!["missing".into(); 33]];
    node.failure(&excessive, ErrorCode::InvalidArgument).await;
    node.close(request).await;
}

#[tokio::test]
async fn response_budget_includes_repetitions_and_fits_json_transport() {
    let node = Node::open().await;
    let (mut request, item, _) = seed(&node).await;
    // Quotes double inside JSON. A string envelope would escape them again;
    // the bytes envelope keeps the same admitted page usable in both codecs.
    let padded = node
        .direct
        .item_apply(apply(
            &request.space,
            "padding",
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(item.clone()),
                key: "padding".into(),
                value: Some(json!("\"".repeat(6 * 1024))),
            }],
        ))
        .await
        .unwrap();
    request.request.expected = (&padded.state).into();
    request.request.owners = vec![ItemPropertyOwner::Item { id: item }; 10];
    request.request.paths = vec![vec!["padding".into()]; 32];
    let page = node.page(&request).await;
    let size = serde_json::to_vec(&page).unwrap().len();
    assert!(size > 3 * 1024 * 1024 && size <= MAX_ITEM_PROPERTY_READ_BYTES);
    request
        .request
        .owners
        .push(request.request.owners[0].clone());
    node.failure(&request, ErrorCode::ResourceExhausted).await;
    node.close(request).await;
}
