//! One real Owner serves combined Current/Retained reads over Direct and Connect.
#![cfg(not(target_arch = "wasm32"))]

use connectrpc::client::{ClientConfig, HttpClient};
use serde_json::json;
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

const TOKEN: &str = "query-page-fixture-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);
const WORK: &str = "fixture:work";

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

    async fn page(&self, request: &QueryItemPage) -> ItemQueryPage {
        let page = self.direct.item_query_page(request.clone()).await.unwrap();
        assert_eq!(
            self.http.item_query_page(request.clone()).await.unwrap(),
            page
        );
        let json_client = pb::ItemServiceClient::new(HttpClient::plaintext(), self.config(true));
        let received: ItemQueryPage = json_client
            .query_page(wire(request))
            .await
            .unwrap()
            .into_owned()
            .try_into()
            .unwrap();
        assert_eq!(received, page);
        page
    }

    async fn reject_scope(&self, request: &QueryItemPage) {
        for client in [&self.direct, &self.http] {
            assert_eq!(
                client
                    .item_query_page(request.clone())
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::InvalidArgument
            );
        }
        // Raw generated clients also exercise server admission in both codecs.
        for json_codec in [false, true] {
            let client =
                pb::ItemServiceClient::new(HttpClient::plaintext(), self.config(json_codec));
            assert_eq!(
                client.query_page(wire(request)).await.unwrap_err().code,
                ErrorCode::InvalidArgument
            );
        }
    }

    async fn close(self) {
        for client in [&self.http, &self.direct] {
            tokio::time::timeout(WAIT, client.close()).await.unwrap();
        }
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, self.owner.close())
            .await
            .unwrap()
            .unwrap();
    }
}

fn wire(request: &QueryItemPage) -> pb::QueryPageRequest {
    pb::QueryPageRequest {
        space: Some(pb::ItemSpaceKey {
            app_id: request.space.app_id.clone(),
            workspace_id: request.space.workspace_id.clone(),
            ..Default::default()
        })
        .into(),
        request_json: serde_json::to_vec(&request.request).unwrap(),
        point_json: serde_json::to_vec(&request.point).unwrap(),
        ..Default::default()
    }
}

fn create(name: &str, type_id: &str, rating: u32) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![type_id.into()],
        title: name.into(),
        properties: serde_json::from_value(json!({
            "nested": {"rating": rating, "large": u64::MAX},
            "unselected": "must not appear in selected properties"
        }))
        .unwrap(),
        file: None,
    }
}

fn apply(space: &ItemSpaceKey, command: &str, mutations: Vec<ItemMutation>) -> ApplyItems {
    ApplyItems {
        space: space.clone(),
        command_id: command.into(),
        expected_version: None,
        mutations,
    }
}

#[tokio::test]
async fn combined_page_properties_total_and_version_match_direct_and_connect() {
    let node = Node::open().await;
    let space = ItemSpaceKey {
        app_id: "query-page-core".into(),
        workspace_id: "contract".into(),
    };
    let made = node
        .direct
        .item_apply(apply(
            &space,
            "seed",
            vec![
                create("a", WORK, 60),
                create("b", WORK, 80),
                create("excluded", "fixture:other", 100),
            ],
        ))
        .await
        .unwrap();
    let first_id = made.created_items["a"].clone();
    let request = QueryItemPage {
        space: space.clone(),
        point: ItemReadPoint::Current,
        request: ItemQueryPageRequest {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
            },
            after: String::new(),
            limit: 1,
            paths: vec![
                vec!["nested".into(), "rating".into()],
                vec!["nested".into(), "large".into()],
                vec!["missing".into()],
            ],
        },
    };
    let first = node.page(&request).await;
    assert_eq!(first.version, ItemReadVersion::from(&made.state));
    assert_eq!(first.total, 2);
    assert_eq!(first.page.entries.len(), 1);
    assert_eq!(first.page.entries[0].item.id, first_id);
    assert!(first.page.has_more);
    assert_eq!(first.properties.len(), 1);
    assert_eq!(
        first.properties[0].owner,
        ItemPropertyOwner::Item {
            id: first_id.clone()
        }
    );
    assert_eq!(
        first.properties[0].values,
        vec![
            ItemPropertyReadValue {
                path: request.request.paths[0].clone(),
                value: Some(json!(60))
            },
            ItemPropertyReadValue {
                path: request.request.paths[1].clone(),
                value: Some(json!(u64::MAX))
            },
            ItemPropertyReadValue {
                path: request.request.paths[2].clone(),
                value: None
            },
        ]
    );

    let mut next = request.clone();
    next.request.after = first.page.through.clone();
    let second = node.page(&next).await;
    assert_eq!(second.page.entries[0].item.id, made.created_items["b"]);
    assert_eq!(second.total, 2);
    assert_eq!(second.version, first.version);
    assert!(!second.page.has_more);
    next.request.after = second.page.through;
    let empty = node.page(&next).await;
    assert!(empty.page.entries.is_empty());
    assert!(empty.properties.is_empty());
    assert_eq!(empty.total, 2);
    assert_eq!(empty.version, first.version);

    // Retainers are acquired locally; the query protocol only transports the read point.
    let retain_space = space.clone();
    let retained = node
        .owner
        .storage(move |store| {
            Box::pin(async move {
                Ok(store
                    .item_retain_current(&retain_space, "query-page-reader")
                    .await
                    .unwrap())
            })
        })
        .await
        .unwrap();
    let mut retained_request = request.clone();
    retained_request.point = ItemReadPoint::Retained(retained.clone());
    let retained_page = node.page(&retained_request).await;
    assert_eq!(retained_page.page.entries, first.page.entries);
    assert_eq!(retained_page.properties, first.properties);
    assert_eq!(retained_page.total, first.total);
    assert_eq!(retained_page.version, first.version);
    let changed = node
        .direct
        .item_apply(apply(
            &space,
            "change-current",
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(first_id.clone()),
                    key: "nested".into(),
                    value: Some(json!({"rating": 95, "large": u64::MAX})),
                },
                create("c", WORK, 70),
            ],
        ))
        .await
        .unwrap();
    let current = node.page(&request).await;
    assert_eq!(current.total, 3);
    assert_eq!(current.version, ItemReadVersion::from(&changed.state));
    assert_ne!(current.version, retained_page.version);
    assert_eq!(current.properties[0].values[0].value, Some(json!(95)));
    assert_eq!(node.page(&retained_request).await, retained_page);

    let mut scoped = request.clone();
    scoped.request.query.scope = ItemQueryScope::Reachable {
        root: first_id.clone(),
        relation: DIRECTORY_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: true,
    };
    let reachable = node.page(&scoped).await;
    assert_eq!(reachable.total, 1);
    assert_eq!(reachable.page.entries[0].item.id, first_id);
    for scope in [
        ItemQueryScope::Roots {
            relation: DIRECTORY_RELATION.into(),
        },
        ItemQueryScope::Children {
            parent: first_id.clone(),
            relation: DIRECTORY_RELATION.into(),
        },
        ItemQueryScope::Parents {
            child: first_id,
            relation: DIRECTORY_RELATION.into(),
        },
    ] {
        scoped.request.query.scope = scope;
        node.reject_scope(&scoped).await;
    }
    node.owner
        .storage(move |store| {
            Box::pin(async move {
                store.item_release_retained(&retained).await.unwrap();
                Ok(())
            })
        })
        .await
        .unwrap();
    node.close().await;
}
