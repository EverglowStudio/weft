//! Direct and authenticated typed HTTP windows share storage semantics and owned shutdown.
#![cfg(not(target_arch = "wasm32"))]

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};

const TOKEN: &str = "children-window-fixture-0123456789abcdef";
const WAIT: Duration = Duration::from_secs(20);

struct Node {
    owner: Arc<Owner>,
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
            owner,
            url,
            stop,
            task,
        }
    }

    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("HTTP listener must drain")
            .unwrap()
            .unwrap();
        close_owner(&self.owner).await;
    }
}

async fn close_owner(owner: &Owner) {
    tokio::time::timeout(WAIT, owner.close())
        .await
        .expect("Owner must drain")
        .unwrap();
    assert!(owner.stats.closed.load(Ordering::Relaxed));
    assert_eq!(owner.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
}

async fn close_client(client: &Client, acknowledged: bool) {
    assert_eq!(
        tokio::time::timeout(WAIT, client.close())
            .await
            .expect("Client must drain"),
        acknowledged
    );
    assert!(client.stats.closed.load(Ordering::Relaxed));
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
}

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "window".into(),
        workspace_id: "core-contract".into(),
    }
}

fn list(parent: Option<String>, after: String, limit: u32) -> ListItems {
    ListItems {
        space: space(),
        item_id: parent,
        after,
        limit,
    }
}

fn window(seeded: &ItemMutationResult, entry: &str) -> ChildrenWindow {
    ChildrenWindow {
        space: space(),
        anchor: ItemChildrenAnchor::Entry {
            parent_id: seeded.created_items["p"].clone(),
            entry_id: seeded.created_edges[entry].clone(),
        },
        limit: 1,
    }
}

async fn seed(owner: &Owner) -> ItemMutationResult {
    let mut mutations = vec![
        ItemMutation::Create {
            temp_id: "p".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "parent".into(),
            properties: Default::default(),
            file: None,
        },
        ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::File,
            types: vec!["weft:file".into()],
            title: "original".into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash: "a".repeat(64),
                size: 4096,
                media_type: "image/png".into(),
            }),
        },
    ];
    for name in ["first", "parallel"] {
        mutations.push(ItemMutation::Link {
            relation: DIRECTORY_RELATION.into(),
            types: Vec::new(),
            temp_id: name.into(),
            parent: ItemRef::Temp("p".into()),
            child: ItemRef::Temp("a".into()),
            name: "same name".into(),
            properties: [("origin".into(), serde_json::json!(name))].into(),
            order: ItemOrderTarget::End,
        });
    }
    owner
        .item_apply(ApplyItems {
            space: space(),
            command_id: "seed".into(),
            expected_version: None,
            mutations,
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn direct_owner_client_windows_are_reads_and_preserve_borrowed_lifetimes() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let seeded = seed(&owner).await;
    // The state read is an actor barrier after the seed's write notification.
    let before = owner.item_state(space()).await.unwrap();
    let mut changes = owner.changes();
    let _ = changes.borrow_and_update();
    let request = window(&seeded, "first");
    let page = client.item_children_window(request.clone()).await.unwrap();
    assert_eq!(
        page,
        owner.item_children_window(request.clone()).await.unwrap()
    );
    assert_eq!(
        page,
        client
            .item_children(list(
                Some(seeded.created_items["p"].clone()),
                String::new(),
                1
            ))
            .await
            .unwrap()
    );
    assert!(page.has_more);
    let tail = client
        .item_children(list(
            Some(seeded.created_items["p"].clone()),
            page.through,
            64,
        ))
        .await
        .unwrap();
    assert_eq!(
        tail,
        client
            .item_children_window(window(&seeded, "parallel"))
            .await
            .unwrap()
    );
    assert_eq!(owner.item_state(space()).await.unwrap(), before);
    assert!(
        !changes.has_changed().unwrap(),
        "window reads must not publish writes"
    );

    close_client(&client, true).await;
    assert_eq!(
        client
            .item_children_window(request.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(
        owner.item_children_window(request.clone()).await.is_ok(),
        "closing a borrowed Client does not close its Owner"
    );
    close_owner(&owner).await;
    assert_eq!(
        owner.item_children_window(request).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_http_window_returns_current_exact_entry_and_root_metadata() {
    let node = Node::open().await;
    let client = Client::authenticated_loopback(&node.url, TOKEN).unwrap();
    let seeded = seed(&node.owner).await;
    let request = window(&seeded, "parallel");
    let before = client.item_children_window(request.clone()).await.unwrap();
    assert_eq!(
        before,
        node.owner
            .item_children_window(request.clone())
            .await
            .unwrap()
    );
    assert_eq!(
        before.entries[0].edge.as_ref().unwrap().id,
        seeded.created_edges["parallel"]
    );
    assert!(!before.has_more);
    let root = ChildrenWindow {
        space: space(),
        anchor: ItemChildrenAnchor::Root {
            item_id: seeded.created_items["p"].clone(),
        },
        limit: 64,
    };
    assert_eq!(
        client.item_children_window(root.clone()).await.unwrap(),
        client
            .item_children(list(None, String::new(), 64))
            .await
            .unwrap()
    );

    let fresh_file = ItemFile {
        hash: "b".repeat(64),
        size: 8193,
        media_type: "image/webp".into(),
    };
    node.owner
        .item_apply(ApplyItems {
            space: space(),
            command_id: "fresh".into(),
            expected_version: None,
            mutations: vec![
                ItemMutation::ReorderEdge {
                    edge_id: seeded.created_edges["parallel"].clone(),
                    order: ItemOrderTarget::Start,
                },
                ItemMutation::SetEdgeName {
                    edge_id: seeded.created_edges["parallel"].clone(),
                    name: "new name".into(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(seeded.created_items["a"].clone()),
                    title: "current title".into(),
                },
                ItemMutation::SetFile {
                    item: ItemRef::Id(seeded.created_items["a"].clone()),
                    file: fresh_file.clone(),
                },
            ],
        })
        .await
        .unwrap();
    let fresh = client.item_children_window(request.clone()).await.unwrap();
    assert_eq!(
        fresh,
        node.owner
            .item_children_window(request.clone())
            .await
            .unwrap()
    );
    assert_eq!(
        fresh.entries[0].item,
        ItemSummary {
            id: seeded.created_items["a"].clone(),
            kind: ItemContentKind::File,
            types: vec!["weft:file".into()],
            title: "current title".into(),
            file: Some(fresh_file),
            alive: true
        }
    );
    let edge = fresh.entries[0].edge.as_ref().unwrap();
    let old_edge = before.entries[0].edge.as_ref().unwrap();
    assert_eq!(edge.id, old_edge.id);
    assert_eq!(edge.parent, seeded.created_items["p"]);
    assert_eq!(edge.child, seeded.created_items["a"]);
    assert_eq!(edge.name, "new name");
    assert_eq!(edge.properties, old_edge.properties);
    assert_ne!(edge.position, old_edge.position);
    assert!(edge.alive && edge.visible && fresh.has_more);
    let tail = client
        .item_children(list(Some(edge.parent.clone()), fresh.through.clone(), 64))
        .await
        .unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(
        tail.entries[0].edge.as_ref().unwrap().id,
        seeded.created_edges["first"]
    );
    assert!(!tail.has_more);

    node.owner
        .item_apply(ApplyItems {
            space: space(),
            command_id: "unlink".into(),
            expected_version: None,
            mutations: vec![ItemMutation::Unlink {
                edge_id: seeded.created_edges["parallel"].clone(),
            }],
        })
        .await
        .unwrap();
    assert_eq!(
        client
            .item_children_window(request.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        client
            .item_children_window(window(&seeded, "first"))
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    // HTTP close drains local calls; it has no remote cleanup acknowledgment.
    close_client(&client, false).await;
    assert_eq!(
        client.item_children_window(root).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_missing_fields_invalid_inputs_and_storage_failures_keep_typed_codes() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let node = Node::open().await;
    let client = Client::authenticated_loopback(&node.url, TOKEN).unwrap();
    let seeded = seed(&node.owner).await;
    let (transport, config) = client.connection().unwrap();
    let service = pb::ItemServiceClient::new(transport, config);
    for request in [
        pb::ChildrenWindowRequest {
            space: Some(pb::ItemSpaceKey {
                app_id: space().app_id,
                workspace_id: space().workspace_id,
                ..Default::default()
            })
            .into(),
            limit: 64,
            ..Default::default()
        },
        pb::ChildrenWindowRequest {
            anchor: Some(pb::children_window_request::Anchor::RootItemId(
                seeded.created_items["p"].clone(),
            )),
            limit: 64,
            ..Default::default()
        },
    ] {
        assert_eq!(
            service.children_window(request).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    for limit in [0, 129, u32::MAX] {
        assert_eq!(
            client
                .item_children_window(ChildrenWindow {
                    limit,
                    ..window(&seeded, "first")
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
    for anchor in [
        ItemChildrenAnchor::Root {
            item_id: "not-a-uuid".into(),
        },
        ItemChildrenAnchor::Entry {
            parent_id: seeded.created_items["p"].clone(),
            entry_id: String::new(),
        },
    ] {
        assert_eq!(
            client
                .item_children_window(ChildrenWindow {
                    anchor,
                    ..window(&seeded, "first")
                })
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        client
            .item_children_window(ChildrenWindow {
                anchor: ItemChildrenAnchor::Root {
                    item_id: uuid::Uuid::now_v7().to_string()
                },
                ..window(&seeded, "first")
            })
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let item = seeded.created_items["a"].clone();
    node.owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .connection()
                    .execute(
                        Query::update()
                            .table(Alias::new("weft_item"))
                            .value(Alias::new("file_size"), Expr::val(-1_i64))
                            .and_where(
                                Expr::col(Alias::new("space_id")).eq(Expr::SubQuery(
                                    None,
                                    Box::new(
                                        Query::select()
                                            .column(Alias::new("space_id"))
                                            .from(Alias::new("weft_item_space_key"))
                                            .and_where(
                                                Expr::col(Alias::new("app_id")).eq(space().app_id),
                                            )
                                            .and_where(
                                                Expr::col(Alias::new("workspace_id"))
                                                    .eq(space().workspace_id),
                                            )
                                            .to_owned()
                                            .into(),
                                    ),
                                )),
                            )
                            .and_where(
                                Expr::col(Alias::new("item_id"))
                                    .eq(uuid::Uuid::parse_str(&item).unwrap().as_bytes().to_vec()),
                            ),
                    )
                    .await
                    .map_err(|_| ConnectError::internal("test projection injection failed"))?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(
        client
            .item_children_window(window(&seeded, "first"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    node.owner
        .storage(|store| {
            Box::pin(async move {
                store
                    .connection()
                    .close_by_ref()
                    .await
                    .map_err(|_| ConnectError::internal("test pool close failed"))
            })
        })
        .await
        .unwrap();
    assert_eq!(
        client
            .item_children_window(window(&seeded, "first"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unavailable
    );
    drop(service);
    close_client(&client, false).await;
    node.close().await;
}
