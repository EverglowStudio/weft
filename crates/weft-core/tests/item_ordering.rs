//! Item ordering uses typed Connect commands, SQL queries and raw paired updates.
#![cfg(not(target_arch = "wasm32"))]

use futures::StreamExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering},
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

const TOKEN: &str = "item-order-fixture-0123456789abcdef";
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

    fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }

    fn pair(&self, space: &ItemSpaceKey, enabled: bool) -> PairRequest {
        PairRequest {
            pairing_id: "item-order".into(),
            scope: Some(PairScope {
                app_id: space.app_id.clone(),
                workspace_id: space.workspace_id.clone(),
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
            .expect("HTTP listener did not close")
            .unwrap()
            .unwrap();
        close_owner(&self.owner).await;
    }
}

async fn close_owner(owner: &Owner) {
    tokio::time::timeout(WAIT, owner.close())
        .await
        .expect("Owner did not drain its work")
        .unwrap();
    assert!(owner.stats.closed.load(Ordering::Relaxed));
    assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(owner.stats.calls.load(Ordering::Relaxed), 0);
}

async fn close_client(client: &Client) -> bool {
    let acknowledged = tokio::time::timeout(WAIT, client.close())
        .await
        .expect("Client did not close");
    assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
    assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
    acknowledged
}

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

fn create(id: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: id.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: id.into(),
        properties: BTreeMap::new(),
        file: None,
    }
}

fn link(id: &str, parent: ItemRef, child: ItemRef, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: Vec::new(),
        name: id.into(),
        temp_id: id.into(),
        parent,
        child,
        properties: BTreeMap::from([("label".into(), serde_json::json!(id))]),
        order,
    }
}

fn reorder(edge_id: &str, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::ReorderEdge {
        edge_id: edge_id.into(),
        order,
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

fn listing(space: &ItemSpaceKey, parent: Option<&str>, after: &str, limit: u32) -> ListItems {
    ListItems {
        space: space.clone(),
        item_id: parent.map(str::to_owned),
        after: after.into(),
        limit,
    }
}

async fn seed(client: &Client, space: &ItemSpaceKey) -> ItemMutationResult {
    let mut mutations: Vec<_> = ["p", "q", "a", "b", "c", "d"]
        .into_iter()
        .map(create)
        .collect();
    for (id, parent, child, order) in [
        ("pa", "p", "a", ItemOrderTarget::End),
        ("pb", "p", "b", ItemOrderTarget::End),
        ("pc", "p", "c", ItemOrderTarget::End),
        ("pd", "p", "d", ItemOrderTarget::End),
        ("qa", "q", "a", ItemOrderTarget::End),
        ("qb", "q", "b", ItemOrderTarget::Start),
    ] {
        mutations.push(link(
            id,
            ItemRef::Temp(parent.into()),
            ItemRef::Temp(child.into()),
            order,
        ));
    }
    client
        .item_apply(command(space, "seed", mutations))
        .await
        .unwrap()
}

async fn children(
    client: &Client,
    space: &ItemSpaceKey,
    parent: &str,
    limit: u32,
) -> Vec<ItemEdge> {
    let mut after = String::new();
    let mut edges = Vec::new();
    let mut seen = BTreeSet::new();
    for _ in 0..MAX_ITEM_PAGE {
        let page = client
            .item_children(listing(space, Some(parent), &after, limit))
            .await
            .unwrap();
        assert!(page.entries.len() <= limit as usize);
        for entry in page.entries {
            let edge = entry.edge.expect("children must include their parent edge");
            assert!(edge.alive && edge.visible);
            assert_eq!(edge.parent, parent);
            assert_eq!(edge.child, entry.item.id);
            assert!(seen.insert(edge.id.clone()), "duplicate edge across pages");
            assert!(!edge.position.is_empty());
            assert_eq!(edge.position.len() % 2, 0);
            assert!(
                edge.position
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'A'..=b'F').contains(&b))
            );
            edges.push(edge);
        }
        if !page.has_more {
            return edges;
        }
        assert_ne!(page.through, after, "children cursor did not advance");
        after = page.through;
    }
    panic!("small ordering fixture did not finish paging");
}

fn assert_order(edges: &[ItemEdge], expected: &[&str]) {
    assert_eq!(
        edges
            .iter()
            .map(|edge| edge.id.as_str())
            .collect::<Vec<_>>(),
        expected
    );
}

async fn raw_page(client: &Client, space: &ItemSpaceKey, after: u64) -> ItemRawPage {
    let page = client
        .item_page(PageItems {
            space: space.clone(),
            epoch: Some(client.item_state(space.clone()).await.unwrap().epoch),
            after,
            limit: MAX_ITEM_IMPORT_BATCHES as u32,
        })
        .await
        .unwrap();
    assert_eq!(page.through, page.state.head);
    assert!(
        page.entries
            .iter()
            .all(|batch| !batch.manifest.parts.is_empty())
    );
    page
}

async fn converge(left: &Owner, right: &Owner, space: &ItemSpaceKey) -> ItemSpaceState {
    tokio::time::timeout(WAIT, async {
        loop {
            let a = left.item_state(space.clone()).await.unwrap();
            let b = right.item_state(space.clone()).await.unwrap();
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
    .expect("paired ordering updates did not converge")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_order_targets_positions_receipts_and_parent_independence() {
    let node = Node::open().await;
    let client = node.client();
    let space = space();
    let seeded = seed(&client, &space).await;
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let edge = |name: &str| seeded.created_edges[name].as_str();
    assert_order(
        &children(&client, &space, p, 2).await,
        &[edge("pa"), edge("pb"), edge("pc"), edge("pd")],
    );
    let other = children(&client, &space, q, 1).await;
    assert_order(&other, &[edge("qb"), edge("qa")]);
    let roots = client
        .item_children(listing(&space, None, "", MAX_ITEM_PAGE))
        .await
        .unwrap();
    assert_eq!(roots.entries.len(), 2);
    assert!(roots.entries.iter().all(|entry| entry.edge.is_none()));
    let parents = client
        .item_parents(listing(
            &space,
            Some(&seeded.created_items["a"]),
            "",
            MAX_ITEM_PAGE,
        ))
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 2);

    let added = client
        .item_apply(command(
            &space,
            "anchored-links",
            vec![
                create("x"),
                create("y"),
                link(
                    "px",
                    ItemRef::Id(p.clone()),
                    ItemRef::Temp("x".into()),
                    ItemOrderTarget::Before {
                        edge_id: edge("pb").into(),
                    },
                ),
                link(
                    "py",
                    ItemRef::Id(p.clone()),
                    ItemRef::Temp("y".into()),
                    ItemOrderTarget::After {
                        edge_id: edge("pc").into(),
                    },
                ),
            ],
        ))
        .await
        .unwrap();
    let x = added.created_edges["px"].as_str();
    let y = added.created_edges["py"].as_str();
    assert_order(
        &children(&client, &space, p, 1).await,
        &[edge("pa"), x, edge("pb"), edge("pc"), y, edge("pd")],
    );

    let cases = [
        (
            edge("pd"),
            ItemOrderTarget::Start,
            [edge("pd"), edge("pa"), x, edge("pb"), edge("pc"), y],
        ),
        (
            edge("pd"),
            ItemOrderTarget::End,
            [edge("pa"), x, edge("pb"), edge("pc"), y, edge("pd")],
        ),
        (
            edge("pd"),
            ItemOrderTarget::Before {
                edge_id: edge("pb").into(),
            },
            [edge("pa"), x, edge("pd"), edge("pb"), edge("pc"), y],
        ),
        (
            edge("pa"),
            ItemOrderTarget::After {
                edge_id: edge("pc").into(),
            },
            [x, edge("pd"), edge("pb"), edge("pc"), edge("pa"), y],
        ),
    ];
    for (index, (id, order, expected)) in cases.into_iter().enumerate() {
        let request = command(
            &space,
            &format!("reorder-{index}"),
            vec![reorder(id, order)],
        );
        let ack = client.item_apply(request.clone()).await.unwrap();
        assert!(ack.receipt.durable && ack.receipt.applied && !ack.receipt.duplicate);
        let rows = children(&client, &space, p, 2).await;
        assert_order(&rows, &expected);
        let stored = node
            .owner
            .item_children(listing(&space, Some(p), "", MAX_ITEM_PAGE))
            .await
            .unwrap();
        assert_eq!(
            rows,
            stored
                .entries
                .into_iter()
                .map(|e| e.edge.unwrap())
                .collect::<Vec<_>>()
        );
        let retry = client.item_apply(request).await.unwrap();
        assert_eq!(
            retry.receipt,
            ItemBatchReceipt {
                duplicate: true,
                ..ack.receipt
            }
        );
        assert_eq!(retry.state, ack.state);
        assert_eq!(retry.created_items, ack.created_items);
        assert_eq!(retry.created_edges, ack.created_edges);
        assert_eq!(children(&client, &space, p, 2).await, rows);
        assert_eq!(children(&client, &space, q, 1).await, other);
    }

    let before_conflict = raw_page(&client, &space, 0).await;
    assert_eq!(
        client
            .item_apply(command(
                &space,
                "reorder-3",
                vec![reorder(edge("pa"), ItemOrderTarget::Start)],
            ))
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    assert_eq!(raw_page(&client, &space, 0).await, before_conflict);
    assert_eq!(
        client
            .item_children(listing(&space, None, "", MAX_ITEM_PAGE))
            .await
            .unwrap(),
        roots
    );
    let parents_after = client
        .item_parents(listing(
            &space,
            Some(&seeded.created_items["a"]),
            "",
            MAX_ITEM_PAGE,
        ))
        .await
        .unwrap();
    let identities = |list: ItemList| {
        list.entries
            .into_iter()
            .map(|entry| (entry.item.id, entry.edge.unwrap().id))
            .collect::<Vec<_>>()
    };
    assert_eq!(identities(parents_after), identities(parents));
    close_client(&client).await;
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_cross_source_and_hidden_anchors_roll_back_the_entire_command() {
    let node = Node::open().await;
    let client = node.client();
    let space = space();
    let seeded = seed(&client, &space).await;
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let edge = |name: &str| seeded.created_edges[name].as_str();
    let before = children(&client, &space, p, 1).await;
    let other = children(&client, &space, q, 1).await;
    let journal = raw_page(&client, &space, 0).await;
    let get = GetItem {
        space: space.clone(),
        item_id: p.clone(),
    };
    let parent = client.item_get(get.clone()).await.unwrap();
    let cases = [
        (
            "cross-source-reorder",
            vec![reorder(
                edge("pd"),
                ItemOrderTarget::Before {
                    edge_id: edge("qa").into(),
                },
            )],
            ErrorCode::InvalidArgument,
        ),
        (
            "cross-source-link",
            vec![link(
                "invalid",
                ItemRef::Id(p.clone()),
                ItemRef::Id(seeded.created_items["a"].clone()),
                ItemOrderTarget::After {
                    edge_id: edge("qb").into(),
                },
            )],
            ErrorCode::InvalidArgument,
        ),
        (
            "hidden-edge-anchor",
            vec![
                ItemMutation::Unlink {
                    edge_id: edge("pc").into(),
                },
                reorder(
                    edge("pd"),
                    ItemOrderTarget::Before {
                        edge_id: edge("pc").into(),
                    },
                ),
            ],
            ErrorCode::NotFound,
        ),
        (
            "hidden-endpoint-anchor",
            vec![
                ItemMutation::Delete {
                    item: ItemRef::Id(seeded.created_items["c"].clone()),
                },
                link(
                    "invalid",
                    ItemRef::Id(p.clone()),
                    ItemRef::Id(seeded.created_items["a"].clone()),
                    ItemOrderTarget::After {
                        edge_id: edge("pc").into(),
                    },
                ),
            ],
            ErrorCode::NotFound,
        ),
    ];
    let mut failed_ids = Vec::new();
    for (id, invalid, code) in cases {
        let mut mutations = vec![
            create("rolled-back"),
            link(
                "rolled-back-edge",
                ItemRef::Id(p.clone()),
                ItemRef::Temp("rolled-back".into()),
                ItemOrderTarget::End,
            ),
            ItemMutation::SetTitle {
                item: ItemRef::Id(p.clone()),
                title: "must roll back".into(),
            },
            reorder(edge("pb"), ItemOrderTarget::Start),
        ];
        mutations.extend(invalid);
        assert_eq!(
            client
                .item_apply(command(&space, id, mutations))
                .await
                .unwrap_err()
                .code,
            code,
            "{id}"
        );
        assert_eq!(
            client.item_state(space.clone()).await.unwrap(),
            seeded.state
        );
        assert_eq!(children(&client, &space, p, 1).await, before);
        assert_eq!(children(&client, &space, q, 1).await, other);
        assert_eq!(client.item_get(get.clone()).await.unwrap(), parent);
        assert_eq!(raw_page(&client, &space, 0).await, journal);
        failed_ids.push(id);
    }
    // A rejected batch must not reserve its command ID or leave a mutated hot candidate.
    for id in failed_ids {
        let ack = client
            .item_apply(command(
                &space,
                id,
                vec![ItemMutation::SetTitle {
                    item: ItemRef::Id(p.clone()),
                    title: id.into(),
                }],
            ))
            .await
            .unwrap();
        assert!(ack.receipt.durable && ack.receipt.applied && !ack.receipt.duplicate);
        assert_eq!((ack.state.item_count, ack.state.edge_count), (6, 6));
        assert_eq!(
            client.item_get(get.clone()).await.unwrap().summary.title,
            id
        );
        assert_eq!(children(&client, &space, p, 2).await, before);
    }
    close_client(&client).await;
    node.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paired_offline_reorders_preserve_raw_positions_and_converge_in_sql() {
    let local = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(local.clone());
    let remote = Node::open().await;
    let remote_client = remote.client();
    let space = space();
    let seeded = seed(&client, &space).await;
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let edge = |name: &str| seeded.created_edges[name].as_str();
    client.item_pair(remote.pair(&space, true)).await.unwrap();
    converge(&local, &remote.owner, &space).await;
    client.item_pair(remote.pair(&space, false)).await.unwrap();
    let left_before = local.item_state(space.clone()).await.unwrap();
    let right_before = remote.owner.item_state(space.clone()).await.unwrap();
    assert_ne!(left_before.peer_id, right_before.peer_id);
    assert_eq!(left_before.applied_version, right_before.applied_version);
    let initial = children(&client, &space, p, 1).await;
    assert_order(&initial, &[edge("pa"), edge("pb"), edge("pc"), edge("pd")]);
    assert_eq!(children(&remote_client, &space, p, 2).await, initial);
    let other = children(&client, &space, q, 1).await;

    // D uses A's offline position. Moving A independently must not re-evaluate that anchor.
    let left_ack = client
        .item_apply(command(
            &space,
            "offline-left",
            vec![reorder(
                edge("pd"),
                ItemOrderTarget::Before {
                    edge_id: edge("pa").into(),
                },
            )],
        ))
        .await
        .unwrap();
    assert_eq!(
        remote.owner.item_state(space.clone()).await.unwrap(),
        right_before
    );
    let right_ack = remote_client
        .item_apply(command(
            &space,
            "offline-right",
            vec![reorder(
                edge("pa"),
                ItemOrderTarget::After {
                    edge_id: edge("pc").into(),
                },
            )],
        ))
        .await
        .unwrap();
    assert_eq!(
        local.item_state(space.clone()).await.unwrap(),
        left_ack.state
    );
    assert_ne!(
        left_ack.state.applied_version,
        right_ack.state.applied_version
    );
    let left_rows = children(&client, &space, p, 1).await;
    let right_rows = children(&remote_client, &space, p, 1).await;
    assert_order(
        &left_rows,
        &[edge("pd"), edge("pa"), edge("pb"), edge("pc")],
    );
    assert_order(
        &right_rows,
        &[edge("pb"), edge("pc"), edge("pa"), edge("pd")],
    );
    let left_raw = raw_page(&client, &space, left_before.head).await;
    let right_raw = raw_page(&remote_client, &space, right_before.head).await;
    assert_eq!(left_raw.entries.len(), 1);
    assert_eq!(right_raw.entries.len(), 1);
    assert_eq!(left_raw.entries[0].batch_id, left_ack.receipt.batch_id);
    assert_eq!(right_raw.entries[0].batch_id, right_ack.receipt.batch_id);

    client.item_pair(remote.pair(&space, true)).await.unwrap();
    let merged = converge(&local, &remote.owner, &space).await;
    assert_eq!((merged.item_count, merged.edge_count), (6, 6));
    let rows = children(&client, &space, p, 1).await;
    assert_order(&rows, &[edge("pd"), edge("pb"), edge("pc"), edge("pa")]);
    assert_eq!(children(&remote_client, &space, p, 2).await, rows);
    assert_eq!(rows[0], left_rows[0]);
    assert_eq!(rows[3], right_rows[2]);
    assert_eq!(rows[1], initial[1]);
    assert_eq!(rows[2], initial[2]);
    assert_eq!(children(&client, &space, q, 1).await, other);
    assert_eq!(children(&remote_client, &space, q, 1).await, other);

    let batches = |page: ItemRawPage| {
        page.entries
            .into_iter()
            .map(|batch| (batch.batch_id, batch.manifest))
            .collect::<BTreeMap<_, _>>()
    };
    let left_batches = batches(raw_page(&client, &space, 0).await);
    let right_batches = batches(raw_page(&remote_client, &space, 0).await);
    assert_eq!(left_batches.len(), 3);
    assert_eq!(left_batches, right_batches);
    for batch in left_raw.entries.into_iter().chain(right_raw.entries) {
        assert_eq!(left_batches[&batch.batch_id], batch.manifest);
    }
    assert!(close_client(&client).await);
    close_owner(&local).await;
    close_client(&remote_client).await;
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn message_port_reorder_query_watch_and_close_acknowledge_cleanup() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let (caller, mut requests) = Endpoint::new(None, 89).unwrap();
    let (server, mut responses) = Endpoint::new(Some(owner.clone()), 89).unwrap();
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
    let response_pump = tokio::spawn(async move {
        while let Some(bytes) = responses.recv().await {
            let Some(caller) = weak_caller.upgrade() else {
                break;
            };
            caller.receive(bytes).unwrap();
        }
    });
    let client = Client::port(caller.clone());
    let space = space();
    let seeded = seed(&client, &space).await;
    let p = &seeded.created_items["p"];
    let edge = |name: &str| seeded.created_edges[name].as_str();
    let mut states = client.item_watch(space.clone());
    assert_eq!(
        tokio::time::timeout(WAIT, states.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        seeded.state
    );
    let ack = client
        .item_apply(command(
            &space,
            "port-reorder",
            vec![reorder(
                edge("pc"),
                ItemOrderTarget::Before {
                    edge_id: edge("pa").into(),
                },
            )],
        ))
        .await
        .unwrap();
    assert!(ack.receipt.durable && ack.receipt.applied);
    tokio::time::timeout(WAIT, async {
        loop {
            if states.next().await.unwrap().unwrap() == ack.state {
                break;
            }
        }
    })
    .await
    .expect("MessagePort watch did not observe the reorder");
    let rows = children(&client, &space, p, 1).await;
    assert_order(&rows, &[edge("pc"), edge("pa"), edge("pb"), edge("pd")]);
    let stored = owner
        .item_children(listing(&space, Some(p), "", MAX_ITEM_PAGE))
        .await
        .unwrap();
    assert_eq!(
        rows,
        stored
            .entries
            .into_iter()
            .map(|e| e.edge.unwrap())
            .collect::<Vec<_>>()
    );

    assert!(close_client(&client).await);
    assert!(
        tokio::time::timeout(WAIT, states.next())
            .await
            .unwrap()
            .is_none()
    );
    assert!(tokio::time::timeout(WAIT, caller.close()).await.unwrap());
    tokio::time::timeout(WAIT, request_pump)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, response_pump)
        .await
        .unwrap()
        .unwrap();
    for endpoint in [&caller, &server] {
        assert!(endpoint.stats.closed.load(Ordering::Relaxed));
        assert_eq!(endpoint.active_calls(), 0);
        assert_eq!(endpoint.active_watches(), 0);
        assert_eq!(endpoint.stats.buffered.load(Ordering::Relaxed), 0);
    }
    close_owner(&owner).await;
}
