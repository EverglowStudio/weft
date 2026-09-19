#![cfg(not(target_arch = "wasm32"))]

use loro::{ExportMode, GraphNodeId, LoroDoc};
use std::collections::BTreeMap;
use weft_storage::{Store, items::*};

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "order-test".into(),
        workspace_id: "space".into(),
    }
}
fn create(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemKind::Folder,
        title: name.into(),
        properties: BTreeMap::new(),
        body: None,
        file: None,
    }
}
fn link(name: &str, parent: ItemRef, child: ItemRef, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent,
        child,
        properties: BTreeMap::new(),
        order,
    }
}
fn reorder(id: &str, order: ItemOrderTarget) -> ItemMutation {
    ItemMutation::ReorderEdge {
        edge_id: id.into(),
        order,
    }
}
fn temp(name: &str) -> ItemRef {
    ItemRef::Temp(name.into())
}
fn id(name: &str) -> ItemRef {
    ItemRef::Id(name.into())
}
async fn list(store: &Store, parent: &str, page_size: u32) -> Vec<ItemEdge> {
    let mut after = String::new();
    let mut edges = Vec::new();
    loop {
        let page = store
            .item_children(&key(), Some(parent), &after, page_size)
            .await
            .unwrap();
        edges.extend(page.entries.into_iter().map(|e| e.edge.unwrap()));
        if !page.has_more {
            break;
        }
        assert_ne!(after, page.through);
        after = page.through;
        assert!(edges.len() < 1000);
    }
    edges
}
fn ids(edges: &[ItemEdge]) -> Vec<String> {
    edges.iter().map(|e| e.id.clone()).collect()
}

#[tokio::test]
async fn local_order_is_per_edge_atomic_and_persistent() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("order.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    let seed = store
        .item_mutate(
            &key(),
            "seed",
            None,
            &[
                create("p"),
                create("q"),
                create("a"),
                create("b"),
                create("c"),
                link("a", temp("p"), temp("a"), ItemOrderTarget::End),
                link("b", temp("p"), temp("b"), ItemOrderTarget::End),
                link("c", temp("p"), temp("c"), ItemOrderTarget::End),
                link("qa", temp("q"), temp("a"), ItemOrderTarget::End),
                link("qc", temp("q"), temp("c"), ItemOrderTarget::End),
            ],
        )
        .await
        .unwrap();
    let p = &seed.created_items["p"];
    let q = &seed.created_items["q"];
    let a = &seed.created_edges["a"];
    let b = &seed.created_edges["b"];
    let c = &seed.created_edges["c"];
    let other = list(&store, q, 1).await;
    assert_eq!(ids(&list(&store, p, 1).await), [a, b, c].map(Clone::clone));

    let command = [reorder(c, ItemOrderTarget::Start)];
    let moved = store
        .item_mutate(&key(), "move", None, &command)
        .await
        .unwrap();
    assert_eq!(ids(&list(&store, p, 2).await), [c, a, b].map(Clone::clone));
    let duplicate = store
        .item_mutate(&key(), "move", None, &command)
        .await
        .unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.state, moved.state);
    let noop = store
        .item_mutate(
            &key(),
            "noop",
            None,
            &[reorder(c, ItemOrderTarget::Before { edge_id: c.clone() })],
        )
        .await
        .unwrap();
    assert_eq!(noop.state.applied_version, moved.state.applied_version);
    assert_eq!(list(&store, q, 1).await, other);

    store
        .item_mutate(
            &key(),
            "after",
            None,
            &[reorder(c, ItemOrderTarget::After { edge_id: a.clone() })],
        )
        .await
        .unwrap();
    assert_eq!(ids(&list(&store, p, 1).await), [a, c, b].map(Clone::clone));
    let parallel = store
        .item_mutate(
            &key(),
            "insert",
            None,
            &[link(
                "parallel",
                id(p),
                id(&seed.created_items["a"]),
                ItemOrderTarget::Before { edge_id: c.clone() },
            )],
        )
        .await
        .unwrap();
    let parallel = &parallel.created_edges["parallel"];
    assert_eq!(
        ids(&list(&store, p, 1).await),
        [a, parallel, c, b].map(Clone::clone)
    );
    store
        .item_mutate(&key(), "end", None, &[reorder(a, ItemOrderTarget::End)])
        .await
        .unwrap();
    let ordered = list(&store, p, 1).await;
    assert_eq!(ids(&ordered), [parallel, c, b, a].map(Clone::clone));

    let before = store.item_state(&key()).await.unwrap();
    for (name, target, expected) in [
        (
            "cross",
            ItemOrderTarget::Before {
                edge_id: seed.created_edges["qa"].clone(),
            },
            ItemError::InvalidMutation,
        ),
        (
            "missing",
            ItemOrderTarget::After {
                edge_id: "0@999999".into(),
            },
            ItemError::NotFound,
        ),
    ] {
        assert_eq!(
            store
                .item_mutate(
                    &key(),
                    name,
                    None,
                    &[
                        ItemMutation::SetTitle {
                            item: id(p),
                            title: "must roll back".into()
                        },
                        reorder(c, target),
                    ]
                )
                .await,
            Err(expected)
        );
        assert_eq!(store.item_state(&key()).await.unwrap(), before);
        assert_eq!(
            store
                .item_get(&key(), p)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "p"
        );
    }
    store
        .item_mutate(
            &key(),
            "hide",
            None,
            &[ItemMutation::Unlink { edge_id: c.clone() }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_mutate(
                &key(),
                "hidden-anchor",
                None,
                &[reorder(a, ItemOrderTarget::Before { edge_id: c.clone() })]
            )
            .await,
        Err(ItemError::NotFound)
    );
    store
        .item_mutate(
            &key(),
            "restore",
            None,
            &[ItemMutation::RestoreEdge { edge_id: c.clone() }],
        )
        .await
        .unwrap();
    assert_eq!(list(&store, p, 1).await, ordered);
    store.item_rebuild(&key()).await.unwrap();
    assert_eq!(list(&store, p, 1).await, ordered);
    store.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(list(&reopened, p, 2).await, ordered);
    assert_eq!(list(&reopened, q, 1).await, other);
    reopened.close().await.unwrap();
}

// Build valid Item metadata with independently authored equal/long positions. Changing
// the fixture JSON before its first import lets us exercise the public Graph wire format.
fn raw_fixture(positions: &[(u64, String)]) -> (LoroDoc, String) {
    let base = LoroDoc::new();
    base.set_peer_id(1).unwrap();
    let graph = base.get_graph("items");
    let parent = graph.create_node().unwrap();
    let child = graph.create_node().unwrap();
    for node in [parent, child] {
        let meta = graph.node_meta(node).unwrap();
        meta.insert("kind", "folder").unwrap();
        meta.insert("title", node.to_string()).unwrap();
        meta.ensure_mergeable_map("properties").unwrap();
    }
    base.commit();
    let seed = base.export(ExportMode::all_updates()).unwrap();
    let version = base.oplog_vv();
    for (peer, position) in positions {
        let branch = LoroDoc::new();
        branch.import(&seed).unwrap();
        branch.set_peer_id(*peer).unwrap();
        let graph = branch.get_graph("items");
        let edge = graph.create_edge(parent, child).unwrap();
        graph
            .edge_meta(edge)
            .unwrap()
            .ensure_mergeable_map("properties")
            .unwrap();
        branch.commit();
        let mut schema =
            branch.export_json_updates_without_peer_compression(&version, &branch.oplog_vv());
        for change in &mut schema.changes {
            for op in &mut change.ops {
                if matches!(op.content, loro::JsonOpContent::Graph(_)) {
                    let mut json = serde_json::to_value(&op.content).unwrap();
                    if let Some(edge) = json.get_mut("create_edge") {
                        edge["position"] = position.clone().into();
                    }
                    op.content = serde_json::from_value(json).unwrap();
                }
            }
        }
        base.import_json_updates(schema).unwrap();
    }
    (base, parent.to_string())
}
async fn import_doc(store: &Store, batch: &str, doc: &LoroDoc) {
    store
        .item_import_many(
            &key(),
            &[ItemImport {
                batch_id: batch.into(),
                bytes: doc.export(ExportMode::all_updates()).unwrap(),
            }],
        )
        .await
        .unwrap();
}
async fn assert_matches_graph(store: &Store, parent: &str, doc: &LoroDoc) {
    let expected = doc
        .get_graph("items")
        .ordered_out_edges(GraphNodeId::try_from(parent).unwrap())
        .unwrap();
    let actual = list(store, parent, 1).await;
    assert_eq!(
        actual
            .iter()
            .map(|e| (&e.id, &e.position))
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|e| (e.edge_id.to_string(), e.position.to_string()))
            .collect::<Vec<_>>()
            .iter()
            .map(|(id, position)| (id, position))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn equal_positions_use_numeric_peer_order_and_project_collision_suffix() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let (doc, parent) = raw_fixture(&[
        (10, "80".into()),
        (2, "80".into()),
        (u64::MAX - 1, "80".into()),
    ]);
    import_doc(&store, "equal", &doc).await;
    let initial = list(&store, &parent, 1).await;
    assert_eq!(
        initial.iter().map(|e| e.id.as_str()).collect::<Vec<_>>(),
        ["0@2", "0@10", "0@18446744073709551614"]
    );
    let moved = store
        .item_mutate(
            &key(),
            "gap",
            None,
            &[reorder(
                &initial[2].id,
                ItemOrderTarget::Before {
                    edge_id: initial[1].id.clone(),
                },
            )],
        )
        .await
        .unwrap();
    let after = list(&store, &parent, 1).await;
    assert_eq!(
        ids(&after),
        [
            initial[0].id.clone(),
            initial[2].id.clone(),
            initial[1].id.clone()
        ]
    );
    assert_ne!(
        after[2].position, initial[1].position,
        "collision helper must be projected"
    );
    assert_eq!(after[0].position, initial[0].position);
    let page = store.item_page(&key(), 0, 64).await.unwrap();
    for entry in page.entries {
        doc.import(&entry.bytes).unwrap();
    }
    assert_matches_graph(&store, &parent, &doc).await;
    assert_eq!(store.item_rebuild(&key()).await.unwrap(), moved.state);
    assert_eq!(list(&store, &parent, 1).await, after);
    store.close().await.unwrap();
}

async fn long_position_contract(store: &Store) -> String {
    let mut state = 0xabc123u64;
    let mut bytes: Vec<u8> = (0..4096)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    bytes[4095] = 128;
    let mut larger = bytes.clone();
    bytes[300] = 1;
    larger[300] = 2;
    let hex = |b: Vec<u8>| loro::GraphPosition::try_from_bytes(b).unwrap().to_string();
    let (doc, parent) = raw_fixture(&[(10, hex(larger)), (2, hex(bytes))]);
    import_doc(store, "long", &doc).await;
    assert_matches_graph(store, &parent, &doc).await;
    let first = store
        .item_children(&key(), Some(&parent), "", 1)
        .await
        .unwrap();
    assert!(first.through.len() > 8192);
    assert_eq!(first.entries[0].edge.as_ref().unwrap().position.len(), 8192);
    assert!(first.has_more);
    let second = store
        .item_children(&key(), Some(&parent), &first.through, 1)
        .await
        .unwrap();
    assert!(!second.has_more);
    assert_ne!(
        first.entries[0].edge.as_ref().unwrap().id,
        second.entries[0].edge.as_ref().unwrap().id
    );
    // A keyset cursor names values, not a required live row.
    store
        .item_mutate(
            &key(),
            "delete-first",
            None,
            &[ItemMutation::Unlink {
                edge_id: first.entries[0].edge.as_ref().unwrap().id.clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_children(&key(), Some(&parent), &first.through, 1)
            .await
            .unwrap(),
        second
    );
    assert_eq!(
        store.item_children(&key(), None, &first.through, 1).await,
        Err(ItemError::InvalidPage)
    );
    assert_eq!(
        store.item_parents(&key(), &parent, &first.through, 1).await,
        Err(ItemError::InvalidPage)
    );
    let mut bad: serde_json::Value = serde_json::from_str(&first.through).unwrap();
    bad[3] = "8000".into();
    assert_eq!(
        store
            .item_children(&key(), Some(&parent), &bad.to_string(), 1)
            .await,
        Err(ItemError::InvalidPage)
    );
    let current = list(store, &parent, 1).await;
    store.item_rebuild(&key()).await.unwrap();
    assert_eq!(list(store, &parent, 1).await, current);
    parent
}

#[tokio::test]
async fn full_length_positions_and_value_cursors_work_in_sqlite() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    long_position_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn old_item_schema_is_rejected_without_migration() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, Query},
    };
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("old.db").display());
    let store = Store::open(&url).await.unwrap();
    store
        .item_mutate(&key(), "seed", None, &[create("p")])
        .await
        .unwrap();
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_item_space"))
                .value(Alias::new("schema_version"), Expr::val(1)),
        )
        .await
        .unwrap();
    store.close().await.unwrap();
    assert!(Store::open(&url).await.is_err());
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_ordered_projection_handles_long_keys_and_other_owner() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    let other = Store::open(&url).await.unwrap();
    let parent = long_position_contract(&store).await;
    assert_eq!(
        list(&store, &parent, 1).await,
        list(&other, &parent, 1).await
    );
    let edge = list(&other, &parent, 1).await.remove(0);
    other
        .item_mutate(
            &key(),
            "restore",
            None,
            &[
                ItemMutation::RestoreEdge {
                    edge_id: "0@2".into(),
                },
                reorder(&edge.id, ItemOrderTarget::Start),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        list(&store, &parent, 1).await,
        list(&other, &parent, 1).await
    );
    assert_eq!(list(&store, &parent, 1).await[0].id, edge.id);
    store.close().await.unwrap();
    other.close().await.unwrap();
}
