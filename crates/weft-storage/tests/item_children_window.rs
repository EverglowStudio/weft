//! Live inclusive windows use the same projection and exclusive continuation as Children.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "window".into(),
        workspace_id: "contract".into(),
    }
}

fn file(hash: &str, size: u64, media_type: &str) -> ItemFile {
    ItemFile {
        hash: hash.repeat(64),
        size,
        media_type: media_type.into(),
    }
}

fn create(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: if name == "a" {
            ItemContentKind::File
        } else {
            ItemContentKind::Metadata
        },
        types: if name == "a" {
            vec![]
        } else {
            vec![DIRECTORY_TYPE.into()]
        },
        title: name.into(),
        properties: BTreeMap::new(),
        file: (name == "a").then(|| file("a", 4096, "image/png")),
    }
}

fn link(name: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: name.into(),
        parent,
        child,
        name: "same display name".into(),
        properties: BTreeMap::from([(
            "metadata".into(),
            serde_json::json!({"edge": name, "value": [1, true, null]}),
        )]),
        order: ItemOrderTarget::End,
    }
}

async fn seed(store: &Store) -> ItemMutationResult {
    let mut mutations: Vec<_> = ["p", "q", "a", "b", "c"].into_iter().map(create).collect();
    for (edge, child) in [("pa", "a"), ("pb", "b"), ("parallel", "a"), ("pc", "c")] {
        mutations.push(link(
            edge,
            ItemRef::Temp("p".into()),
            ItemRef::Temp(child.into()),
        ));
    }
    store
        .item_mutate(&space(), "seed", None, &mutations)
        .await
        .unwrap()
}

fn anchor(seed: &ItemMutationResult, edge: &str) -> ItemChildrenAnchor {
    ItemChildrenAnchor::Entry {
        parent_id: seed.created_items["p"].clone(),
        entry_id: seed.created_edges[edge].clone(),
    }
}

fn edge_ids(list: &ItemList) -> Vec<&str> {
    list.entries
        .iter()
        .map(|e| e.edge.as_ref().unwrap().id.as_str())
        .collect()
}

#[tokio::test]
async fn entry_window_is_inclusive_bounded_and_continues_after_actual_last_row() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let parent = &seeded.created_items["p"];
    let all = store
        .item_children(&space(), Some(parent), "", 128)
        .await
        .unwrap();
    let before = store.item_state(&space()).await.unwrap();
    let first = store
        .item_children_window(&space(), &anchor(&seeded, "pa"), 128)
        .await
        .unwrap();
    assert_eq!(first, all);

    let window = store
        .item_children_window(&space(), &anchor(&seeded, "pb"), 2)
        .await
        .unwrap();
    assert_eq!(window.entries, all.entries[1..3]);
    assert!(window.has_more);
    let next = store
        .item_children(&space(), Some(parent), &window.through, 2)
        .await
        .unwrap();
    assert_eq!(next.entries, all.entries[3..]);
    assert!(!next.has_more);
    assert_eq!(next.through, all.through);
    let end = store
        .item_children_window(&space(), &anchor(&seeded, "pc"), 1)
        .await
        .unwrap();
    assert_eq!(end, next);
    let empty = store
        .item_children(&space(), Some(parent), &end.through, 1)
        .await
        .unwrap();
    assert!(empty.entries.is_empty());
    assert!(!empty.has_more);
    assert_eq!(empty.through, end.through);
    assert_eq!(store.item_state(&space()).await.unwrap(), before);
    store.close().await.unwrap();
}

#[tokio::test]
async fn exact_parallel_entry_uses_fresh_position_name_and_complete_list_metadata() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let target = anchor(&seeded, "parallel");
    let old = store
        .item_children_window(&space(), &target, 2)
        .await
        .unwrap();
    assert_eq!(
        edge_ids(&old),
        [
            seeded.created_edges["parallel"].as_str(),
            seeded.created_edges["pc"].as_str()
        ]
    );
    let new_file = file("b", 8193, "image/webp");
    store
        .item_mutate(
            &space(),
            "fresh",
            None,
            &[
                ItemMutation::ReorderEdge {
                    edge_id: seeded.created_edges["parallel"].clone(),
                    order: ItemOrderTarget::Start,
                },
                ItemMutation::SetEdgeName {
                    edge_id: seeded.created_edges["parallel"].clone(),
                    name: "renamed entry".into(),
                },
                ItemMutation::SetTitle {
                    item: ItemRef::Id(seeded.created_items["a"].clone()),
                    title: "fresh title".into(),
                },
                ItemMutation::SetFile {
                    item: ItemRef::Id(seeded.created_items["a"].clone()),
                    file: new_file.clone(),
                },
            ],
        )
        .await
        .unwrap();
    let fresh = store
        .item_children_window(&space(), &target, 2)
        .await
        .unwrap();
    let ordinary = store
        .item_children(&space(), Some(&seeded.created_items["p"]), "", 2)
        .await
        .unwrap();
    assert_eq!(fresh, ordinary);
    assert_eq!(
        edge_ids(&fresh),
        [
            seeded.created_edges["parallel"].as_str(),
            seeded.created_edges["pa"].as_str()
        ]
    );
    let row = &fresh.entries[0];
    assert_eq!(
        row.item,
        ItemSummary {
            id: seeded.created_items["a"].clone(),
            kind: ItemContentKind::File,
            types: vec![],
            title: "fresh title".into(),
            file: Some(new_file),
            alive: true
        }
    );
    let edge = row.edge.as_ref().unwrap();
    let old_edge = old.entries[0].edge.as_ref().unwrap();
    assert_eq!(edge.parent, seeded.created_items["p"]);
    assert_eq!(edge.child, row.item.id);
    assert_eq!(edge.relation, DIRECTORY_RELATION);
    assert!(edge.types.is_empty());
    assert_eq!(edge.name, "renamed entry");
    assert!(edge.alive && edge.visible);
    assert_ne!(edge.position, old_edge.position);
    assert_eq!(edge.properties, old_edge.properties);
    let next = store
        .item_children(&space(), Some(&edge.parent), &fresh.through, 2)
        .await
        .unwrap();
    assert_eq!(
        edge_ids(&next),
        [
            seeded.created_edges["pb"].as_str(),
            seeded.created_edges["pc"].as_str()
        ]
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn missing_moved_unlinked_and_hidden_entry_anchors_never_fall_forward() {
    for case in ["unlink", "child", "parent", "move"] {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let seeded = seed(&store).await;
        let target = anchor(&seeded, "pb");
        let mutation = match case {
            "unlink" => ItemMutation::Unlink {
                edge_id: seeded.created_edges["pb"].clone(),
            },
            "child" => ItemMutation::Delete {
                item: ItemRef::Id(seeded.created_items["b"].clone()),
            },
            "parent" => ItemMutation::Delete {
                item: ItemRef::Id(seeded.created_items["p"].clone()),
            },
            "move" => ItemMutation::MoveEdge {
                edge_id: seeded.created_edges["pb"].clone(),
                parent: ItemRef::Id(seeded.created_items["q"].clone()),
                order: ItemOrderTarget::End,
            },
            _ => unreachable!(),
        };
        store
            .item_mutate(&space(), case, None, &[mutation])
            .await
            .unwrap();
        assert_eq!(
            store.item_children_window(&space(), &target, 64).await,
            Err(ItemError::NotFound),
            "{case}"
        );
        if case == "move" {
            let moved = ItemChildrenAnchor::Entry {
                parent_id: seeded.created_items["q"].clone(),
                entry_id: seeded.created_edges["pb"].clone(),
            };
            let page = store
                .item_children_window(&space(), &moved, 64)
                .await
                .unwrap();
            assert_eq!(edge_ids(&page), [seeded.created_edges["pb"].as_str()]);
            assert!(!page.has_more);
        }
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn invisible_neighbors_are_filtered_before_window_limit_and_through() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    store
        .item_mutate(
            &space(),
            "hide-neighbors",
            None,
            &[
                ItemMutation::Delete {
                    item: ItemRef::Id(seeded.created_items["b"].clone()),
                },
                ItemMutation::Unlink {
                    edge_id: seeded.created_edges["parallel"].clone(),
                },
            ],
        )
        .await
        .unwrap();
    let first = store
        .item_children_window(&space(), &anchor(&seeded, "pa"), 1)
        .await
        .unwrap();
    assert!(first.has_more);
    let last = store
        .item_children(
            &space(),
            Some(&seeded.created_items["p"]),
            &first.through,
            64,
        )
        .await
        .unwrap();
    assert_eq!(edge_ids(&last), [seeded.created_edges["pc"].as_str()]);
    let both = store
        .item_children_window(&space(), &anchor(&seeded, "pa"), 2)
        .await
        .unwrap();
    assert_eq!(
        edge_ids(&both),
        [
            seeded.created_edges["pa"].as_str(),
            seeded.created_edges["pc"].as_str()
        ]
    );
    assert_eq!(both.through, last.through);
    assert!(!both.has_more);
    store.close().await.unwrap();
}

#[tokio::test]
async fn root_window_continues_exclusively_and_rechecks_visible_incoming_edges() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let roots = store.item_children(&space(), None, "", 128).await.unwrap();
    let root = ItemChildrenAnchor::Root {
        item_id: roots.entries[0].item.id.clone(),
    };
    let first = store
        .item_children_window(&space(), &root, 1)
        .await
        .unwrap();
    assert_eq!(first.entries, roots.entries[..1]);
    assert!(first.has_more);
    let next = store
        .item_children(&space(), None, &first.through, 1)
        .await
        .unwrap();
    let end_anchor = ItemChildrenAnchor::Root {
        item_id: roots.entries[1].item.id.clone(),
    };
    assert_eq!(
        next,
        store
            .item_children_window(&space(), &end_anchor, 64)
            .await
            .unwrap()
    );
    assert_eq!(next.through, roots.through);
    assert!(!next.has_more);

    let a = &seeded.created_items["a"];
    let a_root = ItemChildrenAnchor::Root { item_id: a.clone() };
    assert_eq!(
        store.item_children_window(&space(), &a_root, 64).await,
        Err(ItemError::NotFound)
    );
    store
        .item_mutate(
            &space(),
            "hide-parent",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(seeded.created_items["p"].clone()),
            }],
        )
        .await
        .unwrap();
    let visible = store
        .item_children_window(&space(), &a_root, 64)
        .await
        .unwrap();
    assert_eq!(visible.entries[0].item.id, *a);
    assert!(visible.entries.iter().all(|e| e.edge.is_none()));
    let all_roots = store.item_children(&space(), None, "", 128).await.unwrap();
    let index = all_roots
        .entries
        .iter()
        .position(|e| &e.item.id == a)
        .unwrap();
    assert_eq!(visible.entries, all_roots.entries[index..]);

    let incoming = store
        .item_mutate(
            &space(),
            "new-incoming",
            None,
            &[link(
                "qa",
                ItemRef::Id(seeded.created_items["q"].clone()),
                ItemRef::Id(a.clone()),
            )],
        )
        .await
        .unwrap();
    assert_eq!(
        store.item_children_window(&space(), &a_root, 64).await,
        Err(ItemError::NotFound)
    );
    store
        .item_mutate(
            &space(),
            "remove-incoming",
            None,
            &[ItemMutation::Unlink {
                edge_id: incoming.created_edges["qa"].clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_children_window(&space(), &a_root, 64)
            .await
            .unwrap(),
        visible
    );
    store
        .item_mutate(
            &space(),
            "restore-parent",
            None,
            &[ItemMutation::Restore {
                item: ItemRef::Id(seeded.created_items["p"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store.item_children_window(&space(), &a_root, 64).await,
        Err(ItemError::NotFound)
    );
    store
        .item_mutate(
            &space(),
            "delete-root",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(seeded.created_items["q"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_children_window(
                &space(),
                &ItemChildrenAnchor::Root {
                    item_id: seeded.created_items["q"].clone()
                },
                64
            )
            .await,
        Err(ItemError::NotFound)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn equal_positions_use_exact_entry_uuid_bytes_for_inclusion_and_continuation() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let parent = &seeded.created_items["p"];
    // A controlled SQL projection tie exercises the replicated order's UUID tiebreaker.
    // No later mutation reprojects this fixture from its distinct native positions.
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_item_edge"))
                .value(Alias::new("position"), Expr::val(vec![0x80_u8]))
                .and_where(Expr::col(Alias::new("app_id")).eq(&space().app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space().workspace_id))
                .and_where(Expr::col(Alias::new("parent_id")).eq(parent)),
        )
        .await
        .unwrap();
    let all = store
        .item_children(&space(), Some(parent), "", 128)
        .await
        .unwrap();
    let mut expected: Vec<_> = seeded.created_edges.values().map(String::as_str).collect();
    expected.sort_unstable();
    assert_eq!(edge_ids(&all), expected);
    assert!(
        all.entries
            .iter()
            .all(|e| e.edge.as_ref().unwrap().position == "80")
    );
    let target = ItemChildrenAnchor::Entry {
        parent_id: parent.clone(),
        entry_id: expected[1].into(),
    };
    let page = store
        .item_children_window(&space(), &target, 2)
        .await
        .unwrap();
    assert_eq!(page.entries, all.entries[1..3]);
    assert!(page.has_more);
    let tail = store
        .item_children(&space(), Some(parent), &page.through, 2)
        .await
        .unwrap();
    assert_eq!(tail.entries, all.entries[3..]);
    assert_eq!(tail.through, all.through);
    assert!(!tail.has_more);
    store.close().await.unwrap();
}

#[tokio::test]
async fn bounds_ids_and_scope_errors_are_distinct_from_invisible_anchors() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let valid = anchor(&seeded, "pa");
    for limit in [0, 129, u32::MAX] {
        assert_eq!(
            store.item_children_window(&space(), &valid, limit).await,
            Err(ItemError::InvalidPage)
        );
    }
    for invalid in [
        ItemChildrenAnchor::Root {
            item_id: String::new(),
        },
        ItemChildrenAnchor::Root {
            item_id: "not-a-uuid".into(),
        },
        ItemChildrenAnchor::Entry {
            parent_id: "bad".into(),
            entry_id: seeded.created_edges["pa"].clone(),
        },
        ItemChildrenAnchor::Entry {
            parent_id: seeded.created_items["p"].clone(),
            entry_id: "bad".into(),
        },
    ] {
        assert_eq!(
            store.item_children_window(&space(), &invalid, 1).await,
            Err(ItemError::InvalidKey)
        );
    }
    assert_eq!(
        store
            .item_children_window(
                &ItemSpaceKey {
                    app_id: String::new(),
                    ..space()
                },
                &valid,
                1
            )
            .await,
        Err(ItemError::InvalidKey)
    );
    for other in [
        ItemSpaceKey {
            app_id: "other".into(),
            ..space()
        },
        ItemSpaceKey {
            workspace_id: "other".into(),
            ..space()
        },
    ] {
        assert_eq!(
            store.item_children_window(&other, &valid, 1).await,
            Err(ItemError::NotFound)
        );
    }
    for absent in [
        ItemChildrenAnchor::Root {
            item_id: uuid::Uuid::new_v4().to_string(),
        },
        ItemChildrenAnchor::Entry {
            parent_id: seeded.created_items["p"].clone(),
            entry_id: uuid::Uuid::new_v4().to_string(),
        },
        ItemChildrenAnchor::Entry {
            parent_id: seeded.created_items["q"].clone(),
            entry_id: seeded.created_edges["pa"].clone(),
        },
        ItemChildrenAnchor::Entry {
            parent_id: uuid::Uuid::new_v4().to_string(),
            entry_id: seeded.created_edges["pa"].clone(),
        },
    ] {
        assert_eq!(
            store.item_children_window(&space(), &absent, 1).await,
            Err(ItemError::NotFound)
        );
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn maximum_window_truncates_before_building_the_exclusive_cursor() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let mutations: Vec<_> = (0..129).map(|i| create(&format!("root-{i}"))).collect();
    let seeded = store
        .item_mutate(&space(), "many-roots", None, &mutations)
        .await
        .unwrap();
    let mut ids: Vec<_> = seeded.created_items.values().cloned().collect();
    ids.sort_unstable();
    let anchor = ItemChildrenAnchor::Root {
        item_id: ids[0].clone(),
    };
    let page = store
        .item_children_window(&space(), &anchor, 128)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 128);
    assert!(page.has_more);
    assert_eq!(
        page.entries.iter().map(|e| &e.item.id).collect::<Vec<_>>(),
        ids[..128].iter().collect::<Vec<_>>()
    );
    let tail = store
        .item_children(&space(), None, &page.through, 128)
        .await
        .unwrap();
    assert_eq!(tail.entries.len(), 1);
    assert_eq!(tail.entries[0].item.id, ids[128]);
    assert!(!tail.has_more);
    let half = store
        .item_children_window(&space(), &anchor, 64)
        .await
        .unwrap();
    assert_eq!(half.entries, page.entries[..64]);
    assert!(half.has_more);
    store.close().await.unwrap();
}

#[tokio::test]
async fn projection_and_closed_pool_errors_keep_their_original_types() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let seeded = seed(&store).await;
    let target = anchor(&seeded, "pa");
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_item"))
                .value(Alias::new("file_size"), Expr::val(-1_i64))
                .and_where(Expr::col(Alias::new("app_id")).eq(&space().app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space().workspace_id))
                .and_where(Expr::col(Alias::new("item_id")).eq(&seeded.created_items["a"])),
        )
        .await
        .unwrap();
    assert_eq!(
        store.item_children_window(&space(), &target, 64).await,
        Err(ItemError::Schema)
    );
    assert_eq!(
        store
            .item_children(&space(), Some(&seeded.created_items["p"]), "", 64)
            .await,
        Err(ItemError::Schema)
    );
    store.connection().close_by_ref().await.unwrap();
    for anchor in [
        target,
        ItemChildrenAnchor::Root {
            item_id: uuid::Uuid::new_v4().to_string(),
        },
    ] {
        assert!(matches!(
            store.item_children_window(&space(), &anchor, 64).await,
            Err(ItemError::Database(_))
        ));
    }
    store.close().await.unwrap();
}
