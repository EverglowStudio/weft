//! PostgreSQL windows use the public Store API and mutations from an independent pool.
#![cfg(all(feature = "postgres", not(target_arch = "wasm32")))]

use weft_storage::{Store, items::*};

fn root(item_id: &str) -> ItemChildrenAnchor {
    ItemChildrenAnchor::Root {
        item_id: item_id.into(),
    }
}

fn entry(parent_id: &str, entry_id: &str) -> ItemChildrenAnchor {
    ItemChildrenAnchor::Entry {
        parent_id: parent_id.into(),
        entry_id: entry_id.into(),
    }
}

fn create(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: name.into(),
        properties: Default::default(),
        file: None,
    }
}

fn link(name: &str, parent: ItemRef, child: ItemRef) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: name.into(),
        parent,
        child,
        name: "shared alias".into(),
        properties: [("edge".into(), serde_json::json!(name))].into(),
        order: ItemOrderTarget::End,
    }
}

async fn apply(
    store: &Store,
    space: &ItemSpaceKey,
    command: &str,
    mutations: &[ItemMutation],
) -> ItemMutationResult {
    store
        .item_mutate(space, command, None, mutations)
        .await
        .unwrap()
}

async fn window(
    store: &Store,
    space: &ItemSpaceKey,
    anchor: &ItemChildrenAnchor,
    limit: u32,
) -> ItemList {
    store
        .item_children_window(space, anchor, limit)
        .await
        .unwrap()
}

fn assert_edges(page: &ItemList, expected: &[&str]) {
    assert_eq!(
        page.entries
            .iter()
            .map(|row| row.edge.as_ref().unwrap().id.as_str())
            .collect::<Vec<_>>(),
        expected
    );
    assert!(page.entries.iter().all(|row| {
        row.item.alive
            && row
                .edge
                .as_ref()
                .is_some_and(|edge| edge.alive && edge.visible && edge.child == row.item.id)
    }));
}

async fn missing(store: &Store, space: &ItemSpaceKey, anchor: &ItemChildrenAnchor) {
    assert_eq!(
        store.item_children_window(space, anchor, 64).await,
        Err(ItemError::NotFound)
    );
}

#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_children_window_reanchors_live_identities_across_pools() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("fresh isolated PostgreSQL fixture");
    assert!(
        url.starts_with("postgres://") || url.starts_with("postgresql://"),
        "the fixture must use PostgreSQL"
    );
    Store::migrate(&url).await.unwrap();
    let writer = Store::open(&url).await.unwrap();
    let reader = Store::open(&url).await.unwrap();
    let space = ItemSpaceKey {
        app_id: "children-window-pg".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let mut mutations: Vec<_> = ["p", "q", "a", "b", "c"].into_iter().map(create).collect();
    for (name, child) in [("pa", "a"), ("pb", "b"), ("alias", "a"), ("pc", "c")] {
        mutations.push(link(
            name,
            ItemRef::Temp("p".into()),
            ItemRef::Temp(child.into()),
        ));
    }
    let seeded = apply(&writer, &space, "seed", &mutations).await;
    let p = &seeded.created_items["p"];
    let q = &seeded.created_items["q"];
    let a = &seeded.created_items["a"];
    let b = &seeded.created_items["b"];
    let pa = &seeded.created_edges["pa"];
    let pb = &seeded.created_edges["pb"];
    let alias = &seeded.created_edges["alias"];
    let pc = &seeded.created_edges["pc"];
    let before = reader.item_state(&space).await.unwrap();

    // Compare the existing ordered first page and continue the window's actual last key.
    let first = reader.item_children(&space, Some(p), "", 2).await.unwrap();
    assert_edges(&first, &[pa, pb]);
    assert!(first.has_more);
    assert_eq!(window(&reader, &space, &entry(p, pa), 2).await, first);
    let middle = window(&reader, &space, &entry(p, pb), 2).await;
    assert_edges(&middle, &[pb, alias]);
    assert!(middle.has_more);
    let tail = reader
        .item_children(&space, Some(p), &middle.through, 64)
        .await
        .unwrap();
    assert_edges(&tail, &[pc]);
    assert!(!tail.has_more);
    assert_eq!(window(&reader, &space, &entry(p, pc), 64).await, tail);
    let end = reader
        .item_children(&space, Some(p), &tail.through, 64)
        .await
        .unwrap();
    assert!(end.entries.is_empty() && !end.has_more);
    assert_eq!(end.through, tail.through);

    let mut root_ids = [p.as_str(), q.as_str()];
    root_ids.sort_unstable();
    let roots = reader.item_children(&space, None, "", 64).await.unwrap();
    assert_eq!(
        roots
            .entries
            .iter()
            .map(|row| row.item.id.as_str())
            .collect::<Vec<_>>(),
        root_ids
    );
    assert!(roots.entries.iter().all(|row| row.edge.is_none()));
    let root_first = window(&reader, &space, &root(root_ids[0]), 1).await;
    assert_eq!(
        root_first,
        reader.item_children(&space, None, "", 1).await.unwrap()
    );
    assert!(root_first.has_more);
    let root_last = reader
        .item_children(&space, None, &root_first.through, 64)
        .await
        .unwrap();
    assert_eq!(
        root_last,
        window(&reader, &space, &root(root_ids[1]), 64).await
    );
    assert_eq!(root_last.entries, roots.entries[1..]);
    assert_eq!(root_last.through, roots.through);
    assert!(!root_last.has_more);
    assert_eq!(reader.item_state(&space).await.unwrap(), before);

    // Identical child and display name do not identify a parallel Entry.
    let original_alias = window(&reader, &space, &entry(p, alias), 1).await;
    assert_edges(&original_alias, &[alias]);
    assert_eq!(original_alias.entries[0].item.id, *a);
    assert_eq!(
        original_alias.entries[0].edge.as_ref().unwrap().name,
        first.entries[0].edge.as_ref().unwrap().name
    );
    apply(
        &writer,
        &space,
        "reorder-alias",
        &[ItemMutation::ReorderEdge {
            edge_id: alias.clone(),
            order: ItemOrderTarget::Start,
        }],
    )
    .await;
    let reordered = window(&reader, &space, &entry(p, alias), 2).await;
    assert_edges(&reordered, &[alias, pa]);
    assert_eq!(reordered.entries[0].item.id, reordered.entries[1].item.id);
    assert_eq!(
        reordered.entries[0].edge.as_ref().unwrap().name,
        reordered.entries[1].edge.as_ref().unwrap().name
    );
    assert_ne!(
        reordered.entries[0].edge.as_ref().unwrap().position,
        original_alias.entries[0].edge.as_ref().unwrap().position
    );
    assert_eq!(
        reordered,
        reader.item_children(&space, Some(p), "", 2).await.unwrap()
    );
    let rest = reader
        .item_children(&space, Some(p), &reordered.through, 64)
        .await
        .unwrap();
    assert_edges(&rest, &[pb, pc]);
    assert!(!rest.has_more);
    apply(
        &writer,
        &space,
        "move-alias",
        &[ItemMutation::MoveEdge {
            edge_id: alias.clone(),
            parent: ItemRef::Id(q.clone()),
            order: ItemOrderTarget::End,
        }],
    )
    .await;
    missing(&reader, &space, &entry(p, alias)).await;
    assert_edges(&window(&reader, &space, &entry(p, pa), 1).await, &[pa]);
    let moved = window(&reader, &space, &entry(q, alias), 64).await;
    assert_edges(&moved, &[alias]);
    assert_eq!(moved.entries[0].edge.as_ref().unwrap().parent, *q);
    assert!(!moved.has_more);

    // A missing visible anchor must not fall forward to its still-visible neighbors.
    apply(
        &writer,
        &space,
        "hide-child",
        &[ItemMutation::Delete {
            item: ItemRef::Id(b.clone()),
        }],
    )
    .await;
    missing(&reader, &space, &entry(p, pb)).await;
    apply(
        &writer,
        &space,
        "restore-child",
        &[ItemMutation::Restore {
            item: ItemRef::Id(b.clone()),
        }],
    )
    .await;
    assert_edges(&window(&reader, &space, &entry(p, pb), 1).await, &[pb]);
    missing(&reader, &space, &root(b)).await;
    apply(
        &writer,
        &space,
        "hide-parent",
        &[ItemMutation::Delete {
            item: ItemRef::Id(p.clone()),
        }],
    )
    .await;
    missing(&reader, &space, &entry(p, pb)).await;
    missing(&reader, &space, &root(p)).await;
    let hidden_parent_root = window(&reader, &space, &root(b), 64).await;
    assert_eq!(hidden_parent_root.entries[0].item.id, *b);
    assert!(
        hidden_parent_root
            .entries
            .iter()
            .all(|row| row.edge.is_none())
    );
    let visible_roots = reader.item_children(&space, None, "", 64).await.unwrap();
    let start = visible_roots
        .entries
        .iter()
        .position(|row| row.item.id == *b)
        .unwrap();
    assert_eq!(hidden_parent_root.entries, visible_roots.entries[start..]);
    assert_eq!(hidden_parent_root.through, visible_roots.through);
    let incoming = apply(
        &writer,
        &space,
        "new-incoming",
        &[link("qb", ItemRef::Id(q.clone()), ItemRef::Id(b.clone()))],
    )
    .await;
    missing(&reader, &space, &root(b)).await;
    apply(
        &writer,
        &space,
        "unlink-incoming",
        &[ItemMutation::Unlink {
            edge_id: incoming.created_edges["qb"].clone(),
        }],
    )
    .await;
    assert_eq!(
        window(&reader, &space, &root(b), 64).await,
        hidden_parent_root
    );
    apply(
        &writer,
        &space,
        "restore-parent",
        &[ItemMutation::Restore {
            item: ItemRef::Id(p.clone()),
        }],
    )
    .await;
    missing(&reader, &space, &root(b)).await;

    // Legal identities in the wrong scope/parent are NotFound, invalid scopes remain InvalidKey.
    for other in [
        ItemSpaceKey {
            app_id: "another-app".into(),
            ..space.clone()
        },
        ItemSpaceKey {
            workspace_id: uuid::Uuid::new_v4().to_string(),
            ..space.clone()
        },
    ] {
        apply(&writer, &other, "other-space", &[create("p")]).await;
        missing(&reader, &other, &root(p)).await;
        missing(&reader, &other, &entry(p, pa)).await;
    }
    missing(&reader, &space, &root(&uuid::Uuid::new_v4().to_string())).await;
    missing(
        &reader,
        &space,
        &entry(p, &uuid::Uuid::new_v4().to_string()),
    )
    .await;
    missing(&reader, &space, &entry(q, pb)).await;
    assert_eq!(
        reader
            .item_children_window(
                &ItemSpaceKey {
                    app_id: String::new(),
                    ..space.clone()
                },
                &root(p),
                64
            )
            .await,
        Err(ItemError::InvalidKey)
    );
    apply(
        &writer,
        &space,
        "unlink-alias",
        &[ItemMutation::Unlink {
            edge_id: alias.clone(),
        }],
    )
    .await;
    missing(&reader, &space, &entry(q, alias)).await;

    reader.close().await.unwrap();
    writer.close().await.unwrap();
}
