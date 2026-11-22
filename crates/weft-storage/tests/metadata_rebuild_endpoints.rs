//! Rebuild agrees with live projection across independently allocated shards.
#![cfg(not(target_arch = "wasm32"))]

mod item_support;

use std::collections::BTreeSet;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Order, Query},
    },
};

const RELATION: &str = "test:rebuild-endpoint";

fn create(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: name.into(),
        properties: Default::default(),
        file: None,
    }
}

fn link(name: &str, parent: &str, child: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: RELATION.into(),
        types: vec![],
        name: String::new(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

async fn mutate(
    store: &Store,
    key: &ItemSpaceKey,
    command: &str,
    mutations: &[ItemMutation],
) -> ItemMutationResult {
    store
        .item_mutate(key, command, None, mutations)
        .await
        .unwrap()
}

async fn shards(
    store: &Store,
    key: &ItemSpaceKey,
    made: &ItemMutationResult,
    kind: ItemShardKind,
) -> BTreeSet<String> {
    store
        .item_manifest(key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap()
        .parts
        .into_iter()
        .filter(|part| part.kind == kind)
        .map(|part| part.doc_id)
        .collect()
}

async fn children(store: &Store, key: &ItemSpaceKey, parent: &str) -> Vec<ItemEntry> {
    let page = store
        .item_query(
            key,
            &ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: parent.into(),
                    relation: RELATION.into(),
                },
                predicate: ItemFilter::default().into(),
                order: vec![],
            },
            "",
            MAX_ITEM_PAGE,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries
}

// Query visibility excludes canonical tombstones. Read only their identities,
// endpoints and liveness here to ensure those independent facts also survive.
async fn edge_facts(store: &Store, key: &ItemSpaceKey) -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>, bool)> {
    let query = Query::select()
        .columns(["edge_id", "parent_id", "child_id", "alive"].map(Alias::new))
        .from(Alias::new("weft_item_edge"))
        .and_where(item_support::physical::scope(key))
        .order_by(Alias::new("edge_id"), Order::Asc)
        .to_owned();
    store
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "edge_id").unwrap(),
                row.try_get("", "parent_id").unwrap(),
                row.try_get("", "child_id").unwrap(),
                row.try_get("", "alive").unwrap(),
            )
        })
        .collect()
}

async fn assert_rebuild_matches_live(store: &Store, key: &ItemSpaceKey, ids: &[String]) {
    let state = store.item_state(key).await.unwrap();
    let edges = edge_facts(store, key).await;
    let mut items = Vec::new();
    let mut visible = Vec::new();
    for id in ids {
        items.push(store.item_get(key, id).await.unwrap());
        visible.push(children(store, key, id).await);
    }
    assert_eq!(store.item_rebuild(key).await.unwrap(), state);
    assert_eq!(edge_facts(store, key).await, edges);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(store.item_get(key, id).await.unwrap(), items[i]);
        assert_eq!(children(store, key, id).await, visible[i]);
    }
    assert_eq!(store.item_rebuild_from_genesis(key).await.unwrap(), state);
    assert_eq!(edge_facts(store, key).await, edges);
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(store.item_get(key, id).await.unwrap(), items[i]);
        assert_eq!(children(store, key, id).await, visible[i]);
    }
}

async fn contract(store: &Store) {
    let key = ItemSpaceKey {
        app_id: "rebuild-endpoint-contract".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let local_items = mutate(
        store,
        &key,
        "local-items",
        &[
            create("hub"),
            create("shared"),
            create("left"),
            create("right"),
        ],
    )
    .await;
    let hub = &local_items.created_items["hub"];
    let shared = &local_items.created_items["shared"];
    let left = &local_items.created_items["left"];
    let right = &local_items.created_items["right"];
    let local_edges = mutate(
        store,
        &key,
        "local-edges",
        &[
            link("shared-1", hub, shared),
            link("shared-2", hub, shared),
            link("self-loop", hub, hub),
            link("hidden-self-loop", shared, shared),
            link("independent", left, right),
        ],
    )
    .await;

    // A second real writer gives small, independent Item and Entry shards;
    // shard metadata is never fabricated to force rollover.
    let peer = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &peer, &key).await;
    assert_ne!(
        store.item_state(&key).await.unwrap().peer_id,
        peer.item_state(&key).await.unwrap().peer_id
    );
    let remote_items = mutate(
        &peer,
        &key,
        "remote-items",
        &[create("remote-left"), create("remote-right")],
    )
    .await;
    let remote_left = &remote_items.created_items["remote-left"];
    let remote_right = &remote_items.created_items["remote-right"];
    let remote_edges = mutate(
        &peer,
        &key,
        "remote-edges",
        &[
            link("shared-3", hub, shared),
            link("shared-4", hub, shared),
            link("remote-independent", remote_left, remote_right),
            link("remote-self-loop", remote_right, remote_right),
        ],
    )
    .await;
    item_support::forward(&peer, store, &key).await;
    peer.close().await.unwrap();
    for (local, remote, kind) in [
        (&local_items, &remote_items, ItemShardKind::Items),
        (&local_edges, &remote_edges, ItemShardKind::Entries),
    ] {
        let local = shards(store, &key, local, kind).await;
        let remote = shards(store, &key, remote, kind).await;
        assert!(!local.is_empty() && !remote.is_empty());
        assert!(local.is_disjoint(&remote));
    }

    mutate(
        store,
        &key,
        "tombstones",
        &[
            ItemMutation::Delete {
                item: ItemRef::Id(shared.clone()),
            },
            ItemMutation::Unlink {
                edge_id: local_edges.created_edges["independent"].clone(),
            },
        ],
    )
    .await;
    let visible = children(store, &key, hub).await;
    assert_eq!(visible.len(), 1);
    assert_eq!(
        visible[0].edge.as_ref().unwrap().id,
        local_edges.created_edges["self-loop"]
    );
    assert!(children(store, &key, shared).await.is_empty());
    assert!(children(store, &key, left).await.is_empty());
    assert_eq!(children(store, &key, remote_left).await.len(), 1);
    let edges = edge_facts(store, &key).await;
    assert_eq!(edges.len(), 9);
    assert_eq!(edges.iter().filter(|edge| edge.3).count(), 8);
    let mut ids = local_items
        .created_items
        .values()
        .cloned()
        .collect::<Vec<_>>();
    ids.extend(remote_items.created_items.values().cloned());
    assert_rebuild_matches_live(store, &key, &ids).await;

    // Live writes after a rebuild still run their usual projection. Restore
    // endpoint visibility without reviving an unlinked Edge, then rebuild again.
    mutate(
        store,
        &key,
        "restore-shared",
        &[
            ItemMutation::Restore {
                item: ItemRef::Id(shared.clone()),
            },
            ItemMutation::SetEdgeName {
                edge_id: remote_edges.created_edges["remote-independent"].clone(),
                name: "after-rebuild".into(),
            },
        ],
    )
    .await;
    assert_eq!(children(store, &key, hub).await.len(), 5);
    assert_eq!(children(store, &key, shared).await.len(), 1);
    assert!(children(store, &key, left).await.is_empty());
    assert_rebuild_matches_live(store, &key, &ids).await;
}

#[tokio::test]
async fn sqlite_rebuild_endpoint_projection_matches_live_across_shards() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_rebuild_endpoint_projection_matches_live_across_shards() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}
