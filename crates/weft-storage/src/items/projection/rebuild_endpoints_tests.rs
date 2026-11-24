//! The bounded positive cache uses real canonical rows and a locked transaction.
use super::*;
use crate::Store;

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "rebuild-endpoint-cache".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

async fn contract(store: &Store) {
    let key = key();
    let mut ids = Vec::new();
    // Public mutations create valid canonical rows and their raw history. The
    // capacity check needs no altered shard metadata or corrupt SQL fixture.
    for start in (0..=MAX_REBUILD_ENDPOINTS).step_by(MAX_ITEM_MUTATIONS) {
        let end = (start + MAX_ITEM_MUTATIONS).min(MAX_REBUILD_ENDPOINTS + 1);
        let mutations = (start..end)
            .map(|i| ItemMutation::Create {
                temp_id: format!("node-{i}"),
                kind: ItemContentKind::Metadata,
                types: vec![],
                title: String::new(),
                properties: Default::default(),
                file: None,
            })
            .collect::<Vec<_>>();
        let made = store
            .item_mutate(&key, &format!("seed-{start}"), None, &mutations)
            .await
            .unwrap();
        ids.extend((start..end).map(|i| made.created_items[&format!("node-{i}")].clone()));
    }
    store
        .item_mutate(
            &key,
            "tombstone",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(ids[0].clone()),
            }],
        )
        .await
        .unwrap();
    assert!(
        !store
            .item_get(&key, &ids[0])
            .await
            .unwrap()
            .unwrap()
            .summary
            .alive
    );

    let tx = persistence::begin(store).await.unwrap();
    persistence::lock_space(&tx, &key).await.unwrap();
    let space_id = physical_keys::ensure_space(&tx, &key).await.unwrap();
    let mut endpoints = RebuildEndpoints::default();
    let missing = uuid::Uuid::now_v7().to_string();
    for _ in 0..2 {
        assert_eq!(
            endpoints.require(&tx, space_id, &missing).await,
            Err(ItemError::InvalidBatch)
        );
    }
    assert!(endpoints.present.is_empty());
    assert_eq!(
        endpoints.require(&tx, space_id, "not-a-uuid").await,
        Err(ItemError::InvalidKey)
    );

    for id in ids.iter().take(MAX_REBUILD_ENDPOINTS - 1) {
        endpoints.require(&tx, space_id, id).await.unwrap();
    }
    assert_eq!(endpoints.present.len(), MAX_REBUILD_ENDPOINTS - 1);
    endpoints.require(&tx, space_id, &ids[0]).await.unwrap();
    assert_eq!(endpoints.present.len(), MAX_REBUILD_ENDPOINTS - 1);
    endpoints
        .require(&tx, space_id, &ids[MAX_REBUILD_ENDPOINTS - 1])
        .await
        .unwrap();
    assert_eq!(endpoints.present.len(), MAX_REBUILD_ENDPOINTS);

    // A positive endpoint beyond the limit remains queryable without eviction
    // or growth; previously admitted identities (including tombstones) remain.
    let overflow = &ids[MAX_REBUILD_ENDPOINTS];
    for _ in 0..2 {
        endpoints.require(&tx, space_id, overflow).await.unwrap();
        endpoints.require(&tx, space_id, &ids[0]).await.unwrap();
    }
    assert_eq!(endpoints.present.len(), MAX_REBUILD_ENDPOINTS);
    assert!(
        !endpoints
            .present
            .contains_key(&crdt::node_id(overflow).unwrap())
    );
    assert!(
        endpoints
            .present
            .contains_key(&crdt::node_id(&ids[0]).unwrap())
    );
    assert_eq!(
        endpoints.require(&tx, space_id, &missing).await,
        Err(ItemError::InvalidBatch)
    );
    drop(endpoints);
    db!(tx.rollback()).unwrap();

    // A fresh rebuild context in another space cannot accept these identities.
    let other = ItemSpaceKey {
        workspace_id: uuid::Uuid::now_v7().to_string(),
        ..key
    };
    let tx = persistence::begin(store).await.unwrap();
    persistence::lock_space(&tx, &other).await.unwrap();
    let other_id = physical_keys::ensure_space(&tx, &other).await.unwrap();
    let mut endpoints = RebuildEndpoints::default();
    assert_eq!(
        endpoints.require(&tx, other_id, &ids[0]).await,
        Err(ItemError::InvalidBatch)
    );
    assert!(endpoints.present.is_empty());
    db!(tx.rollback()).unwrap();
}

#[tokio::test]
async fn sqlite_rebuild_endpoint_cache_is_bounded_and_checks_misses() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_rebuild_endpoint_cache_is_bounded_and_checks_misses() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    contract(&store).await;
    store.close().await.unwrap();
}
