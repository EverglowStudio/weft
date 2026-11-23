#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

fn create(index: u32) -> ItemMutation {
    let mut bytes = [0; 3584];
    let mut hash = blake3::Hasher::new();
    hash.update(&index.to_le_bytes());
    hash.finalize_xof().fill(&mut bytes);
    let payload: String = bytes.iter().map(|b| char::from(b'!' + b % 90)).collect();
    ItemMutation::Create {
        temp_id: index.to_string(),
        kind: ItemContentKind::Metadata,
        types: vec![],
        title: format!("resource-{index}"),
        properties: ItemProperties::from([("payload".into(), payload.into())]),
        file: None,
    }
}

#[derive(Debug)]
struct Shard {
    id: String,
    snapshot: usize,
    tail: usize,
    sequence: i64,
    records: usize,
}

async fn checkpoints(store: &Store) -> Vec<Shard> {
    let query = Query::select()
        .columns(
            [
                "doc_id",
                "snapshot_bytes",
                "tail_bytes",
                "checkpoint_sequence",
                "records",
            ]
            .map(Alias::new),
        )
        .from(Alias::new("weft_item_shard"))
        .to_owned();
    store
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .iter()
        .map(|r| Shard {
            id: r.try_get("", "doc_id").unwrap(),
            snapshot: r
                .try_get::<i32>("", "snapshot_bytes")
                .unwrap()
                .try_into()
                .unwrap(),
            tail: r
                .try_get::<i32>("", "tail_bytes")
                .unwrap()
                .try_into()
                .unwrap(),
            sequence: r.try_get("", "checkpoint_sequence").unwrap(),
            records: r.try_get::<i32>("", "records").unwrap().try_into().unwrap(),
        })
        .collect()
}

// This test has its own process so live document counts cannot include other tests.
#[tokio::test]
async fn large_item_allocations_bound_checkpoints_and_release_cold_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("items.db").display()
    );
    let key = ItemSpaceKey {
        app_id: "cache".into(),
        workspace_id: "bulk".into(),
    };
    let store = Store::open(&url).await.unwrap();
    let mut checkpoints_by_doc = BTreeMap::<String, BTreeSet<i64>>::new();
    for batch in 0..10 {
        let items = (batch * 512..(batch + 1) * 512)
            .map(create)
            .collect::<Vec<_>>();
        let result = store
            .item_mutate(&key, &format!("create-{batch}"), None, &items)
            .await
            .unwrap();
        assert_eq!(result.created_items.len(), 512);
        let rows = checkpoints(&store).await;
        let reusable = rows
            .iter()
            .filter(|shard| {
                shard.snapshot + 2 * shard.tail < 4 * 1024 * 1024
                    && shard.records < MAX_ITEM_SHARD_RECORDS
            })
            .count();
        assert!(
            store.item_cache_stats().resident_docs <= reusable,
            "{rows:?}"
        );
        for shard in rows {
            if shard.sequence > 0 {
                assert!(shard.snapshot < MAX_ITEM_SHARD_BYTES);
                checkpoints_by_doc
                    .entry(shard.id)
                    .or_default()
                    .insert(shard.sequence);
            }
        }
    }
    assert_eq!(store.item_cache_stats().imports, 0);
    assert!(checkpoints_by_doc.len() >= 2, "{checkpoints_by_doc:?}");
    assert!(
        checkpoints_by_doc
            .values()
            .all(|sequences| sequences.len() <= 4),
        "{checkpoints_by_doc:?}"
    );

    let rows = checkpoints(&store).await;
    let sealed = rows
        .iter()
        .find(|shard| shard.snapshot >= 4 * 1024 * 1024)
        .unwrap_or_else(|| panic!("fixture needs a byte-sealed shard: {rows:?}"));
    let query = Query::select()
        .column(Alias::new("item_id"))
        .from(Alias::new("weft_item"))
        .and_where(Expr::col(Alias::new("doc_id")).eq(sealed.id.as_str()))
        .limit(1)
        .to_owned();
    let id: Vec<u8> = store
        .connection()
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "item_id")
        .unwrap();
    let id = uuid::Uuid::from_slice(&id).unwrap().to_string();
    let updated = store
        .item_mutate(
            &key,
            "edit-sealed",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(id.clone()),
                key: "edited".into(),
                value: Some(true.into()),
            }],
        )
        .await
        .unwrap();
    store.close().await.unwrap();

    let reopened = Store::open_existing(&url).await.unwrap();
    let before = loro::global_memory_stats().live_doc_count;
    for _ in 0..4 {
        assert_eq!(reopened.item_rebuild(&key).await.unwrap(), updated.state);
        assert_eq!(
            reopened
                .item_get(&key, &id)
                .await
                .unwrap()
                .unwrap()
                .properties["edited"],
            true
        );
        let memory = loro::global_memory_stats();
        assert_eq!(memory.global_block_cache_bytes, 0);
        assert_eq!(memory.live_doc_count, before);
    }
    reopened.close().await.unwrap();
}
