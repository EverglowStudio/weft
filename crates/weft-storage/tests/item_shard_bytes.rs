#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeSet;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
    },
};

const BATCH_SIZE: usize = 128;
const BATCHES: usize = 12;
const REOPEN_EVERY: usize = 4;
const PAYLOAD_BYTES: usize = 14 * 1024;

fn command_id(batch: usize) -> String {
    format!("byte-batch-{batch:02}")
}

fn mutations(batch: usize) -> Vec<ItemMutation> {
    (batch * BATCH_SIZE..(batch + 1) * BATCH_SIZE)
        .map(|index| {
            // Independent deterministic data per Item: repeated padding could compress below
            // the checkpoint limit and accidentally pass with record-only allocation.
            const ALPHABET: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
            let mut hash = blake3::Hasher::new_derive_key("weft.item-shard-bytes.fixture.v1");
            hash.update(&(index as u64).to_le_bytes());
            let mut bytes = vec![0; PAYLOAD_BYTES];
            hash.finalize_xof().fill(&mut bytes);
            let payload: String = bytes
                .into_iter()
                .map(|byte| char::from(ALPHABET[usize::from(byte & 63)]))
                .collect();
            assert_eq!(payload.len(), PAYLOAD_BYTES);
            let properties = ItemProperties::from([
                ("ordinal".into(), serde_json::json!(index)),
                ("payload".into(), serde_json::Value::String(payload)),
            ]);
            assert!(serde_json::to_vec(&properties).unwrap().len() <= 16 * 1024);
            let title = format!("file-{index:04}.bin");
            assert!(title.len() <= 1024);
            // File metadata only; this contract does not publish CAS or local Ready facts.
            let content = format!("shard-file-{index:04}");
            let mutation = ItemMutation::Create {
                temp_id: format!("file-{index:04}"),
                kind: ItemContentKind::File,
                types: vec![],
                title,
                properties,
                file: Some(ItemFile {
                    hash: blake3::hash(content.as_bytes()).to_hex().to_string(),
                    size: content.len() as u64,
                    media_type: "application/octet-stream".into(),
                }),
            };
            assert!(serde_json::to_vec(&mutation).unwrap().len() <= 16 * 1024);
            mutation
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
struct ShardSnapshot {
    id: String,
    records: usize,
    bytes: usize,
    hash: Vec<u8>,
}

async fn snapshots(store: &Store, key: &ItemSpaceKey, expected_items: usize) -> Vec<ShardSnapshot> {
    let col = |table: &str, column: &str| Expr::col((Alias::new(table), Alias::new(column)));
    let query = Query::select()
        .column((Alias::new("s"), Alias::new("doc_id")))
        .column((Alias::new("s"), Alias::new("kind")))
        .column((Alias::new("s"), Alias::new("records")))
        .column((Alias::new("s"), Alias::new("snapshot_bytes")))
        .column((Alias::new("s"), Alias::new("snapshot_hash")))
        .column((Alias::new("c"), Alias::new("snapshot")))
        .from_as(Alias::new("weft_item_shard"), Alias::new("s"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_shard_checkpoint"),
            Alias::new("c"),
            Cond::all()
                .add(col("c", "app_id").eq(col("s", "app_id")))
                .add(col("c", "workspace_id").eq(col("s", "workspace_id")))
                .add(col("c", "doc_id").eq(col("s", "doc_id"))),
        )
        .and_where(col("s", "app_id").eq(key.app_id.clone()))
        .and_where(col("s", "workspace_id").eq(key.workspace_id.clone()))
        .order_by((Alias::new("s"), Alias::new("doc_id")), Order::Asc)
        .to_owned();
    let shards: Vec<_> = store
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            assert_eq!(row.try_get::<String>("", "kind").unwrap(), "items");
            let id: String = row.try_get("", "doc_id").unwrap();
            let records = usize::try_from(row.try_get::<i32>("", "records").unwrap()).unwrap();
            let bytes = usize::try_from(row.try_get::<i32>("", "snapshot_bytes").unwrap()).unwrap();
            let snapshot: Vec<u8> = row.try_get("", "snapshot").unwrap();
            let hash: Vec<u8> = row.try_get("", "snapshot_hash").unwrap();
            assert!(
                (1..=4096).contains(&records),
                "shard {id}: {records} records"
            );
            assert!(
                (1..=8 * 1024 * 1024).contains(&bytes),
                "shard {id}: {bytes} bytes"
            );
            assert_eq!(bytes, snapshot.len(), "shard {id}: checkpoint size");
            assert_eq!(
                hash.as_slice(),
                blake3::hash(&snapshot).as_bytes(),
                "shard {id}: checkpoint hash"
            );
            ShardSnapshot {
                id,
                records,
                bytes,
                hash,
            }
        })
        .collect();
    assert_eq!(
        shards.iter().map(|shard| shard.records).sum::<usize>(),
        expected_items
    );
    assert!(
        expected_items < 4096,
        "this contract must reach the byte limit first"
    );
    shards
}

fn assert_cache_bounds(store: &Store) {
    let stats = store.item_cache_stats();
    assert!(stats.resident_docs <= MAX_ITEM_CACHE_DOCS);
    assert!(stats.peak_docs <= MAX_ITEM_CACHE_DOCS);
    assert!(stats.candidate_peak_docs <= 8);
    assert!(stats.resident_encoded_bytes <= 64 * 1024 * 1024);
    assert!(stats.peak_encoded_bytes <= 64 * 1024 * 1024);
    assert!(stats.candidate_peak_encoded_bytes <= 64 * 1024 * 1024);
}

async fn assert_items_and_duplicates(
    store: &Store,
    key: &ItemSpaceKey,
    committed: &[ItemMutationResult],
) {
    let state = &committed.last().unwrap().state;
    assert_eq!(store.item_state(key).await.unwrap(), *state);
    let mut ids = BTreeSet::new();
    for (batch, original) in committed.iter().enumerate() {
        let mutations = mutations(batch);
        let retried = store
            .item_mutate(key, &command_id(batch), None, &mutations)
            .await
            .unwrap();
        let mut receipt = original.receipt.clone();
        receipt.duplicate = true;
        assert_eq!(
            retried.receipt, receipt,
            "batch {batch}: durable duplicate receipt"
        );
        assert_eq!(retried.created_items, original.created_items);
        assert_eq!(retried.created_edges, original.created_edges);
        assert_eq!(
            retried.state, *state,
            "duplicates must not advance the space"
        );
        for mutation in mutations {
            let ItemMutation::Create {
                temp_id,
                kind,
                types,
                title,
                properties,
                file,
            } = mutation
            else {
                unreachable!()
            };
            let id = original.created_items[&temp_id].clone();
            assert!(ids.insert(id.clone()), "created identities must be unique");
            let expected = Item {
                summary: ItemSummary {
                    id: id.clone(),
                    kind,
                    types,
                    title,
                    file,
                    alive: true,
                },
                properties,
                body_ref: None,
            };
            assert!(serde_json::to_vec(&expected).unwrap().len() <= 16 * 1024);
            let actual = store.item_get(key, &id).await.unwrap().unwrap();
            assert_eq!(
                actual, expected,
                "batch {batch}, {temp_id}: complete Item fidelity"
            );
        }
    }
    assert_eq!(ids.len(), committed.len() * BATCH_SIZE);
    assert_eq!(store.item_state(key).await.unwrap(), *state);
    assert_cache_bounds(store);
}

#[tokio::test]
async fn sqlite_item_shards_roll_by_bytes_before_record_limit_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("item-shard-bytes.db").display()
    );
    let key = ItemSpaceKey {
        app_id: "item-shard-bytes".into(),
        workspace_id: "byte-rollover-contract".into(),
    };
    let mut store = Store::open(&url).await.unwrap();
    let mut committed = Vec::new();
    for batch in 0..BATCHES {
        let mutations = mutations(batch);
        let command = command_id(batch);
        assert_eq!(mutations.len(), BATCH_SIZE);
        assert!(mutations.len() <= 1024);
        let command_bytes =
            serde_json::to_vec(&(&key, &command, None::<&[ItemPeerVersion]>, &mutations))
                .unwrap()
                .len();
        assert!(command_bytes <= 4 * 1024 * 1024);
        // No smaller batches, shortened properties, or Capacity fallback: this exact
        // admitted command must commit all 128 Items with their original payloads.
        let result = store
            .item_mutate(&key, &command, None, &mutations)
            .await
            .unwrap_or_else(|error| {
                panic!("batch {batch} ({command_bytes} bytes) failed: {error:?}")
            });
        assert!(result.receipt.durable && result.receipt.applied);
        assert!(!result.receipt.duplicate);
        assert_eq!(result.created_items.len(), BATCH_SIZE);
        assert!(result.created_edges.is_empty());
        assert_eq!(result.state.item_count, ((batch + 1) * BATCH_SIZE) as u64);
        assert_eq!(result.state.edge_count, 0);
        assert_eq!(result.state.pending, 0);
        assert_eq!(result.state.head, (batch + 1) as u64);
        assert_eq!(result.state.change_head, (batch + 1) as u64);
        assert_eq!(result.receipt.sequence, (batch + 1) as u64);
        assert_cache_bounds(&store);
        committed.push(result);

        if committed.len().is_multiple_of(REOPEN_EVERY) {
            store.item_checkpoint(&key).await.unwrap();
            let before = snapshots(&store, &key, committed.len() * BATCH_SIZE).await;
            if committed.len() >= 8 {
                assert!(
                    before.len() > 1,
                    "byte pressure must allocate multiple Item shards"
                );
                assert!(
                    before.iter().map(|shard| shard.bytes).sum::<usize>() > 8 * 1024 * 1024,
                    "fixture must exceed one real encoded checkpoint, even after compression"
                );
            }
            store.close().await.unwrap();
            store = Store::open_existing(&url).await.unwrap();
            assert_eq!(store.item_cache_stats().resident_docs, 0);
            assert_eq!(
                snapshots(&store, &key, committed.len() * BATCH_SIZE).await,
                before
            );
            assert_items_and_duplicates(&store, &key, &committed).await;
            assert_eq!(
                snapshots(&store, &key, committed.len() * BATCH_SIZE).await,
                before,
                "reopen and duplicate commands must preserve every checkpoint"
            );
            // The next four batches continue through the public API with a fresh cache.
        }
    }
    assert_eq!(committed.len(), BATCHES);
    store.close().await.unwrap();
}
