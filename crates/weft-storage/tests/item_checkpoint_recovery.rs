#![cfg(not(target_arch = "wasm32"))]
mod item_support;

use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, process::Command};
use weft_storage::{
    Store,
    items::*,
    lock_file_lifecycle,
    sea_orm::{ConnectionTrait, DbBackend, Statement, TransactionTrait},
};

fn space_key(workspace: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "stage3-checkpoint-recovery".into(),
        workspace_id: workspace.into(),
    }
}

fn sqlite_url(path: &Path) -> String {
    format!("sqlite://{}?mode=rwc", path.display())
}

async fn query_i64(store: &Store, sql: &str) -> i64 {
    store
        .connection()
        .query_one_raw(Statement::from_string(DbBackend::Sqlite, sql.to_owned()))
        .await
        .unwrap()
        .unwrap()
        .try_get_by_index::<i64>(0)
        .unwrap()
}

async fn shard_tail_summary(store: &Store, key: &ItemSpaceKey) -> (i64, i64, i64, i64) {
    let row = store
        .connection()
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT COALESCE(SUM(tail_batches), 0), COALESCE(SUM(tail_bytes), 0), \
             COALESCE(SUM(CASE WHEN checkpoint_sequence > 0 THEN 1 ELSE 0 END), 0), COUNT(*) \
             FROM weft_item_shard WHERE app_id = ? AND workspace_id = ?",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await
        .unwrap()
        .unwrap();
    (
        row.try_get_by_index::<i64>(0).unwrap(),
        row.try_get_by_index::<i64>(1).unwrap(),
        row.try_get_by_index::<i64>(2).unwrap(),
        row.try_get_by_index::<i64>(3).unwrap(),
    )
}

async fn vacuum_copy(store: &Store, dest: &Path) {
    let escaped = dest.to_string_lossy().replace('\'', "''");
    store
        .connection()
        .execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            format!("VACUUM INTO '{escaped}'"),
        ))
        .await
        .unwrap();
}

fn create_item(temp_id: &str, title: &str, extra: Value) -> ItemMutation {
    let mut properties = ItemProperties::new();
    properties.insert("payload".into(), extra);
    ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::Metadata,
        types: vec!["test:note".into()],
        title: title.into(),
        properties,
        file: None,
    }
}

#[tokio::test]
async fn conditional_checkpoint_triggers_sync_close_and_corruption_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("policy.sqlite");
    let key = space_key("policy");

    let store = Store::open(&sqlite_url(&db_path)).await.unwrap();
    store.set_item_checkpoint_policy(ItemCheckpointPolicy {
        max_tail_batches: 4,
        max_tail_bytes: 16 * 1024 * 1024,
    });

    let mut created_ids = Vec::new();
    for step in 1..=3usize {
        let res = store
            .item_mutate(
                &key,
                &format!("batch-{step}"),
                None,
                &[create_item(
                    "item",
                    &format!("Item {step}"),
                    json!({"step": step}),
                )],
            )
            .await
            .unwrap();
        created_ids.push(res.created_items["item"].clone());
        let (tail_batches, tail_bytes, checkpointed, shards) =
            shard_tail_summary(&store, &key).await;
        assert_eq!(shards, 1);
        assert_eq!(tail_batches, step as i64);
        assert!(tail_bytes > 0);
        assert_eq!(checkpointed, 0);
        assert_eq!(
            query_i64(&store, "SELECT COUNT(*) FROM weft_item_shard_checkpoint").await,
            0
        );
        assert_eq!(
            query_i64(&store, "SELECT COUNT(*) FROM weft_item_shard_tail").await,
            step as i64
        );
    }

    // 4th batch hits max_tail_batches == 4 and flushes checkpoint cleanly.
    store
        .item_mutate(
            &key,
            "batch-4",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(created_ids[0].clone()),
                title: "Item 1 checkpointed".into(),
            }],
        )
        .await
        .unwrap();
    let (tail_batches, tail_bytes, checkpointed, shards) = shard_tail_summary(&store, &key).await;
    assert_eq!(shards, 1);
    assert_eq!(tail_batches, 0);
    assert_eq!(tail_bytes, 0);
    assert_eq!(checkpointed, 1);
    assert_eq!(
        query_i64(&store, "SELECT COUNT(*) FROM weft_item_shard_checkpoint").await,
        1
    );
    assert_eq!(
        query_i64(&store, "SELECT COUNT(*) FROM weft_item_shard_tail").await,
        0
    );

    // 5th batch leaves 1 live tail. Snapshot before close to simulate crash / live tail copy.
    store
        .item_mutate(
            &key,
            "batch-5",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(created_ids[1].clone()),
                title: "Item 2 tail".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(shard_tail_summary(&store, &key).await.0, 1);

    let live_copy = dir.path().join("live_tail_copy.sqlite");
    vacuum_copy(&store, &live_copy).await;

    // Read-only open + reads + clean close must NOT checkpoint live tails.
    let ro = Store::open_existing(&format!("sqlite://{}", live_copy.display()))
        .await
        .unwrap();
    Store::check_offline(ro.connection()).await.unwrap();
    assert_eq!(
        ro.item_get(&key, &created_ids[1])
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "Item 2 tail"
    );
    ro.close().await.unwrap();

    let verify_ro = Store::open_existing(&format!("sqlite://{}", live_copy.display()))
        .await
        .unwrap();
    assert_eq!(shard_tail_summary(&verify_ro, &key).await.0, 1);
    assert_eq!(
        query_i64(&verify_ro, "SELECT COUNT(*) FROM weft_item_shard_tail").await,
        1
    );
    verify_ro.close().await.unwrap();

    // Clean close on the writer store MUST flush dirty shards to checkpoint.
    store.close().await.unwrap();
    let reopened = Store::open_existing(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    Store::check_offline(reopened.connection()).await.unwrap();
    assert_eq!(shard_tail_summary(&reopened, &key).await.0, 0);
    assert_eq!(
        query_i64(&reopened, "SELECT COUNT(*) FROM weft_item_shard_tail").await,
        0
    );

    // Byte-threshold policy flushes immediately when tail_bytes >= max_tail_bytes.
    reopened.set_item_checkpoint_policy(ItemCheckpointPolicy {
        max_tail_batches: 64,
        max_tail_bytes: 256,
    });
    reopened
        .item_mutate(
            &key,
            "batch-byte-threshold",
            None,
            &[create_item(
                "big",
                "Big payload",
                json!({"blob": "x".repeat(600)}),
            )],
        )
        .await
        .unwrap();
    assert_eq!(shard_tail_summary(&reopened, &key).await.0, 0);

    // Explicit item_checkpoint flushes live tails and returns count.
    reopened.set_item_checkpoint_policy(ItemCheckpointPolicy::default());
    reopened
        .item_mutate(
            &key,
            "batch-explicit-tail",
            None,
            &[ItemMutation::SetTitle {
                item: ItemRef::Id(created_ids[2].clone()),
                title: "Item 3 explicit".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(shard_tail_summary(&reopened, &key).await.0, 1);
    assert_eq!(reopened.item_checkpoint(&key).await.unwrap(), 1);
    assert_eq!(shard_tail_summary(&reopened, &key).await.0, 0);

    // Sync receive (both direct and out-of-order recovery) must mark dirty shards and flush on close.
    let direct_path = dir.path().join("sync_direct.sqlite");
    let direct = Store::open(&sqlite_url(&direct_path)).await.unwrap();
    item_support::forward(&reopened, &direct, &key).await;
    assert!(shard_tail_summary(&direct, &key).await.0 > 0);
    direct.close().await.unwrap();
    let direct_check = Store::open_existing(&format!("sqlite://{}", direct_path.display()))
        .await
        .unwrap();
    Store::check_offline(direct_check.connection())
        .await
        .unwrap();
    assert_eq!(shard_tail_summary(&direct_check, &key).await.0, 0);
    direct_check.close().await.unwrap();

    let ooo_path = dir.path().join("sync_ooo.sqlite");
    let ooo = Store::open(&sqlite_url(&ooo_path)).await.unwrap();
    let page = reopened.item_page(&key, None, 0, 64).await.unwrap();
    assert!(page.entries.len() >= 2);
    // Deliver batches in reverse order so earlier ones wait in pending inbox and apply via recovery_round.
    for batch in page.entries.iter().rev() {
        item_support::transfer(&reopened, &ooo, &key, &batch.manifest).await;
    }
    let mut ooo_state = ooo.item_state(&key).await.unwrap();
    for _ in 0..=page.entries.len() {
        if ooo_state.pending == 0 {
            break;
        }
        ooo_state = ooo
            .item_recover(&key, MAX_ITEM_RECOVERY_OPERATIONS)
            .await
            .unwrap();
    }
    assert_eq!(ooo_state.pending, 0);
    assert!(shard_tail_summary(&ooo, &key).await.0 > 0);
    ooo.close().await.unwrap();
    let ooo_check = Store::open_existing(&format!("sqlite://{}", ooo_path.display()))
        .await
        .unwrap();
    Store::check_offline(ooo_check.connection()).await.unwrap();
    assert_eq!(shard_tail_summary(&ooo_check, &key).await.0, 0);
    ooo_check.close().await.unwrap();
    reopened.close().await.unwrap();

    // Corrupted checkpoint bytes must fail closed with ItemError::Schema.
    let bad_ckpt_path = dir.path().join("bad_checkpoint.sqlite");
    std::fs::copy(&live_copy, &bad_ckpt_path).unwrap();
    let bad_ckpt = Store::open_existing(&format!("sqlite://{}", bad_ckpt_path.display()))
        .await
        .unwrap();
    bad_ckpt
        .connection()
        .execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "UPDATE weft_item_shard_checkpoint SET snapshot = X'deadbeef'".to_owned(),
        ))
        .await
        .unwrap();
    assert_eq!(
        bad_ckpt
            .item_mutate(
                &key,
                "after-bad-ckpt",
                None,
                &[ItemMutation::SetTitle {
                    item: ItemRef::Id(created_ids[0].clone()),
                    title: "should fail".into(),
                }],
            )
            .await,
        Err(ItemError::Schema)
    );
    bad_ckpt.close().await.unwrap();

    // Corrupted live tail fragment bytes must fail closed with ItemError::Schema.
    let bad_tail_path = dir.path().join("bad_tail.sqlite");
    std::fs::copy(&live_copy, &bad_tail_path).unwrap();
    let bad_tail = Store::open_existing(&format!("sqlite://{}", bad_tail_path.display()))
        .await
        .unwrap();
    bad_tail
        .connection()
        .execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "UPDATE weft_item_fragment_chunk SET raw = zeroblob(length(raw)) \
             WHERE batch_id IN (SELECT batch_id FROM weft_item_shard_tail)"
                .to_owned(),
        ))
        .await
        .unwrap();
    assert_eq!(
        bad_tail
            .item_mutate(
                &key,
                "after-bad-tail",
                None,
                &[ItemMutation::SetTitle {
                    item: ItemRef::Id(created_ids[0].clone()),
                    title: "should fail".into(),
                }],
            )
            .await,
        Err(ItemError::Schema)
    );
    bad_tail.close().await.unwrap();

    // Missing tail row while shard.tail_batches > 0 must fail closed with ItemError::Schema.
    let missing_tail_path = dir.path().join("missing_tail.sqlite");
    std::fs::copy(&live_copy, &missing_tail_path).unwrap();
    let missing_tail = Store::open_existing(&format!("sqlite://{}", missing_tail_path.display()))
        .await
        .unwrap();
    missing_tail
        .connection()
        .execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            "DELETE FROM weft_item_shard_tail".to_owned(),
        ))
        .await
        .unwrap();
    assert_eq!(
        missing_tail
            .item_mutate(
                &key,
                "after-missing-tail",
                None,
                &[ItemMutation::SetTitle {
                    item: ItemRef::Id(created_ids[0].clone()),
                    title: "should fail".into(),
                }],
            )
            .await,
        Err(ItemError::Schema)
    );
    missing_tail.close().await.unwrap();
}

struct SplitMix64(u64);
impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    fn range(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

async fn load_live_ids(
    store: &Store,
    key: &ItemSpaceKey,
) -> (Vec<String>, Vec<String>, Vec<(String, String)>) {
    let item_rows = store
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT lower(hex(item_id)), alive FROM weft_item i \
             JOIN weft_item_space_key k ON k.space_id = i.space_id \
             WHERE k.app_id = ? AND k.workspace_id = ? ORDER BY item_id ASC",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await
        .unwrap();
    let mut alive_items = Vec::new();
    let mut dead_items = Vec::new();
    for row in item_rows {
        let hex_id: String = row.try_get_by_index(0).unwrap();
        let alive: i64 = row.try_get_by_index(1).unwrap();
        let id = uuid::Uuid::parse_str(&hex_id).unwrap().to_string();
        if alive != 0 {
            alive_items.push(id);
        } else {
            dead_items.push(id);
        }
    }
    let edge_rows = store
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT lower(hex(edge_id)), lower(hex(parent_id)) FROM weft_item_edge e \
             JOIN weft_item_space_key k ON k.space_id = e.space_id \
             WHERE k.app_id = ? AND k.workspace_id = ? AND e.alive = 1 ORDER BY edge_id ASC",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await
        .unwrap();
    let mut alive_edges = Vec::new();
    for row in edge_rows {
        let edge_hex: String = row.try_get_by_index(0).unwrap();
        let parent_hex: String = row.try_get_by_index(1).unwrap();
        alive_edges.push((
            uuid::Uuid::parse_str(&edge_hex).unwrap().to_string(),
            uuid::Uuid::parse_str(&parent_hex).unwrap().to_string(),
        ));
    }
    (alive_items, dead_items, alive_edges)
}

async fn projection_digest(store: &Store, key: &ItemSpaceKey) -> String {
    let (alive_items, dead_items, _) = load_live_ids(store, key).await;
    let mut all_ids = alive_items;
    all_ids.extend(dead_items);
    all_ids.sort();
    let mut hasher = blake3::Hasher::new();
    let state = store.item_state(key).await.unwrap();
    hasher.update(serde_json::to_string(&state).unwrap().as_bytes());
    for id in &all_ids {
        if let Some(detail) = store.item_get(key, id).await.unwrap() {
            hasher.update(serde_json::to_string(&detail).unwrap().as_bytes());
        }
    }
    let edge_rows = store
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            "SELECT lower(hex(edge_id)), lower(hex(parent_id)), lower(hex(child_id)), relation_id, name, \
             position, alive, types, properties \
             FROM weft_item_edge e JOIN weft_item_space_key k ON k.space_id = e.space_id \
             WHERE k.app_id = ? AND k.workspace_id = ? ORDER BY edge_id ASC",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await
        .unwrap();
    for row in edge_rows {
        for col_idx in 0..9 {
            if let Ok(text) = row.try_get_by_index::<String>(col_idx) {
                hasher.update(text.as_bytes());
            } else if let Ok(num) = row.try_get_by_index::<i64>(col_idx) {
                hasher.update(&num.to_le_bytes());
            } else if let Ok(bytes) = row.try_get_by_index::<Vec<u8>>(col_idx) {
                hasher.update(&bytes);
            }
            hasher.update(b"|");
        }
    }
    hasher.finalize().to_hex().to_string()
}

async fn run_crash_batches(db_path: &Path, start_batch: usize, end_batch: usize) {
    let key = space_key("crash-1000");
    let store = Store::open(&sqlite_url(db_path)).await.unwrap();
    let (mut alive_items, mut dead_items, mut alive_edges) = load_live_ids(&store, &key).await;
    let mut parents: Vec<String> = if alive_items.len() >= 4 {
        alive_items[..4].to_vec()
    } else {
        Vec::new()
    };
    if parents.is_empty() {
        let seed_mutations: Vec<ItemMutation> = (0..4)
            .map(|idx| ItemMutation::Create {
                temp_id: format!("root-{idx}"),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: format!("Root {idx}"),
                properties: ItemProperties::from([("root_idx".into(), json!(idx))]),
                file: None,
            })
            .collect();
        let res = store
            .item_mutate(&key, "seed-roots", None, &seed_mutations)
            .await
            .unwrap();
        for idx in 0..4 {
            let id = res.created_items[&format!("root-{idx}")].clone();
            parents.push(id.clone());
            alive_items.push(id);
        }
    }
    let root_set: BTreeSet<String> = parents.iter().cloned().collect();

    for batch_idx in start_batch..=end_batch {
        let mut rng = SplitMix64(0x5a31_9911_u64.wrapping_add(batch_idx as u64 * 17));
        let cmd = format!("crash-batch-{batch_idx:04}");
        let op = rng.range(8);
        let mutations: Vec<ItemMutation> = match op {
            0 | 1 => {
                let parent = parents[rng.range(parents.len())].clone();
                vec![
                    create_item(
                        "new-item",
                        &format!("Work {batch_idx}"),
                        json!({"batch": batch_idx, "tags": ["a", "b"]}),
                    ),
                    ItemMutation::Link {
                        temp_id: "new-edge".into(),
                        parent: ItemRef::Id(parent),
                        child: ItemRef::Temp("new-item".into()),
                        relation: DIRECTORY_RELATION.into(),
                        types: vec![],
                        name: format!("work-{batch_idx}.bin"),
                        properties: ItemProperties::from([("ord".into(), json!(batch_idx))]),
                        order: ItemOrderTarget::End,
                    },
                ]
            }
            2 if alive_items.len() > parents.len() => {
                let non_roots: Vec<&String> = alive_items
                    .iter()
                    .filter(|id| !root_set.contains(*id))
                    .collect();
                let target = non_roots[rng.range(non_roots.len())].clone();
                vec![
                    ItemMutation::SetTitle {
                        item: ItemRef::Id(target.clone()),
                        title: format!("Edited {batch_idx}"),
                    },
                    ItemMutation::EditProperties {
                        item: ItemRef::Id(target),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: vec![],
                            key: "rev".into(),
                            value: ItemPropertyValue::Json(json!(batch_idx)),
                        }],
                    },
                ]
            }
            3 if !alive_edges.is_empty() => {
                let (edge_id, _) = alive_edges[rng.range(alive_edges.len())].clone();
                let next_parent = parents[rng.range(parents.len())].clone();
                vec![
                    ItemMutation::MoveEdge {
                        edge_id: edge_id.clone(),
                        parent: ItemRef::Id(next_parent),
                        order: if batch_idx % 2 == 0 {
                            ItemOrderTarget::Start
                        } else {
                            ItemOrderTarget::End
                        },
                    },
                    ItemMutation::EditEdgeProperties {
                        edge_id,
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: vec![],
                            key: "moved_at".into(),
                            value: ItemPropertyValue::Json(json!(batch_idx)),
                        }],
                    },
                ]
            }
            4 if !alive_edges.is_empty() => {
                let (edge_id, _) = alive_edges[rng.range(alive_edges.len())].clone();
                vec![ItemMutation::SetEdgeName {
                    edge_id,
                    name: format!("renamed-{batch_idx}.bin"),
                }]
            }
            5 if alive_edges.len() > 8 => {
                let idx = rng.range(alive_edges.len());
                let (edge_id, _) = alive_edges.remove(idx);
                vec![ItemMutation::Unlink { edge_id }]
            }
            6 if alive_items.len() > parents.len() + 8 => {
                let non_roots: Vec<String> = alive_items
                    .iter()
                    .filter(|id| !root_set.contains(*id))
                    .cloned()
                    .collect();
                let target = non_roots[rng.range(non_roots.len())].clone();
                alive_items.retain(|id| id != &target);
                dead_items.push(target.clone());
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(target),
                }]
            }
            7 if !dead_items.is_empty() => {
                let target = dead_items.remove(rng.range(dead_items.len()));
                alive_items.push(target.clone());
                vec![ItemMutation::Restore {
                    item: ItemRef::Id(target),
                }]
            }
            _ => vec![create_item(
                "fallback-item",
                &format!("Fallback {batch_idx}"),
                json!({"batch": batch_idx}),
            )],
        };
        let res = store
            .item_mutate(&key, &cmd, None, &mutations)
            .await
            .unwrap();
        assert!(res.receipt.applied && res.receipt.durable);
        for created in res.created_items.values() {
            if !alive_items.contains(created) {
                alive_items.push(created.clone());
            }
        }
        if let Some(edge_id) = res.created_edges.get("new-edge") {
            let parent = match mutations.get(1) {
                Some(ItemMutation::Link {
                    parent: ItemRef::Id(parent),
                    ..
                }) => parent.clone(),
                _ => parents[0].clone(),
            };
            alive_edges.push((edge_id.clone(), parent));
        }
    }
}

#[tokio::test]
async fn crash_recovery_child_worker() {
    let Ok(db) = std::env::var("WEFT_CRASH_DB") else {
        return;
    };
    let start: usize = std::env::var("WEFT_CRASH_START_BATCH")
        .unwrap()
        .parse()
        .unwrap();
    let end: usize = std::env::var("WEFT_CRASH_END_BATCH")
        .unwrap()
        .parse()
        .unwrap();
    let should_abort = std::env::var("WEFT_CRASH_ABORT").as_deref() == Ok("1");
    run_crash_batches(Path::new(&db), start, end).await;
    if should_abort {
        // Simulate an ungraceful process hard-kill: no Store::close(), no checkpoint flush.
        std::process::abort();
    }
}

#[tokio::test]
async fn random_mixed_1000_batches_with_20_hard_kills_preserves_vv_state_and_projection() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("crash_1000.sqlite");
    let key = space_key("crash-1000");
    let exe = std::env::current_exe().unwrap();

    // Pick 20 distinct deterministic kill points across 1..=1000 (ensuring kill at 1000 too).
    let mut rng = SplitMix64(0xc0de_3100_2026);
    let mut kill_points = BTreeSet::new();
    kill_points.insert(1000usize);
    while kill_points.len() < 20 {
        let point = 1 + rng.range(999);
        kill_points.insert(point);
    }
    let kill_points: Vec<usize> = kill_points.into_iter().collect();
    assert_eq!(kill_points.len(), 20);

    let mut start_batch = 1usize;
    let mut kills_with_live_tails = 0usize;
    let mut previous_change_head = 0u64;

    for (kill_index, &kill_at) in kill_points.iter().enumerate() {
        let status = Command::new(&exe)
            .arg("--exact")
            .arg("crash_recovery_child_worker")
            .arg("--nocapture")
            .env("WEFT_CRASH_DB", &db_path)
            .env("WEFT_CRASH_START_BATCH", start_batch.to_string())
            .env("WEFT_CRASH_END_BATCH", kill_at.to_string())
            .env("WEFT_CRASH_ABORT", "1")
            .status()
            .unwrap();
        assert!(
            !status.success(),
            "kill #{kill_index} child must terminate via abort()"
        );

        let inspect = Store::open_existing(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        Store::check_offline(inspect.connection()).await.unwrap();
        let state = inspect.item_state(&key).await.unwrap();
        let expected_head = (kill_at + 1) as u64; // +1 for seed-roots
        assert_eq!(state.head, expected_head);
        assert_eq!(state.change_head, expected_head);
        assert!(state.change_head > previous_change_head);
        assert_eq!(state.pending, 0);
        assert_eq!(
            state
                .applied_version
                .iter()
                .map(|v| v.counter as u64)
                .sum::<u64>(),
            expected_head
        );
        let (tail_batches, _, _, _) = shard_tail_summary(&inspect, &key).await;
        if tail_batches > 0 {
            kills_with_live_tails += 1;
        }
        // Read-only close leaves live tails untouched for the next crashing writer to continue.
        inspect.close().await.unwrap();
        previous_change_head = state.change_head;
        start_batch = kill_at + 1;
    }

    assert!(
        kills_with_live_tails >= 10,
        "expected live tails across crash points, got {kills_with_live_tails}"
    );

    // Final verification after all 1,000 batches and 20 hard-kills:
    // Projection + state must match full from-genesis rebuild 100%.
    let verify = Store::open_existing(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    Store::check_offline(verify.connection()).await.unwrap();
    let pre_rebuild_state = verify.item_state(&key).await.unwrap();
    assert_eq!(pre_rebuild_state.head, 1001);
    assert_eq!(pre_rebuild_state.change_head, 1001);
    let pre_rebuild_digest = projection_digest(&verify, &key).await;
    let genesis_state = verify.item_rebuild_from_genesis(&key).await.unwrap();
    assert_eq!(genesis_state, pre_rebuild_state);
    let genesis_digest = projection_digest(&verify, &key).await;
    assert_eq!(genesis_digest, pre_rebuild_digest);
    let checkpoint_state = verify.item_rebuild(&key).await.unwrap();
    assert_eq!(checkpoint_state, pre_rebuild_state);
    let checkpoint_digest = projection_digest(&verify, &key).await;
    assert_eq!(checkpoint_digest, pre_rebuild_digest);

    // Explicit checkpoint + close must flush remaining live tails cleanly.
    verify.item_checkpoint(&key).await.unwrap();
    assert_eq!(shard_tail_summary(&verify, &key).await.0, 0);
    Store::check_offline(verify.connection()).await.unwrap();
    verify.close().await.unwrap();
}

#[tokio::test]
async fn external_tx_checkpoint_rollback_still_flushes_committed_tails_on_close() {
    let dir = tempfile::tempdir().unwrap();
    let key = space_key("external-tx-checkpoint-rollback");

    // Control vs rollback at the default 64-batch checkpoint threshold:
    // batch 1..=63 commit, batch 64 runs in a caller-owned tx triggering checkpoint (tail=0)
    // and then rolls back. Clean writer close must flush the 63 committed tail batches to 0,
    // while a separate read-only close must leave live tails intact.
    for (name, rollback_64th, via_external_tx) in [
        ("control-63-commit", false, false),
        ("rollback-64-checkpoint-after-item-mutate", true, false),
        ("rollback-64-checkpoint-after-external-tx", true, true),
    ] {
        let db_path = dir.path().join(format!("{name}.sqlite3"));
        let url = sqlite_url(&db_path);
        let store = Store::open(&url).await.unwrap();
        let created = store
            .item_mutate(
                &key,
                "batch-1",
                None,
                &[ItemMutation::Create {
                    temp_id: "note".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: "title-1".into(),
                    properties: ItemProperties::new(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let note = created.created_items["note"].clone();
        for index in 2..=63u32 {
            let cmd = format!("batch-{index}");
            let mutation = [ItemMutation::SetTitle {
                item: ItemRef::Id(note.clone()),
                title: format!("title-{index}"),
            }];
            if via_external_tx {
                let tx = store.connection().begin().await.unwrap();
                lock_file_lifecycle(&tx).await.unwrap();
                store
                    .item_mutate_in_transaction(&tx, &key, &cmd, None, &mutation)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            } else {
                store
                    .item_mutate(&key, &cmd, None, &mutation)
                    .await
                    .unwrap();
            }
        }
        let (committed_tail_before, _, _, _) = shard_tail_summary(&store, &key).await;
        assert_eq!(committed_tail_before, 63, "{name}");

        // Verify a read-only Store opening and closing before the writer closes leaves
        // all 63 live tail batches untouched.
        let reader = Store::open_existing(&url).await.unwrap();
        assert_eq!(reader.item_state(&key).await.unwrap().head, 63);
        assert_eq!(shard_tail_summary(&reader, &key).await.0, 63, "{name}");
        reader.close().await.unwrap();
        assert_eq!(shard_tail_summary(&store, &key).await.0, 63, "{name}");

        if rollback_64th {
            let tx = store.connection().begin().await.unwrap();
            lock_file_lifecycle(&tx).await.unwrap();
            store
                .item_mutate_in_transaction(
                    &tx,
                    &key,
                    "batch-64",
                    None,
                    &[ItemMutation::SetTitle {
                        item: ItemRef::Id(note.clone()),
                        title: "title-64".into(),
                    }],
                )
                .await
                .unwrap();
            let in_tx_tail: i64 = tx
                .query_one_raw(Statement::from_string(
                    DbBackend::Sqlite,
                    "SELECT COALESCE(SUM(tail_batches), 0) FROM weft_item_shard",
                ))
                .await
                .unwrap()
                .unwrap()
                .try_get_by_index(0)
                .unwrap();
            assert_eq!(
                in_tx_tail, 0,
                "{name}: 64th batch must trigger checkpoint in tx"
            );
            tx.rollback().await.unwrap();
            assert_eq!(shard_tail_summary(&store, &key).await.0, 63, "{name}");
        }

        store.close().await.unwrap();

        let reopened = Store::open_existing(&url).await.unwrap();
        let (tail_after_close, tail_bytes_after_close, checkpointed_shards, total_shards) =
            shard_tail_summary(&reopened, &key).await;
        assert_eq!(
            tail_after_close, 0,
            "{name}: writer close must flush committed tails"
        );
        assert_eq!(tail_bytes_after_close, 0, "{name}");
        assert_eq!(checkpointed_shards, total_shards, "{name}");
        assert_eq!(total_shards, 1, "{name}");
        assert_eq!(
            query_i64(&reopened, "SELECT COUNT(*) FROM weft_item_shard_tail").await,
            0,
            "{name}: tail rows must be pruned after writer close"
        );
        let state = reopened.item_state(&key).await.unwrap();
        assert_eq!(state.head, 63, "{name}");
        assert_eq!(state.change_head, 63, "{name}");
        assert_eq!(
            reopened
                .item_get(&key, &note)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "title-63",
            "{name}"
        );
        Store::check_offline(reopened.connection()).await.unwrap();
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn rebuild_sigkill_child_worker() {
    let Ok(db) = std::env::var("WEFT_REBUILD_SIGKILL_DB") else {
        return;
    };
    let key = space_key("rebuild-sigkill");
    let store = Store::open_existing(&format!("sqlite://{db}"))
        .await
        .unwrap();
    let _ = store.item_rebuild(&key).await;
}

#[tokio::test]
async fn rebuild_sigkill_mid_tx2_persists_rebuild_required_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("rebuild_sigkill.sqlite");
    let key = space_key("rebuild-sigkill");
    let url = sqlite_url(&db_path);

    let store = Store::open(&url).await.unwrap();
    let mut first_id = String::new();
    for batch in 0..8usize {
        let mut mutations = Vec::with_capacity(512);
        for offset in 0..512usize {
            let idx = batch * 512 + offset;
            mutations.push(create_item(
                &format!("i{idx}"),
                &format!("Item {idx:04}"),
                json!({"batch": batch, "idx": idx, "tags": ["sigkill", "rebuild"]}),
            ));
        }
        let res = store
            .item_mutate(&key, &format!("seed-{batch}"), None, &mutations)
            .await
            .unwrap();
        if batch == 0 {
            first_id = res.created_items["i0"].clone();
        }
    }
    let expected_state = store.item_state(&key).await.unwrap();
    assert_eq!(expected_state.item_count, 4096);
    store.close().await.unwrap();

    let observer = Store::open_existing(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("rebuild_sigkill_child_worker")
        .arg("--nocapture")
        .env("WEFT_REBUILD_SIGKILL_DB", db_path.to_str().unwrap())
        .spawn()
        .unwrap();

    let mut killed = false;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        if observer.item_rebuild_required(&key).await.unwrap() {
            let _ = child.kill();
            killed = true;
            break;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("child finished rebuild before parent observed rebuild_required: {status}");
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    let status = child.wait().unwrap();
    observer.close().await.unwrap();
    assert!(
        killed,
        "parent did not observe rebuild_required within deadline"
    );
    assert!(
        !status.success(),
        "SIGKILL child unexpectedly exited cleanly: {status}"
    );

    let reopened = Store::open_existing(&format!("sqlite://{}", db_path.display()))
        .await
        .unwrap();
    assert!(reopened.item_rebuild_required(&key).await.unwrap());
    assert!(Store::check_offline(reopened.connection()).await.is_err());
    assert_eq!(
        reopened.item_state(&key).await,
        Err(ItemError::RebuildRequired)
    );
    assert_eq!(
        reopened.item_get(&key, &first_id).await,
        Err(ItemError::RebuildRequired)
    );
    assert_eq!(
        reopened
            .item_mutate(
                &key,
                "post-crash-blocked",
                None,
                &[create_item("blocked", "Blocked", json!({}))],
            )
            .await,
        Err(ItemError::RebuildRequired)
    );

    let recovered = reopened.item_rebuild(&key).await.unwrap();
    assert_eq!(recovered, expected_state);
    assert!(!reopened.item_rebuild_required(&key).await.unwrap());
    Store::check_offline(reopened.connection()).await.unwrap();
    assert_eq!(
        reopened
            .item_get(&key, &first_id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        "Item 0000"
    );
    let genesis = reopened.item_rebuild_from_genesis(&key).await.unwrap();
    assert_eq!(genesis, expected_state);
    Store::check_offline(reopened.connection()).await.unwrap();
    reopened.close().await.unwrap();
}
