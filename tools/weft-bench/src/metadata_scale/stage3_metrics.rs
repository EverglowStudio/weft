use super::{
    Options, Result,
    fixture::{self, Fixture},
    millis, model, require, timing,
};
use libsqlite3_sys as ffi;
use loro::{LoroDoc, bytes::Bytes};
use sea_orm::{ConnectionTrait, DatabaseBackend, Statement};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Instant};
use tracing::instrument::WithSubscriber;
use weft_storage::{Store, items::*};

struct SqliteStats {
    cache_write_pages: i32,
    cache_spill_pages: i32,
    total_changes: i64,
}

async fn sqlite_stats_reset(store: &Store) -> Result<SqliteStats> {
    let pool = store.connection().get_sqlite_connection_pool();
    let mut connection = pool.acquire().await?;
    let mut handle = connection.lock_handle().await?;
    let raw = handle.as_raw_handle().as_ptr();
    let mut cache_write = 0i32;
    let mut cache_spill = 0i32;
    let mut highwater = 0i32;
    // SAFETY: SQLx's lock_handle guarantees exclusive access to the live sqlite3*
    // connection for the duration of these synchronous status reads.
    let (write_rc, spill_rc, total_changes) = unsafe {
        let write_rc = ffi::sqlite3_db_status(
            raw,
            ffi::SQLITE_DBSTATUS_CACHE_WRITE,
            &mut cache_write,
            &mut highwater,
            1,
        );
        let spill_rc = ffi::sqlite3_db_status(
            raw,
            ffi::SQLITE_DBSTATUS_CACHE_SPILL,
            &mut cache_spill,
            &mut highwater,
            1,
        );
        let total_changes = ffi::sqlite3_total_changes64(raw);
        (write_rc, spill_rc, total_changes)
    };
    require(write_rc == ffi::SQLITE_OK, "sqlite3_db_status CACHE_WRITE failed")?;
    require(spill_rc == ffi::SQLITE_OK, "sqlite3_db_status CACHE_SPILL failed")?;
    Ok(SqliteStats {
        cache_write_pages: cache_write,
        cache_spill_pages: cache_spill,
        total_changes,
    })
}

async fn vacuum_copy(store: &Store, dest: &Path) -> Result<()> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let escaped = dest.to_string_lossy().replace('\'', "''");
    store
        .connection()
        .execute_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            format!("VACUUM INTO '{escaped}'"),
        ))
        .await?;
    Ok(())
}

fn percentile_us(sorted_us: &[f64], p: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let index = (((sorted_us.len() as f64) * p).ceil() as usize)
        .saturating_sub(1)
        .min(sorted_us.len() - 1);
    sorted_us[index]
}

async fn measure_f_page(
    base_store: &Store,
    fixture: &mut Fixture,
    scratch: &Path,
) -> Result<Value> {
    let source_path = scratch.join("fpage_source/library.sqlite");
    let replica_path = scratch.join("fpage_replica/library.sqlite");
    vacuum_copy(base_store, &source_path).await?;
    vacuum_copy(base_store, &replica_path).await?;

    let mut folders = Vec::new();
    for index in model::WIDE_START..=model::FOLDERS {
        folders.push(fixture.id(index)?);
    }
    let mut works = Vec::new();
    for index in model::WORK_START..model::WORK_START + 2048 {
        works.push(fixture.id(index)?);
    }

    let mut batches = Vec::with_capacity(4);
    for batch_idx in 0..4usize {
        let mut mutations = Vec::with_capacity(512);
        for offset in 0..512usize {
            let ordinal = batch_idx * 512 + offset;
            let parent = folders[ordinal % folders.len()].clone();
            let child = works[ordinal].clone();
            let (types, properties) = if ordinal % 2 == 0 {
                (
                    vec![model::ASSERTION.to_string()],
                    ItemProperties::from([
                        ("role".into(), json!("creator")),
                        ("source".into(), json!("primary")),
                        ("confirmed".into(), json!(true)),
                    ]),
                )
            } else {
                (Vec::new(), ItemProperties::new())
            };
            mutations.push(ItemMutation::Link {
                temp_id: format!("fpage-edge-{ordinal:04}"),
                parent: ItemRef::Id(parent),
                child: ItemRef::Id(child),
                relation: DIRECTORY_RELATION.into(),
                types,
                name: format!("fpage-{ordinal:04}"),
                properties,
                order: ItemOrderTarget::End,
            });
        }
        batches.push((format!("stage3-fpage-batch-{batch_idx:02}"), mutations));
    }

    let key = fixture::space();
    let source_url = format!("sqlite://{}", source_path.display());
    let source = Store::open_existing(&source_url).await?;
    let before_state = source.item_state(&key).await?;
    let before_stats = sqlite_stats_reset(&source).await?;
    let local_collector = timing::Collector::default();
    let local_started = Instant::now();
    let mut local_batch_ms = Vec::with_capacity(4);
    async {
        for (cmd_id, mutations) in &batches {
            let batch_started = Instant::now();
            let result = source
                .item_mutate(&key, cmd_id, None, mutations)
                .await?;
            require(
                result.receipt.applied && result.receipt.durable,
                "f-page local batch failed to apply",
            )?;
            local_batch_ms.push(millis(batch_started));
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    }
    .with_subscriber(local_collector.subscriber())
    .await?;
    let local_wall_ms = millis(local_started);
    let local_stats = sqlite_stats_reset(&source).await?;
    let after_state = source.item_state(&key).await?;
    require(
        after_state.edge_count == before_state.edge_count + 2048,
        "f-page local edge count mismatch",
    )?;

    let page = source
        .item_page(&key, Some(&before_state.epoch), before_state.head, 8)
        .await?;
    require(page.entries.len() == 4, "f-page expected 4 exported batches")?;
    let mut wire_chunks = Vec::new();
    let mut wire_bytes = 0usize;
    for entry in &page.entries {
        let mut chunks = Vec::new();
        for part in &entry.manifest.parts {
            for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                let chunk = source
                    .item_fragment(&key, &entry.batch_id, &part.doc_id, offset)
                    .await?
                    .ok_or("f-page missing exported fragment")?;
                wire_bytes += chunk.bytes.len();
                chunks.push(chunk);
            }
        }
        wire_chunks.push((entry.manifest.clone(), chunks));
    }
    source.close().await?;

    let replica_url = format!("sqlite://{}", replica_path.display());
    let replica = Store::open_existing(&replica_url).await?;
    let replica_before = replica.item_state(&key).await?;
    require(
        replica_before.head == before_state.head,
        "f-page replica initial head mismatch",
    )?;
    let replica_before_stats = sqlite_stats_reset(&replica).await?;
    let sync_collector = timing::Collector::default();
    let sync_started = Instant::now();
    async {
        for (manifest, chunks) in &wire_chunks {
            let accepted = replica.item_receive_manifest(&key, manifest).await?;
            require(
                accepted.receipts.len() == 1,
                "f-page replica manifest receipt mismatch",
            )?;
            let mut final_receipt = accepted.receipts[0].clone();
            for chunk in chunks {
                let ack = replica.item_receive_fragment(&key, chunk).await?;
                require(ack.durable, "f-page replica fragment not durable")?;
                final_receipt = ack.operation.ok_or("f-page missing operation receipt")?;
            }
            require(
                final_receipt.applied && final_receipt.durable,
                "f-page replica batch stayed pending",
            )?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    }
    .with_subscriber(sync_collector.subscriber())
    .await?;
    let sync_wall_ms = millis(sync_started);
    let sync_stats = sqlite_stats_reset(&replica).await?;
    let replica_after = replica.item_state(&key).await?;
    require(
        replica_after.edge_count == after_state.edge_count
            && replica_after.applied_version == after_state.applied_version
            && replica_after.pending == 0,
        "f-page replica post-sync state mismatch",
    )?;
    replica.close().await?;

    Ok(json!({
        "new_edges": 2048,
        "batches": 4,
        "wire_fragment_bytes": wire_bytes,
        "local_apply": {
            "wall_ms": local_wall_ms,
            "batch_ms": local_batch_ms,
            "sqlite_cache_write_pages": local_stats.cache_write_pages,
            "sqlite_cache_spill_pages": local_stats.cache_spill_pages,
            "sqlite_total_changes": local_stats.total_changes - before_stats.total_changes,
            "apply_timing": timing::report(Some(&local_collector)),
        },
        "sync_receive": {
            "wall_ms": sync_wall_ms,
            "sqlite_cache_write_pages": sync_stats.cache_write_pages,
            "sqlite_cache_spill_pages": sync_stats.cache_spill_pages,
            "sqlite_total_changes": sync_stats.total_changes - replica_before_stats.total_changes,
            "apply_timing": timing::report(Some(&sync_collector)),
        }
    }))
}

async fn measure_cold_shard_open(
    base_store: &Store,
    fixture: &mut Fixture,
    options: &Options,
    scratch: &Path,
) -> Result<Value> {
    let work_path = scratch.join("cold_open_work/library.sqlite");
    let snap_path = scratch.join("cold_open_snap/library.sqlite");
    vacuum_copy(base_store, &work_path).await?;

    let key = fixture::space();
    let work_url = format!("sqlite://{}", work_path.display());
    let store = Store::open_existing(&work_url).await?;
    // Apply 32 small incremental batches so post-3.1 shards accumulate live tail fragments
    // before clean close flushes checkpoints.
    for step in 0..32u64 {
        let item_index = model::WORK_START + ((step * 271) % (options.count - model::WORK_START));
        let item_id = fixture.id(item_index)?;
        let cmd = format!("stage3-cold-open-tail-{step:02}");
        let mutations = vec![ItemMutation::EditProperties {
            item: ItemRef::Id(item_id),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: "rating".into(),
                value: ItemPropertyValue::Json(json!(step + 1)),
            }],
        }];
        let result = store.item_mutate(&key, &cmd, None, &mutations).await?;
        require(
            result.receipt.applied && result.receipt.durable,
            "cold-open tail batch failed",
        )?;
    }
    // Capture on-disk state while store is still open (before clean close checkpoints).
    vacuum_copy(&store, &snap_path).await?;
    store.close().await?;

    let snap_url = format!("sqlite://{}", snap_path.display());
    let snap_store = Store::open_existing(&snap_url).await?;
    let rows = snap_store
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT doc_id, kind, snapshot FROM weft_item_shard WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?;
    let has_tail_table = snap_store
        .connection()
        .query_one_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'weft_item_shard_tail'",
        ))
        .await?
        .is_some();
    let mut tails: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
    if has_tail_table {
        let tail_rows = snap_store
            .connection()
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT doc_id, raw FROM weft_item_shard_tail WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id, tail_seq",
                [key.app_id.clone().into(), key.workspace_id.clone().into()],
            ))
            .await?;
        for row in tail_rows {
            let doc_id: String = row.try_get("", "doc_id")?;
            let raw: Vec<u8> = row.try_get("", "raw")?;
            tails.entry(doc_id).or_default().push(raw);
        }
    }
    let mut shards: Vec<(String, Bytes, Vec<Vec<u8>>)> = Vec::with_capacity(rows.len());
    for row in rows {
        let doc_id: String = row.try_get("", "doc_id")?;
        let snapshot: Vec<u8> = row.try_get("", "snapshot")?;
        let shard_tails = tails.remove(&doc_id).unwrap_or_default();
        shards.push((doc_id, Bytes::from(snapshot), shard_tails));
    }
    snap_store.close().await?;

    let shards_with_tail = shards.iter().filter(|(_, _, t)| !t.is_empty()).count();
    let tail_fragments: usize = shards.iter().map(|(_, _, t)| t.len()).sum();
    let mut per_shard_us = Vec::new();
    let mut total_ms_samples = Vec::new();
    for trial in 0..options.warmup + options.samples {
        let mut trial_us = Vec::with_capacity(shards.len());
        let total_started = Instant::now();
        for (_, snapshot, shard_tails) in &shards {
            let started = Instant::now();
            let doc = LoroDoc::from_snapshot_bytes(snapshot.clone())?;
            if !shard_tails.is_empty() {
                let detail = doc.import_batch_detailed(shard_tails)?;
                require(
                    detail.rollback_error.is_none() && detail.status.pending.is_none(),
                    "cold-open tail import failed",
                )?;
            }
            let _vv = doc.oplog_vv();
            trial_us.push(started.elapsed().as_secs_f64() * 1e6);
        }
        let total_ms = millis(total_started);
        if trial >= options.warmup {
            per_shard_us.extend(trial_us);
            total_ms_samples.push(total_ms);
        }
    }
    per_shard_us.sort_by(f64::total_cmp);
    total_ms_samples.sort_by(f64::total_cmp);
    let mean_us = if per_shard_us.is_empty() {
        0.0
    } else {
        per_shard_us.iter().sum::<f64>() / per_shard_us.len() as f64
    };
    Ok(json!({
        "total_shards": shards.len(),
        "shards_with_tail": shards_with_tail,
        "tail_fragments": tail_fragments,
        "has_tail_table": has_tail_table,
        "samples": options.samples,
        "warmup": options.warmup,
        "per_shard_p50_us": percentile_us(&per_shard_us, 0.50),
        "per_shard_p95_us": percentile_us(&per_shard_us, 0.95),
        "per_shard_max_us": per_shard_us.last().copied().unwrap_or(0.0),
        "per_shard_mean_us": mean_us,
        "all_shards_median_ms": total_ms_samples[total_ms_samples.len() / 2],
    }))
}

async fn measure_single_prop_update_10k(
    base_store: &Store,
    fixture: &mut Fixture,
    options: &Options,
    scratch: &Path,
) -> Result<Value> {
    let timing_path = scratch.join("prop10k_timing/library.sqlite");
    let rows_path = scratch.join("prop10k_rows/library.sqlite");
    vacuum_copy(base_store, &timing_path).await?;
    vacuum_copy(base_store, &rows_path).await?;

    let count = options.count;
    let mut all_ids = Vec::with_capacity(count as usize);
    for index in 0..count {
        all_ids.push((index, fixture.id(index)?));
    }
    let mut batches = Vec::new();
    for (batch_idx, chunk) in all_ids.chunks(500).enumerate() {
        let mut mutations = Vec::with_capacity(chunk.len());
        for (index, item_id) in chunk {
            mutations.push(ItemMutation::EditProperties {
                item: ItemRef::Id(item_id.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: "ordinal".into(),
                    value: ItemPropertyValue::Json(json!(index + 1_000_000)),
                }],
            });
        }
        batches.push((format!("stage3-prop10k-batch-{batch_idx:03}"), mutations));
    }

    let key = fixture::space();
    // Pass 1: clean wall-clock timing + sqlite page stats (zero trigger overhead).
    let timing_url = format!("sqlite://{}", timing_path.display());
    let store = Store::open_existing(&timing_url).await?;
    let _ = store.item_state(&key).await?;
    let before_stats = sqlite_stats_reset(&store).await?;
    let collector = timing::Collector::default();
    let started = Instant::now();
    async {
        for (cmd_id, mutations) in &batches {
            let result = store
                .item_mutate(&key, cmd_id, None, mutations)
                .await?;
            require(
                result.receipt.applied && result.receipt.durable,
                "prop10k batch failed",
            )?;
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    }
    .with_subscriber(collector.subscriber())
    .await?;
    let wall_ms = millis(started);
    let after_stats = sqlite_stats_reset(&store).await?;
    let sample_item = store
        .item_get(&key, &all_ids[model::WORK_START as usize].1)
        .await?
        .ok_or("prop10k sample item missing")?;
    require(
        sample_item.properties.get("ordinal") == Some(&json!(model::WORK_START + 1_000_000)),
        "prop10k sample ordinal did not update",
    )?;
    store.close().await?;

    // Pass 2: exact per-table projection row counts via lightweight SQLite TEMP triggers.
    let rows_url = format!("sqlite://{}", rows_path.display());
    let row_store = Store::open_existing(&rows_url).await?;
    let _ = row_store.item_state(&key).await?;
    row_store
        .connection()
        .execute_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "CREATE TEMP TABLE _s3_row_counts (tbl TEXT NOT NULL, op TEXT NOT NULL, cnt INTEGER NOT NULL, PRIMARY KEY (tbl, op))",
        ))
        .await?;
    let tracked_tables = [
        "weft_item",
        "weft_item_type",
        "weft_item_property",
        "weft_item_presence",
        "weft_item_reference",
        "weft_item_time",
        "weft_item_schema_issue",
    ];
    for tbl in tracked_tables {
        for op in ["INSERT", "UPDATE", "DELETE"] {
            let sql = format!(
                "CREATE TEMP TRIGGER _s3_{tbl}_{op} AFTER {op} ON {tbl} BEGIN \
                 INSERT INTO _s3_row_counts(tbl, op, cnt) VALUES ('{tbl}', '{op}', 1) \
                 ON CONFLICT(tbl, op) DO UPDATE SET cnt = cnt + 1; END;"
            );
            row_store
                .connection()
                .execute_raw(Statement::from_string(DatabaseBackend::Sqlite, sql))
                .await?;
        }
    }
    for (cmd_id, mutations) in &batches {
        let result = row_store
            .item_mutate(&key, cmd_id, None, mutations)
            .await?;
        require(
            result.receipt.applied && result.receipt.durable,
            "prop10k trigger-pass batch failed",
        )?;
    }
    let count_rows = row_store
        .connection()
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT tbl, op, cnt FROM _s3_row_counts ORDER BY tbl, op",
        ))
        .await?;
    let mut per_table: BTreeMap<String, BTreeMap<String, i64>> = BTreeMap::new();
    let mut total_projection_ops = 0i64;
    let mut total_projection_writes_no_delete = 0i64;
    let mut index_and_prop_ops = 0i64;
    let mut index_and_prop_writes_no_delete = 0i64;
    for row in count_rows {
        let tbl: String = row.try_get("", "tbl")?;
        let op: String = row.try_get("", "op")?;
        let cnt: i64 = row.try_get("", "cnt")?;
        total_projection_ops += cnt;
        if op != "DELETE" {
            total_projection_writes_no_delete += cnt;
        }
        if tbl != "weft_item" {
            index_and_prop_ops += cnt;
            if op != "DELETE" {
                index_and_prop_writes_no_delete += cnt;
            }
        }
        per_table.entry(tbl).or_default().insert(op, cnt);
    }
    row_store.close().await?;

    Ok(json!({
        "modified_items": count,
        "modified_properties": count,
        "batches": batches.len(),
        "wall_ms": wall_ms,
        "sqlite_cache_write_pages": after_stats.cache_write_pages,
        "sqlite_cache_spill_pages": after_stats.cache_spill_pages,
        "sqlite_total_changes": after_stats.total_changes - before_stats.total_changes,
        "projection_rows_all_dml": total_projection_ops,
        "projection_rows_written_no_delete": total_projection_writes_no_delete,
        "index_and_prop_rows_all_dml": index_and_prop_ops,
        "index_and_prop_rows_written_no_delete": index_and_prop_writes_no_delete,
        "index_and_prop_written_per_modified_property": index_and_prop_writes_no_delete as f64 / count as f64,
        "all_dml_per_modified_property": total_projection_ops as f64 / count as f64,
        "per_table_dml": per_table,
        "apply_timing": timing::report(Some(&collector)),
    }))
}

pub(super) async fn run(
    store: &Store,
    fixture: &mut Fixture,
    options: &Options,
) -> Result<Value> {
    require(
        options.count == 10_000,
        "stage3-metrics requires the F-10k seed",
    )?;
    let scratch = tempfile::tempdir()?;
    let f_page = measure_f_page(store, fixture, scratch.path()).await?;
    let cold_shard_open = measure_cold_shard_open(store, fixture, options, scratch.path()).await?;
    let single_prop_update_10k =
        measure_single_prop_update_10k(store, fixture, options, scratch.path()).await?;
    Ok(json!({
        "f_page": f_page,
        "cold_shard_open": cold_shard_open,
        "single_prop_update_10k": single_prop_update_10k,
    }))
}
