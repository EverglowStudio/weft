use super::{
    Options, Result,
    fixture::{self, Fixture},
    millis, model, require, timing,
};
use libsqlite3_sys as ffi;
use loro::{LoroDoc, bytes::Bytes};
use sea_orm::{
    ConnectionTrait, DatabaseBackend, SqliteTransactionMode, Statement, TransactionOptions,
    TransactionTrait,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, Mutex},
    time::Instant,
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    instrument::WithSubscriber,
};
use tracing_subscriber::{
    Layer, Registry,
    layer::{Context, SubscriberExt},
};
use uuid::Uuid;
use weft_storage::{Store, items::*};

const SHARD_LOAD_TARGET: &str = "weft.items.shard_load";

#[derive(Clone, Debug)]
struct ShardLoadEvent {
    doc_id: String,
    cache_hit: bool,
    elapsed_ns: u64,
}

#[derive(Clone, Default)]
struct ShardLoadCollector {
    events: Arc<Mutex<Vec<ShardLoadEvent>>>,
}

impl ShardLoadCollector {
    fn subscriber(&self) -> impl Subscriber + Send + Sync + 'static {
        Registry::default().with(self.clone())
    }

    fn take(&self) -> Vec<ShardLoadEvent> {
        std::mem::take(&mut *self.events.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

#[derive(Default)]
struct ShardLoadVisitor {
    doc_id: Option<String>,
    cache_hit: Option<bool>,
    elapsed_ns: Option<u64>,
}

impl Visit for ShardLoadVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "doc_id" {
            self.doc_id = Some(value.to_owned());
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "cache_hit" {
            self.cache_hit = Some(value);
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == "elapsed_ns" {
            self.elapsed_ns = Some(value);
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {}
}

impl Layer<Registry> for ShardLoadCollector {
    fn enabled(&self, metadata: &Metadata<'_>, _: Context<'_, Registry>) -> bool {
        metadata.is_event()
            && metadata.target() == SHARD_LOAD_TARGET
            && *metadata.level() == Level::DEBUG
    }

    fn on_event(&self, event: &Event<'_>, _: Context<'_, Registry>) {
        if event.metadata().target() != SHARD_LOAD_TARGET || *event.metadata().level() != Level::DEBUG
        {
            return;
        }
        let mut visitor = ShardLoadVisitor::default();
        event.record(&mut visitor);
        if let (Some(doc_id), Some(cache_hit), Some(elapsed_ns)) =
            (visitor.doc_id, visitor.cache_hit, visitor.elapsed_ns)
        {
            self.events
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(ShardLoadEvent {
                    doc_id,
                    cache_hit,
                    elapsed_ns,
                });
        }
    }
}

fn latency_summary_us(samples: &[f64]) -> Value {
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let mean_us = if sorted.is_empty() {
        0.0
    } else {
        sorted.iter().sum::<f64>() / sorted.len() as f64
    };
    json!({
        "sample_count": sorted.len(),
        "p50_us": percentile_us(&sorted, 0.50),
        "p95_us": percentile_us(&sorted, 0.95),
        "max_us": sorted.last().copied().unwrap_or(0.0),
        "mean_us": mean_us,
    })
}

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

    // Freeze edited item shards deterministically (touched via mutation.rs:558 -> cache.rs:316).
    let mut edited_item_shard_probes: BTreeMap<String, String> = BTreeMap::new();
    let mut item_edit_counts: BTreeMap<String, usize> = BTreeMap::new();
    // Apply 32 small incremental batches so post-3.1 shards accumulate live tail fragments
    // before clean close flushes checkpoints.
    for step in 0..32u64 {
        let item_index = model::WORK_START + ((step * 271) % (options.count - model::WORK_START));
        let item_id = fixture.id(item_index)?;
        let item_bytes = Uuid::parse_str(&item_id)?.as_bytes().to_vec();
        let doc_row = store
            .connection()
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT doc_id FROM weft_item WHERE item_id = ?",
                [item_bytes.into()],
            ))
            .await?
            .ok_or("cold-open item doc_id lookup failed")?;
        let doc_id: String = doc_row.try_get("", "doc_id")?;
        edited_item_shard_probes
            .entry(doc_id.clone())
            .or_insert_with(|| item_id.clone());
        *item_edit_counts.entry(doc_id).or_default() += 1;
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

    // Freeze 16 deterministic edited entry shards (touched via mutation.rs:625 -> cache.rs:316).
    let entry_rows = store
        .connection()
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT doc_id, MIN(edge_id) AS edge_id FROM weft_item_edge WHERE alive = 1 GROUP BY doc_id ORDER BY doc_id LIMIT 16",
        ))
        .await?;
    let mut edited_entry_shard_probes: BTreeMap<String, String> = BTreeMap::new();
    for row in entry_rows {
        let doc_id: String = row.try_get("", "doc_id")?;
        let edge_bytes: Vec<u8> = row.try_get("", "edge_id")?;
        let edge_id = Uuid::from_slice(&edge_bytes)?.to_string();
        edited_entry_shard_probes.insert(doc_id, edge_id);
    }
    for step in 0..8u64 {
        let cmd = format!("stage3-cold-open-entry-tail-{step:02}");
        let mutations: Vec<ItemMutation> = edited_entry_shard_probes
            .values()
            .map(|edge_id| ItemMutation::EditEdgeProperties {
                edge_id: edge_id.clone(),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: "cold_probe".into(),
                    value: ItemPropertyValue::Json(json!(step + 1)),
                }],
            })
            .collect();
        let result = store.item_mutate(&key, &cmd, None, &mutations).await?;
        require(
            result.receipt.applied && result.receipt.durable,
            "cold-open entry tail batch failed",
        )?;
    }

    // Capture on-disk state while store is still open (before clean close checkpoints).
    vacuum_copy(&store, &snap_path).await?;
    store.close().await?;

    let snap_url = format!("sqlite://{}", snap_path.display());
    let snap_store = Store::open_existing(&snap_url).await?;
    let shard_columns: BTreeSet<String> = snap_store
        .connection()
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "PRAGMA table_info(weft_item_shard)",
        ))
        .await?
        .into_iter()
        .map(|row| row.try_get::<String>("", "name"))
        .collect::<std::result::Result<_, _>>()?;
    let has_tail_columns =
        shard_columns.contains("tail_batches") && shard_columns.contains("tail_bytes");
    let mut tail_meta: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    if has_tail_columns {
        let meta_rows = snap_store
            .connection()
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT doc_id, tail_batches, tail_bytes FROM weft_item_shard WHERE app_id = ? AND workspace_id = ?",
                [key.app_id.clone().into(), key.workspace_id.clone().into()],
            ))
            .await?;
        for row in meta_rows {
            let doc_id: String = row.try_get("", "doc_id")?;
            let tb: i64 = row.try_get("", "tail_batches")?;
            let tbytes: i64 = row.try_get("", "tail_bytes")?;
            tail_meta.insert(doc_id, (tb, tbytes));
        }
    }
    let shard_meta_rows = snap_store
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT doc_id, kind, records, snapshot_bytes FROM weft_item_shard WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?;
    let mut shard_info: BTreeMap<String, (String, i64, i64)> = BTreeMap::new();
    for row in shard_meta_rows {
        let doc_id: String = row.try_get("", "doc_id")?;
        let kind: String = row.try_get("", "kind")?;
        let records: i64 = row.try_get("", "records")?;
        let snap_bytes: i64 = row.try_get("", "snapshot_bytes")?;
        shard_info.insert(doc_id, (kind, records, snap_bytes));
    }
    snap_store.close().await?;

    let frozen_item_ids: Vec<String> = edited_item_shard_probes.keys().cloned().collect();
    let frozen_entry_ids: Vec<String> = edited_entry_shard_probes.keys().cloned().collect();
    let frozen_item_set: BTreeSet<String> = frozen_item_ids.iter().cloned().collect();
    let frozen_entry_set: BTreeSet<String> = frozen_entry_ids.iter().cloned().collect();
    let expected_doc_ids: BTreeSet<String> = frozen_item_set
        .union(&frozen_entry_set)
        .cloned()
        .collect();

    let mut probe_mutations = Vec::with_capacity(expected_doc_ids.len());
    for item_id in edited_item_shard_probes.values() {
        probe_mutations.push(ItemMutation::EditProperties {
            item: ItemRef::Id(item_id.clone()),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: "cold_load_probe".into(),
                value: ItemPropertyValue::Json(json!(1)),
            }],
        });
    }
    for edge_id in edited_entry_shard_probes.values() {
        probe_mutations.push(ItemMutation::EditEdgeProperties {
            edge_id: edge_id.clone(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: "cold_load_probe".into(),
                value: ItemPropertyValue::Json(json!(1)),
            }],
        });
    }

    // Real production cold-cache miss benchmark: fresh Store::open_existing per trial,
    // traversing mutation.rs:558 (items) & mutation.rs:625 (entries) -> cache.rs:316 load_shard,
    // including SQL metadata/snapshot/(tail) reads, BLAKE3 verification, Loro decode, and header check.
    // Rollback leaves snap_path byte-for-byte immutable across trials.
    let cold_warmup = options.warmup.max(2);
    let cold_trials = options.samples.max(20);
    let mut item_load_us = Vec::new();
    let mut entry_load_us = Vec::new();
    let mut combined_load_us = Vec::new();
    let mut per_shard_samples_us: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    let mut trial_total_ms = Vec::new();

    for trial in 0..cold_warmup + cold_trials {
        let trial_store = Store::open_existing(&snap_url).await?;
        let before_cache = trial_store.item_cache_stats();
        require(
            before_cache.hits == 0 && before_cache.imports == 0,
            "cold-open trial store did not start with an empty item cache",
        )?;
        let collector = ShardLoadCollector::default();
        let tx = trial_store
            .connection()
            .begin_with_options(TransactionOptions {
                sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        let cmd_id = format!("stage3-cold-load-probe-{trial:03}");
        let total_started = Instant::now();
        let res = trial_store
            .item_mutate_in_transaction(&tx, &key, &cmd_id, None, &probe_mutations)
            .with_subscriber(collector.subscriber())
            .await?;
        let total_ms = millis(total_started);
        tx.rollback().await?;
        require(
            res.receipt.applied && res.receipt.durable,
            "cold-open load_shard probe mutation failed",
        )?;
        let after_cache = trial_store.item_cache_stats();
        trial_store.close().await?;

        let events = collector.take();
        require(
            after_cache.hits == 0 && after_cache.imports == expected_doc_ids.len() as u64,
            "cold-open trial cache stats mismatch (must be 100% cold misses)",
        )?;
        require(
            events.len() == expected_doc_ids.len(),
            "cold-open load_shard event count mismatch",
        )?;
        let mut observed_ids = BTreeSet::new();
        for event in &events {
            require(!event.cache_hit, "cold-open observed unexpected cache hit")?;
            require(
                observed_ids.insert(event.doc_id.clone()),
                "cold-open observed duplicate doc_id in single trial",
            )?;
        }
        require(
            observed_ids == expected_doc_ids,
            "cold-open observed doc_ids did not match frozen edited shard set",
        )?;

        if trial >= cold_warmup {
            trial_total_ms.push(total_ms);
            for event in events {
                let us = event.elapsed_ns as f64 / 1000.0;
                combined_load_us.push(us);
                per_shard_samples_us
                    .entry(event.doc_id.clone())
                    .or_default()
                    .push(us);
                if frozen_item_set.contains(&event.doc_id) {
                    item_load_us.push(us);
                } else if frozen_entry_set.contains(&event.doc_id) {
                    entry_load_us.push(us);
                }
            }
        }
    }
    trial_total_ms.sort_by(f64::total_cmp);

    let mut frozen_shard_details = Vec::with_capacity(expected_doc_ids.len());
    let mut frozen_shards_with_tail = 0usize;
    let mut frozen_total_tail_batches = 0i64;
    let mut frozen_total_tail_bytes = 0i64;
    for doc_id in &expected_doc_ids {
        let (kind, records, snapshot_bytes) = shard_info
            .get(doc_id)
            .cloned()
            .unwrap_or_else(|| ("unknown".into(), 0, 0));
        let (tail_batches, tail_bytes) = tail_meta.get(doc_id).copied().unwrap_or((0, 0));
        if tail_batches > 0 {
            frozen_shards_with_tail += 1;
        }
        frozen_total_tail_batches += tail_batches;
        frozen_total_tail_bytes += tail_bytes;
        let samples = per_shard_samples_us
            .get(doc_id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        frozen_shard_details.push(json!({
            "doc_id": doc_id,
            "kind": kind,
            "records": records,
            "snapshot_bytes": snapshot_bytes,
            "pre_probe_edit_batches": if kind == "items" { item_edit_counts.get(doc_id).copied().unwrap_or(0) } else { 8 },
            "tail_batches": tail_batches,
            "tail_bytes": tail_bytes,
            "load_shard_us": latency_summary_us(samples),
        }));
    }

    // Keep legacy in-memory decode diagnostic across all shards for continuity.
    let diag_store = Store::open_existing(&snap_url).await?;
    let all_rows = diag_store
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT doc_id, snapshot FROM weft_item_shard WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?;
    let mut all_snaps: Vec<Bytes> = Vec::with_capacity(all_rows.len());
    for row in all_rows {
        let snapshot: Vec<u8> = row.try_get("", "snapshot")?;
        all_snaps.push(Bytes::from(snapshot));
    }
    diag_store.close().await?;
    let mut decode_only_us = Vec::new();
    for trial in 0..options.warmup + options.samples {
        let mut trial_us = Vec::with_capacity(all_snaps.len());
        for snapshot in &all_snaps {
            let started = Instant::now();
            if !snapshot.is_empty() {
                let doc = LoroDoc::from_snapshot_bytes(snapshot.clone())?;
                let _vv = doc.oplog_vv();
            }
            trial_us.push(started.elapsed().as_secs_f64() * 1e6);
        }
        if trial >= options.warmup {
            decode_only_us.extend(trial_us);
        }
    }

    Ok(json!({
        "total_shards": shard_info.len(),
        "has_tail_columns": has_tail_columns,
        "frozen_edited_item_shards": frozen_item_ids,
        "frozen_edited_entry_shards": frozen_entry_ids,
        "frozen_shards_with_tail": frozen_shards_with_tail,
        "frozen_total_tail_batches": frozen_total_tail_batches,
        "frozen_total_tail_bytes": frozen_total_tail_bytes,
        "cold_trials": cold_trials,
        "cold_warmup": cold_warmup,
        "load_shard_cold_miss_items": latency_summary_us(&item_load_us),
        "load_shard_cold_miss_entries": latency_summary_us(&entry_load_us),
        "load_shard_cold_miss_combined": latency_summary_us(&combined_load_us),
        "probe_tx_median_ms": trial_total_ms[trial_total_ms.len() / 2],
        "frozen_shard_details": frozen_shard_details,
        "decode_only_all_shards_diag": latency_summary_us(&decode_only_us),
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
    let case = options.case.as_deref();
    let mut out = serde_json::Map::new();
    if case.is_none() || case == Some("f-page") {
        out.insert(
            "f_page".into(),
            measure_f_page(store, fixture, scratch.path()).await?,
        );
    }
    if case.is_none() || case == Some("cold-open") {
        out.insert(
            "cold_shard_open".into(),
            measure_cold_shard_open(store, fixture, options, scratch.path()).await?,
        );
    }
    if case.is_none() || case == Some("prop10k") {
        out.insert(
            "single_prop_update_10k".into(),
            measure_single_prop_update_10k(store, fixture, options, scratch.path()).await?,
        );
    }
    require(
        !out.is_empty(),
        "stage3-metrics --case must be one of f-page, cold-open, prop10k",
    )?;
    Ok(Value::Object(out))
}
