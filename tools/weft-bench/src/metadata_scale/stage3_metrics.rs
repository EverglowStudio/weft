use super::{
    Options, Result,
    fixture::{self, Fixture},
    millis, model, require, timing,
};
use libsqlite3_sys as ffi;
use loro::{LoroDoc, bytes::Bytes};
use sea_orm::{
    ConnectionTrait, Database, DatabaseBackend, SqliteTransactionMode, Statement,
    TransactionOptions, TransactionTrait,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Command, Stdio},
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
        if event.metadata().target() != SHARD_LOAD_TARGET
            || *event.metadata().level() != Level::DEBUG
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
    require(
        write_rc == ffi::SQLITE_OK,
        "sqlite3_db_status CACHE_WRITE failed",
    )?;
    require(
        spill_rc == ffi::SQLITE_OK,
        "sqlite3_db_status CACHE_SPILL failed",
    )?;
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
    let mut local_endpoint_reads = Vec::with_capacity(4);
    async {
        for (cmd_id, mutations) in &batches {
            let batch_started = Instant::now();
            let result = source.item_mutate(&key, cmd_id, None, mutations).await?;
            require(
                result.receipt.applied && result.receipt.durable,
                "f-page local batch failed to apply",
            )?;
            local_batch_ms.push(millis(batch_started));
            local_endpoint_reads.push(local_collector.endpoint_reads());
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
    require(
        page.entries.len() == 4,
        "f-page expected 4 exported batches",
    )?;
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
    let mut sync_endpoint_reads = Vec::with_capacity(4);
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
            sync_endpoint_reads.push(sync_collector.endpoint_reads());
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
            "endpoint_selects_cumulative_by_batch": local_endpoint_reads,
            "sqlite_cache_write_pages": local_stats.cache_write_pages,
            "sqlite_cache_spill_pages": local_stats.cache_spill_pages,
            "sqlite_total_changes": local_stats.total_changes - before_stats.total_changes,
            "apply_timing": timing::report(Some(&local_collector)),
        },
        "sync_receive": {
            "wall_ms": sync_wall_ms,
            "endpoint_selects_cumulative_by_batch": sync_endpoint_reads,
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
    let expected_doc_ids: BTreeSet<String> =
        frozen_item_set.union(&frozen_entry_set).cloned().collect();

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
            "SELECT doc_id, snapshot FROM weft_item_shard_checkpoint WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id",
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
        "current_git_sha": current_git_sha(),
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
        "same_id_comparison": build_same_id_comparison(
            options.baseline_report.as_deref(),
            &frozen_item_ids,
            &frozen_entry_ids,
            &tail_meta,
            &per_shard_samples_us,
            &item_load_us,
            &entry_load_us,
            &combined_load_us,
        )?,
        "decode_only_all_shards_diag": latency_summary_us(&decode_only_us),
    }))
}

fn current_git_sha() -> Option<String> {
    let output = Command::new("git")
        .args(["-C", env!("CARGO_MANIFEST_DIR"), "rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let sha = String::from_utf8(output.stdout).ok()?;
    let trimmed = sha.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

#[allow(clippy::too_many_arguments)]
fn build_same_id_comparison(
    baseline_path: Option<&Path>,
    frozen_item_ids: &[String],
    frozen_entry_ids: &[String],
    tail_meta: &BTreeMap<String, (i64, i64)>,
    per_shard_samples_us: &BTreeMap<String, Vec<f64>>,
    item_load_us: &[f64],
    entry_load_us: &[f64],
    combined_load_us: &[f64],
) -> Result<Value> {
    let Some(path) = baseline_path else {
        return Ok(Value::Null);
    };
    let raw = std::fs::read_to_string(path)?;
    let doc: Value = serde_json::from_str(&raw)?;
    let base = doc
        .get("result")
        .and_then(|v| v.get("cold_shard_open"))
        .ok_or("baseline report missing result.cold_shard_open")?;

    let parse_id_list = |field: &str| -> Result<Vec<String>> {
        let arr = base
            .get(field)
            .and_then(Value::as_array)
            .ok_or("baseline report missing frozen shard list")?;
        let mut ids = Vec::with_capacity(arr.len());
        for item in arr {
            ids.push(
                item.as_str()
                    .ok_or("baseline frozen shard id is not a string")?
                    .to_owned(),
            );
        }
        Ok(ids)
    };
    let base_item_ids = parse_id_list("frozen_edited_item_shards")?;
    let base_entry_ids = parse_id_list("frozen_edited_entry_shards")?;
    require(
        frozen_item_ids == base_item_ids.as_slice(),
        "cold-open frozen item shard IDs do not match baseline report",
    )?;
    require(
        frozen_entry_ids == base_entry_ids.as_slice(),
        "cold-open frozen entry shard IDs do not match baseline report",
    )?;

    let mut base_details: BTreeMap<String, (f64, u64)> = BTreeMap::new();
    if let Some(arr) = base.get("frozen_shard_details").and_then(Value::as_array) {
        for row in arr {
            if let (Some(id), Some(lat)) = (
                row.get("doc_id").and_then(Value::as_str),
                row.get("load_shard_us"),
            ) {
                let p95 = lat.get("p95_us").and_then(Value::as_f64).unwrap_or(0.0);
                let n = lat.get("sample_count").and_then(Value::as_u64).unwrap_or(0);
                base_details.insert(id.to_owned(), (p95, n));
            }
        }
    }

    let mut paired = Vec::new();
    let mut with_tail_item_samples = Vec::new();
    let mut with_tail_entry_samples = Vec::new();
    let mut with_tail_combined_samples = Vec::new();
    let mut checkpointed_only = Vec::new();
    let mut with_tail_items_count = 0usize;
    let mut with_tail_entries_count = 0usize;

    for (kind, ids) in [("items", frozen_item_ids), ("entries", frozen_entry_ids)] {
        for doc_id in ids {
            let (tb, tbytes) = tail_meta.get(doc_id).copied().unwrap_or((0, 0));
            let cur_samples = per_shard_samples_us
                .get(doc_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let cur_summary = latency_summary_us(cur_samples);
            let cur_p95 = cur_summary["p95_us"].as_f64().unwrap_or(0.0);
            let (base_p95, base_n) = base_details.get(doc_id).copied().unwrap_or((0.0, 0));
            let ratio = if base_p95 > 0.0 {
                cur_p95 / base_p95
            } else {
                0.0
            };
            if tb > 0 {
                if kind == "items" {
                    with_tail_items_count += 1;
                    with_tail_item_samples.extend_from_slice(cur_samples);
                } else {
                    with_tail_entries_count += 1;
                    with_tail_entry_samples.extend_from_slice(cur_samples);
                }
                with_tail_combined_samples.extend_from_slice(cur_samples);
            } else {
                checkpointed_only.push(doc_id.clone());
            }
            paired.push(json!({
                "doc_id": doc_id,
                "kind": kind,
                "tail_batches": tb,
                "tail_bytes": tbytes,
                "baseline_samples": base_n,
                "current_samples": cur_samples.len(),
                "baseline_p95_us": base_p95,
                "current_p95_us": cur_p95,
                "ratio_p95": ratio,
            }));
        }
    }

    let group_compare = |base_field: &str, cur_samples: &[f64]| -> Value {
        let base_obj = &base[base_field];
        let base_p95 = base_obj["p95_us"].as_f64().unwrap_or(0.0);
        let base_n = base_obj["sample_count"].as_u64().unwrap_or(0);
        let cur = latency_summary_us(cur_samples);
        let cur_p95 = cur["p95_us"].as_f64().unwrap_or(0.0);
        let ratio = if base_p95 > 0.0 {
            cur_p95 / base_p95
        } else {
            0.0
        };
        json!({
            "baseline_p95_us": base_p95,
            "baseline_samples": base_n,
            "current_p95_us": cur_p95,
            "current_samples": cur_samples.len(),
            "ratio_vs_baseline": ratio,
            "within_1_5x_gate": ratio <= 1.5,
        })
    };

    Ok(json!({
        "baseline_report": path.display().to_string(),
        "matched_item_shards": frozen_item_ids.len(),
        "matched_entry_shards": frozen_entry_ids.len(),
        "matched_total_shards": frozen_item_ids.len() + frozen_entry_ids.len(),
        "with_tail_item_shards": with_tail_items_count,
        "with_tail_entry_shards": with_tail_entries_count,
        "with_tail_total_shards": with_tail_items_count + with_tail_entries_count,
        "checkpointed_only_shards": checkpointed_only,
        "all_matched_items": group_compare("load_shard_cold_miss_items", item_load_us),
        "all_matched_entries": group_compare("load_shard_cold_miss_entries", entry_load_us),
        "all_matched_combined": group_compare("load_shard_cold_miss_combined", combined_load_us),
        "with_tail_items": group_compare("load_shard_cold_miss_items", &with_tail_item_samples),
        "with_tail_entries": group_compare("load_shard_cold_miss_entries", &with_tail_entry_samples),
        "with_tail_combined": group_compare("load_shard_cold_miss_combined", &with_tail_combined_samples),
        "per_shard_paired": paired,
    }))
}

pub(super) async fn run_replay_seed() -> Result<()> {
    let started = Instant::now();
    let mut args = std::env::args().skip(2);
    let mut source_root: Option<PathBuf> = None;
    let mut data_root: Option<PathBuf> = None;
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .ok_or("usage: metadata_scale replay-seed --source-root ABS --data-root ABS")?;
        match flag.as_str() {
            "--source-root" => source_root = Some(value.into()),
            "--data-root" => data_root = Some(value.into()),
            _ => return Err("unknown option for replay-seed".into()),
        }
    }
    let source_root = source_root.ok_or("replay-seed requires --source-root")?;
    let data_root = data_root.ok_or("replay-seed requires --data-root")?;
    require(
        source_root.is_absolute() && data_root.is_absolute(),
        "replay-seed paths must be absolute",
    )?;
    require(
        !data_root.exists(),
        "replay-seed --data-root must not already exist",
    )?;

    let src_db = source_root.join("graph.sqlite3");
    require(src_db.exists(), "source graph.sqlite3 missing")?;
    let key = fixture::space();

    let src_conn = Database::connect(format!("sqlite://{}?mode=ro", src_db.display())).await?;
    let space_row = src_conn
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT peer_id, schema_version, head, change_head, item_count, edge_count \
             FROM weft_item_space WHERE app_id = ? AND workspace_id = ?",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?
        .ok_or("source weft_item_space missing")?;
    let src_peer_id: String = space_row.try_get("", "peer_id")?;
    let src_schema_version: i32 = space_row.try_get("", "schema_version")?;
    let src_head: i64 = space_row.try_get("", "head")?;
    let src_change_head: i64 = space_row.try_get("", "change_head")?;
    let src_item_count: i64 = space_row.try_get("", "item_count")?;
    let src_edge_count: i64 = space_row.try_get("", "edge_count")?;

    let src_shard_rows = src_conn
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT doc_id, kind, records FROM weft_item_shard \
             WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id ASC",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?;
    let mut src_shards: BTreeMap<String, (String, i32)> = BTreeMap::new();
    for row in src_shard_rows {
        src_shards.insert(
            row.try_get("", "doc_id")?,
            (row.try_get("", "kind")?, row.try_get("", "records")?),
        );
    }

    let op_rows = src_conn
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT batch_id, manifest FROM weft_item_operation \
             WHERE app_id = ? AND workspace_id = ? AND applied = 1 AND manifest IS NOT NULL \
             ORDER BY change_sequence ASC",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?;
    let mut operations: Vec<(String, ItemManifest, Vec<ItemFragmentChunk>)> =
        Vec::with_capacity(op_rows.len());
    for row in op_rows {
        let batch_id: String = row.try_get("", "batch_id")?;
        let manifest_bytes: Vec<u8> = row.try_get("", "manifest")?;
        let manifest: ItemManifest = serde_json::from_slice(&manifest_bytes)?;
        let chunk_rows = src_conn
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT doc_id, offset, total_bytes, hash, raw FROM weft_item_fragment_chunk \
                 WHERE app_id = ? AND workspace_id = ? AND batch_id = ? \
                 ORDER BY doc_id ASC, offset ASC",
                [
                    key.app_id.clone().into(),
                    key.workspace_id.clone().into(),
                    batch_id.clone().into(),
                ],
            ))
            .await?;
        let mut chunks = Vec::with_capacity(chunk_rows.len());
        for crow in chunk_rows {
            chunks.push(ItemFragmentChunk {
                batch_id: batch_id.clone(),
                doc_id: crow.try_get("", "doc_id")?,
                offset: crow.try_get::<i32>("", "offset")? as u32,
                total_bytes: crow.try_get::<i32>("", "total_bytes")? as u32,
                hash: crow.try_get("", "hash")?,
                bytes: crow.try_get("", "raw")?,
            });
        }
        operations.push((batch_id, manifest, chunks));
    }
    src_conn.close().await?;

    std::fs::create_dir_all(&data_root)?;
    std::fs::copy(
        source_root.join("fixture.json"),
        data_root.join("fixture.json"),
    )?;
    std::fs::copy(
        source_root.join("identities.bin"),
        data_root.join("identities.bin"),
    )?;

    let dest_db = data_root.join("graph.sqlite3");
    let dest_url = format!("sqlite://{}?mode=rwc", dest_db.display());
    let dest = Store::open(&dest_url).await?;
    let mut total_chunks = 0usize;
    for (_, manifest, chunks) in &operations {
        let accepted = dest.item_receive_manifest(&key, manifest).await?;
        let mut receipt = accepted.receipts[0].clone();
        for chunk in chunks {
            let ack = dest.item_receive_fragment(&key, chunk).await?;
            require(ack.durable, "replay-seed fragment not durable")?;
            receipt = ack.operation.ok_or("replay-seed missing op receipt")?;
            total_chunks += 1;
        }
        require(
            receipt.applied && receipt.durable,
            "replay-seed operation remained pending",
        )?;
    }
    let checkpointed = dest.item_checkpoint(&key).await?;
    // Preserve source peer_id so local mutations allocate into the same owner shards.
    dest.connection()
        .execute_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "UPDATE weft_item_space SET peer_id = ? WHERE app_id = ? AND workspace_id = ?",
            [
                src_peer_id.clone().into(),
                key.app_id.clone().into(),
                key.workspace_id.clone().into(),
            ],
        ))
        .await?;
    dest.close().await?;

    let verify = Store::open_existing(&format!("sqlite://{}", dest_db.display())).await?;
    Store::check_offline(verify.connection()).await?;
    let dest_state = verify.item_state(&key).await?;
    require(
        dest_state.head == src_head as u64
            && dest_state.change_head == src_change_head as u64
            && dest_state.pending == 0
            && dest_state.item_count == src_item_count as u64
            && dest_state.edge_count == src_edge_count as u64,
        "replay-seed destination state mismatch",
    )?;
    let dest_schema_version: i32 = verify
        .connection()
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT schema_version FROM weft_item_space WHERE app_id = ? AND workspace_id = ?",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?
        .ok_or("dest weft_item_space missing")?
        .try_get("", "schema_version")?;
    let dest_shard_rows = verify
        .connection()
        .query_all_raw(Statement::from_sql_and_values(
            DatabaseBackend::Sqlite,
            "SELECT doc_id, kind, records, checkpoint_sequence, tail_batches \
             FROM weft_item_shard WHERE app_id = ? AND workspace_id = ? ORDER BY doc_id ASC",
            [key.app_id.clone().into(), key.workspace_id.clone().into()],
        ))
        .await?;
    let mut dest_shards: BTreeMap<String, (String, i32)> = BTreeMap::new();
    for row in dest_shard_rows {
        let doc_id: String = row.try_get("", "doc_id")?;
        let kind: String = row.try_get("", "kind")?;
        let records: i32 = row.try_get("", "records")?;
        let ckpt_seq: i64 = row.try_get("", "checkpoint_sequence")?;
        let tail_batches: i32 = row.try_get("", "tail_batches")?;
        require(
            ckpt_seq > 0 && tail_batches == 0,
            "replay-seed shard not cleanly checkpointed",
        )?;
        dest_shards.insert(doc_id, (kind, records));
    }
    require(
        dest_shards == src_shards,
        "replay-seed shard IDs or record counts do not match frozen source",
    )?;
    verify.close().await?;

    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema_version": 1,
            "suite": "metadata_scale",
            "phase": "replay-seed",
            "status": "ok",
            "source_root": source_root.display().to_string(),
            "data_root": data_root.display().to_string(),
            "source_schema_version": src_schema_version,
            "dest_schema_version": dest_schema_version,
            "peer_id": src_peer_id,
            "replayed_operations": operations.len(),
            "replayed_chunks": total_chunks,
            "checkpointed_shards": checkpointed,
            "matched_shard_ids": dest_shards.len(),
            "item_count": dest_state.item_count,
            "edge_count": dest_state.edge_count,
            "elapsed_ms": millis(started),
        }))?
    );
    Ok(())
}

struct CrashRng(u64);
impl CrashRng {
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

async fn crash_projection_digest(store: &Store, key: &ItemSpaceKey) -> Result<String> {
    let mut hasher = blake3::Hasher::new();
    let state = store.item_state(key).await?;
    hasher.update(serde_json::to_string(&state)?.as_bytes());
    for sql in [
        "SELECT lower(hex(item_id)), doc_id, kind, types, alive, title, properties \
         FROM weft_item i JOIN weft_item_space_key k ON k.space_id = i.space_id \
         WHERE k.app_id = ? AND k.workspace_id = ? ORDER BY item_id ASC",
        "SELECT lower(hex(edge_id)), doc_id, lower(hex(parent_id)), lower(hex(child_id)), \
         relation_id, types, position, alive, name, properties \
         FROM weft_item_edge e JOIN weft_item_space_key k ON k.space_id = e.space_id \
         WHERE k.app_id = ? AND k.workspace_id = ? ORDER BY edge_id ASC",
    ] {
        let rows = store
            .connection()
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                sql,
                [key.app_id.clone().into(), key.workspace_id.clone().into()],
            ))
            .await?;
        for row in rows {
            for col_idx in 0..10 {
                if let Ok(text) = row.try_get_by_index::<String>(col_idx) {
                    hasher.update(text.as_bytes());
                } else if let Ok(num) = row.try_get_by_index::<i64>(col_idx) {
                    hasher.update(&num.to_le_bytes());
                } else if let Ok(bytes) = row.try_get_by_index::<Vec<u8>>(col_idx) {
                    hasher.update(&bytes);
                } else {
                    break;
                }
                hasher.update(b"|");
            }
        }
    }
    Ok(hasher.finalize().to_hex().to_string())
}

pub(super) async fn run_crash_worker() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(2).collect();
    require(
        args.len() == 3,
        "usage: metadata_scale crash-worker DB_PATH START_BATCH END_BATCH",
    )?;
    let db_path = PathBuf::from(&args[0]);
    let start_batch: usize = args[1].parse()?;
    let end_batch: usize = args[2].parse()?;
    let key = fixture::space();
    let store = Store::open_existing(&format!("sqlite://{}", db_path.display())).await?;

    // Sample deterministic pools of existing F-10k directories, items, and edges.
    let parent_rows = store
        .connection()
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT lower(hex(item_id)) FROM weft_item WHERE alive = 1 AND types LIKE '%directory%' ORDER BY item_id ASC LIMIT 32",
        ))
        .await?;
    let mut parents = Vec::with_capacity(parent_rows.len());
    for row in parent_rows {
        let hex_id: String = row.try_get_by_index(0)?;
        parents.push(Uuid::parse_str(&hex_id)?.to_string());
    }
    let item_rows = store
        .connection()
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT lower(hex(item_id)), alive FROM weft_item WHERE types LIKE '%fixture:work%' ORDER BY item_id ASC LIMIT 512",
        ))
        .await?;
    let mut alive_items = Vec::new();
    let mut dead_items = Vec::new();
    for row in item_rows {
        let hex_id: String = row.try_get_by_index(0)?;
        let alive: i64 = row.try_get_by_index(1)?;
        let id = Uuid::parse_str(&hex_id)?.to_string();
        if alive != 0 {
            alive_items.push(id);
        } else {
            dead_items.push(id);
        }
    }
    let edge_rows = store
        .connection()
        .query_all_raw(Statement::from_string(
            DatabaseBackend::Sqlite,
            "SELECT lower(hex(e.edge_id)) FROM weft_item_edge e \
             JOIN weft_item_name n ON n.space_id = e.space_id AND n.name_id = e.relation_id \
             WHERE e.alive = 1 AND n.name = 'weft:directory_entry' ORDER BY e.edge_id ASC LIMIT 512",
        ))
        .await?;
    let mut alive_edges = Vec::with_capacity(edge_rows.len());
    for row in edge_rows {
        let hex_id: String = row.try_get_by_index(0)?;
        alive_edges.push(Uuid::parse_str(&hex_id)?.to_string());
    }
    require(
        !parents.is_empty() && !alive_items.is_empty() && !alive_edges.is_empty(),
        "crash-worker found empty F-10k pools",
    )?;

    for batch_idx in start_batch..=end_batch {
        let mut rng = CrashRng(0x31f1_0000_u64.wrapping_add(batch_idx as u64 * 31));
        let cmd = format!("stage3-crash-1000-batch-{batch_idx:04}");
        let op = rng.range(7);
        let mutations: Vec<ItemMutation> = match op {
            0 => {
                let parent = parents[rng.range(parents.len())].clone();
                vec![
                    ItemMutation::Create {
                        temp_id: "c-item".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![model::WORK.into()],
                        title: format!("Crash Work {batch_idx}"),
                        properties: ItemProperties::from([
                            ("ordinal".into(), json!(100_000 + batch_idx)),
                            ("rating".into(), json!(batch_idx % 5)),
                        ]),
                        file: None,
                    },
                    ItemMutation::Link {
                        temp_id: "c-edge".into(),
                        parent: ItemRef::Id(parent),
                        child: ItemRef::Temp("c-item".into()),
                        relation: DIRECTORY_RELATION.into(),
                        types: vec![],
                        name: format!("crash-{batch_idx:04}.bin"),
                        properties: ItemProperties::from([("role".into(), json!("crash"))]),
                        order: ItemOrderTarget::End,
                    },
                ]
            }
            1 => {
                let target = alive_items[rng.range(alive_items.len())].clone();
                vec![
                    ItemMutation::SetTitle {
                        item: ItemRef::Id(target.clone()),
                        title: format!("Crash Edited {batch_idx}"),
                    },
                    ItemMutation::EditProperties {
                        item: ItemRef::Id(target),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: vec![],
                            key: "rating".into(),
                            value: ItemPropertyValue::Json(json!((batch_idx % 10) + 1)),
                        }],
                    },
                ]
            }
            2 => {
                let edge_id = alive_edges[rng.range(alive_edges.len())].clone();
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
                            key: "confirmed".into(),
                            value: ItemPropertyValue::Json(json!(batch_idx % 2 == 0)),
                        }],
                    },
                ]
            }
            3 => {
                let edge_id = alive_edges[rng.range(alive_edges.len())].clone();
                vec![ItemMutation::SetEdgeName {
                    edge_id,
                    name: format!("moved-{batch_idx:04}.bin"),
                }]
            }
            4 if alive_edges.len() > 32 => {
                let idx = rng.range(alive_edges.len());
                let edge_id = alive_edges.remove(idx);
                vec![ItemMutation::Unlink { edge_id }]
            }
            5 if alive_items.len() > 32 => {
                let idx = rng.range(alive_items.len());
                let target = alive_items.remove(idx);
                dead_items.push(target.clone());
                vec![ItemMutation::Delete {
                    item: ItemRef::Id(target),
                }]
            }
            6 if !dead_items.is_empty() => {
                let idx = rng.range(dead_items.len());
                let target = dead_items.remove(idx);
                alive_items.push(target.clone());
                vec![ItemMutation::Restore {
                    item: ItemRef::Id(target),
                }]
            }
            _ => {
                let target = alive_items[rng.range(alive_items.len())].clone();
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(target),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![],
                        key: "rating".into(),
                        value: ItemPropertyValue::Json(json!(batch_idx)),
                    }],
                }]
            }
        };
        let res = store.item_mutate(&key, &cmd, None, &mutations).await?;
        require(
            res.receipt.applied && res.receipt.durable,
            "crash-worker batch failed",
        )?;
        if let Some(id) = res.created_items.get("c-item") {
            alive_items.push(id.clone());
        }
        if let Some(id) = res.created_edges.get("c-edge") {
            alive_edges.push(id.clone());
        }
    }

    // Signal parent that end_batch is durably committed and wait for SIGKILL without closing Store.
    println!("READY_FOR_SIGKILL");
    std::io::Write::flush(&mut std::io::stdout())?;
    std::thread::sleep(std::time::Duration::from_secs(60));
    std::process::abort();
}

async fn measure_crash_1000(base_store: &Store, scratch: &Path) -> Result<Value> {
    let started = Instant::now();
    let crash_db = scratch.join("crash_1000/graph.sqlite3");
    vacuum_copy(base_store, &crash_db).await?;
    let key = fixture::space();
    let base_state = base_store.item_state(&key).await?;
    let exe = std::env::current_exe()?;

    let mut rng = CrashRng(0x57a9_e310_2026);
    let mut kill_set = BTreeSet::new();
    kill_set.insert(1000usize);
    while kill_set.len() < 20 {
        kill_set.insert(1 + rng.range(999));
    }
    let kill_points: Vec<usize> = kill_set.into_iter().collect();

    let mut start_batch = 1usize;
    let mut kills_with_live_tails = 0usize;
    let mut max_live_tail_batches = 0i64;
    let mut max_live_tail_bytes = 0i64;
    let mut offline_check_passes = 0usize;

    for &kill_at in &kill_points {
        let mut child = Command::new(&exe)
            .arg("crash-worker")
            .arg(&crash_db)
            .arg(start_batch.to_string())
            .arg(kill_at.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let stdout = child.stdout.take().ok_or("crash-worker missing stdout")?;
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        require(
            line.trim() == "READY_FOR_SIGKILL",
            "crash-worker did not reach READY_FOR_SIGKILL",
        )?;
        // Send real POSIX SIGKILL while Store is still open with live uncheckpointed tails.
        child.kill()?;
        let status = child.wait()?;
        require(!status.success(), "crash-worker survived SIGKILL")?;

        let inspect = Store::open_existing(&format!("sqlite://{}", crash_db.display())).await?;
        Store::check_offline(inspect.connection()).await?;
        offline_check_passes += 1;
        let state = inspect.item_state(&key).await?;
        let expected_head = base_state.head + kill_at as u64;
        require(
            state.head == expected_head
                && state.change_head == expected_head
                && state.pending == 0
                && state
                    .applied_version
                    .iter()
                    .map(|v| v.counter as u64)
                    .sum::<u64>()
                    == expected_head,
            "post-SIGKILL state or VV mismatch",
        )?;
        let tail_row = inspect
            .connection()
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Sqlite,
                "SELECT COALESCE(SUM(tail_batches), 0), COALESCE(SUM(tail_bytes), 0) \
                 FROM weft_item_shard WHERE app_id = ? AND workspace_id = ?",
                [key.app_id.clone().into(), key.workspace_id.clone().into()],
            ))
            .await?
            .ok_or("tail summary query returned no row")?;
        let tb: i64 = tail_row.try_get_by_index(0)?;
        let tbytes: i64 = tail_row.try_get_by_index(1)?;
        if tb > 0 {
            kills_with_live_tails += 1;
        }
        max_live_tail_batches = max_live_tail_batches.max(tb);
        max_live_tail_bytes = max_live_tail_bytes.max(tbytes);
        inspect.close().await?;
        start_batch = kill_at + 1;
    }

    let verify = Store::open_existing(&format!("sqlite://{}", crash_db.display())).await?;
    Store::check_offline(verify.connection()).await?;
    offline_check_passes += 1;
    let pre_state = verify.item_state(&key).await?;
    let pre_digest = crash_projection_digest(&verify, &key).await?;
    let genesis_state = verify.item_rebuild_from_genesis(&key).await?;
    let genesis_digest = crash_projection_digest(&verify, &key).await?;
    require(
        genesis_state == pre_state,
        "post-crash-1000 item_rebuild_from_genesis state mismatch",
    )?;
    require(
        genesis_digest == pre_digest,
        "post-crash-1000 item_rebuild_from_genesis projection digest mismatch",
    )?;
    let checkpoint_rebuilt_state = verify.item_rebuild(&key).await?;
    let checkpoint_rebuilt_digest = crash_projection_digest(&verify, &key).await?;
    require(
        checkpoint_rebuilt_state == pre_state,
        "post-crash-1000 checkpoint item_rebuild state mismatch",
    )?;
    require(
        checkpoint_rebuilt_digest == pre_digest,
        "post-crash-1000 checkpoint item_rebuild projection digest mismatch",
    )?;
    let final_checkpointed = verify.item_checkpoint(&key).await?;
    Store::check_offline(verify.connection()).await?;
    offline_check_passes += 1;
    verify.close().await?;

    Ok(json!({
        "batches_applied": 1000,
        "hard_kills": kill_points.len(),
        "kill_signal": "SIGKILL",
        "kill_points": kill_points,
        "kills_with_live_tails": kills_with_live_tails,
        "max_live_tail_batches": max_live_tail_batches,
        "max_live_tail_bytes": max_live_tail_bytes,
        "offline_check_passes": offline_check_passes,
        "final_head": pre_state.head,
        "final_item_count": pre_state.item_count,
        "final_edge_count": pre_state.edge_count,
        "reference_mode": "from_genesis",
        "from_genesis_state_vv_match": true,
        "from_genesis_projection_digest_match": true,
        "checkpoint_rebuild_state_vv_match": true,
        "checkpoint_rebuild_projection_digest_match": true,
        "state_vv_match": true,
        "projection_digest": pre_digest,
        "projection_digest_match": true,
        "final_checkpointed_shards": final_checkpointed,
        "elapsed_ms": millis(started),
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
            let result = store.item_mutate(&key, cmd_id, None, mutations).await?;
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
        "weft_item_eav_int",
        "weft_item_eav_real",
        "weft_item_eav_str",
        "weft_item_value_route",
        "weft_item_presence",
        "weft_item_eav_ref",
        "weft_item_eav_date",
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
        let result = row_store.item_mutate(&key, cmd_id, None, mutations).await?;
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

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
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
    if case == Some("crash-1000") {
        out.insert(
            "crash_1000".into(),
            measure_crash_1000(store, scratch.path()).await?,
        );
    }
    require(
        !out.is_empty(),
        "stage3-metrics --case must be one of f-page, cold-open, prop10k, crash-1000",
    )?;
    Ok(Value::Object(out))
}
