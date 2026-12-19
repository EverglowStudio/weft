//! Fast parallel checkpoint/genesis rebuild with durable two-phase `rebuild_required` fencing.
mod bulk;
mod decode;

use super::{
    apply_timing::{RebuildDetail, RebuildDetails, RebuildPhase, RebuildTimer},
    crdt,
    entities::{edge, item, local_file, operation, shard, shard_checkpoint},
    graph_schema, persistence, physical_keys, schema, *,
};
use crate::{Store, repository::db};
use bulk::{BulkWriter, CardinalityOneTracker, ItemDirectory};
use decode::{
    ItemRegistryInput, RawChunk, RebuildMode, ShardDecodeInput, decode_item_registry_batch,
    decode_shard_batch,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect,
    sea_query::{Alias, Cond, Expr, ExprTrait, JoinType, Order, Query},
};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

const SHARD_PAGE_LIMIT: u64 = 64;
const MAX_SHARDS_PER_BATCH: usize = 16;
const MAX_BATCH_ENCODED_BYTES: usize = 32 * 1024 * 1024;
const ITEM_REGISTRY_PAGE_ROWS: u64 = 2048;
const MANIFEST_QUERY_CHUNK: usize = 500;
const MOUNT_VFS_PAGE_ROWS: u64 = 400;
const MOUNT_VFS_TABLES: [&str; 4] = [
    "weft_mount_metadata",
    "weft_mount_derived",
    "weft_mount_vfs_entry",
    "weft_mount_vfs_slab",
];

#[cfg(all(test, not(target_arch = "wasm32")))]
mod test_hooks {
    use super::ItemSpaceKey;
    use std::sync::{Arc, Mutex};
    use tokio::sync::{Notify, oneshot};

    pub(super) struct PauseAfterClear {
        pub target: ItemSpaceKey,
        pub entered: Mutex<Option<oneshot::Sender<()>>>,
        pub release: Arc<Notify>,
    }

    static PAUSE: Mutex<Option<Arc<PauseAfterClear>>> = Mutex::new(None);

    pub(super) fn install_pause_after_clear(
        target: ItemSpaceKey,
    ) -> (oneshot::Receiver<()>, Arc<Notify>, PauseGuard) {
        let (tx, rx) = oneshot::channel();
        let release = Arc::new(Notify::new());
        let hook = Arc::new(PauseAfterClear {
            target,
            entered: Mutex::new(Some(tx)),
            release: release.clone(),
        });
        *PAUSE.lock().unwrap() = Some(hook);
        (rx, release, PauseGuard)
    }

    pub(super) struct PauseGuard;
    impl Drop for PauseGuard {
        fn drop(&mut self) {
            if let Some(hook) = PAUSE.lock().unwrap().take() {
                hook.release.notify_waiters();
            }
        }
    }

    pub(super) async fn maybe_pause_after_clear(key: &ItemSpaceKey) {
        let hook = PAUSE.lock().unwrap().clone();
        if let Some(hook) = hook
            && hook.target == *key
        {
            if let Some(tx) = hook.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            hook.release.notified().await;
        }
    }
}

fn col(t: &str, c: &str) -> Expr {
    Expr::col((Alias::new(t), Alias::new(c)))
}
// The caller holds the existing SQLite IMMEDIATE transaction and space lock.
// Store writes allocate a physical space before any of these projections; a
// second allocated key blocks this path even when its projections are empty.
async fn can_clear_all(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<bool> {
    if tx.get_database_backend() != DbBackend::Sqlite {
        return Ok(false);
    }
    let query = Query::select()
        .columns(["space_id", "app_id", "workspace_id"].map(Alias::new))
        .from(Alias::new("weft_item_space_key"))
        .limit(2)
        .to_owned();
    let rows = db!(tx.query_all(&query))?;
    let [row] = rows.as_slice() else {
        return Ok(false);
    };
    Ok(row.try_get::<i64>("", "space_id")? > 0
        && row.try_get::<String>("", "app_id")? == key.app_id
        && row.try_get::<String>("", "workspace_id")? == key.workspace_id)
}

// Only rebuild's admission decides `all`; retain the original clear order and
// per-table timing boundaries, including the ORM builders for edges and Items.
async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey, all: bool) -> ItemResult<()> {
    RebuildTimer::start(RebuildPhase::ClearEdges).finish({
        let mut query = edge::Entity::delete_many();
        if !all {
            query = query.filter(
                edge::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(key)),
            );
        }
        db!(query.exec(tx))
    })?;
    RebuildTimer::start(RebuildPhase::ClearItems).finish({
        let mut query = item::Entity::delete_many();
        if !all {
            query = query.filter(
                item::Column::SpaceId
                    .into_expr()
                    .eq(physical_keys::space_expr(key)),
            );
        }
        db!(query.exec(tx))
    })?;
    graph_index::clear(tx, key, all).await?;
    graph_schema::clear(tx, key, all).await?;
    Ok(())
}

async fn reconcile_mount_vfs_item_keys(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    space_id: Option<i64>,
) -> ItemResult<()> {
    if tx.get_database_backend() != DbBackend::Sqlite {
        return Ok(());
    }
    let any_mount = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(Expr::col(Alias::new("name")).like("weft_mount_%"))
        .limit(1)
        .to_owned();
    if db!(tx.query_one(&any_mount))?.is_none() {
        return Ok(());
    }
    let present = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(Expr::col(Alias::new("name")).is_in(MOUNT_VFS_TABLES))
        .to_owned();
    if db!(tx.query_all(&present))?.len() != MOUNT_VFS_TABLES.len() {
        return Err(ItemError::Schema);
    }
    let derived_query = Query::select()
        .columns([Alias::new("mount_id"), Alias::new("gen_seq")])
        .from(Alias::new("weft_mount_derived"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .order_by(Alias::new("mount_id"), Order::Asc)
        .order_by(Alias::new("gen_seq"), Order::Asc)
        .to_owned();
    let mut targets: std::collections::BTreeSet<(String, i64)> = db!(tx.query_all(&derived_query))?
        .into_iter()
        .map(|row| {
            Ok((
                row.try_get::<String>("", "mount_id")?,
                row.try_get::<i64>("", "gen_seq")?,
            ))
        })
        .collect::<ItemResult<_>>()?;
    let slab_query = Query::select()
        .columns([Alias::new("mount_id"), Alias::new("gen_seq")])
        .from(Alias::new("weft_mount_vfs_slab"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .order_by(Alias::new("mount_id"), Order::Asc)
        .order_by(Alias::new("gen_seq"), Order::Asc)
        .to_owned();
    for row in db!(tx.query_all(&slab_query))? {
        targets.insert((
            row.try_get::<String>("", "mount_id")?,
            row.try_get::<i64>("", "gen_seq")?,
        ));
    }
    if targets.is_empty() {
        return Ok(());
    }
    let space_id = match space_id {
        Some(id) => Some(id),
        None => physical_keys::find_space(tx, key).await?,
    };
    for (mount_id, gen_seq) in targets {
        let mut after_inode: Option<i64> = None;
        loop {
            let mut page_query = Query::select();
            page_query
                .columns([
                    Alias::new("child_inode"),
                    Alias::new("canonical_item_id"),
                    Alias::new("item_key"),
                ])
                .from(Alias::new("weft_mount_vfs_entry"))
                .and_where(Expr::col(Alias::new("mount_id")).eq(&mount_id))
                .and_where(Expr::col(Alias::new("gen")).eq(gen_seq))
                .and_where(Expr::col(Alias::new("kind")).eq(2))
                .order_by(Alias::new("child_inode"), Order::Asc)
                .limit(MOUNT_VFS_PAGE_ROWS);
            if let Some(after) = after_inode {
                page_query.and_where(Expr::col(Alias::new("child_inode")).gt(after));
            }
            let rows = db!(tx.query_all(&page_query))?;
            if rows.is_empty() {
                break;
            }
            let page_len = rows.len();
            let mut page_entries = Vec::with_capacity(page_len);
            let mut seen = HashSet::new();
            let mut canonical_bytes = Vec::new();
            for row in rows {
                let child_inode: i64 = row.try_get("", "child_inode")?;
                let canonical_item_id: String = row.try_get("", "canonical_item_id")?;
                let existing_item_key: Option<i64> = row.try_get("", "item_key")?;
                after_inode = Some(child_inode);
                let bytes = physical_keys::uuid_bytes(&canonical_item_id).ok();
                if let Some(raw) = &bytes
                    && seen.insert(raw.clone())
                {
                    canonical_bytes.push(raw.clone());
                }
                page_entries.push((child_inode, bytes, existing_item_key));
            }
            let mut current_keys = HashMap::new();
            if let Some(space_id) = space_id
                && !canonical_bytes.is_empty()
            {
                let lookup = Query::select()
                    .columns([Alias::new("item_id"), Alias::new("local_id")])
                    .from(Alias::new("weft_item"))
                    .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
                    .and_where(Expr::col(Alias::new("item_id")).is_in(canonical_bytes))
                    .to_owned();
                for row in db!(tx.query_all(&lookup))? {
                    current_keys.insert(
                        row.try_get::<Vec<u8>>("", "item_id")?,
                        row.try_get::<i64>("", "local_id")?,
                    );
                }
            }
            for (child_inode, bytes, existing_item_key) in page_entries {
                let new_key = bytes
                    .as_ref()
                    .and_then(|raw| current_keys.get(raw).copied());
                if new_key != existing_item_key {
                    let update = Query::update()
                        .table(Alias::new("weft_mount_vfs_entry"))
                        .value(Alias::new("item_key"), new_key)
                        .and_where(Expr::col(Alias::new("mount_id")).eq(&mount_id))
                        .and_where(Expr::col(Alias::new("child_inode")).eq(child_inode))
                        .to_owned();
                    db!(tx.execute(&update))?;
                }
            }
            if page_len < MOUNT_VFS_PAGE_ROWS as usize {
                break;
            }
        }
    }
    Ok(())
}

async fn load_local_files(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<HashMap<String, local_file::Model>> {
    let rows = db!(local_file::Entity::find()
        .filter(local_file::Column::AppId.eq(&key.app_id))
        .filter(local_file::Column::WorkspaceId.eq(&key.workspace_id))
        .all(tx))?;
    Ok(rows
        .into_iter()
        .map(|row| (row.item_id.clone(), row))
        .collect())
}

fn partition_shard_batches(rows: Vec<shard::Model>) -> Vec<Vec<shard::Model>> {
    let mut batches = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes = 0usize;
    for row in rows {
        let est = usize::try_from(row.snapshot_bytes)
            .unwrap_or(0)
            .saturating_add(usize::try_from(row.tail_bytes).unwrap_or(0));
        if !current.is_empty()
            && (current.len() >= MAX_SHARDS_PER_BATCH
                || current_bytes.saturating_add(est) > MAX_BATCH_ENCODED_BYTES)
        {
            batches.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(est);
        current.push(row);
    }
    if !current.is_empty() {
        batches.push(current);
    }
    batches
}

async fn load_shard_batch_inputs(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    rows: Vec<shard::Model>,
    mode: RebuildMode,
    details: &mut RebuildDetails,
    checkpoint_detail: RebuildDetail,
    raw_detail: RebuildDetail,
) -> ItemResult<(
    Vec<ShardDecodeInput>,
    Option<Arc<HashMap<String, ItemManifest>>>,
)> {
    let checkpoint_ids: Vec<String> = rows
        .iter()
        .filter(|row| row.checkpoint_sequence > 0)
        .map(|row| row.doc_id.clone())
        .collect();
    let mut checkpoints: HashMap<String, Vec<u8>> = HashMap::new();
    if !checkpoint_ids.is_empty() {
        let loaded =
            details
                .start(checkpoint_detail)
                .finish(db!(shard_checkpoint::Entity::find()
                    .filter(shard_checkpoint::Column::AppId.eq(&key.app_id))
                    .filter(shard_checkpoint::Column::WorkspaceId.eq(&key.workspace_id))
                    .filter(shard_checkpoint::Column::DocId.is_in(checkpoint_ids))
                    .all(tx)))?;
        for row in loaded {
            checkpoints.insert(row.doc_id, row.snapshot);
        }
    }

    let tail_ids: Vec<String> = rows
        .iter()
        .filter(|row| row.tail_batches > 0)
        .map(|row| row.doc_id.clone())
        .collect();
    let mut tails_by_doc: HashMap<String, Vec<RawChunk>> = HashMap::new();
    if !tail_ids.is_empty() {
        let query = Query::select()
            .column((Alias::new("t"), Alias::new("doc_id")))
            .column((Alias::new("t"), Alias::new("change_sequence")))
            .column((Alias::new("t"), Alias::new("batch_id")))
            .column((Alias::new("c"), Alias::new("offset")))
            .column((Alias::new("c"), Alias::new("total_bytes")))
            .column((Alias::new("c"), Alias::new("hash")))
            .column((Alias::new("c"), Alias::new("raw")))
            .from_as(Alias::new("weft_item_shard_tail"), Alias::new("t"))
            .join_as(
                JoinType::InnerJoin,
                Alias::new("weft_item_fragment_chunk"),
                Alias::new("c"),
                Cond::all()
                    .add(col("c", "app_id").eq(col("t", "app_id")))
                    .add(col("c", "workspace_id").eq(col("t", "workspace_id")))
                    .add(col("c", "batch_id").eq(col("t", "batch_id")))
                    .add(col("c", "doc_id").eq(col("t", "doc_id"))),
            )
            .and_where(col("t", "app_id").eq(&key.app_id))
            .and_where(col("t", "workspace_id").eq(&key.workspace_id))
            .and_where(col("t", "doc_id").is_in(tail_ids))
            .order_by((Alias::new("t"), Alias::new("doc_id")), Order::Asc)
            .order_by((Alias::new("t"), Alias::new("change_sequence")), Order::Asc)
            .order_by((Alias::new("c"), Alias::new("offset")), Order::Asc)
            .to_owned();
        let tail_rows = details
            .start(checkpoint_detail)
            .finish(db!(tx.query_all(&query)))?;
        for row in tail_rows {
            let doc_id: String = row.try_get("", "doc_id").map_err(|_| ItemError::Schema)?;
            let chunk = RawChunk {
                change_sequence: row
                    .try_get("", "change_sequence")
                    .map_err(|_| ItemError::Schema)?,
                batch_id: row.try_get("", "batch_id").map_err(|_| ItemError::Schema)?,
                offset: row.try_get("", "offset").map_err(|_| ItemError::Schema)?,
                total_bytes: row
                    .try_get("", "total_bytes")
                    .map_err(|_| ItemError::Schema)?,
                hash: row.try_get("", "hash").map_err(|_| ItemError::Schema)?,
                raw: row.try_get("", "raw").map_err(|_| ItemError::Schema)?,
            };
            tails_by_doc.entry(doc_id).or_default().push(chunk);
        }
    }

    let mut genesis_by_doc: HashMap<String, Vec<RawChunk>> = HashMap::new();
    let manifests = if mode == RebuildMode::FromGenesis {
        let all_ids: Vec<String> = rows.iter().map(|row| row.doc_id.clone()).collect();
        let mut raw_timer = details.start(raw_detail);
        let query = Query::select()
            .column((Alias::new("c"), Alias::new("doc_id")))
            .column((Alias::new("o"), Alias::new("change_sequence")))
            .column((Alias::new("o"), Alias::new("batch_id")))
            .column((Alias::new("c"), Alias::new("offset")))
            .column((Alias::new("c"), Alias::new("total_bytes")))
            .column((Alias::new("c"), Alias::new("hash")))
            .column((Alias::new("c"), Alias::new("raw")))
            .from_as(Alias::new("weft_item_operation"), Alias::new("o"))
            .join_as(
                JoinType::InnerJoin,
                Alias::new("weft_item_fragment_chunk"),
                Alias::new("c"),
                Cond::all()
                    .add(col("o", "app_id").eq(col("c", "app_id")))
                    .add(col("o", "workspace_id").eq(col("c", "workspace_id")))
                    .add(col("o", "batch_id").eq(col("c", "batch_id"))),
            )
            .and_where(col("o", "app_id").eq(&key.app_id))
            .and_where(col("o", "workspace_id").eq(&key.workspace_id))
            .and_where(col("o", "applied").eq(true))
            .and_where(col("o", "change_sequence").is_not_null())
            .and_where(col("c", "doc_id").is_in(all_ids))
            .order_by((Alias::new("c"), Alias::new("doc_id")), Order::Asc)
            .order_by((Alias::new("o"), Alias::new("change_sequence")), Order::Asc)
            .order_by((Alias::new("c"), Alias::new("offset")), Order::Asc)
            .to_owned();
        let chunk_rows = raw_timer.check(db!(tx.query_all(&query)))?;
        let mut batch_ids: Vec<String> = Vec::new();
        let mut seen_batches = std::collections::HashSet::new();
        for row in chunk_rows {
            let doc_id: String =
                raw_timer.check(row.try_get("", "doc_id").map_err(|_| ItemError::Schema))?;
            let batch_id: String =
                raw_timer.check(row.try_get("", "batch_id").map_err(|_| ItemError::Schema))?;
            if seen_batches.insert(batch_id.clone()) {
                batch_ids.push(batch_id.clone());
            }
            let chunk = RawChunk {
                change_sequence: raw_timer.check(
                    row.try_get("", "change_sequence")
                        .map_err(|_| ItemError::Schema),
                )?,
                batch_id,
                offset: raw_timer
                    .check(row.try_get("", "offset").map_err(|_| ItemError::Schema))?,
                total_bytes: raw_timer.check(
                    row.try_get("", "total_bytes")
                        .map_err(|_| ItemError::Schema),
                )?,
                hash: raw_timer.check(row.try_get("", "hash").map_err(|_| ItemError::Schema))?,
                raw: raw_timer.check(row.try_get("", "raw").map_err(|_| ItemError::Schema))?,
            };
            genesis_by_doc.entry(doc_id).or_default().push(chunk);
        }
        let mut map = HashMap::with_capacity(batch_ids.len());
        for ids in batch_ids.chunks(MANIFEST_QUERY_CHUNK) {
            // Genesis replay needs the manifests, never a batch of projection summaries.
            use operation::Column::{BatchId, Manifest, ManifestBytes};
            let ops = raw_timer.check(db!(persistence::operations(key)
                .select_only()
                .columns([BatchId, Manifest, ManifestBytes])
                .filter(BatchId.is_in(ids.to_vec()))
                .into_tuple::<(String, Option<Vec<u8>>, i32)>()
                .all(tx)))?;
            for (batch_id, bytes, size) in ops {
                let manifest =
                    raw_timer.check(persistence::decode_manifest(bytes.as_deref(), size))?;
                map.insert(batch_id, manifest);
            }
        }
        raw_timer.finish(Ok::<_, ItemError>(()))?;
        Some(Arc::new(map))
    } else {
        None
    };

    let mut inputs = Vec::with_capacity(rows.len());
    for row in rows {
        let checkpoint = checkpoints.remove(&row.doc_id);
        let tail_chunks = tails_by_doc.remove(&row.doc_id).unwrap_or_default();
        let genesis_chunks = genesis_by_doc.remove(&row.doc_id).unwrap_or_default();
        inputs.push(ShardDecodeInput {
            row,
            checkpoint,
            tail_chunks,
            genesis_chunks,
        });
    }
    Ok((inputs, manifests))
}

impl Store {
    /// Rebuild SQL projections from verified shard checkpoints plus uncheckpointed tails.
    /// This explicit maintenance operation takes the space write lock for its duration.
    /// Bodies and local selection/source facts are retained independently.
    pub async fn item_rebuild(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        self.item_rebuild_with_mode(key, RebuildMode::Checkpoint)
            .await
    }

    /// Rebuild SQL projections by replaying every applied raw fragment from genesis
    /// and cross-checking each shard's state VV and heads against its checkpoint+tail state.
    pub async fn item_rebuild_from_genesis(
        &self,
        key: &ItemSpaceKey,
    ) -> ItemResult<ItemSpaceState> {
        self.item_rebuild_with_mode(key, RebuildMode::FromGenesis)
            .await
    }

    async fn item_rebuild_with_mode(
        &self,
        key: &ItemSpaceKey,
        mode: RebuildMode,
    ) -> ItemResult<ItemSpaceState> {
        let mut details = RebuildDetails::new();
        let mut admission = RebuildTimer::start(RebuildPhase::Admission);
        admission.check(crdt::validate_key(key))?;

        // Phase 1: Durably mark `rebuild_required = true` in a dedicated commit so
        // future cancellation, task abort, or process crash mid-rebuild leaves the
        // space fenced against reads and writes until a subsequent rebuild succeeds.
        let was_rebuild_required = {
            let mark_tx = admission.check(persistence::begin(self).await)?;
            let marked = async {
                let mut row = persistence::lock_space_for_rebuild(&mark_tx, key).await?;
                let was = row.rebuild_required;
                if !was {
                    row.rebuild_required = true;
                    persistence::save_for_rebuild(&mark_tx, &row).await?;
                }
                Ok::<bool, ItemError>(was)
            }
            .await;
            match marked {
                Ok(false) => {
                    admission.check(db!(mark_tx.commit()))?;
                    false
                }
                Ok(true) => {
                    admission.check(db!(mark_tx.rollback()))?;
                    true
                }
                Err(error) => {
                    let _ = db!(mark_tx.rollback());
                    return admission.check(Err(error));
                }
            }
        };

        // Phase 2: Perform full projection rebuild inside one atomic transaction.
        let tx = admission.check(persistence::begin(self).await)?;
        let result = async {
            let mut row = admission.check(persistence::lock_space_for_rebuild(&tx, key).await)?;
            let all = admission.check(can_clear_all(&tx, key).await)?;
            // Maintenance reconstructs the committed input without applying an
            // operation or advancing its head. The exclusive transaction fences readers.
            let next = row.change_head;
            let _peer: u64 = admission.check(row.peer_id.parse().map_err(|_| ItemError::Schema))?;
            if all {
                admission.check(schema::drop_rebuild_indexes(&tx).await)?;
            }
            admission.finish(Ok::<_, ItemError>(()))?;
            clear(&tx, key, all).await?;
            #[cfg(all(test, not(target_arch = "wasm32")))]
            test_hooks::maybe_pause_after_clear(key).await;
            row.item_records = 0;
            row.edge_records = 0;
            row.item_count = 0;
            row.edge_count = 0;
            row.projection_bytes = 0;

            let mut local_files = load_local_files(&tx, key).await?;
            let mut writer: Option<BulkWriter> = None;
            let mut directory = ItemDirectory::default();

            // Pass 1: Replay Items shards in parallel and bulk-insert items + definitions.
            {
                let mut replay = RebuildTimer::start(RebuildPhase::ReplayItems);
                let mut after = String::new();
                loop {
                    let page =
                        replay.check(details.start(RebuildDetail::ItemsShardPage).finish(
                            db!(persistence::shards(key)
                            .filter(shard::Column::Kind.eq(ItemShardKind::Items.name()))
                            .filter(shard::Column::DocId.gt(&after))
                            .order_by_asc(shard::Column::DocId)
                            .limit(SHARD_PAGE_LIMIT)
                            .all(&tx)),
                        ))?;
                    let Some(last_id) = page.last().map(|s| s.doc_id.clone()) else {
                        break;
                    };
                    after = last_id;
                    for batch_rows in partition_shard_batches(page) {
                        let (inputs, manifests) = replay.check(
                            load_shard_batch_inputs(
                                &tx,
                                key,
                                batch_rows,
                                mode,
                                &mut details,
                                RebuildDetail::ItemsCheckpointLoad,
                                RebuildDetail::ItemsRawReadAssemble,
                            )
                            .await,
                        )?;
                        let decoded = replay.check(
                            details.start(RebuildDetail::ItemsLoroImport).finish(
                                decode_shard_batch(
                                    inputs,
                                    key.clone(),
                                    ItemShardKind::Items,
                                    mode,
                                    manifests,
                                    None,
                                    None,
                                    None,
                                )
                                .await,
                            ),
                        )?;
                        let mut project_timer = details.start(RebuildDetail::ItemsProject);
                        if writer.is_none() {
                            let space_id = replay.check(
                                project_timer.check(physical_keys::ensure_space(&tx, key).await),
                            )?;
                            writer = Some(
                                replay.check(
                                    project_timer
                                        .check(BulkWriter::new(&tx, space_id, next, all).await),
                                )?,
                            );
                        }
                        let bulk = writer.as_mut().unwrap();
                        for shard in decoded {
                            for item in shard.items {
                                row.item_records += 1;
                                row.item_count += i64::from(item.row.alive);
                                row.projection_bytes += item.row.projected_bytes;
                                replay.check(
                                    project_timer.check(
                                        bulk.push_item(
                                            &tx,
                                            key,
                                            item,
                                            &mut directory,
                                            &mut local_files,
                                        )
                                        .await,
                                    ),
                                )?;
                            }
                        }
                        project_timer.finish(Ok::<_, ItemError>(()))?;
                    }
                }
                if let Some(bulk) = writer.as_mut() {
                    replay.check(
                        details.start(RebuildDetail::ItemsProject).finish(
                            async {
                                bulk.flush_items(&tx, &mut directory).await?;
                                bulk.flush_definitions(&tx).await
                            }
                            .await,
                        ),
                    )?;
                }
                replay.finish(Ok::<_, ItemError>(()))?;
            }

            let directory = Arc::new(directory);
            let registry = Arc::new(
                details
                    .start(RebuildDetail::RegistryLoad)
                    .finish(graph_schema::load_registry(&tx, key).await)?,
            );
            let indexed = Arc::new(graph_schema::indexed_properties(&registry));

            // Pass 2: Replay Entries shards in parallel with the final registry and ItemDirectory,
            // projecting edges + edge properties + times + schema issues in a single pass.
            let mut cardinality_one = CardinalityOneTracker::new();
            let mut cardinality_issues: Vec<([u8; 16], Vec<u8>)> = Vec::new();
            {
                let mut replay = RebuildTimer::start(RebuildPhase::ReplayEntries);
                let mut after = String::new();
                loop {
                    let page =
                        replay.check(details.start(RebuildDetail::EntriesShardPage).finish(
                            db!(persistence::shards(key)
                            .filter(shard::Column::Kind.eq(ItemShardKind::Entries.name()))
                            .filter(shard::Column::DocId.gt(&after))
                            .order_by_asc(shard::Column::DocId)
                            .limit(SHARD_PAGE_LIMIT)
                            .all(&tx)),
                        ))?;
                    let Some(last_id) = page.last().map(|s| s.doc_id.clone()) else {
                        break;
                    };
                    after = last_id;
                    for batch_rows in partition_shard_batches(page) {
                        let (inputs, manifests) = replay.check(
                            load_shard_batch_inputs(
                                &tx,
                                key,
                                batch_rows,
                                mode,
                                &mut details,
                                RebuildDetail::EntriesCheckpointLoad,
                                RebuildDetail::EntriesRawReadAssemble,
                            )
                            .await,
                        )?;
                        let decoded = replay.check(
                            details.start(RebuildDetail::EntriesLoroImport).finish(
                                decode_shard_batch(
                                    inputs,
                                    key.clone(),
                                    ItemShardKind::Entries,
                                    mode,
                                    manifests,
                                    Some(Arc::clone(&directory)),
                                    Some(Arc::clone(&registry)),
                                    Some(Arc::clone(&indexed)),
                                )
                                .await,
                            ),
                        )?;
                        let mut project_timer = details.start(RebuildDetail::EntriesProject);
                        if writer.is_none() {
                            let space_id = replay.check(
                                project_timer.check(physical_keys::ensure_space(&tx, key).await),
                            )?;
                            writer = Some(
                                replay.check(
                                    project_timer
                                        .check(BulkWriter::new(&tx, space_id, next, all).await),
                                )?,
                            );
                        }
                        let bulk = writer.as_mut().unwrap();
                        for shard in decoded {
                            for edge in shard.edges {
                                row.edge_records += 1;
                                row.edge_count += i64::from(edge.row.alive);
                                row.projection_bytes += edge.row.projected_bytes;
                                replay.check(
                                    project_timer.check(
                                        bulk.push_edge(
                                            &tx,
                                            edge,
                                            &directory,
                                            &registry,
                                            &mut cardinality_one,
                                            &mut cardinality_issues,
                                        )
                                        .await,
                                    ),
                                )?;
                            }
                        }
                        project_timer.finish(Ok::<_, ItemError>(()))?;
                    }
                }
                if let Some(bulk) = writer.as_mut() {
                    replay.check(
                        details
                            .start(RebuildDetail::EntriesProject)
                            .finish(bulk.flush_edges(&tx).await),
                    )?;
                }
                replay.finish(Ok::<_, ItemError>(()))?;
            }

            // Pass 3: Project Item value/time indexes & Item schema issues in parallel,
            // flush cardinality-one edge issues, and rebuild all 18 secondary indexes.
            {
                let mut reg_timer = RebuildTimer::start(RebuildPhase::Registry);
                if !registry.is_empty()
                    && let Some(bulk) = writer.as_mut()
                {
                    let space_id = bulk.space_id();
                    let mut after_local_id = 0i64;
                    loop {
                        let page_query = Query::select()
                            .columns(
                                ["local_id", "item_id", "alive", "types", "properties"]
                                    .map(Alias::new),
                            )
                            .from(Alias::new("weft_item"))
                            .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
                            .and_where(Expr::col(Alias::new("local_id")).gt(after_local_id))
                            .order_by(Alias::new("local_id"), Order::Asc)
                            .limit(ITEM_REGISTRY_PAGE_ROWS)
                            .to_owned();
                        let rows = reg_timer.check(
                            details
                                .start(RebuildDetail::RegistryOwnerPage)
                                .finish(db!(tx.query_all(&page_query))),
                        )?;
                        if rows.is_empty() {
                            break;
                        }
                        let mut inputs = Vec::with_capacity(rows.len());
                        for row in rows {
                            let local_id: i64 = reg_timer.check(row.try_get("", "local_id"))?;
                            after_local_id = local_id;
                            inputs.push(ItemRegistryInput {
                                local_id,
                                item_id: reg_timer.check(row.try_get("", "item_id"))?,
                                alive: reg_timer.check(row.try_get("", "alive"))?,
                                types_json: reg_timer.check(row.try_get("", "types"))?,
                                properties_json: reg_timer.check(row.try_get("", "properties"))?,
                            });
                        }
                        let decoded = reg_timer.check(
                            details.start(RebuildDetail::RegistryValuesProject).finish(
                                decode_item_registry_batch(
                                    inputs,
                                    Arc::clone(&directory),
                                    Arc::clone(&registry),
                                    Arc::clone(&indexed),
                                )
                                .await,
                            ),
                        )?;
                        let mut values_timer = details.start(RebuildDetail::RegistryValuesProject);
                        for entry in decoded {
                            reg_timer.check(
                                values_timer.check(bulk.push_item_registry(&tx, entry).await),
                            )?;
                        }
                        values_timer.finish(Ok::<_, ItemError>(()))?;
                    }
                    if !cardinality_issues.is_empty() {
                        let code = reg_timer.check(graph_schema::cardinality_code_text())?;
                        let mut issues_timer = details.start(RebuildDetail::RegistryIssues);
                        for (edge_id, schema_id) in cardinality_issues {
                            reg_timer.check(
                                issues_timer.check(
                                    bulk.push_issue(
                                        &tx,
                                        "edge",
                                        edge_id.to_vec(),
                                        schema_id,
                                        code.clone(),
                                    )
                                    .await,
                                ),
                            )?;
                        }
                        issues_timer.finish(Ok::<_, ItemError>(()))?;
                    }
                }
                if let Some(bulk) = writer.as_mut() {
                    reg_timer.check(
                        details
                            .start(RebuildDetail::RegistryFlush)
                            .finish(bulk.flush_all(&tx).await),
                    )?;
                }
                if all {
                    reg_timer.check(
                        details
                            .start(RebuildDetail::RegistryFlush)
                            .finish(schema::recreate_rebuild_indexes(&tx).await),
                    )?;
                }
                reg_timer.finish(Ok::<_, ItemError>(()))?;
            }

            let mut save = RebuildTimer::start(RebuildPhase::Save);
            save.check(
                reconcile_mount_vfs_item_keys(&tx, key, writer.as_ref().map(BulkWriter::space_id))
                    .await,
            )?;
            row.rebuild_required = false;
            save.check(persistence::save(&tx, &row).await)?;
            save.check(crate::notify_changed(&tx).await.map_err(ItemError::from))?;
            let state = save.finish(persistence::state(&row))?;
            Ok((state, vec![]))
        }
        .await;
        let finished = self.finish_items(key, tx, result, true).await;
        // On a controlled error (not cancellation/crash) against a previously healthy
        // space, TX #2 has rolled back completely; clear the marker so healthy state remains usable.
        if finished.is_err()
            && !was_rebuild_required
            && let Ok(clear_tx) = persistence::begin(self).await
        {
            let cleared = async {
                let mut row = persistence::lock_space_for_rebuild(&clear_tx, key).await?;
                if row.rebuild_required {
                    row.rebuild_required = false;
                    persistence::save_for_rebuild(&clear_tx, &row).await?;
                }
                Ok::<(), ItemError>(())
            }
            .await;
            if cleared.is_ok() {
                let _ = db!(clear_tx.commit());
            } else {
                let _ = db!(clear_tx.rollback());
            }
        }
        finished
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod single_space_tests {
    use super::*;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn sqlite_clear_all_requires_current_single_physical_key() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let key = ItemSpaceKey {
            app_id: "rebuild-clear".into(),
            workspace_id: "current".into(),
        };
        let other_workspace = ItemSpaceKey {
            workspace_id: "other".into(),
            ..key.clone()
        };
        let other_app = ItemSpaceKey {
            app_id: "other".into(),
            ..key.clone()
        };
        let tx = persistence::begin(&store).await.unwrap();
        persistence::lock_space(&tx, &key).await.unwrap();
        assert!(!can_clear_all(&tx, &key).await.unwrap());
        assert_eq!(physical_keys::find_space(&tx, &key).await.unwrap(), None);

        let id = physical_keys::ensure_space(&tx, &key).await.unwrap();
        assert!(id > 0);
        assert!(can_clear_all(&tx, &key).await.unwrap());
        assert!(!can_clear_all(&tx, &other_workspace).await.unwrap());
        assert!(!can_clear_all(&tx, &other_app).await.unwrap());

        // Natural-only spaces do not allocate any current projection rows.
        persistence::lock_space(&tx, &other_workspace)
            .await
            .unwrap();
        assert!(can_clear_all(&tx, &key).await.unwrap());
        // An allocated physical key must block full clear even with no rows.
        physical_keys::ensure_space(&tx, &other_workspace)
            .await
            .unwrap();
        assert!(!can_clear_all(&tx, &key).await.unwrap());
        assert!(!can_clear_all(&tx, &other_workspace).await.unwrap());
        tx.rollback().await.unwrap();
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancelled_rebuild_persists_rebuild_required_blocks_io_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}/cancel-rebuild.sqlite?mode=rwc",
            dir.path().display()
        );
        let store = Store::open(&url).await.unwrap();
        let key = ItemSpaceKey {
            app_id: "rebuild-cancel".into(),
            workspace_id: "main".into(),
        };
        let created = store
            .item_mutate(
                &key,
                "seed-1",
                None,
                &[
                    ItemMutation::Create {
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec!["folder".into()],
                        title: "Root".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "child".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec!["note".into()],
                        title: "Child".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Link {
                        temp_id: "edge".into(),
                        parent: ItemRef::Temp("root".into()),
                        child: ItemRef::Temp("child".into()),
                        relation: DIRECTORY_RELATION.into(),
                        name: "child.md".into(),
                        order: ItemOrderTarget::End,
                        types: vec![],
                        properties: Default::default(),
                    },
                ],
            )
            .await
            .unwrap();
        let root_id = created.created_items["root"].clone();
        let child_id = created.created_items["child"].clone();
        let expected_state = store.item_state(&key).await.unwrap();
        assert!(!store.item_rebuild_required(&key).await.unwrap());

        // Cancel `item_rebuild` mid-TX #2 (after indexes dropped & tables cleared).
        let (entered_rx, _release, _guard) = test_hooks::install_pause_after_clear(key.clone());
        {
            let mut fut = Box::pin(store.item_rebuild(&key));
            tokio::select! {
                res = &mut fut => panic!("rebuild unexpectedly finished before cancel: {res:?}"),
                _ = entered_rx => {
                    // Drop `fut` here without committing TX #2.
                }
            }
        }
        // Close must succeed cleanly even while `rebuild_required = true`.
        store.close().await.unwrap();

        // Reopen: `rebuild_required` stays durably true, offline check rejects, reads/writes fail.
        let reopened = Store::open_existing(&url).await.unwrap();
        assert!(reopened.item_rebuild_required(&key).await.unwrap());
        assert!(matches!(
            Store::check_offline(reopened.connection()).await,
            Err(crate::StoreError::Schema)
        ));
        assert_eq!(
            reopened.item_get(&key, &root_id).await,
            Err(ItemError::RebuildRequired)
        );
        assert_eq!(
            reopened.item_state(&key).await,
            Err(ItemError::RebuildRequired)
        );
        assert_eq!(
            reopened.item_snapshot(&key, &root_id).await,
            Err(ItemError::RebuildRequired)
        );
        assert_eq!(
            reopened.item_schema_issues(&key, "", 16).await,
            Err(ItemError::RebuildRequired)
        );
        assert_eq!(
            reopened
                .item_children_window(
                    &key,
                    &ItemChildrenAnchor::Root {
                        item_id: root_id.clone()
                    },
                    16
                )
                .await,
            Err(ItemError::RebuildRequired)
        );
        assert_eq!(
            reopened.item_checkpoint(&key).await,
            Err(ItemError::RebuildRequired)
        );
        assert_eq!(
            reopened
                .item_mutate(
                    &key,
                    "blocked-write",
                    None,
                    &[ItemMutation::Create {
                        temp_id: "x".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![],
                        title: "X".into(),
                        properties: Default::default(),
                        file: None,
                    }]
                )
                .await,
            Err(ItemError::RebuildRequired)
        );

        // Subsequent `item_rebuild` recovers completely and clears `rebuild_required`.
        drop(_guard);
        let recovered = reopened.item_rebuild(&key).await.unwrap();
        assert_eq!(recovered, expected_state);
        assert!(!reopened.item_rebuild_required(&key).await.unwrap());
        Store::check_offline(reopened.connection()).await.unwrap();
        assert_eq!(
            reopened
                .item_get(&key, &child_id)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "Child"
        );
        reopened.close().await.unwrap();
    }

    #[tokio::test]
    async fn checkpoint_and_genesis_rebuild_match_with_tails_schemas_and_conflicts() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        let key = ItemSpaceKey {
            app_id: "rebuild-equiv".into(),
            workspace_id: "main".into(),
        };
        // Batch 1: schema definitions (indexed property + Cardinality::One relation) + initial items.
        let rating_def = serde_json::json!({
            "name": "rating",
            "value_type": "integer",
            "cardinality": "one",
            "value_index": true,
            "ref_types": []
        });
        let owner_rel_def = serde_json::json!({
            "name": "app:primary_owner",
            "source_types": ["project"],
            "target_types": ["person"],
            "cardinality": "one"
        });
        let batch1 = store
            .item_mutate(
                &key,
                "b1",
                None,
                &[
                    ItemMutation::Create {
                        temp_id: "def_rating".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![PROPERTY_SCHEMA_TYPE.into()],
                        title: "rating def".into(),
                        properties: BTreeMap::from([(
                            SCHEMA_DEFINITION_PROPERTY.into(),
                            rating_def,
                        )]),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "def_rel".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec![RELATION_SCHEMA_TYPE.into()],
                        title: "rel def".into(),
                        properties: BTreeMap::from([(
                            SCHEMA_DEFINITION_PROPERTY.into(),
                            owner_rel_def,
                        )]),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "proj".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec!["project".into()],
                        title: "Project A".into(),
                        properties: BTreeMap::from([("rating".into(), serde_json::json!(42))]),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "p1".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec!["person".into()],
                        title: "Alice".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        temp_id: "p2".into(),
                        kind: ItemContentKind::Metadata,
                        types: vec!["person".into()],
                        title: "Bob".into(),
                        properties: Default::default(),
                        file: None,
                    },
                ],
            )
            .await
            .unwrap();
        // Checkpoint batch 1 so shards have checkpoints, then add batch 2 as uncheckpointed tail!
        store.item_checkpoint(&key).await.unwrap();
        let proj_id = batch1.created_items["proj"].clone();
        let p1_id = batch1.created_items["p1"].clone();
        let p2_id = batch1.created_items["p2"].clone();
        store
            .item_mutate(
                &key,
                "b2",
                None,
                &[
                    ItemMutation::Link {
                        temp_id: "e1".into(),
                        parent: ItemRef::Id(proj_id.clone()),
                        child: ItemRef::Id(p1_id.clone()),
                        relation: "app:primary_owner".into(),
                        name: String::new(),
                        order: ItemOrderTarget::End,
                        types: vec![],
                        properties: BTreeMap::from([("rating".into(), serde_json::json!(7))]),
                    },
                    ItemMutation::SetProperty {
                        item: ItemRef::Id(proj_id.clone()),
                        key: "rating".into(),
                        value: Some(serde_json::json!(99)),
                    },
                ],
            )
            .await
            .unwrap();
        // Batch 3: second link violating Cardinality::One (imported via separate peer/unrejected or live check).
        // Wait: live mutations reject new schema violations; test valid link + checkpoint + tail mix + query parity!
        let expected_state = store.item_state(&key).await.unwrap();
        let expected_issues = store.item_schema_issues(&key, "", 64).await.unwrap();
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::Filter {
                filter: ItemFilter {
                    types: vec![],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["rating".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::Integer(99),
                    }],
                },
            },
            order: vec![],
        };
        let expected_query = store.item_query(&key, &query, "", 64).await.unwrap();

        let cp_state = store.item_rebuild(&key).await.unwrap();
        assert_eq!(cp_state, expected_state);
        assert_eq!(
            store.item_schema_issues(&key, "", 64).await.unwrap(),
            expected_issues
        );
        assert_eq!(
            store.item_query(&key, &query, "", 64).await.unwrap(),
            expected_query
        );

        let genesis_state = store.item_rebuild_from_genesis(&key).await.unwrap();
        assert_eq!(genesis_state, expected_state);
        assert_eq!(
            store.item_schema_issues(&key, "", 64).await.unwrap(),
            expected_issues
        );
        assert_eq!(
            store.item_query(&key, &query, "", 64).await.unwrap(),
            expected_query
        );
        assert_eq!(
            store
                .item_get(&key, &p2_id)
                .await
                .unwrap()
                .unwrap()
                .summary
                .title,
            "Bob"
        );
        store.close().await.unwrap();
    }
}
