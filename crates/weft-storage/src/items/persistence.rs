use super::{
    apply_timing::{RebuildPhase, RebuildTimer, timed},
    cache::{Candidate, Candidates},
    crdt,
    entities::{operation, shard, shard_checkpoint, shard_tail, space},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, ExprTrait, OnConflict},
};
use std::collections::BTreeMap;

type DirtyShardRevisions = BTreeMap<String, (i64, u32)>;

const CHECKPOINT_SAFETY_MARGIN_BYTES: usize = 64 * 1024;

pub(super) fn key_of(row: &space::Model) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: row.app_id.clone(),
        workspace_id: row.workspace_id.clone(),
    }
}
pub(super) fn operations(key: &ItemSpaceKey) -> sea_orm::Select<operation::Entity> {
    operation::Entity::find()
        .filter(operation::Column::AppId.eq(&key.app_id))
        .filter(operation::Column::WorkspaceId.eq(&key.workspace_id))
}
pub(super) fn shards(key: &ItemSpaceKey) -> sea_orm::Select<shard::Entity> {
    shard::Entity::find()
        .filter(shard::Column::AppId.eq(&key.app_id))
        .filter(shard::Column::WorkspaceId.eq(&key.workspace_id))
}
/// Start a raw transaction without writer-epoch fencing (for read-only snapshots
/// such as `item_body_page` that do not mutate durable state).
pub(super) async fn begin_raw_transaction(store: &Store) -> ItemResult<DatabaseTransaction> {
    let backend = store.connection.get_database_backend();
    let tx = db!(store
        .connection
        .begin_with_options(sea_orm::TransactionOptions {
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(sea_orm::SqliteTransactionMode::Immediate),
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(sea_orm::IsolationLevel::ReadCommitted),
            ..Default::default()
        }))?;
    Ok(tx)
}
/// Start a fenced write transaction without a database-wide file-reference lock.
/// Pure body operations enforce the store's `WriterFence`, then lock only their
/// Item/body rows and the final publication clock. Organization and file lifecycle
/// operations must use `begin` instead.
pub(super) async fn begin_transaction(store: &Store) -> ItemResult<DatabaseTransaction> {
    if matches!(store.writer_fence(), crate::WriterFence::ReadOnly) {
        return Err(ItemError::Fenced);
    }
    let tx = begin_raw_transaction(store).await?;
    if let Err(error) = store.verify_writer_fence(&tx).await {
        let primary = match error {
            crate::StoreError::Fenced => ItemError::Fenced,
            crate::StoreError::Database(error) => ItemError::Database(error),
            _ => ItemError::Schema,
        };
        db!(tx.rollback())?;
        return Err(primary);
    }
    Ok(tx)
}
pub(super) async fn begin(store: &Store) -> ItemResult<DatabaseTransaction> {
    if matches!(store.writer_fence(), crate::WriterFence::ReadOnly) {
        return Err(ItemError::Fenced);
    }
    let tx = begin_raw_transaction(store).await?;
    // File-reference writers, recovery and projection retain the lifecycle fence
    // before taking any space/Item/body lock, including new body initialization.
    if let Err(error) = crate::file_lifecycle::lock_file_lifecycle_for(store, &tx).await {
        let primary = match error {
            crate::file_lifecycle::LockError::MetadataRowCount => ItemError::Schema,
            crate::file_lifecycle::LockError::Fenced => ItemError::Fenced,
            crate::file_lifecycle::LockError::Database(error) => error.into(),
        };
        // ItemError retains its existing sanitized rollback boundary.
        db!(tx.rollback())?;
        return Err(primary);
    }
    Ok(tx)
}
async fn lock_space_inner(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    allow_rebuild_required: bool,
) -> ItemResult<space::Model> {
    let pk = (key.app_id.clone(), key.workspace_id.clone());
    let query = space::Entity::find_by_id(pk.clone());
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    if let Some(row) = db!(query.one(tx))? {
        if allow_rebuild_required {
            state_for_rebuild(&row)?;
        } else {
            state(&row)?;
        }
        return Ok(row);
    }
    db!(space::Entity::insert(space::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        schema_version: Set(super::schema::SCHEMA_VERSION),
        epoch: Set(uuid::Uuid::now_v7().to_string()),
        peer_id: Set((loro::LoroDoc::new().peer_id() & !SCHEMA_WRITER_BIT).to_string()),
        head: Set(0),
        change_head: Set(0),
        applied_version: Set(crdt::encode_space_version(&[])?),
        pending: Set(0),
        recover_after: Set(String::new()),
        raw_bytes: Set(0),
        projection_bytes: Set(0),
        item_records: Set(0),
        edge_records: Set(0),
        item_count: Set(0),
        edge_count: Set(0),
        rebuild_required: Set(false),
    })
    .on_conflict(
        OnConflict::columns([space::Column::AppId, space::Column::WorkspaceId])
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(tx))?;
    let query = space::Entity::find_by_id(pk);
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let row = db!(query.one(tx))?.ok_or(ItemError::Schema)?;
    if allow_rebuild_required {
        state_for_rebuild(&row)?;
    } else {
        state(&row)?;
    }
    Ok(row)
}
pub(super) async fn lock_space(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<space::Model> {
    lock_space_inner(tx, key, false).await
}
/// Lock and validate an existing space without inserting an absent space row.
/// Propagates `RebuildRequired` if the space is fenced for projection rebuild.
pub(super) async fn lock_existing_space(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<Option<space::Model>> {
    let pk = (key.app_id.clone(), key.workspace_id.clone());
    let query = space::Entity::find_by_id(pk);
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let Some(row) = db!(query.one(tx))? else {
        return Ok(None);
    };
    state(&row)?;
    Ok(Some(row))
}
pub(super) async fn lock_space_for_rebuild(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<space::Model> {
    lock_space_inner(tx, key, true).await
}
pub(super) fn state_for_rebuild(row: &space::Model) -> ItemResult<ItemSpaceState> {
    let peer_id = row.peer_id.parse().map_err(|_| ItemError::Schema)?;
    if peer_id >= SCHEMA_WRITER_BIT
        || row.schema_version != super::schema::SCHEMA_VERSION
        || crdt::node_id(&row.epoch).is_err()
        || row.head < 0
        || row.change_head < 0
        || row.change_head > row.head
        || row.pending < 0
        || row.raw_bytes < 0
        || row.projection_bytes < 0
        || row.item_records < 0
        || row.edge_records < 0
        || row.item_count < 0
        || row.item_count > row.item_records
        || row.edge_count < 0
        || row.edge_count > row.edge_records
    {
        return Err(ItemError::Schema);
    }
    Ok(ItemSpaceState {
        key: key_of(row),
        epoch: row.epoch.clone(),
        peer_id,
        head: row.head as u64,
        change_head: row.change_head as u64,
        applied_version: crdt::decode_space_version(&row.applied_version)?,
        pending: row.pending as u32,
        item_count: row.item_count as u64,
        edge_count: row.edge_count as u64,
    })
}
pub(super) fn state(row: &space::Model) -> ItemResult<ItemSpaceState> {
    let result = state_for_rebuild(row)?;
    if row.rebuild_required {
        return Err(ItemError::RebuildRequired);
    }
    Ok(result)
}
pub(super) async fn require_ready(
    conn: &impl ConnectionTrait,
    key: &ItemSpaceKey,
) -> ItemResult<()> {
    let row =
        db!(space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone())).one(conn))?;
    if let Some(row) = row {
        state(&row)?;
    }
    Ok(())
}
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
pub(super) async fn require_all_ready(conn: &impl ConnectionTrait) -> ItemResult<()> {
    let dirty = db!(space::Entity::find()
        .select_only()
        .column(space::Column::AppId)
        .filter(space::Column::RebuildRequired.eq(true))
        .limit(1)
        .into_tuple::<String>()
        .one(conn))?;
    if dirty.is_some() {
        return Err(ItemError::RebuildRequired);
    }
    Ok(())
}
pub(super) async fn save(tx: &DatabaseTransaction, row: &space::Model) -> ItemResult<()> {
    state(row)?;
    db!(
        space::Entity::update(row.clone().into_active_model().reset_all())
            .exec_without_returning(tx)
    )?;
    Ok(())
}
pub(super) async fn save_for_rebuild(
    tx: &DatabaseTransaction,
    row: &space::Model,
) -> ItemResult<()> {
    state_for_rebuild(row)?;
    db!(
        space::Entity::update(row.clone().into_active_model().reset_all())
            .exec_without_returning(tx)
    )?;
    Ok(())
}
pub(super) fn receipt(row: &operation::Model, duplicate: bool) -> ItemBatchReceipt {
    ItemBatchReceipt {
        durable: row.durable,
        applied: row.applied,
        duplicate,
        batch_id: row.batch_id.clone(),
        sequence: row.sequence.unwrap_or(0) as u64,
    }
}
pub(super) fn manifest(row: &operation::Model) -> ItemResult<ItemManifest> {
    decode_manifest(row.manifest.as_deref(), row.manifest_bytes)
}
pub(super) fn decode_manifest(bytes: Option<&[u8]>, size: i32) -> ItemResult<ItemManifest> {
    let bytes = bytes.ok_or(ItemError::Schema)?;
    if bytes.len() != size as usize || bytes.len() > MAX_ITEM_MANIFEST_BYTES {
        return Err(ItemError::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| ItemError::Schema)
}
pub(super) enum Allocation {
    Items,
    Schema(uuid::Uuid),
    Files,
    Entries(u8),
}

pub(crate) struct Committed {
    pub(super) id: String,
    pub(super) revision: i64,
    pub(super) checkpoint_sequence: i64,
    pub(super) tail_batches: u32,
    pub(super) tail_bytes: usize,
    pub(super) snapshot_hash: Vec<u8>,
    pub(super) encoded_bytes: usize,
    pub(super) doc: Option<loro::LoroDoc>,
    pub(super) projected_items: u64,
    pub(super) projected_edges: u64,
}
impl Committed {
    fn from_candidate(candidate: Candidate, keep_doc: bool) -> Self {
        let growing = candidate.records > candidate.initial_records || candidate.allocation_full;
        // Match the allocator's checkpoint + tail estimate so a sealed shard
        // cannot retain a large decoded document solely for future allocations.
        let byte_sealed =
            growing && candidate.encoded_bytes >= MAX_ITEM_SHARD_ALLOCATION_REUSE_BYTES;
        let cacheable = keep_doc
            && candidate.records < candidate.allocation_record_limit
            && !candidate.doc_budget_full
            && !byte_sealed;
        Self {
            id: candidate.id,
            revision: candidate.revision,
            checkpoint_sequence: candidate.checkpoint_sequence,
            tail_batches: candidate.tail_batches,
            tail_bytes: candidate.tail_bytes,
            snapshot_hash: candidate.snapshot_hash,
            encoded_bytes: candidate.encoded_bytes,
            doc: cacheable.then_some(candidate.doc),
            projected_items: candidate.projected_items,
            projected_edges: candidate.projected_edges,
        }
    }
}
pub(super) async fn save_candidates(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    candidates: Candidates,
    manifest: &ItemManifest,
    change_sequence: i64,
    policy: ItemCheckpointPolicy,
    keep_committed: bool,
) -> ItemResult<Vec<Committed>> {
    let created_items: std::collections::BTreeMap<_, _> = candidates
        .values()
        .flat_map(|c| {
            c.created_items
                .iter()
                .map(|(id, batch)| (id.clone(), batch.clone()))
        })
        .collect();
    let created_edges: std::collections::BTreeMap<_, _> = candidates
        .values()
        .flat_map(|c| {
            c.created_edges
                .iter()
                .map(|(id, batch)| (id.clone(), batch.clone()))
        })
        .collect();
    for (actual, expected) in [
        (&created_items, &manifest.created_items),
        (&created_edges, &manifest.created_edges),
    ] {
        if actual.len() != expected.len()
            || expected
                .values()
                .any(|id| actual.get(id) != Some(&manifest.batch_id))
        {
            return Err(ItemError::InvalidBatch);
        }
    }
    let part_bytes: BTreeMap<&str, usize> = manifest
        .parts
        .iter()
        .map(|part| (part.doc_id.as_str(), part.bytes as usize))
        .collect();
    let mut result = Vec::new();
    let mut total = 0usize;
    for (_, mut candidate) in candidates {
        let update_bytes = *part_bytes
            .get(candidate.id.as_str())
            .ok_or(ItemError::Schema)?;
        let next_tail_batches = candidate
            .tail_batches
            .checked_add(1)
            .ok_or(ItemError::Capacity)?;
        let next_tail_bytes = candidate
            .tail_bytes
            .checked_add(update_bytes)
            .ok_or(ItemError::Capacity)?;
        let became_full = (candidate.records >= candidate.kind.record_limit()
            && (candidate.initial_records < candidate.kind.record_limit()
                || candidate.checkpoint_sequence == 0))
            || candidate.allocation_full
            || candidate.doc_budget_full;
        let should_checkpoint = next_tail_batches >= policy.max_tail_batches
            || next_tail_bytes >= policy.max_tail_bytes
            || became_full
            || candidate
                .snapshot_bytes
                .saturating_add(next_tail_bytes.saturating_mul(2))
                .saturating_add(CHECKPOINT_SAFETY_MARGIN_BYTES)
                > MAX_ITEM_SHARD_BYTES;

        candidate.advance_heads(manifest);
        candidate.revision = candidate
            .revision
            .checked_add(1)
            .ok_or(ItemError::Capacity)?;
        if should_checkpoint {
            let bytes = candidate.snapshot()?;
            total += bytes.len();
            if total > MAX_ITEM_CANDIDATE_BYTES {
                return Err(ItemError::Capacity);
            }
            let snapshot_hash = blake3::hash(&bytes).as_bytes().to_vec();
            let checkpoint_version = candidate.doc.state_vv().encode();
            candidate.checkpoint_sequence = change_sequence;
            candidate.checkpoint_version = checkpoint_version;
            candidate.snapshot_bytes = bytes.len();
            candidate.snapshot_hash = snapshot_hash;
            candidate.tail_batches = 0;
            candidate.tail_bytes = 0;
            candidate.encoded_bytes = bytes.len();
            let checkpoint_model = shard_checkpoint::Model {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
                doc_id: candidate.id.clone(),
                snapshot: bytes,
            };
            let model = shard::Model {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
                doc_id: candidate.id.clone(),
                kind: candidate.kind.name().into(),
                allocation_owner: candidate.owner.to_string(),
                allocation_bucket: candidate.kind.bucket_for_id(&candidate.id)?,
                records: candidate.records as i32,
                revision: candidate.revision,
                checkpoint_sequence: candidate.checkpoint_sequence,
                checkpoint_version: candidate.checkpoint_version.clone(),
                snapshot_bytes: candidate.snapshot_bytes as i32,
                snapshot_hash: candidate.snapshot_hash.clone(),
                tail_batches: 0,
                tail_bytes: 0,
                heads: serde_json::to_vec(&candidate.heads).map_err(|_| ItemError::Crdt)?,
            };
            timed!(
                ShardSnapshotPersist,
                persist_checkpoint_rows(
                    tx,
                    key,
                    &candidate.id,
                    candidate.had_tail_rows,
                    checkpoint_model,
                    model
                )
                .await
            )?;
            candidate.had_tail_rows = false;
        } else {
            let estimated = candidate
                .snapshot_bytes
                .saturating_add(next_tail_bytes.saturating_mul(2));
            total += estimated;
            if total > MAX_ITEM_CANDIDATE_BYTES {
                return Err(ItemError::Capacity);
            }
            candidate.tail_batches = next_tail_batches;
            candidate.tail_bytes = next_tail_bytes;
            candidate.encoded_bytes = estimated;
            let tail_model = shard_tail::Model {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
                doc_id: candidate.id.clone(),
                change_sequence,
                batch_id: manifest.batch_id.clone(),
            };
            let model = shard::Model {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
                doc_id: candidate.id.clone(),
                kind: candidate.kind.name().into(),
                allocation_owner: candidate.owner.to_string(),
                allocation_bucket: candidate.kind.bucket_for_id(&candidate.id)?,
                records: candidate.records as i32,
                revision: candidate.revision,
                checkpoint_sequence: candidate.checkpoint_sequence,
                checkpoint_version: candidate.checkpoint_version.clone(),
                snapshot_bytes: candidate.snapshot_bytes as i32,
                snapshot_hash: candidate.snapshot_hash.clone(),
                tail_batches: candidate.tail_batches as i32,
                tail_bytes: candidate.tail_bytes as i32,
                heads: serde_json::to_vec(&candidate.heads).map_err(|_| ItemError::Crdt)?,
            };
            timed!(
                ShardSnapshotPersist,
                persist_tail_rows(tx, tail_model, model).await
            )?;
            candidate.had_tail_rows = true;
        }
        if keep_committed || candidate.tail_batches > 0 {
            result.push(Committed::from_candidate(candidate, keep_committed));
        }
    }
    Ok(result)
}

async fn persist_checkpoint_rows(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    doc_id: &str,
    had_tail_rows: bool,
    checkpoint_model: shard_checkpoint::Model,
    model: shard::Model,
) -> ItemResult<()> {
    db!(
        shard_checkpoint::Entity::insert(checkpoint_model.into_active_model())
            .on_conflict(
                OnConflict::columns([
                    shard_checkpoint::Column::AppId,
                    shard_checkpoint::Column::WorkspaceId,
                    shard_checkpoint::Column::DocId
                ])
                .update_column(shard_checkpoint::Column::Snapshot)
                .to_owned()
            )
            .exec_without_returning(tx)
    )?;
    if had_tail_rows {
        db!(shard_tail::Entity::delete_many()
            .filter(shard_tail::Column::AppId.eq(&key.app_id))
            .filter(shard_tail::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(shard_tail::Column::DocId.eq(doc_id))
            .exec(tx))?;
    }
    db!(shard::Entity::insert(model.into_active_model())
        .on_conflict(
            OnConflict::columns([
                shard::Column::AppId,
                shard::Column::WorkspaceId,
                shard::Column::DocId
            ])
            .update_columns([
                shard::Column::Records,
                shard::Column::Revision,
                shard::Column::CheckpointSequence,
                shard::Column::CheckpointVersion,
                shard::Column::SnapshotBytes,
                shard::Column::SnapshotHash,
                shard::Column::TailBatches,
                shard::Column::TailBytes,
                shard::Column::Heads,
            ])
            .to_owned()
        )
        .exec_without_returning(tx))?;
    Ok(())
}

async fn persist_tail_rows(
    tx: &DatabaseTransaction,
    tail_model: shard_tail::Model,
    model: shard::Model,
) -> ItemResult<()> {
    db!(shard_tail::Entity::insert(tail_model.into_active_model()).exec_without_returning(tx))?;
    db!(shard::Entity::insert(model.into_active_model())
        .on_conflict(
            OnConflict::columns([
                shard::Column::AppId,
                shard::Column::WorkspaceId,
                shard::Column::DocId
            ])
            .update_columns([
                shard::Column::Records,
                shard::Column::Revision,
                shard::Column::TailBatches,
                shard::Column::TailBytes,
                shard::Column::Heads,
            ])
            .to_owned()
        )
        .exec_without_returning(tx))?;
    Ok(())
}
pub(super) async fn applied(
    tx: &DatabaseTransaction,
    row: &mut space::Model,
    batch: &mut operation::Model,
    m: &ItemManifest,
) -> ItemResult<()> {
    let mut version = crdt::decode_space_version(&row.applied_version)?;
    if crdt::prefix(&version, m.writer.peer_id).checked_add(1) != Some(m.writer.counter)
        || !crdt::dominates(&version, &m.base_version)
    {
        return Err(ItemError::InvalidVersion);
    }
    match version.iter_mut().find(|v| v.peer_id == m.writer.peer_id) {
        Some(v) => v.counter = m.writer.counter,
        None => {
            version.push(m.writer.clone());
            version.sort_by_key(|v| v.peer_id);
        }
    }
    row.applied_version = crdt::encode_space_version(&version)?;
    row.change_head = row.change_head.checked_add(1).ok_or(ItemError::Capacity)?;
    row.pending = row.pending.checked_sub(1).ok_or(ItemError::Schema)?;
    batch.durable = true;
    batch.applied = true;
    batch.change_sequence = Some(row.change_head);
    db!(
        operation::Entity::update(batch.clone().into_active_model().reset_all())
            .exec_without_returning(tx)
    )?;
    save(tx, row).await?;
    crate::notify_changed(tx).await.map_err(ItemError::from)
}
impl Store {
    pub(crate) fn publish_items(&self, key: &ItemSpaceKey, values: Vec<Committed>) {
        let mut cache = self.item_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.candidate_bytes(values.len(), values.iter().map(|v| v.encoded_bytes).sum());
        for value in values {
            cache.projected(value.projected_items, value.projected_edges);
            if let Some(doc) = value.doc {
                cache.insert(super::cache::Resident {
                    key: key.clone(),
                    id: value.id,
                    revision: value.revision,
                    checkpoint_sequence: value.checkpoint_sequence,
                    tail_batches: value.tail_batches as i32,
                    tail_bytes: value.tail_bytes as i32,
                    snapshot_hash: value.snapshot_hash,
                    bytes: value.encoded_bytes,
                    doc,
                });
            } else {
                cache.evict(key, &value.id);
                cache.note_tail_state(key, &value.id, value.revision, value.tail_batches as i32);
            }
        }
    }
    pub(super) fn record_pending_tx_dirty(&self, key: &ItemSpaceKey, values: &[Committed]) {
        if values.is_empty() {
            return;
        }
        let mut cache = self.item_cache.lock().unwrap_or_else(|e| e.into_inner());
        for value in values {
            let dirty_key = (key.clone(), value.id.clone());
            if value.tail_batches > 0 {
                let revision = value.revision;
                cache
                    .pending_tx_dirty
                    .entry(dirty_key)
                    .and_modify(|min| *min = std::cmp::min(*min, revision))
                    .or_insert(revision);
            }
        }
    }
    pub(super) fn record_committed_dirty(
        &self,
        key: &ItemSpaceKey,
        updates: BTreeMap<String, (i64, u32)>,
    ) {
        if updates.is_empty() {
            return;
        }
        let mut cache = self.item_cache.lock().unwrap_or_else(|e| e.into_inner());
        for (doc_id, (revision, tail_batches)) in updates {
            let dirty_key = (key.clone(), doc_id);
            if tail_batches > 0 {
                cache.dirty_shards.insert(dirty_key, revision);
            } else {
                cache.dirty_shards.remove(&dirty_key);
                cache.pending_tx_dirty.remove(&dirty_key);
            }
        }
    }
    pub async fn item_checkpoint(&self, key: &ItemSpaceKey) -> ItemResult<u64> {
        crdt::validate_key(key)?;
        self.checkpoint_item_shards_subset(key, None, true).await
    }
    pub(crate) async fn flush_dirty_item_checkpoints(&self) -> Result<(), crate::StoreError> {
        let (dirty, pending) = {
            let mut cache = self.item_cache.lock().unwrap_or_else(|e| e.into_inner());
            (
                std::mem::take(&mut cache.dirty_shards),
                std::mem::take(&mut cache.pending_tx_dirty),
            )
        };
        if dirty.is_empty() && pending.is_empty() {
            return Ok(());
        }
        let mut by_space: BTreeMap<ItemSpaceKey, BTreeMap<String, (bool, i64)>> = BTreeMap::new();
        for ((key, doc_id), rev) in pending {
            by_space.entry(key).or_default().insert(doc_id, (true, rev));
        }
        for ((key, doc_id), rev) in dirty {
            by_space
                .entry(key)
                .or_default()
                .insert(doc_id, (false, rev));
        }
        for (key, targets) in by_space {
            self.checkpoint_item_shards_subset(&key, Some(&targets), false)
                .await
                .map_err(|error| match error {
                    ItemError::Database(error) => crate::StoreError::Database(error),
                    ItemError::Fenced => crate::StoreError::Fenced,
                    _ => crate::StoreError::Schema,
                })?;
        }
        Ok(())
    }
    async fn checkpoint_item_shards_subset(
        &self,
        key: &ItemSpaceKey,
        targets: Option<&BTreeMap<String, (bool, i64)>>,
        repopulate_cache: bool,
    ) -> ItemResult<u64> {
        let tx = begin(self).await?;
        let result = async {
            let pk = (key.app_id.clone(), key.workspace_id.clone());
            let space_query = space::Entity::find_by_id(pk);
            let space_query = if tx.get_database_backend() == DbBackend::Postgres {
                space_query.lock_exclusive()
            } else {
                space_query
            };
            let Some(space_row) = db!(space_query.one(&tx))? else {
                return Ok((0u64, Vec::new()));
            };
            if targets.is_some() {
                state_for_rebuild(&space_row)?;
                if space_row.rebuild_required {
                    return Ok((0u64, Vec::new()));
                }
            } else {
                state(&space_row)?;
            }
            let peer: u64 = space_row.peer_id.parse().map_err(|_| ItemError::Schema)?;
            let mut query = shards(key)
                .select_only()
                .columns([shard::Column::DocId, shard::Column::Revision])
                .filter(shard::Column::TailBatches.gt(0))
                .order_by_asc(shard::Column::DocId);
            if let Some(target_map) = targets {
                let ids: Vec<String> = target_map.keys().cloned().collect();
                if ids.is_empty() {
                    return Ok((0u64, Vec::new()));
                }
                query = query.filter(shard::Column::DocId.is_in(ids));
            }
            let rows = db!(query.into_tuple::<(String, i64)>().all(&tx))?;
            let mut doc_ids = Vec::with_capacity(rows.len());
            for (doc_id, revision) in rows {
                if let Some(target_map) = targets
                    && let Some(&(pending_only, min_revision)) = target_map.get(&doc_id)
                    && pending_only
                    && revision < min_revision
                {
                    continue;
                }
                doc_ids.push(doc_id);
            }
            if doc_ids.is_empty() {
                return Ok((0u64, Vec::new()));
            }
            let mut published: Vec<Committed> = Vec::new();
            let mut published_bytes = 0usize;
            let mut checkpointed = 0u64;
            for doc_id in doc_ids {
                let mut loaded = Candidates::new();
                self.load_shard(&tx, key, peer, &mut loaded, &doc_id)
                    .await?;
                let mut candidate = loaded.remove(&doc_id).ok_or(ItemError::Schema)?;
                let bytes = candidate.snapshot()?;
                let snapshot_hash = blake3::hash(&bytes).as_bytes().to_vec();
                let checkpoint_version = candidate.doc.state_vv().encode();
                candidate.checkpoint_sequence = space_row.change_head;
                candidate.checkpoint_version = checkpoint_version;
                candidate.snapshot_bytes = bytes.len();
                candidate.snapshot_hash = snapshot_hash;
                candidate.tail_batches = 0;
                candidate.tail_bytes = 0;
                candidate.encoded_bytes = bytes.len();
                let checkpoint_model = shard_checkpoint::Model {
                    app_id: key.app_id.clone(),
                    workspace_id: key.workspace_id.clone(),
                    doc_id: candidate.id.clone(),
                    snapshot: bytes,
                };
                let model = shard::Model {
                    app_id: key.app_id.clone(),
                    workspace_id: key.workspace_id.clone(),
                    doc_id: candidate.id.clone(),
                    kind: candidate.kind.name().into(),
                    allocation_owner: candidate.owner.to_string(),
                    allocation_bucket: candidate.kind.bucket_for_id(&candidate.id)?,
                    records: candidate.records as i32,
                    revision: candidate.revision,
                    checkpoint_sequence: candidate.checkpoint_sequence,
                    checkpoint_version: candidate.checkpoint_version.clone(),
                    snapshot_bytes: candidate.snapshot_bytes as i32,
                    snapshot_hash: candidate.snapshot_hash.clone(),
                    tail_batches: 0,
                    tail_bytes: 0,
                    heads: serde_json::to_vec(&candidate.heads).map_err(|_| ItemError::Crdt)?,
                };
                timed!(
                    ShardSnapshotPersist,
                    persist_checkpoint_rows(&tx, key, &candidate.id, true, checkpoint_model, model)
                        .await
                )?;
                candidate.had_tail_rows = false;
                checkpointed += 1;
                if repopulate_cache {
                    while published.len() >= MAX_ITEM_CACHE_DOCS
                        || published_bytes + candidate.encoded_bytes > MAX_ITEM_CACHE_BYTES
                    {
                        published_bytes -= published.remove(0).encoded_bytes;
                    }
                    published_bytes += candidate.encoded_bytes;
                    published.push(Committed::from_candidate(candidate, true));
                }
            }
            Ok((checkpointed, published))
        }
        .await;
        match result {
            Ok((0, _)) => {
                db!(tx.rollback())?;
                Ok(0)
            }
            Ok((count, committed)) => {
                db!(tx.commit())?;
                if repopulate_cache {
                    self.publish_items(key, committed);
                    let mut cache = self.item_cache.lock().unwrap_or_else(|e| e.into_inner());
                    cache.dirty_shards.retain(|(k, _), _| k != key);
                    cache.pending_tx_dirty.retain(|(k, _), _| k != key);
                }
                Ok(count)
            }
            Err(error) => {
                db!(tx.rollback())?;
                Err(error)
            }
        }
    }
    pub(super) async fn finish_items<T>(
        &self,
        key: &ItemSpaceKey,
        tx: DatabaseTransaction,
        result: ItemResult<(T, Vec<Committed>)>,
        rebuild_timing: bool,
    ) -> ItemResult<T> {
        match result {
            Ok((value, candidates)) => {
                RebuildTimer::start_if(rebuild_timing, RebuildPhase::Commit)
                    .finish(timed!(TransactionCommit, db!(tx.commit())))?;
                self.publish_items(key, candidates);
                Ok(value)
            }
            Err(e) => {
                RebuildTimer::start_if(rebuild_timing, RebuildPhase::Rollback)
                    .finish(timed!(TransactionRollback, db!(tx.rollback())))?;
                Err(e)
            }
        }
    }
    pub(super) async fn finish_items_with_dirty<T>(
        &self,
        key: &ItemSpaceKey,
        tx: DatabaseTransaction,
        result: ItemResult<(T, Vec<Committed>, DirtyShardRevisions)>,
    ) -> ItemResult<T> {
        match result {
            Ok((value, candidates, dirty)) => {
                timed!(TransactionCommit, db!(tx.commit()))?;
                self.publish_items(key, candidates);
                self.record_committed_dirty(key, dirty);
                Ok(value)
            }
            Err(e) => {
                timed!(TransactionRollback, db!(tx.rollback()))?;
                Err(e)
            }
        }
    }
    pub async fn item_state(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        self.item_recover(key, MAX_ITEM_RECOVERY_OPERATIONS).await
    }

    /// Read a space's current state without running pending inbox recovery.
    /// Initializes an absent space row without applying pending operations.
    pub async fn item_state_without_recovery(
        &self,
        key: &ItemSpaceKey,
    ) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        let pk = (key.app_id.clone(), key.workspace_id.clone());
        if let Some(row) = db!(space::Entity::find_by_id(pk).one(&self.connection))? {
            return state(&row);
        }
        let tx = begin(self).await?;
        let result = async {
            let row = lock_space(&tx, key).await?;
            Ok((state(&row)?, Vec::new(), Default::default()))
        }
        .await;
        self.finish_items_with_dirty(key, tx, result).await
    }

    /// Read an existing space's state in the caller's transaction without running recovery.
    pub async fn item_state_in_transaction(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
    ) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        let pk = (key.app_id.clone(), key.workspace_id.clone());
        let row = db!(space::Entity::find_by_id(pk).one(tx))?.ok_or(ItemError::NotFound)?;
        state(&row)
    }

    pub async fn item_rebuild_required(&self, key: &ItemSpaceKey) -> ItemResult<bool> {
        crdt::validate_key(key)?;
        let row = db!(
            space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone()))
                .one(&self.connection)
        )?;
        match row {
            Some(row) => {
                state_for_rebuild(&row)?;
                Ok(row.rebuild_required)
            }
            None => Ok(false),
        }
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "The allocation and write callback share the caller-owned transaction and candidate set."
    )]
    pub(super) async fn allocate_shard(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        peer: u64,
        candidates: &mut Candidates,
        allocation: Allocation,
        take_cached: bool,
        append: (&[usize], impl Fn(&loro::LoroMap, usize) -> ItemResult<()>),
    ) -> ItemResult<(String, usize)> {
        let (kind, bucket, limit) = match allocation {
            Allocation::Items | Allocation::Schema(_) => {
                (ItemShardKind::Items, None, MAX_ITEM_SHARD_RECORDS)
            }
            // File entities retain content identities as well as organization fields.
            // Rotate new file allocations while the decoded working set is small.
            Allocation::Files => (ItemShardKind::Items, None, 1024),
            Allocation::Entries(bucket) => (
                ItemShardKind::Entries,
                Some(bucket),
                ItemShardKind::Entries.record_limit(),
            ),
        };
        let (estimates, write) = append;
        let append_to = |candidate: &mut Candidate| -> ItemResult<usize> {
            let room = limit.saturating_sub(candidate.records);
            let added =
                candidate.append_with_estimates(&estimates[..estimates.len().min(room)], &write)?;
            if added > 0 && added == room {
                candidate.allocation_record_limit = limit;
                candidate.allocation_full = true;
            }
            Ok(added)
        };
        let suffix = bucket.map(|b| format!("{b:02x}"));
        let excluded = candidates.keys().cloned().collect::<Vec<_>>();
        for candidate in candidates.values_mut().filter(|c| {
            c.kind == kind
                && c.owner == peer
                && c.records < limit
                && !c.doc_budget_full
                && !c.allocation_full
                && c.snapshot_bytes < MAX_ITEM_SHARD_ALLOCATION_REUSE_BYTES
                && suffix.as_ref().is_none_or(|s| c.id.ends_with(s))
        }) {
            let accepted = append_to(candidate)?;
            if accepted > 0 {
                return Ok((candidate.id.clone(), accepted));
            }
        }
        // A rejected cold candidate has no transaction changes to retain.
        candidates
            .retain(|_, c| !(c.allocation_full || c.doc_budget_full) || c.doc.oplog_vv() != c.base);
        if !matches!(allocation, Allocation::Schema(_)) {
            use shard::Column::*;
            let mut query = shards(key)
                .select_only()
                .column(DocId)
                .filter(Kind.eq(kind.name()))
                .filter(AllocationOwner.eq(peer.to_string()))
                .filter(Records.lt(limit as i32))
                .filter(SnapshotBytes.lt(MAX_ITEM_SHARD_ALLOCATION_REUSE_BYTES as i32))
                .filter(
                    Expr::col(SnapshotBytes)
                        .add(Expr::col(TailBytes).mul(2))
                        .lt(MAX_ITEM_SHARD_ALLOCATION_REUSE_BYTES as i32),
                )
                // Fill one eligible UUIDv7 shard across transactions. Choosing the
                // smallest instead spreads a bulk create across many decoded docs.
                .order_by_desc(DocId);
            if let Some(bucket) = bucket {
                query = query.filter(AllocationBucket.eq(i32::from(bucket)));
            }
            if !excluded.is_empty() {
                query = query.filter(DocId.is_not_in(excluded));
            }
            if let Some(id) = db!(query.into_tuple::<String>().one(tx))? {
                self.load_shard_with(tx, key, peer, candidates, &id, take_cached)
                    .await?;
                let accepted = append_to(candidates.get_mut(&id).ok_or(ItemError::Schema)?)?;
                if accepted > 0 {
                    return Ok((id, accepted));
                }
                candidates.remove(&id);
            }
        }
        // Store the Entries allocation bucket in the final rand_b byte (bytes[15])
        // so the RFC 9562 section 5.7 UUIDv7 timestamp, version, and variant bits stay intact.
        let mut bytes = match allocation {
            Allocation::Schema(id) => id,
            _ => uuid::Uuid::now_v7(),
        }
        .into_bytes();
        if let Some(bucket) = bucket {
            bytes[15] = bucket;
        }
        let id = uuid::Uuid::from_bytes(bytes).to_string();
        candidates.insert(
            id.clone(),
            super::cache::fresh(key, id.clone(), kind, peer, peer, true)?,
        );
        let accepted = append_to(candidates.get_mut(&id).ok_or(ItemError::Schema)?)?;
        if accepted == 0 {
            return Err(ItemError::Capacity);
        }
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(candidates);
        Ok((id, accepted))
    }
}
pub(super) fn dependencies(candidates: &Candidates) -> Vec<String> {
    // One writer's later batch includes its entire preceding logical prefix.
    // The base vector preserves all predecessors even when explicit hints fill.
    let mut newest = BTreeMap::new();
    for (id, writer) in candidates.values().flat_map(|c| &c.heads) {
        let head = newest.entry(writer.peer_id).or_insert((writer.counter, id));
        if writer.counter > head.0 {
            *head = (writer.counter, id);
        }
    }
    let mut ids: Vec<_> = newest.into_values().map(|(_, id)| id.clone()).collect();
    ids.sort_unstable();
    ids.truncate(MAX_ITEM_DEPENDENCIES);
    ids
}
