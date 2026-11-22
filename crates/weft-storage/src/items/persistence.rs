use super::{
    apply_timing::{RebuildPhase, RebuildTimer, timed},
    cache::{Candidate, Candidates},
    crdt,
    entities::{operation, shard, space},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::OnConflict,
};
use std::collections::BTreeMap;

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
/// Start a transaction without a database-wide file-reference fence. Pure body
/// operations lock only their Item/body rows and the final publication clock.
/// Organization and file lifecycle operations must use `begin` instead.
pub(super) async fn begin_transaction(store: &Store) -> ItemResult<DatabaseTransaction> {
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
pub(super) async fn begin(store: &Store) -> ItemResult<DatabaseTransaction> {
    let tx = begin_transaction(store).await?;
    // File-reference writers, recovery and projection retain the lifecycle fence
    // before taking any space/Item/body lock, including new body initialization.
    if let Err(error) = crate::file_lifecycle::lock(&tx).await {
        let primary = match error {
            crate::file_lifecycle::LockError::MetadataRowCount => ItemError::Schema,
            crate::file_lifecycle::LockError::Database(error) => error.into(),
        };
        // ItemError retains its existing sanitized rollback boundary.
        db!(tx.rollback())?;
        return Err(primary);
    }
    Ok(tx)
}
pub(super) async fn lock_space(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<space::Model> {
    let pk = (key.app_id.clone(), key.workspace_id.clone());
    let query = space::Entity::find_by_id(pk.clone());
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    if let Some(row) = db!(query.one(tx))? {
        state(&row)?;
        return Ok(row);
    }
    db!(space::Entity::insert(space::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        schema_version: Set(super::schema::SCHEMA_VERSION),
        epoch: Set(uuid::Uuid::new_v4().to_string()),
        peer_id: Set(loro::LoroDoc::new().peer_id().to_string()),
        head: Set(0),
        change_head: Set(0),
        applied_version: Set(crdt::encode_version(&[])?),
        pending: Set(0),
        recover_after: Set(String::new()),
        raw_bytes: Set(0),
        projection_bytes: Set(0),
        item_records: Set(0),
        edge_records: Set(0),
        item_count: Set(0),
        edge_count: Set(0),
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
    state(&row)?;
    Ok(row)
}
pub(super) fn state(row: &space::Model) -> ItemResult<ItemSpaceState> {
    if row.schema_version != super::schema::SCHEMA_VERSION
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
        peer_id: row.peer_id.parse().map_err(|_| ItemError::Schema)?,
        head: row.head as u64,
        change_head: row.change_head as u64,
        applied_version: crdt::decode_version(&row.applied_version)?,
        pending: row.pending as u32,
        item_count: row.item_count as u64,
        edge_count: row.edge_count as u64,
    })
}
pub(super) async fn save(tx: &DatabaseTransaction, row: &space::Model) -> ItemResult<()> {
    state(row)?;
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
    let bytes = row.manifest.as_deref().ok_or(ItemError::Schema)?;
    if bytes.len() != row.manifest_bytes as usize || bytes.len() > MAX_ITEM_MANIFEST_BYTES {
        return Err(ItemError::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| ItemError::Schema)
}
pub(super) struct Committed {
    pub candidate: Candidate,
    pub snapshot: Vec<u8>,
}
pub(super) async fn save_candidates(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    candidates: Candidates,
    manifest: &ItemManifest,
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
    let mut result = Vec::new();
    let mut total = 0usize;
    for (_, mut candidate) in candidates {
        let bytes = candidate.snapshot()?;
        total += bytes.len();
        if total > MAX_ITEM_CANDIDATE_BYTES {
            return Err(ItemError::Capacity);
        }
        candidate.advance_heads(manifest);
        candidate.revision = candidate
            .revision
            .checked_add(1)
            .ok_or(ItemError::Capacity)?;
        candidate.encoded_bytes = bytes.len();
        let model = shard::Model {
            app_id: key.app_id.clone(),
            workspace_id: key.workspace_id.clone(),
            doc_id: candidate.id.clone(),
            kind: candidate.kind.name().into(),
            allocation_owner: candidate.owner.to_string(),
            allocation_bucket: candidate.kind.bucket_for_id(&candidate.id)?,
            records: candidate.records as i32,
            revision: candidate.revision,
            snapshot_bytes: bytes.len() as i32,
            snapshot_hash: blake3::hash(&bytes).as_bytes().to_vec(),
            heads: serde_json::to_vec(&candidate.heads).map_err(|_| ItemError::Crdt)?,
            snapshot: bytes.clone(),
        };
        timed!(
            ShardSnapshotPersist,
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
                        shard::Column::SnapshotBytes,
                        shard::Column::SnapshotHash,
                        shard::Column::Heads,
                        shard::Column::Snapshot
                    ])
                    .to_owned()
                )
                .exec_without_returning(tx))
        )?;
        result.push(Committed {
            candidate,
            snapshot: bytes,
        });
    }
    Ok(result)
}
pub(super) async fn applied(
    tx: &DatabaseTransaction,
    row: &mut space::Model,
    batch: &mut operation::Model,
    m: &ItemManifest,
) -> ItemResult<()> {
    let mut version = crdt::decode_version(&row.applied_version)?;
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
    row.applied_version = crdt::encode_version(&version)?;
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
    pub(super) fn publish_items(&self, key: &ItemSpaceKey, values: Vec<Committed>) {
        let mut cache = self.item_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.candidate_bytes(values.len(), values.iter().map(|v| v.snapshot.len()).sum());
        for value in values {
            cache.projected(
                value.candidate.projected_items,
                value.candidate.projected_edges,
            );
            cache.insert(
                key.clone(),
                value.candidate.id,
                value.candidate.revision,
                &value.snapshot,
                value.candidate.doc,
            );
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
    pub async fn item_state(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        self.item_recover(key, MAX_ITEM_RECOVERY_OPERATIONS).await
    }
    pub(super) async fn allocate_shard(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        peer: u64,
        candidates: &mut Candidates,
        kind: ItemShardKind,
        bucket: Option<u8>,
        append: (usize, impl Fn(&loro::LoroMap, usize) -> ItemResult<()>),
    ) -> ItemResult<(String, usize)> {
        let (count, write) = append;
        let prefix = bucket.map(|b| format!("{b:02x}"));
        let excluded = candidates.keys().cloned().collect::<Vec<_>>();
        for candidate in candidates.values_mut().filter(|c| {
            c.kind == kind
                && c.owner == peer
                && c.records < kind.record_limit()
                && prefix.as_ref().is_none_or(|p| c.id.starts_with(p))
        }) {
            let accepted = candidate.append(count, &write)?;
            if accepted > 0 {
                return Ok((candidate.id.clone(), accepted));
            }
        }
        // A rejected cold candidate has no transaction changes to retain.
        candidates.retain(|_, c| !c.allocation_full || c.doc.oplog_vv() != c.base);
        {
            use shard::Column::*;
            let mut query = shards(key)
                .select_only()
                .column(DocId)
                .filter(Kind.eq(kind.name()))
                .filter(AllocationOwner.eq(peer.to_string()))
                .filter(Records.lt(kind.record_limit() as i32))
                .order_by_asc(SnapshotBytes);
            if let Some(bucket) = bucket {
                query = query.filter(AllocationBucket.eq(i32::from(bucket)));
            }
            if !excluded.is_empty() {
                query = query.filter(DocId.is_not_in(excluded));
            }
            if let Some(id) = db!(query.into_tuple::<String>().one(tx))? {
                self.load_shard(tx, key, peer, candidates, &id).await?;
                let accepted = candidates
                    .get_mut(&id)
                    .ok_or(ItemError::Schema)?
                    .append(count, &write)?;
                if accepted > 0 {
                    return Ok((id, accepted));
                }
                candidates.remove(&id);
            }
        }
        // A bucket occupies the first byte of an otherwise random v4 shard UUID.
        // Readers and MoveEdge continue to address the original immutable doc_id.
        let mut bytes = uuid::Uuid::new_v4().into_bytes();
        if let Some(bucket) = bucket {
            bytes[0] = bucket;
        }
        let id = uuid::Uuid::from_bytes(bytes).to_string();
        candidates.insert(
            id.clone(),
            super::cache::fresh(key, id.clone(), kind, peer, peer, true)?,
        );
        let accepted = candidates
            .get_mut(&id)
            .ok_or(ItemError::Schema)?
            .append(count, &write)?;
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
