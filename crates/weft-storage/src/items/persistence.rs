use super::{
    crdt,
    entities::{space, update},
    projection,
    schema::SCHEMA_VERSION,
    *,
};
use crate::{Store, repository::db};
use loro::{ExportMode, LoroDoc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    NotSet, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, OnConflict},
};

pub(super) fn key_of(row: &space::Model) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: row.app_id.clone(),
        workspace_id: row.workspace_id.clone(),
    }
}
pub(super) fn updates(key: &ItemSpaceKey) -> sea_orm::Select<update::Entity> {
    update::Entity::find()
        .filter(update::Column::AppId.eq(&key.app_id))
        .filter(update::Column::WorkspaceId.eq(&key.workspace_id))
}
pub(super) async fn begin(store: &Store) -> ItemResult<DatabaseTransaction> {
    Ok(db!(store.connection.begin_with_options(
        sea_orm::TransactionOptions {
            sqlite_transaction_mode: (store.connection.get_database_backend() == DbBackend::Sqlite)
                .then_some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        }
    ))?)
}
pub(super) async fn lock_space(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<space::Model> {
    let pk = (key.app_id.clone(), key.workspace_id.clone());
    let query = space_header(pk.clone());
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    if let Some(row) = db!(query.one(tx))? {
        validate_row(&row)?;
        return Ok(row);
    }
    // Upsert followed by a lock handles two owners creating the same space concurrently.
    let peer = LoroDoc::new().peer_id().to_string();
    db!(space::Entity::insert(space::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        schema_version: Set(SCHEMA_VERSION),
        peer_id: Set(peer),
        head: Set(0),
        applied_version: Set(crdt::encode_version(&[])?),
        pending: Set(0),
        raw_bytes: Set(0),
        operations: Set(0),
        projection_bytes: Set(0),
        item_records: Set(0),
        edge_records: Set(0),
        item_count: Set(0),
        edge_count: Set(0),
        checkpoint: Set(Vec::new()),
        checkpoint_hash: Set(Vec::new()),
        checkpoint_head: Set(0),
    })
    .on_conflict(
        OnConflict::columns([space::Column::AppId, space::Column::WorkspaceId])
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(tx))?;
    let query = space_header(pk);
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let row = db!(query.one(tx))?.ok_or(ItemError::Schema)?;
    validate_row(&row)?;
    Ok(row)
}
fn space_header(pk: (String, String)) -> sea_orm::Select<space::Entity> {
    use space::Column::*;
    // A warm mutation or state read only needs the header, even for a large checkpoint.
    space::Entity::find_by_id(pk)
        .select_only()
        .columns([
            AppId,
            WorkspaceId,
            SchemaVersion,
            PeerId,
            Head,
            AppliedVersion,
            Pending,
            RawBytes,
            Operations,
            ProjectionBytes,
            ItemRecords,
            EdgeRecords,
            ItemCount,
            EdgeCount,
            CheckpointHash,
            CheckpointHead,
        ])
        .expr_as(Expr::value(Vec::<u8>::new()), Checkpoint)
}
fn validate_row(row: &space::Model) -> ItemResult<()> {
    if row.schema_version != SCHEMA_VERSION
        || row.head < 0
        || row.head as usize > MAX_SPACE_BATCHES
        || row.raw_bytes < 0
        || row.raw_bytes as usize > MAX_SPACE_HISTORY_BYTES
        || row.operations < 0
        || row.operations as u64 > MAX_SPACE_OPERATIONS
        || row.pending < 0
        || i64::from(row.pending) > row.head
        || row.checkpoint_head < 0
        || row.checkpoint_head > row.head
        || row.item_records < 0
        || row.item_records as usize > MAX_SPACE_ITEMS
        || row.edge_records < 0
        || row.edge_records as usize > MAX_SPACE_EDGES
        || row.projection_bytes < 0
        || row.projection_bytes as usize > MAX_SPACE_PROJECTION_BYTES
        || row.item_count < 0
        || row.item_count > row.item_records
        || row.edge_count < 0
        || row.edge_count > row.edge_records
        || row.peer_id.parse::<u64>().is_err()
    {
        return Err(ItemError::Schema);
    }
    crdt::decode_version(&row.applied_version)?;
    Ok(())
}
pub(super) fn state(row: &space::Model) -> ItemResult<ItemSpaceState> {
    validate_row(row)?;
    Ok(ItemSpaceState {
        key: key_of(row),
        peer_id: row.peer_id.parse().map_err(|_| ItemError::Schema)?,
        head: row.head as u64,
        applied_version: crdt::decode_version(&row.applied_version)?,
        pending: row.pending as u32,
        item_count: row.item_count as u64,
        edge_count: row.edge_count as u64,
    })
}
async fn save(tx: &DatabaseTransaction, row: &space::Model) -> ItemResult<()> {
    let active: space::ActiveModel = row.clone().into();
    let mut active = active.reset_all();
    // Empty means the header was read without loading the checkpoint; retain its bytes.
    if row.checkpoint.is_empty() {
        active.checkpoint = NotSet;
    }
    // Avoid UPDATE RETURNING fetching the unchanged checkpoint back from the database.
    db!(space::Entity::update(active).exec_without_returning(tx))?;
    Ok(())
}

impl Store {
    fn invalidate_item_cache(&self, key: &ItemSpaceKey) {
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .invalidate(key);
    }
    async fn item_candidate(
        &self,
        tx: &DatabaseTransaction,
        row: &space::Model,
    ) -> ItemResult<LoroDoc> {
        let key = key_of(row);
        let cached = self
            .item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take(&key, row.head);
        if let Some(doc) = cached {
            return Ok(doc);
        }
        let doc = LoroDoc::new();
        if !row.checkpoint_hash.is_empty() {
            let checkpoint = db!(space::Entity::find_by_id((
                key.app_id.clone(),
                key.workspace_id.clone()
            ))
            .select_only()
            .column(space::Column::Checkpoint)
            .into_tuple::<Vec<u8>>()
            .one(tx))?
            .ok_or(ItemError::Schema)?;
            if blake3::hash(&checkpoint).as_bytes().as_slice() != row.checkpoint_hash {
                return Err(ItemError::Schema);
            }
            doc.import(&checkpoint).map_err(|_| ItemError::Schema)?;
        } else if row.checkpoint_head != 0 {
            return Err(ItemError::Schema);
        }
        let tail = db!(updates(&key)
            .filter(update::Column::Checkpointed.eq(false))
            .order_by_asc(update::Column::Sequence)
            .limit(MAX_SPACE_BATCHES as u64 + 1)
            .all(tx))?;
        let mut total = 0usize;
        for batch in &tail {
            validate_batch(batch, row.head)?;
            total = total
                .checked_add(batch.raw.len())
                .ok_or(ItemError::Capacity)?;
            if total > MAX_SPACE_HISTORY_BYTES {
                return Err(ItemError::Schema);
            }
        }
        let bytes: Vec<_> = tail.iter().map(|entry| entry.raw.as_slice()).collect();
        doc.import_updates_batch(&bytes)
            .map_err(|_| ItemError::Schema)?;
        if crdt::encode_version(&crdt::version(&doc.state_vv())?)? != row.applied_version
            || doc.get_graph("items").node_count() as i64 != row.item_count
            || doc.get_graph("items").edge_count() as i64 != row.edge_count
        {
            return Err(ItemError::Schema);
        }
        Ok(doc)
    }
    async fn finish_item<T>(
        &self,
        key: &ItemSpaceKey,
        tx: DatabaseTransaction,
        result: ItemResult<(T, Option<(space::Model, LoroDoc)>)>,
    ) -> ItemResult<T> {
        match result {
            Ok((value, candidate)) => {
                if db!(tx.commit()).is_err() {
                    self.invalidate_item_cache(key);
                    return Err(ItemError::Database);
                }
                if let Some((row, doc)) = candidate {
                    // Charge historical operations as well as bytes, so compressible histories cannot grow the cache without bound.
                    let charge =
                        (row.raw_bytes + row.projection_bytes + row.operations.saturating_mul(64))
                            as usize;
                    self.item_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(key.clone(), row.head, charge, doc);
                }
                Ok(value)
            }
            Err(error) => {
                self.invalidate_item_cache(key);
                db!(tx.rollback()).map_err(|_| ItemError::Database)?;
                Err(error)
            }
        }
    }

    pub async fn item_state(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        let tx = begin(self).await?;
        let result = async { Ok((state(&lock_space(&tx, key).await?)?, None)) }.await;
        self.finish_item(key, tx, result).await
    }

    pub async fn item_mutate(
        &self,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
    ) -> ItemResult<ItemMutationResult> {
        crdt::validate_key(key)?;
        if !crdt::valid_id(command_id) || mutations.is_empty() {
            return Err(ItemError::InvalidMutation);
        }
        if mutations.len() > MAX_ITEM_MUTATIONS {
            return Err(ItemError::Capacity);
        }
        let expected = expected_version.map(crdt::encode_version).transpose()?;
        let payload = serde_json::to_vec(&(key, command_id, expected_version, mutations))
            .map_err(|_| ItemError::InvalidMutation)?;
        if payload.len() > MAX_ITEM_BATCH_BYTES {
            return Err(ItemError::Capacity);
        }
        let mut hash = blake3::Hasher::new();
        hash.update(b"weft.items.command.v1\0");
        hash.update(&payload);
        let digest = hash.finalize().as_bytes().to_vec();
        let tx = begin(self).await?;
        let result = async {
            let mut row = lock_space(&tx, key).await?;
            if let Some(old) = db!(updates(key)
                .filter(update::Column::CommandId.eq(command_id))
                .one(&tx))?
            {
                if old.command_digest.as_ref() != Some(&digest) {
                    return Err(ItemError::Conflict);
                }
                let (created_items, created_edges): crdt::Created =
                    serde_json::from_str(old.created.as_deref().ok_or(ItemError::Schema)?)
                        .map_err(|_| ItemError::Schema)?;
                return Ok((
                    ItemMutationResult {
                        state: state(&row)?,
                        receipt: receipt(&old, &old.batch_id, true),
                        created_items,
                        created_edges,
                    },
                    None,
                ));
            }
            if expected
                .as_ref()
                .is_some_and(|expected| expected != &row.applied_version)
            {
                return Err(ItemError::StaleVersion);
            }
            let doc = self.item_candidate(&tx, &row).await?;
            doc.set_peer_id(row.peer_id.parse().map_err(|_| ItemError::Schema)?)
                .map_err(|_| ItemError::Crdt)?;
            let watch = crdt::Watch::new(&doc);
            let before = doc.oplog_vv();
            let created = crdt::mutate(&doc, mutations)?;
            let raw = doc
                .export(ExportMode::updates(&before))
                .map_err(|_| ItemError::Crdt)?;
            let batch_id = uuid::Uuid::new_v4().to_string();
            let created_json = serde_json::to_string(&created).map_err(|_| ItemError::Crdt)?;
            let batch = append(
                &tx,
                key,
                &mut row,
                &batch_id,
                &raw,
                Some((command_id, &digest, &created_json)),
            )
            .await?;
            projection::project(
                &tx,
                key,
                &mut row,
                &doc,
                watch.take(&doc.get_graph("items"))?,
            )
            .await?;
            // Creation is the only organization operation that initializes a body.
            // All Item rows are projected before body locks: space -> Item -> body.
            let mut initialized = Vec::new();
            for mutation in mutations {
                if let ItemMutation::Create {
                    temp_id,
                    kind: ItemKind::Document | ItemKind::Message,
                    ..
                } = mutation
                {
                    let item_id = created.0.get(temp_id).ok_or(ItemError::Schema)?;
                    initialized.push(item_id.as_str());
                    super::body::initialize(
                        &tx,
                        &ItemBodyKey {
                            space: key.clone(),
                            item_id: item_id.clone(),
                        },
                    )
                    .await?;
                }
            }
            finalize(&tx, key, &mut row, &doc, false).await?;
            let result_state = state(&row)?;
            // Acquire the publication clock only after every body and graph has
            // finished Loro recovery/projection/checkpoint encoding.
            super::body::discovery::publish(&tx, key, &initialized).await?;
            let value = ItemMutationResult {
                state: result_state,
                receipt: ItemBatchReceipt {
                    applied: true,
                    ..receipt(&batch, &batch_id, false)
                },
                created_items: created.0,
                created_edges: created.1,
            };
            Ok((value, Some((row, doc))))
        }
        .await;
        self.finish_item(key, tx, result).await
    }

    pub async fn item_import_many(
        &self,
        key: &ItemSpaceKey,
        entries: &[ItemImport],
    ) -> ItemResult<ItemImportResult> {
        crdt::validate_key(key)?;
        if entries.is_empty() {
            return Err(ItemError::InvalidBatch);
        }
        if entries.len() > MAX_ITEM_IMPORT_BATCHES {
            return Err(ItemError::Capacity);
        }
        let mut total = 0usize;
        for entry in entries {
            if !crdt::valid_id(&entry.batch_id) {
                return Err(ItemError::InvalidBatch);
            }
            crdt::metadata(&entry.bytes)?;
            total = total
                .checked_add(entry.bytes.len())
                .ok_or(ItemError::Capacity)?;
            if total > MAX_ITEM_PAGE_BYTES {
                return Err(ItemError::Capacity);
            }
        }
        let tx = begin(self).await?;
        let result = async {
            let mut row = lock_space(&tx, key).await?;
            let mut batches = Vec::new();
            let mut new_raw = Vec::new();
            let mut candidate = None;
            for entry in entries {
                let digest = blake3::hash(&entry.bytes).to_hex().to_string();
                let by_id = db!(updates(key)
                    .filter(update::Column::BatchId.eq(&entry.batch_id))
                    .one(&tx))?;
                let existing = if let Some(old) = by_id {
                    if old.raw_hash != digest || old.raw != entry.bytes {
                        return Err(ItemError::Conflict);
                    }
                    Some(old)
                } else {
                    db!(updates(key)
                        .filter(update::Column::RawHash.eq(&digest))
                        .order_by_asc(update::Column::Sequence)
                        .one(&tx))?
                };
                if let Some(old) = existing {
                    batches.push((old, entry.batch_id.clone(), true));
                } else {
                    if candidate.is_none() {
                        candidate = Some(self.item_candidate(&tx, &row).await?);
                    }
                    let batch =
                        append(&tx, key, &mut row, &entry.batch_id, &entry.bytes, None).await?;
                    batches.push((batch, entry.batch_id.clone(), false));
                    new_raw.push(entry.bytes.as_slice());
                }
            }
            if new_raw.is_empty() {
                return Ok((
                    ItemImportResult {
                        state: state(&row)?,
                        receipts: batches
                            .iter()
                            .map(|(b, id, duplicate)| receipt(b, id, *duplicate))
                            .collect(),
                    },
                    None,
                ));
            }
            let doc = candidate.ok_or(ItemError::Schema)?;
            let watch = crdt::Watch::new(&doc);
            doc.import_updates_batch(&new_raw)
                .map_err(|_| ItemError::InvalidBatch)?;
            projection::project(
                &tx,
                key,
                &mut row,
                &doc,
                watch.take(&doc.get_graph("items"))?,
            )
            .await?;
            finalize(&tx, key, &mut row, &doc, false).await?;
            let vv = doc.state_vv();
            let receipts = batches
                .iter()
                .map(|(b, id, duplicate)| {
                    Ok(ItemBatchReceipt {
                        applied: crdt::includes(&vv, &crdt::decode_version(&b.end_version)?),
                        ..receipt(b, id, *duplicate)
                    })
                })
                .collect::<ItemResult<Vec<_>>>()?;
            Ok((
                ItemImportResult {
                    state: state(&row)?,
                    receipts,
                },
                Some((row, doc)),
            ))
        }
        .await;
        self.finish_item(key, tx, result).await
    }

    pub async fn item_page(
        &self,
        key: &ItemSpaceKey,
        after: u64,
        limit: u32,
    ) -> ItemResult<ItemRawPage> {
        crdt::validate_key(key)?;
        if after > i64::MAX as u64 || !(1..=MAX_ITEM_IMPORT_BATCHES as u32).contains(&limit) {
            return Err(ItemError::InvalidPage);
        }
        let tx = begin(self).await?;
        let result = async {
            let row = lock_space(&tx, key).await?;
            if after > row.head as u64 {
                return Err(ItemError::InvalidPage);
            }
            let rows = db!(updates(key)
                .filter(update::Column::Sequence.gt(after as i64))
                .filter(update::Column::Sequence.lte(row.head))
                .order_by_asc(update::Column::Sequence)
                .limit(u64::from(limit))
                .all(&tx))?;
            let mut through = after;
            let mut bytes = 0;
            let mut entries = Vec::new();
            for batch in rows {
                validate_batch(&batch, row.head)?;
                if batch.sequence as u64 != through + 1 {
                    return Err(ItemError::Schema);
                }
                if bytes + batch.raw.len() > MAX_ITEM_PAGE_BYTES {
                    break;
                }
                bytes += batch.raw.len();
                through = batch.sequence as u64;
                entries.push(ItemBatch {
                    sequence: through,
                    batch_id: batch.batch_id,
                    bytes: batch.raw,
                });
            }
            if through == after && through < row.head as u64 {
                return Err(ItemError::Schema);
            }
            Ok((
                ItemRawPage {
                    state: state(&row)?,
                    through,
                    entries,
                },
                None,
            ))
        }
        .await;
        self.finish_item(key, tx, result).await
    }

    pub async fn item_rebuild(&self, key: &ItemSpaceKey) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        self.invalidate_item_cache(key);
        let tx = begin(self).await?;
        let result = async {
            let mut row = lock_space(&tx, key).await?;
            let raw = db!(updates(key)
                .order_by_asc(update::Column::Sequence)
                .limit(MAX_SPACE_BATCHES as u64 + 1)
                .all(&tx))?;
            if raw.len() != row.head as usize {
                return Err(ItemError::Schema);
            }
            let doc = LoroDoc::new();
            let watch = crdt::Watch::new(&doc);
            let mut bytes = 0usize;
            let mut operations = 0u64;
            for (i, batch) in raw.iter().enumerate() {
                validate_batch(batch, row.head)?;
                if batch.sequence != i as i64 + 1 {
                    return Err(ItemError::Schema);
                }
                bytes += batch.raw.len();
                operations += crdt::metadata(&batch.raw)?.1;
                if bytes > MAX_SPACE_HISTORY_BYTES || operations > MAX_SPACE_OPERATIONS {
                    return Err(ItemError::Capacity);
                }
            }
            let updates: Vec<_> = raw.iter().map(|b| b.raw.as_slice()).collect();
            doc.import_updates_batch(&updates)
                .map_err(|_| ItemError::InvalidBatch)?;
            projection::clear(&tx, key).await?;
            row.item_records = 0;
            row.edge_records = 0;
            row.projection_bytes = 0;
            row.raw_bytes = bytes as i64;
            row.operations = operations as i64;
            projection::project(
                &tx,
                key,
                &mut row,
                &doc,
                watch.take(&doc.get_graph("items"))?,
            )
            .await?;
            // Recompute every receipt's applied state; do not trust a corrupted projection.
            db!(update::Entity::update_many()
                .col_expr(update::Column::Applied, Expr::value(false))
                .col_expr(update::Column::Checkpointed, Expr::value(false))
                .filter(update::Column::AppId.eq(&key.app_id))
                .filter(update::Column::WorkspaceId.eq(&key.workspace_id))
                .exec(&tx))?;
            finalize(&tx, key, &mut row, &doc, true).await?;
            Ok((state(&row)?, Some((row, doc))))
        }
        .await;
        self.finish_item(key, tx, result).await
    }
}

fn receipt(batch: &update::Model, id: &str, duplicate: bool) -> ItemBatchReceipt {
    ItemBatchReceipt {
        durable: true,
        applied: batch.applied,
        duplicate,
        batch_id: id.to_owned(),
        sequence: batch.sequence as u64,
    }
}
fn validate_batch(batch: &update::Model, head: i64) -> ItemResult<()> {
    if batch.sequence < 1
        || batch.sequence > head
        || batch.raw.len() > MAX_ITEM_BATCH_BYTES
        || blake3::hash(&batch.raw).to_hex().as_str() != batch.raw_hash
    {
        return Err(ItemError::Schema);
    }
    let (end, _) = crdt::metadata(&batch.raw)?;
    if crdt::encode_version(&end)? != batch.end_version {
        return Err(ItemError::Schema);
    }
    Ok(())
}
async fn append(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    batch_id: &str,
    raw: &[u8],
    command: Option<(&str, &[u8], &str)>,
) -> ItemResult<update::Model> {
    let (end, ops) = crdt::metadata(raw)?;
    if row.head as usize >= MAX_SPACE_BATCHES
        || row.raw_bytes as usize + raw.len() > MAX_SPACE_HISTORY_BYTES
        || row.operations as u64 + ops > MAX_SPACE_OPERATIONS
    {
        return Err(ItemError::Capacity);
    }
    row.head += 1;
    row.raw_bytes += raw.len() as i64;
    row.operations += ops as i64;
    Ok(db!(update::ActiveModel {
        app_id: Set(key.app_id.clone()),
        workspace_id: Set(key.workspace_id.clone()),
        sequence: Set(row.head),
        batch_id: Set(batch_id.to_owned()),
        raw_hash: Set(blake3::hash(raw).to_hex().to_string()),
        raw: Set(raw.to_vec()),
        end_version: Set(crdt::encode_version(&end)?),
        applied: Set(false),
        checkpointed: Set(false),
        command_id: Set(command.map(|c| c.0.to_owned())),
        command_digest: Set(command.map(|c| c.1.to_vec())),
        created: Set(command.map(|c| c.2.to_owned())),
    }
    .insert(tx))?)
}
async fn finalize(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    doc: &LoroDoc,
    force_checkpoint: bool,
) -> ItemResult<()> {
    let vv = doc.state_vv();
    let version = crdt::version(&vv)?;
    row.applied_version = crdt::encode_version(&version)?;
    let pending = db!(updates(key)
        .select_only()
        .columns([update::Column::Sequence, update::Column::EndVersion])
        .filter(update::Column::Applied.eq(false))
        .limit(MAX_SPACE_BATCHES as u64 + 1)
        .into_tuple::<(i64, Vec<u8>)>()
        .all(tx))?;
    row.pending = 0;
    for (sequence, end_version) in pending {
        if crdt::includes(&vv, &crdt::decode_version(&end_version)?) {
            db!(update::Entity::update_many()
                .col_expr(update::Column::Applied, Expr::value(true))
                .filter(update::Column::AppId.eq(&key.app_id))
                .filter(update::Column::WorkspaceId.eq(&key.workspace_id))
                .filter(update::Column::Sequence.eq(sequence))
                .exec(tx))?;
        } else {
            row.pending += 1;
        }
    }
    if force_checkpoint || row.head - row.checkpoint_head >= 32 {
        row.checkpoint = doc
            .export(ExportMode::Snapshot)
            .map_err(|_| ItemError::Crdt)?;
        if row.checkpoint.len() > MAX_SPACE_HISTORY_BYTES + MAX_SPACE_PROJECTION_BYTES {
            return Err(ItemError::Capacity);
        }
        row.checkpoint_hash = blake3::hash(&row.checkpoint).as_bytes().to_vec();
        row.checkpoint_head = row.head;
        db!(update::Entity::update_many()
            .col_expr(update::Column::Checkpointed, Expr::value(true))
            .filter(update::Column::AppId.eq(&key.app_id))
            .filter(update::Column::WorkspaceId.eq(&key.workspace_id))
            .filter(update::Column::Applied.eq(true))
            .exec(tx))?;
    }
    save(tx, row).await?;
    crate::notify_changed(tx)
        .await
        .map_err(|_| ItemError::Database)
}
