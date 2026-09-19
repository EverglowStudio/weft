//! Independent Item bodies. SQL is authoritative for durability and selection;
//! exclusively owned Loro candidates never escape a failed transaction.
mod queries;
mod runtime;
#[cfg(test)]
mod tests;
use super::{
    crdt,
    entities::{body_state, body_update, item},
    persistence, *,
};
use crate::{Store, repository::db};
use loro::{ExportMode, LoroDoc, LoroText};
pub(crate) use runtime::BodyCache;
use runtime::*;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    NotSet, QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::{Expr, ExprTrait, OnConflict},
};

fn validate_key(key: &ItemBodyKey) -> ItemResult<()> {
    crdt::validate_key(&key.space)?;
    crdt::node_id(&key.item_id)?;
    Ok(())
}
fn pk(key: &ItemBodyKey) -> (String, String, String) {
    (
        key.space.app_id.clone(),
        key.space.workspace_id.clone(),
        key.item_id.clone(),
    )
}
fn key_of(row: &body_state::Model) -> ItemBodyKey {
    ItemBodyKey {
        space: ItemSpaceKey {
            app_id: row.app_id.clone(),
            workspace_id: row.workspace_id.clone(),
        },
        item_id: row.item_id.clone(),
    }
}
fn updates(key: &ItemBodyKey) -> sea_orm::Select<body_update::Entity> {
    body_update::Entity::find()
        .filter(body_update::Column::AppId.eq(&key.space.app_id))
        .filter(body_update::Column::WorkspaceId.eq(&key.space.workspace_id))
        .filter(body_update::Column::ItemId.eq(&key.item_id))
}
fn header(key: &ItemBodyKey, include_text: bool) -> sea_orm::Select<body_state::Entity> {
    use body_state::Column::*;
    body_state::Entity::find_by_id(pk(key))
        .select_only()
        .columns([
            AppId,
            WorkspaceId,
            ItemId,
            SchemaVersion,
            PeerId,
            Head,
            AppliedVersion,
            Pending,
            RawBytes,
            Operations,
            Peers,
            ReceiptCount,
            Selected,
            CheckpointHash,
            CheckpointHead,
        ])
        .expr_as(
            if include_text {
                Expr::col(Text)
            } else {
                Expr::case(Expr::col(Text).is_null(), Expr::null())
                    .finally("")
                    .into()
            },
            Text,
        )
        .expr_as(Expr::value(Vec::<u8>::new()), Checkpoint)
}
fn validate_row(row: &body_state::Model) -> ItemResult<()> {
    if row.schema_version != ITEM_BODY_SCHEMA_VERSION as i32
        || row.peer_id.parse::<u64>().is_err()
        || row.head < 0
        || row.head as usize > MAX_ITEM_BODY_BATCHES
        || row.pending < 0
        || i64::from(row.pending) > row.head
        || row.raw_bytes < 0
        || row.raw_bytes as usize > MAX_ITEM_BODY_HISTORY_BYTES
        || row.operations < 0
        || row.operations as u64 > MAX_ITEM_BODY_OPERATIONS
        || row.receipt_count < 0
        || row.receipt_count > row.head
        || row.checkpoint_head < 0
        || row.checkpoint_head > row.head
        || (row.checkpoint_hash.is_empty() && row.checkpoint_head != 0)
        || (!row.checkpoint_hash.is_empty() && row.checkpoint_hash.len() != 32)
        || crdt::decode_version(&row.applied_version)?.len() > MAX_ITEM_BODY_PEERS
        || crdt::decode_version(&row.peers)?.len() > MAX_ITEM_BODY_PEERS
    {
        return Err(ItemError::Schema);
    }
    if let Some(text) = &row.text {
        crdt::validate_text(text, MAX_ITEM_BODY_BYTES).map_err(|_| ItemError::Schema)?;
    }
    Ok(())
}
fn state(row: &body_state::Model) -> ItemResult<ItemBodyState> {
    validate_row(row)?;
    Ok(ItemBodyState {
        key: key_of(row),
        peer_id: Some(row.peer_id.parse().map_err(|_| ItemError::Schema)?),
        head: row.head as u64,
        applied_version: crdt::decode_version(&row.applied_version)?,
        pending: row.pending as u32,
        selected: row.selected,
        availability: if row.text.is_some() {
            ItemBodyAvailability::Ready
        } else {
            ItemBodyAvailability::AwaitingInitialization
        },
    })
}
fn snapshot(row: &body_state::Model) -> ItemResult<ItemBodySnapshot> {
    Ok(ItemBodySnapshot {
        state: state(row)?,
        text: row.text.clone(),
    })
}
fn missing(key: &ItemBodyKey) -> ItemBodySnapshot {
    ItemBodySnapshot {
        state: ItemBodyState {
            key: key.clone(),
            peer_id: None,
            head: 0,
            applied_version: vec![],
            pending: 0,
            availability: ItemBodyAvailability::NotLoaded,
            selected: false,
        },
        text: None,
    }
}
async fn lock_item(tx: &DatabaseTransaction, key: &ItemBodyKey) -> ItemResult<Option<item::Model>> {
    let query = item::Entity::find_by_id(pk(key));
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    Ok(db!(query.one(tx))?)
}
fn editable_item(item: Option<&item::Model>, key: &ItemBodyKey) -> ItemResult<()> {
    let item = item.ok_or(ItemError::NotFound)?;
    if !item.alive
        || item.kind != "document"
        || item.body_ref.as_deref() != Some(key.item_id.as_str())
    {
        return Err(ItemError::InvalidMutation);
    }
    Ok(())
}
async fn lock_body(
    tx: &DatabaseTransaction,
    key: &ItemBodyKey,
    create: bool,
) -> ItemResult<Option<body_state::Model>> {
    let query = header(key, true);
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    if let Some(row) = db!(query.one(tx))? {
        validate_row(&row)?;
        return Ok(Some(row));
    }
    if !create {
        return Ok(None);
    }
    db!(body_state::Entity::insert(body_state::ActiveModel {
        app_id: Set(key.space.app_id.clone()),
        workspace_id: Set(key.space.workspace_id.clone()),
        item_id: Set(key.item_id.clone()),
        schema_version: Set(ITEM_BODY_SCHEMA_VERSION as i32),
        peer_id: Set(LoroDoc::new().peer_id().to_string()),
        head: Set(0),
        applied_version: Set(crdt::encode_version(&[])?),
        pending: Set(0),
        raw_bytes: Set(0),
        operations: Set(0),
        peers: Set(crdt::encode_version(&[])?),
        receipt_count: Set(0),
        selected: Set(false),
        text: Set(None),
        checkpoint: Set(vec![]),
        checkpoint_hash: Set(vec![]),
        checkpoint_head: Set(0),
    })
    .on_conflict(
        OnConflict::columns([
            body_state::Column::AppId,
            body_state::Column::WorkspaceId,
            body_state::Column::ItemId
        ])
        .do_nothing()
        .to_owned()
    )
    .exec_without_returning(tx))?;
    let query = header(key, true);
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let row = db!(query.one(tx))?.ok_or(ItemError::Schema)?;
    validate_row(&row)?;
    Ok(Some(row))
}
async fn save(tx: &DatabaseTransaction, row: &body_state::Model) -> ItemResult<()> {
    validate_row(row)?;
    let active: body_state::ActiveModel = row.clone().into();
    let mut active = active.reset_all();
    if row.checkpoint.is_empty() {
        active.checkpoint = NotSet;
    }
    db!(body_state::Entity::update(active).exec_without_returning(tx))?;
    Ok(())
}
fn receipt(batch: &body_update::Model, duplicate: bool) -> ItemBatchReceipt {
    ItemBatchReceipt {
        durable: true,
        applied: batch.applied,
        duplicate,
        batch_id: batch.batch_id.clone(),
        sequence: batch.sequence as u64,
    }
}
async fn append(
    tx: &DatabaseTransaction,
    row: &mut body_state::Model,
    batch_id: &str,
    raw: &[u8],
    command: Option<(&str, &[u8])>,
) -> ItemResult<body_update::Model> {
    let (end, operations) = metadata(raw)?;
    let mut peers: std::collections::BTreeMap<_, _> = crdt::decode_version(&row.peers)?
        .into_iter()
        .map(|v| (v.peer_id, v.counter))
        .collect();
    for v in &end {
        peers
            .entry(v.peer_id)
            .and_modify(|n| *n = Ord::max(*n, v.counter))
            .or_insert(v.counter);
    }
    if row.head as usize >= MAX_ITEM_BODY_BATCHES
        || row.raw_bytes as usize + raw.len() > MAX_ITEM_BODY_HISTORY_BYTES
        || row.operations as u64 + operations > MAX_ITEM_BODY_OPERATIONS
        || peers.len() > MAX_ITEM_BODY_PEERS
    {
        return Err(ItemError::Capacity);
    }
    row.head += 1;
    row.raw_bytes += raw.len() as i64;
    row.operations += operations as i64;
    row.receipt_count += i64::from(command.is_some());
    row.peers = crdt::encode_version(
        &peers
            .into_iter()
            .map(|(peer_id, counter)| ItemPeerVersion { peer_id, counter })
            .collect::<Vec<_>>(),
    )?;
    let key = key_of(row);
    Ok(db!(body_update::ActiveModel {
        app_id: Set(key.space.app_id.clone()),
        workspace_id: Set(key.space.workspace_id.clone()),
        item_id: Set(key.item_id.clone()),
        sequence: Set(row.head),
        batch_id: Set(batch_id.to_owned()),
        raw: Set(raw.to_vec()),
        raw_hash: Set(raw_hash(&key, raw)),
        end_version: Set(crdt::encode_version(&end)?),
        applied: Set(false),
        checkpointed: Set(false),
        command_id: Set(command.map(|c| c.0.to_owned())),
        command_digest: Set(command.map(|c| c.1.to_vec())),
    }
    .insert(tx))?)
}
async fn finalize(
    tx: &DatabaseTransaction,
    row: &mut body_state::Model,
    doc: &LoroDoc,
    force: bool,
) -> ItemResult<Journal> {
    let key = key_of(row);
    row.text = projection(doc, &key)?;
    let vv = doc.state_vv();
    row.applied_version = crdt::encode_version(&crdt::version(&vv)?)?;
    let mut journal = Journal::load(tx, row).await?;
    row.pending = 0;
    let checkpoint = force || row.head - row.checkpoint_head >= 32;
    for batch in &mut journal.rows {
        let applied = crdt::includes(&vv, &crdt::decode_version(&batch.end_version)?);
        row.pending += i32::from(!applied);
        let covered = if checkpoint {
            applied
        } else {
            batch.checkpointed
        };
        if batch.applied != applied || batch.checkpointed != covered {
            let mut active: body_update::ActiveModel = batch.clone().into();
            active.applied = Set(applied);
            active.checkpointed = Set(covered);
            db!(body_update::Entity::update(active).exec_without_returning(tx))?;
            batch.applied = applied;
            batch.checkpointed = covered;
        }
    }
    if checkpoint {
        row.checkpoint = doc
            .export(ExportMode::Snapshot)
            .map_err(|_| ItemError::Crdt)?;
        if row.checkpoint.len() > MAX_ITEM_BODY_HISTORY_BYTES + MAX_ITEM_BODY_BYTES {
            return Err(ItemError::Capacity);
        }
        row.checkpoint_head = row.head;
        row.checkpoint_hash = checkpoint_hash(&key, row.checkpoint_head, &row.checkpoint);
    }
    save(tx, row).await?;
    crate::notify_changed(tx)
        .await
        .map_err(|_| ItemError::Database)?;
    Ok(journal)
}

/// Called only by local graph creation, after projecting its new Item row. It
/// deliberately drops the initial candidate so a many-document transaction does
/// not retain an unbounded collection of Loro docs before commit.
pub(super) async fn initialize(tx: &DatabaseTransaction, key: &ItemBodyKey) -> ItemResult<()> {
    let _ = lock_item(tx, key).await?.ok_or(ItemError::Schema)?;
    let mut row = lock_body(tx, key, true).await?.ok_or(ItemError::Schema)?;
    if row.head != 0 || row.text.is_some() {
        return Err(ItemError::Conflict);
    }
    let doc = LoroDoc::new();
    doc.set_peer_id(row.peer_id.parse().map_err(|_| ItemError::Schema)?)
        .map_err(|_| ItemError::Crdt)?;
    doc.get_map(root_name(key)?)
        .insert_container("text", LoroText::new())
        .map_err(|_| ItemError::Crdt)?;
    doc.commit();
    let raw = doc
        .export(ExportMode::all_updates())
        .map_err(|_| ItemError::Crdt)?;
    append(tx, &mut row, &uuid::Uuid::new_v4().to_string(), &raw, None).await?;
    row.selected = false;
    finalize(tx, &mut row, &doc, false).await?;
    Ok(())
}

impl Store {
    async fn finish_body<T>(
        &self,
        key: &ItemBodyKey,
        tx: DatabaseTransaction,
        result: ItemResult<(T, Option<Retained>)>,
    ) -> ItemResult<T> {
        match result {
            Ok((value, retained)) => {
                if db!(tx.commit()).is_err() {
                    self.body_cache_guard().invalidate(key);
                    return Err(ItemError::Database);
                }
                if let Some(retained) = retained {
                    self.body_cache_guard().put(retained);
                }
                Ok(value)
            }
            Err(error) => {
                self.body_cache_guard().invalidate(key);
                db!(tx.rollback()).map_err(|_| ItemError::Database)?;
                Err(error)
            }
        }
    }
    pub async fn item_body_get(&self, key: &ItemBodyKey) -> ItemResult<ItemBodySnapshot> {
        validate_key(key)?;
        match db!(header(key, true).one(&self.connection))? {
            Some(row) => snapshot(&row),
            None => Ok(missing(key)),
        }
    }
    pub async fn item_body_edit(
        &self,
        key: &ItemBodyKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        text: &str,
    ) -> ItemResult<ItemBodyMutationResult> {
        validate_key(key)?;
        if !crdt::valid_id(command_id) {
            return Err(ItemError::InvalidMutation);
        }
        crdt::validate_text(text, MAX_ITEM_BODY_BYTES)?;
        if expected_version.is_some_and(|v| v.len() > MAX_ITEM_BODY_PEERS) {
            return Err(ItemError::InvalidVersion);
        }
        let expected = expected_version.map(crdt::encode_version).transpose()?;
        let digest = command_digest(key, command_id, expected.as_deref(), text);
        let tx = persistence::begin(self).await?;
        let result = async {
            let item = lock_item(&tx, key).await?;
            let row = lock_body(&tx, key, false).await?;
            if let Some(row) = &row {
                if let Some(old) = db!(updates(key)
                    .filter(body_update::Column::CommandId.eq(command_id))
                    .one(&tx))?
                {
                    validate_batch(key, &old, row.head)?;
                    if old.command_digest.as_ref() != Some(&digest) {
                        return Err(ItemError::Conflict);
                    }
                    return Ok((
                        ItemBodyMutationResult {
                            snapshot: snapshot(row)?,
                            receipt: receipt(&old, true),
                        },
                        None,
                    ));
                }
            }
            editable_item(item.as_ref(), key)?;
            let mut row = row.ok_or(ItemError::BodyNotReady)?;
            if row.text.is_none() {
                return Err(ItemError::BodyNotReady);
            }
            if expected.as_ref().is_some_and(|v| v != &row.applied_version) {
                return Err(ItemError::StaleVersion);
            }
            let journal = Journal::load(&tx, &row).await?;
            let doc = self.body_candidate(&tx, &row, &journal, false).await?;
            doc.set_peer_id(row.peer_id.parse().map_err(|_| ItemError::Schema)?)
                .map_err(|_| ItemError::Crdt)?;
            let before = doc.oplog_vv();
            let Some(loro::ValueOrContainer::Container(loro::Container::Text(body))) =
                doc.get_map(root_name(key)?).get("text")
            else {
                return Err(ItemError::Schema);
            };
            body.update(
                text,
                loro::UpdateOptions {
                    timeout_ms: Some(200.0),
                    ..Default::default()
                },
            )
            .map_err(|_| ItemError::Crdt)?;
            doc.commit();
            let raw = doc
                .export(ExportMode::updates(&before))
                .map_err(|_| ItemError::Crdt)?;
            let batch = append(
                &tx,
                &mut row,
                &uuid::Uuid::new_v4().to_string(),
                &raw,
                Some((command_id, &digest)),
            )
            .await?;
            row.selected = true;
            let journal = finalize(&tx, &mut row, &doc, false).await?;
            let receipt = ItemBatchReceipt {
                applied: true,
                ..receipt(&batch, false)
            };
            Ok((
                ItemBodyMutationResult {
                    snapshot: snapshot(&row)?,
                    receipt,
                },
                Some(Retained {
                    row,
                    doc,
                    digest: journal.digest,
                }),
            ))
        }
        .await;
        self.finish_body(key, tx, result).await
    }
    pub async fn item_body_select(
        &self,
        key: &ItemBodyKey,
        selected: bool,
    ) -> ItemResult<ItemBodyState> {
        validate_key(key)?;
        let tx = persistence::begin(self).await?;
        let result = async {
            if selected {
                editable_item(lock_item(&tx, key).await?.as_ref(), key)?;
            }
            let Some(mut row) = lock_body(&tx, key, selected).await? else {
                return Ok((missing(key).state, None));
            };
            if row.selected != selected {
                row.selected = selected;
                save(&tx, &row).await?;
                crate::notify_changed(&tx)
                    .await
                    .map_err(|_| ItemError::Database)?;
            }
            Ok((state(&row)?, None))
        }
        .await;
        self.finish_body(key, tx, result).await
    }
    pub async fn item_body_import_many(
        &self,
        key: &ItemBodyKey,
        entries: &[ItemBodyImport],
    ) -> ItemResult<ItemBodyImportResult> {
        validate_key(key)?;
        if entries.is_empty() {
            return Err(ItemError::InvalidBatch);
        }
        if entries.len() > MAX_ITEM_IMPORT_BATCHES {
            return Err(ItemError::Capacity);
        }
        let mut total = 0usize;
        for entry in entries {
            if &entry.key != key
                || entry.schema_version != ITEM_BODY_SCHEMA_VERSION
                || !crdt::valid_id(&entry.batch_id)
            {
                return Err(ItemError::InvalidBatch);
            }
            total = total
                .checked_add(entry.bytes.len())
                .ok_or(ItemError::Capacity)?;
            if entry.bytes.len() > MAX_ITEM_BATCH_BYTES || total > MAX_ITEM_PAGE_BYTES {
                return Err(ItemError::Capacity);
            }
        }
        for entry in entries {
            metadata(&entry.bytes)?;
        }
        let tx = persistence::begin(self).await?;
        let result = async {
            let mut row = lock_body(&tx, key, true).await?.ok_or(ItemError::Schema)?;
            let mut candidate = None;
            let mut incoming = Vec::new();
            let mut batches = Vec::with_capacity(entries.len());
            for entry in entries {
                if let Some(old) = db!(updates(key)
                    .filter(body_update::Column::BatchId.eq(&entry.batch_id))
                    .one(&tx))?
                {
                    validate_batch(key, &old, row.head)?;
                    if old.raw != entry.bytes {
                        return Err(ItemError::Conflict);
                    }
                    batches.push((old, true));
                } else {
                    if candidate.is_none() {
                        let journal = Journal::load(&tx, &row).await?;
                        candidate = Some(self.body_candidate(&tx, &row, &journal, false).await?);
                    }
                    batches.push((
                        append(&tx, &mut row, &entry.batch_id, &entry.bytes, None).await?,
                        false,
                    ));
                    incoming.push(entry.bytes.as_slice());
                }
            }
            let Some(doc) = candidate else {
                return Ok((
                    ItemBodyImportResult {
                        state: state(&row)?,
                        receipts: batches.iter().map(|(b, d)| receipt(b, *d)).collect(),
                    },
                    None,
                ));
            };
            doc.import_updates_batch(&incoming)
                .map_err(|_| ItemError::InvalidBatch)?;
            let journal = finalize(&tx, &mut row, &doc, false).await?;
            let receipts = batches
                .iter()
                .map(|(batch, duplicate)| {
                    Ok(ItemBatchReceipt {
                        applied: crdt::includes(
                            &doc.state_vv(),
                            &crdt::decode_version(&batch.end_version)?,
                        ),
                        ..receipt(batch, *duplicate)
                    })
                })
                .collect::<ItemResult<Vec<_>>>()?;
            Ok((
                ItemBodyImportResult {
                    state: state(&row)?,
                    receipts,
                },
                Some(Retained {
                    row,
                    doc,
                    digest: journal.digest,
                }),
            ))
        }
        .await;
        self.finish_body(key, tx, result).await
    }
    pub async fn item_body_rebuild(&self, key: &ItemBodyKey) -> ItemResult<ItemBodySnapshot> {
        validate_key(key)?;
        self.body_cache_guard().invalidate(key);
        let tx = persistence::begin(self).await?;
        let result = async {
            let Some(mut row) = lock_body(&tx, key, false).await? else {
                return Ok((missing(key), None));
            };
            let journal = Journal::load(&tx, &row).await?;
            let doc = self.body_candidate(&tx, &row, &journal, true).await?;
            // Rebuild verifies every raw end vector and reconstructs capacity accounting.
            row.operations = 0;
            let mut peers = std::collections::BTreeMap::<u64, u32>::new();
            for batch in &journal.rows {
                let (end, operations) = metadata(&batch.raw)?;
                if crdt::encode_version(&end)? != batch.end_version {
                    return Err(ItemError::Schema);
                }
                row.operations += operations as i64;
                for v in end {
                    peers
                        .entry(v.peer_id)
                        .and_modify(|n| *n = Ord::max(*n, v.counter))
                        .or_insert(v.counter);
                }
            }
            row.peers = crdt::encode_version(
                &peers
                    .into_iter()
                    .map(|(peer_id, counter)| ItemPeerVersion { peer_id, counter })
                    .collect::<Vec<_>>(),
            )?;
            let journal = finalize(&tx, &mut row, &doc, true).await?;
            Ok((
                snapshot(&row)?,
                Some(Retained {
                    row,
                    doc,
                    digest: journal.digest,
                }),
            ))
        }
        .await;
        self.finish_body(key, tx, result).await
    }
}
