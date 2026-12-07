//! Independent Item bodies. SQL is authoritative for durability and selection;
//! exclusively owned Loro candidates never escape a failed transaction.
pub(super) mod discovery;
#[cfg(test)]
mod discovery_tests;
mod queries;
mod runtime;
#[cfg(test)]
mod tests;
mod text;
#[cfg(test)]
mod text_tests;
mod tree;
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

enum BodyCommand<'a> {
    Text(&'a str),
    Structured(&'a [ItemBodyMutation]),
}
impl BodyCommand<'_> {
    fn validate(&self) -> ItemResult<()> {
        match self {
            Self::Text(text) => crdt::validate_text(text, MAX_ITEM_BODY_BYTES),
            Self::Structured(mutations) => ItemBodyMutation::validate_batch(mutations),
        }
    }
    fn digest(
        &self,
        key: &ItemBodyKey,
        command: &str,
        expected: Option<&[u8]>,
    ) -> ItemResult<Vec<u8>> {
        Ok(match self {
            Self::Text(text) => command_digest(key, command, expected, text),
            Self::Structured(mutations) => hash_fields(
                key,
                "weft.item.body.structured-command.v2",
                &[
                    command.as_bytes(),
                    &[u8::from(expected.is_some())],
                    expected.unwrap_or_default(),
                    &serde_json::to_vec(mutations).map_err(|_| ItemError::InvalidMutation)?,
                ],
            ),
        })
    }
    fn apply(&self, doc: &LoroDoc, key: &ItemBodyKey) -> ItemResult<()> {
        use loro::{Container, ValueOrContainer};
        let root = doc.get_map(root_name(key)?);
        match self {
            Self::Text(text) => {
                let Some(ValueOrContainer::Container(Container::Text(body))) = root.get("text")
                else {
                    return Err(ItemError::InvalidMutation);
                };
                self::text::update(&body, text)?;
            }
            Self::Structured(mutations) => {
                let Some(ValueOrContainer::Container(Container::Map(body))) = root.get("data")
                else {
                    return Err(ItemError::InvalidMutation);
                };
                tree::apply(&body, mutations)?;
            }
        }
        Ok(())
    }
}

/// Split large local changes at Loro operation boundaries. Each persisted piece is
/// an independently importable Updates blob; a command receipt belongs to its last
/// piece. A separate replay validates every published frontier against the same
/// projection limits as a remote import. All pieces, the final projection and that
/// receipt commit in one SQL transaction, or the whole command rolls back.
async fn append_command(
    tx: &DatabaseTransaction,
    row: &mut body_state::Model,
    doc: &LoroDoc,
    before: &loro::VersionVector,
    journal: &Journal,
    command_id: &str,
    digest: &[u8],
) -> ItemResult<body_update::Model> {
    let raw = doc
        .export(ExportMode::updates(before))
        .map_err(|_| ItemError::Crdt)?;
    if raw.len() <= MAX_ITEM_BODY_BATCH_BYTES {
        return append(
            tx,
            row,
            &uuid::Uuid::now_v7().to_string(),
            &raw,
            Some((command_id, digest)),
        )
        .await;
    }
    let peer = doc.peer_id();
    let mut start = before.get(&peer).copied().unwrap_or(0);
    let end = doc
        .oplog_vv()
        .get(&peer)
        .copied()
        .ok_or(ItemError::Schema)?;
    if start >= end {
        return Err(ItemError::Schema);
    }
    drop(raw);
    // Only split commands need intermediate-state checks. Replaying the existing
    // journal preserves its pending dependencies too, exactly as a receiving store
    // would, without checking out or otherwise modifying the exclusive candidate.
    let validator = LoroDoc::new();
    let prior: Vec<_> = journal.rows.iter().map(|batch| batch.raw.clone()).collect();
    crdt::import(&validator, &prior, ItemError::Crdt)?;
    let key = key_of(row);
    loop {
        let mut through = end;
        let piece = loop {
            let bytes = doc
                .export(ExportMode::updates_in_range(vec![loro::IdSpan::new(
                    peer, start, through,
                )]))
                .map_err(|_| ItemError::Crdt)?;
            if bytes.len() <= MAX_ITEM_BODY_BATCH_BYTES {
                break bytes;
            }
            if through - start <= 1 {
                return Err(ItemError::Capacity);
            }
            through = start + (through - start) / 2;
        };
        crdt::import(&validator, std::slice::from_ref(&piece), ItemError::Crdt)?;
        projection(&validator, &key)?;
        let last = through == end;
        let batch = append(
            tx,
            row,
            &uuid::Uuid::now_v7().to_string(),
            &piece,
            last.then_some((command_id, digest)),
        )
        .await?;
        if last {
            return Ok(batch);
        }
        start = through;
    }
}

impl ItemBodyKey {
    pub fn validate(&self) -> ItemResult<()> {
        validate_key(self)
    }
}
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
fn body_row(key: &ItemBodyKey) -> sea_orm::Select<body_state::Entity> {
    use body_state::Column::*;
    // Mutations and snapshot reads need the projection and integrity accounting.
    // Discovery uses BodyHeader instead and never references these payload fields.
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
            Selected,
            Initialized,
            ChangePosition,
            RawBytes,
            Operations,
            Peers,
            ReceiptCount,
            CheckpointHash,
            CheckpointHead,
            Text,
            Structured,
        ])
        .expr_as(Expr::value(Vec::<u8>::new()), Checkpoint)
}
fn validate_row(row: &body_state::Model) -> ItemResult<()> {
    if row.schema_version != ITEM_BODY_SCHEMA_VERSION as i32
        || row.peer_id.parse::<u64>().is_err()
        || row.change_position < 0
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
    if row.initialized != (row.text.is_some() || row.structured.is_some())
        || row.text.is_some() && row.structured.is_some()
        || row
            .structured
            .as_ref()
            .is_some_and(|value| value.len() > MAX_ITEM_BODY_PROJECTION_BYTES)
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
        availability: if row.initialized {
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
        structured: row.structured.as_deref().map(tree::decode).transpose()?,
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
        structured: None,
    }
}
async fn lock_item(tx: &DatabaseTransaction, key: &ItemBodyKey) -> ItemResult<Option<item::Model>> {
    let Some(space_id) = physical_keys::find_space(tx, &key.space).await? else {
        return Ok(None);
    };
    let query = item::Entity::find()
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(&key.item_id)?));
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
        || !matches!(item.kind.as_str(), "text" | "structured")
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
    let query = body_row(key);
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
        initialized: Set(false),
        change_position: Set(0),
        text: Set(None),
        structured: Set(None),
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
    let query = body_row(key);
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
    let projected = projection(doc, &key)?;
    row.text = projected.text;
    row.structured = projected.structured;
    row.initialized = row.text.is_some() || row.structured.is_some();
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
    crate::notify_changed(tx).await.map_err(ItemError::from)?;
    Ok(journal)
}

/// Called only by local graph creation, after projecting its new Item row. It
/// deliberately drops the initial candidate so a many-document transaction does
/// not retain an unbounded collection of Loro docs before commit.
pub(super) async fn initialize(tx: &DatabaseTransaction, key: &ItemBodyKey) -> ItemResult<()> {
    let item = lock_item(tx, key).await?.ok_or(ItemError::Schema)?;
    let mut row = lock_body(tx, key, true).await?.ok_or(ItemError::Schema)?;
    if row.head != 0 || row.text.is_some() || row.structured.is_some() {
        return Err(ItemError::Conflict);
    }
    let doc = LoroDoc::new();
    doc.set_peer_id(row.peer_id.parse().map_err(|_| ItemError::Schema)?)
        .map_err(|_| ItemError::Crdt)?;
    let root = doc.get_map(root_name(key)?);
    match item.kind.as_str() {
        "text" => {
            root.insert_container("text", LoroText::new())
                .map_err(|_| ItemError::Crdt)?;
        }
        "structured" => {
            root.insert_container("data", loro::LoroMap::new())
                .map_err(|_| ItemError::Crdt)?;
        }
        _ => return Err(ItemError::Schema),
    }
    doc.commit();
    let raw = doc
        .export(ExportMode::all_updates())
        .map_err(|_| ItemError::Crdt)?;
    append(tx, &mut row, &uuid::Uuid::now_v7().to_string(), &raw, None).await?;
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
                // All Loro work and response encoding precede the publication lock.
                if retained.is_some()
                    && let Err(error) = discovery::publish(&tx, &key.space, &[&key.item_id]).await
                {
                    self.body_cache_guard().invalidate(key);
                    db!(tx.rollback())?;
                    return Err(error);
                }
                if let Err(error) = db!(tx.commit()) {
                    self.body_cache_guard().invalidate(key);
                    return Err(error.into());
                }
                if let Some(retained) = retained {
                    self.body_cache_guard().put(retained);
                }
                Ok(value)
            }
            Err(error) => {
                self.body_cache_guard().invalidate(key);
                db!(tx.rollback()).map_err(ItemError::from)?;
                Err(error)
            }
        }
    }
    pub async fn item_body_get(&self, key: &ItemBodyKey) -> ItemResult<ItemBodySnapshot> {
        validate_key(key)?;
        match db!(body_row(key).one(&self.connection))? {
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
        self.change_body(key, command_id, expected_version, BodyCommand::Text(text))
            .await
    }
    pub async fn item_body_mutate(
        &self,
        key: &ItemBodyKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemBodyMutation],
    ) -> ItemResult<ItemBodyMutationResult> {
        self.change_body(
            key,
            command_id,
            expected_version,
            BodyCommand::Structured(mutations),
        )
        .await
    }
    async fn change_body(
        &self,
        key: &ItemBodyKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        command: BodyCommand<'_>,
    ) -> ItemResult<ItemBodyMutationResult> {
        validate_key(key)?;
        if !crdt::valid_id(command_id) {
            return Err(ItemError::InvalidMutation);
        }
        command.validate()?;
        if expected_version.is_some_and(|v| v.len() > MAX_ITEM_BODY_PEERS) {
            return Err(ItemError::InvalidVersion);
        }
        let expected = expected_version.map(crdt::encode_version).transpose()?;
        let digest = command.digest(key, command_id, expected.as_deref())?;
        let tx = persistence::begin_transaction(self).await?;
        let result = async {
            let item = lock_item(&tx, key).await?;
            let row = lock_body(&tx, key, false).await?;
            if let Some(row) = &row
                && let Some(old) = db!(updates(key)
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
            editable_item(item.as_ref(), key)?;
            let mut row = row.ok_or(ItemError::BodyNotReady)?;
            if row.text.is_none() && row.structured.is_none() {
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
            command.apply(&doc, key)?;
            doc.commit();
            let batch =
                append_command(&tx, &mut row, &doc, &before, &journal, command_id, &digest).await?;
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
        let tx = persistence::begin_transaction(self).await?;
        let result = async {
            if selected {
                editable_item(lock_item(&tx, key).await?.as_ref(), key)?;
            }
            let Some(mut row) = lock_body(&tx, key, selected).await? else {
                return Ok((missing(key).state, None));
            };
            let was_selected = row.selected;
            if row.selected != selected {
                row.selected = selected;
                save(&tx, &row).await?;
                crate::notify_changed(&tx).await.map_err(ItemError::from)?;
            }
            let value = state(&row)?;
            if row.selected != was_selected {
                discovery::publish(&tx, &key.space, &[&key.item_id]).await?;
            }
            Ok((value, None))
        }
        .await;
        self.finish_body(key, tx, result).await
    }

    /// Atomically update local selection for up to `MAX_ITEM_PAGE` bodies in
    /// canonical `item_id` lock order, publishing one coalesced discovery batch.
    /// Rechecks graph liveness, body eligibility, and optional semantic types
    /// under the Item-space and item row locks inside the transaction so stale
    /// reconciliation scans never apply outdated selection decisions.
    pub async fn item_body_select_batch(
        &self,
        space: &ItemSpaceKey,
        item_ids: &[String],
        selection: &ItemBodyBatchSelection,
    ) -> ItemResult<u64> {
        crdt::validate_key(space)?;
        if item_ids.len() > MAX_ITEM_PAGE as usize {
            return Err(ItemError::Capacity);
        }
        let (selected, required_types, skip_ineligible, only_if_stale) = match selection {
            ItemBodyBatchSelection::Select {
                semantic_types,
                skip_ineligible,
            } => (
                true,
                queries::validate_semantic_types(semantic_types.as_deref())?,
                *skip_ineligible,
                false,
            ),
            ItemBodyBatchSelection::Unselect { only_if_stale } => {
                (false, None, false, *only_if_stale)
            }
        };
        let mut ordered = std::collections::BTreeSet::new();
        for item_id in item_ids {
            crdt::node_id(item_id)?;
            ordered.insert(item_id.clone());
        }
        if ordered.is_empty() {
            return Ok(0);
        }
        let tx = persistence::begin_transaction(self).await?;
        let mut changed: Vec<ItemBodyKey> = Vec::new();
        let result: ItemResult<u64> = async {
            let space_exists = persistence::lock_existing_space(&tx, space)
                .await?
                .is_some();
            for item_id in ordered {
                let key = ItemBodyKey {
                    space: space.clone(),
                    item_id,
                };
                if selected {
                    let item = if space_exists {
                        lock_item(&tx, &key).await?
                    } else {
                        None
                    };
                    if let Err(error) = editable_item(item.as_ref(), &key) {
                        if skip_ineligible {
                            continue;
                        }
                        return Err(error);
                    }
                    if let Some(required) = required_types.as_deref() {
                        let live_types = super::queries::projected_types(
                            &item.as_ref().ok_or(ItemError::Schema)?.types,
                        )?;
                        let matches_type = live_types
                            .iter()
                            .any(|ty| required.binary_search(ty).is_ok());
                        if !matches_type {
                            if skip_ineligible {
                                continue;
                            }
                            return Err(ItemError::InvalidMutation);
                        }
                    }
                } else if only_if_stale {
                    let item = if space_exists {
                        lock_item(&tx, &key).await?
                    } else {
                        None
                    };
                    if editable_item(item.as_ref(), &key).is_ok() {
                        // Item is currently alive and carries a replicated body; do not unselect.
                        continue;
                    }
                }
                let Some(mut row) = lock_body(&tx, &key, selected).await? else {
                    continue;
                };
                if row.selected != selected {
                    row.selected = selected;
                    save(&tx, &row).await?;
                    changed.push(key);
                }
            }
            if !changed.is_empty() {
                crate::notify_changed(&tx).await.map_err(ItemError::from)?;
                let refs: Vec<&str> = changed.iter().map(|k| k.item_id.as_str()).collect();
                discovery::publish(&tx, space, &refs).await?;
            }
            Ok(changed.len() as u64)
        }
        .await;
        match result {
            Ok(count) => {
                if let Err(error) = db!(tx.commit()) {
                    let mut cache = self.body_cache_guard();
                    for key in &changed {
                        cache.invalidate(key);
                    }
                    return Err(error.into());
                }
                Ok(count)
            }
            Err(error) => {
                {
                    let mut cache = self.body_cache_guard();
                    for key in &changed {
                        cache.invalidate(key);
                    }
                }
                db!(tx.rollback()).map_err(ItemError::from)?;
                Err(error)
            }
        }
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
            if entry.bytes.len() > MAX_ITEM_BODY_BATCH_BYTES || total > MAX_ITEM_BODY_PAGE_BYTES {
                return Err(ItemError::Capacity);
            }
        }
        for entry in entries {
            metadata(&entry.bytes)?;
        }
        let tx = persistence::begin_transaction(self).await?;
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
                    incoming.push(entry.bytes.clone());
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
            crdt::import(&doc, &incoming, ItemError::InvalidBatch)?;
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
        let tx = persistence::begin_transaction(self).await?;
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
