use super::{
    apply_timing::{Phase, Timer, timed},
    cache::Candidates,
    crdt,
    entities::{edge, operation, space},
    persistence::{self, Allocation, Committed},
    projection, transport, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    sea_query::{Alias, Expr, Query},
};
use std::collections::{BTreeMap, BTreeSet};

struct Creation<'a> {
    temp_id: &'a str,
    kind: ItemContentKind,
    types: Vec<String>,
    title: &'a str,
    properties: &'a ItemProperties,
    properties_valid: ItemResult<()>,
    file: Option<&'a ItemFile>,
    // Surface validation errors in the admission order of the original mutations.
    registration: ItemResult<Option<String>>,
    id: uuid::Uuid,
}

struct Linking<'a> {
    temp_id: &'a str,
    parent: String,
    child: String,
    relation: String,
    types: Vec<String>,
    name: String,
    properties: &'a ItemProperties,
    properties_valid: ItemResult<()>,
    id: uuid::Uuid,
    position: Vec<u8>,
}

fn estimate_json_bytes(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Null | serde_json::Value::Bool(_) => 16,
        serde_json::Value::Number(_) => 24,
        serde_json::Value::String(text) => 64usize.saturating_add(text.len().saturating_mul(2)),
        serde_json::Value::Array(items) => items.iter().fold(128usize, |acc, item| {
            acc.saturating_add(estimate_json_bytes(item))
        }),
        serde_json::Value::Object(entries) => entries.iter().fold(128usize, |acc, (k, v)| {
            acc.saturating_add(48)
                .saturating_add(k.len().saturating_mul(2))
                .saturating_add(estimate_json_bytes(v))
        }),
    }
}

fn estimate_atomic_json_bytes(value: &serde_json::Value) -> usize {
    match value {
        serde_json::Value::Null | serde_json::Value::Bool(_) => 4,
        serde_json::Value::Number(_) => 10,
        serde_json::Value::String(text) => 6usize.saturating_add(text.len()),
        serde_json::Value::Array(items) => items.iter().fold(8usize, |acc, item| {
            acc.saturating_add(estimate_atomic_json_bytes(item))
        }),
        serde_json::Value::Object(entries) => entries.iter().fold(8usize, |acc, (k, v)| {
            acc.saturating_add(6)
                .saturating_add(k.len())
                .saturating_add(estimate_atomic_json_bytes(v))
        }),
    }
}

fn estimate_properties_bytes(
    properties: &ItemProperties,
    atomic_keys: Option<&BTreeSet<String>>,
) -> usize {
    properties.iter().fold(0usize, |acc, (key, value)| {
        if atomic_keys.is_some_and(|keys| keys.contains(key)) {
            acc.saturating_add(16)
                .saturating_add(key.len())
                .saturating_add(estimate_atomic_json_bytes(value))
        } else {
            acc.saturating_add(48)
                .saturating_add(key.len().saturating_mul(2))
                .saturating_add(estimate_json_bytes(value))
        }
    })
}

fn estimate_creation_bytes(record: &Creation<'_>, atomic_keys: Option<&BTreeSet<String>>) -> usize {
    let types_bytes = record.types.iter().fold(0usize, |acc, item_type| {
        acc.saturating_add(16).saturating_add(item_type.len())
    });
    let file_bytes = record.file.map_or(0usize, |file| {
        64usize
            .saturating_add(file.hash.len())
            .saturating_add(file.media_type.len())
    });
    256usize
        .saturating_add(record.title.len())
        .saturating_add(types_bytes)
        .saturating_add(estimate_properties_bytes(record.properties, atomic_keys))
        .saturating_add(file_bytes)
}

fn estimate_linking_bytes(record: &Linking<'_>, atomic_keys: Option<&BTreeSet<String>>) -> usize {
    let types_bytes = record.types.iter().fold(0usize, |acc, edge_type| {
        acc.saturating_add(16).saturating_add(edge_type.len())
    });
    256usize
        .saturating_add(record.relation.len())
        .saturating_add(record.name.len())
        .saturating_add(record.position.len())
        .saturating_add(types_bytes)
        .saturating_add(estimate_properties_bytes(record.properties, atomic_keys))
}

fn entry_bucket(key: &ItemSpaceKey, parent: &str) -> u8 {
    let mut hash = blake3::Hasher::new_derive_key("weft.item.entry-bucket.v4");
    for field in [&key.app_id[..], &key.workspace_id, parent] {
        hash.update(&(field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    hash.finalize().as_bytes()[0] % 32
}

fn resolve<'a>(r: &'a ItemRef, created: &'a BTreeMap<String, String>) -> ItemResult<&'a str> {
    match r {
        ItemRef::Id(id) => {
            crdt::node_id(id)?;
            Ok(id)
        }
        ItemRef::Temp(id) => created
            .get(id)
            .map(String::as_str)
            .ok_or(ItemError::InvalidMutation),
    }
}
async fn flush(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidates: &mut Candidates,
    next: i64,
    ctx: &mut projection::ProjectionContext,
) -> ItemResult<()> {
    // Canonical items first: a cross-shard Entry may point to an Item from this same batch.
    projection::project_candidates(tx, key, row, candidates, next, ctx).await
}

fn is_item_edit(mutation: &ItemMutation) -> bool {
    matches!(
        mutation,
        ItemMutation::SetTitle { .. }
            | ItemMutation::SetProperty { .. }
            | ItemMutation::EditProperties { .. }
            | ItemMutation::AddType { .. }
            | ItemMutation::RemoveType { .. }
            | ItemMutation::SetFile { .. }
            | ItemMutation::Delete { .. }
            | ItemMutation::Restore { .. }
            | ItemMutation::SetManagedItemHidden { .. }
    )
}

fn reject_managed(mutations: &[ItemMutation]) -> ItemResult<()> {
    if mutations.iter().any(|mutation| {
        matches!(
            mutation,
            ItemMutation::SetManagedItemHidden { .. } | ItemMutation::SetManagedEdgeHidden { .. }
        )
    }) {
        return Err(ItemError::InvalidMutation);
    }
    Ok(())
}

// SchemaSet declarations create only new definitions and atomically install
// their values. Never detach an edit of an existing Item from its causal base.
fn schema_declaration(pair: &[ItemMutation]) -> bool {
    let [
        ItemMutation::Create {
            temp_id,
            kind: ItemContentKind::Metadata,
            types,
            title,
            properties,
            file: None,
        },
        ItemMutation::EditProperties {
            item: ItemRef::Temp(target),
            mutations,
        },
    ] = pair
    else {
        return false;
    };
    let [
        ItemPropertyMutation::MapSet {
            path,
            key,
            value: ItemPropertyValue::Atomic(value),
        },
    ] = mutations.as_slice()
    else {
        return false;
    };
    let [ty] = types.as_slice() else { return false };
    matches!(
        ty.as_str(),
        TYPE_SCHEMA_TYPE | PROPERTY_SCHEMA_TYPE | RELATION_SCHEMA_TYPE
    ) && target == temp_id
        && path.is_empty()
        && key == SCHEMA_DEFINITION_PROPERTY
        && properties.len() == 1
        && properties.get(key) == Some(value)
        && value.get("name").and_then(serde_json::Value::as_str) == Some(title.as_str())
}

fn schema_uuid(digest: &[u8], role: &[u8], name: &str) -> uuid::Uuid {
    let mut hash = blake3::Hasher::new_derive_key("weft.items.schema.v1");
    hash.update(digest).update(role).update(name.as_bytes());
    let mut bytes = [0; 16];
    hash.finalize_xof().fill(&mut bytes);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

fn schema_peer(digest: &[u8]) -> u64 {
    // Loro reserves u64::MAX. Keep the high bit set and exclude that sentinel.
    let prefix = u64::from_be_bytes(digest[..8].try_into().expect("fixed digest prefix"));
    SCHEMA_WRITER_BIT | (prefix % (SCHEMA_WRITER_BIT - 1))
}

impl ItemManifest {
    /// Only a deterministic, self-contained installation can claim a declaration prefix.
    pub fn validate_writer(&self) -> ItemResult<()> {
        let peer = self.writer.peer_id;
        if !valid_space_version(&self.base_version)
            || self.writer.counter > i32::MAX as u32
            || crdt::prefix(&self.base_version, peer) + 1 != self.writer.counter
        {
            return Err(ItemError::InvalidVersion);
        }
        if peer < SCHEMA_WRITER_BIT {
            return Ok(());
        }
        if !self.base_version.is_empty()
            || !self.dependencies.is_empty()
            || !self.command_outcome.is_empty()
            || self.created_items.is_empty()
            || !self.created_edges.is_empty()
            || self.command_digest.len() != 32
        {
            return Err(ItemError::InvalidBatch);
        }
        let digest = &self.command_digest;
        if schema_peer(digest) != peer
            || schema_uuid(digest, b"batch", "").to_string() != self.batch_id
            || self
                .created_items
                .iter()
                .any(|(temp, id)| schema_uuid(digest, b"item", temp).to_string() != *id)
        {
            return Err(ItemError::Conflict);
        }
        let shards: BTreeSet<_> = self
            .created_items
            .keys()
            .map(|temp| schema_uuid(digest, b"shard", temp).to_string())
            .collect();
        if self.parts.iter().any(|part| {
            part.kind != ItemShardKind::Items
                || part.allocation_owner != peer
                || !shards.contains(&part.doc_id)
        }) {
            return Err(ItemError::InvalidBatch);
        }
        Ok(())
    }
}

struct MutationPlan<'a> {
    key: &'a ItemSpaceKey,
    command_id: &'a str,
    expected_version: Option<&'a [ItemPeerVersion]>,
    mutations: &'a [ItemMutation],
}

struct AdmittedPlan<'a> {
    atomic_keys: Option<&'a BTreeSet<String>>,
    records: &'a [ItemMutation],
    expected: Option<Vec<u8>>,
}

impl AdmittedPlan<'_> {
    fn is_schema(&self) -> bool {
        self.expected.is_none()
            && self.atomic_keys.is_none()
            && !self.records.is_empty()
            && self.records.chunks(2).all(schema_declaration)
    }
}

impl ApplyItems {
    /// Predict IDs only for a standalone schema declaration. Installation still
    /// checks the current space for conflicts and schema violations.
    pub fn schema_items(&self) -> ItemResult<BTreeMap<String, String>> {
        crdt::validate_key(&self.space)?;
        if !crdt::valid_id(&self.command_id) {
            return Err(ItemError::InvalidMutation);
        }
        let plan = MutationPlan {
            key: &self.space,
            command_id: &self.command_id,
            expected_version: self.expected_version.as_deref(),
            mutations: &self.mutations,
        };
        let (admitted, digest) = plan.admit()?;
        if !admitted.is_schema() {
            return Err(ItemError::InvalidMutation);
        }
        let mut items = BTreeMap::new();
        for mutation in admitted.records.iter().step_by(2) {
            let ItemMutation::Create {
                temp_id,
                kind,
                types,
                title,
                properties,
                ..
            } = mutation
            else {
                return Err(ItemError::InvalidMutation);
            };
            if !crdt::valid_id(temp_id) || items.contains_key(temp_id) {
                return Err(ItemError::InvalidMutation);
            }
            crdt::validate_text(title, MAX_ITEM_TITLE_BYTES)?;
            crdt::validate_properties(properties)?;
            graph_schema::validate_declaration(*kind, types, properties)?;
            items.insert(
                temp_id.clone(),
                schema_uuid(&digest, b"item", temp_id).to_string(),
            );
        }
        Ok(items)
    }
}

impl<'a> MutationPlan<'a> {
    fn admit(&self) -> ItemResult<(AdmittedPlan<'a>, Vec<u8>)> {
        let Self {
            key,
            command_id,
            expected_version,
            mutations,
        } = *self;
        let (atomic_keys, records) = match mutations.split_first() {
            Some((ItemMutation::InitialAtomicProperties { keys }, records)) => {
                if records.is_empty()
                    || keys.is_empty()
                    || keys.iter().any(|key| !crdt::valid_id(key))
                {
                    return Err(ItemError::InvalidMutation);
                }
                (Some(keys), records)
            }
            _ => (None, mutations),
        };
        if records.len() > MAX_ITEM_MUTATIONS {
            return Err(ItemError::Capacity);
        }
        let expected = expected_version
            .map(crdt::encode_space_version)
            .transpose()?;
        // All submitted plans retain the ordinary serialized command budget.
        let plan_digest = transport::bounded_json_blake3(
            &(key, command_id, expected_version, mutations),
            MAX_ITEM_COMMAND_BYTES,
            "weft.items.command.v2",
        )?;
        Ok((
            AdmittedPlan {
                atomic_keys,
                records,
                expected,
            },
            plan_digest,
        ))
    }
}

impl Store {
    /// Record a local command outcome without emitting graph mutations. The caller
    /// owns the transaction and rolls it back on error, including intent conflicts.
    pub async fn record_item_intent_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        command_id: &str,
        intent: &ItemCommandIntent,
        outcome: &[u8],
    ) -> ItemResult<ItemIntentResult> {
        let plan = MutationPlan {
            key,
            command_id,
            expected_version: None,
            mutations: &[],
        };
        let (receipt, _) = self
            .apply_mutation_plan(tx, plan, Some((intent, outcome)), false)
            .await?;
        Ok(receipt)
    }

    pub async fn item_apply_intent(
        &self,
        request: &ApplyItemIntent,
    ) -> ItemResult<ItemIntentResult> {
        let _timer = Timer::start(Phase::Apply);
        let command = &request.command;
        reject_managed(&command.mutations)?;
        let plan = MutationPlan {
            key: &command.space,
            command_id: &command.command_id,
            expected_version: command.expected_version.as_deref(),
            mutations: &command.mutations,
        };
        let tx = timed!(TransactionBegin, persistence::begin(self).await)?;
        let result = Box::pin(self.apply_mutation_plan(
            &tx,
            plan,
            Some((&request.intent, &request.outcome)),
            true,
        ))
        .await;
        self.finish_items(&command.space, tx, result, false).await
    }

    pub async fn item_mutate(
        &self,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
    ) -> ItemResult<ItemMutationResult> {
        let _timer = Timer::start(Phase::Apply);
        reject_managed(mutations)?;
        let tx = timed!(TransactionBegin, persistence::begin(self).await)?;
        let result =
            Box::pin(self.mutate_items(&tx, key, command_id, expected_version, mutations, true))
                .await;
        self.finish_items(key, tx, result, false).await
    }
    /// The caller owns COMMIT/ROLLBACK and must roll back the entire transaction on
    /// any error. Acquire lock_file_lifecycle on the fresh outer transaction before
    /// external fencing rows, then call this method. This method does not reacquire
    /// the lifecycle fence after domain locks. Candidates, including
    /// cold SQL loads, are never published to the cache by this entry point.
    /// The caller must enforce domain authority for managed visibility tags.
    pub async fn item_mutate_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
    ) -> ItemResult<ItemMutationResult> {
        let _timer = Timer::start(Phase::ApplyInTransaction);
        let (result, committed) =
            Box::pin(self.mutate_items(tx, key, command_id, expected_version, mutations, false))
                .await?;
        self.record_pending_tx_dirty(key, &committed);
        Ok(result)
    }
    pub(crate) async fn mutate_items(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
        keep_committed: bool,
    ) -> ItemResult<(ItemMutationResult, Vec<Committed>)> {
        let plan = MutationPlan {
            key,
            command_id,
            expected_version,
            mutations,
        };
        let (result, committed) = self
            .apply_mutation_plan(tx, plan, None, keep_committed)
            .await?;
        Ok((result.mutation, committed))
    }

    async fn apply_mutation_plan(
        &self,
        tx: &DatabaseTransaction,
        plan: MutationPlan<'_>,
        intent: Option<(&ItemCommandIntent, &[u8])>,
        keep_committed: bool,
    ) -> ItemResult<(ItemIntentResult, Vec<Committed>)> {
        let key = plan.key;
        let command_id = plan.command_id;
        crdt::validate_key(key)?;
        if !crdt::valid_id(command_id) || (intent.is_none() && plan.mutations.is_empty()) {
            return Err(ItemError::InvalidMutation);
        }
        // Ordinary Apply binds the complete admitted plan. An intent replay only
        // needs its stable identity, even if the caller has since replanned.
        let (admitted, digest, outcome) = match intent {
            Some((identity, outcome)) => {
                if outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES {
                    return Err(ItemError::Capacity);
                }
                (None, identity.digest(key, command_id)?, outcome)
            }
            None => {
                let (admitted, digest) = plan.admit()?;
                (Some(admitted), digest, &[][..])
            }
        };
        let mut row = persistence::lock_space(tx, key).await?;
        if let Some(old) = command::find(tx, key, command_id).await? {
            let result =
                command::replay(persistence::state(&row)?, &old, &digest, intent.is_some())?;
            return Ok((result, vec![]));
        }
        let admitted = match admitted {
            Some(admitted) => admitted,
            None => plan.admit()?.0,
        };
        if admitted
            .expected
            .as_ref()
            .is_some_and(|v| v != &row.applied_version)
        {
            return Err(ItemError::StaleVersion);
        }
        // Every intermediate flush belongs to this one applied operation.
        let next = row.change_head.checked_add(1).ok_or(ItemError::Capacity)?;
        // Each independent schema installation is a one-operation writer on
        // its own shards. Nothing in its manifest may depend on local history.
        let schema = intent.is_none() && admitted.is_schema();
        let atomic_keys = admitted.atomic_keys;
        let mutations = admitted.records;
        let (base_version, peer, batch_uuid) = if schema {
            let batch = schema_uuid(&digest, b"batch", "");
            (vec![], schema_peer(&digest), batch)
        } else {
            (
                crdt::decode_space_version(&row.applied_version)?,
                row.peer_id.parse().map_err(|_| ItemError::Schema)?,
                uuid::Uuid::now_v7(),
            )
        };
        let batch_id = batch_uuid.to_string();
        let mut candidates = Candidates::new();
        let mut created_items = BTreeMap::new();
        let mut created_edges = BTreeMap::new();
        let mut proj_ctx = projection::ProjectionContext::new();
        {
            let mut prefetch = Vec::new();
            let mut prefetch_meta = Vec::new();
            for mutation in mutations {
                match mutation {
                    ItemMutation::Link { parent, child, .. } => {
                        if let ItemRef::Id(id) = parent
                            && let Ok(uuid) = crdt::node_id(id)
                        {
                            prefetch.push(uuid);
                        }
                        if let ItemRef::Id(id) = child
                            && let Ok(uuid) = crdt::node_id(id)
                        {
                            prefetch.push(uuid);
                        }
                    }
                    ItemMutation::MoveEdge { parent, .. } => {
                        if let ItemRef::Id(id) = parent
                            && let Ok(uuid) = crdt::node_id(id)
                        {
                            prefetch.push(uuid);
                        }
                    }
                    ItemMutation::SetTitle { item: r, .. }
                    | ItemMutation::SetProperty { item: r, .. }
                    | ItemMutation::EditProperties { item: r, .. }
                    | ItemMutation::AddType { item: r, .. }
                    | ItemMutation::RemoveType { item: r, .. }
                    | ItemMutation::SetFile { item: r, .. }
                    | ItemMutation::Delete { item: r }
                    | ItemMutation::Restore { item: r }
                    | ItemMutation::SetManagedItemHidden { item: r, .. } => {
                        if let ItemRef::Id(id) = r
                            && let Ok(uuid) = crdt::node_id(id)
                        {
                            prefetch_meta.push(uuid);
                        }
                    }
                    _ => {}
                }
            }
            proj_ctx
                .prefetch_local_endpoints(tx, key, &prefetch)
                .await?;
            proj_ctx
                .prefetch_local_item_meta(tx, key, &prefetch_meta)
                .await?;
        }
        let mut append = super::ordering::AppendPositions::new();
        let mut skip = 0;
        for (index, mutation) in mutations.iter().enumerate() {
            if skip > 0 {
                skip -= 1;
                continue;
            }
            if !matches!(
                mutation,
                ItemMutation::Link {
                    order: ItemOrderTarget::End,
                    ..
                }
            ) {
                append.clear();
            }
            match mutation {
                ItemMutation::InitialAtomicProperties { .. } => {
                    return Err(ItemError::InvalidMutation);
                }
                ItemMutation::Create { .. } => {
                    let mut names = BTreeSet::new();
                    let mut records = Vec::new();
                    for value in &mutations[index..] {
                        let ItemMutation::Create {
                            temp_id,
                            kind,
                            types,
                            title,
                            properties,
                            file,
                        } = value
                        else {
                            break;
                        };
                        if !crdt::valid_id(temp_id)
                            || created_items.contains_key(temp_id)
                            || !names.insert(temp_id)
                            || (*kind == ItemContentKind::File) != file.is_some()
                        {
                            return Err(ItemError::InvalidMutation);
                        }
                        crdt::validate_text(title, MAX_ITEM_TITLE_BYTES)?;
                        let types = crdt::normalize_types(types)?;
                        records.push(Creation {
                            temp_id,
                            kind: *kind,
                            registration: graph_schema::registration(*kind, &types, properties),
                            types,
                            title,
                            properties,
                            properties_valid: crdt::validate_properties(properties),
                            file: file.as_ref(),
                            id: if schema {
                                schema_uuid(&digest, b"item", temp_id)
                            } else {
                                uuid::Uuid::now_v7()
                            },
                        });
                    }
                    // Admission can split a run across shards. Allocate each public ID and
                    // validate each property tree once, keeping projection at the original
                    // prefix boundaries so subsequent allocations see the projected record counts.
                    let estimates: Vec<usize> = records
                        .iter()
                        .map(|record| estimate_creation_bytes(record, atomic_keys))
                        .collect();
                    let last_file = records.iter().rposition(|record| record.file.is_some());
                    skip = records.len() - 1;
                    let mut pending = records.into_iter();
                    while !pending.as_slice().is_empty() {
                        let consumed = estimates.len() - pending.len();
                        let (doc_id, accepted) = self
                            .allocate_shard(
                                tx,
                                key,
                                peer,
                                &mut candidates,
                                if schema {
                                    Allocation::Schema(schema_uuid(
                                        &digest,
                                        b"shard",
                                        pending.as_slice()[0].temp_id,
                                    ))
                                } else if last_file.is_some_and(|index| index >= consumed) {
                                    Allocation::Files
                                } else {
                                    Allocation::Items
                                },
                                keep_committed,
                                (&estimates[consumed..], |root, count| {
                                    for record in &pending.as_slice()[..count] {
                                        let meta = crdt::create_entity(root, record.id)?;
                                        crdt::set_item_header(&meta, record.kind, batch_uuid)?;
                                        crdt::set_string(&meta, crdt::TITLE, record.title)?;
                                        crdt::write_types(&meta, &record.types)?;
                                        if let Some(raw) =
                                            record.registration.as_ref().map_err(Clone::clone)?
                                        {
                                            meta.insert(crdt::SCHEMA_REGISTRATION, raw.as_str())
                                                .map_err(crdt::loro_error)?;
                                        }
                                        record.properties_valid.as_ref().map_err(Clone::clone)?;
                                        super::properties::initialize_validated(
                                            &meta,
                                            record.properties,
                                            atomic_keys,
                                        )?;
                                        if let Some(file) = record.file {
                                            crdt::set_file(&meta, file)?;
                                        }
                                    }
                                    Ok(())
                                }),
                            )
                            .await?;
                        let candidate = candidates.get_mut(&doc_id).ok_or(ItemError::Schema)?;
                        for record in pending.by_ref().take(accepted) {
                            let id = record.id.to_string();
                            proj_ctx.note_local_item_alive(record.id, true);
                            created_items.insert(record.temp_id.to_owned(), id.clone());
                            let item = Item {
                                body_ref: record.kind.has_body().then(|| id.clone()),
                                summary: ItemSummary {
                                    id,
                                    kind: record.kind,
                                    types: record.types,
                                    title: record.title.to_owned(),
                                    file: record.file.cloned(),
                                    alive: true,
                                },
                                properties: record.properties.clone(),
                            };
                            candidate
                                .new_items
                                .insert(record.id, (item, batch_uuid, record.registration?));
                        }
                        if !pending.as_slice().is_empty() {
                            flush(tx, key, &mut row, &mut candidates, next, &mut proj_ctx).await?;
                        }
                    }
                }
                ItemMutation::Link {
                    temp_id,
                    parent,
                    child,
                    relation,
                    types,
                    name,
                    properties,
                    order,
                } => {
                    if !crdt::valid_id(temp_id) || created_edges.contains_key(temp_id) {
                        return Err(ItemError::InvalidMutation);
                    }
                    let parent = resolve(parent, &created_items)?.to_owned();
                    let child = resolve(child, &created_items)?.to_owned();
                    proj_ctx
                        .require_local_alive_endpoint(tx, key, &parent)
                        .await?;
                    proj_ctx
                        .require_local_alive_endpoint(tx, key, &child)
                        .await?;
                    let relation = crdt::identifier(relation)?;
                    let types = crdt::normalize_types(types)?;
                    let append_key = (parent.clone(), relation.clone());
                    let public_id = uuid::Uuid::now_v7();
                    let position = if matches!(order, ItemOrderTarget::End) {
                        if append.is_empty() {
                            let mut append_counts = BTreeMap::new();
                            // Count each ordering view once per consecutive End run.
                            // Invalid lookahead remains for its original command to reject.
                            for value in &mutations[index..] {
                                let ItemMutation::Link {
                                    parent,
                                    relation,
                                    order: ItemOrderTarget::End,
                                    ..
                                } = value
                                else {
                                    break;
                                };
                                if let (Ok(parent), Ok(relation)) =
                                    (resolve(parent, &created_items), crdt::identifier(relation))
                                {
                                    *append_counts
                                        .entry((parent.to_owned(), relation))
                                        .or_default() += 1;
                                }
                            }
                            append =
                                super::ordering::append_positions(tx, key, &append_counts).await?;
                        }
                        append
                            .get(&append_key)
                            .ok_or(ItemError::Schema)?
                            .as_ref()
                            .map_err(Clone::clone)?
                            .front()
                            .cloned()
                            .ok_or(ItemError::Schema)?
                    } else {
                        self.order_position(
                            tx,
                            &row,
                            &mut candidates,
                            &parent,
                            &relation,
                            &public_id.to_string(),
                            order,
                        )
                        .await?
                    };
                    let first_properties_valid = crdt::validate_properties(properties);
                    let mut records = vec![Linking {
                        temp_id,
                        parent: parent.clone(),
                        child,
                        relation: relation.clone(),
                        types,
                        name: crdt::edge_name(&relation, name)?,
                        properties,
                        properties_valid: first_properties_valid.clone(),
                        id: public_id,
                        position,
                    }];
                    // Independent End links can share an encoding trial across
                    // parents, relations and types, in their original command order.
                    // Keep each view's positions until an encoded prefix is accepted.
                    // Stop before any invalid lookahead so its error is returned
                    // at its original mutation, after admitting and projecting earlier
                    // records: a prefix's Capacity error must still take precedence.
                    if matches!(order, ItemOrderTarget::End) && first_properties_valid.is_ok() {
                        let mut names = BTreeSet::from([temp_id]);
                        let mut used = BTreeMap::from([(append_key, 1usize)]);
                        for value in &mutations[index + 1..] {
                            let ItemMutation::Link {
                                temp_id,
                                parent: next_parent,
                                child,
                                relation: next_relation,
                                types: next_types,
                                name,
                                properties,
                                order: ItemOrderTarget::End,
                            } = value
                            else {
                                break;
                            };
                            if !crdt::valid_id(temp_id)
                                || created_edges.contains_key(temp_id)
                                || !names.insert(temp_id)
                            {
                                break;
                            }
                            let Ok(next_parent) = resolve(next_parent, &created_items) else {
                                break;
                            };
                            let Ok(next_relation) = crdt::identifier(next_relation) else {
                                break;
                            };
                            let Ok(next_types) = crdt::normalize_types(next_types) else {
                                break;
                            };
                            let Ok(child) = resolve(child, &created_items) else {
                                break;
                            };
                            // End links cannot change any endpoint's liveness.
                            if next_parent != parent {
                                match proj_ctx
                                    .require_local_alive_endpoint(tx, key, next_parent)
                                    .await
                                {
                                    Ok(()) => {}
                                    Err(ItemError::NotFound) => break,
                                    Err(error) => return Err(error),
                                }
                            }
                            match proj_ctx.require_local_alive_endpoint(tx, key, child).await {
                                Ok(()) => {}
                                Err(ItemError::NotFound) => break,
                                Err(error) => return Err(error),
                            };
                            let Ok(name) = crdt::edge_name(&next_relation, name) else {
                                break;
                            };
                            if crdt::validate_properties(properties).is_err() {
                                break;
                            }
                            let next_key = (next_parent.to_owned(), next_relation.clone());
                            let Ok(positions) = append.get(&next_key).ok_or(ItemError::Schema)?
                            else {
                                break;
                            };
                            let used = used.entry(next_key).or_default();
                            let position =
                                positions.get(*used).cloned().ok_or(ItemError::Schema)?;
                            *used += 1;
                            records.push(Linking {
                                temp_id,
                                parent: next_parent.to_owned(),
                                child: child.to_owned(),
                                relation: next_relation,
                                types: next_types,
                                name,
                                properties,
                                properties_valid: Ok(()),
                                id: uuid::Uuid::now_v7(),
                                position,
                            });
                        }
                    }
                    // Order repair may have changed an existing candidate. Drain
                    // its projection before the append's isolated encoding trial.
                    flush(tx, key, &mut row, &mut candidates, next, &mut proj_ctx).await?;
                    skip = records.len() - 1;
                    let mut buckets = BTreeMap::<u8, Vec<Linking<'_>>>::new();
                    for record in records {
                        if matches!(order, ItemOrderTarget::End) {
                            append
                                .get_mut(&(record.parent.clone(), record.relation.clone()))
                                .ok_or(ItemError::Schema)?
                                .as_mut()
                                .map_err(|e| e.clone())?
                                .pop_front()
                                .ok_or(ItemError::Schema)?;
                        }
                        created_edges.insert(record.temp_id.to_owned(), record.id.to_string());
                        buckets
                            .entry(entry_bucket(key, &record.parent))
                            .or_default()
                            .push(record);
                    }
                    for (bucket, group) in buckets {
                        let mut pending = group.into_iter();
                        while pending.len() > 0 {
                            let estimates: Vec<usize> = pending
                                .as_slice()
                                .iter()
                                .map(|record| estimate_linking_bytes(record, atomic_keys))
                                .collect();
                            let (doc_id, accepted) = self
                                .allocate_shard(
                                    tx,
                                    key,
                                    peer,
                                    &mut candidates,
                                    Allocation::Entries(bucket),
                                    keep_committed,
                                    (&estimates, |root, count| {
                                        for record in &pending.as_slice()[..count] {
                                            let meta = crdt::create_entity(root, record.id)?;
                                            crdt::set_edge_header(
                                                &meta,
                                                crdt::node_id(&record.child)?,
                                                batch_uuid,
                                                &record.relation,
                                                &crdt::Placement {
                                                    parent_id: record.parent.clone(),
                                                    position: record.position.clone(),
                                                },
                                                &record.name,
                                            )?;
                                            crdt::write_types(&meta, &record.types)?;
                                            record
                                                .properties_valid
                                                .as_ref()
                                                .map_err(Clone::clone)?;
                                            super::properties::initialize_validated(
                                                &meta,
                                                record.properties,
                                                atomic_keys,
                                            )?;
                                        }
                                        Ok(())
                                    }),
                                )
                                .await?;
                            let candidate = candidates.get_mut(&doc_id).ok_or(ItemError::Schema)?;
                            for record in pending.by_ref().take(accepted) {
                                candidate.new_edges.insert(
                                    record.id,
                                    crdt::EdgeProjection {
                                        child: crdt::node_id(&record.child)?,
                                        created_by: batch_uuid,
                                        relation: record.relation,
                                        placement: crdt::Placement {
                                            parent_id: record.parent,
                                            position: record.position,
                                        },
                                        name: record.name,
                                        types: record.types,
                                        properties: record.properties.clone(),
                                        alive: true,
                                    },
                                );
                            }
                            if pending.len() > 0 {
                                projection::project_one(
                                    tx,
                                    key,
                                    &mut row,
                                    candidate,
                                    next,
                                    &mut proj_ctx,
                                )
                                .await?;
                            }
                        }
                    }
                }
                ItemMutation::SetTitle { item: r, .. }
                | ItemMutation::SetProperty { item: r, .. }
                | ItemMutation::EditProperties { item: r, .. }
                | ItemMutation::AddType { item: r, .. }
                | ItemMutation::RemoveType { item: r, .. }
                | ItemMutation::SetFile { item: r, .. }
                | ItemMutation::Delete { item: r }
                | ItemMutation::Restore { item: r }
                | ItemMutation::SetManagedItemHidden { item: r, .. } => {
                    let target_id = resolve(r, &created_items)?.to_owned();
                    let (doc_id, kind) = proj_ctx
                        .require_local_item_meta(tx, key, &target_id)
                        .await?;
                    self.load_shard_with(tx, key, peer, &mut candidates, &doc_id, keep_committed)
                        .await?;
                    let meta = crdt::entity(
                        &candidates
                            .get_mut(&doc_id)
                            .ok_or(ItemError::Schema)?
                            .watched_root(),
                        crdt::node_id(&target_id)?,
                    )?;
                    match mutation {
                        ItemMutation::SetTitle { title, .. } => {
                            crdt::validate_text(title, MAX_ITEM_TITLE_BYTES)?;
                            crdt::set_string(&meta, crdt::TITLE, title)?;
                        }
                        ItemMutation::SetProperty { key, value, .. } => {
                            properties::set(&meta, key, value.as_ref())?;
                        }
                        ItemMutation::EditProperties { mutations, .. } => {
                            properties::edit(&meta, mutations)?
                        }
                        ItemMutation::AddType { type_id, .. } => {
                            crdt::edit_type(&meta, type_id, true)?
                        }
                        ItemMutation::RemoveType { type_id, .. } => {
                            crdt::edit_type(&meta, type_id, false)?
                        }
                        ItemMutation::SetFile { file, .. } => {
                            if kind != "file" {
                                return Err(ItemError::InvalidMutation);
                            }
                            crdt::set_file(&meta, file)?;
                        }
                        ItemMutation::Delete { .. } => {
                            crdt::delete(&meta)?;
                            if let Ok(uuid) = crdt::node_id(&target_id) {
                                proj_ctx.note_local_item_alive(uuid, false);
                            }
                        }
                        ItemMutation::Restore { .. } => {
                            crdt::restore(&meta)?;
                            if let Ok(uuid) = crdt::node_id(&target_id) {
                                proj_ctx.note_local_item_alive(uuid, crdt::alive(&meta)?);
                            }
                        }
                        ItemMutation::SetManagedItemHidden { tag, hidden, .. } => {
                            crdt::set_managed_hidden(&meta, tag, *hidden)?;
                            proj_ctx.note_local_item_alive(
                                crdt::node_id(&target_id)?,
                                crdt::alive(&meta)?,
                            );
                        }
                        _ => unreachable!(),
                    }
                }
                ItemMutation::SetEdgeName { edge_id, .. }
                | ItemMutation::EditEdgeProperties { edge_id, .. }
                | ItemMutation::AddEdgeType { edge_id, .. }
                | ItemMutation::RemoveEdgeType { edge_id, .. }
                | ItemMutation::MoveEdge { edge_id, .. }
                | ItemMutation::ReorderEdge { edge_id, .. }
                | ItemMutation::Unlink { edge_id }
                | ItemMutation::RestoreEdge { edge_id }
                | ItemMutation::SetManagedEdgeHidden { edge_id, .. } => {
                    crdt::edge_id(edge_id)?;
                    let old = timed!(
                        OwnerRead,
                        db!(edge::Entity::find()
                            .filter(
                                edge::Column::SpaceId.eq(physical_keys::find_space(tx, key)
                                    .await?
                                    .ok_or(ItemError::NotFound)?)
                            )
                            .filter(edge::Column::EdgeId.eq(physical_keys::uuid_bytes(edge_id)?))
                            .one(tx))
                    )?
                    .ok_or(ItemError::NotFound)?;
                    let relation = db!(tx.query_one(Query::select().expr_as(
                        physical_keys::name_value(Expr::val(old.relation_id)),
                        Alias::new("relation")
                    )))?
                    .ok_or(ItemError::Schema)?
                    .try_get::<String>("", "relation")?;
                    let parent_id = physical_keys::uuid_string(&old.parent_id)?;
                    let child_id = physical_keys::uuid_string(&old.child_id)?;
                    self.load_shard_with(
                        tx,
                        key,
                        peer,
                        &mut candidates,
                        &old.doc_id,
                        keep_committed,
                    )
                    .await?;
                    let meta = crdt::entity(
                        &candidates
                            .get_mut(&old.doc_id)
                            .ok_or(ItemError::Schema)?
                            .watched_root(),
                        crdt::edge_id(edge_id)?,
                    )?;
                    match mutation {
                        ItemMutation::SetEdgeName { name, .. } => {
                            crdt::rename(&meta, &crdt::edge_name(&relation, name)?)?;
                        }
                        ItemMutation::EditEdgeProperties { mutations, .. } => {
                            properties::edit(&meta, mutations)?;
                        }
                        ItemMutation::AddEdgeType { type_id, .. } => {
                            crdt::edit_type(&meta, type_id, true)?;
                        }
                        ItemMutation::RemoveEdgeType { type_id, .. } => {
                            crdt::edit_type(&meta, type_id, false)?;
                        }
                        ItemMutation::Unlink { .. } => {
                            crdt::delete(&meta)?;
                        }
                        ItemMutation::RestoreEdge { .. } => {
                            crdt::restore(&meta)?;
                        }
                        ItemMutation::SetManagedEdgeHidden { tag, hidden, .. } => {
                            crdt::set_managed_hidden(&meta, tag, *hidden)?;
                        }
                        ItemMutation::MoveEdge { parent, order, .. } => {
                            if !old.alive {
                                return Err(ItemError::NotFound);
                            }
                            let parent = resolve(parent, &created_items)?.to_owned();
                            proj_ctx
                                .require_local_alive_endpoint(tx, key, &parent)
                                .await?;
                            let position = self
                                .order_position(
                                    tx,
                                    &row,
                                    &mut candidates,
                                    &parent,
                                    &relation,
                                    edge_id,
                                    order,
                                )
                                .await?;
                            crdt::set_placement(
                                &meta,
                                &crdt::Placement {
                                    parent_id: parent,
                                    position,
                                },
                            )?;
                        }
                        ItemMutation::ReorderEdge { order, .. } => {
                            if !old.alive {
                                return Err(ItemError::NotFound);
                            }
                            proj_ctx
                                .require_local_alive_endpoint(tx, key, &parent_id)
                                .await?;
                            proj_ctx
                                .require_local_alive_endpoint(tx, key, &child_id)
                                .await?;
                            if matches!(
                                order,
                                ItemOrderTarget::Before { edge_id: anchor }
                                    | ItemOrderTarget::After { edge_id: anchor }
                                    if anchor == edge_id
                            ) {
                                // Visibility is still required, but self anchoring writes no CRDT operation.
                                continue;
                            }
                            let position = self
                                .order_position(
                                    tx,
                                    &row,
                                    &mut candidates,
                                    &parent_id,
                                    &relation,
                                    edge_id,
                                    order,
                                )
                                .await?;
                            crdt::set_placement(
                                &meta,
                                &crdt::Placement {
                                    parent_id,
                                    position,
                                },
                            )?;
                        }
                        _ => unreachable!(),
                    }
                }
            }
            let defer_flush =
                is_item_edit(mutation) && mutations.get(index + 1).is_some_and(is_item_edit);
            if !defer_flush {
                flush(tx, key, &mut row, &mut candidates, next, &mut proj_ctx).await?;
            }
        }
        timed!(
            SchemaReconcile,
            graph_schema::reconcile_with_context(
                tx,
                key,
                candidates.values().map(|c| &c.changes),
                true,
                next,
                Some(proj_ctx.reconcile_input()),
            )
            .await
        )?;
        candidates.retain(|_, candidate| candidate.doc.oplog_vv() != candidate.base);
        if candidates.is_empty() {
            // Persist command identity without inventing a replicated operation or writer prefix.
            let operation = operation::Model {
                app_id: key.app_id.clone(),
                workspace_id: key.workspace_id.clone(),
                batch_id,
                sequence: None,
                change_sequence: None,
                change_summary: None,
                writer: None,
                counter: None,
                command_id: Some(command_id.into()),
                command_digest: Some(digest),
                noop_outcome: (!outcome.is_empty()).then(|| outcome.to_vec()),
                manifest_bytes: 0,
                doc_ids: b"[]".to_vec(),
                durable: true,
                applied: true,
                manifest: None,
            };
            db!(
                operation::Entity::insert(operation.clone().into_active_model())
                    .exec_without_returning(tx)
            )?;
            return Ok((
                ItemIntentResult {
                    mutation: ItemMutationResult {
                        state: persistence::state(&row)?,
                        receipt: persistence::receipt(&operation, false),
                        created_items,
                        created_edges,
                    },
                    outcome: outcome.to_vec(),
                },
                vec![],
            ));
        }
        let counter = crdt::prefix(&base_version, peer)
            .checked_add(1)
            .filter(|v| *v <= i32::MAX as u32)
            .ok_or(ItemError::Capacity)?;
        let mut manifest = ItemManifest {
            schema_version: ITEM_ORGANIZATION_SCHEMA_VERSION,
            space: key.clone(),
            batch_id: batch_id.clone(),
            writer: ItemPeerVersion {
                peer_id: peer,
                counter,
            },
            base_version,
            dependencies: persistence::dependencies(&candidates),
            parts: vec![],
            command_id: command_id.into(),
            command_digest: digest,
            command_outcome: outcome.to_vec(),
            created_items,
            created_edges,
        };
        let mut fragments = Vec::new();
        let mut total = 0usize;
        for candidate in candidates.values() {
            let bytes = candidate.updates()?;
            total += bytes.len();
            if total > MAX_ITEM_ASSEMBLY_BYTES {
                return Err(ItemError::Capacity);
            }
            manifest.parts.push(ItemFragmentMeta {
                doc_id: candidate.id.clone(),
                kind: candidate.kind,
                allocation_owner: candidate.owner,
                bytes: bytes.len() as u32,
                hash: blake3::hash(&bytes).to_hex().to_string(),
            });
            fragments.push(bytes);
        }
        let mut operation =
            transport::stage_local_operation_and_chunks(tx, key, &mut row, &manifest, fragments)
                .await?;
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(&candidates);
        let committed = persistence::save_candidates(
            tx,
            key,
            candidates,
            &manifest,
            next,
            self.item_checkpoint_policy(),
            keep_committed,
        )
        .await?;
        let mut bodies = Vec::new();
        for mutation in mutations {
            if let ItemMutation::Create {
                temp_id,
                kind: ItemContentKind::Text | ItemContentKind::Structured,
                ..
            } = mutation
            {
                let id = manifest
                    .created_items
                    .get(temp_id)
                    .ok_or(ItemError::Schema)?;
                super::body::initialize(
                    tx,
                    &ItemBodyKey {
                        space: key.clone(),
                        item_id: id.clone(),
                    },
                )
                .await?;
                bodies.push(id.as_str());
            }
        }
        operation.change_summary = proj_ctx.summary.encoded()?;
        persistence::applied(tx, &mut row, &mut operation, &manifest).await?;
        // Body publication clock is acquired last, after all Loro work and Item writes.
        super::body::discovery::publish(tx, key, &bodies).await?;
        Ok((
            ItemIntentResult {
                mutation: ItemMutationResult {
                    state: persistence::state(&row)?,
                    receipt: persistence::receipt(&operation, false),
                    created_items: manifest.created_items,
                    created_edges: manifest.created_edges,
                },
                outcome: manifest.command_outcome,
            },
            committed,
        ))
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "mutation_cache_tests.rs"]
mod cache_tests;
