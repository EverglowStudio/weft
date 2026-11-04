use super::{
    apply_timing::{Phase, Timer, timed},
    cache::Candidates,
    crdt,
    entities::{edge, item, operation, space},
    persistence::{self, Committed},
    projection, transport, *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    sea_query::{Alias, Expr, Query},
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

struct Creation<'a> {
    temp_id: &'a str,
    kind: ItemContentKind,
    types: Vec<String>,
    title: &'a str,
    properties: &'a ItemProperties,
    file: Option<&'a ItemFile>,
    id: String,
}

struct Linking<'a> {
    temp_id: &'a str,
    parent: String,
    child: String,
    relation: String,
    types: Vec<String>,
    name: &'a str,
    properties: &'a ItemProperties,
    id: String,
    position: Vec<u8>,
}

async fn item_row(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<item::Model> {
    crdt::node_id(id)?;
    let space_id = physical_keys::find_space(tx, key)
        .await?
        .ok_or(ItemError::NotFound)?;
    db!(item::Entity::find()
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(id)?))
        .one(tx))?
    .ok_or(ItemError::NotFound)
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
) -> ItemResult<()> {
    // Canonical items first: a cross-shard Entry may point to an Item from this same batch.
    for kind in [ItemShardKind::Items, ItemShardKind::Entries] {
        for candidate in candidates.values_mut().filter(|c| c.kind == kind) {
            projection::project(tx, key, row, candidate, next).await?;
        }
    }
    Ok(())
}
impl Store {
    pub async fn item_mutate(
        &self,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
    ) -> ItemResult<ItemMutationResult> {
        let _timer = Timer::start(Phase::Apply);
        let tx = timed!(TransactionBegin, persistence::begin(self).await)?;
        let result = self
            .mutate_items(&tx, key, command_id, expected_version, mutations)
            .await;
        self.finish_items(key, tx, result, false).await
    }
    /// The caller owns COMMIT/ROLLBACK and must roll back the entire transaction on
    /// any error. Acquire lock_file_lifecycle on the fresh outer transaction before
    /// external fencing rows, then call this method. This method does not reacquire
    /// the lifecycle fence after domain locks. Candidates, including
    /// cold SQL loads, are never published to the cache by this entry point.
    pub async fn item_mutate_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
    ) -> ItemResult<ItemMutationResult> {
        let _timer = Timer::start(Phase::ApplyInTransaction);
        self.mutate_items(tx, key, command_id, expected_version, mutations)
            .await
            .map(|(result, _)| result)
    }
    async fn mutate_items(
        &self,
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        command_id: &str,
        expected_version: Option<&[ItemPeerVersion]>,
        mutations: &[ItemMutation],
    ) -> ItemResult<(ItemMutationResult, Vec<Committed>)> {
        crdt::validate_key(key)?;
        if !crdt::valid_id(command_id) || mutations.is_empty() {
            return Err(ItemError::InvalidMutation);
        }
        if mutations.len() > MAX_ITEM_MUTATIONS {
            return Err(ItemError::Capacity);
        }
        let expected = expected_version.map(crdt::encode_version).transpose()?;
        let payload = super::transport::bounded_json(
            &(key, command_id, expected_version, mutations),
            MAX_ITEM_COMMAND_BYTES,
        )?;
        let mut hash = blake3::Hasher::new_derive_key("weft.items.command.v2");
        hash.update(&payload);
        let digest = hash.finalize().as_bytes().to_vec();
        let mut row = persistence::lock_space(tx, key).await?;
        if let Some(old) = db!(persistence::operations(key)
            .filter(operation::Column::CommandId.eq(command_id))
            .one(tx))?
        {
            if old.command_digest.as_ref() != Some(&digest) {
                return Err(ItemError::Conflict);
            }
            let (created_items, created_edges) = if old.manifest.is_some() {
                let manifest = persistence::manifest(&old)?;
                (manifest.created_items, manifest.created_edges)
            } else if old.durable
                && old.applied
                && old.sequence.is_none()
                && old.change_sequence.is_none()
                && old.writer.is_none()
                && old.counter.is_none()
                && old.manifest_bytes == 0
                && old.doc_ids.as_slice() == b"[]"
            {
                (BTreeMap::new(), BTreeMap::new())
            } else {
                return Err(ItemError::Schema);
            };
            return Ok((
                ItemMutationResult {
                    state: persistence::state(&row)?,
                    receipt: persistence::receipt(&old, true),
                    created_items,
                    created_edges,
                },
                vec![],
            ));
        }
        if expected.as_ref().is_some_and(|v| v != &row.applied_version) {
            return Err(ItemError::StaleVersion);
        }
        // Every intermediate flush belongs to this one applied operation.
        let next = row.change_head.checked_add(1).ok_or(ItemError::Capacity)?;
        let base_version = crdt::decode_version(&row.applied_version)?;
        let peer = row.peer_id.parse().map_err(|_| ItemError::Schema)?;
        let batch_id = uuid::Uuid::new_v4().to_string();
        let mut candidates = Candidates::new();
        let mut created_items = BTreeMap::new();
        let mut created_edges = BTreeMap::new();
        let mut append: BTreeMap<(String, String), VecDeque<Vec<u8>>> = BTreeMap::new();
        let mut append_counts = BTreeMap::<(String, String), usize>::new();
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
                append_counts.clear();
            }
            match mutation {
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
                        records.push(Creation {
                            temp_id,
                            kind: *kind,
                            types: crdt::normalize_types(types)?,
                            title,
                            properties,
                            file: file.as_ref(),
                            id: uuid::Uuid::new_v4().to_string(),
                        });
                    }
                    // Consecutive creates have no references to each other. Admit
                    // an encoded prefix, then project it once in this same tx.
                    let accepted = self
                        .allocate_shard(
                            tx,
                            key,
                            peer,
                            &mut candidates,
                            ItemShardKind::Items,
                            (records.len(), |graph, count| {
                                for record in records.iter().take(count) {
                                    let node = graph.create_node().map_err(|_| ItemError::Crdt)?;
                                    let meta =
                                        graph.node_meta(node).map_err(|_| ItemError::Crdt)?;
                                    for (k, v) in [
                                        ("id", record.id.as_str()),
                                        ("created_by", batch_id.as_str()),
                                        ("kind", crdt::kind_name(record.kind)),
                                        ("title", record.title),
                                    ] {
                                        meta.insert(k, v).map_err(|_| ItemError::Crdt)?;
                                    }
                                    crdt::write_types(&meta, &record.types)?;
                                    graph_schema::initialize(
                                        &meta,
                                        record.kind,
                                        &record.types,
                                        record.properties,
                                    )?;
                                    crdt::write_properties(&meta, record.properties)?;
                                    if record.kind.has_body() {
                                        meta.insert("body_ref", record.id.as_str())
                                            .map_err(|_| ItemError::Crdt)?;
                                    }
                                    if let Some(file) = record.file {
                                        crdt::set_file(&meta, file)?;
                                    }
                                }
                                Ok(())
                            }),
                        )
                        .await?;
                    for record in records.into_iter().take(accepted) {
                        created_items.insert(record.temp_id.to_owned(), record.id);
                    }
                    skip = accepted - 1;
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
                    let p = timed!(EndpointRead, item_row(tx, key, &parent).await)?;
                    let c = timed!(EndpointRead, item_row(tx, key, &child).await)?;
                    if !p.alive || !c.alive {
                        return Err(ItemError::NotFound);
                    }
                    let relation = crdt::identifier(relation)?;
                    let types = crdt::normalize_types(types)?;
                    let append_key = (parent.clone(), relation.clone());
                    let public_id = uuid::Uuid::new_v4().to_string();
                    let position = if matches!(order, ItemOrderTarget::End) {
                        if append_counts.is_empty() {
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
                        }
                        if !append.contains_key(&append_key) {
                            let count = *append_counts.get(&append_key).ok_or(ItemError::Schema)?;
                            append.insert(
                                append_key.clone(),
                                super::ordering::append_positions(
                                    tx, key, &parent, &relation, count,
                                )
                                .await?
                                .into(),
                            );
                        }
                        append
                            .get(&append_key)
                            .and_then(VecDeque::front)
                            .cloned()
                            .ok_or(ItemError::Schema)?
                    } else {
                        self.order_position(
                            tx,
                            &row,
                            &mut candidates,
                            &parent,
                            &relation,
                            &public_id,
                            order,
                        )
                        .await?
                    };
                    let mut records = vec![Linking {
                        temp_id,
                        parent: parent.clone(),
                        child,
                        relation: relation.clone(),
                        types,
                        name,
                        properties,
                        id: public_id,
                        position,
                    }];
                    // Independent End links can share an encoding trial across
                    // parents, relations and types, in their original command order.
                    // Keep each view's positions until an encoded prefix is accepted.
                    // Stop before any invalid lookahead so its error is returned
                    // at its original mutation, after admitting and projecting earlier
                    // records: a prefix's Capacity error must still take precedence.
                    if matches!(order, ItemOrderTarget::End)
                        && crdt::edge_name(&relation, name).is_ok()
                        && crdt::properties_json(properties).is_ok()
                    {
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
                                match timed!(EndpointRead, item_row(tx, key, next_parent).await) {
                                    Ok(p) if p.alive => {}
                                    Ok(_) | Err(ItemError::NotFound) => break,
                                    Err(error) => return Err(error),
                                }
                            }
                            let c = match timed!(EndpointRead, item_row(tx, key, child).await) {
                                Ok(c) => c,
                                Err(ItemError::NotFound) => break,
                                Err(error) => return Err(error),
                            };
                            if !c.alive
                                || crdt::edge_name(&next_relation, name).is_err()
                                || crdt::properties_json(properties).is_err()
                            {
                                break;
                            }
                            let next_key = (next_parent.to_owned(), next_relation.clone());
                            if !append.contains_key(&next_key) {
                                let count =
                                    *append_counts.get(&next_key).ok_or(ItemError::Schema)?;
                                let positions = match super::ordering::append_positions(
                                    tx,
                                    key,
                                    next_parent,
                                    &next_relation,
                                    count,
                                )
                                .await
                                {
                                    Ok(positions) => positions,
                                    // Preserve a position error's command order; database
                                    // failures still abort this transaction immediately.
                                    Err(ItemError::Capacity | ItemError::InvalidMutation) => {
                                        break;
                                    }
                                    Err(error) => return Err(error),
                                };
                                append.insert(next_key.clone(), positions.into());
                            }
                            let used = used.entry(next_key.clone()).or_default();
                            let position = append
                                .get(&next_key)
                                .and_then(|positions| positions.get(*used))
                                .cloned()
                                .ok_or(ItemError::Schema)?;
                            *used += 1;
                            records.push(Linking {
                                temp_id,
                                parent: next_parent.to_owned(),
                                child: child.to_owned(),
                                relation: next_relation,
                                types: next_types,
                                name,
                                properties,
                                id: uuid::Uuid::new_v4().to_string(),
                                position,
                            });
                        }
                    }
                    // Order repair may have changed an existing candidate. Drain
                    // its projection before the append's isolated encoding trial.
                    flush(tx, key, &mut row, &mut candidates, next).await?;
                    let accepted = self
                        .allocate_shard(
                            tx,
                            key,
                            peer,
                            &mut candidates,
                            ItemShardKind::Entries,
                            (records.len(), |graph, count| {
                                for record in records.iter().take(count) {
                                    let anchor =
                                        graph.create_node().map_err(|_| ItemError::Crdt)?;
                                    let reference =
                                        graph.create_node().map_err(|_| ItemError::Crdt)?;
                                    let a = graph.node_meta(anchor).map_err(|_| ItemError::Crdt)?;
                                    a.insert("id", record.id.as_str())
                                        .map_err(|_| ItemError::Crdt)?;
                                    a.insert("role", "entry_anchor")
                                        .map_err(|_| ItemError::Crdt)?;
                                    let c =
                                        graph.node_meta(reference).map_err(|_| ItemError::Crdt)?;
                                    c.insert("id", record.child.as_str())
                                        .map_err(|_| ItemError::Crdt)?;
                                    c.insert("role", "item_ref").map_err(|_| ItemError::Crdt)?;
                                    let edge = graph
                                        .create_edge(anchor, reference)
                                        .map_err(|_| ItemError::Crdt)?;
                                    let meta =
                                        graph.edge_meta(edge).map_err(|_| ItemError::Crdt)?;
                                    for (k, v) in [
                                        ("id", record.id.clone()),
                                        ("created_by", batch_id.clone()),
                                        ("name", crdt::edge_name(&record.relation, record.name)?),
                                        ("relation", record.relation.clone()),
                                    ] {
                                        meta.insert(k, v).map_err(|_| ItemError::Crdt)?;
                                    }
                                    crdt::write_types(&meta, &record.types)?;
                                    crdt::write_properties(&meta, record.properties)?;
                                    crdt::set_placement(
                                        graph,
                                        edge,
                                        &crdt::Placement {
                                            parent_id: record.parent.clone(),
                                            position: record.position.clone(),
                                        },
                                    )?;
                                }
                                Ok(())
                            }),
                        )
                        .await?;
                    for record in records.into_iter().take(accepted) {
                        if matches!(order, ItemOrderTarget::End) {
                            append
                                .get_mut(&(record.parent, record.relation))
                                .and_then(VecDeque::pop_front)
                                .ok_or(ItemError::Schema)?;
                        }
                        created_edges.insert(record.temp_id.to_owned(), record.id);
                    }
                    skip = accepted - 1;
                }
                ItemMutation::SetTitle { item: r, .. }
                | ItemMutation::SetProperty { item: r, .. }
                | ItemMutation::EditProperties { item: r, .. }
                | ItemMutation::AddType { item: r, .. }
                | ItemMutation::RemoveType { item: r, .. }
                | ItemMutation::SetFile { item: r, .. }
                | ItemMutation::Delete { item: r }
                | ItemMutation::Restore { item: r } => {
                    let item = timed!(
                        OwnerRead,
                        item_row(tx, key, resolve(r, &created_items)?).await
                    )?;
                    self.load_shard(tx, key, peer, &mut candidates, &item.doc_id)
                        .await?;
                    let graph = candidates[&item.doc_id].graph();
                    let node = crdt::native_node(&item.native_id)?;
                    let meta = graph.node_meta(node).map_err(|_| ItemError::Crdt)?;
                    match mutation {
                        ItemMutation::SetTitle { title, .. } => {
                            crdt::validate_text(title, MAX_ITEM_TITLE_BYTES)?;
                            meta.insert("title", title.as_str())
                                .map_err(|_| ItemError::Crdt)?;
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
                            if item.kind != "file" {
                                return Err(ItemError::InvalidMutation);
                            }
                            crdt::set_file(&meta, file)?;
                        }
                        ItemMutation::Delete { .. } => {
                            graph.delete_node(node).map_err(|_| ItemError::Crdt)?;
                        }
                        ItemMutation::Restore { .. } => {
                            graph.restore_node(node).map_err(|_| ItemError::Crdt)?;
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
                | ItemMutation::RestoreEdge { edge_id } => {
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
                    self.load_shard(tx, key, peer, &mut candidates, &old.doc_id)
                        .await?;
                    let graph = candidates[&old.doc_id].graph();
                    let edge = crdt::native_edge(&old.native_id)?;
                    match mutation {
                        ItemMutation::SetEdgeName { name, .. } => {
                            graph
                                .edge_meta(edge)
                                .map_err(|_| ItemError::Crdt)?
                                .insert("name", crdt::edge_name(&relation, name)?)
                                .map_err(|_| ItemError::Crdt)?;
                        }
                        ItemMutation::EditEdgeProperties { mutations, .. } => {
                            properties::edit(
                                &graph.edge_meta(edge).map_err(|_| ItemError::Crdt)?,
                                mutations,
                            )?;
                        }
                        ItemMutation::AddEdgeType { type_id, .. } => {
                            crdt::edit_type(
                                &graph.edge_meta(edge).map_err(|_| ItemError::Crdt)?,
                                type_id,
                                true,
                            )?;
                        }
                        ItemMutation::RemoveEdgeType { type_id, .. } => {
                            crdt::edit_type(
                                &graph.edge_meta(edge).map_err(|_| ItemError::Crdt)?,
                                type_id,
                                false,
                            )?;
                        }
                        ItemMutation::Unlink { .. } => {
                            graph.delete_edge(edge).map_err(|_| ItemError::Crdt)?;
                        }
                        ItemMutation::RestoreEdge { .. } => {
                            graph.restore_edge(edge).map_err(|_| ItemError::Crdt)?;
                        }
                        ItemMutation::MoveEdge { parent, order, .. } => {
                            if !old.alive {
                                return Err(ItemError::NotFound);
                            }
                            let parent = resolve(parent, &created_items)?.to_owned();
                            if !timed!(EndpointRead, item_row(tx, key, &parent).await)?.alive {
                                return Err(ItemError::NotFound);
                            }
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
                                &graph,
                                edge,
                                &crdt::Placement {
                                    parent_id: parent,
                                    position,
                                },
                            )?;
                        }
                        ItemMutation::ReorderEdge { order, .. } => {
                            if !old.alive
                                || !timed!(EndpointRead, item_row(tx, key, &parent_id).await)?.alive
                                || !timed!(EndpointRead, item_row(tx, key, &child_id).await)?.alive
                            {
                                return Err(ItemError::NotFound);
                            }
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
                                &graph,
                                edge,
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
            flush(tx, key, &mut row, &mut candidates, next).await?;
        }
        timed!(
            SchemaReconcile,
            graph_schema::reconcile(tx, key, candidates.values().map(|c| &c.changes), true, next)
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
                writer: None,
                counter: None,
                command_id: Some(command_id.into()),
                command_digest: Some(digest),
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
                ItemMutationResult {
                    state: persistence::state(&row)?,
                    receipt: persistence::receipt(&operation, false),
                    created_items,
                    created_edges,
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
            dependencies: persistence::dependencies(&candidates)?,
            parts: vec![],
            command_id: command_id.into(),
            command_digest: digest,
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
        let (mut operation, _) = transport::stage_manifest(tx, key, &mut row, &manifest).await?;
        for (part, raw) in manifest.parts.iter().zip(fragments) {
            for (index, bytes) in raw.chunks(MAX_ITEM_FRAGMENT_CHUNK_BYTES).enumerate() {
                transport::put_chunk(
                    tx,
                    key,
                    &mut row,
                    &ItemFragmentChunk {
                        batch_id: batch_id.clone(),
                        doc_id: part.doc_id.clone(),
                        offset: (index * MAX_ITEM_FRAGMENT_CHUNK_BYTES) as u32,
                        total_bytes: part.bytes,
                        hash: part.hash.clone(),
                        bytes: bytes.to_vec(),
                    },
                )
                .await?;
            }
        }
        self.item_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .observe(&candidates);
        let committed = persistence::save_candidates(tx, key, candidates, &manifest).await?;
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
        persistence::applied(tx, &mut row, &mut operation, &manifest).await?;
        // Body publication clock is acquired last, after all Loro work and Item writes.
        super::body::discovery::publish(tx, key, &bodies).await?;
        Ok((
            ItemMutationResult {
                state: persistence::state(&row)?,
                receipt: persistence::receipt(&operation, false),
                created_items: manifest.created_items,
                created_edges: manifest.created_edges,
            },
            committed,
        ))
    }
}
