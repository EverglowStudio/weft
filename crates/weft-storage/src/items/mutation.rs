use super::{
    cache::Candidates,
    crdt,
    entities::{edge, item, operation, space},
    persistence::{self, Committed},
    projection, transport, *,
};
use crate::{Store, repository::db};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

struct Creation<'a> {
    temp_id: &'a str,
    kind: ItemKind,
    title: &'a str,
    properties: &'a ItemProperties,
    file: Option<&'a ItemFile>,
    id: String,
}

struct Linking<'a> {
    temp_id: &'a str,
    child: String,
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
    db!(
        item::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone(), id.to_owned()))
            .one(tx)
    )?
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
) -> ItemResult<()> {
    // Canonical items first: a cross-shard Entry may point to an Item from this same batch.
    for kind in [ItemShardKind::Items, ItemShardKind::Entries] {
        for candidate in candidates.values_mut().filter(|c| c.kind == kind) {
            projection::project(tx, key, row, candidate).await?;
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
        let tx = persistence::begin(self).await?;
        let result = self
            .mutate_items(&tx, key, command_id, expected_version, mutations)
            .await;
        self.finish_items(key, tx, result).await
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
        let base_version = crdt::decode_version(&row.applied_version)?;
        let peer = row.peer_id.parse().map_err(|_| ItemError::Schema)?;
        let batch_id = uuid::Uuid::new_v4().to_string();
        let mut candidates = Candidates::new();
        let mut created_items = BTreeMap::new();
        let mut created_edges = BTreeMap::new();
        let mut append: BTreeMap<String, VecDeque<Vec<u8>>> = BTreeMap::new();
        let mut skip = 0;
        for (index, mutation) in mutations.iter().enumerate() {
            if skip > 0 {
                skip -= 1;
                continue;
            }
            match mutation {
                ItemMutation::Create { .. } => {
                    let mut names = BTreeSet::new();
                    let mut records = Vec::new();
                    for value in &mutations[index..] {
                        let ItemMutation::Create {
                            temp_id,
                            kind,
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
                            || (*kind == ItemKind::File) != file.is_some()
                        {
                            return Err(ItemError::InvalidMutation);
                        }
                        crdt::validate_text(title, MAX_ITEM_TITLE_BYTES)?;
                        records.push(Creation {
                            temp_id,
                            kind: *kind,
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
                    name,
                    properties,
                    order,
                } => {
                    if !crdt::valid_id(temp_id) || created_edges.contains_key(temp_id) {
                        return Err(ItemError::InvalidMutation);
                    }
                    let parent = resolve(parent, &created_items)?.to_owned();
                    let child = resolve(child, &created_items)?.to_owned();
                    let p = item_row(tx, key, &parent).await?;
                    let c = item_row(tx, key, &child).await?;
                    if !p.alive || !c.alive {
                        return Err(ItemError::NotFound);
                    }
                    let public_id = uuid::Uuid::new_v4().to_string();
                    let position = if matches!(order, ItemOrderTarget::End) {
                        if !append.contains_key(&parent) {
                            // Reserve evenly spaced positions for this consecutive append run.
                            let count = mutations[index..]
                                .iter()
                                .take_while(|m| {
                                    matches!(
                                        m,
                                        ItemMutation::Link {
                                            order: ItemOrderTarget::End,
                                            ..
                                        }
                                    )
                                })
                                .filter(|m| match m {
                                    ItemMutation::Link { parent: r, .. } => {
                                        resolve(r, &created_items).is_ok_and(|v| v == parent)
                                    }
                                    _ => false,
                                })
                                .count();
                            append.insert(
                                parent.clone(),
                                super::ordering::append_positions(tx, key, &parent, count)
                                    .await?
                                    .into(),
                            );
                        }
                        append
                            .get(&parent)
                            .and_then(VecDeque::front)
                            .cloned()
                            .ok_or(ItemError::Schema)?
                    } else {
                        append.clear();
                        self.order_position(tx, &row, &mut candidates, &parent, &public_id, order)
                            .await?
                    };
                    let mut records = vec![Linking {
                        temp_id,
                        child,
                        name,
                        properties,
                        id: public_id,
                        position,
                    }];
                    // Only batch independent End links to this same parent. Keep
                    // reserved positions until an encoded prefix is accepted.
                    // Stop before any invalid lookahead so its error is returned
                    // at its original mutation, after admitting earlier records.
                    if matches!(order, ItemOrderTarget::End)
                        && crdt::name(name).is_ok()
                        && crdt::properties_json(properties).is_ok()
                    {
                        let mut names = BTreeSet::from([temp_id]);
                        for value in &mutations[index + 1..] {
                            let ItemMutation::Link {
                                temp_id,
                                parent: next_parent,
                                child,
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
                            if next_parent != parent {
                                break;
                            }
                            let Ok(child) = resolve(child, &created_items) else {
                                break;
                            };
                            // End links cannot change this already checked parent.
                            let c = match item_row(tx, key, child).await {
                                Ok(c) => c,
                                Err(ItemError::NotFound) => break,
                                Err(error) => return Err(error),
                            };
                            if !c.alive
                                || crdt::name(name).is_err()
                                || crdt::properties_json(properties).is_err()
                            {
                                break;
                            }
                            let position = append
                                .get(&parent)
                                .and_then(|positions| positions.get(records.len()))
                                .cloned()
                                .ok_or(ItemError::Schema)?;
                            records.push(Linking {
                                temp_id,
                                child: child.to_owned(),
                                name,
                                properties,
                                id: uuid::Uuid::new_v4().to_string(),
                                position,
                            });
                        }
                    }
                    // Order repair may have changed an existing candidate. Drain
                    // its projection before the append's isolated encoding trial.
                    flush(tx, key, &mut row, &mut candidates).await?;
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
                                        ("name", crdt::name(record.name)?),
                                    ] {
                                        meta.insert(k, v).map_err(|_| ItemError::Crdt)?;
                                    }
                                    crdt::write_properties(&meta, record.properties)?;
                                    crdt::set_placement(
                                        graph,
                                        edge,
                                        &crdt::Placement {
                                            parent_id: parent.clone(),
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
                                .get_mut(&parent)
                                .and_then(VecDeque::pop_front)
                                .ok_or(ItemError::Schema)?;
                        }
                        created_edges.insert(record.temp_id.to_owned(), record.id);
                    }
                    skip = accepted - 1;
                }
                ItemMutation::SetTitle { item: r, .. }
                | ItemMutation::SetProperty { item: r, .. }
                | ItemMutation::SetFile { item: r, .. }
                | ItemMutation::Delete { item: r }
                | ItemMutation::Restore { item: r } => {
                    append.clear();
                    let item = item_row(tx, key, resolve(r, &created_items)?).await?;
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
                            if !crdt::valid_id(key) {
                                return Err(ItemError::InvalidMutation);
                            }
                            let props = crdt::property_map(&meta)?;
                            if let Some(value) = value {
                                let json = serde_json::to_string(value)
                                    .map_err(|_| ItemError::InvalidMutation)?;
                                if json.len() > MAX_ITEM_PROPERTIES_BYTES {
                                    return Err(ItemError::Capacity);
                                }
                                props.insert(key, json).map_err(|_| ItemError::Crdt)?;
                            } else {
                                props.delete(key).map_err(|_| ItemError::Crdt)?;
                            }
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
                | ItemMutation::MoveEdge { edge_id, .. }
                | ItemMutation::ReorderEdge { edge_id, .. }
                | ItemMutation::Unlink { edge_id }
                | ItemMutation::RestoreEdge { edge_id } => {
                    append.clear();
                    crdt::edge_id(edge_id)?;
                    let old = db!(edge::Entity::find_by_id((
                        key.app_id.clone(),
                        key.workspace_id.clone(),
                        edge_id.clone()
                    ))
                    .one(tx))?
                    .ok_or(ItemError::NotFound)?;
                    self.load_shard(tx, key, peer, &mut candidates, &old.doc_id)
                        .await?;
                    let graph = candidates[&old.doc_id].graph();
                    let edge = crdt::native_edge(&old.native_id)?;
                    match mutation {
                        ItemMutation::SetEdgeName { name, .. } => {
                            graph
                                .edge_meta(edge)
                                .map_err(|_| ItemError::Crdt)?
                                .insert("name", crdt::name(name)?)
                                .map_err(|_| ItemError::Crdt)?;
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
                            if !item_row(tx, key, &parent).await?.alive {
                                return Err(ItemError::NotFound);
                            }
                            let position = self
                                .order_position(tx, &row, &mut candidates, &parent, edge_id, order)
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
                                || !item_row(tx, key, &old.parent_id).await?.alive
                                || !item_row(tx, key, &old.child_id).await?.alive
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
                                    &old.parent_id,
                                    edge_id,
                                    order,
                                )
                                .await?;
                            crdt::set_placement(
                                &graph,
                                edge,
                                &crdt::Placement {
                                    parent_id: old.parent_id,
                                    position,
                                },
                            )?;
                        }
                        _ => unreachable!(),
                    }
                }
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
            flush(tx, key, &mut row, &mut candidates).await?;
        }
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
                kind: ItemKind::Document | ItemKind::Message,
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
