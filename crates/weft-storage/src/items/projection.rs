//! Incremental projection of native graph events. No whole-space graph or adjacency rewrite.
use super::{
    apply_timing::{Phase, Timer, timed},
    cache::Candidate,
    crdt,
    entities::{edge, item, local_file, space},
    physical_keys::OwnerKey,
    query_source::QueryTable,
    *,
};
use crate::repository::db;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect, Set,
    sea_query::{Cond, OnConflict},
};
use std::collections::BTreeSet;

mod rebuild_reads;
use rebuild_reads::{EdgeOwner, READ_ROWS, RebuildReadChunk};

const MAX_REBUILD_ENDPOINTS: usize = 4096;

/// Positive canonical Item identities for one locked, single-space rebuild.
/// The caller completes every Items shard before projecting Entries, which do
/// not change canonical Items. Never reuse this set across transactions/spaces.
/// Its current Entry read chunk is replaced every 80 edges and cleared per shard.
#[derive(Default)]
pub(super) struct RebuildEndpoints {
    present: BTreeSet<uuid::Uuid>,
    reads: Option<RebuildReadChunk>,
}

impl RebuildEndpoints {
    async fn require(
        &mut self,
        tx: &DatabaseTransaction,
        space_id: i64,
        endpoint: &str,
    ) -> ItemResult<()> {
        let id = crdt::node_id(endpoint)?;
        if self.present.contains(&id) {
            return Ok(());
        }
        let exists = if let Some(reads) = self.reads.as_mut() {
            reads.endpoint(tx, space_id, &id).await?
        } else {
            timed!(
                EndpointRead,
                db!(item::Entity::find()
                    .filter(item::Column::SpaceId.eq(space_id))
                    .filter(item::Column::ItemId.eq(id.as_bytes().to_vec()))
                    .select_only()
                    .column(item::Column::ItemId)
                    .into_tuple::<Vec<u8>>()
                    .one(tx))
            )?
            .is_some()
        };
        if !exists {
            return Err(ItemError::InvalidBatch);
        }
        // Only positive existence is cached, including canonical tombstones.
        // At capacity, keep checking new endpoints without retaining them.
        if self.present.len() < MAX_REBUILD_ENDPOINTS {
            self.present.insert(id);
        }
        Ok(())
    }
}

pub(super) async fn project(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
) -> ItemResult<()> {
    project_inner(tx, key, row, candidate, next, false, None).await
}

/// Project canonical owners, definitions and dependencies into a cleared space.
/// The unretained rebuild caller must populate values once the registry is final.
pub(super) async fn project_for_rebuild(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
    endpoints: &mut RebuildEndpoints,
) -> ItemResult<()> {
    project_inner(tx, key, row, candidate, next, true, Some(endpoints)).await
}

async fn project_inner(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
    defer_values: bool,
    mut rebuild_endpoints: Option<&mut RebuildEndpoints>,
) -> ItemResult<()> {
    let space_id = physical_keys::ensure_space(tx, key).await?;
    candidate.doc.commit();
    candidate.validate_header()?;
    let graph = candidate.graph();
    let mut dirty = candidate.watch.take(&graph)?;
    // Only canonical rows and schema registrations are read inside this loop.
    // Generic index users (including schema reconciliation) run after we return.
    // Keep INSERT buffers local to this projection and flush its tail below.
    let mut indexes = if defer_values {
        // Definitions can occur in any shard. Keep Types/Presence/Ref now, but
        // leave Property/Time empty until rebuild_cleared sees the final registry.
        super::graph_index::Batch::with_policy(tx, key, next, BTreeSet::new()).await?
    } else {
        super::graph_index::Batch::new(tx, key, next).await?
    };
    match candidate.kind {
        ItemShardKind::Items => {
            if !dirty.edges.is_empty() {
                return Err(ItemError::InvalidBatch);
            }
            for id in dirty.nodes {
                let _timer = Timer::start(Phase::OwnerProjection);
                let value = crdt::read_item(&graph, id)?.ok_or(ItemError::InvalidBatch)?;
                let meta = graph.node_meta(id).map_err(|_| ItemError::Crdt)?;
                let created_by = crdt::text(&meta, "created_by")?;
                crdt::node_id(&created_by)?;
                let pk = (space_id, physical_keys::uuid_bytes(&value.summary.id)?);
                let old = timed!(
                    OwnerRead,
                    db!(item::Entity::find()
                        .filter(item::Column::SpaceId.eq(pk.0))
                        .filter(item::Column::ItemId.eq(pk.1.clone()))
                        .one(tx))
                )?;
                if let Some(old) = &old {
                    if old.doc_id != candidate.id
                        || old.native_id != id.to_string()
                        || old.created_by != created_by
                        || old.kind != crdt::kind_name(value.summary.kind)
                        || old.body_ref != value.body_ref
                    {
                        return Err(ItemError::Conflict);
                    }
                } else {
                    if id.peer != super::cache::writer(candidate.owner, &candidate.id) {
                        return Err(ItemError::InvalidBatch);
                    }
                    candidate
                        .created_items
                        .insert(value.summary.id.clone(), created_by.clone());
                    candidate.records += 1;
                    row.item_records += 1;
                }
                row.item_count += i64::from(value.summary.alive)
                    - i64::from(old.as_ref().is_some_and(|v| v.alive));
                super::graph_schema::project_item(
                    tx,
                    key,
                    &meta,
                    &value,
                    old.as_ref(),
                    &mut candidate.changes,
                    next,
                )
                .await?;
                let types =
                    serde_json::to_string(&value.summary.types).map_err(|_| ItemError::Schema)?;
                let properties = crdt::properties_json(&value.properties)?;
                let file = value.summary.file.as_ref();
                if old.is_some() {
                    retained_inputs::capture(
                        tx,
                        key,
                        QueryTable::Item,
                        Cond::all().add(item::Column::ItemId.eq(pk.1.clone())),
                        next,
                    )
                    .await?;
                }
                let size = (properties.len()
                    + types.len()
                    + value.summary.title.len()
                    + 256
                    + file.map_or(0, |f| f.media_type.len() + f.hash.len()))
                    as i64;
                row.projection_bytes += size - old.as_ref().map_or(0, |v| v.projected_bytes);
                let model = item::ActiveModel {
                    space_id: Set(space_id),
                    item_id: Set(pk.1.clone()),
                    doc_id: Set(candidate.id.clone()),
                    native_id: Set(id.to_string()),
                    created_by: Set(created_by),
                    kind: Set(crdt::kind_name(value.summary.kind).into()),
                    types: Set(types),
                    alive: Set(value.summary.alive),
                    title_sort: Set(value.summary.title.as_bytes().to_vec()),
                    title: Set(value.summary.title),
                    properties: Set(properties),
                    body_ref: Set(value.body_ref),
                    file_hash: Set(file.map(|f| f.hash.clone())),
                    file_size: Set(file.map(|f| f.size as i64)),
                    media_type: Set(file.map(|f| f.media_type.clone())),
                    projected_bytes: Set(size),
                    valid_from: Set(next),
                    ..Default::default()
                };
                let keys = timed!(
                    OwnerWrite,
                    db!(item::Entity::insert(model)
                        .on_conflict(
                            OnConflict::columns([item::Column::SpaceId, item::Column::ItemId])
                                .update_columns([
                                    item::Column::Title,
                                    item::Column::TitleSort,
                                    item::Column::Types,
                                    item::Column::Properties,
                                    item::Column::Alive,
                                    item::Column::FileHash,
                                    item::Column::FileSize,
                                    item::Column::MediaType,
                                    item::Column::ProjectedBytes,
                                    item::Column::ValidFrom
                                ])
                                .to_owned()
                        )
                        .exec_with_returning_keys(tx))
                )?;
                let local_id = returned_owner_key(&keys, old.as_ref().map(|row| row.local_id))?;
                indexes
                    .project(
                        OwnerKey::Item(local_id),
                        old.is_some(),
                        &value.summary.types,
                        &value.properties,
                    )
                    .await?;
                if let Some(file) = file
                    && let Some(local) = db!(local_file::Entity::find_by_id((
                        key.app_id.clone(),
                        key.workspace_id.clone(),
                        value.summary.id.clone()
                    ))
                    .one(tx))?
                    && (local.hash != file.hash
                        || old
                            .as_ref()
                            .is_some_and(|v| v.file_size != Some(file.size as i64)))
                {
                    let mut active: local_file::ActiveModel = local.into();
                    active.hash = sea_orm::Set(file.hash.clone());
                    active.status = sea_orm::Set("missing".into());
                    active.verified_bytes = sea_orm::Set(0);
                    db!(active.update(tx))?;
                }
                candidate.projected_items += 1;
            }
        }
        ItemShardKind::Entries => {
            // Metadata edits to immutable endpoints must also validate their owning edge.
            let mut covered = BTreeSet::new();
            for id in &dirty.edges {
                let record = graph.edge_record(*id).ok_or(ItemError::InvalidBatch)?;
                covered.insert(record.source);
                covered.insert(record.target);
            }
            for id in dirty.nodes.difference(&covered) {
                let rows = timed!(
                    OwnerRead,
                    db!(edge::Entity::find()
                        .filter(edge::Column::SpaceId.eq(space_id))
                        .filter(edge::Column::DocId.eq(&candidate.id))
                        .filter(
                            Cond::any()
                                .add(edge::Column::AnchorId.eq(id.to_string()))
                                .add(edge::Column::ReferenceId.eq(id.to_string()))
                        )
                        .one(tx))
                )?;
                let mapping = rows.ok_or(ItemError::InvalidBatch)?;
                dirty.edges.insert(crdt::native_edge(&mapping.native_id)?);
            }
            for (ordinal, id) in dirty.edges.iter().copied().enumerate() {
                if let Some(endpoints) = rebuild_endpoints.as_deref_mut()
                    && ordinal.is_multiple_of(READ_ROWS)
                {
                    // Discover keys only. Every validation/error stays at the
                    // original edge position; SQL loads at its original read site.
                    // Release the preceding chunk before collecting new keys.
                    endpoints.reads = None;
                    endpoints.reads = Some(RebuildReadChunk::new(
                        &graph,
                        dirty.edges.range(id..).copied(),
                    ));
                }
                let _timer = Timer::start(Phase::OwnerProjection);
                let record = graph.edge_record(id).ok_or(ItemError::InvalidBatch)?;
                let meta = graph.edge_meta(id).map_err(|_| ItemError::Crdt)?;
                crdt::check_keys(
                    &meta,
                    &[
                        "id",
                        "created_by",
                        "name",
                        "relation",
                        "types",
                        "placement",
                        "properties",
                    ],
                )?;
                let public_id = crdt::text(&meta, "id")?;
                crdt::edge_id(&public_id)?;
                let created_by = crdt::text(&meta, "created_by")?;
                crdt::node_id(&created_by)?;
                let anchor = graph
                    .node_meta(record.source)
                    .map_err(|_| ItemError::Crdt)?;
                let reference = graph
                    .node_meta(record.target)
                    .map_err(|_| ItemError::Crdt)?;
                crdt::check_keys(&anchor, &["id", "role"])?;
                crdt::check_keys(&reference, &["id", "role"])?;
                if crdt::text(&anchor, "id")? != public_id
                    || crdt::text(&anchor, "role")? != "entry_anchor"
                    || crdt::text(&reference, "role")? != "item_ref"
                    || !graph.node_record(record.source).is_some_and(|n| n.alive)
                    || !graph.node_record(record.target).is_some_and(|n| n.alive)
                {
                    return Err(ItemError::InvalidBatch);
                }
                let child_id = crdt::text(&reference, "id")?;
                crdt::node_id(&child_id)?;
                let placement: crdt::Placement =
                    serde_json::from_str(&crdt::text(&meta, "placement")?)
                        .map_err(|_| ItemError::InvalidBatch)?;
                crdt::node_id(&placement.parent_id)?;
                if placement.position.is_empty()
                    || placement.position.len() > MAX_ITEM_POSITION_BYTES
                {
                    return Err(ItemError::Capacity);
                }
                loro::GraphPosition::try_from_bytes(placement.position.clone())
                    .map_err(|_| ItemError::InvalidBatch)?;
                let relation = crdt::text(&meta, "relation")?;
                if crdt::identifier(&relation)? != relation {
                    return Err(ItemError::InvalidBatch);
                }
                let types = crdt::read_types(&meta)?;
                let name = crdt::text(&meta, "name")?;
                if crdt::edge_name(&relation, &name)? != name {
                    return Err(ItemError::InvalidBatch);
                }
                let property_values = crdt::read_properties(&meta)?;
                let properties = crdt::properties_json(&property_values)?;
                let relation_id = indexes.name_id(&relation).await?;
                let edge_id = physical_keys::uuid_bytes(&public_id)?;
                let child_id_bytes = physical_keys::uuid_bytes(&child_id)?;
                let old = if let Some(endpoints) = rebuild_endpoints.as_deref_mut() {
                    endpoints
                        .reads
                        .as_mut()
                        .ok_or(ItemError::Schema)?
                        .owner(tx, space_id, &edge_id)
                        .await?
                } else {
                    timed!(
                        OwnerRead,
                        db!(edge::Entity::find()
                            .filter(edge::Column::SpaceId.eq(space_id))
                            .filter(edge::Column::EdgeId.eq(edge_id.clone()))
                            .one(tx))
                    )?
                    .map(EdgeOwner::from)
                };
                if let Some(old) = &old {
                    if old.doc_id != candidate.id
                        || old.native_id != id.to_string()
                        || old.created_by != created_by
                        || old.relation_id != relation_id
                        || old.child_id != child_id_bytes
                        || old.anchor_id != record.source.to_string()
                        || old.reference_id != record.target.to_string()
                    {
                        return Err(ItemError::Conflict);
                    }
                } else {
                    let owner = super::cache::writer(candidate.owner, &candidate.id);
                    if id.peer != owner
                        || record.source.peer != owner
                        || record.target.peer != owner
                    {
                        return Err(ItemError::InvalidBatch);
                    }
                    candidate
                        .created_edges
                        .insert(public_id.clone(), created_by.clone());
                    candidate.records += 1;
                    row.edge_records += 1;
                }
                // Both UUID endpoints must exist; their liveness is evaluated at query time.
                for endpoint in [&placement.parent_id, &child_id] {
                    if let Some(endpoints) = rebuild_endpoints.as_deref_mut() {
                        endpoints.require(tx, space_id, endpoint).await?;
                    } else if timed!(
                        EndpointRead,
                        db!(item::Entity::find()
                            .filter(item::Column::SpaceId.eq(space_id))
                            .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(endpoint)?))
                            .select_only()
                            .column(item::Column::ItemId)
                            .into_tuple::<Vec<u8>>()
                            .one(tx))
                    )?
                    .is_none()
                    {
                        return Err(ItemError::InvalidBatch);
                    }
                }
                candidate.changes.edges.insert(public_id.clone());
                candidate
                    .changes
                    .relation_sources
                    .insert((relation.clone(), placement.parent_id.clone()));
                if let Some(old) = &old {
                    candidate.changes.relation_sources.insert((
                        relation.clone(),
                        physical_keys::uuid_string(&old.parent_id)?,
                    ));
                }
                let types_json = serde_json::to_string(&types).map_err(|_| ItemError::Schema)?;
                row.edge_count +=
                    i64::from(record.alive) - i64::from(old.as_ref().is_some_and(|v| v.alive));
                let size = (properties.len()
                    + types_json.len()
                    + relation.len()
                    + name.len()
                    + placement.position.len()
                    + 384) as i64;
                row.projection_bytes += size - old.as_ref().map_or(0, |v| v.projected_bytes);
                if old.is_some() {
                    retained_inputs::capture(
                        tx,
                        key,
                        QueryTable::Edge,
                        Cond::all().add(edge::Column::EdgeId.eq(edge_id.clone())),
                        next,
                    )
                    .await?;
                }
                let model = edge::ActiveModel {
                    space_id: Set(space_id),
                    edge_id: Set(edge_id.clone()),
                    doc_id: Set(candidate.id.clone()),
                    native_id: Set(id.to_string()),
                    anchor_id: Set(record.source.to_string()),
                    reference_id: Set(record.target.to_string()),
                    created_by: Set(created_by.clone()),
                    parent_id: Set(physical_keys::uuid_bytes(&placement.parent_id)?),
                    child_id: Set(child_id_bytes.clone()),
                    relation_id: Set(relation_id),
                    types: Set(types_json),
                    name: Set(name),
                    position: Set(placement.position),
                    alive: Set(record.alive),
                    properties: Set(properties),
                    projected_bytes: Set(size),
                    valid_from: Set(next),
                    ..Default::default()
                };
                let keys = timed!(
                    OwnerWrite,
                    db!(edge::Entity::insert(model)
                        .on_conflict(
                            OnConflict::columns([edge::Column::SpaceId, edge::Column::EdgeId])
                                .update_columns([
                                    edge::Column::ParentId,
                                    edge::Column::Name,
                                    edge::Column::Types,
                                    edge::Column::Position,
                                    edge::Column::Alive,
                                    edge::Column::Properties,
                                    edge::Column::ProjectedBytes,
                                    edge::Column::ValidFrom
                                ])
                                .to_owned()
                        )
                        .exec_with_returning_keys(tx))
                )?;
                let local_id = returned_owner_key(&keys, old.as_ref().map(|row| row.local_id))?;
                indexes
                    .project(
                        OwnerKey::Edge(local_id),
                        old.is_some(),
                        &types,
                        &property_values,
                    )
                    .await?;
                if rebuild_endpoints.is_some() {
                    let written = EdgeOwner {
                        local_id,
                        edge_id,
                        doc_id: candidate.id.clone(),
                        native_id: id.to_string(),
                        created_by,
                        relation_id,
                        child_id: child_id_bytes,
                        anchor_id: record.source.to_string(),
                        reference_id: record.target.to_string(),
                        parent_id: physical_keys::uuid_bytes(&placement.parent_id)?,
                        alive: record.alive,
                        projected_bytes: size,
                    };
                    rebuild_endpoints
                        .as_deref_mut()
                        .and_then(|endpoints| endpoints.reads.as_mut())
                        .ok_or(ItemError::Schema)?
                        .written(written)?;
                }
                candidate.projected_edges += 1;
            }
            if let Some(endpoints) = rebuild_endpoints {
                endpoints.reads = None;
            }
        }
    }
    if candidate.records > MAX_ITEM_SHARD_RECORDS {
        return Err(ItemError::Capacity);
    }
    indexes.flush().await
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "projection/rebuild_endpoints_tests.rs"]
mod rebuild_endpoints_tests;

/// INSERT/ON CONFLICT must return exactly one positive key, preserving existing identity.
fn returned_owner_key(keys: &[i64], previous: Option<i64>) -> ItemResult<i64> {
    let [key] = keys else {
        return Err(ItemError::Schema);
    };
    if *key <= 0 || previous.is_some_and(|old| old != *key) {
        return Err(ItemError::Schema);
    }
    Ok(*key)
}

#[cfg(test)]
mod owner_key_tests {
    use super::*;

    #[test]
    fn returned_keys_are_positive_single_and_stable() {
        assert_eq!(returned_owner_key(&[7], None), Ok(7));
        assert_eq!(returned_owner_key(&[7], Some(7)), Ok(7));
        for keys in [&[][..], &[0], &[-1], &[7, 8]] {
            assert_eq!(returned_owner_key(keys, None), Err(ItemError::Schema));
        }
        assert_eq!(returned_owner_key(&[8], Some(7)), Err(ItemError::Schema));
    }
}
