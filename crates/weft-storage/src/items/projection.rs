//! Incremental projection of native graph events. No whole-space graph or adjacency rewrite.
use super::{
    apply_timing::{Phase, Timer, timed},
    cache::Candidate,
    crdt,
    entities::{edge, item, local_file, space},
    query_source::QueryTable,
    *,
};
use crate::repository::db;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QuerySelect,
    sea_query::{Cond, OnConflict},
};
use std::collections::BTreeSet;

pub(super) async fn project(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    candidate: &mut Candidate,
    next: i64,
) -> ItemResult<()> {
    candidate.doc.commit();
    candidate.validate_header()?;
    let graph = candidate.graph();
    let mut dirty = candidate.watch.take(&graph)?;
    // Only canonical rows and schema registrations are read inside this loop.
    // Generic index users (including schema reconciliation) run after we return.
    // Keep INSERT buffers local to this projection and flush its tail below.
    let mut indexes = super::graph_index::Batch::new(tx, key, next).await?;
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
                let pk = (
                    key.app_id.clone(),
                    key.workspace_id.clone(),
                    value.summary.id.clone(),
                );
                let old = timed!(OwnerRead, db!(item::Entity::find_by_id(pk.clone()).one(tx)))?;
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
                indexes
                    .project(
                        "item",
                        &value.summary.id,
                        old.is_some(),
                        &value.summary.types,
                        &value.properties,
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
                        Cond::all().add(item::Column::ItemId.eq(&value.summary.id)),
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
                let model = item::Model {
                    app_id: key.app_id.clone(),
                    workspace_id: key.workspace_id.clone(),
                    item_id: value.summary.id,
                    doc_id: candidate.id.clone(),
                    native_id: id.to_string(),
                    created_by,
                    kind: crdt::kind_name(value.summary.kind).into(),
                    types,
                    alive: value.summary.alive,
                    title_sort: value.summary.title.as_bytes().to_vec(),
                    title: value.summary.title,
                    properties,
                    body_ref: value.body_ref,
                    file_hash: file.map(|f| f.hash.clone()),
                    file_size: file.map(|f| f.size as i64),
                    media_type: file.map(|f| f.media_type.clone()),
                    projected_bytes: size,
                    valid_from: next,
                };
                timed!(
                    OwnerWrite,
                    db!(item::Entity::insert(model.into_active_model())
                        .on_conflict(
                            OnConflict::columns([
                                item::Column::AppId,
                                item::Column::WorkspaceId,
                                item::Column::ItemId
                            ])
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
                        .exec_without_returning(tx))
                )?;
                if let Some(file) = file
                    && let Some(local) = db!(local_file::Entity::find_by_id(pk).one(tx))?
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
                        .filter(edge::Column::AppId.eq(&key.app_id))
                        .filter(edge::Column::WorkspaceId.eq(&key.workspace_id))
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
            for id in dirty.edges {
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
                let old = timed!(
                    OwnerRead,
                    db!(edge::Entity::find_by_id((
                        key.app_id.clone(),
                        key.workspace_id.clone(),
                        public_id.clone()
                    ))
                    .one(tx))
                )?;
                if let Some(old) = &old {
                    if old.doc_id != candidate.id
                        || old.native_id != id.to_string()
                        || old.created_by != created_by
                        || old.relation != relation
                        || old.child_id != child_id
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
                    if timed!(
                        EndpointRead,
                        db!(item::Entity::find_by_id((
                            key.app_id.clone(),
                            key.workspace_id.clone(),
                            endpoint.clone()
                        ))
                        .select_only()
                        .column(item::Column::ItemId)
                        .into_tuple::<String>()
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
                    candidate
                        .changes
                        .relation_sources
                        .insert((old.relation.clone(), old.parent_id.clone()));
                }
                indexes
                    .project("edge", &public_id, old.is_some(), &types, &property_values)
                    .await?;
                let types = serde_json::to_string(&types).map_err(|_| ItemError::Schema)?;
                row.edge_count +=
                    i64::from(record.alive) - i64::from(old.as_ref().is_some_and(|v| v.alive));
                let size = (properties.len()
                    + types.len()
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
                        Cond::all().add(edge::Column::EdgeId.eq(&public_id)),
                        next,
                    )
                    .await?;
                }
                let model = edge::Model {
                    app_id: key.app_id.clone(),
                    workspace_id: key.workspace_id.clone(),
                    edge_id: public_id.clone(),
                    doc_id: candidate.id.clone(),
                    native_id: id.to_string(),
                    anchor_id: record.source.to_string(),
                    reference_id: record.target.to_string(),
                    created_by,
                    parent_id: placement.parent_id,
                    child_id,
                    relation,
                    types,
                    name,
                    position: placement.position,
                    edge_sort: crdt::edge_sort(crdt::edge_id(&public_id)?),
                    alive: record.alive,
                    properties,
                    projected_bytes: size,
                    valid_from: next,
                };
                timed!(
                    OwnerWrite,
                    db!(edge::Entity::insert(model.into_active_model())
                        .on_conflict(
                            OnConflict::columns([
                                edge::Column::AppId,
                                edge::Column::WorkspaceId,
                                edge::Column::EdgeId
                            ])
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
                        .exec_without_returning(tx))
                )?;
                candidate.projected_edges += 1;
            }
        }
    }
    if candidate.records > MAX_ITEM_SHARD_RECORDS {
        return Err(ItemError::Capacity);
    }
    indexes.flush().await
}
