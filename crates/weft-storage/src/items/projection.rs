use super::{
    crdt::{self, Dirty},
    entities::{edge, item, local_file, space},
    *,
};
use crate::repository::db;
use loro::LoroDoc;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, Set,
    sea_query::OnConflict,
};

pub(super) async fn project(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    row: &mut space::Model,
    doc: &LoroDoc,
    dirty: Dirty,
) -> ItemResult<()> {
    let graph = doc.get_graph("items");
    for id in dirty.nodes {
        let pk = (key.app_id.clone(), key.workspace_id.clone(), id.to_string());
        let old = db!(item::Entity::find_by_id(pk.clone()).one(tx))?;
        let value = crdt::read_item(&graph, id)?;
        row.projection_bytes -= old.as_ref().map_or(0, |v| v.projected_bytes);
        match value {
            None => {
                if old.is_some() {
                    row.item_records -= 1;
                }
                db!(item::Entity::delete_by_id(pk.clone()).exec(tx))?;
                db!(local_file::Entity::delete_by_id(pk).exec(tx))?;
            }
            Some(value) => {
                if old.is_none() {
                    row.item_records += 1;
                }
                let properties = crdt::properties_json(&value.properties)?;
                let file = value.summary.file.as_ref();
                let size = value.summary.title.len()
                    + properties.len()
                    + value.body_ref.as_ref().map_or(0, String::len)
                    + file.map_or(0, |f| f.hash.len() + f.media_type.len() + 8)
                    + 128;
                row.projection_bytes += size as i64;
                let active = item::ActiveModel {
                    app_id: Set(key.app_id.clone()),
                    workspace_id: Set(key.workspace_id.clone()),
                    item_id: Set(id.to_string()),
                    kind: Set(crdt::kind_name(value.summary.kind).to_owned()),
                    title: Set(value.summary.title),
                    properties: Set(properties),
                    body_ref: Set(value.body_ref),
                    alive: Set(value.summary.alive),
                    file_hash: Set(file.map(|f| f.hash.clone())),
                    file_size: Set(file.map(|f| f.size as i64)),
                    media_type: Set(file.map(|f| f.media_type.clone())),
                    projected_bytes: Set(size as i64),
                };
                db!(item::Entity::insert(active)
                    .on_conflict(
                        OnConflict::columns([
                            item::Column::AppId,
                            item::Column::WorkspaceId,
                            item::Column::ItemId,
                        ])
                        .update_columns([
                            item::Column::Kind,
                            item::Column::Title,
                            item::Column::Properties,
                            item::Column::BodyRef,
                            item::Column::Alive,
                            item::Column::FileHash,
                            item::Column::FileSize,
                            item::Column::MediaType,
                            item::Column::ProjectedBytes,
                        ])
                        .to_owned()
                    )
                    .exec_without_returning(tx))?;
                if let Some(file) = file {
                    if let Some(local) = db!(local_file::Entity::find_by_id(pk).one(tx))? {
                        if local.hash != file.hash {
                            // Selection belongs to the Item, but verified bytes belong to one content revision.
                            let mut active: local_file::ActiveModel = local.into();
                            active.hash = Set(file.hash.clone());
                            active.status = Set("missing".into());
                            active.verified_bytes = Set(0);
                            db!(active.update(tx))?;
                        }
                    }
                }
            }
        }
    }
    for id in dirty.edges {
        let pk = (key.app_id.clone(), key.workspace_id.clone(), id.to_string());
        let old = db!(edge::Entity::find_by_id(pk.clone()).one(tx))?;
        row.projection_bytes -= old.as_ref().map_or(0, |v| v.projected_bytes);
        match crdt::read_edge(&graph, id)? {
            None => {
                if old.is_some() {
                    row.edge_records -= 1;
                }
                db!(edge::Entity::delete_by_id(pk).exec(tx))?;
            }
            Some(value) => {
                if old.is_none() {
                    row.edge_records += 1;
                }
                let properties = crdt::properties_json(&value.properties)?;
                let position = crdt::position(&value.position)
                    .map_err(|_| ItemError::Schema)?
                    .as_bytes()
                    .to_vec();
                let position_prefix = crdt::position_prefix(&position);
                let edge_sort = crdt::edge_sort(id);
                let size = (properties.len()
                    + position.len()
                    + position_prefix.len()
                    + edge_sort.len()
                    + 192) as i64;
                row.projection_bytes += size;
                db!(edge::Entity::insert(edge::ActiveModel {
                    app_id: Set(key.app_id.clone()),
                    workspace_id: Set(key.workspace_id.clone()),
                    edge_id: Set(value.id),
                    parent_id: Set(value.parent),
                    child_id: Set(value.child),
                    position: Set(position),
                    position_prefix: Set(position_prefix),
                    edge_sort: Set(edge_sort),
                    alive: Set(value.alive),
                    visible: Set(value.visible),
                    properties: Set(properties),
                    projected_bytes: Set(size),
                })
                .on_conflict(
                    OnConflict::columns([
                        edge::Column::AppId,
                        edge::Column::WorkspaceId,
                        edge::Column::EdgeId
                    ])
                    .update_columns([
                        edge::Column::ParentId,
                        edge::Column::ChildId,
                        edge::Column::Position,
                        edge::Column::PositionPrefix,
                        edge::Column::EdgeSort,
                        edge::Column::Alive,
                        edge::Column::Visible,
                        edge::Column::Properties,
                        edge::Column::ProjectedBytes
                    ])
                    .to_owned()
                )
                .exec_without_returning(tx))?;
            }
        }
    }
    row.item_count = graph.node_count() as i64;
    row.edge_count = graph.edge_count() as i64;
    if row.item_records < 0 || row.edge_records < 0 || row.projection_bytes < 0 {
        return Err(ItemError::Schema);
    }
    if row.item_records as usize > MAX_SPACE_ITEMS
        || row.edge_records as usize > MAX_SPACE_EDGES
        || row.projection_bytes as usize > MAX_SPACE_PROJECTION_BYTES
    {
        return Err(ItemError::Capacity);
    }
    Ok(())
}

pub(super) async fn clear(tx: &DatabaseTransaction, key: &ItemSpaceKey) -> ItemResult<()> {
    db!(edge::Entity::delete_many()
        .filter(edge::Column::AppId.eq(&key.app_id))
        .filter(edge::Column::WorkspaceId.eq(&key.workspace_id))
        .exec(tx))?;
    db!(item::Entity::delete_many()
        .filter(item::Column::AppId.eq(&key.app_id))
        .filter(item::Column::WorkspaceId.eq(&key.workspace_id))
        .exec(tx))?;
    Ok(())
}
