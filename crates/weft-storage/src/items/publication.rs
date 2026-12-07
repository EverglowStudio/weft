use super::{crdt, *};
#[cfg(not(target_arch = "wasm32"))]
use super::{
    entities::{edge, item},
    persistence, queries,
};

/// Read one already applied native batch in a publication transaction or read snapshot.
#[cfg(not(target_arch = "wasm32"))]
pub async fn applied_publication_manifest(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    batch_id: &str,
) -> ItemResult<Option<ItemManifest>> {
    use super::entities::operation::Column;
    crdt::node_id(batch_id)?;
    db!(persistence::operations(key)
        .filter(Column::BatchId.eq(batch_id))
        .filter(Column::Durable.eq(true))
        .filter(Column::Applied.eq(true))
        .filter(Column::Manifest.is_not_null())
        .one(tx))?
    .as_ref()
    .map(persistence::manifest)
    .transpose()
}
#[cfg(not(target_arch = "wasm32"))]
use crate::repository::db;
#[cfg(not(target_arch = "wasm32"))]
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect,
    sea_query::{Alias, Expr, Query},
};

pub fn validate_publication_file(file: &ItemFile) -> ItemResult<()> {
    crdt::validate_file(file)
}
#[cfg(not(target_arch = "wasm32"))]
pub fn publication_name(name: &str) -> ItemResult<String> {
    crdt::name(name)
}
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_state(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<ItemSpaceState> {
    crdt::validate_key(key)?;
    persistence::state(&persistence::lock_space(tx, key).await?)
}

/// Lock and validate an existing Item space in the caller's transaction without
/// creating an absent space row. Returns `Err(ItemError::RebuildRequired)` when
/// the space is fenced for projection rebuild.
#[cfg(not(target_arch = "wasm32"))]
pub async fn lock_existing_publication_space(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<Option<ItemSpaceState>> {
    crdt::validate_key(key)?;
    persistence::lock_existing_space(tx, key)
        .await?
        .as_ref()
        .map(persistence::state)
        .transpose()
}
/// Only called after publication_state, on that same transaction.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_item(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<Item>> {
    crdt::node_id(id)?;
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(None);
    };
    db!(item::Entity::find()
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(id)?))
        .one(tx))?
    .map(queries::item_value)
    .transpose()
}
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edge(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<ItemEdge>> {
    crdt::node_id(id)?;
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(None);
    };
    let Some(row) = db!(edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .filter(edge::Column::EdgeId.eq(physical_keys::uuid_bytes(id)?))
        .one(tx))?
    else {
        return Ok(None);
    };
    projected_edge(tx, space_id, row).await.map(Some)
}

/// Read retained outgoing assertions under the space lock. Hidden edges and
/// their actual endpoint visibility are included. Continue after the last ID.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_from(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    retained_edges(tx, key, Some(parent), relation, None, after, limit).await
}

/// Read retained incoming assertions for a relation, in edge ID order.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_to(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    child: &str,
    relation: &str,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    retained_edges(tx, key, None, relation, Some(child), after, limit).await
}

/// Retained assertions between two exact endpoints, including hidden bindings.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_between(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    child: &str,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    retained_edges(tx, key, Some(parent), relation, Some(child), after, limit).await
}

#[cfg(not(target_arch = "wasm32"))]
async fn retained_edges(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: Option<&str>,
    relation: &str,
    child: Option<&str>,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(Vec::new());
    };
    let Some(relation) = physical_keys::find_name(tx, space_id, relation).await? else {
        return Ok(Vec::new());
    };
    let mut query = edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .filter(edge::Column::RelationId.eq(relation))
        .order_by_asc(edge::Column::EdgeId)
        .limit(u64::from(limit));
    if let Some(parent) = parent {
        query = query.filter(edge::Column::ParentId.eq(physical_keys::uuid_bytes(parent)?));
    }
    if let Some(child) = child {
        query = query.filter(edge::Column::ChildId.eq(physical_keys::uuid_bytes(child)?));
    }
    if let Some(after) = after {
        query = query.filter(edge::Column::EdgeId.gt(physical_keys::uuid_bytes(after)?));
    }
    let rows = db!(query.all(tx))?;
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(projected_edge(tx, space_id, row).await?);
    }
    Ok(result)
}

/// Complete incident assertions, including hidden and tombstoned ones. The
/// caller holds the lifecycle fence. Capacity is a refusal, never a partial list.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_touching(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    crdt::validate_key(key)?;
    let id = physical_keys::uuid_bytes(id)?;
    if !(1..=MAX_ITEM_MUTATIONS as u32).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(Vec::new());
    };
    let Some(local_id) = db!(item::Entity::find()
        .select_only()
        .column(item::Column::LocalId)
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(id))
        .into_tuple::<i64>()
        .one(tx))?
    else {
        return Ok(Vec::new());
    };
    let rows = db!(edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .filter(
            Condition::any()
                .add(edge::Column::ParentKey.eq(local_id))
                .add(edge::Column::ChildKey.eq(local_id))
        )
        .limit(u64::from(limit) + 1)
        .all(tx))?;
    if rows.len() > limit as usize {
        return Err(ItemError::Capacity);
    }
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(projected_edge(tx, space_id, row).await?);
    }
    Ok(result)
}

#[cfg(not(target_arch = "wasm32"))]
async fn projected_edge(
    tx: &DatabaseTransaction,
    space_id: i64,
    row: edge::Model,
) -> ItemResult<ItemEdge> {
    let parent_id = physical_keys::uuid_string(&row.parent_id)?;
    let child_id = physical_keys::uuid_string(&row.child_id)?;
    let live_endpoints = db!(item::Entity::find()
        .select_only()
        .column(item::Column::LocalId)
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::LocalId.is_in([row.parent_key, row.child_key]))
        .filter(item::Column::Alive.eq(true))
        .into_tuple::<i64>()
        .all(tx))?;
    let relation = db!(tx.query_one(Query::select().expr_as(
        physical_keys::name_value(Expr::val(row.relation_id)),
        Alias::new("relation")
    )))?
    .ok_or(ItemError::Schema)?
    .try_get("", "relation")?;
    let properties: ItemProperties =
        serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties, MAX_ITEM_SHARD_BYTES)?;
    Ok(ItemEdge {
        id: physical_keys::uuid_string(&row.edge_id)?,
        parent: parent_id,
        child: child_id,
        relation,
        types: serde_json::from_str(&row.types).map_err(|_| ItemError::Schema)?,
        name: row.name,
        position: crdt::position_bytes(row.position)
            .map_err(|_| ItemError::Schema)?
            .to_string(),
        alive: row.alive,
        visible: row.alive
            && live_endpoints.contains(&row.parent_key)
            && live_endpoints.contains(&row.child_key),
        properties,
    })
}

/// Cache updates produced by a caller-owned publication transaction.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
pub struct CommittedItems(Vec<persistence::Committed>);

#[cfg(not(target_arch = "wasm32"))]
impl crate::Store {
    pub async fn item_mutate_for_publish(
        &self,
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        command_id: &str,
        version: &[ItemPeerVersion],
        mutations: &[ItemMutation],
    ) -> ItemResult<(ItemMutationResult, CommittedItems)> {
        let (result, committed) = self
            .mutate_items(tx, space, command_id, Some(version), mutations, true)
            .await?;
        Ok((result, CommittedItems(committed)))
    }

    /// Publish cache entries only after the database commit has succeeded.
    pub fn publish_committed_items(&self, space: &ItemSpaceKey, committed: CommittedItems) {
        if !committed.0.is_empty() {
            self.publish_items(space, committed.0);
        }
    }
}
