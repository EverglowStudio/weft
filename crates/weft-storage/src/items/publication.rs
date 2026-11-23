use super::{crdt, *};
#[cfg(not(target_arch = "wasm32"))]
use super::{
    entities::{edge, item},
    persistence, queries,
};
#[cfg(not(target_arch = "wasm32"))]
use crate::repository::db;
#[cfg(not(target_arch = "wasm32"))]
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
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
    let parent_id = physical_keys::uuid_string(&row.parent_id)?;
    let child_id = physical_keys::uuid_string(&row.child_id)?;
    let parent = publication_item(tx, key, &parent_id).await?;
    let child = publication_item(tx, key, &child_id).await?;
    let relation = db!(tx.query_one(Query::select().expr_as(
        physical_keys::name_value(Expr::val(row.relation_id)),
        Alias::new("relation")
    )))?
    .ok_or(ItemError::Schema)?
    .try_get("", "relation")?;
    let properties: ItemProperties =
        serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties, MAX_ITEM_SHARD_BYTES)?;
    Ok(Some(ItemEdge {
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
            && parent.is_some_and(|p| p.summary.alive)
            && child.is_some_and(|c| c.summary.alive),
        properties,
    }))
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
