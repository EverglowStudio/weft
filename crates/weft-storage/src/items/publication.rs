use super::{crdt, *};
#[cfg(not(target_arch = "wasm32"))]
use super::{
    entities::{edge, item},
    persistence, queries,
};
#[cfg(not(target_arch = "wasm32"))]
use crate::repository::db;
#[cfg(not(target_arch = "wasm32"))]
use sea_orm::{DatabaseTransaction, EntityTrait};

pub(crate) fn validate_publication_file(file: &ItemFile) -> ItemResult<()> {
    crdt::validate_file(file)
}
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn publication_name(name: &str) -> ItemResult<String> {
    crdt::name(name)
}
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn publication_state(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<ItemSpaceState> {
    crdt::validate_key(key)?;
    persistence::state(&persistence::lock_space(tx, key).await?)
}
/// Only called after publication_state, on that same transaction.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn publication_item(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<Item>> {
    crdt::node_id(id)?;
    db!(
        item::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone(), id.to_owned()))
            .one(tx)
    )?
    .map(queries::item_value)
    .transpose()
}
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn publication_edge(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<ItemEdge>> {
    crdt::node_id(id)?;
    let Some(row) = db!(edge::Entity::find_by_id((
        key.app_id.clone(),
        key.workspace_id.clone(),
        id.to_owned()
    ))
    .one(tx))?
    else {
        return Ok(None);
    };
    let parent = publication_item(tx, key, &row.parent_id).await?;
    let child = publication_item(tx, key, &row.child_id).await?;
    let properties: ItemProperties =
        serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties)?;
    Ok(Some(ItemEdge {
        id: row.edge_id,
        parent: row.parent_id,
        child: row.child_id,
        relation: row.relation,
        types: serde_json::from_str(&row.types).map_err(|_| ItemError::Schema)?,
        name: row.name,
        position: loro::GraphPosition::try_from_bytes(row.position)
            .map_err(|_| ItemError::Schema)?
            .to_string(),
        alive: row.alive,
        visible: row.alive
            && parent.is_some_and(|p| p.summary.alive)
            && child.is_some_and(|c| c.summary.alive),
        properties,
    }))
}
