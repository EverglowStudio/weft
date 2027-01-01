//! Workspace-scoped Items backed by UUID-sharded native Loro graphs and incremental SQL projections.
pub mod apply_timing;
mod body;
mod bulk_insert;
mod cache;
mod change_summary;
pub use change_summary::*;
mod command;
pub use command::{
    ApplyItemIntent, ApplyItems, ItemCommandIntent, ItemIntentResult,
    MAX_ITEM_INTENT_OUTCOME_BYTES, QueryItemIntent, item_applied_command_read_version,
};
mod crdt;
mod date_queries;
mod date_types;
mod eav;
mod entities;
mod graph_index;
mod graph_queries;
pub(crate) use graph_queries::begin_item_read_snapshot;
mod graph_schema;
mod mutation;
mod ordering;
mod organization_types;
mod path_leaf;
mod persistence;
pub(crate) mod physical_keys;
mod projection;
mod properties;
mod property_read_types;
mod property_reads;
mod value_lookup;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod value_lookup_tests;
pub use property_read_types::*;
mod query_page_types;
pub use query_page_types::*;
#[cfg(not(target_arch = "wasm32"))]
mod file_obligations;
pub mod publication;
mod queries;
mod query_dsl;
mod query_source;
#[cfg(not(target_arch = "wasm32"))]
pub use file_obligations::*;
mod graph_types;
mod rebuild;
mod schema;
mod selection_queries;
mod selection_types;
mod source_path_queries;
mod source_path_types;
mod transport;
mod types;
pub(crate) use body::BodyCache;
pub(crate) use cache::ItemCache;
pub use date_types::*;
pub use graph_types::*;
pub use organization_types::*;
pub use schema::{MOUNT_EDGE_INDEXES, create_schema, validate_schema};
pub use selection_types::*;
pub use source_path_types::*;
pub use types::*;

#[cfg(test)]
mod tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod transport_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod idle_state_contracts;

/// Validate a persisted external UUID and return its current projection key.
pub fn validate_uuid_bytes(value: &str) -> ItemResult<Vec<u8>> {
    physical_keys::uuid_bytes(value)
}

/// Return the local space key used by SQL projections, if the space exists.
pub async fn space_exists_in(
    db: &impl sea_orm::ConnectionTrait,
    key: &ItemSpaceKey,
) -> ItemResult<Option<i64>> {
    physical_keys::find_space(db, key).await
}

/// Resolve single-segment paths in request order in the caller's snapshot.
/// Returns None unless every property has an active value index. A missing
/// path inside the result means the index has no values for that property.
pub async fn indexed_property_paths_in(
    tx: &sea_orm::DatabaseTransaction,
    key: &ItemSpaceKey,
    properties: &[&str],
) -> ItemResult<Option<Vec<Option<i64>>>> {
    let Some(space_id) = space_exists_in(tx, key).await? else {
        return Ok(None);
    };
    let indexes = graph_schema::indexed_properties(&graph_schema::load_registry(tx, key).await?);
    if !properties.iter().all(|name| indexes.contains(*name)) {
        return Ok(None);
    }
    let mut paths = Vec::with_capacity(properties.len());
    for name in properties {
        paths.push(physical_keys::find_path(tx, space_id, &[(*name).to_owned()]).await?);
    }
    Ok(Some(paths))
}
