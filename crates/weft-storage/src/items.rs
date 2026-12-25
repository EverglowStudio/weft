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
