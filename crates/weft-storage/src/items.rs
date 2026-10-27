//! Workspace-scoped Items backed by UUID-sharded native Loro graphs and incremental SQL projections.
pub mod apply_timing;
mod body;
mod cache;
mod crdt;
mod entities;
mod graph_index;
mod graph_queries;
mod graph_schema;
mod mutation;
mod ordering;
mod organization_types;
mod persistence;
mod projection;
mod properties;
mod publication;
pub(crate) use publication::*;
#[cfg(not(target_arch = "wasm32"))]
mod file_obligations;
mod queries;
#[cfg(not(target_arch = "wasm32"))]
pub use file_obligations::*;
mod graph_types;
mod rebuild;
mod schema;
mod transport;
mod types;
pub(crate) use body::BodyCache;
pub(crate) use cache::ItemCache;
pub use graph_types::*;
pub use organization_types::*;
pub use schema::{create_schema, validate_schema};
pub use types::*;

#[cfg(test)]
mod tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod transport_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod idle_state_contracts;
