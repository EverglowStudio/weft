//! Workspace-scoped Items backed by a native Loro graph and incremental SQL projections.
mod body;
mod cache;
mod crdt;
mod entities;
mod persistence;
mod projection;
mod queries;
mod schema;
mod types;
pub(crate) use body::BodyCache;
pub(crate) use cache::ItemCache;
pub use schema::{create_schema, validate_schema};
pub use types::*;

#[cfg(test)]
mod tests;
