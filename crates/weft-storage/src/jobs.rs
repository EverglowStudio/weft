//! Durable native ingest claims, discovery frontiers and publication intents.
//! No provider transport, credentials, worker loop or simulated work lives here.
mod entities;
#[cfg(not(target_arch = "wasm32"))]
mod placements;
mod schema;
#[cfg(not(target_arch = "wasm32"))]
mod store;
#[cfg(not(target_arch = "wasm32"))]
mod targets;
mod types;

pub use schema::{create_schema, validate_schema};
#[cfg(not(target_arch = "wasm32"))]
pub use store::{JobStore, validate_lease};
pub use types::*;
