//! Durable native ingest claims, discovery frontiers and publication intents.
//! No provider transport, credentials, worker loop or simulated work lives here.
#[cfg(not(target_arch = "wasm32"))]
mod compact;
mod entities;
#[cfg(not(target_arch = "wasm32"))]
mod file_obligations;
#[cfg(not(target_arch = "wasm32"))]
mod ledger;
pub(crate) mod offline;
#[cfg(not(target_arch = "wasm32"))]
mod placements;
#[cfg(not(target_arch = "wasm32"))]
mod publication;
mod records;
#[cfg(not(target_arch = "wasm32"))]
pub use file_obligations::*;
#[cfg(not(target_arch = "wasm32"))]
mod recovery;
mod schema;
#[cfg(not(target_arch = "wasm32"))]
mod store;
#[cfg(not(target_arch = "wasm32"))]
mod targets;
mod types;

pub use schema::{create_schema, validate_schema};
#[cfg(not(target_arch = "wasm32"))]
pub use store::{ClaimInspection, JobStore, validate_lease};
pub use types::*;
