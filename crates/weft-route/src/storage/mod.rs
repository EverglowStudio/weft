//! Node-local route catalog and durable attempt fencing on the existing Store.
mod entities;
mod persistence;
mod types;
pub use persistence::{RouteStore, ensure_schema, validate_schema};
pub use types::*;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
