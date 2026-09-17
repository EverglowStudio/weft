//! Shared persistence independent of Connect, UniFFI, and the UI.
//! Native targets use async SeaORM and browsers use the official sync variant; entities, transactions, and queries share one implementation.
extern crate sea_orm;

#[cfg(target_arch = "wasm32")]
mod browser;
mod changes;
pub mod documents;
mod entities;
pub mod jobs;
pub mod pairings;
pub mod replica;
mod repository;

pub use changes::Changes;
pub use replica::{JournalEntry, ReplicaOperation, ReplicaPage, ReplicaSnapshot};
pub use repository::{Snapshot, Store, StoreError};
