//! Shared persistence independent of Connect, UniFFI, and the UI.
//! Native targets use async SeaORM and browsers use the official sync variant; entities, transactions, and queries share one implementation.
pub extern crate sea_orm;

pub mod account_private;
#[cfg(target_arch = "wasm32")]
mod browser;
mod changes;
mod database_error;
mod entities;
mod file_lifecycle;
pub mod items;
pub mod jobs;
pub mod ledger;
mod offline;
pub mod pairings;
pub mod relay;
mod repository;
pub mod routes;
pub mod schema;

pub use changes::{Changes, notify_changed};
pub use database_error::{DatabaseBackend, DatabaseCategory, DatabaseCode, DatabaseError};
pub use file_lifecycle::lock_file_lifecycle;
pub use offline::{OfflineCheck, OfflineFileCursor, OfflineReadyFile, OfflineReadyPage};
pub use repository::{Store, StoreError};
