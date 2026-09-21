//! Lazy graph occurrences and a node-local, transactional applied mount catalog.
//!
//! This crate performs no mount syscalls, byte I/O, or background work. Submit
//! repository operations to the existing storage Owner and drain that Owner
//! before closing its Store. Publication callbacks use a fresh transaction;
//! never retain a transaction while issuing a syscall that needs that callback.

#![cfg(not(target_arch = "wasm32"))]

mod active;
mod catalog;
mod entities;
mod error;
mod file_commit;
mod graph;
mod incarnation;
mod mutations;
mod name_bindings;
mod names;
mod native;
mod native_types;
mod publication;
mod schema;
mod sql;
mod staging;
mod types;

pub use active::{ActiveEntries, EntryLease, OpenFile};
pub use catalog::CatalogStore;
pub use error::{CallbackObsoleteReason, CatalogError, CatalogResult};
pub use names::{normalize_name, temporary_name, temporary_operation};
pub use native_types::*;
pub use types::*;

#[cfg(test)]
mod tests;
