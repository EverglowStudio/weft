//! Lazy graph occurrences and a node-local, transactional applied mount catalog.
//!
//! This crate performs no mount syscalls, byte I/O, or background work. Submit
//! short repository operations to the existing storage Owner and drain that
//! Owner before closing its Store. Preparing materialized views calls the product outside
//! Owner storage closures and catalog transactions. Publication callbacks use a fresh transaction;
//! never retain a transaction while issuing a syscall that needs that callback.

#![cfg(not(target_arch = "wasm32"))]

mod active;
mod catalog;
mod derived;
mod derived_types;
mod entities;
mod error;
mod file_commit;
mod generation;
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
pub use derived::MAX_DERIVED_GENERATIONS;
pub use derived::live::{
    DIRECTORY_ALIAS_ROOT_MASK, DeferredLiveChanges, FIRST_DIRECTORY_ALIAS, LiveChange,
    LiveChangeKind,
};
pub use derived::retirement::RETIRING_BATCH_LIMIT;
pub use derived::shared::shared_occurrence_ordinal;
pub use derived_types::*;
pub use error::{CallbackObsoleteReason, CatalogError, CatalogResult, DirectoryPageError};
pub use generation::{
    DerivedPlanIdentity, FrozenGeneration, FrozenNode, FrozenNodeKind, GenerationExecution,
    GenerationPublication, GenerationPublicationPhase, GenerationRootRef, GenerationStep,
    GenerationSwitch, MAX_GENERATION_NODES, generation_target,
};
pub use names::{normalize_name, temporary_name, temporary_operation};
pub use native_types::*;
pub use types::*;

#[cfg(test)]
mod tests;
