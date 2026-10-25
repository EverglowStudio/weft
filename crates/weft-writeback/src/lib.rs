//! Node-local SQLite and native-disk writeback for fixed canonical file opens.
//! Dirty bytes are never download-cache data or provider jobs. Publication
//! composes `weft-mount-catalog` catalog and `weft-storage` SetFile/Ready with the local pending-sync fact.
#![cfg(unix)]

#[cfg(test)]
mod contracts;
mod disk;
mod entities;
mod error;
#[cfg(test)]
mod fault;
mod journal;
mod obligations;
mod pins;
mod publish;
mod runtime;
mod schema;
mod source;
mod types;
mod worker;

pub use error::{Error, Result};
pub use obligations::{
    FileObligation, ObligationRole, SessionObligations, file_obligation, session_obligations,
};
pub use pins::DirtyPin;
pub use runtime::{Task, WriteHandle, Writeback};
pub use schema::{SchemaState, create_schema, schema_state, validate_schema};
pub use source::Source;
pub use types::{
    Limits, MAX_PAGE, MAX_WRITE_BYTES, MutationReceipt, OpenWrite, PendingVersion, Phase, Progress,
    QUEUE_CAPACITY, Snapshot,
};
pub use weft_core::CancellationToken;
pub use weft_mount_catalog::FileReceipt;
