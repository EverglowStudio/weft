//! Isolated organization-sharding experiment. This is not the production Item repository.
mod cache;
mod crdt;
pub mod entities;
mod metrics;
mod mutation;
mod projection;
mod queries;
mod schema;
mod store;
mod sync;
mod types;
mod wire;

pub use store::Store;
pub use types::*;
pub use wire::{Envelope, Fragment, Manifest, Part};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("database operation failed: {0}")]
    Database(#[from] sea_orm::DbErr),
    #[error("invalid data: {0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("identity or operation conflict: {0}")]
    Conflict(String),
    #[error("budget exceeded: {0}")]
    Budget(&'static str),
    #[error("CRDT operation failed: {0}")]
    Crdt(String),
    #[error("serialization failed: {0}")]
    Json(#[from] serde_json::Error),
    #[error("I/O failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("injected rollback")]
    Injected,
}

pub(crate) fn crdt_error(error: impl std::fmt::Display) -> Error {
    Error::Crdt(error.to_string())
}
