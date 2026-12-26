//! Native host-owned tracing output. Logging is diagnostic, never a business receipt.
#![forbid(unsafe_code)]

#[cfg(not(target_arch = "wasm32"))]
mod control;
#[cfg(not(target_arch = "wasm32"))]
mod file;
#[cfg(not(target_arch = "wasm32"))]
mod record;

#[cfg(not(target_arch = "wasm32"))]
pub use control::{Counts, Failure, InitError, InstallCleanup, Logging, Observer, Status};
#[cfg(not(target_arch = "wasm32"))]
pub use file::{ACTIVE_FILE, HISTORY_FILES, MAX_FILE_BYTES, OutputError};
#[cfg(not(target_arch = "wasm32"))]
pub use record::{MAX_FIELDS, MAX_RECORD_BYTES};

mod ring;
pub use ring::{
    ClientLogEntry, ClientLogExport, ClientLogRing, ClientLogRingLayer, ClientLogSnapshot,
    DEFAULT_NATIVE_RING_BYTES, DEFAULT_RING_MAX_ENTRIES, DEFAULT_WASM_RING_BYTES,
};
#[cfg(target_arch = "wasm32")]
pub use ring::MAX_FIELDS;

pub mod diagnostic;
pub use diagnostic::{FfiErrorKind, MAX_ERROR_DEPTH, MAX_FIELD_BYTES};

/// Waiting complete records, in addition to one record being written.
pub const QUEUE_CAPACITY: usize = 1024;
/// Maximum UTF-8 bytes in a runtime target/level configuration.
pub const MAX_FILTER_BYTES: usize = 4096;

/// A host-generated correlation ID. Creating one neither logs nor acknowledges an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ErrorId(uuid::Uuid);

impl ErrorId {
    pub fn new() -> Self {
        Self(uuid::Uuid::now_v7())
    }
}

impl Default for ErrorId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for ErrorId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
