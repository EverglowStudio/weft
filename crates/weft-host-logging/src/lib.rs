//! Native host-owned tracing output. Logging is diagnostic, never a business receipt.
#![cfg(not(target_arch = "wasm32"))]
#![forbid(unsafe_code)]

mod control;
mod file;
mod record;

pub use control::{Counts, Failure, InitError, Logging, Observer, Status};
pub use file::{ACTIVE_FILE, HISTORY_FILES, MAX_FILE_BYTES, OutputError};
pub use record::{MAX_ERROR_DEPTH, MAX_FIELD_BYTES, MAX_FIELDS, MAX_RECORD_BYTES};

/// Waiting complete records, in addition to one record being written.
pub const QUEUE_CAPACITY: usize = 1024;
/// Maximum UTF-8 bytes in a runtime target/level configuration.
pub const MAX_FILTER_BYTES: usize = 4096;

/// A host-generated correlation ID. Creating one neither logs nor acknowledges an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ErrorId(uuid::Uuid);

impl ErrorId {
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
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

#[cfg(test)]
mod tests;
