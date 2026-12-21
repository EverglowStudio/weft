//! Native CAS with bounded manifest pages, verified reads and resumable durable transfers.
//! Objects use `objects/aa/bb/hash`; WEFTFL02 tables use `manifests/aa/bb/hash`.
//! Resumable bytes/tables live under `progress/aa/bb/`, and imports use `staging/`.
//! Readers resolve current-layout paths. Offline adoption accepts one explicitly named immutable source.
//! No object GC runs here.
//! The caller exclusively owns the storage directory; identifiers are BLAKE3 hashes, never remote filenames.
//! Call synchronous file methods on a native blocking worker.

#![cfg(not(target_arch = "wasm32"))]

mod activity;
mod disk;
mod layout;
mod manifest;
mod network;
mod offline;
mod owned;
mod reader;
mod recovery;
mod release;
mod transfer;

#[cfg(test)]
mod release_tests;

pub use activity::FileActivity;
pub use disk::{FileStore, FileWriterFence};
pub use layout::FileLock;
#[cfg(unix)]
pub use layout::open_regular_nofollow;
pub use manifest::{Manifest, ManifestPage};
pub type FileManifest = Manifest;
pub use network::{
    FileAuthorizer, FileClient, FileHandler, FileRemote, FileScopeAuthorizer, ScopedFileSource,
    fixed_file_remote, handler_with_http_authorized, handler_with_http_scoped_authorized, service,
    service_from_handler, service_with_http,
};
pub use offline::check_ready_read_only;
#[cfg(unix)]
pub use offline::{Adoption, check_manifest_read_only, write_manifest_from_object};
pub use owned::{OwnedFile, OwnedFileWriter};
pub use reader::FileReader;
pub use recovery::{HeldRecoveryGuard, RecoveredFile, RecoveryAllocation, RecoveryState};
pub use release::{ExactFileState, ExactReleaseGuard, FileUse, ReleaseStage, RemovedFile};
pub use transfer::{Transfer, TransferPhase, TransferState};

use connectrpc::ConnectError;
use rust_runtime::CancellationToken;
use std::io;

pub const CHUNK_SIZE: usize = 256 * 1024;
pub const MAX_FILE_SIZE: u64 = crate::file_reads::MAX_FILE_SIZE;
pub const MAX_MANIFEST_PAGE_CHUNKS: usize = 256;
pub const DOWNLOAD_CONCURRENCY: usize = 8;
pub const CHECKPOINT_BYTES: u64 = 4 * 1024 * 1024;
pub const MAX_MESSAGE_SIZE: usize = CHUNK_SIZE + 1024;

#[derive(Debug, thiserror::Error)]
pub enum FileError {
    #[error("file I/O: {0}")]
    Io(#[from] io::Error),
    #[error("invalid file: {0}")]
    Invalid(&'static str),
    #[error("file integrity check failed: {0}")]
    Integrity(&'static str),
    #[error("the file store has a conflicting user or writer")]
    Busy,
    #[error("CAS writer epoch is fenced")]
    Fenced,
    #[error("exact file release at {stage:?} ({state:?}): {source}")]
    Release {
        stage: ReleaseStage,
        state: ExactFileState,
        #[source]
        source: Box<FileError>,
    },
    #[error("file operation cancelled; verified partial bytes retained")]
    Cancelled,
    #[error("file RPC: {0}")]
    Remote(#[from] ConnectError),
    #[error("file task: {0}")]
    Task(#[from] rust_runtime::TaskError),
    #[error("file worker: {0}")]
    Worker(#[from] tokio::task::JoinError),
}
pub type FileResult<T> = Result<T, FileError>;

pub(crate) fn validate_hash(hash: &str) -> FileResult<()> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(FileError::Invalid(
            "hash must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

fn check_cancelled(stop: &CancellationToken) -> FileResult<()> {
    if stop.is_cancelled() {
        Err(FileError::Cancelled)
    } else {
        Ok(())
    }
}

fn chunk_offset(index: u64) -> FileResult<u64> {
    index
        .checked_mul(CHUNK_SIZE as u64)
        .ok_or(FileError::Invalid("chunk offset overflow"))
}
