use std::{io, sync::Arc};
use weft_core::files::FileError;

#[derive(Clone, Debug, thiserror::Error)]
pub enum CacheError {
    #[error("cache or reader is closing or closed")]
    Closed,
    #[error("cache admission or disk capacity exhausted")]
    Busy,
    #[error("cache read cancelled after owned work drained")]
    Cancelled,
    #[error("invalid cache input: {0}")]
    Invalid(&'static str),
    #[error("cache integrity: {0}")]
    Integrity(&'static str),
    #[error("cache I/O: {0}")]
    Io(#[source] Arc<io::Error>),
    #[error("cache source: {0}")]
    Source(#[source] Arc<FileError>),
    #[error("cache worker failed")]
    Worker,
    #[error("cache HTTP status {0}")]
    Http(u16),
}

pub type CacheResult<T> = Result<T, CacheError>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExactEviction {
    pub blocks: u32,
    /// Exact length of the records removed, including their headers.
    pub bytes: u64,
    /// Observed filesystem allocation for records without another hard link.
    pub allocated_bytes: u64,
    pub externally_linked_blocks: u32,
    /// Observed filesystem allocation retained through other hard links.
    pub externally_linked_bytes: u64,
    pub more: bool,
}

impl From<io::Error> for CacheError {
    fn from(error: io::Error) -> Self {
        Self::Io(Arc::new(error))
    }
}

impl From<FileError> for CacheError {
    fn from(error: FileError) -> Self {
        match error {
            FileError::Io(error) => error.into(),
            FileError::Invalid(reason) => Self::Invalid(reason),
            FileError::Integrity(reason) => Self::Integrity(reason),
            FileError::Busy => Self::Busy,
            FileError::Cancelled => Self::Cancelled,
            error => Self::Source(Arc::new(error)),
        }
    }
}

impl CacheError {
    /// A scoped Identify failed before a file RPC. The read is denied; a new
    /// cold read can retry without retiring local readers or the mount.
    pub fn peer_identity_failure(&self) -> Option<weft_core::peer::RouteError> {
        use std::error::Error;
        let Self::Source(source) = self else {
            return None;
        };
        let FileError::Remote(error) = source.as_ref() else {
            return None;
        };
        error
            .source()?
            .downcast_ref::<crate::peer::IdentifyFailure>()
            .map(|failure| failure.0)
    }

    /// The authenticated peer does not currently serve this fixed hash.
    /// Keep the error on the read so the same reader can retry after publication.
    pub fn remote_file_missing(&self) -> bool {
        match self {
            Self::Source(source) => matches!(
                source.as_ref(),
                FileError::Remote(error) if error.code == weft_core::ErrorCode::NotFound
            ),
            Self::Http(status) => *status == http::StatusCode::NOT_FOUND.as_u16(),
            _ => false,
        }
    }

    pub(crate) fn retained(&self) -> bool {
        !matches!(self, Self::Cancelled | Self::Busy | Self::Closed)
            && self.peer_identity_failure().is_none()
            && !self.remote_file_missing()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Priority {
    Foreground,
    Prefetch,
    Background,
}

impl Priority {
    pub(crate) fn index(self) -> usize {
        self as usize
    }
    pub(crate) fn capacity(self) -> usize {
        match self {
            Self::Foreground => 32,
            Self::Prefetch | Self::Background => 16,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct CacheLimits {
    /// Sum of owned cache record lengths, including headers; filesystem overhead is separate.
    pub disk_bytes: u64,
    /// Charged until the last coalesced ReadBuffer is dropped, including worker scratch allowance.
    pub resident_bytes: u64,
    /// Bounds the in-memory block index and recovery directory traversal.
    pub blocks: usize,
}

impl Default for CacheLimits {
    fn default() -> Self {
        Self {
            disk_bytes: 2 * 1024 * 1024 * 1024,
            resident_bytes: 8 * 1024 * 1024,
            blocks: 8192,
        }
    }
}

impl CacheLimits {
    pub(crate) fn validate(self) -> CacheResult<()> {
        if self.disk_bytes < super::READ_RESERVATION
            || self.resident_bytes < 4 * super::READ_RESERVATION
            || self.blocks == 0
            || self.blocks > 65_536
        {
            return Err(CacheError::Invalid("cache limits"));
        }
        Ok(())
    }
}

/// Recorded cache coverage, never a published CAS Ready receipt. Reads reverify stored payloads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheCoverage {
    pub cached_bytes: u64,
    pub contiguous_bytes: u64,
    pub cached_blocks: usize,
    pub all_blocks_cached: bool,
}

#[derive(Clone, Debug, Default)]
pub struct CacheSnapshot {
    pub closing: bool,
    pub requests: usize,
    pub in_flight: usize,
    pub resident_bytes: u64,
    pub pins: usize,
    pub disk_bytes: u64,
    pub cached_blocks: usize,
    pub error: Option<CacheError>,
}
