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

pub(crate) fn file_denied(error: &FileError) -> bool {
    matches!(error, FileError::Remote(error) if matches!(
        error.code, weft_core::ErrorCode::PermissionDenied | weft_core::ErrorCode::Unauthenticated
    ))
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

    /// A file RPC or final range response explicitly rejected access.
    /// Identity checks and transport outages have separate recovery rules.
    pub fn remote_file_denied(&self) -> bool {
        match self {
            Self::Source(source) => self.peer_identity_failure().is_none() && file_denied(source),
            Self::Http(401 | 403) => true,
            _ => false,
        }
    }

    /// The remote peer or transport was transiently unavailable or timed out.
    /// Keep the error on the read so the same reader and mount can recover.
    pub fn remote_unavailable(&self) -> bool {
        if self.peer_identity_failure().is_some() {
            return false;
        }
        match self {
            Self::Source(source) => matches!(
                source.as_ref(),
                FileError::Remote(error)
                    if matches!(
                        error.code,
                        weft_core::ErrorCode::Unavailable
                            | weft_core::ErrorCode::DeadlineExceeded
                            | weft_core::ErrorCode::ResourceExhausted
                            | weft_core::ErrorCode::Aborted
                            | weft_core::ErrorCode::Canceled
                    )
            ),
            Self::Http(status) => matches!(*status, 408 | 429 | 500 | 502 | 503 | 504),
            _ => false,
        }
    }

    /// The remote peer or transport request timed out.
    pub fn remote_timed_out(&self) -> bool {
        if self.peer_identity_failure().is_some() {
            return false;
        }
        match self {
            Self::Source(source) => matches!(
                source.as_ref(),
                FileError::Remote(error) if error.code == weft_core::ErrorCode::DeadlineExceeded
            ),
            Self::Http(status) => matches!(*status, 408 | 504),
            _ => false,
        }
    }

    pub(crate) fn retained(&self) -> bool {
        !matches!(self, Self::Cancelled | Self::Busy | Self::Closed)
            && self.peer_identity_failure().is_none()
            && !self.remote_file_missing()
            && !self.remote_file_denied()
            && !self.remote_unavailable()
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
            Self::Foreground => crate::MAX_FOREGROUND_REQUESTS,
            Self::Prefetch => crate::MAX_PREFETCH_REQUESTS,
            Self::Background => crate::MAX_BACKGROUND_REQUESTS,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
            resident_bytes: 32 * 1024 * 1024,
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

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::{ConnectError, ErrorCode, peer::RouteError};

    fn remote(code: ErrorCode) -> CacheError {
        CacheError::from(FileError::Remote(ConnectError::new(code, "synthetic")))
    }

    #[test]
    fn transient_remote_unavailable_is_not_retained() {
        for code in [
            ErrorCode::Unavailable,
            ErrorCode::DeadlineExceeded,
            ErrorCode::ResourceExhausted,
            ErrorCode::Aborted,
            ErrorCode::Canceled,
        ] {
            let error = remote(code);
            assert!(error.remote_unavailable(), "{code:?}");
            assert_eq!(
                error.remote_timed_out(),
                code == ErrorCode::DeadlineExceeded,
                "{code:?}"
            );
            assert!(!error.retained(), "{code:?}");
        }

        for status in [408, 429, 500, 502, 503, 504] {
            let error = CacheError::Http(status);
            assert!(error.remote_unavailable(), "HTTP {status}");
            assert_eq!(
                error.remote_timed_out(),
                matches!(status, 408 | 504),
                "HTTP {status}"
            );
            assert!(!error.retained(), "HTTP {status}");
        }
    }

    #[test]
    fn peer_identity_failures_keep_distinct_classification() {
        for (code, reason) in [
            (ErrorCode::Unavailable, RouteError::Unavailable),
            (ErrorCode::DeadlineExceeded, RouteError::Timeout),
            (ErrorCode::Unauthenticated, RouteError::Unauthenticated),
            (ErrorCode::PermissionDenied, RouteError::ScopeMismatch),
            (ErrorCode::PermissionDenied, RouteError::NodeMismatch),
            (ErrorCode::PermissionDenied, RouteError::GenerationMismatch),
        ] {
            let error = CacheError::from(FileError::Remote(
                ConnectError::new(code, "identify")
                    .with_source(crate::peer::IdentifyFailure(reason)),
            ));
            assert_eq!(error.peer_identity_failure(), Some(reason));
            assert!(!error.remote_unavailable());
            assert!(!error.remote_timed_out());
            assert!(!error.retained());
        }
    }

    #[test]
    fn file_denials_are_not_outages_or_retained_failures() {
        for error in [
            remote(ErrorCode::Unauthenticated),
            remote(ErrorCode::PermissionDenied),
            CacheError::Http(401),
            CacheError::Http(403),
        ] {
            assert!(error.remote_file_denied());
            assert!(!error.remote_unavailable());
            assert!(!error.retained());
        }
    }

    #[test]
    fn integrity_io_and_protocol_errors_remain_retained() {
        let retained_cases = [
            CacheError::Integrity("corrupt"),
            CacheError::Io(Arc::new(io::Error::other("disk"))),
            CacheError::Worker,
            CacheError::Invalid("bad input"),
            remote(ErrorCode::InvalidArgument),
            remote(ErrorCode::FailedPrecondition),
            remote(ErrorCode::Internal),
            remote(ErrorCode::DataLoss),
            remote(ErrorCode::Unimplemented),
            remote(ErrorCode::OutOfRange),
            remote(ErrorCode::Unknown),
            CacheError::Http(400),
            CacheError::Http(405),
            CacheError::Http(412),
            CacheError::Http(416),
            CacheError::Http(200),
        ];
        for error in retained_cases {
            assert!(!error.remote_unavailable(), "{error:?}");
            assert!(!error.remote_timed_out(), "{error:?}");
            assert!(error.retained(), "{error:?}");
        }

        for error in [CacheError::Closed, CacheError::Busy, CacheError::Cancelled] {
            assert!(!error.remote_unavailable());
            assert!(!error.remote_timed_out());
            assert!(!error.retained());
        }
    }
}
