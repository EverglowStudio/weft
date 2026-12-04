use std::sync::Arc;
use weft_plugin_sdk::ConnectError;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid media derivation: {0}")]
    Invalid(&'static str),
    #[error("media source or pinned tool changed")]
    Changed,
    #[error("media derivation resource budget exhausted")]
    Capacity,
    #[error("media derivation cancelled")]
    Cancelled,
    #[error("media derivation deadline exceeded")]
    Timeout,
    #[error("media worker is closed")]
    Closed,
    #[error("media output failed validation: {0}")]
    Media(&'static str),
    #[error("media tool {tool} failed with exit code {code:?}")]
    Tool {
        tool: &'static str,
        code: Option<i32>,
    },
    #[error("hardware media acceleration ({backend}) failed: {reason}")]
    HardwareAccel {
        backend: &'static str,
        reason: &'static str,
        code: Option<i32>,
    },
    #[error("media worker stopped unexpectedly")]
    Worker,
    #[error("media progress failed: {0}")]
    Progress(#[from] crate::ffmpeg_progress::Error),
    #[error("media filesystem operation failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("CAS operation failed")]
    Cas(#[source] Arc<weft_core::files::FileError>),
    #[error("ingest operation failed")]
    Ingest(#[source] Arc<weft_ingest::Error>),
    #[error("plugin operation failed")]
    Host(#[source] Arc<weft_plugin_host::Error>),
    #[error("durable job operation failed")]
    Job(#[source] Arc<weft_ingest::jobs::JobError>),
    #[error("media cleanup also failed")]
    Cleanup {
        primary: Arc<Error>,
        cleanup: Arc<Error>,
    },
}

impl Error {
    pub(crate) fn combine(primary: Error, cleanup: Error) -> Self {
        Self::Cleanup {
            primary: Arc::new(primary),
            cleanup: Arc::new(cleanup),
        }
    }

    pub(crate) fn combine_sibling<T, U>(
        primary: Result<T>,
        sibling: std::result::Result<Result<U>, Error>,
    ) -> Result<(T, U)> {
        match (primary, sibling) {
            (Ok(left), Ok(Ok(right))) => Ok((left, right)),
            (Ok(_), Ok(Err(error))) | (Ok(_), Err(error)) => Err(error),
            (Err(Error::Cancelled), Ok(Err(cause))) => Err(cause),
            (Err(Error::Cleanup { primary, cleanup }), Ok(Err(cause)))
                if matches!(*primary, Error::Cancelled) =>
            {
                Err(Self::Cleanup {
                    primary: Arc::new(cause),
                    cleanup,
                })
            }
            (Err(primary), Ok(Err(Error::Cleanup { cleanup, .. }))) => Err(Self::Cleanup {
                primary: Arc::new(primary),
                cleanup,
            }),
            (Err(primary), Err(worker)) => Err(Self::combine(primary, worker)),
            (Err(primary), Ok(_)) => Err(primary),
        }
    }

    pub(crate) fn wire(self) -> ConnectError {
        match self {
            Self::Invalid(message) => ConnectError::invalid_argument(message),
            Self::Changed => ConnectError::failed_precondition("media source or tool changed"),
            Self::Capacity => ConnectError::resource_exhausted("media budget exhausted"),
            Self::Cancelled => ConnectError::canceled("media derivation cancelled"),
            Self::Timeout => ConnectError::deadline_exceeded("media derivation timed out"),
            Self::Closed => ConnectError::unavailable("media worker closed"),
            Self::Media(message) => ConnectError::data_loss(message),
            Self::HardwareAccel { .. } => ConnectError::failed_precondition(
                "configured hardware media acceleration unavailable or failed",
            ),
            Self::Progress(_) => ConnectError::data_loss("invalid media progress"),
            _ => ConnectError::internal("media worker or cleanup failed"),
        }
    }
}

macro_rules! conversion {
    ($source:ty, $variant:ident) => {
        impl From<$source> for Error {
            fn from(value: $source) -> Self {
                Self::$variant(Arc::new(value))
            }
        }
    };
}
conversion!(std::io::Error, Io);
conversion!(weft_core::files::FileError, Cas);
conversion!(weft_ingest::Error, Ingest);
conversion!(weft_plugin_host::Error, Host);
conversion!(weft_ingest::jobs::JobError, Job);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combine_sibling_preserves_primary_and_cleanup_precedence() {
        assert_eq!(Error::combine_sibling(Ok(1), Ok(Ok(2))).unwrap(), (1, 2));

        let primary_over_cancel =
            Error::combine_sibling::<(), ()>(Err(Error::Media("bad")), Ok(Err(Error::Cancelled)))
                .unwrap_err();
        assert!(matches!(primary_over_cancel, Error::Media("bad")));

        let sibling_failure = Error::combine_sibling::<(), ()>(
            Ok(()),
            Ok(Err(Error::Tool {
                tool: "ffmpeg",
                code: Some(1),
            })),
        )
        .unwrap_err();
        assert!(matches!(
            sibling_failure,
            Error::Tool { tool: "ffmpeg", .. }
        ));

        let cleanup_elevated = Error::combine_sibling::<(), ()>(
            Err(Error::Media("bad")),
            Ok(Err(Error::combine(Error::Cancelled, Error::Worker))),
        )
        .unwrap_err();
        assert!(matches!(cleanup_elevated, Error::Cleanup { .. }));

        let panic_combined =
            Error::combine_sibling::<(), ()>(Err(Error::Media("bad")), Err(Error::Worker))
                .unwrap_err();
        assert!(matches!(panic_combined, Error::Cleanup { .. }));
    }
}
