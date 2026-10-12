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
    Job(#[source] Arc<weft_storage::jobs::JobError>),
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

    pub(crate) fn wire(self) -> ConnectError {
        match self {
            Self::Invalid(message) => ConnectError::invalid_argument(message),
            Self::Changed => ConnectError::failed_precondition("media source or tool changed"),
            Self::Capacity => ConnectError::resource_exhausted("media budget exhausted"),
            Self::Cancelled => ConnectError::canceled("media derivation cancelled"),
            Self::Timeout => ConnectError::deadline_exceeded("media derivation timed out"),
            Self::Closed => ConnectError::unavailable("media worker closed"),
            Self::Media(message) => ConnectError::data_loss(message),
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
conversion!(weft_storage::jobs::JobError, Job);
