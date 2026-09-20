use std::sync::Arc;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("mount publisher is closing or closed")]
    Closed,
    #[error("mount publisher admission budget exhausted")]
    Capacity,
    #[error("invalid mount publication request: {0}")]
    Invalid(&'static str),
    #[error("the mounted session is unavailable; durable publication remains pending")]
    Unmounted,
    #[error("mounted namespace does not match the durable publication state")]
    ReconciliationRequired,
    #[error("publication callback does not match the active syscall")]
    CallbackMismatch,
    #[error("publication callback reply was lost; inspect the durable receipt")]
    ReplyLost,
    #[error("mount publisher filesystem operation failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("mount publisher authoritative inspection failed")]
    Inspection(#[source] Arc<dyn std::error::Error + Send + Sync>),
    #[error("mount publisher worker stopped")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("platform owner operation failed")]
    Owner(#[source] Arc<weft_core::ConnectError>),
    #[error(transparent)]
    Catalog(#[from] weft_mount_catalog::CatalogError),
    #[error(transparent)]
    Item(#[from] weft_storage::items::ItemError),
    #[error("publication failed and draining its owned resources also failed")]
    Cleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(Arc::new(error))
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Worker(Arc::new(error))
    }
}

impl From<weft_core::ConnectError> for Error {
    fn from(error: weft_core::ConnectError) -> Self {
        Self::Owner(Arc::new(error))
    }
}

impl Error {
    pub(crate) fn combine<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
        match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(cause), Err(cleanup)) => Err(Self::Cleanup {
                cause: Arc::new(cause),
                cleanup: Arc::new(cleanup),
            }),
        }
    }
}
