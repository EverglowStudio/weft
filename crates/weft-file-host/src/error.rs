use std::sync::Arc;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("file host is closing")]
    Closed,
    #[error("mount operation cancelled")]
    Cancelled,
    #[error("invalid file host request: {0}")]
    Invalid(&'static str),
    #[error("mount resource capacity exhausted")]
    Capacity,
    #[error("mount request conflicts with an owned resource")]
    Conflict,
    #[error("mount session is no longer current")]
    Stale,
    #[error("native process identity or exit evidence could not be verified")]
    ProcessIdentity,
    #[error("native transport disconnected; callback resources remain owned")]
    Disconnected,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[error(transparent)]
    Native(#[from] weft_mount_bridge::MountError),
    #[error(transparent)]
    Catalog(weft_mount_catalog::CatalogError),
    #[error(transparent)]
    Cache(#[from] weft_file_cache::CacheError),
    #[error(transparent)]
    Writeback(#[from] weft_writeback::Error),
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[error(transparent)]
    Publisher(#[from] weft_mount_publisher::Error),
    #[error("file host filesystem operation failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("file host worker failed")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("platform operation failed")]
    Core(#[source] Arc<weft_core::ConnectError>),
    #[error(transparent)]
    Store(#[from] weft_storage::StoreError),
    #[error("database close failed")]
    Database(#[source] Arc<weft_storage::sea_orm::DbErr>),
    #[error(transparent)]
    Ingest(#[from] weft_ingest::Error),
    #[error("provider operation failed")]
    Plugin(#[from] weft_plugin_host::Error),
    #[error("CAS operation failed")]
    Files(#[source] Arc<weft_core::managed_files::ManagedFileError>),
    #[error("logging initialization failed")]
    LoggingInit(#[source] Arc<weft_host_logging::InitError>),
    #[error(transparent)]
    Logging(#[from] weft_host_logging::Failure),
    #[error("operation and cleanup both failed")]
    Cleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl From<weft_mount_catalog::CatalogError> for Error {
    fn from(error: weft_mount_catalog::CatalogError) -> Self {
        match error {
            weft_mount_catalog::CatalogError::StaleNative => Self::Stale,
            error => Self::Catalog(error),
        }
    }
}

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
        Self::Core(Arc::new(error))
    }
}
impl From<weft_core::managed_files::ManagedFileError> for Error {
    fn from(error: weft_core::managed_files::ManagedFileError) -> Self {
        Self::Files(Arc::new(error))
    }
}
impl From<weft_core::files::FileError> for Error {
    fn from(error: weft_core::files::FileError) -> Self {
        Self::from(weft_core::managed_files::ManagedFileError::File(error))
    }
}
impl Error {
    /// Only the publisher's direct catalog conflict can indicate a competing
    /// generation switch. A lost reply or cleanup failure must still propagate.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub fn is_publication_catalog_conflict(&self) -> bool {
        matches!(
            self,
            Self::Publisher(weft_mount_publisher::Error::Catalog(
                weft_mount_catalog::CatalogError::Conflict
            ))
        )
    }

    pub(crate) fn task_lost<T>() -> Result<T> {
        Err(Self::Invalid("host task ended without completion"))
    }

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

#[cfg(all(test, any(target_os = "macos", target_os = "linux")))]
#[test]
fn publication_conflict_keeps_failure_origin_and_cleanup_distinct() {
    use weft_mount_catalog::CatalogError;
    use weft_mount_publisher::Error as PublicationError;
    let conflict = Error::Publisher(PublicationError::Catalog(CatalogError::Conflict));
    assert!(conflict.is_publication_catalog_conflict());
    for error in [
        Error::Conflict,
        Error::Catalog(CatalogError::Conflict),
        Error::Publisher(PublicationError::ReplyLost),
        Error::Publisher(PublicationError::Catalog(CatalogError::NotFound)),
        Error::Cleanup {
            cause: Arc::new(conflict),
            cleanup: Arc::new(Error::Closed),
        },
    ] {
        assert!(!error.is_publication_catalog_conflict());
    }
}
