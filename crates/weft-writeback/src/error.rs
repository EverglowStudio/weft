use std::sync::Arc;
use weft_core::files::FileError;
use weft_storage::{StoreError, items::ItemError};

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("writeback runtime is closing or closed")]
    Closed,
    #[error("writeback operation cancelled before its durable boundary")]
    Cancelled,
    #[error("writeback queue, dirty storage or metadata budget exhausted")]
    Capacity,
    #[error("invalid writeback input: {0}")]
    Invalid(&'static str),
    #[error("writeback format or persistent identity mismatch")]
    Schema,
    #[error("writeback session or operation was not found")]
    NotFound,
    #[error("writeback operation conflicts with its pinned version or durable identity")]
    Conflict,
    #[error("writeback session or directory is already owned")]
    Busy,
    #[error("writeback requires explicit recovery before further mutation")]
    RecoveryRequired,
    #[error("writeback worker reply was lost; query the durable operation before retrying")]
    WorkerLost,
    #[error("writeback I/O failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("writeback SQL failed")]
    Sql(#[source] Arc<sea_orm::DbErr>),
    #[error(transparent)]
    Item(#[from] ItemError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Catalog(#[from] weft_mount_catalog::CatalogError),
    #[error("writeback base cache failed")]
    Cache(#[source] Arc<weft_file_cache::CacheError>),
    #[error("writeback immutable source or CAS operation failed")]
    File(#[source] Arc<FileError>),
    #[error("writeback worker stopped")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("writeback durable outcome is uncertain for operation {operation_id}")]
    Uncertain {
        operation_id: String,
        #[source]
        cause: Arc<Error>,
    },
    #[error("writeback operation failed and rollback also failed")]
    Rollback {
        cause: Arc<Error>,
        #[source]
        rollback: Arc<sea_orm::DbErr>,
    },
    #[error("writeback operation and source close both failed")]
    SourceClose {
        cause: Arc<Error>,
        #[source]
        close: Arc<Error>,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(Arc::new(error))
    }
}
impl From<sea_orm::DbErr> for Error {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Sql(Arc::new(error))
    }
}
impl From<FileError> for Error {
    fn from(error: FileError) -> Self {
        match error {
            FileError::Cancelled => Self::Cancelled,
            FileError::Busy => Self::Busy,
            error => Self::File(Arc::new(error)),
        }
    }
}
impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Worker(Arc::new(error))
    }
}

impl Error {
    pub(crate) fn uncertain(self, operation_id: &str) -> Self {
        Self::Uncertain {
            operation_id: operation_id.to_owned(),
            cause: Arc::new(self),
        }
    }
}

impl From<weft_file_cache::CacheError> for Error {
    fn from(error: weft_file_cache::CacheError) -> Self {
        match error {
            weft_file_cache::CacheError::Cancelled => Self::Cancelled,
            weft_file_cache::CacheError::Busy => Self::Busy,
            weft_file_cache::CacheError::Closed => Self::Closed,
            error => Self::Cache(Arc::new(error)),
        }
    }
}
