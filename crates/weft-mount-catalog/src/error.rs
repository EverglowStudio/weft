use std::sync::Arc;

/// Content-only rejection of an exact ordinary file publication callback.
/// This is not proof that a native reply or syscall has completed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallbackObsoleteReason {
    SameIncarnationContentChanged,
    DesiredFileChanged,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("invalid mount identity, name, cursor, or limit")]
    Invalid,
    #[error("mount catalog schema is unavailable or unsupported")]
    Schema,
    #[error("entry not found")]
    NotFound,
    #[error("native item identity is stale")]
    StaleNative,
    #[error("entry is not a directory")]
    NotDirectory,
    #[error("entry is not a file")]
    NotFile,
    #[error("directory is not empty")]
    NotEmpty,
    #[error("entry or attribute already exists")]
    AlreadyExists,
    #[error("extended attribute not found")]
    NoAttribute,
    #[error("extended attribute value exceeds its limit")]
    AttributeTooLarge,
    #[error("extended attribute name exceeds its limit")]
    NameTooLong,
    #[error("mount ownership cannot be changed")]
    PermissionDenied,
    #[error("the authority for this namespace operation is unavailable")]
    AuthorityUnavailable,
    #[error("native operation or attribute is unsupported")]
    Unsupported,
    #[error("catalog or graph precondition changed")]
    Conflict,
    #[error("directory generation or cursor has retired")]
    StaleDirectory,
    /// Returned at the callback boundary only after the transaction rolled back.
    /// A Rollback containing this cause is fatal, not an obsolete disposition.
    #[error("publication callback rejected obsolete content: {reason:?}")]
    ObsoleteRejected { reason: CallbackObsoleteReason },
    #[error("mount catalog capacity reached")]
    Capacity,
    #[error("mount entry registry is closed")]
    Closed,
    #[error("graph operation failed: {0}")]
    Item(#[from] weft_storage::items::ItemError),
    #[error("catalog database operation failed: {0}")]
    Database(#[source] Arc<sea_orm::DbErr>),
    #[error("{primary}; transaction rollback also failed: {rollback}")]
    Rollback {
        #[source]
        primary: Box<CatalogError>,
        rollback: Arc<sea_orm::DbErr>,
    },
}

impl From<sea_orm::DbErr> for CatalogError {
    fn from(error: sea_orm::DbErr) -> Self {
        Self::Database(Arc::new(error))
    }
}

pub type CatalogResult<T> = Result<T, CatalogError>;

/// Only a failed writer reservation precedes the lifecycle fence and all
/// page writes. SQLite can report the same driver code from commit.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryPageError {
    #[error("directory page writer reservation failed")]
    BeginImmediate(#[source] sea_orm::DbErr),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
}

impl From<DirectoryPageError> for CatalogError {
    fn from(error: DirectoryPageError) -> Self {
        match error {
            DirectoryPageError::BeginImmediate(cause) => cause.into(),
            DirectoryPageError::Catalog(error) => error,
        }
    }
}
