use std::sync::Arc;

#[derive(Clone, Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("invalid mount identity, name, cursor, or limit")]
    Invalid,
    #[error("mount catalog schema is unavailable or unsupported")]
    Schema,
    #[error("entry not found")]
    NotFound,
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
    #[error("native operation or attribute is unsupported")]
    Unsupported,
    #[error("catalog or graph precondition changed")]
    Conflict,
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
