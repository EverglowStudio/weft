//! Transaction-level exclusion for file references in this database.

use crate::{StoreError, entities::metadata, repository::db};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, sea_query::Expr};

/// Serialize participating metadata writers on the existing platform identity row.
///
/// Call immediately after starting the outer transaction, before any job,
/// publication-scope, Item-space, management or dirty-root SQL lock. Borrowed
/// transaction entry points must inherit this lock from their caller, rather
/// than acquire it after their domain locks. The caller owns commit/rollback
/// and must roll back on error; this function neither starts nor settles a tx.
/// Keep SQLite Immediate and PostgreSQL ReadCommitted at the calling begin.
///
/// The no-op UPDATE must match exactly the existing id=1 row. It changes no
/// identity or schema value and creates no missing row. StoreError::Schema
/// reports any other affected-row count; SQL failures remain StoreError::Database.
///
/// This is only a database fence, not CAS exclusion or permission to unlink.
/// Hosts must acquire their shared CAS-use guard before starting the transaction
/// and retain it through actual settlement. Connection loss releases SQL locks;
/// it does not prove a filesystem operation stopped. No file operation is done here.
pub async fn lock_file_lifecycle(tx: &DatabaseTransaction) -> Result<(), StoreError> {
    lock(tx).await.map_err(|error| match error {
        LockError::MetadataRowCount => StoreError::Schema,
        LockError::Database(error) => error.into(),
    })
}

// JobError retains the actual driver source. The public StoreError boundary and
// ItemError deliberately sanitize it; do not invent a replacement driver error.
pub(crate) enum LockError {
    MetadataRowCount,
    Database(sea_orm::DbErr),
}

pub(crate) async fn lock(tx: &DatabaseTransaction) -> Result<(), LockError> {
    let updated = db!(
        metadata::Entity::update_many()
            .col_expr(
                metadata::Column::SchemaVersion,
                Expr::col(metadata::Column::SchemaVersion),
            )
            .filter(metadata::Column::Id.eq(1))
            .exec(tx)
    )
    .map_err(LockError::Database)?;
    if updated.rows_affected != 1 {
        return Err(LockError::MetadataRowCount);
    }
    Ok(())
}
