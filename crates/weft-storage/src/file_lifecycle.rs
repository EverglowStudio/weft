//! Transaction-level exclusion for file references in this database.

use crate::{Store, StoreError, entities::metadata, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    sea_query::{Alias, Expr, ExprTrait, Query},
};

impl Store {
    /// Look up a verified local publication using the indexed content identity.
    /// The caller holds shared CAS use through the physical manifest check and publication.
    pub async fn has_ready_file(&self, hash: &str, size: u64) -> Result<bool, StoreError> {
        Ok(ready_file(self.connection(), hash, size).await?)
    }
}

pub(crate) async fn ready_file(
    connection: &impl ConnectionTrait,
    hash: &str,
    size: u64,
) -> Result<bool, sea_orm::DbErr> {
    let Ok(size) = i64::try_from(size) else {
        return Ok(false);
    };
    let mut query = Query::select();
    query
        .column(Alias::new("item_id"))
        .from(Alias::new("weft_item_local_file"))
        .and_where(Expr::col(Alias::new("hash")).eq(hash))
        .and_where(Expr::col(Alias::new("status")).eq("ready"))
        .and_where(Expr::col(Alias::new("verified_bytes")).eq(size))
        .limit(1);
    Ok(db!(connection.query_one(&query))?.is_some())
}

/// Exclude transactions establishing or removing file references for exact reclamation.
/// PostgreSQL job writers hold a shared lock on this row while updating their own references.
/// Lease heartbeats, staging receipts and progress counters keep their job row locks only.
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
    let updated = db!(metadata::Entity::update_many()
        .col_expr(
            metadata::Column::SchemaVersion,
            Expr::col(metadata::Column::SchemaVersion),
        )
        .filter(metadata::Column::Id.eq(1))
        .exec(tx))
    .map_err(LockError::Database)?;
    if updated.rows_affected != 1 {
        return Err(LockError::MetadataRowCount);
    }
    Ok(())
}
