//! Transaction-level exclusion for file references in this database.

use crate::{Store, StoreError, WriterFence, entities::metadata, repository::db};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QuerySelect,
    sea_query::{Alias, Expr, ExprTrait, Query},
};

impl Store {
    /// Look up a verified local publication using the indexed content identity.
    /// The caller holds shared CAS use through the physical manifest check and publication.
    pub async fn has_ready_file(&self, hash: &str, size: u64) -> Result<bool, StoreError> {
        Ok(has_ready_file_in(self.connection(), hash, size).await?)
    }
}

pub async fn has_ready_file_in(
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
    lock_file_lifecycle_raw(tx)
        .await
        .map_err(|error| match error {
            LockError::MetadataRowCount => StoreError::Schema,
            LockError::Fenced => StoreError::Fenced,
            LockError::Database(error) => error.into(),
        })
}

/// The raw lock outcome lets a domain retain the original database error for diagnostics.
pub enum LockError {
    MetadataRowCount,
    Fenced,
    Database(sea_orm::DbErr),
}

pub async fn lock_file_lifecycle_raw(tx: &DatabaseTransaction) -> Result<(), LockError> {
    lock_file_lifecycle_raw_fenced(tx, &WriterFence::Unfenced).await
}

/// Acquire the exclusive file-lifecycle metadata lock while enforcing `store`'s `WriterFence`.
pub async fn lock_file_lifecycle_for(
    store: &Store,
    tx: &DatabaseTransaction,
) -> Result<(), LockError> {
    let fence = store.writer_fence();
    lock_file_lifecycle_raw_fenced(tx, &fence).await
}

/// Acquire the exclusive file-lifecycle metadata lock while enforcing an explicit `WriterFence`.
pub async fn lock_file_lifecycle_raw_fenced(
    tx: &DatabaseTransaction,
    fence: &WriterFence,
) -> Result<(), LockError> {
    match fence {
        WriterFence::ReadOnly => return Err(LockError::Fenced),
        WriterFence::Unfenced => {
            if tx.get_database_backend() == DbBackend::Sqlite {
                // Callers hold SQLite `BEGIN IMMEDIATE` (database-wide RESERVED lock).
                // Verify row `id = 1` uniquely exists without a no-op UPDATE that would
                // dirty a WAL page on read-only or no-op transactions.
                let rows = db!(metadata::Entity::find()
                    .select_only()
                    .column(metadata::Column::Id)
                    .filter(metadata::Column::Id.eq(1))
                    .limit(2)
                    .into_tuple::<i32>()
                    .all(tx))
                .map_err(LockError::Database)?;
                if rows.len() != 1 {
                    return Err(LockError::MetadataRowCount);
                }
                return Ok(());
            }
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
        WriterFence::Active { epoch, holder_id } => {
            if tx.get_database_backend() == DbBackend::Sqlite {
                // Callers hold SQLite `BEGIN IMMEDIATE` (database-wide RESERVED lock).
                let rows = db!(metadata::Entity::find()
                    .select_only()
                    .columns([
                        metadata::Column::WriterEpoch,
                        metadata::Column::WriterHolderId,
                    ])
                    .filter(metadata::Column::Id.eq(1))
                    .limit(2)
                    .into_tuple::<(i64, String)>()
                    .all(tx))
                .map_err(LockError::Database)?;
                if rows.len() != 1 {
                    return Err(LockError::MetadataRowCount);
                }
                if rows[0].0 != *epoch || rows[0].1 != *holder_id {
                    return Err(LockError::Fenced);
                }
                return Ok(());
            }
            let updated = db!(metadata::Entity::update_many()
                .col_expr(
                    metadata::Column::SchemaVersion,
                    Expr::col(metadata::Column::SchemaVersion),
                )
                .filter(metadata::Column::Id.eq(1))
                .filter(metadata::Column::WriterEpoch.eq(*epoch))
                .filter(metadata::Column::WriterHolderId.eq(holder_id.as_str()))
                .exec(tx))
            .map_err(LockError::Database)?;
            if updated.rows_affected == 1 {
                return Ok(());
            }
            let rows = db!(metadata::Entity::find()
                .select_only()
                .column(metadata::Column::Id)
                .filter(metadata::Column::Id.eq(1))
                .limit(2)
                .into_tuple::<i32>()
                .all(tx))
            .map_err(LockError::Database)?;
            if rows.len() == 1 {
                Err(LockError::Fenced)
            } else {
                Err(LockError::MetadataRowCount)
            }
        }
    }
}

/// Hold the metadata row in shared mode before adding a file reference.
pub async fn lock_metadata_shared(tx: &DatabaseTransaction) -> Result<(), LockError> {
    lock_metadata_shared_fenced(tx, &WriterFence::Unfenced).await
}

/// Hold the metadata row in shared mode while enforcing `store`'s `WriterFence`.
pub async fn lock_metadata_shared_for(
    store: &Store,
    tx: &DatabaseTransaction,
) -> Result<(), LockError> {
    let fence = store.writer_fence();
    lock_metadata_shared_fenced(tx, &fence).await
}

/// Hold the metadata row in shared mode while enforcing an explicit `WriterFence`.
pub async fn lock_metadata_shared_fenced(
    tx: &DatabaseTransaction,
    fence: &WriterFence,
) -> Result<(), LockError> {
    match fence {
        WriterFence::ReadOnly => Err(LockError::Fenced),
        WriterFence::Unfenced => {
            let mut query = metadata::Entity::find_by_id(1);
            if tx.get_database_backend() == DbBackend::Postgres {
                query = query.lock_shared();
            }
            db!(query.one(tx))
                .map_err(LockError::Database)?
                .ok_or(LockError::MetadataRowCount)?;
            Ok(())
        }
        WriterFence::Active { epoch, holder_id } => {
            let mut query = metadata::Entity::find()
                .select_only()
                .columns([
                    metadata::Column::WriterEpoch,
                    metadata::Column::WriterHolderId,
                ])
                .filter(metadata::Column::Id.eq(1))
                .limit(2);
            if tx.get_database_backend() == DbBackend::Postgres {
                query = query.lock_shared();
            }
            let rows = db!(query.into_tuple::<(i64, String)>().all(tx))
                .map_err(LockError::Database)?;
            if rows.len() != 1 {
                return Err(LockError::MetadataRowCount);
            }
            if rows[0].0 != *epoch || rows[0].1 != *holder_id {
                return Err(LockError::Fenced);
            }
            Ok(())
        }
    }
}
