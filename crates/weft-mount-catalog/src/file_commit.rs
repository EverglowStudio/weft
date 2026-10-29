use crate::{
    CatalogError, CatalogResult, CatalogStore, FileCommit, FileReceipt,
    entities::{entry, mount, object},
    graph, sql,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    sea_query::{Expr, ExprTrait, Query},
};

impl CatalogStore {
    /// Compose with `weft-writeback`'s durable session/pending fact and `weft-storage` SetFile/Ready.
    /// Caller must begin SQLite Immediate BEFORE any receipt/expected reads,
    /// exactly as `weft-storage` does. Call before SetFile. No I/O or mount syscall.
    /// Every error requires rolling back the caller's entire transaction.
    pub async fn commit_file_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        request: &FileCommit,
    ) -> CatalogResult<FileReceipt> {
        sql::key(&request.space)?;
        sql::uuid(&request.operation_id)?;
        sql::uuid(&request.canonical_item_id)?;
        sql::uuid(&request.dirty_session_id)?;
        sql::file(&request.expected_file)?;
        sql::file(&request.new_file)?;
        if request.durable_revision == 0 {
            return Err(CatalogError::Invalid);
        }
        sql::number(request.durable_revision)?;
        if tx.get_database_backend() != DbBackend::Sqlite {
            return Err(CatalogError::Invalid);
        }
        let scope = sql::encode(&("file", &request.space))?;
        let payload = sql::encode(request)?;
        if let Some(saved) = sql::saved(tx, &scope, &request.operation_id, &payload).await? {
            return Ok(saved);
        }
        if graph::current_file(tx, &request.space, &request.canonical_item_id).await?
            != request.expected_file
        {
            return Err(CatalogError::Conflict);
        }
        let mounts = Query::select()
            .column(mount::Column::MountId)
            .from(mount::Entity)
            .and_where(Expr::col(mount::Column::AppId).eq(&request.space.app_id))
            .and_where(Expr::col(mount::Column::WorkspaceId).eq(&request.space.workspace_id))
            .to_owned();
        let mut stale = Query::select();
        stale
            .expr(Expr::val(1))
            .from(entry::Entity)
            .and_where(Expr::col(entry::Column::MountId).in_subquery(mounts.clone()))
            .and_where(Expr::col(entry::Column::CanonicalItemId).eq(&request.canonical_item_id))
            .and_where(Expr::col(entry::Column::Kind).eq("file"))
            .and_where(Expr::col(entry::Column::GenerationId).is_null())
            .cond_where(
                sea_orm::sea_query::Cond::any()
                    .add(Expr::col(entry::Column::FileHash).ne(&request.expected_file.hash))
                    .add(
                        Expr::col(entry::Column::FileSize)
                            .ne(sql::number(request.expected_file.size)?),
                    )
                    .add(Expr::col(entry::Column::MediaType).ne(&request.expected_file.media_type)),
            )
            .limit(1);
        if tx.query_one(&stale).await?.is_some() {
            return Err(CatalogError::Conflict);
        }
        let revision = sql::revision(tx).await?;
        object::Entity::update_many()
            .col_expr(
                object::Column::FileHash,
                Expr::val(request.new_file.hash.clone()),
            )
            .col_expr(
                object::Column::FileSize,
                Expr::val(sql::number(request.new_file.size)?),
            )
            .col_expr(
                object::Column::MediaType,
                Expr::val(request.new_file.media_type.clone()),
            )
            .col_expr(object::Column::Revision, Expr::val(sql::number(revision)?))
            .filter(Expr::col(object::Column::MountId).in_subquery(mounts.clone()))
            .filter(object::Column::CanonicalItemId.eq(&request.canonical_item_id))
            .exec(tx)
            .await?;
        entry::Entity::update_many()
            .col_expr(
                entry::Column::FileHash,
                Expr::val(request.new_file.hash.clone()),
            )
            .col_expr(
                entry::Column::FileSize,
                Expr::val(sql::number(request.new_file.size)?),
            )
            .col_expr(
                entry::Column::MediaType,
                Expr::val(request.new_file.media_type.clone()),
            )
            .col_expr(entry::Column::Revision, Expr::val(sql::number(revision)?))
            .col_expr(
                entry::Column::ContentRevision,
                Expr::val(sql::number(revision)?),
            )
            .filter(Expr::col(entry::Column::MountId).in_subquery(mounts))
            .filter(entry::Column::CanonicalItemId.eq(&request.canonical_item_id))
            .filter(entry::Column::Kind.eq("file"))
            .filter(entry::Column::GenerationId.is_null())
            .exec(tx)
            .await?;
        let receipt = FileReceipt {
            operation_id: request.operation_id.clone(),
            canonical_item_id: request.canonical_item_id.clone(),
            file: request.new_file.clone(),
            catalog_revision: revision,
        };
        sql::save(tx, &scope, &request.operation_id, payload, &receipt).await?;
        Ok(receipt)
    }

    /// Resolve an uncertain COMMIT using the exact original request, never replay
    /// byte writes or clear dirty state merely because a transport reply was lost.
    pub async fn file_receipt(&self, request: &FileCommit) -> CatalogResult<Option<FileReceipt>> {
        let tx = self.begin().await?;
        let result = sql::saved(
            &tx,
            &sql::encode(&("file", &request.space))?,
            &request.operation_id,
            &sql::encode(request)?,
        )
        .await;
        sql::finish(tx, result).await
    }
}
