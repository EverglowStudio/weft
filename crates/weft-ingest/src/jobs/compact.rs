use super::{
    entities::{job, placement, quota, target},
    records,
    store::{begin, finish, job_key, placement_key, target_key},
    types::decode,
    *,
};
use sea_orm::{
    ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::{Expr, ExprTrait},
};

impl JobStore {
    /// SQL-only compaction. A runtime owner must first join its worker and remove
    /// scratch files; a persisted Compacting command can resume without a provider.
    pub async fn compact_completed(&self, key: &JobKey) -> JobResult<CompletedJobReceipt> {
        compact(&self.connection, key, None).await
    }
}

pub(super) async fn compact(
    connection: &DatabaseConnection,
    key: &JobKey,
    recovery_node: Option<&str>,
) -> JobResult<CompletedJobReceipt> {
    key.validate()?;
    loop {
        let tx = begin(connection).await?;
        let result = async {
            lock_job(&tx, key).await?;
            let row = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
                .one(&tx)
                .await?
                .ok_or(JobError::NotFound)?;
            recovery_row(&row, recovery_node)?;
            match records::record(row.clone())? {
                JobRecord::Compacted(v) => return Ok(Some(v)),
                JobRecord::Full(v) if v.state != JobState::Completed => {
                    return Err(JobError::Invalid("only completed jobs can be compacted"));
                }
                _ => {}
            }
            if row.details == "full" {
                job::Entity::update_many()
                    .col_expr(job::Column::Details, Expr::val("compacting"))
                    .col_expr(job::Column::Request, Expr::val(Option::<Vec<u8>>::None))
                    .filter(job_key(key))
                    .exec(&tx)
                    .await?;
            }
            let placements = placement::Entity::find()
                .filter(placement_key(key))
                .order_by_asc(placement::Column::ParentItemId)
                .order_by_asc(placement::Column::TargetKey)
                .limit(u64::from(MAX_PAGE))
                .all(&tx)
                .await?;
            if !placements.is_empty() {
                for row in placements {
                    placement::Entity::delete_by_id((
                        row.namespace,
                        row.command_id,
                        row.parent_item_id,
                        row.target_key,
                    ))
                    .exec(&tx)
                    .await?;
                }
                return Ok(None);
            }
            let targets = target::Entity::find()
                .filter(target_key(key))
                .order_by_asc(target::Column::TargetKey)
                .limit(u64::from(MAX_PAGE))
                .all(&tx)
                .await?;
            if !targets.is_empty() {
                for row in targets {
                    records::target(row.clone())?;
                    target::Entity::delete_by_id((row.namespace, row.command_id, row.target_key))
                        .exec(&tx)
                        .await?;
                }
                return Ok(None);
            }
            // A separate transaction releases quota in quota -> job order,
            // matching submit; never upgrade from job to quota here.
            Ok(Some(decode(
                row.result.as_deref().ok_or(JobError::Schema)?,
            )?))
        }
        .await;
        if let Some(receipt) = finish(tx, result).await? {
            let tx = begin(connection).await?;
            let result = async {
                quota::Entity::update_many()
                    .col_expr(quota::Column::Accepted, Expr::col(quota::Column::Accepted))
                    .filter(quota::Column::Id.eq(1))
                    .exec(&tx)
                    .await?;
                lock_job(&tx, key).await?;
                let row = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
                    .one(&tx)
                    .await?
                    .ok_or(JobError::Schema)?;
                recovery_row(&row, recovery_node)?;
                match records::record(row)? {
                    JobRecord::Compacted(v) => return Ok(v),
                    JobRecord::Compacting(v) if v == receipt => {}
                    _ => return Err(JobError::Conflict),
                }
                if target::Entity::find()
                    .filter(target_key(key))
                    .one(&tx)
                    .await?
                    .is_some()
                    || placement::Entity::find()
                        .filter(placement_key(key))
                        .one(&tx)
                        .await?
                        .is_some()
                {
                    return Err(JobError::Schema);
                }
                let released = quota::Entity::update_many()
                    .col_expr(
                        quota::Column::Accepted,
                        Expr::col(quota::Column::Accepted).sub(1),
                    )
                    .filter(quota::Column::Id.eq(1))
                    .filter(quota::Column::Accepted.gt(0))
                    .exec(&tx)
                    .await?;
                if released.rows_affected != 1 {
                    return Err(JobError::Schema);
                }
                job::Entity::update_many()
                    .col_expr(job::Column::Details, Expr::val("compacted"))
                    .filter(job_key(key))
                    .exec(&tx)
                    .await?;
                Ok(receipt)
            }
            .await;
            return finish(tx, result).await;
        }
    }
}

fn recovery_row(row: &job::Model, node: Option<&str>) -> JobResult<()> {
    if let Some(node) = node
        && (row.target_node != node || !matches!(row.details.as_str(), "compacting" | "compacted"))
    {
        return Err(JobError::Conflict);
    }
    Ok(())
}

async fn lock_job(tx: &sea_orm::DatabaseTransaction, key: &JobKey) -> JobResult<()> {
    let rows = job::Entity::update_many()
        .col_expr(job::Column::Revision, Expr::col(job::Column::Revision))
        .filter(job_key(key))
        .exec(tx)
        .await?;
    if rows.rows_affected != 1 {
        return Err(JobError::NotFound);
    }
    Ok(())
}
