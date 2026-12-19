use super::{
    entities::{job, placement, quota, target},
    records,
    store::{begin_fenced, finish, job_key, lock_job, placement_key, target_key},
    *,
};
use sea_orm::{
    ColumnTrait, DatabaseConnection, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect,
    sea_query::{Expr, ExprTrait},
};

pub(super) const RETAINED: &str = "full_retained";
pub(super) const ARCHIVED: &str = "archived_unsuccessful";
pub(super) const SETTLED_FULL: &str = "settled_full";

impl JobStore {
    /// The single projection owner retains all job targets before completion.
    /// Enroll its durable intent in this same file-lifecycle-fenced transaction.
    pub async fn retain_details_in_transaction(
        tx: &DatabaseTransaction,
        key: &JobKey,
    ) -> JobResult<()> {
        set_retention(tx, key, true).await
    }

    /// Release only after saving the original projection or settling the job
    /// without a file in this transaction. Replays after compaction are harmless.
    pub async fn release_details_in_transaction(
        tx: &DatabaseTransaction,
        key: &JobKey,
    ) -> JobResult<()> {
        set_retention(tx, key, false).await
    }

    /// Finalize an owning product's failed or cancelled occurrence after writing its
    /// retry, checkpoint and history in this same lifecycle-fenced transaction.
    /// Published files must already be acknowledged. Keep all original evidence and
    /// permanently fence further claims. A retry of the original occurrence (including
    /// a credential refresh) must keep its retention and omit this disposition.
    ///
    /// True releases one admission slot into the bounded immutable archive. False
    /// freezes the same evidence in its charged slot when the archive is full. Both
    /// outcomes replay unchanged. The archive counts the job row, every target and
    /// every extra placement against [MAX_ARCHIVE_ROWS]. The caller rolls back on
    /// error and must acquire the quota lock before any job lock.
    pub async fn settle_unsuccessful_in_transaction(
        tx: &DatabaseTransaction,
        key: &JobKey,
    ) -> JobResult<bool> {
        use job::Column as J;
        use quota::Column as Q;
        key.validate()?;
        let quota = quota::Entity::update_many()
            .col_expr(Q::Accepted, Expr::col(Q::Accepted))
            .filter(Q::Id.eq(1))
            .exec_with_returning(tx)
            .await?
            .pop()
            .ok_or(JobError::Schema)?;
        lock_job(tx, key).await?;
        let row = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
            .one(tx)
            .await?
            .ok_or(JobError::NotFound)?;
        if !matches!(row.state.as_str(), "failed" | "cancelled") {
            return Err(JobError::Conflict);
        }
        match row.details.as_str() {
            ARCHIVED => return Ok(true),
            SETTLED_FULL => return Ok(false),
            RETAINED => {}
            _ => return Err(JobError::Conflict),
        }
        if Self::unprojected_targets(tx, key).await? {
            return Err(JobError::Conflict);
        }
        let snapshot = records::record(row)?.into_full()?;
        let rows = i32::try_from(1 + snapshot.targets + snapshot.placements)
            .map_err(|_| JobError::Schema)?;
        if quota.accepted <= 0 || !(0..=MAX_ARCHIVE_ROWS as i32).contains(&quota.archived_rows) {
            return Err(JobError::Schema);
        }
        let archived = rows <= MAX_ARCHIVE_ROWS as i32 - quota.archived_rows;
        if archived {
            quota::Entity::update_many()
                .col_expr(Q::Accepted, Expr::col(Q::Accepted).sub(1))
                .col_expr(Q::ArchivedRows, Expr::col(Q::ArchivedRows).add(rows))
                .filter(Q::Id.eq(1))
                .exec(tx)
                .await?;
        }
        job::Entity::update_many()
            .col_expr(
                J::Details,
                Expr::val(if archived { ARCHIVED } else { SETTLED_FULL }),
            )
            .col_expr(J::Revision, Expr::col(J::Revision).add(1))
            .filter(job_key(key))
            .exec(tx)
            .await?;
        Ok(archived)
    }

    /// SQL-only compaction. A runtime owner must first join its worker and remove
    /// scratch files; a persisted Compacting command can resume without a provider.
    pub async fn compact_completed(&self, key: &JobKey) -> JobResult<CompletedJobReceipt> {
        let fence = self.writer_fence();
        compact(&self.connection, key, None, &fence).await
    }
}

async fn set_retention(tx: &DatabaseTransaction, key: &JobKey, retain: bool) -> JobResult<()> {
    key.validate()?;
    lock_job(tx, key).await?;
    let (details, state) = job::Entity::find()
        .select_only()
        .columns([job::Column::Details, job::Column::State])
        .filter(job_key(key))
        .into_tuple::<(String, String)>()
        .one(tx)
        .await?
        .ok_or(JobError::NotFound)?;
    let next = match (details.as_str(), retain) {
        ("full", true) if state == "completed" => return Err(JobError::Conflict),
        ("full", true) => RETAINED,
        (RETAINED, false) => "full",
        (RETAINED, true)
        | ("full" | "compacting" | "compacted" | ARCHIVED | SETTLED_FULL, false) => return Ok(()),
        ("compacting" | "compacted" | ARCHIVED | SETTLED_FULL, true) => {
            return Err(JobError::Conflict);
        }
        _ => return Err(JobError::Schema),
    };
    job::Entity::update_many()
        .col_expr(job::Column::Details, Expr::val(next))
        .filter(job_key(key))
        .exec(tx)
        .await?;
    Ok(())
}

pub(super) async fn compact(
    connection: &DatabaseConnection,
    key: &JobKey,
    recovery_node: Option<&str>,
    fence: &weft_storage::WriterFence,
) -> JobResult<CompletedJobReceipt> {
    key.validate()?;
    loop {
        let tx = begin_fenced(connection, fence).await?;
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
                JobRecord::Full(v) if JobStore::projections_pending(&tx, &v).await? => {
                    return Err(JobError::Invalid("file projections are pending"));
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
            Ok(Some(CompletedJobReceipt::decode_control(
                row.result.as_deref().ok_or(JobError::Schema)?,
            )?))
        }
        .await;
        if let Some(receipt) = finish(tx, result).await? {
            let tx = begin_fenced(connection, fence).await?;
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
