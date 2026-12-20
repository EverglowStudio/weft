use super::{
    entities::{job, placement, quota, target},
    records,
    store::{
        begin_fenced, begin_metadata_fenced, finish, job_key, lock_job, placement_key, target_key,
    },
    *,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect,
    sea_query::{Expr, ExprTrait},
};

pub(super) const RETAINED: &str = "full_retained";
pub(super) const ARCHIVED: &str = "archived_unsuccessful";
pub(super) const SETTLED_FULL: &str = "settled_full";
pub(super) const COMPACTING_SETTLED_FULL: &str = "compacting_settled_full";
pub(super) const COMPACTING_ARCHIVED: &str = "compacting_archived";
pub(super) const COMPACTED_UNSUCCESSFUL: &str = "compacted_unsuccessful";

pub(crate) enum UnsuccessfulCompactionPrecheck {
    Eligible {
        target_node: String,
        compacted: bool,
    },
    Ineligible,
}

enum CompactStep<T> {
    Continue,
    Release(T),
    Done(T),
    AtomicForeign,
}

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

    /// SQL-only compaction of a permanently settled unsuccessful command
    /// (`settled_full`, `archived_unsuccessful`, or an interrupted `compacting_*`
    /// / already `compacted_unsuccessful` replay). A runtime owner must first join
    /// any local worker and remove local scratch files.
    ///
    /// Explicitly rejects `"full"` and `"full_retained"` jobs with `JobError::Conflict`
    /// so paused, active, or retryable failed jobs can never be compacted here.
    pub async fn compact_unsuccessful(&self, key: &JobKey) -> JobResult<SettledJobReceipt> {
        let fence = self.writer_fence();
        compact_unsuccessful(&self.connection, key, None, &fence).await
    }

    pub(crate) async fn compact_unsuccessful_with_fence(
        &self,
        key: &JobKey,
        fence: &weft_storage::WriterFence,
    ) -> JobResult<SettledJobReceipt> {
        compact_unsuccessful(&self.connection, key, None, fence).await
    }

    pub(crate) async fn unsuccessful_compaction_precheck(
        &self,
        key: &JobKey,
        local_node: &str,
    ) -> JobResult<(UnsuccessfulCompactionPrecheck, weft_storage::WriterFence)> {
        let fence = self.writer_fence();
        let outcome = self
            .unsuccessful_compaction_precheck_with_fence(key, local_node, &fence)
            .await?;
        Ok((outcome, fence))
    }

    pub(crate) async fn unsuccessful_compaction_precheck_with_fence(
        &self,
        key: &JobKey,
        local_node: &str,
        fence: &weft_storage::WriterFence,
    ) -> JobResult<UnsuccessfulCompactionPrecheck> {
        key.validate()?;
        let tx = begin_metadata_fenced(&self.connection, fence).await?;
        let result = async {
            let row = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
                .one(&tx)
                .await?
                .ok_or(JobError::NotFound)?;
            let target_node = row.target_node.clone();
            let state = row.state.clone();
            let details = row.details.clone();
            let pending_metadata = row.pending_metadata_projections;
            let row_targets = row.targets;
            let row_placements = row.placements;
            let root_is_none = row.root_target.is_none();
            let _ = records::record(row)?;
            if !matches!(state.as_str(), "failed" | "cancelled") {
                return Ok(UnsuccessfulCompactionPrecheck::Ineligible);
            }
            match details.as_str() {
                COMPACTED_UNSUCCESSFUL => Ok(UnsuccessfulCompactionPrecheck::Eligible {
                    target_node,
                    compacted: true,
                }),
                SETTLED_FULL | ARCHIVED => {
                    if pending_metadata != 0
                        || Self::unprojected_targets(&tx, key).await?
                        || Self::unreclaimed_file_obligations(&tx, key).await?
                    {
                        return Ok(UnsuccessfulCompactionPrecheck::Ineligible);
                    }
                    if target_node != local_node
                        && (row_targets != 0
                            || row_placements != 0
                            || !root_is_none
                            || has_detail_rows(&tx, key).await?)
                    {
                        return Ok(UnsuccessfulCompactionPrecheck::Ineligible);
                    }
                    Ok(UnsuccessfulCompactionPrecheck::Eligible {
                        target_node,
                        compacted: false,
                    })
                }
                COMPACTING_SETTLED_FULL | COMPACTING_ARCHIVED => {
                    if target_node != local_node
                        || pending_metadata != 0
                        || Self::unprojected_targets(&tx, key).await?
                        || Self::unreclaimed_file_obligations(&tx, key).await?
                    {
                        return Ok(UnsuccessfulCompactionPrecheck::Ineligible);
                    }
                    Ok(UnsuccessfulCompactionPrecheck::Eligible {
                        target_node,
                        compacted: false,
                    })
                }
                _ => Ok(UnsuccessfulCompactionPrecheck::Ineligible),
            }
        }
        .await;
        match (result, tx.rollback().await) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(error)) => Err(error.into()),
            (Err(error), Ok(())) => Err(error),
            (Err(primary), Err(cleanup)) => Err(JobError::Cleanup {
                primary: std::sync::Arc::new(primary),
                cleanup: std::sync::Arc::new(cleanup.into()),
            }),
        }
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
        | (
            "full"
            | "compacting"
            | "compacted"
            | ARCHIVED
            | SETTLED_FULL
            | COMPACTING_SETTLED_FULL
            | COMPACTING_ARCHIVED
            | COMPACTED_UNSUCCESSFUL,
            false,
        ) => return Ok(()),
        (
            "compacting"
            | "compacted"
            | ARCHIVED
            | SETTLED_FULL
            | COMPACTING_SETTLED_FULL
            | COMPACTING_ARCHIVED
            | COMPACTED_UNSUCCESSFUL,
            true,
        ) => {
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
                JobRecord::Compacting(_) => {}
                JobRecord::Full(v) if v.state != JobState::Completed => {
                    return Err(JobError::Invalid("only completed jobs can be compacted"));
                }
                JobRecord::Full(v) if JobStore::projections_pending(&tx, &v).await? => {
                    return Err(JobError::Invalid("file projections are pending"));
                }
                JobRecord::Full(_) => {}
                JobRecord::CompactingUnsuccessful(_) | JobRecord::CompactedUnsuccessful(_) => {
                    return Err(JobError::Conflict);
                }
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
                    JobRecord::Compacting(_)
                    | JobRecord::Full(_)
                    | JobRecord::CompactingUnsuccessful(_)
                    | JobRecord::CompactedUnsuccessful(_) => return Err(JobError::Conflict),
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

pub(super) async fn compact_unsuccessful(
    connection: &DatabaseConnection,
    key: &JobKey,
    recovery_node: Option<&str>,
    fence: &weft_storage::WriterFence,
) -> JobResult<SettledJobReceipt> {
    key.validate()?;
    loop {
        let tx = begin_fenced(connection, fence).await?;
        let result = async {
            lock_job(&tx, key).await?;
            let row = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
                .one(&tx)
                .await?
                .ok_or(JobError::NotFound)?;
            recovery_unsuccessful_row(&row, recovery_node)?;
            let decoded = records::record(row.clone())?;
            if !matches!(row.state.as_str(), "failed" | "cancelled") {
                return Err(JobError::Conflict);
            }
            if matches!(row.details.as_str(), COMPACTED_UNSUCCESSFUL) {
                let JobRecord::CompactedUnsuccessful(receipt) = decoded else {
                    return Err(JobError::Schema);
                };
                return Ok(CompactStep::Done(*receipt));
            }
            let local_node = match recovery_node {
                Some(node) => node.to_owned(),
                None => weft_storage::Store::identity_in(&tx)
                    .await
                    .map_err(|_| JobError::Schema)?,
            };
            let is_foreign = row.target_node != local_node;
            let next_details = match row.details.as_str() {
                SETTLED_FULL => {
                    if row.pending_metadata_projections != 0
                        || JobStore::unprojected_targets(&tx, key).await?
                        || JobStore::unreclaimed_file_obligations(&tx, key).await?
                    {
                        return Err(JobError::Conflict);
                    }
                    COMPACTING_SETTLED_FULL
                }
                ARCHIVED => {
                    if row.pending_metadata_projections != 0
                        || JobStore::unprojected_targets(&tx, key).await?
                        || JobStore::unreclaimed_file_obligations(&tx, key).await?
                    {
                        return Err(JobError::Conflict);
                    }
                    COMPACTING_ARCHIVED
                }
                COMPACTING_SETTLED_FULL => {
                    if is_foreign
                        || row.pending_metadata_projections != 0
                        || JobStore::unprojected_targets(&tx, key).await?
                        || JobStore::unreclaimed_file_obligations(&tx, key).await?
                    {
                        return Err(JobError::Conflict);
                    }
                    COMPACTING_SETTLED_FULL
                }
                COMPACTING_ARCHIVED => {
                    if is_foreign
                        || row.pending_metadata_projections != 0
                        || JobStore::unprojected_targets(&tx, key).await?
                        || JobStore::unreclaimed_file_obligations(&tx, key).await?
                    {
                        return Err(JobError::Conflict);
                    }
                    COMPACTING_ARCHIVED
                }
                "full" | RETAINED | "compacting" | "compacted" => {
                    return Err(JobError::Conflict);
                }
                _ => return Err(JobError::Schema),
            };
            // Never enter a persisted intermediate `compacting_*` state for a
            // foreign-node job: local offline recovery rejects foreign compactions.
            // Zero-detail foreign jobs compact atomically in one `quota -> job` tx;
            // foreign jobs with any detail rows require owner-node compaction.
            if is_foreign {
                if row.targets != 0
                    || row.placements != 0
                    || row.root_target.is_some()
                    || has_detail_rows(&tx, key).await?
                {
                    return Err(JobError::Conflict);
                }
                return Ok(CompactStep::AtomicForeign);
            }
            if row.details != next_details {
                job::Entity::update_many()
                    .col_expr(job::Column::Details, Expr::val(next_details))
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
                    records::placement(row.clone())?;
                    placement::Entity::delete_by_id((
                        row.namespace,
                        row.command_id,
                        row.parent_item_id,
                        row.target_key,
                    ))
                    .exec(&tx)
                    .await?;
                }
                return Ok(CompactStep::Continue);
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
                return Ok(CompactStep::Continue);
            }
            // A separate transaction releases quota in quota -> job order,
            // matching submit and settle_unsuccessful; never upgrade from job to quota here.
            let mut updated = row;
            updated.details = next_details.to_owned();
            updated.request = None;
            let JobRecord::CompactingUnsuccessful(receipt) = records::record(updated)? else {
                return Err(JobError::Schema);
            };
            Ok(CompactStep::Release(*receipt))
        }
        .await;
        match result {
            Ok(CompactStep::Done(receipt)) => {
                tx.rollback().await?;
                return Ok(receipt);
            }
            Ok(CompactStep::AtomicForeign) => {
                tx.rollback().await?;
                return compact_foreign_zero_detail(connection, key, fence).await;
            }
            other => match finish(tx, other).await? {
                CompactStep::Continue => continue,
                CompactStep::Release(receipt) => {
                    let tx = begin_fenced(connection, fence).await?;
                    let result = async {
                        let quota_row = quota::Entity::update_many()
                            .col_expr(quota::Column::Accepted, Expr::col(quota::Column::Accepted))
                            .filter(quota::Column::Id.eq(1))
                            .exec_with_returning(&tx)
                            .await?
                            .pop()
                            .ok_or(JobError::Schema)?;
                        lock_job(&tx, key).await?;
                        let row = job::Entity::find_by_id((
                            key.namespace.clone(),
                            key.command_id.clone(),
                        ))
                        .one(&tx)
                        .await?
                        .ok_or(JobError::Schema)?;
                        recovery_unsuccessful_row(&row, recovery_node)?;
                        let details = row.details.clone();
                        let row_targets = row.targets;
                        let row_placements = row.placements;
                        match records::record(row)? {
                            JobRecord::CompactedUnsuccessful(v) => return Ok(*v),
                            JobRecord::CompactingUnsuccessful(v) if *v == receipt => {}
                            _ => return Err(JobError::Conflict),
                        }
                        if has_detail_rows(&tx, key).await? {
                            return Err(JobError::Schema);
                        }
                        match details.as_str() {
                            COMPACTING_SETTLED_FULL => {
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
                            }
                            COMPACTING_ARCHIVED => {
                                let rows = 1_i64
                                    .checked_add(row_targets)
                                    .and_then(|v| v.checked_add(row_placements))
                                    .and_then(|v| i32::try_from(v).ok())
                                    .filter(|&v| v > 0 && v <= MAX_ARCHIVE_ROWS as i32)
                                    .ok_or(JobError::Schema)?;
                                if quota_row.archived_rows < rows {
                                    return Err(JobError::Schema);
                                }
                                let released = quota::Entity::update_many()
                                    .col_expr(
                                        quota::Column::ArchivedRows,
                                        Expr::col(quota::Column::ArchivedRows).sub(rows),
                                    )
                                    .filter(quota::Column::Id.eq(1))
                                    .filter(quota::Column::ArchivedRows.gte(rows))
                                    .exec(&tx)
                                    .await?;
                                if released.rows_affected != 1 {
                                    return Err(JobError::Schema);
                                }
                            }
                            _ => return Err(JobError::Schema),
                        }
                        job::Entity::update_many()
                            .col_expr(job::Column::Details, Expr::val(COMPACTED_UNSUCCESSFUL))
                            .filter(job_key(key))
                            .exec(&tx)
                            .await?;
                        Ok(receipt)
                    }
                    .await;
                    return finish(tx, result).await;
                }
                CompactStep::Done(_) | CompactStep::AtomicForeign => unreachable!(),
            },
        }
    }
}

/// Compact a zero-detail settled/archived unsuccessful job belonging to a foreign
/// node in a single lifecycle-fenced, `quota -> job` transaction so it never
/// enters a persisted intermediate `compacting_*` state.
async fn compact_foreign_zero_detail(
    connection: &DatabaseConnection,
    key: &JobKey,
    fence: &weft_storage::WriterFence,
) -> JobResult<SettledJobReceipt> {
    let tx = begin_fenced(connection, fence).await?;
    let result = async {
        let quota_row = quota::Entity::update_many()
            .col_expr(quota::Column::Accepted, Expr::col(quota::Column::Accepted))
            .filter(quota::Column::Id.eq(1))
            .exec_with_returning(&tx)
            .await?
            .pop()
            .ok_or(JobError::Schema)?;
        lock_job(&tx, key).await?;
        let row = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
            .one(&tx)
            .await?
            .ok_or(JobError::NotFound)?;
        let decoded = records::record(row.clone())?;
        if let JobRecord::CompactedUnsuccessful(v) = decoded {
            return Ok(*v);
        }
        let local_node = weft_storage::Store::identity_in(&tx)
            .await
            .map_err(|_| JobError::Schema)?;
        if !matches!(row.state.as_str(), "failed" | "cancelled")
            || row.target_node == local_node
            || !matches!(row.details.as_str(), SETTLED_FULL | ARCHIVED)
            || row.pending_metadata_projections != 0
            || row.targets != 0
            || row.placements != 0
            || row.root_target.is_some()
            || has_detail_rows(&tx, key).await?
            || JobStore::unprojected_targets(&tx, key).await?
            || JobStore::unreclaimed_file_obligations(&tx, key).await?
        {
            return Err(JobError::Conflict);
        }
        match row.details.as_str() {
            SETTLED_FULL => {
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
            }
            ARCHIVED => {
                if quota_row.archived_rows < 1 {
                    return Err(JobError::Schema);
                }
                let released = quota::Entity::update_many()
                    .col_expr(
                        quota::Column::ArchivedRows,
                        Expr::col(quota::Column::ArchivedRows).sub(1),
                    )
                    .filter(quota::Column::Id.eq(1))
                    .filter(quota::Column::ArchivedRows.gte(1))
                    .exec(&tx)
                    .await?;
                if released.rows_affected != 1 {
                    return Err(JobError::Schema);
                }
            }
            _ => return Err(JobError::Conflict),
        }
        job::Entity::update_many()
            .col_expr(job::Column::Details, Expr::val(COMPACTED_UNSUCCESSFUL))
            .col_expr(job::Column::Request, Expr::val(Option::<Vec<u8>>::None))
            .filter(job_key(key))
            .exec(&tx)
            .await?;
        let mut updated = row;
        updated.details = COMPACTED_UNSUCCESSFUL.to_owned();
        updated.request = None;
        let JobRecord::CompactedUnsuccessful(receipt) = records::record(updated)? else {
            return Err(JobError::Schema);
        };
        Ok(*receipt)
    }
    .await;
    finish(tx, result).await
}

async fn has_detail_rows(connection: &impl ConnectionTrait, key: &JobKey) -> JobResult<bool> {
    Ok(target::Entity::find()
        .select_only()
        .column(target::Column::TargetKey)
        .filter(target_key(key))
        .into_tuple::<String>()
        .one(connection)
        .await?
        .is_some()
        || placement::Entity::find()
            .select_only()
            .column(placement::Column::TargetKey)
            .filter(placement_key(key))
            .into_tuple::<String>()
            .one(connection)
            .await?
            .is_some())
}

fn recovery_unsuccessful_row(row: &job::Model, node: Option<&str>) -> JobResult<()> {
    if let Some(node) = node
        && (row.target_node != node
            || !matches!(
                row.details.as_str(),
                COMPACTING_SETTLED_FULL | COMPACTING_ARCHIVED | COMPACTED_UNSUCCESSFUL
            ))
    {
        return Err(JobError::Conflict);
    }
    Ok(())
}
