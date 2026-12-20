use super::{
    entities::{
        job,
        target::{Column as C, Entity as E},
    },
    records,
    store::{changed, finish, job_key, lock_job, target_key},
    *,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    Select,
    sea_query::{Expr, ExprTrait},
};

fn pending(key: &JobKey) -> Select<E> {
    E::find()
        .filter(target_key(key))
        .filter(C::Projectable.eq(true))
        .filter(C::Projected.eq(false))
        .filter(C::ItemId.is_not_null())
}

impl JobStore {
    pub(crate) async fn projections_pending(
        connection: &impl ConnectionTrait,
        job: &JobSnapshot,
    ) -> JobResult<bool> {
        // Both runtime admission and the locked raw compactor use this check.
        // Zero-media metadata projections are counted on the job row so gating
        // compaction for non-incremental jobs stays O(1) without scanning targets.
        let Some((details, pending_metadata)) = job::Entity::find()
            .select_only()
            .columns([
                job::Column::Details,
                job::Column::PendingMetadataProjections,
            ])
            .filter(job_key(&job.request.key))
            .into_tuple::<(String, i64)>()
            .one(connection)
            .await?
        else {
            return Err(JobError::NotFound);
        };
        if pending_metadata < 0 {
            return Err(JobError::Schema);
        }
        if details == super::compact::RETAINED || pending_metadata > 0 {
            return Ok(true);
        }
        Ok(job.request.incremental.is_some()
            && Self::unprojected_targets(connection, &job.request.key).await?)
    }

    pub(super) async fn unprojected_targets(
        connection: &impl ConnectionTrait,
        key: &JobKey,
    ) -> JobResult<bool> {
        Ok(pending(key)
            .select_only()
            .column(C::TargetKey)
            .into_tuple::<String>()
            .one(connection)
            .await?
            .is_some())
    }

    /// True when any target still carries an unpublished file hash or publish
    /// intent (`RetainedWork` CAS obligation) that must not be dropped by
    /// unsuccessful-job compaction.
    pub(super) async fn unreclaimed_file_obligations(
        connection: &impl ConnectionTrait,
        key: &JobKey,
    ) -> JobResult<bool> {
        let unpublished_hash = Condition::all().add(C::FileHash.is_not_null()).add(
            Condition::any()
                .add(C::ItemId.is_null())
                .add(C::Publication.is_null()),
        );
        let unpublished_intent = Condition::all()
            .add(C::Intent.is_not_null())
            .add(C::ItemId.is_null());
        Ok(E::find()
            .select_only()
            .column(C::TargetKey)
            .filter(target_key(key))
            .filter(
                Condition::any()
                    .add(unpublished_hash)
                    .add(unpublished_intent),
            )
            .into_tuple::<String>()
            .one(connection)
            .await?
            .is_some())
    }

    /// Page durably published targets awaiting product projection, including
    /// zero-media pure-work metadata targets and files whose siblings are still downloading.
    pub async fn pending_projections(
        &self,
        key: &JobKey,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<TargetSnapshot>> {
        if !(1..=MAX_PAGE).contains(&limit) || after.len() > 64 {
            return Err(JobError::Invalid("invalid projection page"));
        }
        if !matches!(self.query(key).await?, JobRecord::Full(_)) {
            return Ok(Vec::new());
        }
        pending(key)
            .filter(C::TargetKey.gt(after))
            .order_by_asc(C::TargetKey)
            .limit(u64::from(limit))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(records::target)
            .collect()
    }

    /// Acknowledge a durable product projection. Replays leave the revision unchanged.
    pub async fn mark_projected(&self, key: &JobKey, target: &str) -> JobResult<()> {
        key.validate()?;
        if !types::valid_digest(target) {
            return Err(JobError::Invalid("invalid projection target"));
        }
        let tx = self.begin_metadata().await?;
        let result = async {
            lock_job(&tx, key).await?;
            match Self::query_connection(&tx, key).await? {
                JobRecord::Full(_) => {}
                _ => return Ok(()),
            }
            let entry = super::targets::read(&tx, key, target).await?;
            if !entry.source.is_projectable() || entry.publication.is_none() {
                return Err(JobError::Invalid(
                    "projection requires a published projectable target",
                ));
            }
            if !entry.projected {
                E::update_many()
                    .col_expr(C::Projected, Expr::val(true))
                    .filter(target_key(key))
                    .filter(C::TargetKey.eq(target))
                    .exec(&tx)
                    .await?;
                if entry.source.directory && entry.source.is_projectable() {
                    let updated = job::Entity::update_many()
                        .col_expr(
                            job::Column::PendingMetadataProjections,
                            Expr::col(job::Column::PendingMetadataProjections).sub(1),
                        )
                        .filter(job_key(key))
                        .filter(job::Column::PendingMetadataProjections.gt(0))
                        .exec(&tx)
                        .await?;
                    if updated.rows_affected != 1 {
                        return Err(JobError::Schema);
                    }
                }
                changed(&tx, key).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }
}
