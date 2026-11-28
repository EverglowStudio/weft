use super::{
    entities::{
        job,
        target::{Column as C, Entity as E},
    },
    records,
    store::{begin_metadata, changed, finish, job_key, lock_job, target_key},
    *,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect, Select,
    sea_query::Expr,
};

fn pending(key: &JobKey) -> Select<E> {
    E::find()
        .filter(target_key(key))
        .filter(C::Directory.eq(false))
        .filter(C::Projected.eq(false))
        .filter(C::ItemId.is_not_null())
}

impl JobStore {
    pub(crate) async fn projections_pending(
        connection: &impl ConnectionTrait,
        job: &JobSnapshot,
    ) -> JobResult<bool> {
        // Both runtime admission and the locked raw compactor use this check.
        if job::Entity::find()
            .select_only()
            .column(job::Column::CommandId)
            .filter(job_key(&job.request.key))
            .filter(job::Column::Details.eq(super::compact::RETAINED))
            .into_tuple::<String>()
            .one(connection)
            .await?
            .is_some()
        {
            return Ok(true);
        }
        Ok(job.request.incremental.is_some()
            && pending(&job.request.key)
                .select_only()
                .column(C::TargetKey)
                .into_tuple::<String>()
                .one(connection)
                .await?
                .is_some())
    }

    /// Page completed files with their original public data and publication receipt.
    pub async fn pending_projections(
        &self,
        key: &JobKey,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<TargetSnapshot>> {
        if !(1..=MAX_PAGE).contains(&limit) || after.len() > 64 {
            return Err(JobError::Invalid("invalid projection page"));
        }
        match self.query(key).await? {
            JobRecord::Full(job) if job.state != JobState::Completed => {
                return Err(JobError::Invalid("projection requires a completed job"));
            }
            JobRecord::Full(_) => {}
            _ => return Ok(Vec::new()),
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
        let tx = begin_metadata(&self.connection).await?;
        let result = async {
            lock_job(&tx, key).await?;
            match Self::query_connection(&tx, key).await? {
                JobRecord::Full(job) if job.state != JobState::Completed => {
                    return Err(JobError::Invalid("projection requires a completed job"));
                }
                JobRecord::Full(_) => {}
                _ => return Ok(()),
            }
            let file = super::targets::read(&tx, key, target).await?;
            if file.source.directory || file.publication.is_none() {
                return Err(JobError::Invalid("projection requires a published file"));
            }
            if !file.projected {
                E::update_many()
                    .col_expr(C::Projected, Expr::val(true))
                    .filter(target_key(key))
                    .filter(C::TargetKey.eq(target))
                    .exec(&tx)
                    .await?;
                changed(&tx, key).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result).await
    }
}
