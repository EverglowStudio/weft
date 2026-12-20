use super::{
    entities::job,
    records,
    store::{clear_claim, finish, job_key},
    *,
};
use sea_orm::{
    ColumnTrait, Condition, DatabaseConnection, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
    sea_query::Expr,
};
use weft_storage::Store;

/// Resume persisted `Compacting` and `CompactingUnsuccessful` commands on the
/// caller's existing pool using an explicitly authorized `WriterFence`. The
/// caller retains writer/source/host exclusion, has validated product proofs and
/// Ready CAS, and owns this future through completion and close. A page selects
/// 1..=128 jobs; each is finished with the existing compaction algorithm (at most
/// 128 detail deletions per transaction). Earlier batches may commit before a
/// later error; restarting from None is safe. Full Completed jobs, original
/// receipts, Items, CAS and stable ledgers are kept.
pub async fn resume_offline_job_compactions(
    connection: &DatabaseConnection,
    fence: &weft_storage::WriterFence,
    after: Option<JobKey>,
    limit: u32,
) -> JobResult<OfflineJobRecoveryPage> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(JobError::Invalid("invalid recovery page"));
    }
    if let Some(key) = &after {
        key.validate()?;
    }
    // Check the whole database before changing the first selected job,
    // including foreign claims/compactions and malformed retained proofs.
    let checked = Store::check_offline(connection)
        .await
        .map_err(|_| JobError::Schema)?;
    offline::check(connection, Some(&checked.node_id))
        .await
        .map_err(|_| JobError::Schema)?;
    super::store::verify_fence_readonly(connection, fence).await?;
    use job::{Column as C, Entity as E};
    let mut query = E::find()
        .filter(C::Details.is_in([
            "compacting",
            super::compact::COMPACTING_SETTLED_FULL,
            super::compact::COMPACTING_ARCHIVED,
        ]))
        .order_by_asc(C::Namespace)
        .order_by_asc(C::CommandId)
        .limit(u64::from(limit) + 1);
    if let Some(key) = &after {
        query = query.filter(
            Condition::any().add(C::Namespace.gt(&key.namespace)).add(
                Condition::all()
                    .add(C::Namespace.eq(&key.namespace))
                    .add(C::CommandId.gt(&key.command_id)),
            ),
        );
    }
    let rows = query.all(connection).await?;
    let exhausted = rows.len() <= limit as usize;
    let mut through = after;
    let mut jobs = Vec::new();
    for row in rows.into_iter().take(limit as usize) {
        let record = records::record(row)?;
        let key = record.key().clone();
        match record {
            JobRecord::Compacting(_) => {
                super::compact::compact(connection, &key, Some(&checked.node_id), fence).await?;
            }
            JobRecord::CompactingUnsuccessful(_) => {
                super::compact::compact_unsuccessful(
                    connection,
                    &key,
                    Some(&checked.node_id),
                    fence,
                )
                .await?;
            }
            _ => return Err(JobError::Schema),
        }
        through = Some(key.clone());
        jobs.push(key);
    }
    Ok(OfflineJobRecoveryPage {
        jobs,
        through,
        exhausted,
    })
}

/// Explicit offline maintenance, never called by open or check. The host must
/// retain writer/source/host exclusion, run recovery admission and verify CAS
/// first. No wall-clock lease inference or provider/Item work occurs here.
pub async fn recover_offline_job_claims(
    store: &Store,
    after: Option<JobKey>,
    limit: u32,
) -> JobResult<OfflineJobRecoveryPage> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(JobError::Invalid("invalid recovery page"));
    }
    if let Some(key) = &after {
        key.validate()?;
    }
    let node = store.identity().await.map_err(|_| JobError::Schema)?;
    let jobs = JobStore::new(store);
    let tx = jobs.begin().await?;
    let result = async {
        use job::{Column as C, Entity as E};
        let mut query = E::find()
            .filter(C::State.eq("running"))
            .order_by_asc(C::Namespace)
            .order_by_asc(C::CommandId)
            .limit(u64::from(limit) + 1);
        if let Some(key) = &after {
            query = query.filter(
                Condition::any().add(C::Namespace.gt(&key.namespace)).add(
                    Condition::all()
                        .add(C::Namespace.eq(&key.namespace))
                        .add(C::CommandId.gt(&key.command_id)),
                ),
            );
        }
        let rows = query.all(&tx).await?;
        let exhausted = rows.len() <= limit as usize;
        let mut through = after;
        let mut recovered = Vec::new();
        for row in rows.into_iter().take(limit as usize) {
            let record = records::record(row.clone())?.into_full()?;
            if record.request.target_node != node {
                return Err(JobError::Conflict);
            }
            let key = record.request.key;
            let changed = clear_claim("paused")
                .col_expr(C::WorkerId, Expr::val(Option::<String>::None))
                .filter(job_key(&key))
                .filter(C::State.eq("running"))
                .filter(C::Revision.eq(row.revision))
                .filter(C::Revision.lt(i64::MAX))
                .filter(C::ClaimToken.eq(row.claim_token))
                .exec(&tx)
                .await?;
            if changed.rows_affected != 1 {
                return Err(JobError::Conflict);
            }
            through = Some(key.clone());
            recovered.push(key);
        }
        Ok(OfflineJobRecoveryPage {
            jobs: recovered,
            through,
            exhausted,
        })
    }
    .await;
    finish(tx, result).await
}
