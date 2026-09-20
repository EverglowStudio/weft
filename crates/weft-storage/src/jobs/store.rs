use super::{
    entities::{job, quota, target},
    types::{decode, encode, validate_text},
    *,
};
use crate::Store;
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend,
    EntityTrait, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Alias, Expr, ExprTrait, Func, OnConflict},
};

use job::{Column as C, Entity as E};

/// An independently usable handle to the platform pool. This type owns no
/// worker or automatic recovery loop; taking over an expired job is explicit.
#[derive(Clone)]
pub struct JobStore {
    pub(super) connection: DatabaseConnection,
}

impl JobStore {
    pub fn new(store: &Store) -> Self {
        Self {
            connection: store.connection().clone(),
        }
    }

    pub async fn begin(&self) -> JobResult<DatabaseTransaction> {
        Ok(self
            .connection
            .begin_with_options(sea_orm::TransactionOptions {
                isolation_level: (self.backend() == DbBackend::Postgres)
                    .then_some(sea_orm::IsolationLevel::ReadCommitted),
                sqlite_transaction_mode: (self.backend() == DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?)
    }

    pub async fn query(&self, key: &JobKey) -> JobResult<JobSnapshot> {
        key.validate()?;
        read(&self.connection, key).await?.ok_or(JobError::NotFound)
    }

    pub async fn list(
        &self,
        namespace: &str,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<JobSnapshot>> {
        validate_text(namespace, 128)?;
        if limit == 0 || limit > MAX_PAGE || after.len() > 128 || after.contains('\0') {
            return Err(JobError::Invalid("invalid job page"));
        }
        E::find()
            .filter(C::Namespace.eq(namespace))
            .filter(C::CommandId.gt(after))
            .order_by_asc(C::CommandId)
            .limit(u64::from(limit))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(snapshot)
            .collect()
    }

    pub async fn submit(&self, request: SubmitJob) -> JobResult<JobSnapshot> {
        let digest = request.digest()?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(previous) = read(&tx, &request.key).await? {
                return if previous.request_digest == digest {
                    Ok(previous)
                } else {
                    Err(JobError::Conflict)
                };
            }
            let reserved = quota::Entity::update_many()
                .col_expr(
                    quota::Column::Accepted,
                    Expr::col(quota::Column::Accepted).add(1),
                )
                .filter(quota::Column::Id.eq(1))
                .filter(quota::Column::Accepted.lt(MAX_JOBS as i32))
                .exec(&tx)
                .await?;
            if reserved.rows_affected != 1 {
                // Another pool can have committed this same identity while
                // this transaction waited for the final quota slot.
                if let Some(previous) = read(&tx, &request.key).await? {
                    return if previous.request_digest == digest {
                        Ok(previous)
                    } else {
                        Err(JobError::Conflict)
                    };
                }
                return Err(JobError::Capacity);
            }
            let inserted = E::insert(job::ActiveModel {
                namespace: Set(request.key.namespace.clone()),
                command_id: Set(request.key.command_id.clone()),
                request: Set(encode(&request)?),
                request_digest: Set(digest.clone()),
                target_node: Set(request.target_node.clone()),
                state: Set("pending".into()),
                attempt: Set(0),
                claim_token: Set(None),
                worker_id: Set(None),
                lease_until_ms: Set(None),
                revision: Set(1),
                root_target: Set(None),
                targets: Set(0),
                placements: Set(0),
                published_files: Set(0),
                published_bytes: Set(0),
                failure: Set(None),
            })
            .on_conflict(
                OnConflict::columns([C::Namespace, C::CommandId])
                    .do_nothing()
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            if inserted == 0 {
                quota::Entity::update_many()
                    .col_expr(
                        quota::Column::Accepted,
                        Expr::col(quota::Column::Accepted).sub(1),
                    )
                    .filter(quota::Column::Id.eq(1))
                    .exec(&tx)
                    .await?;
            }
            let previous = read(&tx, &request.key).await?.ok_or(JobError::Schema)?;
            if previous.request_digest != digest {
                return Err(JobError::Conflict);
            }
            Ok(previous)
        }
        .await;
        finish(tx, result).await
    }

    /// Explicitly acquire or resume one job, using the database clock and a
    /// random token. A live claim and a cancelled/completed job cannot be taken.
    pub async fn claim(
        &self,
        key: &JobKey,
        node: &str,
        worker: &str,
        lease_ms: u32,
    ) -> JobResult<JobClaim> {
        key.validate()?;
        validate_text(node, 256)?;
        validate_text(worker, 256)?;
        validate_lease(lease_ms)?;
        let token = uuid::Uuid::new_v4().to_string();
        let tx = self.begin().await?;
        let result = async {
            let eligible = Condition::any()
                .add(C::State.is_in(["pending", "paused", "failed"]))
                .add(
                    Condition::all()
                        .add(C::State.eq("running"))
                        .add(Expr::col(C::LeaseUntilMs).lte(now_ms(self.backend()))),
                );
            let changed = E::update_many()
                .col_expr(C::State, Expr::val("running"))
                .col_expr(C::Attempt, Expr::col(C::Attempt).add(1))
                .col_expr(C::ClaimToken, Expr::val(token.clone()))
                .col_expr(C::WorkerId, Expr::val(worker))
                .col_expr(
                    C::LeaseUntilMs,
                    now_ms(self.backend()).add(i64::from(lease_ms)),
                )
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_key(key))
                .filter(C::TargetNode.eq(node))
                .filter(C::Attempt.lt(i64::MAX))
                .filter(C::Revision.lt(i64::MAX))
                .filter(eligible)
                .exec(&tx)
                .await?;
            if changed.rows_affected != 1 {
                return Err(JobError::LeaseLost);
            }
            let snapshot = read(&tx, key).await?.ok_or(JobError::Schema)?;
            Ok(JobClaim { snapshot, token })
        }
        .await;
        finish(tx, result).await
    }

    pub async fn heartbeat(&self, claim: &JobClaim, lease_ms: u32) -> JobResult<JobSnapshot> {
        validate_lease(lease_ms)?;
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            E::update_many()
                .col_expr(
                    C::LeaseUntilMs,
                    now_ms(self.backend()).add(i64::from(lease_ms)),
                )
                .filter(job_key(&claim.snapshot.request.key))
                .exec(&tx)
                .await?;
            read(&tx, &claim.snapshot.request.key)
                .await?
                .ok_or(JobError::Schema)
        }
        .await;
        finish(tx, result).await
    }

    /// The write both validates and locks the claim until this transaction
    /// commits. Acquire this before Item space/body locks. Never replace it
    /// with a query performed on another connection or in another transaction.
    pub async fn guard_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        claim: &JobClaim,
    ) -> JobResult<()> {
        let changed = E::update_many()
            .col_expr(C::Revision, Expr::col(C::Revision))
            .filter(job_key(&claim.snapshot.request.key))
            .filter(C::Attempt.eq(claim.snapshot.attempt as i64))
            .filter(C::ClaimToken.eq(&claim.token))
            .filter(C::State.eq("running"))
            .filter(Expr::col(C::LeaseUntilMs).gt(now_ms(tx.get_database_backend())))
            .exec(tx)
            .await?;
        if changed.rows_affected != 1 {
            return Err(JobError::LeaseLost);
        }
        Ok(())
    }

    /// Durable withdrawal wins against later publication and never reopens this
    /// identity. The runtime separately joins local provider and disk cleanup.
    pub async fn cancel(&self, key: &JobKey) -> JobResult<JobSnapshot> {
        key.validate()?;
        let tx = self.begin().await?;
        let result = async {
            E::update_many()
                .col_expr(C::State, Expr::val("cancelled"))
                .col_expr(C::ClaimToken, Expr::val(Option::<String>::None))
                .col_expr(C::LeaseUntilMs, Expr::val(Option::<i64>::None))
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_key(key))
                .filter(C::State.is_in(["pending", "running", "paused", "failed"]))
                .exec(&tx)
                .await?;
            read(&tx, key).await?.ok_or(JobError::NotFound)
        }
        .await;
        finish(tx, result).await
    }

    pub async fn pause(&self, claim: &JobClaim) -> JobResult<JobSnapshot> {
        self.stop_claim(claim, "paused", None).await
    }

    pub async fn fail(&self, claim: &JobClaim, failure: JobFailure) -> JobResult<JobSnapshot> {
        if failure.operation.len() > 64 || failure.detail.len() > 4096 {
            return Err(JobError::Invalid("failure diagnostic exceeds its budget"));
        }
        self.stop_claim(claim, "failed", Some(failure)).await
    }

    async fn stop_claim(
        &self,
        claim: &JobClaim,
        state: &str,
        failure: Option<JobFailure>,
    ) -> JobResult<JobSnapshot> {
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            E::update_many()
                .col_expr(C::State, Expr::val(state))
                .col_expr(C::ClaimToken, Expr::val(Option::<String>::None))
                .col_expr(C::LeaseUntilMs, Expr::val(Option::<i64>::None))
                .col_expr(
                    C::Failure,
                    Expr::val(failure.as_ref().map(encode).transpose()?),
                )
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_key(&claim.snapshot.request.key))
                .exec(&tx)
                .await?;
            read(&tx, &claim.snapshot.request.key)
                .await?
                .ok_or(JobError::Schema)
        }
        .await;
        finish(tx, result).await
    }

    pub async fn complete(&self, claim: &JobClaim) -> JobResult<JobSnapshot> {
        use super::entities::placement::{Column as P, Entity as PE};
        use target::Column as T;
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let key = &claim.snapshot.request.key;
            let current = read(&tx, key).await?.ok_or(JobError::Schema)?;
            let unfinished = Condition::any().add(T::ItemId.is_null()).add(
                Condition::all()
                    .add(T::Directory.eq(true))
                    .add(T::Enumerated.eq(false)),
            );
            if current.root_target.is_none()
                || target::Entity::find()
                    .filter(target_key(key))
                    .filter(unfinished)
                    .one(&tx)
                    .await?
                    .is_some()
                || PE::find()
                    .filter(placement_key(key))
                    .filter(P::EdgeId.is_null())
                    .one(&tx)
                    .await?
                    .is_some()
            {
                return Err(JobError::Invalid("job still has unpublished work"));
            }
            E::update_many()
                .col_expr(C::State, Expr::val("completed"))
                .col_expr(C::ClaimToken, Expr::val(Option::<String>::None))
                .col_expr(C::LeaseUntilMs, Expr::val(Option::<i64>::None))
                .col_expr(C::Failure, Expr::val(Option::<Vec<u8>>::None))
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_key(key))
                .exec(&tx)
                .await?;
            read(&tx, key).await?.ok_or(JobError::Schema)
        }
        .await;
        finish(tx, result).await
    }

    pub(super) fn backend(&self) -> DbBackend {
        self.connection.get_database_backend()
    }
}

pub(super) fn job_key(key: &JobKey) -> Condition {
    Condition::all()
        .add(C::Namespace.eq(&key.namespace))
        .add(C::CommandId.eq(&key.command_id))
}
pub(super) fn target_key(key: &JobKey) -> Condition {
    Condition::all()
        .add(target::Column::Namespace.eq(&key.namespace))
        .add(target::Column::CommandId.eq(&key.command_id))
}
pub(super) fn placement_key(key: &JobKey) -> Condition {
    use super::entities::placement::Column as P;
    Condition::all()
        .add(P::Namespace.eq(&key.namespace))
        .add(P::CommandId.eq(&key.command_id))
}

pub(super) async fn changed(tx: &DatabaseTransaction, key: &JobKey) -> JobResult<()> {
    E::update_many()
        .col_expr(C::Revision, Expr::col(C::Revision).add(1))
        .filter(job_key(key))
        .exec(tx)
        .await?;
    Ok(())
}

pub(super) async fn finish<T>(tx: DatabaseTransaction, result: JobResult<T>) -> JobResult<T> {
    let result = match result {
        Ok(value) => match crate::notify_changed(&tx).await {
            Ok(()) => Ok(value),
            Err(_) => Err(JobError::Database(std::sync::Arc::new(
                sea_orm::DbErr::Custom("job commit notification failed".into()),
            ))),
        },
        Err(error) => Err(error),
    };
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            tx.rollback().await?;
            Err(error)
        }
    }
}

async fn read(connection: &impl ConnectionTrait, key: &JobKey) -> JobResult<Option<JobSnapshot>> {
    E::find_by_id((key.namespace.clone(), key.command_id.clone()))
        .one(connection)
        .await?
        .map(snapshot)
        .transpose()
}

fn snapshot(row: job::Model) -> JobResult<JobSnapshot> {
    let request: SubmitJob = decode(&row.request)?;
    if request.key.namespace != row.namespace
        || request.key.command_id != row.command_id
        || request.target_node != row.target_node
        || request.digest()? != row.request_digest
        || row.attempt < 0
        || row.revision < 1
        || row.targets < 0
        || row.targets > MAX_TARGETS as i64
        || row.placements < 0
        || row.placements > MAX_TARGETS as i64
        || row.published_files < 0
        || row.published_bytes < 0
    {
        return Err(JobError::Schema);
    }
    let state = match row.state.as_str() {
        "pending" => JobState::Pending,
        "running" => JobState::Running,
        "paused" => JobState::Paused,
        "completed" => JobState::Completed,
        "cancelled" => JobState::Cancelled,
        "failed" => JobState::Failed,
        _ => return Err(JobError::Schema),
    };
    if state == JobState::Running
        && (row.attempt == 0 || row.claim_token.is_none() || row.lease_until_ms.is_none())
    {
        return Err(JobError::Schema);
    }
    Ok(JobSnapshot {
        request,
        request_digest: row.request_digest,
        state,
        attempt: row.attempt as u64,
        worker_id: row.worker_id,
        lease_until_ms: row.lease_until_ms,
        revision: row.revision as u64,
        root_target: row.root_target,
        targets: row.targets as u64,
        placements: row.placements as u64,
        published_files: row.published_files as u64,
        published_bytes: row.published_bytes as u64,
        failure: row.failure.as_deref().map(decode).transpose()?,
    })
}

pub fn validate_lease(value: u32) -> JobResult<()> {
    if !(MIN_LEASE_MS..=MAX_LEASE_MS).contains(&value) {
        return Err(JobError::Invalid("invalid lease duration"));
    }
    Ok(())
}

fn now_ms(backend: DbBackend) -> Expr {
    let value = if backend == DbBackend::Postgres {
        Expr::from(Func::cust(Alias::new("date_part")).args([
            Expr::val("epoch"),
            Expr::from(Func::cust(Alias::new("clock_timestamp"))),
        ]))
        .mul(1000)
    } else {
        Expr::from(Func::cust(Alias::new("julianday")).arg("now"))
            .sub(2_440_587.5_f64)
            .mul(86_400_000)
    };
    value.cast_as(Alias::new("bigint"))
}
