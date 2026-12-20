use super::{
    entities::{job, quota, target},
    types::{encode, valid_digest, validate_text},
    *,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend,
    EntityTrait, QueryFilter, QueryOrder, QuerySelect, QueryTrait, Set, TransactionTrait,
    UpdateMany,
    sea_query::{
        Alias, Expr, ExprTrait, Func, IntoIden, LockBehavior, LockType, OnConflict, Query, TableRef,
    },
};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
};
use weft_storage::{Store, WriterFence};

use job::{Column as C, Entity as E};

/// An independently usable handle to the platform pool. This type owns no
/// worker or automatic recovery loop; taking over an expired job is explicit.
/// Clones share admission policy; separately constructed handles do not.
#[derive(Clone)]
pub struct JobStore {
    pub(super) connection: DatabaseConnection,
    budget: Arc<AtomicU32>,
    writer_fence: Arc<RwLock<WriterFence>>,
    write_gate: Option<Arc<AtomicBool>>,
}

/// The database transaction stays reference-fenced from inspection until a ready worker
/// claims the observed revision. Dropping an unused inspection releases the transaction.
pub struct ClaimInspection {
    tx: DatabaseTransaction,
    job_filter: Condition,
}

impl JobStore {
    pub fn new(store: &Store) -> Self {
        Self::with_budget(store, JobBudget::default())
    }

    /// Create an independent admission policy without changing persisted jobs.
    /// A lower budget still permits reads and matching command replays.
    pub fn with_budget(store: &Store, budget: JobBudget) -> Self {
        Self {
            connection: store.connection().clone(),
            budget: Arc::new(AtomicU32::new(budget.max_jobs())),
            writer_fence: store.writer_fence_handle(),
            write_gate: None,
        }
    }

    /// Derive a handle sharing connection, budget, and `Store` writer fence,
    /// additionally gated by a runtime write-admission flag. When the flag is
    /// `false`, all write transactions fail closed with `JobError::Fenced`.
    pub(crate) fn with_write_gate(&self, gate: Arc<AtomicBool>) -> Self {
        Self {
            connection: self.connection.clone(),
            budget: Arc::clone(&self.budget),
            writer_fence: Arc::clone(&self.writer_fence),
            write_gate: Some(gate),
        }
    }

    fn write_allowed(&self) -> bool {
        self.write_gate
            .as_ref()
            .is_none_or(|gate| gate.load(Ordering::Acquire))
    }

    pub fn writer_fence(&self) -> WriterFence {
        if !self.write_allowed() {
            return WriterFence::ReadOnly;
        }
        self.writer_fence
            .read()
            .expect("job store writer fence lock")
            .clone()
    }

    pub fn job_budget(&self) -> JobBudget {
        JobBudget::new(self.budget.load(Ordering::Relaxed))
            .expect("job budget is initialized and updated only from validated values")
    }

    /// Configure admission for this handle and its clones, not other handles
    /// constructed from the same Store. Trusted hosts must configure this before
    /// admitting jobs; an admission already in flight is not revoked.
    /// This changes only in-memory policy, never persisted quota or receipts.
    pub fn set_job_budget(&self, budget: JobBudget) {
        // This single scalar does not publish any other state.
        self.budget.store(budget.max_jobs(), Ordering::Relaxed);
    }

    pub async fn begin(&self) -> JobResult<DatabaseTransaction> {
        let fence = self.writer_fence();
        begin_fenced(&self.connection, &fence).await
    }

    /// An ordinary job may add or remove references independently of other jobs.
    /// PostgreSQL's shared row lock conflicts with the collector's exclusive fence.
    /// Take it before the job, publication scope and Item space row locks.
    pub(super) async fn begin_reference_write(&self) -> JobResult<DatabaseTransaction> {
        let fence = self.writer_fence();
        if matches!(fence, WriterFence::ReadOnly) {
            return Err(JobError::Fenced);
        }
        if self.connection.get_database_backend() != DbBackend::Postgres {
            return begin_fenced(&self.connection, &fence).await;
        }
        let tx = begin_metadata_raw(&self.connection).await?;
        if let Err(error) =
            weft_storage::file_lifecycle::lock_metadata_shared_fenced(&tx, &fence).await
        {
            return finish(tx, Err(lock_error(error))).await;
        }
        Ok(tx)
    }

    /// Metadata-only write transaction fenced by the store's `WriterFence`.
    /// Rejects `ReadOnly` immediately before opening a transaction, and enforces
    /// the writer fence against `weft_metadata` (`FOR SHARE` on PostgreSQL),
    /// failing closed for reopened `Unfenced` handles once an epoch exists.
    pub(super) async fn begin_metadata(&self) -> JobResult<DatabaseTransaction> {
        let fence = self.writer_fence();
        begin_metadata_fenced(&self.connection, &fence).await
    }

    /// Read a command and its retained transfer counters at the same revision,
    /// including after target details have been compacted.
    pub async fn query_with_transfer(&self, key: &JobKey) -> JobResult<(JobRecord, JobTransfer)> {
        key.validate()?;
        let (record, transfer, _) = read_with_transfer(&self.connection, key).await?;
        Ok((record, transfer))
    }

    pub async fn query_for_claim(
        &self,
        key: &JobKey,
    ) -> JobResult<(JobRecord, JobTransfer, ClaimInspection)> {
        key.validate()?;
        let tx = self.begin_reference_write().await?;
        match read_with_transfer(&tx, key).await {
            Ok((record, transfer, revision)) => Ok((
                record,
                transfer,
                ClaimInspection {
                    tx,
                    job_filter: job_key(key).add(C::Revision.eq(revision)),
                },
            )),
            Err(error) => finish(tx, Err(error)).await,
        }
    }

    pub async fn query(&self, key: &JobKey) -> JobResult<JobRecord> {
        Self::query_connection(&self.connection, key).await
    }

    /// Read one original command through a caller-owned connection or transaction.
    /// This does not open a pool, start a transaction or recover a claim.
    pub async fn query_connection(
        connection: &impl ConnectionTrait,
        key: &JobKey,
    ) -> JobResult<JobRecord> {
        key.validate()?;
        read(connection, key).await?.ok_or(JobError::NotFound)
    }

    pub async fn list(
        &self,
        namespace: &str,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<JobRecord>> {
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
            .map(super::records::record)
            .collect()
    }

    /// Read current persisted admission and archive quota usage against `budget`.
    pub async fn quota_usage(&self, budget: JobBudget) -> JobResult<JobQuotaUsage> {
        Self::quota_usage_connection(&self.connection, budget).await
    }

    /// Read current persisted admission and archive quota usage within a caller-owned
    /// transaction.
    pub async fn quota_usage_in_transaction(
        tx: &DatabaseTransaction,
        budget: JobBudget,
    ) -> JobResult<JobQuotaUsage> {
        Self::quota_usage_connection(tx, budget).await
    }

    /// Read current persisted admission and archive quota usage on any SQL connection.
    pub async fn quota_usage_connection(
        connection: &impl ConnectionTrait,
        budget: JobBudget,
    ) -> JobResult<JobQuotaUsage> {
        let row = quota::Entity::find_by_id(1)
            .one(connection)
            .await?
            .ok_or(JobError::Schema)?;
        if !(0..=MAX_JOBS as i32).contains(&row.accepted)
            || !(0..=MAX_ARCHIVE_ROWS as i32).contains(&row.archived_rows)
        {
            return Err(JobError::Schema);
        }
        Ok(JobQuotaUsage {
            accepted: row.accepted as usize,
            max_jobs: budget.max_jobs() as usize,
            archived_rows: row.archived_rows as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        })
    }

    /// Page job keys in `namespace` matching `details`, ordered by `command_id ASC`.
    pub async fn list_jobs_by_details(
        &self,
        namespace: &str,
        details: JobDetailsState,
        after_command_id: &str,
        limit: u32,
    ) -> JobResult<Vec<JobKey>> {
        Self::list_jobs_by_details_connection(
            &self.connection,
            namespace,
            details,
            after_command_id,
            limit,
        )
        .await
    }

    /// Page job keys in `namespace` matching `details`, ordered by `command_id ASC`,
    /// using a caller-owned connection or transaction.
    pub async fn list_jobs_by_details_connection(
        connection: &impl ConnectionTrait,
        namespace: &str,
        details: JobDetailsState,
        after_command_id: &str,
        limit: u32,
    ) -> JobResult<Vec<JobKey>> {
        validate_text(namespace, 128)?;
        if limit == 0
            || limit > MAX_PAGE
            || after_command_id.len() > 128
            || after_command_id.contains('\0')
        {
            return Err(JobError::Invalid("invalid job page"));
        }
        let rows = E::find()
            .select_only()
            .columns([C::Namespace, C::CommandId])
            .filter(C::Namespace.eq(namespace))
            .filter(C::Details.eq(details.as_str()))
            .filter(C::CommandId.gt(after_command_id))
            .order_by_asc(C::CommandId)
            .limit(u64::from(limit))
            .into_tuple::<(String, String)>()
            .all(connection)
            .await?;
        rows.into_iter()
            .map(|(namespace, command_id)| {
                let key = JobKey {
                    namespace,
                    command_id,
                };
                key.validate().map_err(|_| JobError::Schema)?;
                Ok(key)
            })
            .collect()
    }

    pub async fn submit(&self, request: SubmitJob) -> JobResult<JobRecord> {
        let tx = self.begin_reference_write().await?;
        let result = Self::submit_in_transaction(&tx, &request, self.job_budget()).await;
        finish(tx, result).await
    }

    /// Commit concurrently admitted commands together. An individual conflict or capacity
    /// error rolls back just that command, including its quota reservation and scope.
    /// The outer result reports transaction failures. Receipts retain the request order.
    pub async fn submit_batch(
        &self,
        requests: &[SubmitJob],
    ) -> JobResult<Vec<JobResult<JobRecord>>> {
        if requests.is_empty() || requests.len() > MAX_PAGE as usize {
            return Err(JobError::Invalid("invalid submission batch size"));
        }
        let tx = self.begin_reference_write().await?;
        let budget = self.job_budget();
        if let [request] = requests {
            let result = Self::submit_in_transaction(&tx, request, budget).await;
            return Ok(vec![finish(tx, result).await]);
        }
        let result = async {
            let mut outcomes = Vec::with_capacity(requests.len());
            for request in requests {
                let savepoint = tx.begin().await?;
                let result = Self::submit_in_transaction(&savepoint, request, budget).await;
                match &result {
                    Ok(_) => savepoint.commit().await?,
                    Err(command) => {
                        savepoint
                            .rollback()
                            .await
                            .map_err(|rollback| JobError::Cleanup {
                                primary: Arc::new(command.clone()),
                                cleanup: Arc::new(rollback.into()),
                            })?
                    }
                }
                outcomes.push(result);
            }
            Ok(outcomes)
        }
        .await;
        if let Ok(outcomes) = &result
            && outcomes.iter().all(Result::is_err)
        {
            tx.rollback().await?;
            return result;
        }
        finish(tx, result).await
    }

    /// Admit one job in the same transaction as its product launch intent.
    /// The transaction owner acquires the file lifecycle fence before its other locks.
    pub async fn submit_in_transaction(
        tx: &DatabaseTransaction,
        request: &SubmitJob,
        budget: JobBudget,
    ) -> JobResult<JobRecord> {
        let digest = request.digest()?;
        if let Some(previous) = read(tx, &request.key).await? {
            return if previous.request_digest() == digest {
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
            .filter(quota::Column::Accepted.lt(budget.max_jobs() as i32))
            .exec(tx)
            .await?;
        if reserved.rows_affected != 1 {
            // Another pool can have committed this same identity while
            // this transaction waited for the final quota slot.
            if let Some(previous) = read(tx, &request.key).await? {
                return if previous.request_digest() == digest {
                    Ok(previous)
                } else {
                    Err(JobError::Conflict)
                };
            }
            return Err(JobError::Capacity);
        }
        let row = job::ActiveModel {
            namespace: Set(request.key.namespace.clone()),
            command_id: Set(request.key.command_id.clone()),
            request: Set(Some(request.encode_control()?)),
            publication_scope: Set(request.publication_scope.clone()),
            plugin_id: Set(request.plugin_id.clone()),
            app_id: Set(request.space.app_id.clone()),
            workspace_id: Set(request.space.workspace_id.clone()),
            details: Set("full".into()),
            result: Set(None),
            request_digest: Set(digest.clone()),
            target_node: Set(request.target_node.clone()),
            state: Set("pending".into()),
            paused_by_user: Set(false),
            attempt: Set(0),
            claim_token: Set(None),
            worker_id: Set(None),
            lease_started_ms: Set(None),
            lease_until_ms: Set(None),
            revision: Set(1),
            root_target: Set(None),
            candidate_checkpoint: Set(None),
            confirmed_skips: Set(0),
            targets: Set(0),
            placements: Set(0),
            published_files: Set(0),
            published_bytes: Set(0),
            bytes_done_total: Set(0),
            bytes_retried: Set(0),
            known_bytes: Set(0),
            files_known: Set(0),
            files_without_size: Set(0),
            directories_pending: Set(0),
            pending_metadata_projections: Set(0),
            failure: Set(None),
        };
        let inserted = E::insert_many([row])
            .on_conflict(
                OnConflict::columns([C::Namespace, C::CommandId])
                    .do_nothing()
                    .to_owned(),
            )
            .exec_with_returning(tx)
            .await?;
        let previous = match inserted.into_iter().next() {
            Some(row) => super::records::record(row)?,
            None => {
                quota::Entity::update_many()
                    .col_expr(
                        quota::Column::Accepted,
                        Expr::col(quota::Column::Accepted).sub(1),
                    )
                    .filter(quota::Column::Id.eq(1))
                    .exec(tx)
                    .await?;
                read(tx, &request.key).await?.ok_or(JobError::Schema)?
            }
        };
        if previous.request_digest() != digest {
            return Err(JobError::Conflict);
        }
        super::ledger::ensure_scope(tx, request).await?;
        Ok(previous)
    }

    /// Retire claims from a previous process after exclusively opening its persisted
    /// staging identity. Other staging directories, workers and nodes retain their leases.
    pub async fn recover_worker(&self, node: &str, worker: &str) -> JobResult<()> {
        self.recover_worker_excluding(node, worker, &BTreeSet::new())
            .await
    }

    pub(crate) async fn recover_worker_excluding(
        &self,
        node: &str,
        worker: &str,
        skip_jobs: &BTreeSet<JobKey>,
    ) -> JobResult<()> {
        validate_text(node, 256)?;
        super::types::validate_uuid(worker)?;
        for key in skip_jobs {
            key.validate()?;
        }
        let tx = self.begin_metadata().await?;
        let result = async {
            if skip_jobs.is_empty() {
                clear_claim("paused")
                    .filter(C::State.eq("running"))
                    .filter(C::TargetNode.eq(node))
                    .filter(C::WorkerId.eq(worker))
                    .exec(&tx)
                    .await?;
            } else {
                let mut query = E::find()
                    .select_only()
                    .columns([C::Namespace, C::CommandId])
                    .filter(C::State.eq("running"))
                    .filter(C::TargetNode.eq(node))
                    .filter(C::WorkerId.eq(worker))
                    .order_by_asc(C::Namespace)
                    .order_by_asc(C::CommandId);
                if tx.get_database_backend() == DbBackend::Postgres {
                    query = query.lock_exclusive();
                }
                let running = query.into_tuple::<(String, String)>().all(&tx).await?;
                for (namespace, command_id) in running {
                    let key = JobKey {
                        namespace,
                        command_id,
                    };
                    if skip_jobs.contains(&key) {
                        continue;
                    }
                    clear_claim("paused")
                        .filter(job_key(&key))
                        .filter(C::State.eq("running"))
                        .filter(C::TargetNode.eq(node))
                        .filter(C::WorkerId.eq(worker))
                        .exec(&tx)
                        .await?;
                }
            }
            Ok(())
        }
        .await;
        finish_quiet(tx, result).await
    }

    /// Adopt a running job's lease onto a replacement worker during a rolling
    /// cutover without incrementing `attempt` or discarding target stage progress
    /// (`stage_name`, `staged_bytes`, `high_water_bytes`, `checkpoint`).
    ///
    /// Atomically verifies `expected.attempt`, `expected.worker_id`, and
    /// `expected.claim_token` (when provided) under the `FOR UPDATE` job-row
    /// lock, returning `JobError::LeaseLost` on any mismatch so a delayed
    /// handoff can never supersede a newer claim.
    pub async fn adopt_lease_for_handoff(
        &self,
        key: &JobKey,
        expected: &HandoffClaimExpectation,
        new_worker_id: &str,
        lease_ms: u64,
    ) -> JobResult<JobClaim> {
        key.validate()?;
        validate_text(&expected.worker_id, 256)?;
        validate_text(new_worker_id, 256)?;
        let lease_ms =
            u32::try_from(lease_ms).map_err(|_| JobError::Invalid("invalid lease duration"))?;
        validate_lease(lease_ms)?;
        let token = weft_storage::random_secret_hex()
            .map_err(|_| JobError::Invalid("claim randomness unavailable"))?;
        let tx = self.begin_metadata().await?;
        let result = async {
            if expected.attempt < 1 {
                return Err(JobError::LeaseLost);
            }
            if let Some(expected_token) = &expected.claim_token
                && !valid_digest(expected_token)
            {
                return Err(JobError::LeaseLost);
            }
            let backend = tx.get_database_backend();
            let mut select = E::find().filter(job_key(key));
            if backend == DbBackend::Postgres {
                select = select.lock_exclusive();
            }
            let current = select.one(&tx).await?.ok_or(JobError::NotFound)?;
            if !matches!(current.details.as_str(), "full" | super::compact::RETAINED) {
                return Err(JobError::Invalid("job details are compacting or compacted"));
            }
            if current.state != "running" || current.paused_by_user {
                return Err(JobError::LeaseLost);
            }
            if current.attempt < 1 || current.lease_started_ms.is_none() {
                return Err(JobError::Schema);
            }
            if current.attempt != expected.attempt
                || current.worker_id.as_deref() != Some(expected.worker_id.as_str())
                || expected
                    .claim_token
                    .as_deref()
                    .is_some_and(|tok| current.claim_token.as_deref() != Some(tok))
            {
                return Err(JobError::LeaseLost);
            }
            if current.revision == i64::MAX {
                return Err(JobError::Capacity);
            }
            let mut update = E::update_many()
                .col_expr(C::ClaimToken, Expr::val(token.clone()))
                .col_expr(C::WorkerId, Expr::val(new_worker_id))
                .col_expr(C::LeaseUntilMs, now_ms(backend).add(i64::from(lease_ms)))
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_key(key))
                .filter(C::State.eq("running"))
                .filter(C::PausedByUser.eq(false))
                .filter(C::Attempt.eq(expected.attempt))
                .filter(C::WorkerId.eq(expected.worker_id.as_str()))
                .filter(C::Revision.eq(current.revision));
            if let Some(expected_token) = &expected.claim_token {
                update = update.filter(C::ClaimToken.eq(expected_token.as_str()));
            }
            let updated = update
                .exec_with_returning(&tx)
                .await?
                .into_iter()
                .next()
                .ok_or(JobError::LeaseLost)?;
            let transfer = super::records::transfer(&updated)?;
            let snapshot = super::records::record(updated)?.into_full()?;
            Ok(JobClaim {
                snapshot,
                transfer,
                token,
                exclusion: None,
            })
        }
        .await;
        finish(tx, result).await
    }

    /// Adopt a running job's lease for handoff and immediately attach the caller's
    /// target exclusion / ownership policy to the returned claim.
    pub async fn adopt_lease_for_handoff_with_exclusion(
        &self,
        key: &JobKey,
        expected: &HandoffClaimExpectation,
        new_worker_id: &str,
        lease_ms: u64,
        exclusion: TargetExclusion,
    ) -> JobResult<JobClaim> {
        let claim = self
            .adopt_lease_for_handoff(key, expected, new_worker_id, lease_ms)
            .await?;
        Ok(claim.with_target_exclusion(exclusion))
    }

    /// Read the currently active database claim identity (`attempt`, `worker_id`,
    /// `revision`) for a running job without acquiring a write lock, enabling
    /// callers to build an [`ExpectedClaimPrecondition`] for interrupted-handoff
    /// reclaim. Returns `Ok(None)` when the job is not currently `Running`.
    pub async fn current_claim_snapshot(
        &self,
        key: &JobKey,
    ) -> JobResult<Option<CurrentClaimSnapshot>> {
        key.validate()?;
        let Some(row) = read_row(&self.connection, key).await? else {
            return Err(JobError::NotFound);
        };
        if row.state != "running" || row.paused_by_user || row.attempt < 1 {
            return Ok(None);
        }
        let Some(worker_id) = row.worker_id else {
            return Ok(None);
        };
        let revision = u64::try_from(row.revision).map_err(|_| JobError::Schema)?;
        Ok(Some(CurrentClaimSnapshot {
            attempt: row.attempt as u64,
            worker_id,
            revision,
        }))
    }

    /// Reclaim a `Running` job lease on `expected_attempt` after an intermediate
    /// host crashed between database lease rotation and updating the detached
    /// transfer worker's credentials.
    ///
    /// Enforces this store's active `WriterFence` under `begin_reference_write()`
    /// and atomically matches `expected.worker_id` and `expected.revision` in the
    /// SQL `WHERE` predicate so a stale or replayed reclaim can never supersede
    /// a valid same-attempt adoption. Fails closed with `JobError::LeaseLost` if
    /// the job is not `Running`, is paused by user, or does not match the
    /// expected attempt, worker, and revision.
    pub async fn reclaim_interrupted_handoff_lease(
        &self,
        key: &JobKey,
        expected_attempt: u64,
        expected: &ExpectedClaimPrecondition,
        new_worker_id: &str,
        lease_ms: u64,
    ) -> JobResult<JobClaim> {
        key.validate()?;
        validate_text(&expected.worker_id, 256)?;
        validate_text(new_worker_id, 256)?;
        let lease_ms =
            u32::try_from(lease_ms).map_err(|_| JobError::Invalid("invalid lease duration"))?;
        validate_lease(lease_ms)?;
        let expected_attempt = i64::try_from(expected_attempt).map_err(|_| JobError::LeaseLost)?;
        let expected_revision =
            i64::try_from(expected.revision).map_err(|_| JobError::LeaseLost)?;
        if expected_attempt < 1 || expected_revision < 1 {
            return Err(JobError::LeaseLost);
        }
        let token = weft_storage::random_secret_hex()
            .map_err(|_| JobError::Invalid("claim randomness unavailable"))?;
        let tx = self.begin_reference_write().await?;
        let result = async {
            let backend = tx.get_database_backend();
            let mut select = E::find().filter(job_key(key));
            if backend == DbBackend::Postgres {
                select = select.lock_exclusive();
            }
            let current = select.one(&tx).await?.ok_or(JobError::NotFound)?;
            if !matches!(current.details.as_str(), "full" | super::compact::RETAINED) {
                return Err(JobError::Invalid("job details are compacting or compacted"));
            }
            if current.state != "running" || current.paused_by_user {
                return Err(JobError::LeaseLost);
            }
            if current.attempt < 1 || current.lease_started_ms.is_none() {
                return Err(JobError::Schema);
            }
            if current.attempt != expected_attempt
                || current.worker_id.as_deref() != Some(expected.worker_id.as_str())
                || current.revision != expected_revision
            {
                return Err(JobError::LeaseLost);
            }
            if current.revision == i64::MAX {
                return Err(JobError::Capacity);
            }
            let updated = E::update_many()
                .col_expr(C::ClaimToken, Expr::val(token.clone()))
                .col_expr(C::WorkerId, Expr::val(new_worker_id))
                .col_expr(C::LeaseUntilMs, now_ms(backend).add(i64::from(lease_ms)))
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_key(key))
                .filter(C::State.eq("running"))
                .filter(C::PausedByUser.eq(false))
                .filter(C::Attempt.eq(expected_attempt))
                .filter(C::WorkerId.eq(expected.worker_id.as_str()))
                .filter(C::Revision.eq(expected_revision))
                .exec_with_returning(&tx)
                .await?
                .into_iter()
                .next()
                .ok_or(JobError::LeaseLost)?;
            let transfer = super::records::transfer(&updated)?;
            let snapshot = super::records::record(updated)?.into_full()?;
            Ok(JobClaim {
                snapshot,
                transfer,
                token,
                exclusion: None,
            })
        }
        .await;
        finish(tx, result).await
    }

    /// Reclaim an interrupted handoff lease and immediately attach the caller's
    /// target exclusion / ownership policy to the returned claim.
    pub async fn reclaim_interrupted_handoff_lease_with_exclusion(
        &self,
        key: &JobKey,
        expected_attempt: u64,
        expected: &ExpectedClaimPrecondition,
        new_worker_id: &str,
        lease_ms: u64,
        exclusion: TargetExclusion,
    ) -> JobResult<JobClaim> {
        let claim = self
            .reclaim_interrupted_handoff_lease(
                key,
                expected_attempt,
                expected,
                new_worker_id,
                lease_ms,
            )
            .await?;
        Ok(claim.with_target_exclusion(exclusion))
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
        let tx = self.begin_reference_write().await?;
        self.claim_inspected(
            ClaimInspection {
                tx,
                job_filter: job_key(key),
            },
            node,
            worker,
            lease_ms,
        )
        .await
    }

    pub async fn claim_inspected(
        &self,
        inspected: ClaimInspection,
        node: &str,
        worker: &str,
        lease_ms: u32,
    ) -> JobResult<JobClaim> {
        let ClaimInspection { tx, job_filter } = inspected;
        if !self.write_allowed() {
            return finish(tx, Err(JobError::Fenced)).await;
        }
        validate_text(node, 256)?;
        validate_text(worker, 256)?;
        validate_lease(lease_ms)?;
        let token = weft_storage::random_secret_hex()
            .map_err(|_| JobError::Invalid("claim randomness unavailable"))?;
        let result = async {
            let backend = tx.get_database_backend();
            let mut update = E::update_many();
            let now = if backend == DbBackend::Postgres {
                // Sample the volatile clock once, after any wait for the job row lock.
                let mut locked = Query::select();
                locked
                    .column(C::Revision)
                    .from(E)
                    .cond_where(job_filter.clone())
                    .lock_exclusive();
                let mut clock = Query::select();
                clock
                    .expr_as(now_ms(backend), "started_ms")
                    .from_subquery(locked, "locked_job");
                QueryTrait::query(&mut update).from(TableRef::SubQuery(
                    Box::new(clock),
                    "claim_clock".into_iden(),
                ));
                Expr::col(("claim_clock", "started_ms"))
            } else {
                // SQLite keeps 'now' stable throughout the UPDATE.
                now_ms(backend)
            };
            let eligible = Condition::any()
                .add(C::State.is_in(["pending", "paused", "failed"]))
                .add(
                    Condition::all()
                        .add(C::State.eq("running"))
                        .add(Expr::col(C::LeaseUntilMs).lte(now.clone())),
                );
            let row = update
                .col_expr(C::State, Expr::val("running"))
                .col_expr(C::Attempt, Expr::col(C::Attempt).add(1))
                .col_expr(C::ClaimToken, Expr::val(token.clone()))
                .col_expr(C::WorkerId, Expr::val(worker))
                .col_expr(C::LeaseStartedMs, now.clone())
                .col_expr(C::LeaseUntilMs, now.add(i64::from(lease_ms)))
                .col_expr(C::Revision, Expr::col(C::Revision).add(1))
                .filter(job_filter)
                .filter(C::TargetNode.eq(node))
                .filter(C::Details.is_in(["full", super::compact::RETAINED]))
                .filter(C::PausedByUser.eq(false))
                .filter(C::Attempt.lt(i64::MAX))
                .filter(C::Revision.lt(i64::MAX))
                .filter(eligible)
                .exec_with_returning(&tx)
                .await?
                .into_iter()
                .next()
                .ok_or(JobError::LeaseLost)?;
            let transfer = super::records::transfer(&row)?;
            if row.attempt > 1 {
                target::Entity::update_many()
                    .col_expr(target::Column::Failure, Expr::val(Option::<Vec<u8>>::None))
                    .filter(target_key(&JobKey {
                        namespace: row.namespace.clone(),
                        command_id: row.command_id.clone(),
                    }))
                    .filter(target::Column::Failure.is_not_null())
                    .exec(&tx)
                    .await?;
            }
            Ok(JobClaim {
                snapshot: super::records::record(row)?.into_full()?,
                transfer,
                token,
                exclusion: None,
            })
        }
        .await;
        finish(tx, result).await
    }

    pub async fn heartbeat(&self, claim: &JobClaim, lease_ms: u32) -> JobResult<JobSnapshot> {
        validate_lease(lease_ms)?;
        let tx = self.begin_metadata().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let row = E::update_many()
                .col_expr(
                    C::LeaseUntilMs,
                    now_ms(self.backend()).add(i64::from(lease_ms)),
                )
                .filter(job_key(&claim.snapshot.request.key))
                .exec_with_returning(&tx)
                .await?
                .into_iter()
                .next()
                .ok_or(JobError::Schema)?;
            super::records::record(row)?.into_full()
        }
        .await;
        finish_quiet(tx, result).await
    }

    /// Rehydrate and validate a remote bearer proof against database-owned job details.
    pub async fn bind_lease(&self, proof: &JobLeaseProof) -> JobResult<JobClaim> {
        let tx = self.begin_metadata().await?;
        let result = self.bind_lease_in(&tx, proof).await;
        finish_quiet(tx, result).await
    }

    /// Rehydrate a validated lease proof and attach the caller's target exclusion
    /// / ownership policy to the returned claim.
    pub async fn bind_lease_with_exclusion(
        &self,
        proof: &JobLeaseProof,
        exclusion: TargetExclusion,
    ) -> JobResult<JobClaim> {
        let claim = self.bind_lease(proof).await?;
        Ok(claim.with_target_exclusion(exclusion))
    }

    pub(super) async fn bind_lease_in(
        &self,
        tx: &DatabaseTransaction,
        proof: &JobLeaseProof,
    ) -> JobResult<JobClaim> {
        proof.key.validate()?;
        if !valid_digest(&proof.token) || !(1..=i64::MAX as u64).contains(&proof.attempt) {
            return Err(JobError::LeaseLost);
        }
        let row = E::find()
            .filter(job_key(&proof.key))
            .filter(C::State.eq("running"))
            .filter(C::PausedByUser.eq(false))
            .filter(C::Attempt.eq(proof.attempt as i64))
            .filter(C::ClaimToken.eq(&proof.token))
            .one(tx)
            .await?
            .ok_or(JobError::LeaseLost)?;
        let transfer = super::records::transfer(&row)?;
        let claim = JobClaim {
            snapshot: super::records::record(row)?.into_full()?,
            transfer,
            token: proof.token.clone(),
            exclusion: None,
        };
        self.guard_in_transaction(tx, &claim).await?;
        Ok(claim)
    }

    /// Validate and lock the claim until this transaction commits.
    /// Transactions changing file obligations first take the file lifecycle
    /// fence. Lease extensions and transfer counters only need this job row lock.
    /// Acquire this claim guard before Item space/body locks. Never replace it
    /// with a query performed on another connection or in another transaction.
    pub async fn guard_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        claim: &JobClaim,
    ) -> JobResult<()> {
        let backend = tx.get_database_backend();
        let live = if backend == DbBackend::Postgres {
            Self::postgres_claim_live(tx, claim, false).await? == Some(true)
        } else {
            // A caller can supply a deferred SQLite transaction. Acquire the
            // writer before authorizing changes on that same transaction.
            E::update_many()
                .col_expr(C::Revision, Expr::col(C::Revision))
                .filter(claim_row(claim))
                .filter(Expr::col(C::LeaseUntilMs).gt(now_ms(backend)))
                .exec(tx)
                .await?
                .rows_affected
                == 1
        };
        if !live {
            return Err(JobError::LeaseLost);
        }
        Ok(())
    }

    pub(super) async fn postgres_claim_live(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        skip_locked: bool,
    ) -> JobResult<Option<bool>> {
        // Read the database clock after LockRows returns. A lease can expire
        // while waiting for a transaction that merely holds a row lock.
        let mut locked = Query::select();
        locked
            .column(C::LeaseUntilMs)
            .from(E)
            .cond_where(claim_row(claim));
        if skip_locked {
            locked.lock_with_behavior(LockType::Update, LockBehavior::SkipLocked);
        } else {
            locked.lock_exclusive();
        }
        let query = Query::select()
            .expr_as(
                Expr::col(C::LeaseUntilMs).gt(now_ms(DbBackend::Postgres)),
                Alias::new("live"),
            )
            .from_subquery(locked, Alias::new("locked_job"))
            .to_owned();
        match tx.query_one(&query).await? {
            Some(row) => Ok(Some(row.try_get::<Option<bool>>("", "live")? == Some(true))),
            None => Ok(None),
        }
    }

    /// Durable withdrawal wins against later publication and never reopens this
    /// identity. The runtime separately joins local provider and disk cleanup.
    pub async fn cancel(&self, key: &JobKey) -> JobResult<JobRecord> {
        key.validate()?;
        let tx = self.begin_reference_write().await?;
        let result = async {
            clear_claim("cancelled")
                .col_expr(C::PausedByUser, Expr::val(false))
                .filter(job_key(key))
                .filter(C::State.is_in(["pending", "running", "paused", "failed"]))
                .filter(C::Details.is_in(["full", super::compact::RETAINED]))
                .exec(&tx)
                .await?;
            read(&tx, key).await?.ok_or(JobError::NotFound)
        }
        .await;
        finish(tx, result).await
    }

    /// Withdraw the active claim and record manual pause before acknowledging it.
    pub async fn pause_by_user(&self, key: &JobKey) -> JobResult<JobRecord> {
        key.validate()?;
        let tx = self.begin_reference_write().await?;
        let result = async {
            clear_claim("paused")
                .col_expr(C::PausedByUser, Expr::val(true))
                .filter(job_key(key))
                .filter(C::State.is_in(["pending", "running", "paused"]))
                .filter(C::PausedByUser.eq(false))
                .exec(&tx)
                .await?;
            read(&tx, key).await?.ok_or(JobError::NotFound)
        }
        .await;
        finish(tx, result).await
    }

    pub async fn resume_by_user_in_transaction(
        tx: &DatabaseTransaction,
        key: &JobKey,
    ) -> JobResult<()> {
        key.validate()?;
        E::update_many()
            .col_expr(C::PausedByUser, Expr::val(false))
            .col_expr(C::Revision, Expr::col(C::Revision).add(1))
            .filter(job_key(key))
            .filter(C::State.eq("paused"))
            .filter(C::PausedByUser.eq(true))
            .exec(tx)
            .await?;
        Ok(())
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
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            Self::end_claim(&tx, claim, state, failure.as_ref(), None).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn complete(&self, claim: &JobClaim) -> JobResult<JobSnapshot> {
        self.finish_files(claim, false).await
    }

    /// Finish the Pull claim from its durable target and placement dispositions.
    /// Actionable work yields Conflict and leaves the lease live for another delivery.
    pub async fn complete_pull(&self, claim: &JobClaim) -> JobResult<JobSnapshot> {
        self.finish_files(claim, true).await
    }

    async fn finish_files(
        &self,
        claim: &JobClaim,
        allow_exhausted: bool,
    ) -> JobResult<JobSnapshot> {
        use super::entities::placement::{Column as P, Entity as PE};
        use target::Column as T;
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let key = &claim.snapshot.request.key;
            let current = read_full(&tx, key).await?;
            let failure = if allow_exhausted {
                Self::first_target_failure_in(&tx, key).await?
            } else {
                None
            };
            let unfinished = Condition::any().add(T::ItemId.is_null()).add(
                Condition::all()
                    .add(T::Directory.eq(true))
                    .add(T::Enumerated.eq(false)),
            );
            let mut targets = target::Entity::find()
                .filter(target_key(key))
                .filter(T::Excluded.eq(false))
                .filter(unfinished);
            let mut terminal_file = Condition::any().add(T::Excluded.eq(true));
            if failure.is_some() {
                targets = targets.filter(T::Failure.is_null());
                terminal_file = terminal_file.add(T::Failure.is_not_null());
            }
            let unpublished = target::Entity::find()
                .select_only()
                .column(T::TargetKey)
                .filter(target_key(key))
                .filter(T::Directory.eq(false))
                .filter(T::ItemId.is_null())
                .filter(terminal_file);
            let placements = PE::find()
                .filter(placement_key(key))
                .filter(P::EdgeId.is_null())
                .filter(P::Publication.is_null())
                .filter(P::TargetKey.not_in_subquery(unpublished.into_query()));
            if current.root_target.is_none()
                || targets.one(&tx).await?.is_some()
                || placements.one(&tx).await?.is_some()
            {
                return Err(if allow_exhausted {
                    JobError::Conflict
                } else {
                    JobError::Invalid("job still has unpublished work")
                });
            }
            if let Some(failure) = failure {
                return Self::end_claim(&tx, claim, "failed", Some(&failure), None).await;
            }
            let root = super::targets::read(
                &tx,
                key,
                current.root_target.as_deref().ok_or(JobError::Schema)?,
            )
            .await?
            .publication
            .ok_or(JobError::Schema)?
            .object;
            let receipt = CompletedJobReceipt {
                key: key.clone(),
                request_digest: current.request_digest,
                root: root.reference,
                root_item_id: root.item_id,
                root_object_revision: root.revision,
                candidate_checkpoint: current.candidate_checkpoint,
                confirmed_skips: current.confirmed_skips,
                skip_counts: current.skip_counts,
                targets: current.targets,
                placements: current.placements,
                published_files: current.published_files,
                published_bytes: current.published_bytes,
            };
            Self::end_claim(
                &tx,
                claim,
                "completed",
                None,
                Some(receipt.encode_control()?),
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    async fn end_claim(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        state: &str,
        failure: Option<&JobFailure>,
        result: Option<Vec<u8>>,
    ) -> JobResult<JobSnapshot> {
        let mut update =
            clear_claim(state).col_expr(C::Failure, Expr::val(failure.map(encode).transpose()?));
        if let Some(receipt) = result {
            update = update.col_expr(C::Result, Expr::val(receipt));
        }
        let ended = update
            .filter(claim_row(claim))
            .filter(Expr::col(C::LeaseUntilMs).gt(now_ms(tx.get_database_backend())))
            .exec(tx)
            .await?;
        if ended.rows_affected != 1 {
            return Err(JobError::LeaseLost);
        }
        read_full(tx, &claim.snapshot.request.key).await
    }

    pub(super) fn backend(&self) -> DbBackend {
        self.connection.get_database_backend()
    }
}

pub(super) async fn begin_fenced(
    connection: &DatabaseConnection,
    fence: &WriterFence,
) -> JobResult<DatabaseTransaction> {
    if matches!(fence, WriterFence::ReadOnly) {
        return Err(JobError::Fenced);
    }
    let tx = begin_metadata_raw(connection).await?;
    // The database-wide fence precedes quota, claim and publication-scope locks.
    if let Err(error) =
        weft_storage::file_lifecycle::lock_file_lifecycle_raw_fenced(&tx, fence).await
    {
        let primary = lock_error(error);
        // Reuse the existing typed primary + rollback cleanup path.
        return finish(tx, Err(primary)).await;
    }
    Ok(tx)
}

pub(super) async fn begin_metadata_fenced(
    connection: &DatabaseConnection,
    fence: &WriterFence,
) -> JobResult<DatabaseTransaction> {
    if matches!(fence, WriterFence::ReadOnly) {
        return Err(JobError::Fenced);
    }
    let tx = begin_metadata_raw(connection).await?;
    if let Err(error) = weft_storage::file_lifecycle::lock_metadata_shared_fenced(&tx, fence).await
    {
        return finish_quiet(tx, Err(lock_error(error))).await;
    }
    Ok(tx)
}

/// Read-only verification of `fence` against persisted `weft_metadata` without
/// starting a write transaction (so SQLite `?mode=ro` checks remain read-only).
pub(super) async fn verify_fence_readonly(
    connection: &impl ConnectionTrait,
    fence: &WriterFence,
) -> JobResult<()> {
    let (expected_epoch, expected_holder) = match fence {
        WriterFence::ReadOnly => return Err(JobError::Fenced),
        WriterFence::Unfenced => (1_i64, ""),
        WriterFence::Active { epoch, holder_id } => (*epoch, holder_id.as_str()),
    };
    let query = Query::select()
        .columns([Alias::new("writer_epoch"), Alias::new("writer_holder_id")])
        .from(Alias::new("weft_metadata"))
        .and_where(Expr::col(Alias::new("id")).eq(1))
        .limit(2)
        .to_owned();
    let rows = connection.query_all(&query).await?;
    if rows.len() != 1 {
        return Err(JobError::Schema);
    }
    let epoch: i64 = rows[0].try_get("", "writer_epoch")?;
    let holder: String = rows[0].try_get("", "writer_holder_id")?;
    if epoch != expected_epoch || holder != expected_holder {
        return Err(JobError::Fenced);
    }
    Ok(())
}

async fn begin_metadata_raw(connection: &DatabaseConnection) -> JobResult<DatabaseTransaction> {
    let backend = connection.get_database_backend();
    Ok(connection
        .begin_with_options(sea_orm::TransactionOptions {
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(sea_orm::IsolationLevel::ReadCommitted),
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await?)
}

pub(super) fn job_key(key: &JobKey) -> Condition {
    Condition::all()
        .add(C::Namespace.eq(&key.namespace))
        .add(C::CommandId.eq(&key.command_id))
}

pub(super) fn clear_claim(state: &str) -> UpdateMany<E> {
    E::update_many()
        .col_expr(C::State, Expr::val(state))
        .col_expr(C::ClaimToken, Expr::val(Option::<String>::None))
        .col_expr(C::LeaseStartedMs, Expr::val(Option::<i64>::None))
        .col_expr(C::LeaseUntilMs, Expr::val(Option::<i64>::None))
        .col_expr(C::Revision, Expr::col(C::Revision).add(1))
}

fn claim_row(claim: &JobClaim) -> Condition {
    job_key(&claim.snapshot.request.key)
        .add(C::Attempt.eq(claim.snapshot.attempt as i64))
        .add(C::ClaimToken.eq(&claim.token))
        .add(C::State.eq("running"))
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

pub(super) async fn lock_job(tx: &DatabaseTransaction, key: &JobKey) -> JobResult<()> {
    let rows = E::update_many()
        .col_expr(C::Revision, Expr::col(C::Revision))
        .filter(job_key(key))
        .exec(tx)
        .await?;
    if rows.rows_affected != 1 {
        return Err(JobError::NotFound);
    }
    Ok(())
}

pub(super) async fn finish<T>(tx: DatabaseTransaction, result: JobResult<T>) -> JobResult<T> {
    let result = match result {
        Ok(value) => match weft_storage::notify_changed(&tx).await {
            Ok(()) => Ok(value),
            Err(error) => Err(error.into()),
        },
        Err(error) => Err(error),
    };
    finish_quiet(tx, result).await
}

pub(super) async fn finish_quiet<T>(tx: DatabaseTransaction, result: JobResult<T>) -> JobResult<T> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => Err(match tx.rollback().await {
            Ok(()) => error,
            Err(cleanup) => JobError::Cleanup {
                primary: std::sync::Arc::new(error),
                cleanup: std::sync::Arc::new(cleanup.into()),
            },
        }),
    }
}

pub(super) async fn read(
    connection: &impl ConnectionTrait,
    key: &JobKey,
) -> JobResult<Option<JobRecord>> {
    read_row(connection, key)
        .await?
        .map(super::records::record)
        .transpose()
}

async fn read_with_transfer(
    connection: &impl ConnectionTrait,
    key: &JobKey,
) -> JobResult<(JobRecord, JobTransfer, i64)> {
    let row = read_row(connection, key).await?.ok_or(JobError::NotFound)?;
    let revision = row.revision;
    let transfer = super::records::transfer(&row)?;
    Ok((super::records::record(row)?, transfer, revision))
}

async fn read_row(
    connection: &impl ConnectionTrait,
    key: &JobKey,
) -> JobResult<Option<job::Model>> {
    Ok(
        E::find_by_id((key.namespace.clone(), key.command_id.clone()))
            .one(connection)
            .await?,
    )
}

pub fn validate_lease(value: u32) -> JobResult<()> {
    if !(MIN_LEASE_MS..=MAX_LEASE_MS).contains(&value) {
        return Err(JobError::Invalid("invalid lease duration"));
    }
    Ok(())
}

pub(super) fn now_ms(backend: DbBackend) -> Expr {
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

pub(super) async fn read_full(
    connection: &impl ConnectionTrait,
    key: &JobKey,
) -> JobResult<JobSnapshot> {
    read(connection, key)
        .await?
        .ok_or(JobError::NotFound)?
        .into_full()
}

fn lock_error(error: weft_storage::file_lifecycle::LockError) -> JobError {
    match error {
        weft_storage::file_lifecycle::LockError::MetadataRowCount => JobError::Schema,
        weft_storage::file_lifecycle::LockError::Fenced => JobError::Fenced,
        weft_storage::file_lifecycle::LockError::Database(error) => error.into(),
    }
}
