//! Bounded, recoverable persistent jobs. No database transaction is held during job execution.
//! Native handles share the Owner's connection pool and bypass its actor queue.
use std::borrow::Cow;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Poll, Waker};

use crate::{Changes, Store, StoreError, repository::db};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbErr,
    EntityTrait, QueryFilter, QueryOrder, QuerySelect, Schema, Set, TransactionTrait, UpdateMany,
    sea_query::{Expr, ExprTrait, OnConflict},
};
#[cfg(not(target_arch = "wasm32"))]
use sea_orm::{
    DbBackend,
    sea_query::{Alias, Func},
};

pub const MAX_JOBS: u32 = 4096;
pub const MAX_STEPS: u32 = 1000;
pub const MAX_STEP_MS: u32 = 1000;
pub const MAX_JOB_MS: u64 = 60_000;
pub const MAX_LIST: u32 = 64;
pub const MIN_LEASE_MS: u32 = 100;
pub const MAX_LEASE_MS: u32 = 60_000;

mod entity {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_job")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub namespace: String,
        #[sea_orm(primary_key, auto_increment = false)]
        pub command_id: String,
        pub target_node: String,
        pub steps: i32,
        pub step_ms: i32,
        pub request_digest: String,
        pub state: String,
        pub completed_steps: i32,
        pub attempt: i64,
        pub fencing_token: i64,
        pub claim_token: Option<String>,
        pub worker_id: Option<String>,
        pub lease_until_ms: Option<i64>,
        pub result_steps: Option<i32>,
        pub failure: Option<String>,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

mod quota {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "weft_job_quota")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub id: i32,
        pub schema_version: i32,
        pub accepted: i32,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

use entity::{Column as C, Entity as E};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum JobError {
    #[error("invalid or out-of-bounds job request")]
    InvalidRequest,
    #[error("command id was already accepted with another request")]
    Conflict,
    #[error("persistent job capacity reached; receipts are not evicted")]
    Capacity,
    #[error("job not found")]
    NotFound,
    #[error("claim is expired, superseded, terminal, or progress precondition failed")]
    LeaseLost,
    #[error("job schema is unavailable or unsupported")]
    Schema,
    #[error("job database operation failed")]
    Database,
    #[error("job runtime worker stopped unexpectedly")]
    WorkerStopped,
    #[error("too many local job subscriptions (maximum 64)")]
    SubscriptionCapacity,
}

impl From<DbErr> for JobError {
    fn from(_: DbErr) -> Self {
        Self::Database
    }
}

impl From<StoreError> for JobError {
    fn from(_: StoreError) -> Self {
        Self::Database
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobKey {
    pub namespace: String,
    pub command_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmitJob {
    pub namespace: String,
    pub command_id: String,
    pub target_node: String,
    pub steps: u32,
    pub step_ms: u32,
}

impl SubmitJob {
    pub fn key(&self) -> JobKey {
        JobKey {
            namespace: self.namespace.clone(),
            command_id: self.command_id.clone(),
        }
    }

    pub fn validate(&self) -> Result<(), JobError> {
        validate_id(&self.namespace)?;
        validate_id(&self.command_id)?;
        validate_id(&self.target_node)?;
        if !(1..=MAX_STEPS).contains(&self.steps)
            || !(1..=MAX_STEP_MS).contains(&self.step_ms)
            || u64::from(self.steps) * u64::from(self.step_ms) > MAX_JOB_MS
        {
            return Err(JobError::InvalidRequest);
        }
        Ok(())
    }

    /// Collision-free canonical encoding, not intended for cryptographic authentication.
    pub fn request_digest(&self) -> String {
        format!(
            "controlled.steps.v1:{}:{}:{}:{}",
            self.target_node.len(),
            self.target_node,
            self.steps,
            self.step_ms
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    Pending,
    Running,
    CancelRequested,
    Completed,
    Cancelled,
    Failed,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::CancelRequested => "cancel_requested",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled | Self::Failed)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobFailure {
    Execution,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobResult {
    pub completed_steps: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobSnapshot {
    pub key: JobKey,
    pub target_node: String,
    pub steps: u32,
    pub step_ms: u32,
    pub request_digest: String,
    pub state: JobState,
    pub completed_steps: u32,
    pub attempt: u64,
    pub fencing_token: u64,
    pub worker_id: Option<String>,
    pub lease_until_ms: Option<i64>,
    pub result: Option<JobResult>,
    pub failure: Option<JobFailure>,
}

/// A claim credential that cannot be forged through the public API, stored separately from observable metadata.
/// The snapshot captures the state at claim time; query/heartbeat returns the latest progress.
pub struct JobClaim {
    snapshot: JobSnapshot,
    #[cfg_attr(target_arch = "wasm32", allow(dead_code))]
    token: String,
}

impl JobClaim {
    pub fn snapshot(&self) -> &JobSnapshot {
        &self.snapshot
    }
}

#[derive(Clone)]
pub struct JobStore<'a> {
    connection: Cow<'a, DatabaseConnection>,
    signal: Arc<JobSignal>,
}

#[derive(Default)]
struct JobSignal {
    listeners: Mutex<Vec<Weak<Mutex<Listener>>>>,
}

#[derive(Default)]
struct Listener {
    dirty: bool,
    waker: Option<Waker>,
}

/// Local invalidation signals only. Subscribe before reading the initial snapshot.
/// Coalesces updates without carrying rows and operates independently of Changes.
pub struct JobChanges {
    listener: Arc<Mutex<Listener>>,
}

impl JobChanges {
    pub async fn changed(&mut self) {
        std::future::poll_fn(|cx| {
            let mut listener = self.listener.lock().unwrap_or_else(|e| e.into_inner());
            if listener.dirty {
                listener.dirty = false;
                listener.waker = None;
                Poll::Ready(())
            } else {
                listener.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

impl JobSignal {
    fn subscribe(&self) -> Result<JobChanges, JobError> {
        let mut listeners = self.listeners.lock().unwrap_or_else(|e| e.into_inner());
        listeners.retain(|listener| listener.strong_count() > 0);
        if listeners.len() >= 64 {
            return Err(JobError::SubscriptionCapacity);
        }
        let listener = Arc::new(Mutex::new(Listener::default()));
        listeners.push(Arc::downgrade(&listener));
        Ok(JobChanges { listener })
    }

    fn notify(&self) {
        let mut wake = Vec::new();
        {
            let mut listeners = self.listeners.lock().unwrap_or_else(|e| e.into_inner());
            listeners.retain(|weak| {
                let Some(listener) = weak.upgrade() else {
                    return false;
                };
                let mut listener = listener.lock().unwrap_or_else(|e| e.into_inner());
                listener.dirty = true;
                if let Some(waker) = listener.waker.take() {
                    wake.push(waker);
                }
                true
            });
        }
        // Release the mutexes before invoking the executor's wake logic.
        for waker in wake {
            waker.wake();
        }
    }
}

impl Store {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn jobs(&self) -> JobStore<'static> {
        JobStore {
            connection: Cow::Owned(self.connection.clone()),
            signal: Arc::default(),
        }
    }

    #[cfg(target_arch = "wasm32")]
    pub fn jobs(&self) -> JobStore<'_> {
        // A cloned rusqlite connection must not outlive the Store's OPFS lease.
        JobStore {
            connection: Cow::Borrowed(&self.connection),
            signal: Arc::default(),
        }
    }
}

/// Call within an existing migration or initialization transaction, not when opening a PG database normally.
pub async fn create_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let schema = Schema::new(connection.get_database_backend());
    db!(connection.execute(schema.create_table_from_entity(E).if_not_exists()))?;
    db!(connection.execute(
        schema
            .create_table_from_entity(quota::Entity)
            .if_not_exists()
    ))?;
    db!(quota::Entity::insert(quota::ActiveModel {
        id: Set(1),
        schema_version: Set(1),
        accepted: Set(0),
    })
    .on_conflict(
        OnConflict::column(quota::Column::Id)
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(connection))?;
    Ok(())
}

pub async fn validate_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let row = db!(quota::Entity::find_by_id(1).one(connection))
        .map_err(|_| StoreError::Schema)?
        .ok_or(StoreError::Schema)?;
    if row.schema_version != 1 || !(0..=MAX_JOBS as i32).contains(&row.accepted) {
        return Err(StoreError::Schema);
    }
    db!(E::find().limit(1).all(connection)).map_err(|_| StoreError::Schema)?;
    Ok(())
}

impl JobStore<'_> {
    /// The persistent database identity; all workers on this database should use it as their target node.
    /// NAS and cloud databases each retain their own identity.
    pub async fn node_id(&self) -> Result<String, JobError> {
        let row = db!(crate::entities::metadata::Entity::find_by_id(1).one(&*self.connection))?
            .ok_or(JobError::Schema)?;
        Ok(row.owner_id)
    }

    /// Clone the same Store::jobs() handle for workers and observers to share this signal.
    /// Separately opened pools detect changes through PG Changes or bounded polling.
    pub fn subscribe(&self) -> Result<JobChanges, JobError> {
        self.signal.subscribe()
    }

    /// SQLite observers periodically reread nonterminal jobs to detect commits from external workers.
    /// PG observers use commit notifications across service processes, without idle polling.
    pub fn requires_polling(&self) -> bool {
        self.connection.get_database_backend() == sea_orm::DbBackend::Sqlite
    }

    pub async fn query(&self, key: &JobKey) -> Result<Option<JobSnapshot>, JobError> {
        validate_key(key)?;
        read(&*self.connection, key).await
    }

    pub async fn list(
        &self,
        namespace: &str,
        after_command: Option<&str>,
        limit: u32,
    ) -> Result<Vec<JobSnapshot>, JobError> {
        validate_id(namespace)?;
        if !(1..=MAX_LIST).contains(&limit) {
            return Err(JobError::InvalidRequest);
        }
        let mut query = E::find().filter(C::Namespace.eq(namespace));
        if let Some(after) = after_command {
            validate_id(after)?;
            query = query.filter(C::CommandId.gt(after));
        }
        db!(query
            .order_by_asc(C::CommandId)
            .limit(u64::from(limit))
            .all(&*self.connection))?
        .into_iter()
        .map(snapshot)
        .collect()
    }

    pub async fn changes(&self) -> Result<Changes, JobError> {
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if self.connection.get_database_backend() == DbBackend::Postgres {
            return Ok(Changes::postgres(self.connection.get_postgres_connection_pool()).await?);
        }
        Ok(Changes::local())
    }

    pub async fn submit(&self, request: SubmitJob) -> Result<JobSnapshot, JobError> {
        request.validate()?;
        let key = request.key();
        if let Some(previous) = self.query(&key).await? {
            return deduplicate(previous, &request);
        }
        let transaction = db!(self.connection.begin())?;
        let result = async {
            // Make the first statement in the transaction a write to avoid contention between independent
            // SQLite connections when upgrading a deferred read transaction to a write transaction.
            let reserved = db!(quota::Entity::update_many()
                .col_expr(
                    quota::Column::Accepted,
                    Expr::col(quota::Column::Accepted).add(1)
                )
                .filter(quota::Column::Id.eq(1))
                .filter(quota::Column::Accepted.lt(MAX_JOBS as i32))
                .exec(&transaction))?;
            if reserved.rows_affected == 0 {
                return match read(&transaction, &key).await? {
                    Some(previous) => deduplicate(previous, &request),
                    None => Err(JobError::Capacity),
                };
            }
            let inserted = db!(E::insert(entity::ActiveModel {
                namespace: Set(request.namespace.clone()),
                command_id: Set(request.command_id.clone()),
                target_node: Set(request.target_node.clone()),
                steps: Set(request.steps as i32),
                step_ms: Set(request.step_ms as i32),
                request_digest: Set(request.request_digest()),
                state: Set("pending".into()),
                completed_steps: Set(0),
                attempt: Set(0),
                fencing_token: Set(0),
                claim_token: Set(None),
                worker_id: Set(None),
                lease_until_ms: Set(None),
                result_steps: Set(None),
                failure: Set(None),
            })
            .on_conflict(
                OnConflict::columns([C::Namespace, C::CommandId])
                    .do_nothing()
                    .to_owned()
            )
            .exec_without_returning(&transaction))?;
            if inserted == 0 {
                db!(quota::Entity::update_many()
                    .col_expr(
                        quota::Column::Accepted,
                        Expr::col(quota::Column::Accepted).sub(1)
                    )
                    .filter(quota::Column::Id.eq(1))
                    .exec(&transaction))?;
            } else {
                notify(&transaction).await?;
            }
            let current = read(&transaction, &key).await?.ok_or(JobError::Schema)?;
            deduplicate(current, &request)
        }
        .await;
        let result = finish(transaction, result).await;
        if result.is_ok() {
            self.signal.notify();
        }
        result
    }

    pub async fn cancel(&self, key: &JobKey) -> Result<JobSnapshot, JobError> {
        validate_key(key)?;
        let update = E::update_many()
            .col_expr(
                C::State,
                Expr::case(C::State.eq("pending"), "cancelled")
                    .finally("cancel_requested")
                    .into(),
            )
            .filter(key_condition(key))
            .filter(C::State.is_in(["pending", "running"]));
        if let Some(current) = self.mutate(key, update).await? {
            return Ok(current);
        }
        self.query(key).await?.ok_or(JobError::NotFound)
    }

    /// The candidate query is only a hint; only an atomic UPDATE satisfying the conditions grants execution rights.
    /// Claiming does not rely on in-process locks or a global Owner queue.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn claim(
        &self,
        target_node: &str,
        worker_id: &str,
        lease_ms: u32,
    ) -> Result<Option<JobClaim>, JobError> {
        validate_id(target_node)?;
        validate_id(worker_id)?;
        validate_lease(lease_ms)?;
        let candidates = db!(E::find()
            .filter(C::TargetNode.eq(target_node))
            .filter(eligible(self.backend()))
            .filter(C::Attempt.lt(i64::MAX))
            .filter(C::FencingToken.lt(i64::MAX))
            .order_by_asc(C::Attempt)
            .order_by_asc(C::Namespace)
            .order_by_asc(C::CommandId)
            .limit(16)
            .all(&*self.connection))?;
        for candidate in candidates {
            let key = JobKey {
                namespace: candidate.namespace,
                command_id: candidate.command_id,
            };
            let token = uuid::Uuid::new_v4().to_string();
            let update = E::update_many()
                .col_expr(
                    C::State,
                    Expr::case(C::State.eq("cancel_requested"), "cancel_requested")
                        .finally("running")
                        .into(),
                )
                .col_expr(C::Attempt, Expr::col(C::Attempt).add(1))
                .col_expr(C::FencingToken, Expr::col(C::FencingToken).add(1))
                .col_expr(C::ClaimToken, Expr::val(token.clone()))
                .col_expr(C::WorkerId, Expr::val(worker_id))
                .col_expr(
                    C::LeaseUntilMs,
                    now_ms(self.backend()).add(i64::from(lease_ms)),
                )
                .filter(key_condition(&key))
                .filter(C::FencingToken.eq(candidate.fencing_token))
                .filter(eligible(self.backend()));
            if let Some(snapshot) = self.mutate(&key, update).await? {
                return Ok(Some(JobClaim { snapshot, token }));
            }
        }
        Ok(None)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub async fn heartbeat(
        &self,
        claim: &JobClaim,
        lease_ms: u32,
    ) -> Result<JobSnapshot, JobError> {
        validate_lease(lease_ms)?;
        let update = E::update_many()
            .col_expr(
                C::LeaseUntilMs,
                now_ms(self.backend()).add(i64::from(lease_ms)),
            )
            .filter(self.owned(claim));
        self.mutate(&claim.snapshot.key, update)
            .await?
            .ok_or(JobError::LeaseLost)
    }

    /// Persist the next completed controlled step, rejecting duplicate or out-of-order progress updates.
    /// If concurrent cancellation has taken effect, return progress without advancing it.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn advance(
        &self,
        claim: &JobClaim,
        expected_steps: u32,
    ) -> Result<JobSnapshot, JobError> {
        if expected_steps >= claim.snapshot.steps {
            return Err(JobError::InvalidRequest);
        }
        let update = E::update_many()
            .col_expr(
                C::CompletedSteps,
                Expr::case(C::State.eq("running"), Expr::col(C::CompletedSteps).add(1))
                    .finally(Expr::col(C::CompletedSteps))
                    .into(),
            )
            .filter(self.owned(claim))
            .filter(C::CompletedSteps.eq(expected_steps as i32))
            .filter(C::Steps.gt(expected_steps as i32));
        self.mutate(&claim.snapshot.key, update)
            .await?
            .ok_or(JobError::LeaseLost)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub async fn complete(&self, claim: &JobClaim) -> Result<JobSnapshot, JobError> {
        let cancelled = C::State.eq("cancel_requested");
        let update = terminal_update()
            .col_expr(
                C::State,
                Expr::case(cancelled.clone(), "cancelled")
                    .finally("completed")
                    .into(),
            )
            .col_expr(
                C::ResultSteps,
                Expr::case(cancelled, Expr::val(Option::<i32>::None))
                    .finally(Expr::col(C::CompletedSteps))
                    .into(),
            )
            .filter(self.owned(claim))
            .filter(
                Condition::any()
                    .add(C::State.eq("cancel_requested"))
                    .add(Expr::col(C::CompletedSteps).eq(Expr::col(C::Steps))),
            );
        self.mutate(&claim.snapshot.key, update)
            .await?
            .ok_or(JobError::LeaseLost)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub async fn fail(
        &self,
        claim: &JobClaim,
        failure: JobFailure,
    ) -> Result<JobSnapshot, JobError> {
        let failure = match failure {
            JobFailure::Execution => "execution",
        };
        let cancelled = C::State.eq("cancel_requested");
        let update = terminal_update()
            .col_expr(
                C::State,
                Expr::case(cancelled.clone(), "cancelled")
                    .finally("failed")
                    .into(),
            )
            .col_expr(
                C::Failure,
                Expr::case(cancelled, Expr::val(Option::<String>::None))
                    .finally(failure)
                    .into(),
            )
            .filter(self.owned(claim));
        self.mutate(&claim.snapshot.key, update)
            .await?
            .ok_or(JobError::LeaseLost)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn backend(&self) -> DbBackend {
        self.connection.get_database_backend()
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn owned(&self, claim: &JobClaim) -> Condition {
        key_condition(&claim.snapshot.key)
            .add(C::ClaimToken.eq(&claim.token))
            .add(C::FencingToken.eq(claim.snapshot.fencing_token as i64))
            .add(C::Attempt.eq(claim.snapshot.attempt as i64))
            .add(C::State.is_in(["running", "cancel_requested"]))
            .add(Expr::col(C::LeaseUntilMs).gt(now_ms(self.backend())))
    }

    async fn mutate(
        &self,
        key: &JobKey,
        update: UpdateMany<E>,
    ) -> Result<Option<JobSnapshot>, JobError> {
        let transaction = db!(self.connection.begin())?;
        let result = async {
            let changed = db!(update.exec(&transaction))?;
            if changed.rows_affected == 0 {
                return Ok(None);
            }
            let current = read(&transaction, key).await?.ok_or(JobError::Schema)?;
            notify(&transaction).await?;
            Ok(Some(current))
        }
        .await;
        let result = finish(transaction, result).await;
        if matches!(&result, Ok(Some(_))) {
            self.signal.notify();
        }
        result
    }
}

pub fn validate_id(value: &str) -> Result<(), JobError> {
    if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        Err(JobError::InvalidRequest)
    } else {
        Ok(())
    }
}

fn validate_key(key: &JobKey) -> Result<(), JobError> {
    validate_id(&key.namespace)?;
    validate_id(&key.command_id)
}

pub fn validate_lease(lease_ms: u32) -> Result<(), JobError> {
    if !(MIN_LEASE_MS..=MAX_LEASE_MS).contains(&lease_ms) {
        Err(JobError::InvalidRequest)
    } else {
        Ok(())
    }
}

fn key_condition(key: &JobKey) -> Condition {
    Condition::all()
        .add(C::Namespace.eq(&key.namespace))
        .add(C::CommandId.eq(&key.command_id))
}

#[cfg(not(target_arch = "wasm32"))]
fn eligible(backend: DbBackend) -> Condition {
    Condition::any().add(C::State.eq("pending")).add(
        Condition::all()
            .add(C::State.is_in(["running", "cancel_requested"]))
            .add(Expr::col(C::LeaseUntilMs).lte(now_ms(backend))),
    )
}

/// Use the database clock so clock skew between hosts does not affect leases. Express function names
/// and arithmetic through the query builder rather than concatenating SQL fragments.
#[cfg(not(target_arch = "wasm32"))]
fn now_ms(backend: DbBackend) -> Expr {
    let milliseconds = if backend == DbBackend::Postgres {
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
    milliseconds.cast_as(Alias::new("bigint"))
}

#[cfg(not(target_arch = "wasm32"))]
fn terminal_update() -> UpdateMany<E> {
    E::update_many()
        .col_expr(C::ClaimToken, Expr::val(Option::<String>::None))
        .col_expr(C::LeaseUntilMs, Expr::val(Option::<i64>::None))
}

async fn read(
    connection: &impl ConnectionTrait,
    key: &JobKey,
) -> Result<Option<JobSnapshot>, JobError> {
    db!(E::find_by_id((key.namespace.clone(), key.command_id.clone())).one(connection))?
        .map(snapshot)
        .transpose()
}

fn deduplicate(previous: JobSnapshot, request: &SubmitJob) -> Result<JobSnapshot, JobError> {
    if previous.target_node != request.target_node
        || previous.steps != request.steps
        || previous.step_ms != request.step_ms
        || previous.request_digest != request.request_digest()
    {
        Err(JobError::Conflict)
    } else {
        Ok(previous)
    }
}

fn snapshot(row: entity::Model) -> Result<JobSnapshot, JobError> {
    let state = match row.state.as_str() {
        "pending" => JobState::Pending,
        "running" => JobState::Running,
        "cancel_requested" => JobState::CancelRequested,
        "completed" => JobState::Completed,
        "cancelled" => JobState::Cancelled,
        "failed" => JobState::Failed,
        _ => return Err(JobError::Schema),
    };
    let request = SubmitJob {
        namespace: row.namespace,
        command_id: row.command_id,
        target_node: row.target_node,
        steps: row.steps as u32,
        step_ms: row.step_ms as u32,
    };
    request.validate().map_err(|_| JobError::Schema)?;
    if row.completed_steps < 0
        || row.completed_steps > row.steps
        || row.attempt < 0
        || row.fencing_token != row.attempt
        || row.request_digest != request.request_digest()
        || (matches!(state, JobState::Running | JobState::CancelRequested)
            && (row.claim_token.is_none()
                || row.worker_id.is_none()
                || row.lease_until_ms.is_none()))
        || (state == JobState::Completed && row.result_steps != Some(row.steps))
    {
        return Err(JobError::Schema);
    }
    let failure = match row.failure.as_deref() {
        None => None,
        Some("execution") => Some(JobFailure::Execution),
        _ => return Err(JobError::Schema),
    };
    Ok(JobSnapshot {
        key: request.key(),
        target_node: request.target_node,
        steps: request.steps,
        step_ms: request.step_ms,
        request_digest: row.request_digest,
        state,
        completed_steps: row.completed_steps as u32,
        attempt: row.attempt as u64,
        fencing_token: row.fencing_token as u64,
        worker_id: row.worker_id,
        lease_until_ms: row.lease_until_ms,
        result: row.result_steps.map(|steps| JobResult {
            completed_steps: steps as u32,
        }),
        failure,
    })
}

async fn notify(connection: &impl ConnectionTrait) -> Result<(), JobError> {
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    if connection.get_database_backend() == DbBackend::Postgres {
        crate::notify_changed(connection).await?;
    }
    let _ = connection;
    Ok(())
}

async fn finish<T>(
    transaction: DatabaseTransaction,
    result: Result<T, JobError>,
) -> Result<T, JobError> {
    match result {
        Ok(value) => {
            db!(transaction.commit())?;
            Ok(value)
        }
        Err(error) => {
            db!(transaction.rollback())?;
            Err(error)
        }
    }
}
