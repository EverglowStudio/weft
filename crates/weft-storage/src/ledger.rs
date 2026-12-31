//! Durable command identities, receipt transitions and bounded sequence pages.
//! Products keep their payloads and receipts in typed SeaORM entities. All
//! admission, replay and accounting for one scope share its database row lock.
use crate::repository::db;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction,
    DbBackend, DbErr, EntityTrait, IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Select,
    TransactionOptions, TransactionTrait,
    sea_query::{Expr, Value},
};

/// The original operation and the independent failure to roll it back. The
/// driver cause remains available through the database diagnostic's private API.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("ledger operation and rollback failed")]
pub struct Rollback<E> {
    #[source]
    pub operation: Box<E>,
    pub rollback: crate::DatabaseError,
}

impl<E> Rollback<E> {
    pub fn map<F>(self, convert: impl FnOnce(E) -> F) -> Rollback<F> {
        Rollback {
            operation: Box::new(convert(*self.operation)),
            rollback: self.rollback,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("command identity is already bound to different content")]
    Conflict,
    #[error("ledger resource limit reached")]
    Capacity,
    #[error("invalid stored ledger state")]
    Corrupt,
    #[error("revision does not belong to this command")]
    InvalidRevision,
    #[error("database writer epoch is fenced")]
    Fenced,
    #[error("ledger database operation failed")]
    Database(#[from] DbErr),
    #[error(transparent)]
    Rollback(#[from] Rollback<LedgerError>),
}

pub async fn begin(conn: &DatabaseConnection) -> Result<DatabaseTransaction, DbErr> {
    let backend = conn.get_database_backend();
    db!(conn.begin_with_options(TransactionOptions {
        isolation_level: (backend == DbBackend::Postgres)
            .then_some(sea_orm::IsolationLevel::ReadCommitted),
        sqlite_transaction_mode: (backend == DbBackend::Sqlite)
            .then_some(sea_orm::SqliteTransactionMode::Immediate),
        ..Default::default()
    }))
}

/// Start a write transaction and enforce `store`'s `WriterFence` before returning.
pub async fn begin_fenced(store: &crate::Store) -> Result<DatabaseTransaction, crate::StoreError> {
    if matches!(store.writer_fence(), crate::WriterFence::ReadOnly) {
        return Err(crate::StoreError::Fenced);
    }
    let tx = begin(&store.connection).await?;
    if let Err(error) = store.verify_writer_fence(&tx).await {
        return match db!(tx.rollback()) {
            Ok(()) => Err(error),
            Err(cleanup) => Err(crate::StoreError::Cleanup {
                primary: Box::new(error),
                cleanup: Box::new(cleanup.into()),
            }),
        };
    }
    Ok(tx)
}

pub async fn finish<T, E>(
    tx: DatabaseTransaction,
    result: Result<T, E>,
    database: impl FnOnce(DbErr) -> E,
    both: impl FnOnce(Rollback<E>) -> E,
) -> Result<T, E> {
    match result {
        Ok(value) => db!(tx.commit()).map(|()| value).map_err(database),
        Err(operation) => match db!(tx.rollback()) {
            Ok(()) => Err(operation),
            Err(rollback) => Err(both(Rollback {
                operation: Box::new(operation),
                rollback: rollback.into(),
            })),
        },
    }
}

/// The first statement obtains the actual database writer lock, including
/// across PostgreSQL pools. The metadata query runs only after that lock.
pub async fn lock<E: EntityTrait>(
    tx: &DatabaseTransaction,
    _: E,
    key: E::Column,
    value: impl Into<Value>,
) -> Result<E::Model, LedgerError> {
    let value = value.into();
    let condition = key.eq(value.clone());
    if tx.get_database_backend() == DbBackend::Sqlite {
        // `ledger::begin` already holds SQLite `BEGIN IMMEDIATE`; avoid dirtying
        // a WAL page on read-only or no-op transactions while still enforcing
        // single-row existence.
        let mut rows = db!(E::find().filter(condition).limit(2).all(tx))?;
        if rows.len() != 1 {
            return Err(LedgerError::Corrupt);
        }
        return Ok(rows.pop().expect("single metadata row checked"));
    }
    let changed = db!(E::update_many()
        .col_expr(key, Expr::value(value))
        .filter(condition.clone())
        .exec(tx))?;
    if changed.rows_affected != 1 {
        return Err(LedgerError::Corrupt);
    }
    db!(E::find().filter(condition).one(tx))?.ok_or(LedgerError::Corrupt)
}

#[cfg(not(target_arch = "wasm32"))]
pub type LedgerFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;
#[cfg(target_arch = "wasm32")]
pub type LedgerFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + 'a>>;

/// Owns the locked counters and the command transaction. Callers can borrow
/// request payloads while making several statements without copying them.
pub struct Scope<E: EntityTrait> {
    pub transaction: DatabaseTransaction,
    pub state: E::Model,
    original: E::Model,
}

impl<E: EntityTrait> Scope<E>
where
    E::Model: IntoActiveModel<E::ActiveModel> + PartialEq,
    E::ActiveModel: Send,
{
    pub async fn open(
        conn: &DatabaseConnection,
        entity: E,
        key: E::Column,
        value: impl Into<Value>,
    ) -> Result<Self, LedgerError> {
        let transaction = begin(conn).await?;
        match lock(&transaction, entity, key, value).await {
            Ok(state) => Ok(Self {
                transaction,
                original: state.clone(),
                state,
            }),
            Err(error) => {
                finish(
                    transaction,
                    Err(error),
                    LedgerError::from,
                    LedgerError::Rollback,
                )
                .await
            }
        }
    }

    pub async fn open_fenced(
        store: &crate::Store,
        entity: E,
        key: E::Column,
        value: impl Into<Value>,
    ) -> Result<Self, LedgerError> {
        let fence = store.writer_fence();
        if matches!(fence, crate::WriterFence::ReadOnly) {
            return Err(LedgerError::Fenced);
        }
        let transaction = begin(&store.connection).await?;
        if let Err(error) =
            crate::file_lifecycle::lock_metadata_shared_fenced(&transaction, &fence).await
        {
            let primary = match error {
                crate::file_lifecycle::LockError::Fenced => LedgerError::Fenced,
                crate::file_lifecycle::LockError::MetadataRowCount => LedgerError::Corrupt,
                crate::file_lifecycle::LockError::Database(error) => LedgerError::Database(error),
            };
            return finish(
                transaction,
                Err(primary),
                LedgerError::from,
                LedgerError::Rollback,
            )
            .await;
        }
        match lock(&transaction, entity, key, value).await {
            Ok(state) => Ok(Self {
                transaction,
                original: state.clone(),
                state,
            }),
            Err(error) => {
                finish(
                    transaction,
                    Err(error),
                    LedgerError::from,
                    LedgerError::Rollback,
                )
                .await
            }
        }
    }

    pub async fn finish<T, X>(
        self,
        result: Result<T, X>,
        error: fn(LedgerError) -> X,
        both: fn(Rollback<X>) -> X,
    ) -> Result<T, X> {
        let result = async {
            let value = result?;
            if self.state != self.original {
                db!(self
                    .state
                    .into_active_model()
                    .reset_all()
                    .update(&self.transaction))
                .map_err(|e| error(e.into()))?;
            }
            Ok(value)
        }
        .await;
        finish(self.transaction, result, |e| error(e.into()), both).await
    }
}

/// Run a product mutation against a locked scope and commit the changed
/// counters with its commands and receipts in one transaction.
pub async fn write_scope<E, T, F, X>(
    conn: &DatabaseConnection,
    entity: E,
    key: E::Column,
    value: impl Into<Value>,
    error: fn(LedgerError) -> X,
    both: fn(Rollback<X>) -> X,
    action: F,
) -> Result<T, X>
where
    E: EntityTrait,
    E::Model: IntoActiveModel<E::ActiveModel> + PartialEq,
    E::ActiveModel: Send,
    F: for<'a> FnOnce(&'a DatabaseTransaction, &'a mut E::Model) -> LedgerFuture<'a, Result<T, X>>,
{
    let mut scope = Scope::open(conn, entity, key, value).await.map_err(error)?;
    let result = action(&scope.transaction, &mut scope.state).await;
    scope.finish(result, error, both).await
}

/// Resolve an immutable command identity inside its scope. The identity can
/// be a composite key; the caller's entity query supplies the complete key.
pub async fn replay<E: EntityTrait, D: PartialEq + ?Sized>(
    conn: &impl ConnectionTrait,
    identity: Select<E>,
    digest: &D,
    stored: impl FnOnce(&E::Model) -> &D,
) -> Result<Option<E::Model>, LedgerError> {
    let row = db!(identity.one(conn))?;
    if let Some(row) = row.as_ref() {
        verify(stored(row), digest)?;
    }
    Ok(row)
}

pub fn verify<D: PartialEq + ?Sized>(stored: &D, requested: &D) -> Result<(), LedgerError> {
    if stored == requested {
        Ok(())
    } else {
        Err(LedgerError::Conflict)
    }
}

/// Both stored and resulting budget values must be representable. A release
/// cannot conceal a corrupt negative counter.
pub fn charge(current: i64, delta: i64, limit: i64) -> Result<i64, LedgerError> {
    if !(0..=limit).contains(&current) {
        return Err(LedgerError::Corrupt);
    }
    let next = current.checked_add(delta).ok_or(LedgerError::Capacity)?;
    if next < 0 {
        return Err(LedgerError::Corrupt);
    }
    if next > limit {
        return Err(LedgerError::Capacity);
    }
    Ok(next)
}

/// One admission or release accounts for both dimensions together.
pub struct Budget {
    pub rows: i64,
    pub bytes: i64,
}

impl Budget {
    pub fn apply(
        &self,
        rows: &mut i64,
        bytes: &mut i64,
        row_delta: i64,
        byte_delta: i64,
    ) -> Result<(), LedgerError> {
        let next_rows = charge(*rows, row_delta, self.rows)?;
        let next_bytes = charge(*bytes, byte_delta, self.bytes)?;
        (*rows, *bytes) = (next_rows, next_bytes);
        Ok(())
    }
}

pub fn advance(revision: &mut i64) -> Result<i64, LedgerError> {
    *revision = charge(*revision, 1, i64::MAX)?;
    Ok(*revision)
}

/// Monotone allocation for a newly admitted command. Replays do not call this.
pub fn allocate(next: &mut i64, count: &mut i64, max_rows: i64) -> Result<i64, LedgerError> {
    let sequence = *next;
    if sequence <= 0 {
        return Err(LedgerError::Corrupt);
    }
    let rows = charge(*count, 1, max_rows)?;
    advance(next)?;
    *count = rows;
    Ok(sequence)
}

#[derive(Clone, Copy)]
pub struct ReceiptState {
    pub sequence: i64,
    pub revision: i64,
    pub withdrawn: bool,
    pub acknowledged: i64,
}

impl ReceiptState {
    /// A replayed withdrawal keeps its first revision forever.
    pub fn withdraw(self) -> bool {
        !self.withdrawn
    }

    /// Stale submission ACKs cannot conceal a later withdrawal.
    pub fn acknowledge(self, revision: i64) -> Result<bool, LedgerError> {
        if revision != self.sequence && revision != self.revision {
            return Err(LedgerError::InvalidRevision);
        }
        Ok(revision == self.revision && revision != self.acknowledged)
    }

    /// Project a receipt arriving through another route without regressing a
    /// prior withdrawal or acknowledgment. Returns whether to store it.
    pub fn observes(self, next: Self) -> Result<bool, LedgerError> {
        verify(&self.sequence, &next.sequence)?;
        if next.revision < self.revision {
            return Ok(false);
        }
        if self.withdrawn && !next.withdrawn {
            return Err(LedgerError::Conflict);
        }
        if next.revision == self.revision {
            verify(&self.withdrawn, &next.withdrawn)?;
            if next.acknowledged < self.acknowledged {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// A write-ahead attempt persists before external dispatch. Recovery may send
/// only work that was never issued or whose prerequisite rejection was confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    Attempted,
    InputNotReady,
    Uncertain,
    Failed,
}

impl DeliveryState {
    pub fn recovered(self) -> Self {
        match self {
            Self::Attempted => Self::Uncertain,
            value => value,
        }
    }

    pub fn may_dispatch(self) -> bool {
        matches!(self, Self::Pending | Self::InputNotReady)
    }
}

/// Bound the SQL fetch to a single, ordered limit-plus-one window.
pub fn sequence_page<E: EntityTrait>(
    query: Select<E>,
    sequence: E::Column,
    after: u64,
    limit: u32,
) -> Select<E> {
    query
        .filter(sequence.gt(after as i64))
        .order_by_asc(sequence)
        .limit(u64::from(limit) + 1)
}

pub struct Page<T> {
    pub entries: Vec<T>,
    pub through: u64,
    pub has_more: bool,
}

impl<T> Page<T> {
    /// Consume a limit-plus-one ordered SQL result. A row that does not fit
    /// cannot advance the cursor or force the next page to skip it.
    pub fn collect<R, E>(
        rows: impl IntoIterator<Item = R>,
        after: u64,
        limit: u32,
        available_bytes: usize,
        invalid: fn() -> E,
        mut project: impl FnMut(R) -> Result<(u64, usize, T), E>,
    ) -> Result<Self, E> {
        if limit == 0 || after > i64::MAX as u64 {
            return Err(invalid());
        }
        let mut remaining = available_bytes;
        let mut page = Self {
            entries: Vec::new(),
            through: after,
            has_more: false,
        };
        for row in rows {
            if page.entries.len() == limit as usize {
                page.has_more = true;
                break;
            }
            let (sequence, bytes, entry) = project(row)?;
            if sequence <= page.through
                || sequence > i64::MAX as u64
                || (page.entries.is_empty() && bytes > remaining)
            {
                return Err(invalid());
            }
            if bytes > remaining {
                page.has_more = true;
                break;
            }
            remaining -= bytes;
            page.through = sequence;
            page.entries.push(entry);
        }
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn rollback_failure_preserves_the_operation_and_private_driver_error() {
        let conn = sea_orm::Database::connect("sqlite::memory:").await.unwrap();
        // SQLx treats a rollback after the transaction ended as success.
        // Remove only its nested savepoint so SQLite rejects the rollback.
        let outer = begin(&conn).await.unwrap();
        outer
            .execute_unprepared("SAVEPOINT before_nested")
            .await
            .unwrap();
        let tx = outer.begin().await.unwrap();
        tx.execute_unprepared("ROLLBACK TO before_nested")
            .await
            .unwrap();
        let failure = finish::<(), _>(
            tx,
            Err(LedgerError::Conflict),
            LedgerError::from,
            LedgerError::Rollback,
        )
        .await
        .unwrap_err();
        outer.execute_unprepared("ROLLBACK").await.unwrap();
        outer.rollback().await.unwrap();
        let LedgerError::Rollback(failure) = failure else {
            panic!("expected both failures")
        };
        assert!(matches!(*failure.operation, LedgerError::Conflict));
        assert!(failure.rollback.private_cause().is_some());
        conn.close().await.unwrap();
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    #[tokio::test]
    #[ignore = "requires a dedicated WEFT_TEST_DATABASE_URL"]
    async fn postgres_lost_transaction_keeps_both_failures() {
        use sea_orm::{Database, Statement};

        let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
        let conn = Database::connect(&url).await.unwrap();
        let control = Database::connect(&url).await.unwrap();
        let tx = begin(&conn).await.unwrap();
        let process: i32 = tx
            .query_one_raw(Statement::from_string(
                DbBackend::Postgres,
                "SELECT pg_backend_pid() AS pid",
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get("", "pid")
            .unwrap();
        // Terminate exactly the checkout created above, then roll it back.
        let terminated: bool = control
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "SELECT pg_terminate_backend($1, 5000) AS stopped",
                [process.into()],
            ))
            .await
            .unwrap()
            .unwrap()
            .try_get("", "stopped")
            .unwrap();
        assert!(terminated);
        let failure = finish::<(), _>(
            tx,
            Err(LedgerError::Conflict),
            LedgerError::from,
            LedgerError::Rollback,
        )
        .await
        .unwrap_err();
        let LedgerError::Rollback(failure) = failure else {
            panic!("expected both failures")
        };
        assert!(matches!(*failure.operation, LedgerError::Conflict));
        assert!(failure.rollback.private_cause().is_some());
        control.close().await.unwrap();
        conn.close().await.unwrap();
    }

    #[test]
    fn transactions_keep_command_identity_budget_and_withdrawal_history() {
        assert!(matches!(
            verify(b"first", b"other"),
            Err(LedgerError::Conflict)
        ));
        assert_eq!(
            DeliveryState::Attempted.recovered(),
            DeliveryState::Uncertain
        );
        assert!(!DeliveryState::Uncertain.may_dispatch());
        assert!(!DeliveryState::Attempted.may_dispatch());
        assert!(DeliveryState::InputNotReady.may_dispatch());
        let mut next = 1;
        let mut count = 0;
        assert_eq!(allocate(&mut next, &mut count, 1).unwrap(), 1);
        assert!(matches!(
            allocate(&mut next, &mut count, 1),
            Err(LedgerError::Capacity)
        ));
        assert_eq!((next, count), (2, 1));
        let mut bytes = 3;
        let budget = Budget { rows: 2, bytes: 4 };
        assert!(matches!(
            budget.apply(&mut count, &mut bytes, 1, 2),
            Err(LedgerError::Capacity)
        ));
        assert_eq!((count, bytes), (1, 3));
        let receipt = ReceiptState {
            sequence: 1,
            revision: 2,
            withdrawn: true,
            acknowledged: 0,
        };
        assert!(!receipt.withdraw());
        assert!(!receipt.acknowledge(1).unwrap());
        assert!(receipt.acknowledge(2).unwrap());
        assert!(matches!(
            receipt.acknowledge(3),
            Err(LedgerError::InvalidRevision)
        ));
        assert!(Page::collect([1], 0, 2, 1, || (), |n| Ok((n, 2, n))).is_err());
        let page = Page::collect([1, 2, 3], 0, 3, 4, || (), |n| Ok::<_, ()>((n, 2, n))).unwrap();
        assert_eq!(
            (page.entries, page.through, page.has_more),
            (vec![1, 2], 2, true)
        );
    }
}
