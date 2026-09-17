use crate::entities::{counter, receipt, replica_cursor, replica_fact, replica_workspace};
use sea_orm::{
    ActiveModelTrait, ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DbBackend,
    DbErr, EntityTrait, QuerySelect, Schema, Set, TransactionTrait, sea_query::OnConflict,
};
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

// The official async and sync packages share the same ORM API; only whether execution needs await varies by target.
#[cfg(not(target_arch = "wasm32"))]
macro_rules! db {
    ($call:expr) => {
        $call.await
    };
}

#[cfg(target_arch = "wasm32")]
macro_rules! db {
    ($call:expr) => {
        $call
    };
}

pub(crate) use db;

const SCHEMA_VERSION: i32 = 1;
const COUNTER_ID: i32 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub owner_id: String,
    pub value: i64,
    pub revision: u64,
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum StoreError {
    #[error("workspace must contain 1..128 ASCII letters, digits, hyphens, underscores or dots")]
    InvalidWorkspace,
    #[error(
        "operation requires an id of 1..128 bytes, counter.add.v1 and a canonical signed i64 payload"
    )]
    InvalidOperation,
    #[error("remote replica id must contain 1..128 UTF-8 bytes")]
    InvalidReplica,
    #[error(
        "page must be contiguous, contain at most 64 entries and use signed BIGINT sequence bounds"
    )]
    InvalidPage,
    #[error("remote cursor changed; read the durable cursor before retrying")]
    CursorConflict,
    #[error("commandId must contain 1..128 UTF-8 bytes")]
    InvalidCommand,
    #[error("commandId was already used with another delta")]
    Conflict,
    #[error("receipt capacity reached; receipts are never evicted")]
    Capacity,
    #[error("counter or revision overflow")]
    Overflow,
    #[error("unsupported database URL")]
    InvalidDatabase,
    #[error("database schema is unavailable or unsupported; run the server migration first")]
    Schema,
    #[error("database operation failed")]
    Database,
    #[error("browser OPFS storage is unavailable or already owned by another worker")]
    BrowserStorage,
}

impl From<DbErr> for StoreError {
    fn from(_: DbErr) -> Self {
        // ORM errors may contain connection URLs, SQL parameters, or server text; keep them out of the UI and logs.
        Self::Database
    }
}

pub struct Store {
    pub(crate) connection: DatabaseConnection,
    // Field drop order releases the SQLite connection before closing the OPFS handle.
    #[cfg(target_arch = "wasm32")]
    _lease: crate::browser::Lease,
}

impl Store {
    async fn connect(url: &str) -> Result<Self, StoreError> {
        let sqlite = url.starts_with("sqlite:");
        if !sqlite
            && !(cfg!(feature = "postgres")
                && (url.starts_with("postgres:") || url.starts_with("postgresql:")))
        {
            return Err(StoreError::InvalidDatabase);
        }
        #[cfg(target_arch = "wasm32")]
        let lease = crate::browser::Lease::acquire().await?;
        let url = url.to_owned();
        #[cfg(not(target_arch = "wasm32"))]
        let url = if sqlite && !url.contains('?') && !url.contains(":memory:") {
            format!("{url}?mode=rwc")
        } else {
            url
        };
        let mut options = ConnectOptions::new(url);
        options.sqlx_logging(false);
        #[cfg(not(target_arch = "wasm32"))]
        options
            .max_connections(if sqlite { 1 } else { 8 })
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .acquire_timeout(Duration::from_secs(5));
        let connection = db!(Database::connect(options))?;
        Ok(Self {
            connection,
            #[cfg(target_arch = "wasm32")]
            _lease: lease,
        })
    }

    pub async fn open(url: &str) -> Result<Self, StoreError> {
        let store = Self::connect(url).await?;
        if store.connection.get_database_backend() == DbBackend::Sqlite {
            store.bootstrap().await?;
        }
        // PG service processes only validate; a separate migration process executes DDL.
        let row = db!(counter::Entity::find_by_id(COUNTER_ID).one(&store.connection))
            .map_err(|_| StoreError::Schema)?
            .ok_or(StoreError::Schema)?;
        if row.schema_version != SCHEMA_VERSION || row.revision < 0 {
            return Err(StoreError::Schema);
        }
        // Read all columns even when new tables are empty; a normal PG open does not execute DDL.
        db!(replica_workspace::Entity::find()
            .limit(1)
            .all(&store.connection))
        .map_err(|_| StoreError::Schema)?;
        db!(replica_fact::Entity::find().limit(1).all(&store.connection))
            .map_err(|_| StoreError::Schema)?;
        db!(replica_cursor::Entity::find()
            .limit(1)
            .all(&store.connection))
        .map_err(|_| StoreError::Schema)?;
        crate::documents::validate_schema(&store.connection)
            .await
            .map_err(|_| StoreError::Schema)?;
        crate::jobs::validate_schema(&store.connection).await?;
        crate::pairings::check_schema(&store.connection).await?;
        Ok(store)
    }

    pub async fn migrate(url: &str) -> Result<(), StoreError> {
        let store = Self::connect(url).await?;
        store.bootstrap().await?;
        store.close().await
    }

    async fn bootstrap(&self) -> Result<(), StoreError> {
        // Acquire a write lock at the start of SQLite initialization to avoid read-lock upgrade contention on an existing schema.
        // This lock serializes only initialization transactions, not worker execution or PostgreSQL transactions.
        let transaction = db!(self
            .connection
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: (self.connection.get_database_backend()
                    == DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }))?;
        let schema = Schema::new(self.connection.get_database_backend());
        db!(transaction.execute(
            schema
                .create_table_from_entity(counter::Entity)
                .if_not_exists()
        ))?;
        db!(transaction.execute(
            schema
                .create_table_from_entity(receipt::Entity)
                .if_not_exists()
        ))?;
        db!(transaction.execute(
            schema
                .create_table_from_entity(replica_workspace::Entity)
                .if_not_exists()
        ))?;
        db!(transaction.execute(
            schema
                .create_table_from_entity(replica_fact::Entity)
                .if_not_exists()
        ))?;
        db!(transaction.execute(
            schema
                .create_table_from_entity(replica_cursor::Entity)
                .if_not_exists()
        ))?;
        for mut index in schema.create_index_from_entity(replica_fact::Entity) {
            db!(transaction.execute(index.if_not_exists()))?;
        }
        db!(counter::Entity::insert(counter::ActiveModel {
            id: Set(COUNTER_ID),
            schema_version: Set(SCHEMA_VERSION),
            owner_id: Set(format!("owner-{}", uuid::Uuid::new_v4())),
            value: Set(0),
            revision: Set(0),
        })
        .on_conflict(
            OnConflict::column(counter::Column::Id)
                .do_nothing()
                .to_owned()
        )
        .exec_without_returning(&transaction))?;
        crate::documents::create_schema(&transaction)
            .await
            .map_err(|_| StoreError::Database)?;
        crate::jobs::create_schema(&transaction).await?;
        crate::pairings::create_schema(&transaction).await?;
        db!(transaction.commit())?;
        Ok(())
    }

    pub async fn query(&self) -> Result<Snapshot, StoreError> {
        let row = db!(counter::Entity::find_by_id(COUNTER_ID).one(&self.connection))?
            .ok_or(StoreError::Schema)?;
        snapshot(row.owner_id, row.value, row.revision)
    }

    /// Subscribe to notifications before querying the initial value to avoid missing commits during subscription setup.
    pub async fn changes(&self) -> Result<crate::Changes, StoreError> {
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if self.connection.get_database_backend() == DbBackend::Postgres {
            return crate::Changes::postgres(self.connection.get_postgres_connection_pool()).await;
        }
        Ok(crate::Changes::local())
    }

    pub async fn add(
        &self,
        id: String,
        delta: i64,
        max_receipts: usize,
    ) -> Result<Snapshot, StoreError> {
        if id.is_empty() || id.len() > 128 {
            return Err(StoreError::InvalidCommand);
        }
        let transaction = db!(self.connection.begin())?;
        let query = counter::Entity::find_by_id(COUNTER_ID);
        // The sole database actor serializes SQLite commits; PG row locks cover all service processes.
        let query = if self.connection.get_database_backend() == DbBackend::Postgres {
            query.lock_exclusive()
        } else {
            query
        };
        let current = db!(query.one(&transaction))?.ok_or(StoreError::Schema)?;
        if let Some(previous) = db!(receipt::Entity::find_by_id(id.clone()).one(&transaction))? {
            db!(transaction.rollback())?;
            return if previous.delta == delta {
                snapshot(current.owner_id, previous.value, previous.revision)
            } else {
                Err(StoreError::Conflict)
            };
        }
        // Each new command adds exactly one receipt and one revision in the same transaction, with no eviction.
        if current.revision < 0 || current.revision as u64 >= max_receipts as u64 {
            db!(transaction.rollback())?;
            return Err(StoreError::Capacity);
        }
        let Some(value) = current.value.checked_add(delta) else {
            db!(transaction.rollback())?;
            return Err(StoreError::Overflow);
        };
        let Some(revision) = current.revision.checked_add(1) else {
            db!(transaction.rollback())?;
            return Err(StoreError::Overflow);
        };
        let owner_id = current.owner_id.clone();
        let mut row: counter::ActiveModel = current.into();
        row.value = Set(value);
        row.revision = Set(revision);
        db!(row.update(&transaction))?;
        db!(receipt::ActiveModel {
            command_id: Set(id),
            delta: Set(delta),
            value: Set(value),
            revision: Set(revision),
        }
        .insert(&transaction))?;
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if self.connection.get_database_backend() == DbBackend::Postgres {
            // Use the same transaction as the data and receipt. Rollback sends no notification, and commit failure cannot publish false success.
            crate::changes::notify(&transaction).await?;
        }
        db!(transaction.commit())?;
        snapshot(owner_id, value, revision)
    }

    pub async fn close(self) -> Result<(), StoreError> {
        db!(self.connection.close_by_ref())?;
        drop(self.connection);
        #[cfg(target_arch = "wasm32")]
        self._lease.release()?;
        Ok(())
    }
}

fn snapshot(owner_id: String, value: i64, revision: i64) -> Result<Snapshot, StoreError> {
    let revision = u64::try_from(revision).map_err(|_| StoreError::Schema)?;
    Ok(Snapshot {
        owner_id,
        value,
        revision,
    })
}
