use crate::entities::metadata;
use sea_orm::{
    ColumnTrait, ConnectOptions, ConnectionTrait, Database, DatabaseConnection,
    DatabaseTransaction, DbBackend, DbErr, EntityTrait, QueryFilter, Schema, Set, TransactionTrait,
    sea_query::{Expr, OnConflict},
};
use std::sync::{Arc, RwLock, atomic::AtomicBool};
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

pub(crate) mod shuffle;

// The official async and sync packages share the same ORM API; only whether execution needs await varies by target.
#[cfg(not(target_arch = "wasm32"))]
#[macro_export]
macro_rules! db {
    ($call:expr) => {
        $call.await
    };
}

#[cfg(target_arch = "wasm32")]
#[macro_export]
macro_rules! db {
    ($call:expr) => {
        $call
    };
}

pub(crate) use db;

const SCHEMA_VERSION: i32 = 8;
const METADATA_ID: i32 = 1;
#[cfg(not(target_arch = "wasm32"))]
const SQLITE_READ_POOL_MAX_CONNECTIONS: u32 = 4;

/// Process-level writer epoch fence enforced on database write transactions.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum WriterFence {
    #[default]
    Unfenced,
    ReadOnly,
    Active {
        epoch: i64,
        holder_id: String,
    },
}

#[derive(Clone, Debug, thiserror::Error)]
pub enum StoreError {
    #[error("unsupported database URL")]
    InvalidDatabase,
    #[error("database schema is unavailable or unsupported; run the server migration first")]
    Schema,
    #[error("database writer epoch is fenced")]
    Fenced,
    #[error("database operation failed")]
    Database(#[from] crate::DatabaseError),
    #[error("browser OPFS storage is unavailable or already owned by another worker")]
    BrowserStorage,
    #[error("{primary}; storage cleanup also failed: {cleanup}")]
    Cleanup {
        #[source]
        primary: Box<StoreError>,
        cleanup: Box<StoreError>,
    },
}

impl From<DbErr> for StoreError {
    fn from(error: DbErr) -> Self {
        Self::Database(error.into())
    }
}

pub struct Store {
    pub(crate) connection: DatabaseConnection,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) read_connection: Option<DatabaseConnection>,
    pub(crate) writer_fence: Arc<RwLock<WriterFence>>,
    pub(crate) publication_objects_present: Arc<AtomicBool>,
    pub(crate) body_cache: std::sync::Mutex<crate::items::BodyCache>,
    pub(crate) item_cache: std::sync::Mutex<crate::items::ItemCache>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) item_read_snapshot: Option<PinnedItemReads>,
    // Field drop order releases the SQLite connection before closing the OPFS handle.
    #[cfg(target_arch = "wasm32")]
    _lease: crate::browser::Lease,
}

/// Lightweight cloneable handle for bounded concurrent Item reads outside a serialized actor.
#[derive(Clone)]
pub struct ItemReadHandle {
    pub(crate) connection: DatabaseConnection,
    backend: DbBackend,
    concurrent_reads: bool,
    pub(crate) publication_objects_present: Arc<AtomicBool>,
}

impl ItemReadHandle {
    pub fn backend(&self) -> DbBackend {
        self.backend
    }

    /// True when this handle can run read transactions concurrently with the primary
    /// writer connection (PostgreSQL pool or file-backed SQLite WAL read pool;
    /// false on in-memory SQLite and wasm32).
    pub fn concurrent_reads(&self) -> bool {
        self.concurrent_reads
    }

    pub async fn item_query_snapshot(&self) -> crate::items::ItemResult<DatabaseTransaction> {
        crate::items::begin_item_read_snapshot(&self.connection).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) struct PinnedItemReads {
    pub tx: sea_orm::DatabaseTransaction,
    pub assertions: std::sync::Mutex<crate::items::PinnedAssertions>,
    #[cfg(test)]
    pub assertion_scans: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub assertion_scan_ns: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    pub vm_blocks: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(all(test, not(target_arch = "wasm32")))]
impl PinnedItemReads {
    // The pin owns one connection. Count approximate instruction blocks on
    // that connection, including all probes, ordered scans and hydration.
    async fn count_vm_blocks(
        pool: &sqlx::SqlitePool,
    ) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
        let steps = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let blocks = steps.clone();
        let mut conn = pool.acquire().await.unwrap();
        conn.lock_handle()
            .await
            .unwrap()
            .set_progress_handler(1000, move || {
                blocks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                true
            });
        steps
    }
}

/// A stable Item projection on a separate, read-only SQLite connection.
#[cfg(not(target_arch = "wasm32"))]
pub struct ItemReadSnapshot {
    store: tokio::sync::Mutex<Store>,
    version: crate::items::ItemReadVersion,
}

#[cfg(not(target_arch = "wasm32"))]
impl ItemReadSnapshot {
    pub fn version(&self) -> &crate::items::ItemReadVersion {
        &self.version
    }

    /// Serialize nested query transactions on the pinned connection.
    pub async fn read<T>(&self, operation: impl AsyncFnOnce(&Store) -> T) -> T {
        let store = self.store.lock().await;
        operation(&store).await
    }
}

impl Store {
    async fn connect(url: &str, create_sqlite: bool) -> Result<Self, StoreError> {
        let sqlite = url.starts_with("sqlite:");
        #[cfg(target_arch = "wasm32")]
        let _ = create_sqlite;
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
            .max_connections(if sqlite { 1 } else { 16 })
            .min_connections(1)
            .connect_timeout(Duration::from_secs(5))
            .acquire_timeout(Duration::from_secs(5));
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if !sqlite {
            // Graph/EAV dictionary columns (type_id, relation_id, path_id) are
            // heavily skewed across types in the same table. Force custom plans
            // so dense executions on a pooled connection never lock sparse
            // queries into a full-scan generic plan.
            options.map_sqlx_postgres_opts(|pg| {
                pg.options([("plan_cache_mode", "force_custom_plan")])
            });
        }
        #[cfg(not(target_arch = "wasm32"))]
        if sqlite {
            options.map_sqlx_sqlite_opts(move |options| {
                // Independent native Store owners retain read snapshots while
                // another connection commits. Rollback journals block that writer.
                // Give consecutive metadata batches a chance to reuse hot B-tree pages
                // before SQLite copies their WAL frames back to the database file.
                // Keep the normal 2 MiB read cache. A write transaction can retain
                // up to 2,048 dirty pages before spilling and revisiting the same page.
                let options = options
                    .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
                    .pragma("wal_autocheckpoint", "4096")
                    .pragma("cache_spill", "2048");
                if create_sqlite {
                    options
                } else {
                    // Apply after SQLx parses the URL, overriding even an explicit mode=rwc.
                    options.create_if_missing(false)
                }
            });
        }
        let connection = db!(Database::connect(options))?;
        let store = Self {
            connection,
            #[cfg(not(target_arch = "wasm32"))]
            read_connection: None,
            writer_fence: Arc::new(RwLock::new(WriterFence::Unfenced)),
            publication_objects_present: Arc::new(AtomicBool::new(false)),
            body_cache: Default::default(),
            item_cache: Default::default(),
            #[cfg(not(target_arch = "wasm32"))]
            item_read_snapshot: None,
            #[cfg(target_arch = "wasm32")]
            _lease: lease,
        };
        #[cfg(not(target_arch = "wasm32"))]
        if sqlite {
            let result = store.initialize_sqlite().await;
            return store.finish_open(result).await;
        }
        Ok(store)
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn initialize_sqlite(&self) -> Result<(), StoreError> {
        let pool = self.connection.get_sqlite_connection_pool();
        let mut connection = pool
            .acquire()
            .await
            .map_err(|error| DbErr::Conn(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        // This connection setting reads the schema and can recover a hot journal.
        // Run it after acquisition, outside the five-second pool wait budget,
        // while startup owns the Store and can await its close on failure.
        sqlx::query("PRAGMA cache_size = -2048")
            .execute(&mut *connection)
            .await
            .map_err(|error| DbErr::Exec(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        // Keep the same parsed identity and create-if-missing policy on future
        // connections. Hold this checkout until the replacement options are set.
        let options = (*pool.connect_options())
            .clone()
            .pragma("cache_size", "-2048");
        pool.set_connect_options(options);
        Ok(())
    }

    /// Raise or lower SQLite's connection page cache for bulk import sessions without
    /// altering the default 2 MiB limit on normal `Store::open` handles or durability mode.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn set_sqlite_cache_kib(&self, kib: u32) -> Result<(), StoreError> {
        if self.connection.get_database_backend() != sea_orm::DbBackend::Sqlite {
            return Ok(());
        }
        let kib = kib.clamp(2_048, 524_288);
        let cache_pragma = format!("-{kib}");
        let spill_pages = (kib / 4).max(2_048).to_string();
        let pool = self.connection.get_sqlite_connection_pool();
        let mut connection = pool
            .acquire()
            .await
            .map_err(|error| DbErr::Conn(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA cache_size = {cache_pragma}"
        )))
        .execute(&mut *connection)
        .await
        .map_err(|error| DbErr::Exec(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA cache_spill = {spill_pages}"
        )))
        .execute(&mut *connection)
        .await
        .map_err(|error| DbErr::Exec(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        let options = (*pool.connect_options())
            .clone()
            .pragma("cache_size", cache_pragma)
            .pragma("cache_spill", spill_pages);
        pool.set_connect_options(options);
        Ok(())
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn open_sqlite_read_pool(&mut self) -> Result<(), StoreError> {
        if self.connection.get_database_backend() != DbBackend::Sqlite {
            return Ok(());
        }
        let pool = self.connection.get_sqlite_connection_pool();
        let primary_options = pool.connect_options();
        if primary_options.get_filename().as_os_str().is_empty() {
            return Ok(());
        }
        // Ask SQLite itself whether `main` is backed by a real file rather than parsing
        // raw URLs (which misses percent-encoded `mode=%6demory` and other URI forms).
        // SQLite reports an empty `file` string for all in-memory and temporary databases.
        let main_file: Option<String> =
            sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
                .fetch_optional(pool)
                .await
                .map_err(|error| DbErr::Query(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        if main_file.as_deref().unwrap_or("").is_empty() {
            return Ok(());
        }
        // Always use a private SQLite cache on WAL readers so a `?cache=shared` primary
        // write transaction never table-locks concurrent read-only snapshots.
        let options = (*primary_options)
            .clone()
            .create_if_missing(false)
            .read_only(true)
            .shared_cache(false)
            .pragma("query_only", "ON");
        let reads = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(SQLITE_READ_POOL_MAX_CONNECTIONS)
            .min_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await
            .map_err(|error| DbErr::Conn(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        self.read_connection = Some(sea_orm::SqlxSqliteConnector::from_sqlx_sqlite_pool(reads));
        Ok(())
    }

    pub async fn open(url: &str) -> Result<Self, StoreError> {
        #[cfg(not(target_arch = "wasm32"))]
        let mut store = Self::connect(url, true).await?;
        #[cfg(target_arch = "wasm32")]
        let store = Self::connect(url, true).await?;
        let result = async {
            if store.connection.get_database_backend() == DbBackend::Sqlite {
                store.bootstrap().await?;
            }
            store.validate().await?;
            #[cfg(not(target_arch = "wasm32"))]
            store.open_sqlite_read_pool().await?;
            Ok(())
        }
        .await;
        store.finish_open(result).await
    }

    /// Native service open: validate only, without DDL or creating a missing SQLite file.
    /// OPFS acquisition has a separate lifecycle and is deliberately not covered by this API.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn open_existing(url: &str) -> Result<Self, StoreError> {
        let mut store = Self::connect(url, false).await?;
        let result = async {
            store.validate().await?;
            store.open_sqlite_read_pool().await?;
            Ok(())
        }
        .await;
        store.finish_open(result).await
    }

    // The caller owns this future through completion, including failed startup cleanup.
    // Do not spawn an independent Store owner or replace an earlier error with a close error.
    async fn finish_open(self, result: Result<(), StoreError>) -> Result<Self, StoreError> {
        match result {
            Ok(()) => Ok(self),
            Err(primary) => Err(match self.close_connection().await {
                Ok(()) => primary,
                Err(cleanup) => StoreError::Cleanup {
                    primary: Box::new(primary),
                    cleanup: Box::new(cleanup),
                },
            }),
        }
    }

    async fn validate(&self) -> Result<(), StoreError> {
        Self::validate_connection(&self.connection).await
    }

    pub(crate) async fn validate_connection(
        connection: &impl ConnectionTrait,
    ) -> Result<(), StoreError> {
        // PG service processes only validate; a separate provisioning process executes DDL.
        let row = db!(metadata::Entity::find_by_id(METADATA_ID).one(connection))
            .map_err(|_| StoreError::Schema)?
            .ok_or(StoreError::Schema)?;
        if row.schema_version != SCHEMA_VERSION || row.writer_epoch < 1 {
            return Err(StoreError::Schema);
        }
        crate::items::validate_schema(connection)
            .await
            .map_err(|_| StoreError::Schema)?;
        crate::pairings::check_schema(connection).await?;
        crate::relay::validate_schema(connection).await?;
        Ok(())
    }

    pub async fn migrate(url: &str) -> Result<(), StoreError> {
        let store = Self::connect(url, true).await?;
        let result = store.bootstrap().await;
        store.finish_open(result).await?.close().await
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
        use sea_orm::sea_query::{Alias, Expr, ExprTrait, Func, Query};
        let mut tables = Query::select();
        if self.connection.get_database_backend() == DbBackend::Sqlite {
            tables
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("table"));
        } else {
            tables
                .expr_as(Expr::col(Alias::new("table_name")), Alias::new("name"))
                .from((Alias::new("information_schema"), Alias::new("tables")))
                .and_where(
                    Expr::col(Alias::new("table_schema"))
                        .eq(Func::cust(Alias::new("current_schema"))),
                );
        }
        let names = db!(transaction.query_all(&tables))?
            .iter()
            .map(|row| row.try_get::<String>("", "name"))
            .collect::<Result<Vec<_>, _>>()?;
        if names.iter().any(|name| name == "weft_metadata") {
            let metadata = db!(metadata::Entity::find_by_id(METADATA_ID).one(&transaction))
                .map_err(|_| StoreError::Schema)?
                .ok_or(StoreError::Schema)?;
            // Reject old layouts before any DDL, even when all domain tables are empty.
            if metadata.schema_version != SCHEMA_VERSION || metadata.writer_epoch < 1 {
                return Err(StoreError::Schema);
            }
        } else if names.iter().any(|name| name.starts_with("weft_")) {
            return Err(StoreError::Schema);
        }
        let schema = Schema::new(self.connection.get_database_backend());
        db!(transaction.execute(
            schema
                .create_table_from_entity(metadata::Entity)
                .if_not_exists()
        ))?;
        db!(metadata::Entity::insert(metadata::ActiveModel {
            id: Set(METADATA_ID),
            schema_version: Set(SCHEMA_VERSION),
            owner_id: Set(format!("owner-{}", uuid::Uuid::now_v7())),
            writer_epoch: Set(1),
            writer_holder_id: Set(String::new()),
        })
        .on_conflict(
            OnConflict::column(metadata::Column::Id)
                .do_nothing()
                .to_owned()
        )
        .exec_without_returning(&transaction))?;
        crate::items::create_schema(&transaction)
            .await
            .map_err(|error| match error {
                crate::items::ItemError::Database(error) => StoreError::Database(error),
                crate::items::ItemError::Fenced => StoreError::Fenced,
                _ => StoreError::Schema,
            })?;
        crate::pairings::create_schema(&transaction).await?;
        crate::relay::create_schema(&transaction).await?;
        db!(transaction.commit())?;
        Ok(())
    }

    /// Borrow the platform connection without creating another pool or storage owner.
    pub fn connection(&self) -> &DatabaseConnection {
        &self.connection
    }

    /// Borrow a bounded read-only SQLite WAL pool for file-backed SQLite stores,
    /// falling back to the primary connection for in-memory SQLite, WASM, or PostgreSQL.
    pub fn read_connection(&self) -> &DatabaseConnection {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(read) = &self.read_connection {
            return read;
        }
        &self.connection
    }

    /// Create a cloneable read handle sharing this store's read pool and schema observations.
    pub fn read_handle(&self) -> ItemReadHandle {
        let backend = self.connection.get_database_backend();
        #[cfg(not(target_arch = "wasm32"))]
        let concurrent_reads = backend == DbBackend::Postgres || self.read_connection.is_some();
        #[cfg(target_arch = "wasm32")]
        let concurrent_reads = false;
        ItemReadHandle {
            connection: self.read_connection().clone(),
            backend,
            concurrent_reads,
            publication_objects_present: Arc::clone(&self.publication_objects_present),
        }
    }

    /// Capture a view input without retaining the Owner's SQLite connection.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn pin_item_reads(
        &self,
        space: &crate::items::ItemSpaceKey,
    ) -> crate::items::ItemResult<ItemReadSnapshot> {
        use crate::items::ItemError;
        if self.connection.get_database_backend() != DbBackend::Sqlite {
            return Err(ItemError::InvalidKey);
        }
        let pool = self.connection.get_sqlite_connection_pool();
        let options = (*pool.connect_options())
            .clone()
            .create_if_missing(false)
            .read_only(true);
        let reads = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(5))
            .connect_with(options)
            .await
            .map_err(|error| DbErr::Conn(sea_orm::RuntimeErr::SqlxError(error.into())))?;
        #[cfg(test)]
        let vm_blocks = PinnedItemReads::count_vm_blocks(&reads).await;
        let connection = sea_orm::SqlxSqliteConnector::from_sqlx_sqlite_pool(reads);
        let tx = connection.begin().await?;
        let state = Self::item_state_in_transaction(&tx, space).await?;
        Ok(ItemReadSnapshot {
            store: tokio::sync::Mutex::new(Self {
                connection,
                read_connection: None,
                writer_fence: Arc::new(RwLock::new(WriterFence::ReadOnly)),
                publication_objects_present: Arc::clone(&self.publication_objects_present),
                body_cache: Default::default(),
                item_cache: Default::default(),
                item_read_snapshot: Some(PinnedItemReads {
                    tx,
                    assertions: Default::default(),
                    #[cfg(test)]
                    assertion_scans: Default::default(),
                    #[cfg(test)]
                    assertion_scan_ns: Default::default(),
                    #[cfg(test)]
                    vm_blocks,
                }),
            }),
            version: (&state).into(),
        })
    }

    /// Return this handle's current writer epoch fence.
    pub fn writer_fence(&self) -> WriterFence {
        self.writer_fence
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Update this handle's writer epoch fence. Cloned handles that share this
    /// fence (such as `JobStore`) observe the change immediately.
    pub fn set_writer_fence(&self, fence: WriterFence) {
        *self.writer_fence.write().unwrap_or_else(|e| e.into_inner()) = fence;
    }

    /// Borrow a shared handle to this store's live `WriterFence` for sibling
    /// domain stores (`JobStore`, etc.) that share the underlying connection.
    pub fn writer_fence_handle(&self) -> Arc<RwLock<WriterFence>> {
        Arc::clone(&self.writer_fence)
    }

    /// Read the current persisted `(writer_epoch, writer_holder_id)` from `weft_metadata`.
    pub async fn writer_epoch(&self) -> Result<(i64, String), StoreError> {
        let row = db!(metadata::Entity::find_by_id(METADATA_ID).one(&self.connection))?
            .ok_or(StoreError::Schema)?;
        if row.schema_version != SCHEMA_VERSION || row.writer_epoch < 1 {
            return Err(StoreError::Schema);
        }
        Ok((row.writer_epoch, row.writer_holder_id))
    }

    /// Atomically increment `weft_metadata.writer_epoch`, bind `writer_holder_id`,
    /// and update this `Store`'s active `WriterFence` upon commit.
    pub async fn promote_writer_epoch(
        &self,
        expected_prev_epoch: Option<i64>,
        holder_id: &str,
    ) -> Result<i64, StoreError> {
        self.promote_writer_epoch_from(expected_prev_epoch, None, holder_id)
            .await
    }

    /// Atomically increment `weft_metadata.writer_epoch`, bind `writer_holder_id`,
    /// and update this `Store`'s active `WriterFence` upon commit, optionally
    /// requiring both `expected_prev_epoch` and `expected_prev_holder` to match
    /// inside the single conditional `UPDATE weft_metadata` statement.
    pub async fn promote_writer_epoch_from(
        &self,
        expected_prev_epoch: Option<i64>,
        expected_prev_holder: Option<&str>,
        holder_id: &str,
    ) -> Result<i64, StoreError> {
        if holder_id.is_empty() || holder_id.contains('\0') {
            return Err(StoreError::InvalidDatabase);
        }
        if expected_prev_holder.is_some_and(|prev| prev.contains('\0')) {
            return Err(StoreError::InvalidDatabase);
        }
        let backend = self.connection.get_database_backend();
        let tx = db!(self
            .connection
            .begin_with_options(sea_orm::TransactionOptions {
                isolation_level: (backend == DbBackend::Postgres)
                    .then_some(sea_orm::IsolationLevel::ReadCommitted),
                sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                    .then_some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }))?;
        let result = async {
            use sea_orm::sea_query::ExprTrait;
            let mut update = metadata::Entity::update_many()
                .col_expr(
                    metadata::Column::WriterEpoch,
                    Expr::col(metadata::Column::WriterEpoch).add(1),
                )
                .col_expr(metadata::Column::WriterHolderId, Expr::value(holder_id))
                .filter(metadata::Column::Id.eq(METADATA_ID))
                .filter(metadata::Column::SchemaVersion.eq(SCHEMA_VERSION))
                .filter(metadata::Column::WriterEpoch.gte(1))
                .filter(metadata::Column::WriterEpoch.lt(i64::MAX));
            if let Some(prev) = expected_prev_epoch {
                update = update.filter(metadata::Column::WriterEpoch.eq(prev));
            }
            if let Some(prev_holder) = expected_prev_holder {
                update = update.filter(metadata::Column::WriterHolderId.eq(prev_holder));
            }
            let updated = db!(update.exec(&tx))?;
            if updated.rows_affected != 1 {
                let existing = db!(metadata::Entity::find_by_id(METADATA_ID).one(&tx))?
                    .ok_or(StoreError::Schema)?;
                if existing.schema_version != SCHEMA_VERSION || existing.writer_epoch < 1 {
                    return Err(StoreError::Schema);
                }
                return Err(StoreError::Fenced);
            }
            let row = db!(metadata::Entity::find_by_id(METADATA_ID).one(&tx))?
                .ok_or(StoreError::Schema)?;
            Ok::<i64, StoreError>(row.writer_epoch)
        }
        .await;
        match result {
            Ok(new_epoch) => {
                db!(tx.commit())?;
                self.set_writer_fence(WriterFence::Active {
                    epoch: new_epoch,
                    holder_id: holder_id.to_owned(),
                });
                Ok(new_epoch)
            }
            Err(primary) => match db!(tx.rollback()) {
                Ok(()) => Err(primary),
                Err(cleanup) => Err(StoreError::Cleanup {
                    primary: Box::new(primary),
                    cleanup: Box::new(cleanup.into()),
                }),
            },
        }
    }

    /// Enforce this `Store`'s `WriterFence` inside an already-open write transaction.
    /// Fails immediately when `ReadOnly`; acquires a shared metadata lock on PostgreSQL
    /// (or reads under `BEGIN IMMEDIATE` on SQLite) and requires exact
    /// `(writer_epoch, writer_holder_id)` equality — `(1, "")` when `Unfenced` and
    /// `(epoch, holder_id)` when `Active`.
    pub async fn verify_writer_fence(&self, tx: &DatabaseTransaction) -> Result<(), StoreError> {
        let fence = self.writer_fence();
        match fence {
            WriterFence::ReadOnly => Err(StoreError::Fenced),
            WriterFence::Unfenced | WriterFence::Active { .. } => {
                crate::file_lifecycle::lock_metadata_shared_fenced(tx, &fence)
                    .await
                    .map_err(|error| match error {
                        crate::file_lifecycle::LockError::MetadataRowCount => StoreError::Schema,
                        crate::file_lifecycle::LockError::Fenced => StoreError::Fenced,
                        crate::file_lifecycle::LockError::Database(error) => error.into(),
                    })
            }
        }
    }

    /// The persistent identity shared by platform services and domain repositories.
    pub async fn identity(&self) -> Result<String, StoreError> {
        Self::identity_in(&self.connection).await
    }

    /// Read the platform identity on the caller's connection or transaction.
    pub async fn identity_in(connection: &impl ConnectionTrait) -> Result<String, StoreError> {
        let row = db!(metadata::Entity::find_by_id(METADATA_ID).one(connection))?
            .ok_or(StoreError::Schema)?;
        if row.schema_version != SCHEMA_VERSION || row.writer_epoch < 1 {
            return Err(StoreError::Schema);
        }
        Ok(row.owner_id)
    }

    /// Subscribe to notifications before querying the initial value to avoid missing commits during subscription setup.
    pub async fn changes(&self) -> Result<crate::Changes, StoreError> {
        #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
        if self.connection.get_database_backend() == DbBackend::Postgres {
            return crate::Changes::postgres(self.connection.get_postgres_connection_pool()).await;
        }
        Ok(crate::Changes::local())
    }

    /// Drain a shared native Store after its services have stopped, even if
    /// other handles still retain the Store.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn close_pools(&self) -> Result<(), StoreError> {
        // Close the read-only WAL pool before the primary writer connection so the
        // final SQLite close can cleanly checkpoint and remove WAL sidecar files.
        let read_result = match &self.read_connection {
            Some(read) => read.close_by_ref().await.map_err(StoreError::from),
            None => Ok(()),
        };
        let result = self
            .connection
            .close_by_ref()
            .await
            .map_err(StoreError::from);
        match (result, read_result) {
            (Ok(()), read_result) => read_result,
            (Err(primary), Ok(())) => Err(primary),
            (Err(primary), Err(cleanup)) => Err(StoreError::Cleanup {
                primary: Box::new(primary),
                cleanup: Box::new(cleanup),
            }),
        }
    }

    async fn close_connection(self) -> Result<(), StoreError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.close_pools().await
        }
        #[cfg(target_arch = "wasm32")]
        {
            let result = db!(self.connection.close_by_ref()).map_err(StoreError::from);
            drop(self.connection);
            // Release OPFS after dropping the connection even when database close failed.
            // Drop is only a fallback and cannot report a second cleanup error.
            match (result, self._lease.release()) {
                (Ok(()), release) => release,
                (Err(primary), Ok(())) => Err(primary),
                (Err(primary), Err(cleanup)) => Err(StoreError::Cleanup {
                    primary: Box::new(primary),
                    cleanup: Box::new(cleanup),
                }),
            }
        }
    }

    pub async fn close(self) -> Result<(), StoreError> {
        if let Err(error) = self.flush_dirty_item_checkpoints().await {
            tracing::warn!(%error, "skipping best-effort item shard checkpoint during store close");
        }
        self.close_connection().await
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
