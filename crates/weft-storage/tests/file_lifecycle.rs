#![cfg(not(target_arch = "wasm32"))]
//! Source-only contracts for real independent SQLite/PostgreSQL pools.
//! The PostgreSQL entry requires an exclusively assigned, disposable database.
//! These tests do not exercise CAS, unlink, host guards, `weft-writeback` or Trove wiring.

use std::time::Duration;
use weft_storage::{
    Store, StoreError, lock_file_lifecycle,
    sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction,
        DbBackend, IsolationLevel, SqliteTransactionMode, TransactionOptions, TransactionTrait,
        sea_query::{Alias, ColumnDef, Expr, ExprTrait, Query, Table},
    },
};

const WAIT: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(5);

async fn pool(url: &str) -> DatabaseConnection {
    let mut options = ConnectOptions::new(url.to_owned());
    options
        .min_connections(1)
        .max_connections(1)
        .connect_timeout(DEADLINE)
        .acquire_timeout(DEADLINE)
        .sqlx_logging(false);
    if url.starts_with("sqlite:") {
        options.map_sqlx_sqlite_opts(|options| options.busy_timeout(DEADLINE));
    }
    Database::connect(options).await.unwrap()
}

async fn begin(connection: &DatabaseConnection) -> DatabaseTransaction {
    let backend = connection.get_database_backend();
    connection
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(SqliteTransactionMode::Immediate),
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(IsolationLevel::ReadCommitted),
            ..Default::default()
        })
        .await
        .unwrap()
}

async fn metadata(connection: &impl ConnectionTrait) -> (i32, i32, String) {
    let row = connection
        .query_one(
            Query::select()
                .columns([
                    Alias::new("id"),
                    Alias::new("schema_version"),
                    Alias::new("owner_id"),
                ])
                .from(Alias::new("weft_metadata"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap()
        .unwrap();
    (
        row.try_get("", "id").unwrap(),
        row.try_get("", "schema_version").unwrap(),
        row.try_get("", "owner_id").unwrap(),
    )
}

async fn update_owner(tx: &DatabaseTransaction, owner: &str) {
    assert_eq!(
        tx.execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("owner_id"), owner)
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap()
        .rows_affected(),
        1
    );
}

// SQLite blocks at Immediate BEGIN; PG begins and then blocks on the metadata
// UPDATE. Poll the same retained future on both sides of settlement: no dropped
// query, detached task or process-local mutex stands in for the database lock.
async fn direct_lock_and_settlement(url: &str) {
    let first = pool(url).await;
    let second = pool(url).await;
    let original = metadata(&first).await;
    for commit in [false, true] {
        let held = begin(&first).await;
        lock_file_lifecycle(&held).await.unwrap();
        assert_eq!(metadata(&held).await, original);
        let next_owner = uuid::Uuid::now_v7().to_string();
        update_owner(&held, &next_owner).await;
        let competing = async {
            let tx = begin(&second).await;
            lock_file_lifecycle(&tx).await.unwrap();
            tx
        };
        tokio::pin!(competing);
        assert!(tokio::time::timeout(WAIT, &mut competing).await.is_err());
        if commit {
            held.commit().await.unwrap();
        } else {
            held.rollback().await.unwrap();
        }
        let admitted = tokio::time::timeout(DEADLINE, &mut competing)
            .await
            .unwrap();
        let expected = if commit { &next_owner } else { &original.2 };
        assert_eq!(
            metadata(&admitted).await,
            (original.0, original.1, expected.clone())
        );
        // Restore this fixture's original identity before letting Store open it.
        update_owner(&admitted, &original.2).await;
        admitted.commit().await.unwrap();
        assert_eq!(metadata(&first).await, original);
    }
    first.close().await.unwrap();
    second.close().await.unwrap();
}

async fn row_count_and_database_failures_roll_back(url: &str) {
    let connection = pool(url).await;
    let original = metadata(&connection).await;
    let missing = begin(&connection).await;
    missing
        .execute(
            Query::delete()
                .from_table(Alias::new("weft_metadata"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
    assert!(matches!(
        lock_file_lifecycle(&missing).await,
        Err(StoreError::Schema)
    ));
    missing.rollback().await.unwrap();
    assert_eq!(metadata(&connection).await, original);

    // Deliberately malformed fixture: prove "exactly one", including >1.
    // DDL stays in this transaction and rollback restores the real schema.
    let duplicate = begin(&connection).await;
    duplicate
        .execute(Table::drop().table(Alias::new("weft_metadata")))
        .await
        .unwrap();
    duplicate
        .execute(
            Table::create()
                .table(Alias::new("weft_metadata"))
                .col(ColumnDef::new(Alias::new("id")).integer().not_null())
                .col(
                    ColumnDef::new(Alias::new("schema_version"))
                        .integer()
                        .not_null(),
                )
                .col(ColumnDef::new(Alias::new("owner_id")).string().not_null())
                .col(
                    ColumnDef::new(Alias::new("writer_epoch"))
                        .big_integer()
                        .not_null(),
                )
                .col(
                    ColumnDef::new(Alias::new("writer_holder_id"))
                        .string()
                        .not_null(),
                ),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        duplicate
            .execute(
                Query::insert()
                    .into_table(Alias::new("weft_metadata"))
                    .columns([
                        Alias::new("id"),
                        Alias::new("schema_version"),
                        Alias::new("owner_id"),
                        Alias::new("writer_epoch"),
                        Alias::new("writer_holder_id"),
                    ])
                    .values_panic([
                        1.into(),
                        original.1.into(),
                        original.2.clone().into(),
                        1_i64.into(),
                        "".into(),
                    ]),
            )
            .await
            .unwrap();
    }
    assert!(matches!(
        lock_file_lifecycle(&duplicate).await,
        Err(StoreError::Schema)
    ));
    duplicate.rollback().await.unwrap();
    assert_eq!(metadata(&connection).await, original);

    let broken = begin(&connection).await;
    broken
        .execute(Table::drop().table(Alias::new("weft_metadata")))
        .await
        .unwrap();
    assert!(matches!(
        lock_file_lifecycle(&broken).await,
        Err(StoreError::Database(_))
    ));
    broken.rollback().await.unwrap();
    let retry = begin(&connection).await;
    lock_file_lifecycle(&retry).await.unwrap();
    assert_eq!(metadata(&retry).await, original);
    retry.commit().await.unwrap();
    connection.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_file_lifecycle_real_pools_lock_and_rollback_contract() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("fence.db").display()
    );
    Store::open(&url).await.unwrap().close().await.unwrap();
    direct_lock_and_settlement(&url).await;
    row_count_and_database_failures_roll_back(&url).await;
}

#[tokio::test]
async fn sqlite_read_only_file_lifecycle_lock_writes_zero_wal_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let db_path = directory.path().join("wal-zero.db");
    let wal_path = directory.path().join("wal-zero.db-wal");
    let url = format!("sqlite://{}?mode=rwc", db_path.display());
    Store::open(&url).await.unwrap().close().await.unwrap();
    let connection = pool(&url).await;
    connection
        .execute_unprepared("PRAGMA journal_mode = WAL; PRAGMA wal_checkpoint(TRUNCATE);")
        .await
        .unwrap();
    let wal_before = std::fs::metadata(&wal_path).map_or(0, |meta| meta.len());
    for _ in 0..64 {
        let tx = begin(&connection).await;
        lock_file_lifecycle(&tx).await.unwrap();
        let _ = metadata(&tx).await;
        tx.commit().await.unwrap();
    }
    let wal_after = std::fs::metadata(&wal_path).map_or(0, |meta| meta.len());
    assert_eq!(
        wal_after, wal_before,
        "read-only SQLite transactions using lock_file_lifecycle must not append WAL frames"
    );
    connection.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an exclusively assigned disposable WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_file_lifecycle_real_pools_lock_and_rollback_contract() {
    let url =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    direct_lock_and_settlement(&url).await;
    row_count_and_database_failures_roll_back(&url).await;
}
