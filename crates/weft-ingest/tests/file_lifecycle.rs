#![cfg(not(target_arch = "wasm32"))]
//! Source-only contracts for real independent SQLite/PostgreSQL pools.
//! The PostgreSQL entry requires an exclusively assigned, disposable database.
//! These tests do not exercise CAS, unlink, host guards, `weft-writeback` or Trove wiring.

#[path = "support/store.rs"]
mod fixture_store;
use std::time::Duration;
use weft_ingest::jobs::{JobError, JobStore};
use weft_storage::{
    items::{
        ItemContentKind, ItemError, ItemFile, ItemMutation, ItemRef, ItemSpaceKey, LocalFileFact,
        LocalFileStatus,
    },
    lock_file_lifecycle,
    sea_orm::{
        ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, IsolationLevel,
        SqliteTransactionMode, TransactionOptions, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

const WAIT: Duration = Duration::from_millis(100);
const DEADLINE: Duration = Duration::from_secs(5);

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

async fn metadata(connection: &impl ConnectionTrait) -> (i32, i32, String, i64, String) {
    let row = connection
        .query_one(
            Query::select()
                .columns([
                    Alias::new("id"),
                    Alias::new("schema_version"),
                    Alias::new("owner_id"),
                    Alias::new("writer_epoch"),
                    Alias::new("writer_holder_id"),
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
        row.try_get("", "writer_epoch").unwrap(),
        row.try_get("", "writer_holder_id").unwrap(),
    )
}

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "file-lifecycle-contract".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}

fn create() -> ItemMutation {
    ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: vec![],
        title: "fenced".into(),
        properties: Default::default(),
        file: Some(ItemFile {
            hash: "a".repeat(64),
            size: 17,
            media_type: "application/octet-stream".into(),
        }),
    }
}

async fn begin_wiring_and_borrowed_rollback(url: &str) {
    let first = fixture_store::open(url).await.unwrap();
    let second = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&first);
    let held = jobs.begin().await.unwrap();
    let rolled_back_space = space();
    let prepared = first
        .item_mutate_in_transaction(&held, &rolled_back_space, "borrowed", None, &[create()])
        .await
        .unwrap();
    let rolled_back_id = prepared.created_items["file"].clone();
    let (ready, changed) = first
        .item_record_file_fact_in_transaction(
            &held,
            &rolled_back_space,
            &rolled_back_id,
            &LocalFileFact {
                hash: "a".repeat(64),
                size: 17,
                status: LocalFileStatus::Ready,
                verified_bytes: 17,
            },
            true,
        )
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(ready.unwrap().status, LocalFileStatus::Ready);
    let other_space = space();
    let mutations = [create()];
    let committed = {
        let competing = second.item_mutate(&other_space, "other-space", None, &mutations);
        tokio::pin!(competing);
        // The two spaces differ. PG must block on the common metadata row, not
        // an Item-space lock, a missing-item range or the serialized actor.
        assert!(tokio::time::timeout(WAIT, &mut competing).await.is_err());
        held.rollback().await.unwrap();
        tokio::time::timeout(DEADLINE, &mut competing)
            .await
            .unwrap()
            .unwrap()
    };
    assert!(
        first
            .item_get(&rolled_back_space, &rolled_back_id)
            .await
            .unwrap()
            .is_none()
    );
    let live_id = committed.created_items["file"].clone();
    assert!(
        first
            .item_local_file(&rolled_back_space, &rolled_back_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        second
            .item_get(&other_space, &live_id)
            .await
            .unwrap()
            .is_some()
    );

    // The reverse direction also uses the actual JobStore begin entry point.
    let held = begin(second.connection()).await;
    lock_file_lifecycle(&held).await.unwrap();
    {
        let competing_job = jobs.begin();
        tokio::pin!(competing_job);
        assert!(
            tokio::time::timeout(WAIT, &mut competing_job)
                .await
                .is_err()
        );
        held.commit().await.unwrap();
        let admitted = tokio::time::timeout(DEADLINE, &mut competing_job)
            .await
            .unwrap()
            .unwrap();
        admitted.rollback().await.unwrap();
    }

    // A failed borrowed mutation rolls back the whole caller transaction, and
    // its lock/SQL state permits a fresh successful retry after settlement.
    let held = jobs.begin().await.unwrap();
    let result = first
        .item_mutate_in_transaction(
            &held,
            &other_space,
            "invalid-after-create",
            None,
            &[
                create(),
                ItemMutation::SetTitle {
                    item: ItemRef::Id(uuid::Uuid::now_v7().to_string()),
                    title: "missing".into(),
                },
            ],
        )
        .await;
    assert!(matches!(result, Err(ItemError::NotFound)));
    held.rollback().await.unwrap();
    let state = second.item_state(&other_space).await.unwrap();
    assert_eq!(state.item_count, 1);
    assert_eq!(state.head, committed.state.head);
    drop(jobs);
    first.close().await.unwrap();
    second.close().await.unwrap();
}

async fn missing_metadata_begin_fails_and_returns_connection(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let original = metadata(store.connection()).await;
    store
        .connection()
        .execute(Query::delete().from_table(Alias::new("weft_metadata")))
        .await
        .unwrap();
    assert!(matches!(jobs.begin().await, Err(JobError::Schema)));
    assert!(matches!(
        store
            .item_mutate(&space(), "missing", None, &[create()])
            .await,
        Err(ItemError::Schema)
    ));
    // Both failed begins must have explicitly returned their transaction slot.
    tokio::time::timeout(
        DEADLINE,
        store.connection().execute(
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
                    original.0.into(),
                    original.1.into(),
                    original.2.clone().into(),
                    original.3.into(),
                    original.4.clone().into(),
                ]),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let retry = jobs.begin().await.unwrap();
    retry.rollback().await.unwrap();
    store
        .item_mutate(&space(), "retry", None, &[create()])
        .await
        .unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_file_lifecycle_real_pools_lock_and_rollback_contract() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("fence.db").display()
    );
    fixture_store::open(&url)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    begin_wiring_and_borrowed_rollback(&url).await;
    missing_metadata_begin_fails_and_returns_connection(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an exclusively assigned disposable WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_file_lifecycle_real_pools_lock_and_rollback_contract() {
    let url =
        std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    fixture_store::migrate(&url).await.unwrap();
    begin_wiring_and_borrowed_rollback(&url).await;
    missing_metadata_begin_fails_and_returns_connection(&url).await;
}
