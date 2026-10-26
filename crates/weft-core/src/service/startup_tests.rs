use super::*;
use sea_orm::{
    ConnectionTrait, Database,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(100);

async fn invalidate_identity(store: &Store) {
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 0),
        )
        .await
        .unwrap();
}

async fn assert_identity_not_repaired(url: &str, identity: &str) {
    let connection = Database::connect(url).await.unwrap();
    let row = connection
        .query_one(
            Query::select()
                .columns([Alias::new("schema_version"), Alias::new("owner_id")])
                .from(Alias::new("weft_metadata"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.try_get::<i32>("", "schema_version").unwrap(), 0);
    assert_eq!(row.try_get::<String>("", "owner_id").unwrap(), identity);
    connection.close().await.unwrap();
}

#[tokio::test]
async fn identity_failure_after_store_open_closes_the_sqlite_pool_without_repair() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("identity.db").display());
    let store = Store::open(&url).await.unwrap();
    let identity = store.identity().await.unwrap();
    let pool = store.connection().get_sqlite_connection_pool().clone();
    // The Store has passed validation. Fail the later Owner identity read.
    invalidate_identity(&store).await;
    let error = tokio::time::timeout(WAIT, Owner::start(store, Vec::new()))
        .await
        .unwrap()
        .err()
        .expect("invalid identity must fail before creating the actor");
    assert_eq!(error.code, crate::ErrorCode::FailedPrecondition);
    assert_eq!(error.message, Some(StoreError::Schema.to_string()));
    assert!(pool.is_closed(), "dropping the Store is not explicit close");
    assert_eq!(pool.size(), 0);
    assert_identity_not_repaired(&url, &identity).await;
}

#[tokio::test]
async fn identity_query_failure_waits_for_the_actual_sqlite_checkout_to_close() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("closing.db").display());
    let store = Store::open(&url).await.unwrap();
    let pool = store.connection().get_sqlite_connection_pool().clone();
    let held = pool.acquire().await.unwrap();
    // Begin actual pool shutdown, then abandon only its observer. The subsequent
    // identity query fails immediately; startup must still wait for this checkout.
    let mut closing = Box::pin(pool.close());
    assert!(futures::poll!(&mut closing).is_pending());
    drop(closing);
    let mut starting = Box::pin(Owner::start(store, Vec::new()));
    assert!(
        tokio::time::timeout(QUIET, &mut starting).await.is_err(),
        "startup returned before the real connection was released"
    );
    drop(held);
    let error = tokio::time::timeout(WAIT, starting)
        .await
        .unwrap()
        .err()
        .expect("a closed pool cannot provide the initial identity");
    assert_eq!(error.code, crate::ErrorCode::Unavailable);
    assert_eq!(error.message, Some("database operation failed".to_owned()));
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0);
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh, empty, isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_changes_and_identity_failures_drain_before_start_returns() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("fresh isolated PostgreSQL fixture");
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    Store::migrate(&url).await.unwrap();

    let store = Store::open_existing(&url).await.unwrap();
    let pool = store.connection().get_postgres_connection_pool().clone();
    let held = pool.acquire().await.unwrap();
    let mut closing = Box::pin(pool.close());
    assert!(futures::poll!(&mut closing).is_pending());
    drop(closing);
    // Unlike SQLite, PostgreSQL fails while acquiring Changes, before identity.
    let mut starting = Box::pin(Owner::start(store, Vec::new()));
    assert!(
        tokio::time::timeout(QUIET, &mut starting).await.is_err(),
        "failed listener acquisition returned before pool drainage"
    );
    drop(held);
    let error = tokio::time::timeout(WAIT, starting)
        .await
        .unwrap()
        .err()
        .expect("a closed pool cannot acquire a notification listener");
    assert_eq!(error.code, crate::ErrorCode::Unavailable);
    assert_eq!(error.message, Some("database operation failed".to_owned()));
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0);

    let store = Store::open_existing(&url).await.unwrap();
    let identity = store.identity().await.unwrap();
    let pool = store.connection().get_postgres_connection_pool().clone();
    invalidate_identity(&store).await;
    let held = pool.acquire().await.unwrap();
    // The live pool still has room for LISTEN and identity. A Schema result can
    // occur only after Changes succeeded; close must release that listener too.
    let starting = tokio::spawn(async move {
        Owner::start(store, Vec::new())
            .await
            .err()
            .expect("the changed identity must fail before creating the actor")
    });
    tokio::time::timeout(WAIT, pool.close_event())
        .await
        .expect("identity failure must initiate explicit pool close");
    assert!(
        !starting.is_finished(),
        "startup returned while a real checkout was still held"
    );
    assert!(pool.acquire().await.is_err());
    drop(held);
    let error = tokio::time::timeout(WAIT, starting)
        .await
        .expect("Changes must be dropped before awaiting pool drainage")
        .unwrap();
    assert_eq!(error.code, crate::ErrorCode::FailedPrecondition);
    assert_eq!(error.message, Some(StoreError::Schema.to_string()));
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0, "listener checkout must also be closed");
    assert_identity_not_repaired(&url, &identity).await;
}
