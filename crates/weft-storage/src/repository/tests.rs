use super::*;
use sea_orm::sea_query::{Alias, Expr, ExprTrait, Query};

const WAIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn sqlite_initialization_preserves_memory_identity_and_pool_wait_budget() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let identity = store.identity().await.unwrap();
    let pool = store.connection.get_sqlite_connection_pool();
    assert_eq!(pool.options().get_max_connections(), 1);
    assert_eq!(pool.options().get_min_connections(), 1);
    assert_eq!(pool.options().get_acquire_timeout(), WAIT);
    let mut held = pool.acquire().await.unwrap();
    let cache: i64 = sqlx::query_scalar("PRAGMA cache_size")
        .fetch_one(&mut *held)
        .await
        .unwrap();
    assert_eq!(cache, -2048);
    let error = tokio::time::timeout(WAIT * 2, pool.acquire())
        .await
        .expect("ordinary pool wait must remain bounded")
        .expect_err("the only connection is still checked out");
    assert!(matches!(error, sqlx::Error::PoolTimedOut));
    drop(held);
    assert_eq!(store.identity().await.unwrap(), identity);
    assert!(store.read_connection.is_none());
    assert_eq!(
        Store::identity_in(store.read_connection()).await.unwrap(),
        identity
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_file_read_pool_serves_concurrent_reads_while_primary_writer_is_active() {
    // All in-memory URI forms (including percent-encoded `mode=%6demory&cache=private`)
    // must be detected via SQLite itself and fall back to the primary connection.
    for url in [
        "sqlite::memory:",
        "sqlite:memdb?mode=%6demory&cache=private",
        "sqlite:file:memdb_shared?mode=memory&cache=shared",
    ] {
        let store = Store::open(url)
            .await
            .unwrap_or_else(|err| panic!("failed to open {url}: {err:?}"));
        assert!(
            store.read_connection.is_none(),
            "in-memory database must not open a separate read pool: {url}"
        );
        let identity = store.identity().await.unwrap();
        assert_eq!(
            Store::identity_in(store.read_connection()).await.unwrap(),
            identity
        );
        store.close().await.unwrap();
    }

    // Exercise both ordinary and `?mode=rwc&cache=shared` file-backed URLs.
    // Reader connections must always use a private cache so shared-cache table locking
    // cannot block concurrent WAL reads during an active primary write transaction.
    for (name, suffix) in [
        ("wal_reads.db", ""),
        ("shared_cache.db", "?mode=rwc&cache=shared"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}{suffix}", directory.path().join(name).display());
        let store = Store::open(&url).await.unwrap();
        let identity = store.identity().await.unwrap();
        let write_pool = store.connection().get_sqlite_connection_pool().clone();
        let read_pool = store.read_connection().get_sqlite_connection_pool().clone();
        assert_eq!(write_pool.options().get_max_connections(), 1);
        assert_eq!(
            read_pool.options().get_max_connections(),
            SQLITE_READ_POOL_MAX_CONNECTIONS
        );
        {
            use sqlx::ConnectOptions as _;
            assert!(
                read_pool
                    .connect_options()
                    .to_url_lossy()
                    .query_pairs()
                    .any(|(k, v)| k == "cache" && v == "private"),
                "read pool must always use cache=private ({url})"
            );
        }

        // Read-only pool must reject writes.
        let write_attempt = store
            .read_connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_metadata"))
                    .value(Alias::new("owner_id"), "mutated")
                    .and_where(Expr::col(Alias::new("id")).eq(METADATA_ID)),
            )
            .await;
        assert!(write_attempt.is_err(), "read pool must reject writes");

        // Hold the single primary writer connection inside an active BEGIN IMMEDIATE transaction
        // with an uncommitted write, then verify all 4 read pool connections serve concurrently.
        let tx = store
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await
            .unwrap();
        tx.execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("owner_id"), "uncommitted-owner")
                .and_where(Expr::col(Alias::new("id")).eq(METADATA_ID)),
        )
        .await
        .unwrap();

        // Hold 4 simultaneous read transactions to force all 4 connections in the read pool open
        // and active while the primary writer holds its uncommitted write lock.
        let mut read_txs = Vec::new();
        for _ in 0..SQLITE_READ_POOL_MAX_CONNECTIONS {
            let rtx = tokio::time::timeout(
                Duration::from_secs(1),
                store.read_connection().begin_with_config(None, None),
            )
            .await
            .expect("read pool must not block on primary writer")
            .unwrap();
            let seen = Store::identity_in(&rtx).await.unwrap();
            assert_eq!(
                seen, identity,
                "read pool sees committed WAL snapshot ({url})"
            );
            read_txs.push(rtx);
        }
        for rtx in read_txs {
            rtx.commit().await.unwrap();
        }

        tx.commit().await.unwrap();
        assert_eq!(
            Store::identity_in(store.read_connection()).await.unwrap(),
            "uncommitted-owner",
            "committed write becomes immediately visible on read pool"
        );

        store.close().await.unwrap();
        assert!(read_pool.is_closed());
        assert_eq!(read_pool.size(), 0);
        assert!(write_pool.is_closed());
        assert_eq!(write_pool.size(), 0);
    }
}

#[tokio::test]
async fn sqlite_cache_override_updates_live_and_reconnect_pragmas() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("cache.db").display());
    let store = Store::open(&url).await.unwrap();
    store.set_sqlite_cache_kib(32_768).await.unwrap();
    let pool = store.connection.get_sqlite_connection_pool();
    let mut connection = pool.acquire().await.unwrap();
    let cache: i64 = sqlx::query_scalar("PRAGMA cache_size")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(cache, -32_768);
    drop(connection);
    store.set_sqlite_cache_kib(u32::MAX).await.unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let clamped: i64 = sqlx::query_scalar("PRAGMA cache_size")
        .fetch_one(&mut *connection)
        .await
        .unwrap();
    assert_eq!(clamped, -524_288);
    drop(connection);
    store.close().await.unwrap();
}

async fn old_database(url: &str) {
    let store = Store::open(url).await.unwrap();
    store
        .connection
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 4),
        )
        .await
        .unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn failed_bootstrap_and_validation_wait_for_real_sqlite_pool_drain() {
    for bootstrap in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("old.db");
        let url = format!("sqlite:{}", path.display());
        old_database(&url).await;
        let before = std::fs::read(&path).unwrap();
        let store = Store::connect(&url, false).await.unwrap();
        let result = if bootstrap {
            store.bootstrap().await
        } else {
            store.validate().await
        };
        assert!(matches!(result, Err(StoreError::Schema)));

        // A checked-out real connection prevents SQLx close from completing. Observing
        // CloseEvent proves that cleanup started; the held checkout proves it must wait.
        let pool = store.connection.get_sqlite_connection_pool().clone();
        let held = pool.acquire().await.unwrap();
        let closing = tokio::spawn(async move {
            store
                .finish_open(result)
                .await
                .err()
                .expect("startup must fail")
        });
        tokio::time::timeout(WAIT, pool.close_event())
            .await
            .expect("failed startup must explicitly close its pool");
        assert!(
            !closing.is_finished(),
            "startup returned before the pool drained"
        );
        assert!(
            pool.acquire().await.is_err(),
            "closed pool admitted a new reader"
        );
        drop(held);
        let error = tokio::time::timeout(WAIT, closing)
            .await
            .expect("cleanup did not finish after releasing the checkout")
            .unwrap();
        assert!(matches!(error, StoreError::Schema));
        assert!(pool.is_closed());
        assert_eq!(pool.size(), 0);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[tokio::test]
async fn public_startup_failures_preserve_the_schema_error_and_release_the_database() {
    for entry in ["open", "open_existing", "migrate"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("old.db");
        let url = format!("sqlite:{}", path.display());
        old_database(&url).await;
        let before = std::fs::read(&path).unwrap();
        let result = match entry {
            "open" => Store::open(&url).await.map(drop),
            "open_existing" => Store::open_existing(&url).await.map(drop),
            "migrate" => Store::migrate(&url).await,
            _ => unreachable!(),
        };
        assert!(matches!(result, Err(StoreError::Schema)), "{entry}");
        assert_eq!(std::fs::read(&path).unwrap(), before);

        // The failed bootstrap's transaction must not retain SQLite's write lock.
        let connection = Database::connect(&url).await.unwrap();
        let transaction = tokio::time::timeout(
            WAIT,
            connection.begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let row = metadata::Entity::find_by_id(METADATA_ID)
            .one(&transaction)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.schema_version, 4);
        transaction.rollback().await.unwrap();
        connection.close().await.unwrap();
    }
}

#[tokio::test]
async fn open_validation_failure_after_successful_bootstrap_still_closes() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("late.db").display());
    let store = Store::open(&url).await.unwrap();
    store
        .connection
        .execute(
            Query::update()
                .table(Alias::new("weft_relay_metadata"))
                .value(Alias::new("head"), -1),
        )
        .await
        .unwrap();
    store.close().await.unwrap();

    let store = Store::connect(&url, true).await.unwrap();
    store.bootstrap().await.unwrap();
    let result = store.validate().await;
    assert!(matches!(result, Err(StoreError::Schema)));
    let pool = store.connection.get_sqlite_connection_pool().clone();
    let error = store.finish_open(result).await.err().unwrap();
    assert!(matches!(error, StoreError::Schema));
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0);
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
    let connection = Database::connect(&url).await.unwrap();
    let head: i64 = connection
        .query_one(
            Query::select()
                .column(Alias::new("head"))
                .from(Alias::new("weft_relay_metadata"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "head")
        .unwrap();
    assert_eq!(
        head, -1,
        "failed validation must not repair the relay counters"
    );
    connection.close().await.unwrap();
}

#[tokio::test]
async fn successful_startup_retains_the_connection_until_explicit_close() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("current.db").display());
    Store::migrate(&url).await.unwrap();
    let store = Store::connect(&url, false).await.unwrap();
    let pool = store.connection.get_sqlite_connection_pool().clone();
    let validated = store.validate().await;
    let store = store.finish_open(validated).await.unwrap();
    assert!(!pool.is_closed());
    let identity = store.identity().await.unwrap();
    store.close().await.unwrap();
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0);
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.identity().await.unwrap(), identity);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn cleanup_error_keeps_the_primary_and_the_driver_close_failure() {
    use std::error::Error;

    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("empty.db").display());
    let mut store = Store::connect(&url, true).await.unwrap();
    let result = store.validate().await;
    assert!(matches!(result, Err(StoreError::Schema)));

    // Native SQLx close always returns Ok after draining. Close the real SQLite pool
    // first, then use SeaORM's actual Disconnected close error to cover composition.
    // This is a driver-state fault, not evidence of a naturally failing SQLite close.
    let connection = std::mem::take(&mut store.connection);
    let pool = connection.get_sqlite_connection_pool().clone();
    connection.close().await.unwrap();
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0);
    let error = store.finish_open(result).await.err().unwrap();
    let StoreError::Cleanup { primary, cleanup } = &error else {
        panic!("cleanup failure replaced the primary error: {error:?}");
    };
    assert!(matches!(primary.as_ref(), StoreError::Schema));
    assert!(matches!(cleanup.as_ref(), StoreError::Database(_)));
    assert_eq!(error.source().unwrap().to_string(), primary.to_string());
    let display = error.to_string();
    assert!(display.contains(&primary.to_string()));
    assert!(display.contains(&cleanup.to_string()));
    assert!(!display.contains(&url));
    assert!(!format!("{error:?}").contains("Disconnected"));
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh, empty, isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_failed_initialization_drains_and_service_open_does_not_provision() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("fresh isolated PostgreSQL fixture");
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    let identity = store.identity().await.unwrap();
    store.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.identity().await.unwrap(), identity);
    reopened
        .connection
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 4),
        )
        .await
        .unwrap();
    reopened.close().await.unwrap();

    let store = Store::connect(&url, false).await.unwrap();
    let result = store.bootstrap().await;
    assert!(matches!(result, Err(StoreError::Schema)));
    let pool = store.connection.get_postgres_connection_pool().clone();
    let held = pool.acquire().await.unwrap();
    let closing = tokio::spawn(async move { store.finish_open(result).await.err().unwrap() });
    tokio::time::timeout(WAIT, pool.close_event())
        .await
        .unwrap();
    assert!(!closing.is_finished());
    drop(held);
    assert!(matches!(
        tokio::time::timeout(WAIT, closing).await.unwrap().unwrap(),
        StoreError::Schema
    ));
    assert!(pool.is_closed());
    assert_eq!(pool.size(), 0);
    assert!(matches!(
        Store::migrate(&url).await,
        Err(StoreError::Schema)
    ));
}

#[tokio::test]
async fn sqlite_pinned_read_handle_uses_pinned_snapshot_and_isolates_late_publication_table() {
    use crate::items::{
        ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemProperties, ItemQuery,
        ItemQueryPageRequest, ItemQueryScope, ItemSpaceKey, LocalFileState, LocalFileStatus,
    };

    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("pinned-handle.db").display());
    let store = Store::open(&url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "pinned-test".into(),
        workspace_id: "ws-pinned".into(),
    };
    let hash = "d".repeat(64);
    let mutated = store
        .item_mutate(
            &key,
            "seed-file",
            None,
            &[ItemMutation::Create {
                temp_id: "f1".into(),
                kind: ItemContentKind::File,
                types: vec!["app:file".into()],
                title: "Pinned File".into(),
                properties: ItemProperties::new(),
                file: Some(ItemFile {
                    hash: hash.clone(),
                    size: 128,
                    media_type: "application/octet-stream".into(),
                }),
            }],
        )
        .await
        .unwrap();
    let item_id = mutated.created_items["f1"].clone();
    store
        .item_set_local_file(
            &key,
            &LocalFileState {
                item_id: item_id.clone(),
                hash: hash.clone(),
                source_pairing_id: None,
                selected: true,
                status: LocalFileStatus::Ready,
                verified_bytes: 128,
            },
        )
        .await
        .unwrap();

    // Capture a pinned read snapshot BEFORE weft_publication_object exists.
    let snapshot = store.pin_item_reads(&key).await.unwrap();

    // Create publication tables on the primary writer connection AFTER the snapshot opened.
    store
        .connection()
        .execute_unprepared(
            "CREATE TABLE weft_publication_object (
                namespace TEXT NOT NULL,
                publication_scope TEXT NOT NULL,
                canonical_id TEXT NOT NULL,
                item_id TEXT NOT NULL
            );
            CREATE TABLE weft_publication_scope (
                namespace TEXT NOT NULL,
                publication_scope TEXT NOT NULL,
                plugin_id TEXT NOT NULL,
                app_id TEXT NOT NULL,
                workspace_id TEXT NOT NULL
            );",
        )
        .await
        .unwrap();

    // Live Store + ReadHandle observe the new publication tables cleanly.
    let live_auth = store
        .authorize_ready_file_hash(&key, &hash)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .read_handle()
            .authorize_ready_file_hash(&key, &hash)
            .await
            .unwrap(),
        Some(live_auth.clone())
    );

    // Inside the older pinned 1-connection snapshot, read_handle() must reuse the
    // pinned transaction (no pool exhaustion) and check table presence inside that
    // older schema snapshot (no `no such table: weft_publication_object` error).
    snapshot
        .read(async |pinned| {
            let handle = pinned.read_handle();
            assert!(!handle.concurrent_reads());
            let item = handle.item_get(&key, &item_id).await.unwrap().unwrap();
            assert_eq!(item.summary.title, "Pinned File");
            let snap = handle.item_snapshot(&key, &item_id).await.unwrap();
            assert_eq!(snap.item.summary.id, item_id);
            let page = handle
                .item_query_page(
                    &key,
                    &ItemQueryPageRequest {
                        query: ItemQuery {
                            scope: ItemQueryScope::All,
                            predicate: ItemFilter::default().into(),
                            order: vec![],
                        },
                        after: String::new(),
                        limit: 16,
                        paths: vec![],
                    },
                )
                .await
                .unwrap();
            assert_eq!(page.total, 1);

            let pinned_store_auth = pinned
                .authorize_ready_file_hash(&key, &hash)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pinned_store_auth, live_auth);
            let pinned_handle_auth = handle
                .authorize_ready_file_hash(&key, &hash)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pinned_handle_auth, live_auth);
            assert!(
                handle
                    .verify_file_hash_authorization(&key, &hash, &pinned_handle_auth)
                    .await
                    .unwrap()
            );
        })
        .await;

    drop(snapshot);
    store.close().await.unwrap();
}
