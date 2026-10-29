//! Same real projection fixture for native SQLite and isolated PostgreSQL.
#![cfg(not(target_arch = "wasm32"))]
mod date_support;
use weft_storage::{Store, items::*};

#[tokio::test]
async fn sqlite_date_group_unit_and_cursor_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    date_support::all(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_date_group_unit_and_cursor_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    date_support::all(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_date_cursor_survives_reopen_and_rejects_undeclared_paths() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("dates.sqlite").display()
    );
    let store = Store::open(&url).await.unwrap();
    let space = date_support::key("reopen");
    let request = date_support::root(date_support::query("work"), 1);
    assert!(matches!(
        store.item_date_groups(&space, &request).await,
        Err(ItemError::PropertyNotIndexed { .. })
    ));
    store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                date_support::index("when_ms", ItemSchemaValueType::Any),
                date_support::index("when_day", ItemSchemaValueType::Any),
                date_support::create("old", "work", serde_json::json!({"when_day": 0})),
                date_support::create("new", "work", serde_json::json!({"when_day": 730})),
            ],
        )
        .await
        .unwrap();
    let first = store.item_date_groups(&space, &request).await.unwrap();
    assert!(first.has_more);
    let resumed = DateGroupRequest {
        after: first.through,
        ..request
    };
    let before_close = store.item_date_groups(&space, &resumed).await.unwrap();
    store.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(
        reopened.item_date_groups(&space, &resumed).await.unwrap(),
        before_close
    );
    reopened.close().await.unwrap();
}
