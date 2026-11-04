//! Durable retained-input contracts through the public local Store API.
#![cfg(not(target_arch = "wasm32"))]

mod item_support;

#[path = "metadata_retained_inputs/lifecycle.rs"]
mod lifecycle;
#[path = "metadata_retained_inputs/quota.rs"]
mod quota;
#[path = "metadata_retained_inputs/reads.rs"]
mod reads;
#[path = "metadata_retained_inputs/recovery.rs"]
mod recovery;
#[path = "metadata_retained_inputs/support.rs"]
mod support;
#[path = "metadata_retained_inputs/writes.rs"]
mod writes;

use weft_storage::Store;

#[tokio::test]
async fn sqlite_shuffle_pages_preserve_current_and_retained_inputs() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    reads::shuffle_pages(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_unvisited_old_members_absence_and_cursor_binding() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    reads::unvisited_members(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_selection_date_properties_and_assertions_share_retained_input() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    reads::derived_reads(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_schema_admission_and_fanout_keep_the_old_input() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    writes::schema_fanout(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_repeated_flush_and_borrowed_transaction_rollback() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    writes::repeated_flush(&store).await;
    writes::borrowed_transactions(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_token_errors_independent_owners_and_bounded_pruning() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    lifecycle::tokens_and_pruning(&store).await;
    lifecycle::owner_capacity(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_simulated_history_row_and_byte_limits_roll_back_then_retry() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    quota::history_limits(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_retained_file_obligation_and_maintenance_refusal() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    lifecycle::files_and_rebuild(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_reopen_preserves_tokens_and_retained_cursors() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("retained.sqlite").display()
    );
    lifecycle::reopen(&url).await;
}

#[tokio::test]
async fn sqlite_independent_pools_serialize_retention_with_writes_and_release() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("concurrent.sqlite").display()
    );
    lifecycle::concurrent_owners(&url).await;
}

#[tokio::test]
async fn sqlite_pending_remote_recovery_preserves_applied_retained_input() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    recovery::pending_dependencies(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_retained_input_contracts() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    reads::shuffle_pages(&store).await;
    reads::unvisited_members(&store).await;
    reads::derived_reads(&store).await;
    writes::schema_fanout(&store).await;
    writes::repeated_flush(&store).await;
    writes::borrowed_transactions(&store).await;
    lifecycle::tokens_and_pruning(&store).await;
    lifecycle::owner_capacity(&store).await;
    quota::history_limits(&store).await;
    lifecycle::files_and_rebuild(&store).await;
    recovery::pending_dependencies(&store).await;
    store.close().await.unwrap();
    lifecycle::reopen(&url).await;
    lifecycle::concurrent_owners(&url).await;
}
