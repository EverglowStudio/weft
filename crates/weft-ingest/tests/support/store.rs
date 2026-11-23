#![allow(dead_code)] // Each test binary uses a subset of the shared database fixtures.
use weft_storage::{
    Store, StoreError,
    sea_orm::{ConnectionTrait, TransactionTrait},
};

pub async fn initialize(store: &Store) -> Result<(), StoreError> {
    let tx = store.connection().begin().await?;
    weft_ingest::jobs::JobStore::ensure_schema(&tx).await?;
    weft_ingest::jobs::JobStore::validate_schema(&tx).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn open(url: &str) -> Result<Store, StoreError> {
    let store = Store::open(url).await?;
    initialize(&store).await?;
    Ok(store)
}
pub async fn migrate(url: &str) -> Result<(), StoreError> {
    Store::migrate(url).await?;
    let store = Store::open_existing(url).await?;
    initialize(&store).await?;
    store.close().await
}

pub async fn check(db: &impl ConnectionTrait) -> Result<weft_storage::OfflineCheck, StoreError> {
    let state = Store::check_offline(db).await?;
    weft_ingest::offline::check(db, None).await?;
    Ok(state)
}
pub async fn check_recoverable(
    db: &impl ConnectionTrait,
) -> Result<weft_storage::OfflineCheck, StoreError> {
    let state = Store::check_offline(db).await?;
    weft_ingest::offline::check(db, Some(&state.node_id)).await?;
    Ok(state)
}
