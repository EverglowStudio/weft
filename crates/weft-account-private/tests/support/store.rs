#![allow(dead_code)] // Each test binary uses a subset of the shared database fixtures.
use weft_storage::{Store, StoreError, sea_orm::TransactionTrait};

pub async fn initialize(store: &Store) -> Result<(), StoreError> {
    let tx = store.connection().begin().await?;
    weft_account_private::ensure_schema(&tx).await?;
    weft_account_private::validate_schema(&tx).await?;
    tx.commit().await?;
    Ok(())
}

pub async fn open(url: &str) -> Result<Store, StoreError> {
    let store = Store::open(url).await?;
    initialize(&store).await?;
    Ok(store)
}
pub async fn owner(
    url: &str,
) -> Result<std::sync::Arc<weft_core::service::Owner>, weft_core::ConnectError> {
    let owner = weft_core::service::Owner::open(url).await?;
    owner
        .storage(|store| {
            Box::pin(async move {
                initialize(store)
                    .await
                    .map_err(weft_core::service::Owner::storage_error)
            })
        })
        .await?;
    weft_account_private::PrivateSyncExtension::attach(&owner)?;
    Ok(owner)
}
