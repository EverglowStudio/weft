use super::*;
use weft_core::service::StorageFuture;
use weft_storage::{
    Store,
    sea_orm::{DatabaseTransaction, DbBackend, TransactionTrait},
};

use weft_storage::db;

/// Sanitized typed cleanup retained as a Connect source, never driver text.
#[derive(Debug, thiserror::Error)]
#[error("account-private operation failed and rollback failed")]
pub struct PrivateRollbackError {
    #[source]
    pub primary: ConnectError,
    pub cleanup: PrivateError,
}

async fn transaction<T, F>(store: &Store, operation: F) -> Result<(T, bool), ConnectError>
where
    F: for<'a> FnOnce(&'a DatabaseTransaction) -> StorageFuture<'a, PrivateResult<(T, bool)>>,
{
    let backend = store.connection().get_database_backend();
    let tx =
        db!(store
            .connection()
            .begin_with_options(weft_storage::sea_orm::TransactionOptions {
                sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                    .then_some(weft_storage::sea_orm::SqliteTransactionMode::Immediate),
                isolation_level: (backend == DbBackend::Postgres)
                    .then_some(weft_storage::sea_orm::IsolationLevel::ReadCommitted),
                ..Default::default()
            }))
        .map_err(|_| error(PrivateError::Database))?;
    let result: Result<(T, bool), ConnectError> = async {
        weft_storage::lock_file_lifecycle(&tx)
            .await
            .map_err(Owner::storage_error)?;
        let result = operation(&tx).await.map_err(error)?;
        if result.1 {
            weft_storage::notify_changed(&tx)
                .await
                .map_err(|error| Owner::storage_error(error.into()))?;
        }
        Ok(result)
    }
    .await;
    match result {
        Ok(value) => {
            db!(tx.commit()).map_err(|_| error(PrivateError::Database))?;
            Ok(value)
        }
        Err(primary) => {
            if db!(tx.rollback()).is_err() {
                let code = primary.code;
                Err(ConnectError::new(
                    code,
                    "account-private operation failed; rollback also failed",
                )
                .with_source(PrivateRollbackError {
                    primary,
                    cleanup: PrivateError::Database,
                }))
            } else {
                Err(primary)
            }
        }
    }
}

pub(crate) async fn private_transaction<T, F>(
    owner: &Owner,
    operation: F,
) -> Result<T, ConnectError>
where
    T: Send + 'static,
    F: for<'a> FnOnce(&'a DatabaseTransaction) -> StorageFuture<'a, PrivateResult<(T, bool)>>
        + Send
        + 'static,
{
    owner
        .storage_changed(move |store| Box::pin(transaction(store, operation)))
        .await
}

pub(crate) async fn private_page_authorized(
    owner: &Owner,
    authorization: PrivateAuthorization,
    request: PagePrivate,
) -> Result<PrivatePage, ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move {
            let principal = private_authenticate_in(tx, &authorization).await?;
            if principal.scope() != &request.scope
                || principal.binding() != &request.binding
                || principal.resources() != request.resources
            {
                return Err(PrivateError::PermissionDenied);
            }
            let page =
                private_page_in(tx, &principal, request.after.as_ref(), request.limit).await?;
            Ok((page, false))
        })
    })
    .await
}

pub(crate) async fn private_receive_authorized(
    owner: &Owner,
    authorization: PrivateAuthorization,
    page: PrivatePage,
) -> Result<PrivateReceiveReceipt, ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move {
            let principal = private_authenticate_in(tx, &authorization).await?;
            if principal.scope() != &page.scope || principal.binding() != &page.binding {
                return Err(PrivateError::PermissionDenied);
            }
            let receipt = private_receive_in(tx, &principal, &page).await?;
            let changed = receipt.changed;
            Ok((receipt, changed))
        })
    })
    .await
}

pub(crate) async fn private_ack_authorized(
    owner: &Owner,
    authorization: PrivateAuthorization,
    request: AckPrivate,
) -> Result<Vec<AckOutcome>, ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move {
            let principal = private_authenticate_in(tx, &authorization).await?;
            if principal.scope() != &request.scope || principal.binding() != &request.binding {
                return Err(PrivateError::PermissionDenied);
            }
            let result = private_ack_in(tx, &principal, &request.acknowledgements).await?;
            Ok((result, false))
        })
    })
    .await
}

/// Trusted local configuration only; not exposed through the Item RPC.
pub async fn private_issue_grant(
    owner: &Owner,
    request: PrivateGrantRequest,
) -> Result<IssuedPrivateGrant, ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move { Ok((private_issue_grant_in(tx, &request).await?, true)) })
    })
    .await
}

/// Bind private state to an existing Pair address and a pinned actual node.
/// Replacing this local binding is the only way to resume a denied scope.
pub async fn private_pair_put(
    owner: &Owner,
    binding: PrivatePairBinding,
) -> Result<u64, ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move { Ok((private_pair_put_in(tx, &binding).await?, true)) })
    })
    .await
}

pub async fn private_revoke_grant(owner: &Owner, grant_id: String) -> Result<(), ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move {
            private_revoke_grant_in(tx, &grant_id).await?;
            Ok(((), true))
        })
    })
    .await
}

pub async fn private_progress(
    owner: &Owner,
    key: PrivateKey,
) -> Result<Vec<PrivateProgress>, ConnectError> {
    private_transaction(owner, move |tx| {
        Box::pin(async move { Ok((private_progress_in(tx, &key).await?, false)) })
    })
    .await
}
