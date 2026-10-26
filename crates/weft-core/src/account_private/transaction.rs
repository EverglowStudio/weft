use super::*;
use crate::{items::ItemAccess, service::StorageFuture};
use weft_storage::{
    Store,
    sea_orm::{DatabaseTransaction, DbBackend, TransactionTrait},
};

#[cfg(not(target_arch = "wasm32"))]
macro_rules! db {
    ($call:expr) => {
        $call.await
    };
}
#[cfg(target_arch = "wasm32")]
macro_rules! db {
    ($call:expr) => {
        $call
    };
}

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
    F: for<'a> FnOnce(
        &'a Store,
        &'a DatabaseTransaction,
    ) -> StorageFuture<'a, PrivateResult<(T, bool)>>,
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
            .map_err(crate::service::storage_error)?;
        let result = operation(store, &tx).await.map_err(error)?;
        if result.1 {
            weft_storage::notify_changed(&tx)
                .await
                .map_err(|error| crate::service::storage_error(error.into()))?;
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

impl ItemAccess {
    pub(crate) async fn private_transaction<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a Store,
                &'a DatabaseTransaction,
            ) -> StorageFuture<'a, PrivateResult<(T, bool)>>
            + Send
            + 'static,
    {
        self.submit_changed(move |store| Box::pin(transaction(store, operation)))
            .await
    }

    pub(crate) async fn private_page_authorized(
        &self,
        authorization: PrivateAuthorization,
        request: PagePrivate,
    ) -> Result<PrivatePage, ConnectError> {
        self.private_transaction(move |store, tx| {
            Box::pin(async move {
                let principal = store.private_authenticate_in(tx, &authorization).await?;
                if principal.scope() != &request.scope
                    || principal.binding() != &request.binding
                    || principal.resources() != request.resources
                {
                    return Err(PrivateError::PermissionDenied);
                }
                let page = store
                    .private_page_in(tx, &principal, request.after.as_ref(), request.limit)
                    .await?;
                Ok((page, false))
            })
        })
        .await
    }

    pub(crate) async fn private_receive_authorized(
        &self,
        authorization: PrivateAuthorization,
        page: PrivatePage,
    ) -> Result<PrivateReceiveReceipt, ConnectError> {
        self.private_transaction(move |store, tx| {
            Box::pin(async move {
                let principal = store.private_authenticate_in(tx, &authorization).await?;
                if principal.scope() != &page.scope || principal.binding() != &page.binding {
                    return Err(PrivateError::PermissionDenied);
                }
                let receipt = store.private_receive_in(tx, &principal, &page).await?;
                let changed = receipt.changed;
                Ok((receipt, changed))
            })
        })
        .await
    }

    pub(crate) async fn private_ack_authorized(
        &self,
        authorization: PrivateAuthorization,
        request: AckPrivate,
    ) -> Result<Vec<AckOutcome>, ConnectError> {
        self.private_transaction(move |store, tx| {
            Box::pin(async move {
                let principal = store.private_authenticate_in(tx, &authorization).await?;
                if principal.scope() != &request.scope || principal.binding() != &request.binding {
                    return Err(PrivateError::PermissionDenied);
                }
                let result = store
                    .private_ack_in(tx, &principal, &request.acknowledgements)
                    .await?;
                Ok((result, false))
            })
        })
        .await
    }
}

impl Owner {
    /// Trusted local configuration only; not exposed through the Item RPC.
    pub async fn private_issue_grant(
        &self,
        request: PrivateGrantRequest,
    ) -> Result<IssuedPrivateGrant, ConnectError> {
        self.item_access()
            .private_transaction(move |store, tx| {
                Box::pin(
                    async move { Ok((store.private_issue_grant_in(tx, &request).await?, true)) },
                )
            })
            .await
    }

    /// Bind private state to an existing Pair address and a pinned actual node.
    /// Replacing this local binding is the only way to resume a denied scope.
    pub async fn private_pair_put(&self, binding: PrivatePairBinding) -> Result<u64, ConnectError> {
        self.item_access()
            .private_transaction(move |store, tx| {
                Box::pin(async move { Ok((store.private_pair_put_in(tx, &binding).await?, true)) })
            })
            .await
    }

    pub async fn private_revoke_grant(&self, grant_id: String) -> Result<(), ConnectError> {
        self.item_access()
            .private_transaction(move |store, tx| {
                Box::pin(async move {
                    store.private_revoke_grant_in(tx, &grant_id).await?;
                    Ok(((), true))
                })
            })
            .await
    }

    pub async fn private_progress(
        &self,
        key: PrivateKey,
    ) -> Result<Vec<PrivateProgress>, ConnectError> {
        self.item_access()
            .private_transaction(move |store, tx| {
                Box::pin(async move { Ok((store.private_progress_in(tx, &key).await?, false)) })
            })
            .await
    }
}
