use super::fixture_store;
use weft_account_private::*;
use weft_storage::{
    Store,
    items::ItemSpaceKey,
    lock_file_lifecycle,
    pairings::{PairingRecord, PairingRoute},
    sea_orm::{
        DatabaseTransaction, DbBackend, IsolationLevel, SqliteTransactionMode, TransactionOptions,
        TransactionTrait,
    },
};

pub fn scope() -> AccountPrivateScope {
    AccountPrivateScope {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "accounts".into(),
        },
        account_id: uuid::Uuid::now_v7().to_string(),
    }
}

pub fn binding() -> AccountBinding {
    AccountBinding {
        provider: "trove.fixture".into(),
        remote_id: "fixture-account".into(),
    }
}

pub fn key(scope: &AccountPrivateScope) -> PrivateKey {
    PrivateKey {
        scope: scope.clone(),
        resource: "credentials".into(),
    }
}

pub fn command(key: &PrivateKey, revision: u64, intent: PrivateIntent) -> PrivateWrite {
    PrivateWrite {
        key: key.clone(),
        command_id: uuid::Uuid::now_v7().to_string(),
        expected_revision: revision,
        intent,
    }
}

pub async fn begin(store: &Store) -> DatabaseTransaction {
    let backend = store.connection().get_database_backend();
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(SqliteTransactionMode::Immediate),
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(IsolationLevel::ReadCommitted),
            ..Default::default()
        })
        .await
        .unwrap();
    lock_file_lifecycle(&tx).await.unwrap();
    tx
}

pub async fn sqlite() -> (tempfile::TempDir, String, Store) {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("private.sqlite").display()
    );
    let store = fixture_store::open(&url).await.unwrap();
    (directory, url, store)
}

pub async fn ensure(
    store: &Store,
    scope: &AccountPrivateScope,
    initialization: ScopeInitialization,
) {
    let tx = begin(store).await;
    private_ensure_scope_in(&tx, scope, &binding(), initialization)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

pub async fn write(
    store: &Store,
    key: &PrivateKey,
    revision: u64,
    intent: PrivateIntent,
) -> PrivateWriteReceipt {
    let tx = begin(store).await;
    let result = private_write_in(&tx, &command(key, revision, intent))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    result
}

pub async fn read(store: &Store, key: &PrivateKey) -> LocalPrivateView {
    let tx = begin(store).await;
    let view = private_read_in(&tx, key).await.unwrap();
    tx.commit().await.unwrap();
    view
}

pub async fn merge(store: &Store, state: &PrivateState) -> PrivateWriteReceipt {
    let tx = begin(store).await;
    let result = private_merge_in(&tx, state).await.unwrap();
    tx.commit().await.unwrap();
    result
}

pub async fn grant(
    store: &Store,
    scope: &AccountPrivateScope,
    peer: &str,
    resources: &[&str],
) -> PrivateAuthorization {
    let tx = begin(store).await;
    let issued = private_issue_grant_in(
        &tx,
        &PrivateGrantRequest {
            scope: scope.clone(),
            binding: binding(),
            peer_id: peer.into(),
            resources: resources.iter().map(|s| (*s).into()).collect(),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    PrivateAuthorization {
        grant_id: issued.grant_id,
        token: issued.token,
    }
}

pub async fn pair(
    store: &Store,
    scope: &AccountPrivateScope,
    remote: &str,
    authorization: PrivateAuthorization,
    resources: &[&str],
) -> PrivatePairBinding {
    let pair_space = ItemSpaceKey {
        app_id: "library".into(),
        workspace_id: "original-pair".into(),
    };
    let pairing_id = uuid::Uuid::now_v7().to_string();
    store
        .pairing_save(PairingRecord {
            id: pairing_id.clone(),
            app_id: pair_space.app_id.clone(),
            workspace_id: pair_space.workspace_id.clone(),
            base_url: "https://fixture.invalid".into(),
            trusted_cert_pem: String::new(),
            bearer_token: "fixture-library-token".repeat(2),
            route: PairingRoute::Https,
            enabled: true,
        })
        .await
        .unwrap();
    let mut result = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space,
        pairing_id,
        scope: scope.clone(),
        binding: binding(),
        expected_remote_node: remote.into(),
        authorization,
        resources: resources.iter().map(|s| (*s).into()).collect(),
        enabled: true,
        revision: 0,
    };
    let tx = begin(store).await;
    result.revision = private_pair_put_in(&tx, &result).await.unwrap();
    tx.commit().await.unwrap();
    result
}

pub async fn page(
    store: &Store,
    authorization: &PrivateAuthorization,
    after: Option<&PrivateCursor>,
    limit: usize,
) -> PrivatePage {
    let tx = begin(store).await;
    let principal = private_authenticate_in(&tx, authorization).await.unwrap();
    let result = private_page_in(&tx, &principal, after, limit)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    result
}

pub async fn pull(
    store: &Store,
    binding: &PrivatePairBinding,
    page: &PrivatePage,
) -> PrivateReceiveReceipt {
    let tx = begin(store).await;
    let receipt = private_pull_in(&tx, binding, page).await.unwrap();
    tx.commit().await.unwrap();
    receipt
}

pub async fn ack(
    store: &Store,
    authorization: &PrivateAuthorization,
    receipt: &PrivateReceiveReceipt,
) -> Vec<AckOutcome> {
    let tx = begin(store).await;
    let principal = private_authenticate_in(&tx, authorization).await.unwrap();
    let outcome = private_ack_in(&tx, &principal, &receipt.acknowledgements)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    outcome
}
