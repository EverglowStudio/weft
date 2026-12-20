//! Real authenticated Connect, Pair and actor-close contracts for private data.
#![cfg(not(target_arch = "wasm32"))]
#[path = "support/store.rs"]
mod fixture_store;
use weft_account_private::proto::weft::account_private::v1 as private_pb;
#[path = "../../weft-core/tests/support/organization_http.rs"]
#[allow(dead_code)] // The shared fault fixture also serves organization/body contracts.
mod transport;

#[path = "replication/pull_only.rs"]
mod pull_only;

use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinHandle};
use weft_account_private::*;
use weft_core::{
    CancellationToken, ErrorCode,
    client::Client,
    items::ItemSpaceKey,
    lan::{self, AccessConfig},
    peer::{PeerScope, PeerService},
    proto::weft::items::v1 as pb,
    rpc::{self, Handler},
    service::Owner,
};
use weft_storage::sea_orm::{DatabaseTransaction, TransactionTrait};

async fn transaction<T, F>(
    owner: &Owner,
    changed: bool,
    operation: F,
) -> Result<T, weft_core::ConnectError>
where
    T: Send + 'static,
    F: for<'a> FnOnce(
            &'a DatabaseTransaction,
        ) -> weft_core::service::StorageFuture<'a, PrivateResult<T>>
        + Send
        + 'static,
{
    let value = owner
        .storage(move |store| {
            Box::pin(async move {
                use weft_storage::sea_orm::{DbBackend, IsolationLevel, SqliteTransactionMode};
                let backend = store.connection().get_database_backend();
                let tx = store
                    .connection()
                    .begin_with_options(weft_storage::sea_orm::TransactionOptions {
                        sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                            .then_some(SqliteTransactionMode::Immediate),
                        isolation_level: (backend == DbBackend::Postgres)
                            .then_some(IsolationLevel::ReadCommitted),
                        ..Default::default()
                    })
                    .await
                    .map_err(|_| error(PrivateError::Database))?;
                weft_storage::file_lifecycle::lock_file_lifecycle_for(store, &tx)
                    .await
                    .map_err(|error| weft_core::service::storage_error(error.into()))?;
                match operation(&tx).await {
                    Ok(value) => {
                        tx.commit()
                            .await
                            .map_err(|_| error(PrivateError::Database))?;
                        Ok(value)
                    }
                    Err(failure) => {
                        tx.rollback()
                            .await
                            .map_err(|_| error(PrivateError::Database))?;
                        Err(error(failure))
                    }
                }
            })
        })
        .await?;
    if changed {
        owner.notify_storage_changed().await?;
    }
    Ok(value)
}

fn private_scope() -> AccountPrivateScope {
    AccountPrivateScope {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "accounts".into(),
        },
        account_id: uuid::Uuid::now_v7().to_string(),
    }
}
fn account() -> AccountBinding {
    AccountBinding {
        provider: "fixture".into(),
        remote_id: "account".into(),
    }
}
fn key(scope: &AccountPrivateScope) -> PrivateKey {
    PrivateKey {
        scope: scope.clone(),
        resource: "credentials".into(),
    }
}
async fn ensure(owner: &Owner, scope: &AccountPrivateScope, initialization: ScopeInitialization) {
    let scope = scope.clone();
    transaction(owner, true, move |tx| {
        Box::pin(
            async move { private_ensure_scope_in(tx, &scope, &account(), initialization).await },
        )
    })
    .await
    .unwrap();
}
async fn view(owner: &Owner, key: &PrivateKey) -> LocalPrivateView {
    let key = key.clone();
    transaction(owner, false, move |tx| {
        Box::pin(async move { private_read_in(tx, &key).await })
    })
    .await
    .unwrap()
}
async fn write(
    owner: &Owner,
    key: &PrivateKey,
    intent: PrivateIntent,
) -> Result<PrivateWriteReceipt, weft_core::ConnectError> {
    let key = key.clone();
    transaction(owner, true, move |tx| {
        Box::pin(async move {
            let revision = private_read_in(tx, &key).await?.revision;
            private_write_in(
                tx,
                &PrivateWrite {
                    key,
                    command_id: uuid::Uuid::now_v7().to_string(),
                    expected_revision: revision,
                    intent,
                },
            )
            .await
        })
    })
    .await
}
fn pair_request(url: &str) -> pb::PairRequest {
    let key = space();
    pb::PairRequest {
        pairing_id: "private".into(),
        scope: Some(pb::ItemSpaceKey {
            app_id: key.app_id,
            workspace_id: key.workspace_id,
            ..Default::default()
        })
        .into(),
        base_url: url.into(),
        bearer_token: TOKEN.into(),
        ssh_loopback: true,
        enabled: true,
        ..Default::default()
    }
}
async fn binding(
    local: &Owner,
    remote: &Node,
    url: &str,
    scope: &AccountPrivateScope,
) -> (PrivatePairBinding, IssuedPrivateGrant) {
    let grant = weft_account_private::private_issue_grant(
        &remote.owner,
        PrivateGrantRequest {
            scope: scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    // Configure the real Pair record before starting its worker, as host startup
    // does. This also permits deterministic RPC fault tests on the same schema.
    let record = weft_storage::pairings::PairingRecord {
        id: "private".into(),
        app_id: space().app_id,
        workspace_id: space().workspace_id,
        base_url: url.into(),
        trusted_cert_pem: String::new(),
        bearer_token: TOKEN.into(),
        route: weft_storage::pairings::PairingRoute::SshLoopback,
        enabled: true,
    };
    local
        .storage(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(record)
                    .await
                    .map(|_| ())
                    .map_err(|_| weft_core::ConnectError::unavailable("fixture pairing save"))
            })
        })
        .await
        .unwrap();
    let mut binding = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: space(),
        pairing_id: "private".into(),
        scope: scope.clone(),
        binding: account(),
        expected_remote_node: remote.owner.identity().to_owned(),
        authorization: PrivateAuthorization {
            grant_id: grant.grant_id.clone(),
            token: grant.token.clone(),
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };
    binding.revision = weft_account_private::private_pair_put(local, binding.clone())
        .await
        .unwrap();
    (binding, grant)
}
async fn push_page(owner: &Owner, binding: &PrivatePairBinding) -> PrivatePage {
    let binding = binding.clone();
    transaction(owner, false, move |tx| {
        Box::pin(async move { private_push_page_in(tx, &binding, None, MAX_PAGE_ENTRIES).await })
    })
    .await
    .unwrap()
}
async fn push_ack(
    owner: &Owner,
    binding: &PrivatePairBinding,
    receipt: PrivateReceiveReceipt,
) -> Vec<AckOutcome> {
    let binding = binding.clone();
    transaction(owner, true, move |tx| {
        Box::pin(async move { private_push_ack_in(tx, &binding, &receipt).await })
    })
    .await
    .unwrap()
}
async fn wait_payload(owner: &Owner, key: &PrivateKey, expected: &[u8]) {
    tokio::time::timeout(WAIT, async {
        loop {
            if view(owner, key).await.ready_payload() == Some(expected) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("private replica did not converge");
}

const TOKEN: &str = transport::TOKEN;
const WAIT: Duration = Duration::from_secs(30);

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: "private-contract".into(),
    }
}

struct Node {
    owner: Arc<Owner>,
    url: String,
    stop: CancellationToken,
    task: JoinHandle<std::io::Result<()>>,
    private_requests: Arc<std::sync::atomic::AtomicUsize>,
}
impl Node {
    async fn open(database: &str, private: bool) -> Self {
        Self::open_with_gate(database, private, Arc::new(|_| Ok(()))).await
    }

    async fn open_with_gate(database: &str, private: bool, gate: Authorizer) -> Self {
        let owner = fixture_store::owner(database).await.unwrap();
        let private_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = private_requests.clone();
        let handler = Handler::scoped_owner(owner.clone(), false, Arc::new(|_, _| Ok(())));
        let router = rpc::router(handler);
        let router = if private {
            PrivateService::register(
                owner.clone(),
                Arc::new(move |ctx| {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut values = ctx.headers().get_all("authorization").iter();
                    let expected = format!("Bearer {TOKEN}");
                    if values.next().and_then(|v| v.to_str().ok()) == Some(expected.as_str())
                        && values.next().is_none()
                    {
                        gate(ctx)
                    } else {
                        Err(weft_core::ConnectError::permission_denied(
                            "transport denied",
                        ))
                    }
                }),
                router,
            )
        } else {
            router
        };
        let key = space();
        let peer = PeerService::new(
            owner.clone(),
            PeerScope {
                app_id: key.app_id,
                workspace_id: key.workspace_id,
            },
        )
        .unwrap();
        let service = rpc::configured_service(peer.register(router));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(lan::serve_ssh_loopback_service(
            listener,
            service,
            stop.clone(),
            AccessConfig::new(TOKEN).unwrap(),
        ));
        Self {
            owner,
            url,
            stop,
            task,
            private_requests,
        }
    }

    fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }

    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, self.owner.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            self.owner
                .stats
                .watches
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn library_bearer_never_grants_private_methods() {
    for enabled in [false, true] {
        let expected = if enabled {
            ErrorCode::PermissionDenied
        } else {
            ErrorCode::Unimplemented
        };
        let node = Node::open("sqlite::memory:", enabled).await;
        let client = node.client();
        let (transport, config) = client.connection().unwrap();
        let service =
            private_pb::AccountPrivateServiceClient::new(transport.clone(), config.clone());
        for error in [
            service
                .private_page(private_pb::PrivatePageRequest::default())
                .await
                .unwrap_err(),
            service
                .private_receive(private_pb::PrivateReceiveRequest::default())
                .await
                .unwrap_err(),
            service
                .private_ack(private_pb::PrivateAckRequest::default())
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.code, expected);
        }
        if enabled {
            let too_large = private_pb::PrivatePageRequest {
                resources: vec!["x".repeat(MAX_PRIVATE_MESSAGE)],
                ..Default::default()
            };
            let failure = service.private_page(too_large).await.unwrap_err();
            assert_eq!(failure.code, ErrorCode::ResourceExhausted);
        }
        let capability = format!("{}:{}", uuid::Uuid::now_v7(), "a".repeat(64));
        let service = private_pb::AccountPrivateServiceClient::new(
            transport.clone(),
            config
                .clone()
                .with_default_header(CAPABILITY_HEADER, capability.clone())
                .with_default_header(CAPABILITY_HEADER, capability),
        );
        assert_eq!(
            service
                .private_page(private_pb::PrivatePageRequest::default())
                .await
                .unwrap_err()
                .code,
            expected
        );
        let service = private_pb::AccountPrivateServiceClient::new(
            transport,
            config.with_default_header(CAPABILITY_HEADER, "invalid"),
        );
        assert_eq!(
            service
                .private_page(private_pb::PrivatePageRequest::default())
                .await
                .unwrap_err()
                .code,
            expected
        );
        assert_eq!(client.item_state(space()).await.unwrap().item_count, 0);
        client.close().await;
        node.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_receive_replays_without_a_new_version_and_old_ack_cannot_clear_new_outbox() {
    let remote = Node::open("sqlite::memory:", true).await;
    let local = fixture_store::owner("sqlite::memory:").await.unwrap();
    let scope = private_scope();
    let key = key(&scope);
    ensure(&local, &scope, ScopeInitialization::Original).await;
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    // Two concurrent 60 KiB candidates exceed the ordinary Client's 70,000 B
    // default but stay inside the explicit private page/message contract.
    let a = serde_json::to_vec(&serde_json::json!({"cookie": "a".repeat(60_000)})).unwrap();
    let b = serde_json::to_vec(&serde_json::json!({"cookie": "b".repeat(60_000)})).unwrap();
    write(&local, &key, PrivateIntent::Put(a)).await.unwrap();
    write(&remote.owner, &key, PrivateIntent::Put(b))
        .await
        .unwrap();
    let proxy = transport::Proxy::open(&remote.url).await;
    let (binding, _) = binding(&local, &remote, &proxy.url, &scope).await;
    let client = proxy.client();
    let private = weft_account_private::PrivateClient::connect(&client, binding.clone())
        .await
        .unwrap();
    let page = push_page(&local, &binding).await;
    *proxy.faults.drop_ack.lock().unwrap() = Some("/PrivateReceive");
    assert!(private.receive(page.clone()).await.is_err());
    let accepted = view(&remote.owner, &key).await;
    assert_eq!(accepted.phase, PrivatePhase::Conflict);
    assert_eq!(accepted.state.candidates.len(), 2);
    assert_eq!(
        proxy
            .faults
            .dropped
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let receipt = private.receive(page).await.unwrap();
    assert!(!receipt.changed);
    assert_eq!(view(&remote.owner, &key).await.revision, accepted.revision);
    let conflict = private.page(None, MAX_PAGE_ENTRIES).await.unwrap();
    assert_eq!(conflict.entries[0].state.candidates.len(), 2);
    assert!(
        conflict.entries[0]
            .state
            .candidates
            .iter()
            .map(|c| c.payload.len())
            .sum::<usize>()
            > 70_000
    );
    assert_eq!(
        push_ack(&local, &binding, receipt.clone()).await,
        vec![AckOutcome::Confirmed]
    );
    assert!(push_page(&local, &binding).await.entries.is_empty());
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"new"}"#.to_vec()),
    )
    .await
    .unwrap();
    assert_eq!(
        push_ack(&local, &binding, receipt).await,
        vec![AckOutcome::Superseded]
    );
    assert_eq!(push_page(&local, &binding).await.entries.len(), 1);
    assert!(
        !client
            .connection()
            .unwrap()
            .1
            .default_headers()
            .contains_key(CAPABILITY_HEADER)
    );
    assert_eq!(client.item_state(space()).await.unwrap().item_count, 0);
    client.close().await;
    proxy.close().await;
    local.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_checkpoint_survives_reopen_and_replays_unacknowledged_current_state() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("private.sqlite").display()
    );
    let local = fixture_store::owner(&database).await.unwrap();
    let remote = Node::open("sqlite::memory:", true).await;
    let scope = private_scope();
    let key = key(&scope);
    ensure(&local, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    assert!(view(&local, &key).await.ready_payload().is_none());
    assert_eq!(
        write(
            &local,
            &key,
            PrivateIntent::Put(br#"{"cookie":"premature"}"#.to_vec())
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::FailedPrecondition
    );
    write(
        &remote.owner,
        &key,
        PrivateIntent::Put(br#"{"cookie":"initial"}"#.to_vec()),
    )
    .await
    .unwrap();
    let (binding, _) = binding(&local, &remote, &remote.url, &scope).await;
    let client = remote.client();
    let private = weft_account_private::PrivateClient::connect(&client, binding.clone())
        .await
        .unwrap();
    let page = private.page(None, MAX_PAGE_ENTRIES).await.unwrap();
    let pinned = binding.clone();
    let receipt = transaction(&local, true, move |tx| {
        Box::pin(async move { private_pull_in(tx, &pinned, &page).await })
    })
    .await
    .unwrap();
    let revision = view(&local, &key).await.revision;
    // Deliberately lose the ACK before transmission. The durable checkpoint
    // cannot make the source's pending current value disappear from Page.
    let replay = private
        .page(Some(receipt.through.clone()), MAX_PAGE_ENTRIES)
        .await
        .unwrap();
    assert_eq!(replay.entries.len(), 1);
    let pinned = binding.clone();
    let repeated = transaction(&local, false, move |tx| {
        Box::pin(async move { private_pull_in(tx, &pinned, &replay).await })
    })
    .await
    .unwrap();
    assert!(!repeated.changed);
    assert_eq!(view(&local, &key).await.revision, revision);
    // Reopening restores the real Pair and completes the previously lost ACK.
    local.close().await.unwrap();
    drop(local);
    let reopened = fixture_store::owner(&database).await.unwrap();
    wait_payload(&reopened, &key, br#"{"cookie":"initial"}"#).await;
    tokio::time::timeout(WAIT, async {
        loop {
            let progress = weft_account_private::private_progress(&remote.owner, key.clone())
                .await
                .unwrap();
            if progress
                .iter()
                .any(|p| p.status == PrivateSyncStatus::Synced)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(view(&reopened, &key).await.revision, revision);
    client.close().await;
    reopened.close().await.unwrap();
    assert_eq!(
        reopened
            .stats
            .watches
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_pair_bootstraps_pushes_and_stops_only_revoked_scope() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("revoked.sqlite").display()
    );
    let local = fixture_store::owner(&database).await.unwrap();
    let remote = Node::open("sqlite::memory:", true).await;
    let scope = private_scope();
    let key = key(&scope);
    ensure(&local, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    write(
        &remote.owner,
        &key,
        PrivateIntent::Put(br#"{"cookie":"seed"}"#.to_vec()),
    )
    .await
    .unwrap();
    let (mut pinned, grant) = binding(&local, &remote, &remote.url, &scope).await;
    let sibling_scope = private_scope();
    let sibling_key = PrivateKey {
        scope: sibling_scope.clone(),
        ..key.clone()
    };
    ensure(&local, &sibling_scope, ScopeInitialization::Original).await;
    ensure(&remote.owner, &sibling_scope, ScopeInitialization::Original).await;
    binding(&local, &remote, &remote.url, &sibling_scope).await;
    local.item_pair(pair_request(&remote.url)).await.unwrap();
    wait_payload(&local, &key, br#"{"cookie":"seed"}"#).await;
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"updated"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_payload(&remote.owner, &key, br#"{"cookie":"updated"}"#).await;
    weft_account_private::private_revoke_grant(&remote.owner, grant.grant_id)
        .await
        .unwrap();
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"local-only-after-revoke"}"#.to_vec()),
    )
    .await
    .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if weft_account_private::private_progress(&local, key.clone())
                .await
                .unwrap()
                .iter()
                .any(|p| p.status == PrivateSyncStatus::PermissionDenied)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    local
        .item_apply(weft_core::items::ApplyItems {
            space: space(),
            command_id: "library-after-revoke".into(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::Create {
                temp_id: "doc".into(),
                kind: weft_core::items::ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: "ordinary Library still runs".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    transport::converged(&local, &remote.owner, &space(), 1).await;
    assert_eq!(
        view(&remote.owner, &key).await.ready_payload(),
        Some(br#"{"cookie":"updated"}"#.as_slice())
    );
    write(
        &local,
        &sibling_key,
        PrivateIntent::Put(br#"{"cookie":"other-scope"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_payload(&remote.owner, &sibling_key, br#"{"cookie":"other-scope"}"#).await;
    local.close().await.unwrap();
    assert_eq!(
        local
            .stats
            .watches
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    drop(local);
    let reopened = fixture_store::owner(&database).await.unwrap();
    assert!(
        weft_account_private::private_progress(&reopened, key.clone())
            .await
            .unwrap()
            .iter()
            .any(|p| p.status == PrivateSyncStatus::PermissionDenied)
    );
    write(
        &reopened,
        &sibling_key,
        PrivateIntent::Put(br#"{"cookie":"after-reopen"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_payload(&remote.owner, &sibling_key, br#"{"cookie":"after-reopen"}"#).await;
    assert!(
        weft_account_private::private_progress(&reopened, key.clone())
            .await
            .unwrap()
            .iter()
            .any(|p| p.status == PrivateSyncStatus::PermissionDenied)
    );
    assert_eq!(
        view(&remote.owner, &key).await.ready_payload(),
        Some(br#"{"cookie":"updated"}"#.as_slice())
    );
    // Only explicit local configuration of a fresh durable grant clears denial.
    let replacement = weft_account_private::private_issue_grant(
        &remote.owner,
        PrivateGrantRequest {
            scope: scope.clone(),
            binding: account(),
            peer_id: reopened.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    pinned.authorization = PrivateAuthorization {
        grant_id: replacement.grant_id,
        token: replacement.token,
    };
    let next_revision = weft_account_private::private_pair_put(&reopened, pinned.clone())
        .await
        .unwrap();
    assert!(next_revision > pinned.revision);
    wait_payload(
        &remote.owner,
        &key,
        br#"{"cookie":"local-only-after-revoke"}"#,
    )
    .await;
    reopened.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_is_exactly_scoped_and_nas_token_never_reaches_another_node() {
    let local = fixture_store::owner("sqlite::memory:").await.unwrap();
    let nas = Node::open("sqlite::memory:", true).await;
    let cloud = Node::open("sqlite::memory:", true).await;
    let scope = private_scope();
    ensure(&local, &scope, ScopeInitialization::Original).await;
    ensure(&nas.owner, &scope, ScopeInitialization::Original).await;
    let (binding, grant) = binding(&local, &nas, &nas.url, &scope).await;
    let cloud_client = cloud.client();
    let wrong_audience =
        weft_account_private::PrivateClient::connect(&cloud_client, binding.clone())
            .await
            .err()
            .unwrap();
    assert_eq!(wrong_audience.code, ErrorCode::PermissionDenied);
    assert_eq!(
        cloud
            .private_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let nas_client = nas.client();
    let (transport, config) = nas_client.connection().unwrap();
    let service = private_pb::AccountPrivateServiceClient::new(
        transport.clone(),
        config.clone().with_default_header(
            CAPABILITY_HEADER,
            format!("{}:{}", grant.grant_id, grant.token),
        ),
    );
    let request = private_pb::PrivatePageRequest {
        scope: Some(private_pb::PrivateScope {
            space: Some(private_pb::PrivateSpace {
                app_id: scope.space.app_id.clone(),
                workspace_id: scope.space.workspace_id.clone(),
                ..Default::default()
            })
            .into(),
            account_id: scope.account_id.clone(),
            ..Default::default()
        })
        .into(),
        binding: Some(private_pb::PrivateBinding {
            provider: account().provider,
            remote_id: account().remote_id,
            ..Default::default()
        })
        .into(),
        resources: vec!["credentials".into()],
        limit: 1,
        ..Default::default()
    };
    service.private_page(request.clone()).await.unwrap();
    let mut wrong_scope = request.clone();
    wrong_scope.scope.as_option_mut().unwrap().account_id = uuid::Uuid::now_v7().to_string();
    let mut wrong_provider = request.clone();
    wrong_provider.binding.as_option_mut().unwrap().provider = "another-provider".into();
    let mut wrong_account = request.clone();
    wrong_account.binding.as_option_mut().unwrap().remote_id = "another-account".into();
    let mut wrong_resource = request.clone();
    wrong_resource.resources = vec!["another-resource".into()];
    for request in [wrong_scope, wrong_provider, wrong_account, wrong_resource] {
        assert_eq!(
            service.private_page(request).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    }
    for header in ["x-weft-remote", "x-weft-pair"] {
        let service = private_pb::AccountPrivateServiceClient::new(
            transport.clone(),
            config
                .clone()
                .with_default_header(
                    CAPABILITY_HEADER,
                    format!("{}:{}", grant.grant_id, grant.token),
                )
                .with_default_header(header, "forbidden"),
        );
        assert_eq!(
            service
                .private_page(request.clone())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
    }
    weft_account_private::private_revoke_grant(&nas.owner, grant.grant_id)
        .await
        .unwrap();
    assert_eq!(
        service.private_page(request).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(nas_client.item_state(space()).await.unwrap().head, 0);
    cloud_client.close().await;
    nas_client.close().await;
    local.close().await.unwrap();
    cloud.close().await;
    nas.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pair_close_cancels_network_wait_without_fabricating_a_durable_ack() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("close.sqlite").display()
    );
    let local = fixture_store::owner(&database).await.unwrap();
    let remote = Node::open("sqlite::memory:", true).await;
    let scope = private_scope();
    let key = key(&scope);
    ensure(&local, &scope, ScopeInitialization::Original).await;
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"owned-close"}"#.to_vec()),
    )
    .await
    .unwrap();
    let proxy = transport::Proxy::open(&remote.url).await;
    binding(&local, &remote, &proxy.url, &scope).await;
    proxy
        .faults
        .pause_ack
        .store(1, std::sync::atomic::Ordering::SeqCst);
    local.item_pair(pair_request(&proxy.url)).await.unwrap();
    tokio::time::timeout(WAIT, proxy.faults.paused.notified())
        .await
        .unwrap();
    assert_eq!(
        view(&remote.owner, &key).await.ready_payload(),
        Some(br#"{"cookie":"owned-close"}"#.as_slice())
    );
    assert_eq!(
        Arc::strong_count(&local),
        1,
        "a private request waiting on the peer must release its owner"
    );
    tokio::time::timeout(WAIT, local.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        local
            .stats
            .watches
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    drop(local);
    // Reserve the same Pair during this inspection, so reopening cannot race
    // its pending outbox to completion before the assertion.
    let reopened = Owner::open_with_route(
        &database,
        &weft_core::peer::RouteConfig {
            scope: PeerScope {
                app_id: space().app_id,
                workspace_id: space().workspace_id,
            },
            target_node_id: remote.owner.identity().to_owned(),
            lan_pairing_id: "private".into(),
            cloud: None,
            cached_lan_origins: vec![],
        },
    )
    .await
    .unwrap();
    PrivateSyncExtension::attach(&reopened).unwrap();
    assert!(
        weft_account_private::private_progress(&reopened, key.clone())
            .await
            .unwrap()
            .iter()
            .any(|p| p.status == PrivateSyncStatus::Pending)
    );
    assert_eq!(
        view(&reopened, &key).await.ready_payload(),
        Some(br#"{"cookie":"owned-close"}"#.as_slice())
    );
    reopened.close().await.unwrap();
    proxy.faults.release.notify_one();
    proxy.close().await;
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_authorized_pair_bootstraps_deleted_state_before_explicit_restore() {
    let remote = Node::open("sqlite::memory:", true).await;
    let first = fixture_store::owner("sqlite::memory:").await.unwrap();
    let third = fixture_store::owner("sqlite::memory:").await.unwrap();
    let scope = private_scope();
    let key = key(&scope);
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    ensure(&first, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&third, &scope, ScopeInitialization::Bootstrap).await;
    write(
        &remote.owner,
        &key,
        PrivateIntent::Put(br#"{"cookie":"before-delete"}"#.to_vec()),
    )
    .await
    .unwrap();
    binding(&first, &remote, &remote.url, &scope).await;
    first.item_pair(pair_request(&remote.url)).await.unwrap();
    wait_payload(&first, &key, br#"{"cookie":"before-delete"}"#).await;
    write(&remote.owner, &key, PrivateIntent::Delete)
        .await
        .unwrap();
    binding(&third, &remote, &remote.url, &scope).await;
    assert_eq!(view(&third, &key).await.phase, PrivatePhase::Bootstrapping);
    third.item_pair(pair_request(&remote.url)).await.unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            if view(&first, &key).await.phase == PrivatePhase::Deleted
                && view(&third, &key).await.phase == PrivatePhase::Deleted
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(!view(&third, &key).await.state.delete_clock.is_empty());
    assert_eq!(
        write(
            &third,
            &key,
            PrivateIntent::Put(br#"{"cookie":"automatic-cookie"}"#.to_vec())
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::FailedPrecondition
    );
    write(
        &remote.owner,
        &key,
        PrivateIntent::Restore(br#"{"cookie":"explicit-restore"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_payload(&first, &key, br#"{"cookie":"explicit-restore"}"#).await;
    wait_payload(&third, &key, br#"{"cookie":"explicit-restore"}"#).await;
    assert!(!view(&third, &key).await.state.delete_clock.is_empty());
    first.close().await.unwrap();
    third.close().await.unwrap();
    remote.close().await;
}

struct TlsNode {
    owner: Arc<Owner>,
    url: String,
    cert_pem: String,
    stop: CancellationToken,
    task: JoinHandle<std::io::Result<()>>,
}

impl TlsNode {
    async fn open(database: &str) -> Self {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let cert_pem = cert.pem();
        let key_pem = signing_key.serialize_pem();
        let owner = fixture_store::owner(database).await.unwrap();
        let handler = Handler::scoped_owner(owner.clone(), false, Arc::new(|_, _| Ok(())));
        let router = PrivateService::register(
            owner.clone(),
            Arc::new(move |ctx| {
                let mut values = ctx.headers().get_all("authorization").iter();
                let expected = format!("Bearer {TOKEN}");
                if values.next().and_then(|v| v.to_str().ok()) == Some(expected.as_str())
                    && values.next().is_none()
                {
                    Ok(())
                } else {
                    Err(weft_core::ConnectError::permission_denied(
                        "transport denied",
                    ))
                }
            }),
            rpc::router(handler),
        );
        let key = space();
        let peer = PeerService::new(
            owner.clone(),
            PeerScope {
                app_id: key.app_id,
                workspace_id: key.workspace_id,
            },
        )
        .unwrap();
        let service = rpc::configured_service(peer.register(router));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let config =
            lan::LanConfig::from_pem(cert_pem.as_bytes(), key_pem.as_bytes(), TOKEN).unwrap();
        let task = tokio::spawn(lan::serve_lan_service(
            listener,
            service,
            stop.clone(),
            config,
        ));
        Self {
            owner,
            url,
            cert_pem,
            stop,
            task,
        }
    }

    fn pairing(&self, pairing_id: &str) -> weft_storage::pairings::PairingRecord {
        weft_storage::pairings::PairingRecord {
            id: pairing_id.into(),
            app_id: space().app_id,
            workspace_id: space().workspace_id,
            base_url: self.url.clone(),
            trusted_cert_pem: self.cert_pem.clone(),
            bearer_token: TOKEN.into(),
            route: weft_storage::pairings::PairingRoute::Https,
            enabled: true,
        }
    }

    async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, self.owner.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            self.owner
                .stats
                .watches
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }
}

async fn wait_status(owner: &Owner, key: &PrivateKey, expected: PrivateSyncStatus) {
    tokio::time::timeout(WAIT, async {
        loop {
            if weft_account_private::private_progress(owner, key.clone())
                .await
                .unwrap()
                .iter()
                .any(|p| p.status == expected)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("private sync status did not reach expected state");
}

async fn open_routed_owner(database: &str, route: &weft_core::peer::RouteConfig) -> Arc<Owner> {
    let owner = Owner::open_with_route(database, route).await.unwrap();
    owner
        .storage(|store| {
            Box::pin(async move {
                fixture_store::initialize(store)
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap();
    PrivateSyncExtension::attach(&owner).unwrap();
    owner
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_route_bootstraps_acks_pushes_and_enforces_route_boundaries() {
    use weft_core::peer::{RouteConfig, RouteSession};

    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("fixed-route.sqlite").display()
    );
    let nas = TlsNode::open("sqlite::memory:").await;
    let route_config = RouteConfig {
        scope: PeerScope {
            app_id: space().app_id,
            workspace_id: space().workspace_id,
        },
        target_node_id: nas.owner.identity().to_owned(),
        lan_pairing_id: "fixed-nas".into(),
        cloud: None,
        cached_lan_origins: vec![],
    };
    let trusted = TrustedFixedRoute::from_route_config(&route_config).unwrap();
    let local = open_routed_owner(&database, &route_config).await;
    let unrouted = fixture_store::owner("sqlite::memory:").await.unwrap();
    let scope = private_scope();
    let key = key(&scope);
    ensure(&nas.owner, &scope, ScopeInitialization::Original).await;
    ensure(&local, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&unrouted, &scope, ScopeInitialization::Bootstrap).await;
    write(
        &nas.owner,
        &key,
        PrivateIntent::Put(br#"{"cookie":"from-nas"}"#.to_vec()),
    )
    .await
    .unwrap();
    let grant = weft_account_private::private_issue_grant(
        &nas.owner,
        PrivateGrantRequest {
            scope: scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    let mut binding = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: space(),
        pairing_id: "fixed-nas".into(),
        scope: scope.clone(),
        binding: account(),
        expected_remote_node: nas.owner.identity().to_owned(),
        authorization: PrivateAuthorization {
            grant_id: grant.grant_id.clone(),
            token: grant.token.clone(),
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };

    // Zero rows in weft_pairing: unverified private_pair_put stays strict.
    let pairing_count = local
        .storage(|store| {
            Box::pin(async move {
                store
                    .pairing_restore()
                    .await
                    .map(|rows| rows.len())
                    .map_err(|_| weft_core::ConnectError::unavailable("pairing restore"))
            })
        })
        .await
        .unwrap();
    assert_eq!(pairing_count, 0);
    assert_eq!(
        weft_account_private::private_pair_put(&local, binding.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    // An Owner without the route reserved cannot admit an enabled fixed-route binding.
    assert_eq!(
        weft_account_private::private_pair_put_trusted_route(
            &unrouted,
            binding.clone(),
            trusted.clone(),
        )
        .await
        .unwrap_err()
        .code,
        ErrorCode::PermissionDenied
    );
    // Mismatched trusted route is strictly rejected.
    let mut wrong_node = trusted.clone();
    wrong_node.expected_remote_node = "wrong-node".into();
    assert_eq!(
        weft_account_private::private_pair_put_trusted_route(&local, binding.clone(), wrong_node)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    // Host-verified fixed route admission succeeds with zero rows in weft_pairing.
    binding.revision = weft_account_private::private_pair_put_trusted_route(
        &local,
        binding.clone(),
        trusted.clone(),
    )
    .await
    .unwrap();
    assert_eq!(binding.revision, 1);

    let route = RouteSession::open_fixed_with_item_sync(
        &local,
        route_config.clone(),
        nas.pairing("fixed-nas"),
    )
    .await
    .unwrap();

    // 1. Pull bootstraps local (Bootstrapping -> Ready) and ACKs issuer (Synced).
    wait_payload(&local, &key, br#"{"cookie":"from-nas"}"#).await;
    assert_eq!(view(&local, &key).await.phase, PrivatePhase::Ready);
    wait_status(&nas.owner, &key, PrivateSyncStatus::Synced).await;

    // 2. Local update pushes back to issuer over the same fixed route.
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"from-mac"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_payload(&nas.owner, &key, br#"{"cookie":"from-mac"}"#).await;
    wait_status(&local, &key, PrivateSyncStatus::Synced).await;

    // 3. Issuer update propagates back to local.
    write(
        &nas.owner,
        &key,
        PrivateIntent::Put(br#"{"cookie":"from-nas-v2"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_payload(&local, &key, br#"{"cookie":"from-nas-v2"}"#).await;
    wait_status(&nas.owner, &key, PrivateSyncStatus::Synced).await;

    // 4. Disabling stops replication while ordinary Item sync continues; re-enabling resumes.
    let mut disabled = binding.clone();
    disabled.enabled = false;
    disabled.revision = weft_account_private::private_pair_put_trusted_route(
        &local,
        disabled.clone(),
        trusted.clone(),
    )
    .await
    .unwrap();
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"while-disabled"}"#.to_vec()),
    )
    .await
    .unwrap();
    local
        .item_apply(weft_core::items::ApplyItems {
            space: space(),
            command_id: "fixed-route-while-disabled".into(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::Create {
                temp_id: "doc-disabled".into(),
                kind: weft_core::items::ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: "item while disabled".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    transport::converged(&local, &nas.owner, &space(), 1).await;
    assert_eq!(
        view(&nas.owner, &key).await.ready_payload(),
        Some(br#"{"cookie":"from-nas-v2"}"#.as_slice())
    );
    binding = disabled;
    binding.enabled = true;
    binding.revision = weft_account_private::private_pair_put_trusted_route(
        &local,
        binding.clone(),
        trusted.clone(),
    )
    .await
    .unwrap();
    wait_payload(&nas.owner, &key, br#"{"cookie":"while-disabled"}"#).await;

    // 5. Remote grant revocation persists PermissionDenied without disrupting Items; renewal resumes.
    weft_account_private::private_revoke_grant(&nas.owner, grant.grant_id)
        .await
        .unwrap();
    write(
        &local,
        &key,
        PrivateIntent::Put(br#"{"cookie":"after-revoke"}"#.to_vec()),
    )
    .await
    .unwrap();
    wait_status(&local, &key, PrivateSyncStatus::PermissionDenied).await;
    local
        .item_apply(weft_core::items::ApplyItems {
            space: space(),
            command_id: "fixed-route-after-revoke".into(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::Create {
                temp_id: "doc-revoked".into(),
                kind: weft_core::items::ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: "item after revoke".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    transport::converged(&local, &nas.owner, &space(), 2).await;
    assert_eq!(
        view(&nas.owner, &key).await.ready_payload(),
        Some(br#"{"cookie":"while-disabled"}"#.as_slice())
    );
    let renewed = weft_account_private::private_issue_grant(
        &nas.owner,
        PrivateGrantRequest {
            scope: scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    binding.authorization = PrivateAuthorization {
        grant_id: renewed.grant_id,
        token: renewed.token,
    };
    binding.revision = weft_account_private::private_pair_put_trusted_route(
        &local,
        binding.clone(),
        trusted.clone(),
    )
    .await
    .unwrap();
    wait_payload(&nas.owner, &key, br#"{"cookie":"after-revoke"}"#).await;

    // Confirm weft_pairing remained completely empty throughout.
    let pairing_count = local
        .storage(|store| {
            Box::pin(async move {
                store
                    .pairing_restore()
                    .await
                    .map(|rows| rows.len())
                    .map_err(|_| weft_core::ConnectError::unavailable("pairing restore"))
            })
        })
        .await
        .unwrap();
    assert_eq!(pairing_count, 0);

    route.close().await.unwrap();
    unrouted.close().await.unwrap();
    local.close().await.unwrap();
    assert_eq!(
        local
            .stats
            .watches
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    nas.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_route_binding_never_activates_on_unrouted_owner_item_pair() {
    use weft_core::peer::RouteConfig;

    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("unrouted-isolation.sqlite").display()
    );
    let remote = Node::open("sqlite::memory:", true).await;
    let route_config = RouteConfig {
        scope: PeerScope {
            app_id: space().app_id,
            workspace_id: space().workspace_id,
        },
        target_node_id: remote.owner.identity().to_owned(),
        lan_pairing_id: "private".into(),
        cloud: None,
        cached_lan_origins: vec![],
    };
    let trusted = TrustedFixedRoute::from_route_config(&route_config).unwrap();
    let scope = private_scope();
    let key = key(&scope);
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    write(
        &remote.owner,
        &key,
        PrivateIntent::Put(br#"{"cookie":"must-not-sync-on-unrouted"}"#.to_vec()),
    )
    .await
    .unwrap();

    let routed = open_routed_owner(&database, &route_config).await;
    ensure(&routed, &scope, ScopeInitialization::Bootstrap).await;
    let grant = weft_account_private::private_issue_grant(
        &remote.owner,
        PrivateGrantRequest {
            scope: scope.clone(),
            binding: account(),
            peer_id: routed.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    let mut binding = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: space(),
        pairing_id: "private".into(),
        scope: scope.clone(),
        binding: account(),
        expected_remote_node: remote.owner.identity().to_owned(),
        authorization: PrivateAuthorization {
            grant_id: grant.grant_id,
            token: grant.token,
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };
    binding.revision = weft_account_private::private_pair_put_trusted_route(
        &routed,
        binding.clone(),
        trusted.clone(),
    )
    .await
    .unwrap();
    routed.close().await.unwrap();
    drop(routed);

    // Reopen WITHOUT route_config and attach an ordinary ItemPeerSession with the same pairing_id.
    let unrouted = fixture_store::owner(&database).await.unwrap();
    unrouted.item_pair(pair_request(&remote.url)).await.unwrap();
    unrouted
        .item_apply(weft_core::items::ApplyItems {
            space: space(),
            command_id: "ordinary-item-on-unrouted".into(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::Create {
                temp_id: "doc".into(),
                kind: weft_core::items::ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: "item converges without activating fixed route private binding".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    transport::converged(&unrouted, &remote.owner, &space(), 1).await;
    assert_eq!(
        remote
            .private_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        view(&unrouted, &key).await.phase,
        PrivatePhase::Bootstrapping
    );

    // Disabling an existing fixed-route binding on an unrouted Owner succeeds,
    // while re-enabling it without the route reserved is rejected.
    let mut disabled = binding.clone();
    disabled.enabled = false;
    disabled.revision = weft_account_private::private_pair_put_trusted_route(
        &unrouted,
        disabled.clone(),
        trusted.clone(),
    )
    .await
    .unwrap();
    let mut reenable = disabled;
    reenable.enabled = true;
    assert_eq!(
        weft_account_private::private_pair_put_trusted_route(&unrouted, reenable, trusted)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    unrouted.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_pairing_route_session_never_activates_fixed_route_binding() {
    use weft_core::peer::{RouteConfig, RouteSession};
    use weft_storage::pairings::{PairingRecord, PairingRoute};

    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("stored-route-isolation.sqlite")
            .display()
    );
    let remote = Node::open("sqlite::memory:", true).await;
    let route_config = RouteConfig {
        scope: PeerScope {
            app_id: space().app_id,
            workspace_id: space().workspace_id,
        },
        target_node_id: remote.owner.identity().to_owned(),
        lan_pairing_id: "shared-route-id".into(),
        cloud: None,
        cached_lan_origins: vec![],
    };
    let trusted = TrustedFixedRoute::from_route_config(&route_config).unwrap();
    let local = open_routed_owner(&database, &route_config).await;

    // Save a stored SSH-loopback pairing with the exact same (pair_space, pairing_id).
    let stored_record = PairingRecord {
        id: "shared-route-id".into(),
        app_id: space().app_id,
        workspace_id: space().workspace_id,
        base_url: remote.url.clone(),
        trusted_cert_pem: String::new(),
        bearer_token: TOKEN.into(),
        route: PairingRoute::SshLoopback,
        enabled: true,
    };
    local
        .storage(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(stored_record)
                    .await
                    .map(|_| ())
                    .map_err(|_| weft_core::ConnectError::unavailable("pairing save"))
            })
        })
        .await
        .unwrap();

    // Admit a FixedRoute binding for the exact same (pair_space, pairing_id, expected_remote_node).
    let fixed_scope = private_scope();
    let fixed_key = key(&fixed_scope);
    ensure(&remote.owner, &fixed_scope, ScopeInitialization::Original).await;
    ensure(&local, &fixed_scope, ScopeInitialization::Bootstrap).await;
    write(
        &remote.owner,
        &fixed_key,
        PrivateIntent::Put(br#"{"cookie":"fixed-route-only-secret"}"#.to_vec()),
    )
    .await
    .unwrap();
    let fixed_grant = weft_account_private::private_issue_grant(
        &remote.owner,
        PrivateGrantRequest {
            scope: fixed_scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    let fixed_binding = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: space(),
        pairing_id: "shared-route-id".into(),
        scope: fixed_scope.clone(),
        binding: account(),
        expected_remote_node: remote.owner.identity().to_owned(),
        authorization: PrivateAuthorization {
            grant_id: fixed_grant.grant_id,
            token: fixed_grant.token,
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };
    weft_account_private::private_pair_put_trusted_route(&local, fixed_binding, trusted)
        .await
        .unwrap();

    // Start a stored-pairing RouteSession (NOT open_fixed_with_item_sync).
    let route = RouteSession::open_with_item_sync(&local, route_config.clone())
        .await
        .unwrap();
    local
        .item_apply(weft_core::items::ApplyItems {
            space: space(),
            command_id: "stored-route-item-before-sibling".into(),
            expected_version: None,
            mutations: vec![weft_core::items::ItemMutation::Create {
                temp_id: "doc-1".into(),
                kind: weft_core::items::ItemContentKind::Text,
                types: vec!["weft:document".into()],
                title: "stored route runs item sync without fixed private binding".into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await
        .unwrap();
    transport::converged(&local, &remote.owner, &space(), 1).await;
    assert_eq!(
        remote
            .private_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "stored-pairing RouteSession must never transmit a FixedRoute grant or payload"
    );
    assert_eq!(
        view(&local, &fixed_key).await.phase,
        PrivatePhase::Bootstrapping
    );

    // Admit a StoredPairing binding on a sibling scope over the same stored-pairing RouteSession:
    // the sibling MUST sync (proving PrivateSyncExtension is actively executing rounds), while
    // the FixedRoute scope remains untouched and Bootstrapping.
    let stored_scope = private_scope();
    let stored_key = key(&stored_scope);
    ensure(&remote.owner, &stored_scope, ScopeInitialization::Original).await;
    ensure(&local, &stored_scope, ScopeInitialization::Bootstrap).await;
    write(
        &remote.owner,
        &stored_key,
        PrivateIntent::Put(br#"{"cookie":"stored-route-secret"}"#.to_vec()),
    )
    .await
    .unwrap();
    let stored_grant = weft_account_private::private_issue_grant(
        &remote.owner,
        PrivateGrantRequest {
            scope: stored_scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    let stored_binding = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: space(),
        pairing_id: "shared-route-id".into(),
        scope: stored_scope.clone(),
        binding: account(),
        expected_remote_node: remote.owner.identity().to_owned(),
        authorization: PrivateAuthorization {
            grant_id: stored_grant.grant_id,
            token: stored_grant.token,
        },
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };
    weft_account_private::private_pair_put(&local, stored_binding)
        .await
        .unwrap();
    wait_payload(&local, &stored_key, br#"{"cookie":"stored-route-secret"}"#).await;
    wait_status(&remote.owner, &stored_key, PrivateSyncStatus::Synced).await;
    assert_eq!(
        view(&local, &fixed_key).await.phase,
        PrivatePhase::Bootstrapping
    );
    assert!(
        weft_account_private::private_progress(&remote.owner, fixed_key)
            .await
            .unwrap()
            .iter()
            .all(|p| p.status == PrivateSyncStatus::Pending)
    );

    route.close().await.unwrap();
    local.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_route_session_never_activates_stored_pairing_binding() {
    use weft_core::peer::{RouteConfig, RouteSession};

    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("fixed-skips-stored.sqlite").display()
    );
    let nas = TlsNode::open("sqlite::memory:").await;
    let route_config = RouteConfig {
        scope: PeerScope {
            app_id: space().app_id,
            workspace_id: space().workspace_id,
        },
        target_node_id: nas.owner.identity().to_owned(),
        lan_pairing_id: "fixed-only-id".into(),
        cloud: None,
        cached_lan_origins: vec![],
    };
    let trusted = TrustedFixedRoute::from_route_config(&route_config).unwrap();
    let local = open_routed_owner(&database, &route_config).await;

    // Seed a stored weft_pairing row so a StoredPairing binding can be admitted on the same pairing_id,
    // then open_fixed_with_item_sync and verify ONLY the FixedRoute scope syncs.
    let seed = nas.pairing("fixed-only-id");
    local
        .storage(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(seed)
                    .await
                    .map(|_| ())
                    .map_err(|_| weft_core::ConnectError::unavailable("pairing save"))
            })
        })
        .await
        .unwrap();

    let stored_scope = private_scope();
    let stored_key = key(&stored_scope);
    let fixed_scope = private_scope();
    let fixed_key = key(&fixed_scope);
    for s in [&stored_scope, &fixed_scope] {
        ensure(&nas.owner, s, ScopeInitialization::Original).await;
        ensure(&local, s, ScopeInitialization::Bootstrap).await;
    }
    write(
        &nas.owner,
        &stored_key,
        PrivateIntent::Put(br#"{"cookie":"stored-only"}"#.to_vec()),
    )
    .await
    .unwrap();
    write(
        &nas.owner,
        &fixed_key,
        PrivateIntent::Put(br#"{"cookie":"fixed-only"}"#.to_vec()),
    )
    .await
    .unwrap();
    let stored_grant = weft_account_private::private_issue_grant(
        &nas.owner,
        PrivateGrantRequest {
            scope: stored_scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    let fixed_grant = weft_account_private::private_issue_grant(
        &nas.owner,
        PrivateGrantRequest {
            scope: fixed_scope.clone(),
            binding: account(),
            peer_id: local.identity().to_owned(),
            resources: vec!["credentials".into()],
        },
    )
    .await
    .unwrap();
    weft_account_private::private_pair_put(
        &local,
        PrivatePairBinding {
            binding_id: uuid::Uuid::now_v7().to_string(),
            pair_space: space(),
            pairing_id: "fixed-only-id".into(),
            scope: stored_scope,
            binding: account(),
            expected_remote_node: nas.owner.identity().to_owned(),
            authorization: PrivateAuthorization {
                grant_id: stored_grant.grant_id,
                token: stored_grant.token,
            },
            resources: vec!["credentials".into()],
            enabled: true,
            revision: 0,
        },
    )
    .await
    .unwrap();
    weft_account_private::private_pair_put_trusted_route(
        &local,
        PrivatePairBinding {
            binding_id: uuid::Uuid::now_v7().to_string(),
            pair_space: space(),
            pairing_id: "fixed-only-id".into(),
            scope: fixed_scope,
            binding: account(),
            expected_remote_node: nas.owner.identity().to_owned(),
            authorization: PrivateAuthorization {
                grant_id: fixed_grant.grant_id,
                token: fixed_grant.token,
            },
            resources: vec!["credentials".into()],
            enabled: true,
            revision: 0,
        },
        trusted,
    )
    .await
    .unwrap();

    let route =
        RouteSession::open_fixed_with_item_sync(&local, route_config, nas.pairing("fixed-only-id"))
            .await
            .unwrap();
    wait_payload(&local, &fixed_key, br#"{"cookie":"fixed-only"}"#).await;
    wait_status(&nas.owner, &fixed_key, PrivateSyncStatus::Synced).await;
    assert_eq!(
        view(&local, &stored_key).await.phase,
        PrivatePhase::Bootstrapping
    );

    route.close().await.unwrap();
    local.close().await.unwrap();
    nas.close().await;
}

async fn promote_owner(owner: &Owner, expected_epoch: Option<i64>, holder_id: &str) -> i64 {
    let holder = holder_id.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .promote_writer_epoch(expected_epoch, &holder)
                    .await
                    .map_err(Owner::storage_error)
            })
        })
        .await
        .unwrap()
}

fn assert_fenced_error(err: &weft_core::ConnectError) {
    assert_eq!(err.code, ErrorCode::FailedPrecondition, "err={err:?}");
    let source = err
        .source_arc()
        .expect("fenced ConnectError must preserve StoreError source");
    assert!(
        matches!(
            source.downcast_ref::<weft_storage::StoreError>(),
            Some(weft_storage::StoreError::Fenced)
        ),
        "expected StoreError::Fenced, got {source:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_sync_empty_bindings_advances_across_consecutive_writer_epoch_promotions() {
    use weft_core::item_sync::{SyncPeerOrigin, SyncRoundExtension};

    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("empty-bindings-epoch.sqlite")
            .display()
    );
    let bootstrap = fixture_store::open(&database).await.unwrap();
    bootstrap.close().await.unwrap();

    let remote = Node::open("sqlite::memory:", true).await;
    let remote_client = remote.client();
    let scope = private_scope();
    let probe_key = key(&scope);

    // Epoch 1 -> 2 on host A (scope exists, zero bindings).
    let host_a = Owner::open_existing(&database).await.unwrap();
    PrivateSyncExtension::attach(&host_a).unwrap();
    assert_eq!(promote_owner(&host_a, Some(1), "host-a").await, 2);
    ensure(&host_a, &scope, ScopeInitialization::Original).await;

    let ext_a = PrivateSyncExtension::new(&host_a);
    let mut participant_a = ext_a.start(&space(), "private", None, SyncPeerOrigin::StoredPairing);
    assert!(!participant_a.step(&remote_client).await.unwrap());
    assert!(
        weft_account_private::private_progress(&host_a, probe_key.clone())
            .await
            .unwrap()
            .is_empty()
    );

    // Epoch 2 -> 3 on host B; host A is now demoted and fenced.
    let host_b = Owner::open_existing(&database).await.unwrap();
    PrivateSyncExtension::attach(&host_b).unwrap();
    assert_eq!(promote_owner(&host_b, Some(2), "host-b").await, 3);

    // Demoted host A must reject sync enumeration and private mutations with FailedPrecondition / Fenced.
    assert_fenced_error(&participant_a.step(&remote_client).await.unwrap_err());
    assert_fenced_error(
        &weft_account_private::private_progress(&host_a, probe_key.clone())
            .await
            .unwrap_err(),
    );
    assert_fenced_error(
        &weft_account_private::private_issue_grant(
            &host_a,
            PrivateGrantRequest {
                scope: scope.clone(),
                binding: account(),
                peer_id: remote.owner.identity().to_owned(),
                resources: vec!["credentials".into()],
            },
        )
        .await
        .err()
        .expect("fenced private_issue_grant must fail"),
    );

    // Promoted host B enumerates empty bindings cleanly at epoch 3.
    let ext_b = PrivateSyncExtension::new(&host_b);
    let mut participant_b = ext_b.start(&space(), "private", None, SyncPeerOrigin::StoredPairing);
    assert!(!participant_b.step(&remote_client).await.unwrap());
    assert!(
        weft_account_private::private_progress(&host_b, probe_key)
            .await
            .unwrap()
            .is_empty()
    );

    remote_client.close().await;
    host_a.close().await.unwrap();
    host_b.close().await.unwrap();
    remote.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_sync_populated_bindings_advances_across_consecutive_writer_epoch_promotions() {
    use weft_core::item_sync::{SyncPeerOrigin, SyncRoundExtension};

    let directory = tempfile::tempdir().unwrap();
    let database = format!(
        "sqlite://{}?mode=rwc",
        directory
            .path()
            .join("populated-bindings-epoch.sqlite")
            .display()
    );
    let bootstrap = fixture_store::open(&database).await.unwrap();
    bootstrap.close().await.unwrap();

    let remote = Node::open("sqlite::memory:", true).await;
    let remote_client = remote.client();
    let scope = private_scope();
    let private_key = key(&scope);

    // Epoch 1 -> 2 on host A with populated private binding.
    let host_a = Owner::open_existing(&database).await.unwrap();
    PrivateSyncExtension::attach(&host_a).unwrap();
    assert_eq!(promote_owner(&host_a, Some(1), "host-a").await, 2);

    ensure(&host_a, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&remote.owner, &scope, ScopeInitialization::Original).await;
    write(
        &remote.owner,
        &private_key,
        PrivateIntent::Put(br#"{"cookie":"epoch-2-pull"}"#.to_vec()),
    )
    .await
    .unwrap();
    let (bound, grant) = binding(&host_a, &remote, &remote.url, &scope).await;

    let ext_a = PrivateSyncExtension::new(&host_a);
    let mut participant_a = ext_a.start(&space(), "private", None, SyncPeerOrigin::StoredPairing);
    assert!(participant_a.step(&remote_client).await.unwrap());
    assert_eq!(
        view(&host_a, &private_key).await.ready_payload(),
        Some(br#"{"cookie":"epoch-2-pull"}"#.as_slice())
    );

    // Push a local update from host A at epoch 2.
    write(
        &host_a,
        &private_key,
        PrivateIntent::Put(br#"{"cookie":"epoch-2-push"}"#.to_vec()),
    )
    .await
    .unwrap();
    assert!(participant_a.step(&remote_client).await.unwrap());
    assert_eq!(
        view(&remote.owner, &private_key).await.ready_payload(),
        Some(br#"{"cookie":"epoch-2-push"}"#.as_slice())
    );

    // Epoch 2 -> 3 on host B; host A is demoted and fenced.
    let host_b = Owner::open_existing(&database).await.unwrap();
    PrivateSyncExtension::attach(&host_b).unwrap();
    assert_eq!(promote_owner(&host_b, Some(2), "host-b").await, 3);

    // Demoted host A must fail closed on sync enumeration and all private writes.
    assert_fenced_error(&participant_a.step(&remote_client).await.unwrap_err());
    assert_fenced_error(
        &weft_account_private::private_pair_put(&host_a, bound.clone())
            .await
            .unwrap_err(),
    );
    assert_fenced_error(
        &weft_account_private::private_revoke_grant(&host_a, grant.grant_id.clone())
            .await
            .unwrap_err(),
    );
    assert_fenced_error(
        &weft_account_private::private_progress(&host_a, private_key.clone())
            .await
            .unwrap_err(),
    );

    // Promoted host B continues pulling and pushing on the persisted binding at epoch 3.
    write(
        &remote.owner,
        &private_key,
        PrivateIntent::Put(br#"{"cookie":"epoch-3-pull"}"#.to_vec()),
    )
    .await
    .unwrap();
    let ext_b = PrivateSyncExtension::new(&host_b);
    let mut participant_b = ext_b.start(&space(), "private", None, SyncPeerOrigin::StoredPairing);
    assert!(participant_b.step(&remote_client).await.unwrap());
    assert_eq!(
        view(&host_b, &private_key).await.ready_payload(),
        Some(br#"{"cookie":"epoch-3-pull"}"#.as_slice())
    );

    write(
        &host_b,
        &private_key,
        PrivateIntent::Put(br#"{"cookie":"epoch-3-push"}"#.to_vec()),
    )
    .await
    .unwrap();
    assert!(participant_b.step(&remote_client).await.unwrap());
    assert_eq!(
        view(&remote.owner, &private_key).await.ready_payload(),
        Some(br#"{"cookie":"epoch-3-push"}"#.as_slice())
    );
    let progress = weft_account_private::private_progress(&host_b, private_key)
        .await
        .unwrap();
    assert_eq!(progress.len(), 1);
    assert_eq!(progress[0].status, PrivateSyncStatus::Synced);

    remote_client.close().await;
    host_a.close().await.unwrap();
    host_b.close().await.unwrap();
    remote.close().await;
}
