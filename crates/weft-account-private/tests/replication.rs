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
                weft_storage::lock_file_lifecycle(&tx)
                    .await
                    .map_err(weft_core::service::storage_error)?;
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
        let handler = Handler::Owner {
            owner: owner.clone(),
            allow_proxy: false,
        };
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
