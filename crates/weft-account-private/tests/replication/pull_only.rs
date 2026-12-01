use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use weft_storage::sea_orm::{ConnectionTrait, DbBackend};

async fn admission(
    source: &Node,
    owner: &Owner,
    scope: &AccountPrivateScope,
) -> (PrivatePullBinding, PrivatePullGrant) {
    let request = PrivateGrantRequest {
        scope: scope.clone(),
        binding: account(),
        peer_id: owner.identity().into(),
        resources: vec!["credentials".into()],
    };
    let issued = private_issue_grant(&source.owner, request.clone())
        .await
        .unwrap();
    (
        PrivatePullBinding {
            binding_id: uuid::Uuid::now_v7().to_string(),
            destination_node: owner.identity().into(),
            source_node: source.owner.identity().into(),
            source_space: space(),
            scope: scope.clone(),
            binding: account(),
            resources: request.resources.clone(),
        },
        PrivatePullGrant { request, issued },
    )
}

async fn accept(
    owner: &Owner,
    binding: &PrivatePullBinding,
    grant: &PrivatePullGrant,
    expected: u64,
) -> Result<u64, weft_core::ConnectError> {
    let (binding, grant) = (binding.clone(), grant.clone());
    transaction(owner, true, move |tx| {
        Box::pin(async move { private_pull_accept_in(tx, &binding, &grant, expected).await })
    })
    .await
}

async fn revoke(owner: &Owner, id: &str, expected: u64) -> Result<u64, weft_core::ConnectError> {
    let id = id.to_owned();
    transaction(owner, true, move |tx| {
        Box::pin(async move { private_pull_revoke_in(tx, &id, expected).await })
    })
    .await
}

async fn applied(owner: &Owner, id: &str, revision: u64) -> Vec<PrivateAck> {
    let id = id.to_owned();
    transaction(owner, false, move |tx| {
        Box::pin(async move { private_pull_applied_in(tx, &id, revision).await })
    })
    .await
    .unwrap()
}

async fn no_restored_pair(owner: &Owner) {
    owner
        .storage(|store| {
            Box::pin(async {
                assert!(store.pairing_restore().await.unwrap().is_empty());
                assert!(
                    store
                        .pairing_list(&space().app_id, &space().workspace_id)
                        .await
                        .unwrap()
                        .is_empty()
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    transaction(owner, false, |tx| {
        Box::pin(async {
            assert!(
                private_pair_list_in(tx, None, MAX_MEMBERS)
                    .await?
                    .is_empty()
            );
            Ok(())
        })
    })
    .await
    .unwrap();
}

// Arrange a deferred FK violation from the checkpoint write. The merge, its
// publication and the ready transition all run before the database rejects COMMIT.
async fn commit_fault(owner: &Owner, install: bool) {
    owner.storage(move |store| Box::pin(async move {
        let db = store.connection();
        if install {
            for sql in [
                "CREATE TABLE pull_test_parent (id INTEGER PRIMARY KEY)",
                "CREATE TABLE pull_test_check (id INTEGER REFERENCES pull_test_parent(id) DEFERRABLE INITIALLY DEFERRED)",
            ] {
                db.execute_unprepared(sql).await.unwrap();
            }
            let trigger = if db.get_database_backend() == DbBackend::Postgres {
                db.execute_unprepared("CREATE FUNCTION pull_test_defer() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO pull_test_check VALUES (1); RETURN NEW; END $$").await.unwrap();
                "CREATE TRIGGER pull_test_defer AFTER UPDATE OF remote_epoch ON weft_private_pull_binding FOR EACH ROW EXECUTE FUNCTION pull_test_defer()"
            } else {
                "CREATE TRIGGER pull_test_defer AFTER UPDATE OF remote_epoch ON weft_private_pull_binding BEGIN INSERT INTO pull_test_check VALUES (1); END"
            };
            db.execute_unprepared(trigger).await.unwrap();
        } else {
            db.execute_unprepared("INSERT INTO pull_test_parent VALUES (1)").await.unwrap();
        }
        Ok(())
    })).await.unwrap();
}

async fn durable_pull(database: &str) {
    let deny_ack = Arc::new(AtomicBool::new(true));
    let ack_requests = Arc::new(AtomicUsize::new(0));
    let deny = deny_ack.clone();
    let count = ack_requests.clone();
    let source = Node::open_with_gate(
        "sqlite::memory:",
        true,
        Arc::new(move |ctx| {
            match ctx.spec().unwrap().method() {
                "PrivateAck" => {
                    count.fetch_add(1, Ordering::SeqCst);
                    if deny.load(Ordering::SeqCst) {
                        return Err(weft_core::ConnectError::permission_denied(
                            "fixture withheld ACK",
                        ));
                    }
                }
                "PrivatePage" => {}
                method => panic!("unexpected pull RPC {method}"),
            }
            Ok(())
        }),
    )
    .await;
    let owner = fixture_store::owner(database).await.unwrap();
    let client = source.client();
    let scope = private_scope();
    let key = key(&scope);
    ensure(&owner, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&source.owner, &scope, ScopeInitialization::Original).await;
    write(
        &source.owner,
        &key,
        PrivateIntent::Put(br#"{"sample":1}"#.to_vec()),
    )
    .await
    .unwrap();
    let (binding, grant) = admission(&source, &owner, &scope).await;
    let id = &binding.binding_id;
    let unrelated = PrivateKey {
        scope: scope.clone(),
        resource: "unrelated".into(),
    };
    write(
        &source.owner,
        &unrelated,
        PrivateIntent::Put(br#"{"unrelated":true}"#.to_vec()),
    )
    .await
    .unwrap();
    assert_eq!(
        private_pull_once(&owner, &client, id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let mut wrong_grantee = grant.clone();
    wrong_grantee.request.peer_id = "some-other-owner".into();
    assert_eq!(
        accept(&owner, &binding, &wrong_grantee, 0)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let mut foreign = binding.clone();
    foreign.destination_node = wrong_grantee.request.peer_id.clone();
    assert_eq!(
        accept(&owner, &foreign, &wrong_grantee, 0)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let mut wrong_grant = grant.clone();
    wrong_grant.issued.audience = owner.identity().into();
    assert_eq!(
        accept(&owner, &binding, &wrong_grant, 0)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    wrong_grant = grant.clone();
    wrong_grant.request.resources.push("ungranted".into());
    assert_eq!(
        accept(&owner, &binding, &wrong_grant, 0)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    wrong_grant = grant.clone();
    wrong_grant.request.scope = private_scope();
    assert_eq!(
        accept(&owner, &binding, &wrong_grant, 0)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(accept(&owner, &binding, &grant, 0).await.unwrap(), 1);
    assert_eq!(accept(&owner, &binding, &grant, 0).await.unwrap(), 1);
    let mut duplicate = binding.clone();
    duplicate.binding_id = uuid::Uuid::now_v7().to_string();
    assert_eq!(
        accept(&owner, &duplicate, &grant, 0)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    no_restored_pair(&owner).await;
    let wrong_source = Node::open("sqlite::memory:", true).await;
    assert_eq!(
        private_pull_once(&owner, &wrong_source.client(), id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(wrong_source.private_requests.load(Ordering::SeqCst), 0);
    wrong_source.close().await;
    assert_eq!(
        private_pull_once(&owner, &Client::http(&source.url).unwrap(), id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );

    commit_fault(&owner, true).await;
    assert_eq!(
        private_pull_once(&owner, &client, id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unavailable
    );
    let failed = view(&owner, &key).await;
    assert_eq!(
        (failed.revision, failed.phase),
        (0, PrivatePhase::Bootstrapping)
    );
    assert_eq!(ack_requests.load(Ordering::SeqCst), 0);
    assert!(applied(&owner, id, 1).await.is_empty());
    commit_fault(&owner, false).await;
    assert_eq!(
        private_pull_once(&owner, &client, id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let committed = view(&owner, &key).await;
    assert_eq!(
        committed.ready_payload(),
        Some(br#"{"sample":1}"#.as_slice())
    );
    assert_eq!(ack_requests.load(Ordering::SeqCst), 1);
    let progress = private_progress(&source.owner, key.clone()).await.unwrap();
    assert_eq!(progress.len(), 1);
    assert_eq!(progress[0].peer_id, owner.identity());
    assert_eq!(progress[0].status, PrivateSyncStatus::Pending);
    owner.close().await.unwrap();
    drop(owner);

    let owner = fixture_store::owner(database).await.unwrap();
    no_restored_pair(&owner).await;
    deny_ack.store(false, Ordering::SeqCst);
    let replay = private_pull_once(&owner, &client, id, 1).await.unwrap();
    assert!(!replay.has_more && !replay.changed);
    assert_eq!(replay.acknowledgements, [AckOutcome::Confirmed]);
    assert_eq!(view(&owner, &key).await.revision, committed.revision);
    let progress = private_progress(&source.owner, key.clone()).await.unwrap();
    assert_eq!(progress[0].status, PrivateSyncStatus::Synced);
    assert_eq!(replay.applied.len(), 1);
    let entry = &replay.applied[0];
    assert_eq!(entry.key, key);
    assert_eq!(entry.cursor.epoch, replay.through.epoch);
    assert!(entry.cursor.position < replay.through.position);
    assert_eq!(progress[0].acknowledged.as_ref(), Some(&entry.cursor));
    assert_eq!(
        progress[0].acknowledged_digest.as_ref(),
        Some(&entry.digest)
    );
    assert_eq!(
        private_pull_once(&owner, &client, id, 1)
            .await
            .unwrap()
            .applied,
        replay.applied
    );
    assert_eq!(applied(&owner, id, 1).await, replay.applied);
    let proxy = transport::Proxy::open(&source.url).await;
    *proxy.faults.drop_ack.lock().unwrap() = Some("PrivateAck");
    write(
        &source.owner,
        &key,
        PrivateIntent::Put(br#"{"sample":2}"#.to_vec()),
    )
    .await
    .unwrap();
    assert!(
        private_pull_once(&owner, &proxy.client(), id, 1)
            .await
            .is_err()
    );
    assert_eq!(proxy.faults.dropped.load(Ordering::SeqCst), 1);
    assert_eq!(
        view(&owner, &key).await.ready_payload(),
        Some(br#"{"sample":2}"#.as_slice())
    );
    assert_eq!(
        private_progress(&source.owner, key.clone()).await.unwrap()[0].status,
        PrivateSyncStatus::Synced
    );
    let retried = private_pull_once(&owner, &client, id, 1).await.unwrap();
    assert!(!retried.changed && retried.acknowledgements.is_empty());
    assert_eq!(view(&owner, &key).await.revision, committed.revision + 1);
    proxy.close().await;

    assert_eq!(
        revoke(&owner, id, 0).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(revoke(&owner, id, 1).await.unwrap(), 2);
    assert_eq!(revoke(&owner, id, 1).await.unwrap(), 2);
    assert_eq!(
        accept(&owner, &binding, &grant, 0).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    assert_eq!(
        private_pull_once(&owner, &client, id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(accept(&owner, &binding, &grant, 2).await.unwrap(), 3);
    assert_eq!(
        private_pull_once(&owner, &client, id, 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    private_revoke_grant(&source.owner, grant.issued.grant_id)
        .await
        .unwrap();
    assert_eq!(
        private_pull_once(&owner, &client, id, 3)
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    client.close().await;
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_receiver_reopen_commit_and_ack() {
    let dir = tempfile::tempdir().unwrap();
    durable_pull(&format!(
        "sqlite:{}",
        dir.path().join("pull.sqlite").display()
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoke_and_owner_close_during_authorized_page() {
    let page_entered = Arc::new(tokio::sync::Notify::new());
    let entered = page_entered.clone();
    let source = Node::open_with_gate(
        "sqlite::memory:",
        true,
        Arc::new(move |ctx| {
            assert_eq!(ctx.spec().unwrap().method(), "PrivatePage");
            entered.notify_one();
            Ok(())
        }),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("pull.sqlite").display());
    let owner = fixture_store::owner(&url).await.unwrap();
    let scope = private_scope();
    let key = key(&scope);
    ensure(&owner, &scope, ScopeInitialization::Bootstrap).await;
    ensure(&source.owner, &scope, ScopeInitialization::Original).await;
    write(
        &source.owner,
        &key,
        PrivateIntent::Put(br#"{"sample":1}"#.to_vec()),
    )
    .await
    .unwrap();
    let (binding, grant) = admission(&source, &owner, &scope).await;
    let client = source.client();
    for close in [false, true] {
        let revision = accept(&owner, &binding, &grant, if close { 2 } else { 0 })
            .await
            .unwrap();
        // Hold only the source actor. HTTP Identify and the receiver's fenced
        // control-plane transaction can still complete while Page is in flight.
        let (release, wait) = tokio::sync::oneshot::channel();
        let (ready, held) = tokio::sync::oneshot::channel();
        let actor = source.owner.clone();
        let hold = tokio::spawn(async move {
            actor
                .storage(move |_| {
                    Box::pin(async move {
                        ready.send(()).unwrap();
                        wait.await.unwrap();
                        Ok(())
                    })
                })
                .await
        });
        held.await.unwrap();
        let (local, remote, id) = (owner.clone(), client.clone(), binding.binding_id.clone());
        let transfer =
            tokio::spawn(async move { private_pull_once(&local, &remote, &id, revision).await });
        tokio::time::timeout(WAIT, page_entered.notified())
            .await
            .unwrap();
        if close {
            tokio::time::timeout(WAIT, owner.close())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                tokio::time::timeout(WAIT, transfer)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err()
                    .code,
                ErrorCode::Canceled
            );
            release.send(()).unwrap();
        } else {
            assert_eq!(
                revoke(&owner, &binding.binding_id, revision).await.unwrap(),
                2
            );
            release.send(()).unwrap();
            assert_eq!(
                tokio::time::timeout(WAIT, transfer)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap_err()
                    .code,
                ErrorCode::PermissionDenied
            );
        }
        hold.await.unwrap().unwrap();
    }
    let reopened = fixture_store::owner(&url).await.unwrap();
    assert_eq!(
        view(&reopened, &key).await.phase,
        PrivatePhase::Bootstrapping
    );
    assert_eq!(view(&reopened, &key).await.revision, 0);
    assert_eq!(
        private_progress(&source.owner, key).await.unwrap()[0].status,
        PrivateSyncStatus::Pending
    );
    client.close().await;
    reopened.close().await.unwrap();
    source.close().await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_receiver_reopen_commit_and_ack() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Owner::migrate(&url).await.unwrap();
    durable_pull(&url).await;
}
