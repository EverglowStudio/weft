#![cfg(not(target_arch = "wasm32"))]
//! Real Store contracts. No network, fake transaction, or secondary credential owner.
mod account_private_support;
#[path = "support/store.rs"]
mod fixture_store;
use account_private_support::*;
use weft_account_private::*;
use weft_storage::Store;

#[tokio::test]
async fn atomic_receipt_canonical_dedup_cas_binding_and_reopen() {
    let (_directory, url, store) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    ensure(&store, &scope, ScopeInitialization::Original).await;
    let initial = command(
        &key,
        0,
        PrivateIntent::Put(br#"{"z":[2,1], "a":{"b":1}}"#.to_vec()),
    );
    let tx = begin(&store).await;
    let abandoned = private_write_in(&tx, &initial).await.unwrap();
    assert!(abandoned.changed);
    tx.rollback().await.unwrap();
    assert_eq!(read(&store, &key).await.phase, PrivatePhase::Missing);
    let tx = begin(&store).await;
    let first = private_write_in(&tx, &initial).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(first.revision, 1);
    let same = write(
        &store,
        &key,
        1,
        PrivateIntent::Put(br#"{"a":{"b":1},"z":[2,1]}"#.to_vec()),
    )
    .await;
    assert!(!same.changed);
    assert_eq!(same.revision, first.revision);
    assert_eq!(same.publication, first.publication);
    let next = write(
        &store,
        &key,
        1,
        PrivateIntent::Put(br#"{"a":{"b":2}}"#.to_vec()),
    )
    .await;
    assert_eq!(next.revision, 2);
    let tx = begin(&store).await;
    assert_eq!(private_write_in(&tx, &initial).await.unwrap(), first);
    let mut reused = initial.clone();
    reused.intent = PrivateIntent::Delete;
    assert_eq!(
        private_write_in(&tx, &reused).await.unwrap_err(),
        PrivateError::CommandMismatch
    );
    tx.rollback().await.unwrap();
    let tx = begin(&store).await;
    assert_eq!(
        private_write_in(&tx, &command(&key, 0, PrivateIntent::Delete))
            .await
            .unwrap_err(),
        PrivateError::Conflict
    );
    tx.rollback().await.unwrap();
    let tx = begin(&store).await;
    let mut changed_binding = binding();
    changed_binding.remote_id = "different-account".into();
    assert_eq!(
        private_ensure_scope_in(&tx, &scope, &changed_binding, ScopeInitialization::Original)
            .await
            .unwrap_err(),
        PrivateError::BindingMismatch
    );
    tx.rollback().await.unwrap();
    let before = read(&store, &key).await;
    let metadata = private_metadata_in(store.connection(), &key).await.unwrap();
    assert_eq!(metadata.binding, binding());
    assert_eq!(metadata.revision, before.revision);
    validate_schema(store.connection()).await.unwrap();
    store.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert!(read(&reopened, &key).await == before);
    let tx = begin(&reopened).await;
    assert_eq!(private_write_in(&tx, &initial).await.unwrap(), first);
    tx.commit().await.unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn causal_conflict_same_content_resolve_delete_and_explicit_restore() {
    let (_ad, _au, a) = sqlite().await;
    let (_bd, _bu, b) = sqlite().await;
    let (_cd, _cu, c) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    for store in [&a, &b, &c] {
        ensure(store, &scope, ScopeInitialization::Original).await;
    }
    write(&a, &key, 0, PrivateIntent::Put(br#"{"v":"a"}"#.to_vec())).await;
    write(&b, &key, 0, PrivateIntent::Put(br#"{"v":"b"}"#.to_vec())).await;
    write(&c, &key, 0, PrivateIntent::Put(br#"{"v":"a"}"#.to_vec())).await;
    let av = read(&a, &key).await.state;
    let bv = read(&b, &key).await.state;
    let cv = read(&c, &key).await.state;
    assert!(merge_states(&av, &av).unwrap() == av);
    assert!(merge_states(&av, &bv).unwrap() == merge_states(&bv, &av).unwrap());
    assert!(
        merge_states(&merge_states(&av, &bv).unwrap(), &cv).unwrap()
            == merge_states(&av, &merge_states(&bv, &cv).unwrap()).unwrap()
    );
    merge(&a, &cv).await;
    let same = read(&a, &key).await;
    assert_eq!(same.phase, PrivatePhase::Ready);
    assert_eq!(same.state.candidates.len(), 2);
    merge(&a, &bv).await;
    let conflict = read(&a, &key).await;
    assert_eq!(conflict.phase, PrivatePhase::Conflict);
    assert!(conflict.ready_payload().is_none());
    let tx = begin(&a).await;
    assert_eq!(
        private_write_in(
            &tx,
            &command(
                &key,
                conflict.revision,
                PrivateIntent::Put(br#"{"v":"implicit"}"#.to_vec())
            )
        )
        .await
        .unwrap_err(),
        PrivateError::InvalidPhase
    );
    tx.rollback().await.unwrap();
    write(
        &a,
        &key,
        conflict.revision,
        PrivateIntent::Resolve(br#"{"v":"chosen"}"#.to_vec()),
    )
    .await;
    let resolved = read(&a, &key).await;
    assert!(!merge(&a, &bv).await.changed);
    write(&b, &key, 1, PrivateIntent::Delete).await;
    let deletion = read(&b, &key).await.state;
    assert!(
        merge_states(&resolved.state, &deletion).unwrap()
            == merge_states(&deletion, &resolved.state).unwrap()
    );
    merge(&a, &deletion).await;
    let deleted = read(&a, &key).await;
    assert_eq!(deleted.phase, PrivatePhase::Deleted);
    let tx = begin(&a).await;
    assert_eq!(
        private_write_in(
            &tx,
            &command(
                &key,
                deleted.revision,
                PrivateIntent::Put(br#"{"v":"automatic"}"#.to_vec())
            )
        )
        .await
        .unwrap_err(),
        PrivateError::InvalidPhase
    );
    tx.rollback().await.unwrap();
    write(
        &a,
        &key,
        deleted.revision,
        PrivateIntent::Restore(br#"{"v":"restored"}"#.to_vec()),
    )
    .await;
    assert!(!merge(&a, &bv).await.changed);
    assert!(!merge(&a, &resolved.state).await.changed);
    let restored = read(&a, &key).await;
    assert_eq!(restored.phase, PrivatePhase::Ready);
    let b_deleted = read(&b, &key).await;
    write(
        &b,
        &key,
        b_deleted.revision,
        PrivateIntent::Restore(br#"{"v":"other-restore"}"#.to_vec()),
    )
    .await;
    let b_restored = read(&b, &key).await;
    write(&b, &key, b_restored.revision, PrivateIntent::Delete).await;
    let next_delete = read(&b, &key).await.state;
    merge(&a, &next_delete).await;
    assert_eq!(read(&a, &key).await.phase, PrivatePhase::Deleted);
    assert!(!read(&a, &key).await.state.delete_clock.is_empty());
    for store in [a, b, c] {
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn bootstrap_persisted_checkpoint_replays_lost_ack_and_push_is_current_pending() {
    let (_ad, _au, a) = sqlite().await;
    let (_bd, bu, b) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    let extra = PrivateKey {
        scope: scope.clone(),
        resource: "extra".into(),
    };
    ensure(&a, &scope, ScopeInitialization::Original).await;
    ensure(&b, &scope, ScopeInitialization::Bootstrap).await;
    write(
        &a,
        &key,
        0,
        PrivateIntent::Put(br#"{"v":"credentials"}"#.to_vec()),
    )
    .await;
    write(&a, &extra, 0, PrivateIntent::Delete).await;
    let auth = grant(
        &a,
        &scope,
        &b.identity().await.unwrap(),
        &["credentials", "extra"],
    )
    .await;
    let binding = pair(
        &b,
        &scope,
        &a.identity().await.unwrap(),
        auth.clone(),
        &["credentials", "extra"],
    )
    .await;
    // Re-ensuring an original account must not bypass bootstrap.
    ensure(&b, &scope, ScopeInitialization::Original).await;
    let tx = begin(&b).await;
    assert_eq!(
        private_write_in(&tx, &command(&key, 0, PrivateIntent::Delete))
            .await
            .unwrap_err(),
        PrivateError::Bootstrapping
    );
    assert!(matches!(
        private_push_page_in(&tx, &binding, None, 16).await,
        Err(PrivateError::Bootstrapping)
    ));
    tx.rollback().await.unwrap();
    let first = page(&a, &auth, None, 1).await;
    assert!(first.has_more);
    pull(&b, &binding, &first).await;
    assert_eq!(read(&b, &key).await.phase, PrivatePhase::Bootstrapping);
    b.close().await.unwrap();
    let b = Store::open_existing(&bu).await.unwrap();
    let tx = begin(&b).await;
    let restored_binding = private_pair_list_in(&tx, None, 16)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(restored_binding.pair_space.app_id, "library");
    let checkpoint = private_pair_checkpoint_in(&tx, &restored_binding)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(checkpoint, first.through);
    // The ACK was never sent, but the checkpoint was committed before close.
    let replay = page(&a, &auth, Some(&checkpoint), 1).await;
    assert_eq!(replay.entries[0].position, first.entries[0].position);
    let receipt = pull(&b, &binding, &replay).await;
    assert_eq!(ack(&a, &auth, &receipt).await, vec![AckOutcome::Confirmed]);
    let last = page(&a, &auth, Some(&receipt.through), 1).await;
    assert!(!last.has_more);
    let last_receipt = pull(&b, &binding, &last).await;
    assert_eq!(read(&b, &key).await.phase, PrivatePhase::Ready);
    assert_eq!(read(&b, &extra).await.phase, PrivatePhase::Deleted);
    let replay = page(&a, &auth, Some(&last.through), 1).await;
    assert_eq!(replay.entries.len(), 1);
    assert!(!pull(&b, &binding, &replay).await.changed);
    assert_eq!(
        ack(&a, &auth, &last_receipt).await,
        vec![AckOutcome::Confirmed]
    );
    assert!(
        page(&a, &auth, Some(&last.through), 1)
            .await
            .entries
            .is_empty()
    );
    let tx = begin(&b).await;
    let pending = private_push_page_in(&tx, &binding, None, 16).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(pending.entries.len(), 2);
    let tx = begin(&a).await;
    let principal = private_authenticate_in(&tx, &auth).await.unwrap();
    let receipt = private_receive_in(&tx, &principal, &pending).await.unwrap();
    tx.commit().await.unwrap();
    let tx = begin(&b).await;
    assert_eq!(
        private_push_ack_in(&tx, &binding, &receipt).await.unwrap(),
        vec![AckOutcome::Confirmed; 2]
    );
    assert!(
        private_push_page_in(&tx, &binding, None, 16)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        private_progress_in(&tx, &key).await.unwrap()[0].status,
        PrivateSyncStatus::Synced
    );
    tx.commit().await.unwrap();
    // The first reverse publication establishes the peer epoch and conservatively
    // invalidates confirmations made before that epoch was known.
    let replay = page(&a, &auth, Some(&last.through), 16).await;
    let replay_receipt = pull(&b, &binding, &replay).await;
    ack(&a, &auth, &replay_receipt).await;
    let revision = read(&a, &key).await.revision;
    write(
        &a,
        &key,
        revision,
        PrivateIntent::Put(br#"{"v":"new-current"}"#.to_vec()),
    )
    .await;
    assert_eq!(
        ack(&a, &auth, &receipt_from_page(&first)).await,
        vec![AckOutcome::Superseded]
    );
    assert_eq!(
        page(&a, &auth, Some(&last.through), 16).await.entries.len(),
        1
    );
    a.close().await.unwrap();
    b.close().await.unwrap();
}

async fn independent_pools_serialize_cas_publication_and_revoke(url: &str) {
    use std::time::Duration;
    let first = fixture_store::open(url).await.unwrap();
    let second = Store::open_existing(url).await.unwrap();
    let scope = scope();
    let key = key(&scope);
    ensure(&first, &scope, ScopeInitialization::Original).await;
    {
        let held = begin(&first).await;
        let saved = private_write_in(
            &held,
            &command(&key, 0, PrivateIntent::Put(br#"{"v":"first"}"#.to_vec())),
        )
        .await
        .unwrap();
        let competing = async {
            let tx = begin(&second).await;
            let result = private_write_in(
                &tx,
                &command(&key, 0, PrivateIntent::Put(br#"{"v":"second"}"#.to_vec())),
            )
            .await;
            tx.rollback().await.unwrap();
            result
        };
        tokio::pin!(competing);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut competing)
                .await
                .is_err()
        );
        held.commit().await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), &mut competing)
                .await
                .unwrap()
                .unwrap_err(),
            PrivateError::Conflict
        );
        assert_eq!(read(&second, &key).await.publication, saved.publication);
    }
    {
        let held = begin(&first).await;
        let saved = private_write_in(&held, &command(&key, 1, PrivateIntent::Delete))
            .await
            .unwrap();
        let extra = PrivateKey {
            scope: scope.clone(),
            resource: "extra".into(),
        };
        let competing = async {
            let tx = begin(&second).await;
            let result = private_write_in(&tx, &command(&extra, 0, PrivateIntent::Delete))
                .await
                .unwrap();
            tx.commit().await.unwrap();
            result
        };
        tokio::pin!(competing);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut competing)
                .await
                .is_err()
        );
        held.commit().await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), &mut competing)
            .await
            .unwrap();
        assert_eq!(
            next.publication.unwrap().position,
            saved.publication.unwrap().position + 1
        );
    }
    let auth = grant(&first, &scope, "owner-fixture-peer", &["credentials"]).await;
    {
        let held = begin(&first).await;
        private_revoke_grant_in(&held, &auth.grant_id)
            .await
            .unwrap();
        let competing = async {
            let tx = begin(&second).await;
            let result = private_authenticate_in(&tx, &auth).await;
            tx.rollback().await.unwrap();
            result
        };
        tokio::pin!(competing);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut competing)
                .await
                .is_err()
        );
        held.commit().await.unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), &mut competing)
                .await
                .unwrap(),
            Err(PrivateError::PermissionDenied)
        ));
    }
    first.close().await.unwrap();
    second.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_independent_pools_enforce_database_fence_and_commit_order() {
    let (_directory, url, setup) = sqlite().await;
    setup.close().await.unwrap();
    independent_pools_serialize_cas_publication_and_revoke(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_independent_pools_enforce_database_fence_and_commit_order() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("fresh isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    independent_pools_serialize_cas_publication_and_revoke(&url).await;
}

#[test]
fn candidate_capacity_and_equivocation_are_explicit_not_lossy() {
    let scope = scope();
    let key = key(&scope);
    let singleton = |writer| PrivateState {
        key: key.clone(),
        binding: binding(),
        clock: vec![Dot { writer, counter: 1 }],
        delete_clock: vec![],
        candidates: vec![Candidate {
            dot: Dot { writer, counter: 1 },
            delete_clock_seen: vec![],
            payload: br#"{"v":"same"}"#.to_vec(),
        }],
    };
    let mut state = singleton(0);
    for writer in 1..MAX_CANDIDATES {
        state = merge_states(&state, &singleton(writer as u64)).unwrap();
    }
    assert_eq!(state.candidates.len(), MAX_CANDIDATES);
    let before = state_digest(&state).unwrap();
    assert!(matches!(
        merge_states(&state, &singleton(MAX_CANDIDATES as u64)),
        Err(PrivateError::Capacity)
    ));
    assert_eq!(state_digest(&state).unwrap(), before);
    let left = singleton(1000);
    let mut equivocation = left.clone();
    equivocation.candidates[0].payload = br#"{"v":"different"}"#.to_vec();
    assert!(matches!(
        merge_states(&left, &equivocation),
        Err(PrivateError::Invalid)
    ));
}

fn receipt_from_page(page: &PrivatePage) -> PrivateReceiveReceipt {
    PrivateReceiveReceipt {
        receiver_epoch: uuid::Uuid::now_v7().to_string(),
        through: page.through.clone(),
        acknowledgements: page
            .entries
            .iter()
            .map(|entry| PrivateAck {
                key: entry.state.key.clone(),
                cursor: PrivateCursor {
                    epoch: page.head.epoch.clone(),
                    position: entry.position,
                },
                digest: entry.digest.clone(),
            })
            .collect(),
        changed: false,
    }
}

#[tokio::test]
async fn denial_and_revocation_are_persisted_scoped_and_rechecked() {
    let (_ad, _au, a) = sqlite().await;
    let (_bd, bu, b) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    ensure(&a, &scope, ScopeInitialization::Original).await;
    ensure(&b, &scope, ScopeInitialization::Original).await;
    write(
        &a,
        &key,
        0,
        PrivateIntent::Put(br#"{"v":"saved"}"#.to_vec()),
    )
    .await;
    let auth = grant(&a, &scope, &b.identity().await.unwrap(), &["credentials"]).await;
    let mut binding = pair(
        &b,
        &scope,
        &a.identity().await.unwrap(),
        auth.clone(),
        &["credentials"],
    )
    .await;
    let tx = begin(&a).await;
    let mut wrong = auth.clone();
    wrong.token.replace_range(..1, "!");
    assert!(matches!(
        private_authenticate_in(&tx, &wrong).await,
        Err(PrivateError::PermissionDenied)
    ));
    let principal = private_authenticate_in(&tx, &auth).await.unwrap();
    assert_eq!(principal.scope(), &scope);
    assert_eq!(principal.binding(), &account_private_support::binding());
    tx.commit().await.unwrap();
    let tx = begin(&b).await;
    private_pair_denied_in(&tx, &binding).await.unwrap();
    tx.commit().await.unwrap();
    b.close().await.unwrap();
    let b = Store::open_existing(&bu).await.unwrap();
    let tx = begin(&b).await;
    assert!(matches!(
        private_pair_checkpoint_in(&tx, &binding).await,
        Err(PrivateError::PermissionDenied)
    ));
    assert!(matches!(
        private_push_page_in(&tx, &binding, None, 16).await,
        Err(PrivateError::PermissionDenied)
    ));
    assert_eq!(
        private_progress_in(&tx, &key).await.unwrap()[0].status,
        PrivateSyncStatus::PermissionDenied
    );
    binding.revision = private_pair_put_in(&tx, &binding).await.unwrap();
    assert!(
        private_pair_checkpoint_in(&tx, &binding)
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();
    // A principal obtained in an earlier transaction does not survive revoke.
    let tx = begin(&a).await;
    private_revoke_grant_in(&tx, &auth.grant_id).await.unwrap();
    tx.commit().await.unwrap();
    let tx = begin(&a).await;
    assert!(matches!(
        private_page_in(&tx, &principal, None, 16).await,
        Err(PrivateError::PermissionDenied)
    ));
    assert!(matches!(
        private_authenticate_in(&tx, &auth).await,
        Err(PrivateError::PermissionDenied)
    ));
    assert!(private_progress_in(&tx, &key).await.unwrap().is_empty());
    tx.rollback().await.unwrap();
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn malformed_pages_and_capacity_never_advance_a_partial_projection() {
    let (_ad, _au, a) = sqlite().await;
    let (_bd, _bu, b) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    ensure(&a, &scope, ScopeInitialization::Original).await;
    ensure(&b, &scope, ScopeInitialization::Bootstrap).await;
    write(&a, &key, 0, PrivateIntent::Put(br#"{"v":"a"}"#.to_vec())).await;
    let extra = PrivateKey {
        scope: scope.clone(),
        resource: "extra".into(),
    };
    write(&a, &extra, 0, PrivateIntent::Delete).await;
    let auth = grant(
        &a,
        &scope,
        &b.identity().await.unwrap(),
        &["credentials", "extra"],
    )
    .await;
    let binding = pair(
        &b,
        &scope,
        &a.identity().await.unwrap(),
        auth.clone(),
        &["credentials", "extra"],
    )
    .await;
    let original = page(&a, &auth, None, 16).await;
    let mut malformed = original.clone();
    malformed.entries[1].state.binding.remote_id = "other-account".into();
    let tx = begin(&b).await;
    assert!(matches!(
        private_pull_in(&tx, &binding, &malformed).await,
        Err(PrivateError::PermissionDenied)
    ));
    tx.rollback().await.unwrap();
    assert_eq!(read(&b, &key).await.revision, 0);
    let tx = begin(&b).await;
    assert!(
        private_pair_checkpoint_in(&tx, &binding)
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();
    let tx = begin(&a).await;
    let bytes =
        serde_json::to_vec(&serde_json::json!({"v": "x".repeat(MAX_PAYLOAD_BYTES)})).unwrap();
    assert_eq!(
        private_write_in(&tx, &command(&key, 1, PrivateIntent::Put(bytes)))
            .await
            .unwrap_err(),
        PrivateError::Capacity
    );
    tx.rollback().await.unwrap();
    assert_eq!(read(&a, &key).await.revision, 1);
    let mut oversized = original.entries[0].state.clone();
    oversized.clock = (0..=MAX_CLOCK_WRITERS)
        .map(|writer| Dot {
            writer: writer as u64,
            counter: 1,
        })
        .collect();
    assert!(matches!(
        state_digest(&oversized),
        Err(PrivateError::Capacity)
    ));
    let mut forged = original.entries[0].state.clone();
    forged.candidates[0].delete_clock_seen = vec![Dot {
        writer: u64::MAX,
        counter: 1,
    }];
    assert!(matches!(state_digest(&forged), Err(PrivateError::Invalid)));
    pull(&b, &binding, &original).await;
    let tx = begin(&b).await;
    let pending = private_push_page_in(&tx, &binding, None, 16).await.unwrap();
    tx.commit().await.unwrap();
    let tx = begin(&a).await;
    let principal = private_authenticate_in(&tx, &auth).await.unwrap();
    let received = private_receive_in(&tx, &principal, &pending).await.unwrap();
    tx.commit().await.unwrap();
    let tx = begin(&b).await;
    private_push_ack_in(&tx, &binding, &received).await.unwrap();
    assert!(
        private_progress_in(&tx, &key).await.unwrap()[0]
            .acknowledged
            .is_some()
    );
    tx.commit().await.unwrap();
    let tx = begin(&b).await;
    let mut replacement = original.clone();
    let new_epoch = uuid::Uuid::now_v7().to_string();
    replacement.head.epoch = new_epoch.clone();
    replacement.through.epoch = new_epoch.clone();
    replacement.reset = true;
    private_pull_in(&tx, &binding, &replacement).await.unwrap();
    assert_eq!(
        private_pair_checkpoint_in(&tx, &binding)
            .await
            .unwrap()
            .unwrap()
            .epoch,
        new_epoch
    );
    assert!(
        private_progress_in(&tx, &key).await.unwrap()[0]
            .acknowledged
            .is_none()
    );
    tx.commit().await.unwrap();
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn imported_unallocated_writer_counter_gets_a_persisted_fresh_writer() {
    let (_directory, url, store) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    ensure(&store, &scope, ScopeInitialization::Original).await;
    write(
        &store,
        &key,
        0,
        PrivateIntent::Put(br#"{"v":"local"}"#.to_vec()),
    )
    .await;
    let mut imported = read(&store, &key).await.state;
    let occupied = imported.clock[0].writer;
    imported.clock[0].counter = 2;
    imported.candidates[0].dot.counter = 2;
    imported.candidates[0].payload = br#"{"v":"restored-history"}"#.to_vec();
    merge(&store, &imported).await;
    let view = read(&store, &key).await;
    write(
        &store,
        &key,
        view.revision,
        PrivateIntent::Put(br#"{"v":"new-local"}"#.to_vec()),
    )
    .await;
    let next = read(&store, &key).await;
    let fresh = next.state.candidates[0].dot.writer;
    assert_ne!(fresh, occupied);
    assert!(next.state.clock.contains(&Dot {
        writer: occupied,
        counter: 2
    }));
    store.close().await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    write(
        &store,
        &key,
        next.revision,
        PrivateIntent::Put(br#"{"v":"after-reopen"}"#.to_vec()),
    )
    .await;
    assert_eq!(
        read(&store, &key).await.state.candidates[0].dot,
        Dot {
            writer: fresh,
            counter: 2
        }
    );
    store.close().await.unwrap();
}

#[test]
fn complete_context_limit_and_array_order_are_preserved() {
    let overhead = serde_json::to_vec(&serde_json::json!({"v": ""}))
        .unwrap()
        .len();
    let exact =
        serde_json::to_vec(&serde_json::json!({"v": "x".repeat(MAX_PAYLOAD_BYTES - overhead)}))
            .unwrap();
    assert_eq!(exact.len(), MAX_PAYLOAD_BYTES);
    assert_eq!(canonical_payload(&exact).unwrap(), exact);
    let oversized =
        serde_json::to_vec(&serde_json::json!({"v": "x".repeat(MAX_PAYLOAD_BYTES + 1 - overhead)}))
            .unwrap();
    assert_eq!(
        canonical_payload(&oversized).unwrap_err(),
        PrivateError::Capacity
    );
    assert_eq!(
        canonical_payload(br#"{ "z":[2,1],"a":{"d":4,"b":3}}"#).unwrap(),
        br#"{"a":{"b":3,"d":4},"z":[2,1]}"#
    );
}

#[tokio::test]
async fn capacity_in_later_merge_rolls_back_earlier_row_and_checkpoint() {
    let (_ad, _au, a) = sqlite().await;
    let (_bd, _bu, b) = sqlite().await;
    let scope = scope();
    let credentials = key(&scope);
    let extra = PrivateKey {
        scope: scope.clone(),
        resource: "extra".into(),
    };
    for store in [&a, &b] {
        ensure(store, &scope, ScopeInitialization::Original).await;
    }
    write(
        &a,
        &credentials,
        0,
        PrivateIntent::Put(br#"{"v":"first-row"}"#.to_vec()),
    )
    .await;
    write(
        &a,
        &extra,
        0,
        PrivateIntent::Put(br#"{"v":"another-candidate"}"#.to_vec()),
    )
    .await;
    let remote = read(&a, &extra).await.state;
    let remote_writer = remote.clock[0].writer;
    let writers: Vec<u64> = (0u64..)
        .filter(|writer| *writer != remote_writer)
        .take(MAX_CANDIDATES)
        .collect();
    let full = PrivateState {
        key: extra.clone(),
        binding: binding(),
        clock: writers
            .iter()
            .map(|writer| Dot {
                writer: *writer,
                counter: 1,
            })
            .collect(),
        delete_clock: vec![],
        candidates: writers
            .iter()
            .map(|writer| Candidate {
                dot: Dot {
                    writer: *writer,
                    counter: 1,
                },
                delete_clock_seen: vec![],
                payload: br#"{"v":"retained"}"#.to_vec(),
            })
            .collect(),
    };
    merge(&b, &full).await;
    let before = read(&b, &extra).await;
    let auth = grant(
        &a,
        &scope,
        &b.identity().await.unwrap(),
        &["credentials", "extra"],
    )
    .await;
    let binding = pair(
        &b,
        &scope,
        &a.identity().await.unwrap(),
        auth.clone(),
        &["credentials", "extra"],
    )
    .await;
    let page = page(&a, &auth, None, 16).await;
    assert_eq!(page.entries[0].state.key, credentials);
    let tx = begin(&b).await;
    assert!(matches!(
        private_pull_in(&tx, &binding, &page).await,
        Err(PrivateError::Capacity)
    ));
    tx.rollback().await.unwrap();
    assert_eq!(read(&b, &credentials).await.phase, PrivatePhase::Missing);
    assert!(read(&b, &extra).await == before);
    let tx = begin(&b).await;
    assert!(
        private_pair_checkpoint_in(&tx, &binding)
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();
    a.close().await.unwrap();
    b.close().await.unwrap();
}

#[tokio::test]
async fn trusted_fixed_route_admits_syncs_and_rejects_mismatched_or_unverified_callers() {
    use weft_core::peer::{CloudRoute, PeerScope, RouteConfig};
    use weft_storage::{
        items::ItemSpaceKey,
        pairings::{PairingRecord, PairingRoute},
    };

    let (_ad, _au, issuer) = sqlite().await;
    let (_bd, bu, replica) = sqlite().await;
    let scope = scope();
    let key = key(&scope);
    ensure(&issuer, &scope, ScopeInitialization::Original).await;
    ensure(&replica, &scope, ScopeInitialization::Bootstrap).await;
    write(
        &issuer,
        &key,
        0,
        PrivateIntent::Put(br#"{"v":"from-issuer"}"#.to_vec()),
    )
    .await;
    let issuer_node = issuer.identity().await.unwrap();
    let replica_node = replica.identity().await.unwrap();
    let auth = grant(&issuer, &scope, &replica_node, &["credentials"]).await;
    let pair_space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "fixed-mount".into(),
    };
    let pairing_id = "nas-fixed-route".to_owned();
    let route_config = RouteConfig {
        scope: PeerScope {
            app_id: pair_space.app_id.clone(),
            workspace_id: pair_space.workspace_id.clone(),
        },
        target_node_id: issuer_node.clone(),
        lan_pairing_id: pairing_id.clone(),
        cloud: None,
        cached_lan_origins: vec![],
    };
    let trusted = TrustedFixedRoute::from_route_config(&route_config).unwrap();
    let mut with_cloud = route_config.clone();
    with_cloud.cloud = Some(CloudRoute {
        pairing_id: "cloud-route".into(),
        node_id: "cloud-node".into(),
    });
    assert_eq!(
        TrustedFixedRoute::from_route_config(&with_cloud).unwrap_err(),
        PrivateError::Invalid
    );

    assert!(replica.pairing_restore().await.unwrap().is_empty());

    let mut fixed = PrivatePairBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        pair_space: pair_space.clone(),
        pairing_id: pairing_id.clone(),
        scope: scope.clone(),
        binding: binding(),
        expected_remote_node: issuer_node.clone(),
        authorization: auth.clone(),
        resources: vec!["credentials".into()],
        enabled: true,
        revision: 0,
    };

    // Unverified private_pair_put_in remains strict and fails with NotFound when weft_pairing has no row.
    let tx = begin(&replica).await;
    assert_eq!(
        private_pair_put_in(&tx, &fixed).await.unwrap_err(),
        PrivateError::NotFound
    );
    // Mismatched trusted route space, pairing_id, or expected_remote_node is rejected for both enabled and disabled inputs.
    for enabled in [true, false] {
        let mut candidate = fixed.clone();
        candidate.enabled = enabled;
        let mut wrong_space = trusted.clone();
        wrong_space.pair_space.workspace_id = "other-space".into();
        assert_eq!(
            private_pair_put_trusted_route_in(&tx, &candidate, &wrong_space)
                .await
                .unwrap_err(),
            PrivateError::BindingMismatch
        );
        let mut wrong_pairing = trusted.clone();
        wrong_pairing.pairing_id = "other-pairing".into();
        assert_eq!(
            private_pair_put_trusted_route_in(&tx, &candidate, &wrong_pairing)
                .await
                .unwrap_err(),
            PrivateError::BindingMismatch
        );
        let mut wrong_node = trusted.clone();
        wrong_node.expected_remote_node = "other-node".into();
        assert_eq!(
            private_pair_put_trusted_route_in(&tx, &candidate, &wrong_node)
                .await
                .unwrap_err(),
            PrivateError::BindingMismatch
        );
    }
    tx.rollback().await.unwrap();

    // Host-verified admission succeeds with zero rows in weft_pairing.
    let tx = begin(&replica).await;
    fixed.revision = private_pair_put_trusted_route_in(&tx, &fixed, &trusted)
        .await
        .unwrap();
    assert_eq!(fixed.revision, 1);
    assert!(
        private_pair_checkpoint_in(&tx, &fixed)
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();
    assert!(replica.pairing_restore().await.unwrap().is_empty());

    // Full storage round-trip (pull -> ack -> local update -> push -> push-ack) with zero rows in weft_pairing.
    let first_page = page(&issuer, &auth, None, 16).await;
    let receipt = pull(&replica, &fixed, &first_page).await;
    assert_eq!(
        read(&replica, &key).await.ready_payload(),
        Some(br#"{"v":"from-issuer"}"#.as_slice())
    );
    assert_eq!(
        ack(&issuer, &auth, &receipt).await,
        vec![AckOutcome::Confirmed]
    );
    let tx = begin(&issuer).await;
    assert_eq!(
        private_progress_in(&tx, &key).await.unwrap()[0].status,
        PrivateSyncStatus::Synced
    );
    tx.commit().await.unwrap();

    let replica_rev = read(&replica, &key).await.revision;
    write(
        &replica,
        &key,
        replica_rev,
        PrivateIntent::Put(br#"{"v":"from-replica"}"#.to_vec()),
    )
    .await;
    let tx = begin(&replica).await;
    let push = private_push_page_in(&tx, &fixed, None, 16).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(push.entries.len(), 1);
    let tx = begin(&issuer).await;
    let principal = private_authenticate_in(&tx, &auth).await.unwrap();
    let push_receipt = private_receive_in(&tx, &principal, &push).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        read(&issuer, &key).await.ready_payload(),
        Some(br#"{"v":"from-replica"}"#.as_slice())
    );
    let tx = begin(&replica).await;
    assert_eq!(
        private_push_ack_in(&tx, &fixed, &push_receipt)
            .await
            .unwrap(),
        vec![AckOutcome::Confirmed]
    );
    assert_eq!(
        private_progress_in(&tx, &key).await.unwrap()[0].status,
        PrivateSyncStatus::Synced
    );
    tx.commit().await.unwrap();

    // Unverified private_pair_put_in cannot mutate or hijack an existing fixed-route binding, even if a pairing row is added later.
    let tx = begin(&replica).await;
    assert_eq!(
        private_pair_put_in(&tx, &fixed).await.unwrap_err(),
        PrivateError::BindingMismatch
    );
    let mut disable_via_unverified = fixed.clone();
    disable_via_unverified.enabled = false;
    assert_eq!(
        private_pair_put_in(&tx, &disable_via_unverified)
            .await
            .unwrap_err(),
        PrivateError::BindingMismatch
    );
    // Disable and re-enable the fixed-route binding cleanly through the trusted route API.
    let mut disabled = fixed.clone();
    disabled.enabled = false;
    disabled.revision = private_pair_put_trusted_route_in(&tx, &disabled, &trusted)
        .await
        .unwrap();
    assert_eq!(disabled.revision, 2);
    assert_eq!(
        private_pair_checkpoint_in(&tx, &disabled)
            .await
            .unwrap_err(),
        PrivateError::PermissionDenied
    );
    assert!(private_progress_in(&tx, &key).await.unwrap().is_empty());
    let mut reenabled = disabled.clone();
    reenabled.enabled = true;
    reenabled.revision = private_pair_put_trusted_route_in(&tx, &reenabled, &trusted)
        .await
        .unwrap();
    assert_eq!(reenabled.revision, 3);
    assert!(
        private_pair_checkpoint_in(&tx, &reenabled)
            .await
            .unwrap()
            .is_some()
    );
    // Denial persists across reopen and clears only through trusted-route revision update.
    private_pair_denied_in(&tx, &reenabled).await.unwrap();
    tx.commit().await.unwrap();
    replica.close().await.unwrap();

    let replica = Store::open_existing(&bu).await.unwrap();
    let tx = begin(&replica).await;
    assert_eq!(
        private_pair_checkpoint_in(&tx, &reenabled)
            .await
            .unwrap_err(),
        PrivateError::PermissionDenied
    );
    assert_eq!(
        private_progress_in(&tx, &key).await.unwrap()[0].status,
        PrivateSyncStatus::PermissionDenied
    );
    reenabled.revision = private_pair_put_trusted_route_in(&tx, &reenabled, &trusted)
        .await
        .unwrap();
    assert_eq!(reenabled.revision, 4);
    assert!(
        private_pair_checkpoint_in(&tx, &reenabled)
            .await
            .unwrap()
            .is_some()
    );
    tx.commit().await.unwrap();

    // A stored-pairing binding cannot be converted into a fixed-route binding under the same binding_id,
    // and disabling its weft_pairing row still revokes authorize_pair.
    let stored_binding = pair(
        &replica,
        &scope,
        &issuer_node,
        auth.clone(),
        &["credentials"],
    )
    .await;
    let stored_as_fixed = TrustedFixedRoute {
        pair_space: stored_binding.pair_space.clone(),
        pairing_id: stored_binding.pairing_id.clone(),
        expected_remote_node: stored_binding.expected_remote_node.clone(),
    };
    let tx = begin(&replica).await;
    assert_eq!(
        private_pair_put_trusted_route_in(&tx, &stored_binding, &stored_as_fixed)
            .await
            .unwrap_err(),
        PrivateError::BindingMismatch
    );
    tx.rollback().await.unwrap();
    replica
        .pairing_save(PairingRecord {
            id: stored_binding.pairing_id.clone(),
            app_id: stored_binding.pair_space.app_id.clone(),
            workspace_id: stored_binding.pair_space.workspace_id.clone(),
            base_url: "https://fixture.invalid".into(),
            trusted_cert_pem: String::new(),
            bearer_token: "fixture-library-token".repeat(2),
            route: PairingRoute::Https,
            enabled: false,
        })
        .await
        .unwrap();
    let tx = begin(&replica).await;
    assert_eq!(
        private_pair_checkpoint_in(&tx, &stored_binding)
            .await
            .unwrap_err(),
        PrivateError::PermissionDenied
    );
    tx.rollback().await.unwrap();

    issuer.close().await.unwrap();
    replica.close().await.unwrap();
}
