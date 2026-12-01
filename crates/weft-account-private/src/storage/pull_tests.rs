use super::*;
#[path = "../../tests/account_private_support/mod.rs"]
#[allow(dead_code)]
mod fixture;
#[path = "../../tests/support/store.rs"]
mod fixture_store;

#[tokio::test]
async fn only_bound_complete_pages_release_bootstrap_and_epoch_changes_retire_receipts() {
    use fixture::*;
    let (_left, _, source) = sqlite().await;
    let (_right, _, receiver) = sqlite().await;
    let scope = scope();
    let first = key(&scope);
    let second = PrivateKey {
        scope: scope.clone(),
        resource: "profile".into(),
    };
    ensure(&source, &scope, ScopeInitialization::Original).await;
    ensure(&receiver, &scope, ScopeInitialization::Bootstrap).await;
    for resource in [&first, &second] {
        write(
            &source,
            resource,
            0,
            PrivateIntent::Put(br#"{"sample":1}"#.to_vec()),
        )
        .await;
    }
    let binding = PrivatePullBinding {
        binding_id: uuid::Uuid::now_v7().to_string(),
        source_node: source.identity().await.unwrap(),
        destination_node: receiver.identity().await.unwrap(),
        source_space: scope.space.clone(),
        scope: scope.clone(),
        binding: binding(),
        resources: vec![first.resource.clone(), second.resource.clone()],
    };
    let req = PrivateGrantRequest {
        scope,
        binding: binding.binding.clone(),
        peer_id: binding.destination_node.clone(),
        resources: binding.resources.clone(),
    };
    let tx = begin(&source).await;
    let issued = private_issue_grant_in(&tx, &req).await.unwrap();
    tx.commit().await.unwrap();
    let grant = PrivatePullGrant {
        request: req,
        issued,
    };
    // Rolling back first admission also rolls back its optional table.
    for commit in [false, true] {
        let tx = begin(&receiver).await;
        assert!(!super::persistence::pull_table_exists(&tx).await.unwrap());
        assert_eq!(
            private_pull_accept_in(&tx, &binding, &grant, 0)
                .await
                .unwrap(),
            1
        );
        if commit {
            tx.commit().await.unwrap();
        } else {
            tx.rollback().await.unwrap();
        }
    }
    let tx = begin(&receiver).await;
    let attempt = pull_prepare_in(&tx, &binding.binding_id, 1).await.unwrap();
    tx.commit().await.unwrap();
    let part = page(&source, &attempt.authorization, None, 1).await;
    assert!(part.has_more);
    let tx = begin(&receiver).await;
    assert_eq!(
        pull_commit_in(&tx, &attempt, "wrong-source", &part)
            .await
            .unwrap_err(),
        PrivateError::PermissionDenied
    );
    let mut wrong = part.clone();
    wrong.entries[0].state.key.resource = "outside".into();
    assert_eq!(
        pull_commit_in(&tx, &attempt, &binding.source_node, &wrong)
            .await
            .unwrap_err(),
        PrivateError::PermissionDenied
    );
    let (receipt, _) = pull_commit_in(&tx, &attempt, &binding.source_node, &part)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        read(&receiver, &first).await.phase,
        PrivatePhase::Bootstrapping
    );
    assert_eq!(
        ack(&source, &attempt.authorization, &receipt).await,
        [AckOutcome::Confirmed]
    );

    let tx = begin(&receiver).await;
    assert_eq!(
        pull_commit_in(&tx, &attempt, &binding.source_node, &part)
            .await
            .unwrap_err(),
        PrivateError::Conflict
    );
    let next = pull_prepare_in(&tx, &binding.binding_id, 1).await.unwrap();
    tx.commit().await.unwrap();
    let end = page(&source, &next.authorization, next.after.as_ref(), 1).await;
    assert!(!end.has_more);
    let tx = begin(&receiver).await;
    let (_, applied) = pull_commit_in(&tx, &next, &binding.source_node, &end)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(applied.len(), 2);
    assert_eq!(read(&receiver, &first).await.phase, PrivatePhase::Ready);

    // A verified source reports a new empty database epoch. Causal state is
    // retained, but neither old entry is evidence of application in that epoch.
    let mut reset = end;
    reset.head = PrivateCursor {
        epoch: uuid::Uuid::now_v7().to_string(),
        position: 0,
    };
    reset.through = reset.head.clone();
    reset.entries.clear();
    reset.reset = true;
    let tx = begin(&receiver).await;
    let current = pull_prepare_in(&tx, &binding.binding_id, 1).await.unwrap();
    let (_, applied) = pull_commit_in(&tx, &current, &binding.source_node, &reset)
        .await
        .unwrap();
    assert!(applied.is_empty());
    tx.commit().await.unwrap();
    let tx = begin(&receiver).await;
    assert!(
        private_pull_applied_in(&tx, &binding.binding_id, 1)
            .await
            .unwrap()
            .is_empty()
    );
    tx.commit().await.unwrap();
}
