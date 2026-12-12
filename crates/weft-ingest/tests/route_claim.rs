#![cfg(not(target_arch = "wasm32"))]

use weft_route::RouteStore;
#[path = "support/store.rs"]
mod fixture_store;
use std::time::Duration;
use weft_ingest::jobs::JobStore;
use weft_route::RouteStoreError;
use weft_storage::Store;

#[tokio::test]
async fn sqlite_route_claim_waits_for_writer_and_preserves_attempt_fence() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("routes.sqlite").display()
    );
    let writer = fixture_store::open(&url).await.unwrap();
    weft_route::ensure_schema(writer.connection())
        .await
        .unwrap();
    let claimant = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&writer);
    let mut observations = Vec::new();
    for next in [1, 2] {
        // A real `weft-ingest` write transaction occupies the other pool before route admission.
        let transaction = jobs.begin().await.unwrap();
        let claim = claimant.route_claim_attempt("provider", "request", next);
        tokio::pin!(claim);
        let early = tokio::time::timeout(Duration::from_millis(250), &mut claim).await;
        let waited = early.is_err();
        transaction.rollback().await.unwrap();
        let result = match early {
            Ok(result) => result,
            Err(_) => tokio::time::timeout(Duration::from_secs(5), &mut claim)
                .await
                .expect("route admission did not finish after the writer released"),
        };
        observations.push((next, waited, result));
    }
    claimant.close().await.unwrap();
    writer.close().await.unwrap();
    for (next, waited, result) in observations {
        assert!(
            waited,
            "attempt {next} returned while the writer held its transaction: {result:?}"
        );
        assert_eq!(result, Ok(()));
    }
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(
        reopened.route_claim_attempt("provider", "request", 2).await,
        Err(RouteStoreError::StaleAttempt)
    );
    reopened
        .route_claim_attempt("provider", "request", 3)
        .await
        .unwrap();
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn claimable_route_attempts_keeps_active_and_retryable_jobs_only() {
    use weft_ingest::jobs::{FailureKind, JobFailure, JobKey, SubmitJob};
    use weft_storage::items::ItemSpaceKey;

    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    weft_route::ensure_schema(store.connection()).await.unwrap();
    let jobs = JobStore::new(&store);

    let make = |cmd: &str| SubmitJob {
        key: JobKey {
            namespace: "ns".into(),
            command_id: cmd.into(),
        },
        publication_scope: format!("scope-{cmd}"),
        target_node: "node-a".into(),
        plugin_id: "provider".into(),
        artifact: "bin".into(),
        space: ItemSpaceKey {
            app_id: "generic".into(),
            workspace_id: format!("ws-{cmd}"),
        },
        parent_item_id: None,
        source: format!("src-{cmd}"),
        incremental: None,
        expected_root: None,
        name: cmd.into(),
        max_file_bytes: 4096,
    };

    let pending = make("pending");
    let running = make("running");
    let failed_claimable = make("failed-claimable");
    let failed_archived = make("failed-archived");
    let cancelled = make("cancelled");
    for req in [
        &pending,
        &running,
        &failed_claimable,
        &failed_archived,
        &cancelled,
    ] {
        jobs.submit(req.clone()).await.unwrap();
    }

    let _run_claim = jobs
        .claim(&running.key, "node-a", "w1", 60_000)
        .await
        .unwrap();
    let fc_claim = jobs
        .claim(&failed_claimable.key, "node-a", "w1", 60_000)
        .await
        .unwrap();
    jobs.fail(
        &fc_claim,
        JobFailure {
            kind: FailureKind::Route,
            operation: "op".into(),
            detail: "retryable".into(),
        },
    )
    .await
    .unwrap();
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, &failed_archived.key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let fa_claim = jobs
        .claim(&failed_archived.key, "node-a", "w1", 60_000)
        .await
        .unwrap();
    jobs.fail(
        &fa_claim,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "op".into(),
            detail: "permanent".into(),
        },
    )
    .await
    .unwrap();
    let tx = jobs.begin().await.unwrap();
    JobStore::settle_unsuccessful_in_transaction(&tx, &failed_archived.key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    jobs.cancel(&cancelled.key).await.unwrap();

    let keep = jobs.claimable_route_attempts().await.unwrap();
    assert_eq!(keep.len(), 3);
    for expected in [&pending.key, &running.key, &failed_claimable.key] {
        assert!(keep.contains(&("provider".into(), expected.request_id().unwrap())));
    }
    for excluded in [&failed_archived.key, &cancelled.key] {
        assert!(!keep.contains(&("provider".into(), excluded.request_id().unwrap())));
    }
    store.close().await.unwrap();
}
