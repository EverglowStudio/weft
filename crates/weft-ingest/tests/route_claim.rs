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
