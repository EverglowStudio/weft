use super::*;
use weft_storage::{StoreError, sea_orm::sea_query::Table};

async fn lease_window(store: &Store, key: &JobKey) -> (Option<i64>, Option<i64>) {
    let row = store
        .connection()
        .query_one(
            Query::select()
                .columns(["lease_started_ms", "lease_until_ms"])
                .from("weft_ingest_job")
                .and_where(Expr::col("namespace").eq(&key.namespace))
                .and_where(Expr::col("command_id").eq(&key.command_id)),
        )
        .await
        .unwrap()
        .unwrap();
    (
        row.try_get("", "lease_started_ms").unwrap(),
        row.try_get("", "lease_until_ms").unwrap(),
    )
}

async fn set_start(store: &Store, key: &JobKey, start: Option<i64>) {
    store
        .connection()
        .execute(
            Query::update()
                .table("weft_ingest_job")
                .value("lease_started_ms", start)
                .and_where(Expr::col("namespace").eq(&key.namespace))
                .and_where(Expr::col("command_id").eq(&key.command_id)),
        )
        .await
        .unwrap();
}

async fn claim_clock(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let other = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let peer = JobStore::new(&other);
    let request = request(&store).await;
    let (key, node) = (&request.key, request.target_node.as_str());
    jobs.submit(request.clone()).await.unwrap();
    assert_eq!(lease_window(&other, key).await, (None, None));

    let claim = match tokio::join!(
        jobs.claim(key, node, "first", 10_000),
        peer.claim(key, node, "second", 10_000)
    ) {
        (Ok(claim), Err(JobError::LeaseLost)) | (Err(JobError::LeaseLost), Ok(claim)) => claim,
        _ => panic!("exactly one worker must acquire the lease"),
    };
    assert_eq!(claim.snapshot().attempt, 1);
    let until = claim.snapshot().lease_until_ms.unwrap();
    let first_start = until - 10_000;
    assert_eq!(
        lease_window(&store, key).await,
        (Some(first_start), Some(until))
    );

    // Make a reset detectable even if both renewals land in the same millisecond.
    let started = first_start - 120_000;
    set_start(&store, key, Some(started)).await;
    assert!(matches!(
        jobs.claim(key, node, "duplicate", 60_000).await,
        Err(JobError::LeaseLost)
    ));
    assert_eq!(
        lease_window(&other, key).await,
        (Some(started), Some(until))
    );
    let rebound = peer.bind_lease(&claim.lease_proof()).await.unwrap();
    let heartbeat = peer.heartbeat(&rebound, 30_000).await.unwrap();
    let heartbeat_at = heartbeat.lease_until_ms.unwrap() - 30_000;
    assert!(heartbeat_at >= first_start);
    assert_eq!(
        lease_window(&store, key).await,
        (Some(started), heartbeat.lease_until_ms)
    );

    let file = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                version: "v1".into(),
                size: Some(10),
                directory: false,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &file.key).await.unwrap();
    jobs.start_staging(&claim, &file.key, "file.part")
        .await
        .unwrap();
    let update = TransferCheckpoint {
        target: file.key,
        stage: "file.part".into(),
        bytes: 5,
    };
    jobs.progress_batch(&claim, std::slice::from_ref(&update), Some(60_000))
        .await
        .unwrap();
    let (start, deadline) = lease_window(&other, key).await;
    assert_eq!(start, Some(started));
    let checkpoint_at = deadline.unwrap() - 60_000;
    assert!(checkpoint_at >= heartbeat_at);

    expire(&store, key).await;
    let (_, _, inspection) = peer.query_for_claim(key).await.unwrap();
    let next = peer
        .claim_inspected(inspection, node, "replacement", 60_000)
        .await
        .unwrap();
    assert_eq!(next.snapshot().attempt, 2);
    let until = next.snapshot().lease_until_ms.unwrap();
    let next_start = until - 60_000;
    let replacement = (Some(next_start), Some(until));
    // Both renewals must be based on the database clock between the two real claims.
    assert!(next_start >= checkpoint_at);
    assert_eq!(lease_window(&store, key).await, replacement);
    assert!(matches!(
        jobs.heartbeat(&claim, 10_000).await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs.progress_batch(&claim, &[update], Some(10_000)).await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(jobs.pause(&claim).await, Err(JobError::LeaseLost)));
    assert_eq!(lease_window(&store, key).await, replacement);
    jobs.cancel(key).await.unwrap();
    assert_eq!(lease_window(&other, key).await, (None, None));
    store.close().await.unwrap();
    other.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_claim_clock_survives_renewals_and_fences_late_writers() {
    let dir = tempfile::tempdir().unwrap();
    claim_clock(&format!("sqlite:{}", dir.path().join("lease.db").display())).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_claim_clock_survives_renewals_and_fences_late_writers() {
    claim_clock(&postgres_url().await).await;
}

#[tokio::test]
async fn missing_or_malformed_lease_start_is_rejected_without_repair() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    let key = &request.key;
    jobs.submit(request.clone()).await.unwrap();
    set_start(&store, key, Some(1)).await;
    assert!(matches!(jobs.query(key).await, Err(JobError::Schema)));
    set_start(&store, key, None).await;
    jobs.claim(key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    for invalid in [None, Some(-1)] {
        set_start(&store, key, invalid).await;
        assert!(matches!(jobs.query(key).await, Err(JobError::Schema)));
        assert!(matches!(
            recover_offline_job_claims(&store, None, 1).await,
            Err(JobError::Schema)
        ));
        assert_eq!(lease_window(&store, key).await.0, invalid);
    }
    let db = store.connection();
    db.execute(
        Table::alter()
            .table("weft_ingest_job")
            .drop_column("lease_started_ms"),
    )
    .await
    .unwrap();
    assert!(matches!(
        JobStore::ensure_schema(db).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(
        JobStore::validate_schema(db).await,
        Err(StoreError::Schema)
    ));
    store.close().await.unwrap();
}
