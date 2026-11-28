#![cfg(not(target_arch = "wasm32"))]
//! Durable scheduling primitives, independently of any provider implementation.
#[path = "support/store.rs"]
mod fixture_store;
use weft_ingest::jobs::*;
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn request(store: &Store) -> SubmitJob {
    let id = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "durable-contract".into(),
            command_id: id.clone(),
        },
        publication_scope: id.clone(),
        incremental: None,
        expected_root: None,
        target_node: store.identity().await.unwrap(),
        plugin_id: "fixture".into(),
        artifact: "v1".into(),
        space: ItemSpaceKey {
            app_id: "not-trove".into(),
            workspace_id: id,
        },
        parent_item_id: None,
        source: "root".into(),
        name: "Imported".into(),
        max_file_bytes: 1024,
    }
}

async fn expire(store: &Store, key: &JobKey) {
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("lease_until_ms"), 0_i64)
                .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id)),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn immutable_request_and_attempt_survive_reopen_without_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("jobs.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    let first = jobs
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        jobs.submit(request.clone())
            .await
            .unwrap()
            .into_full()
            .unwrap(),
        first
    );
    let mut conflict = request.clone();
    conflict.source = "changed".into();
    assert!(matches!(
        jobs.submit(conflict).await,
        Err(JobError::Conflict)
    ));
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker-1", 10_000)
        .await
        .unwrap();
    assert_eq!(claim.snapshot().attempt, 1);
    jobs.pause(&claim).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    assert_eq!(
        jobs.query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        JobState::Paused
    );
    let next = jobs
        .claim(&request.key, &request.target_node, "worker-2", 10_000)
        .await
        .unwrap();
    assert_eq!(next.snapshot().attempt, 2);
    let tx = jobs.begin().await.unwrap();
    assert!(matches!(
        jobs.guard_in_transaction(&tx, &claim).await,
        Err(JobError::LeaseLost)
    ));
    tx.rollback().await.unwrap();
    assert_eq!(
        jobs.submit(request)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .attempt,
        2
    );
    drop(jobs);
    store.close().await.unwrap();
}

async fn expired_and_withdrawn_claims(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    jobs.submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let old = jobs
        .claim(&request.key, &request.target_node, "worker-old", 10_000)
        .await
        .unwrap();
    assert!(matches!(
        jobs.claim(&request.key, "other-node", "worker", 10_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs.claim(&request.key, &request.target_node, "other-worker", 10_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    expire(&store, &request.key).await;
    let tx = jobs.begin().await.unwrap();
    assert!(matches!(
        jobs.guard_in_transaction(&tx, &old).await,
        Err(JobError::LeaseLost)
    ));
    tx.rollback().await.unwrap();
    assert!(matches!(
        jobs.heartbeat(&old, 10_000).await,
        Err(JobError::LeaseLost)
    ));
    let current = jobs
        .claim(&request.key, &request.target_node, "worker-current", 10_000)
        .await
        .unwrap();
    assert_eq!(current.snapshot().attempt, old.snapshot().attempt + 1);
    let root = SourceTarget {
        id: "root".into(),
        name: "root".into(),
        version: "v1".into(),
        size: None,
        public_metadata: Vec::new(),
        directory: true,
    };
    assert!(matches!(
        jobs.record_root(&old, root.clone()).await,
        Err(JobError::LeaseLost)
    ));
    jobs.record_root(&current, root.clone()).await.unwrap();
    assert_eq!(
        jobs.cancel(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        JobState::Cancelled
    );
    assert!(matches!(
        jobs.record_root(&current, root).await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs.complete(&current).await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs.claim(&request.key, &request.target_node, "worker", 10_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert_eq!(jobs.targets(&request.key, "", 128).await.unwrap().len(), 1);
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_expired_and_withdrawn_claims_cannot_write_frontier_or_results() {
    expired_and_withdrawn_claims("sqlite::memory:").await;
}

#[tokio::test]
async fn source_pinning_and_complete_gate_are_durable() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    jobs.submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 10_000)
        .await
        .unwrap();
    assert!(matches!(
        jobs.complete(&claim).await,
        Err(JobError::Invalid(_))
    ));
    let source = SourceTarget {
        id: "a".into(),
        name: "a".into(),
        version: "v1".into(),
        size: Some(10),
        public_metadata: Vec::new(),
        directory: false,
    };
    let target = jobs.record_root(&claim, source.clone()).await.unwrap();
    jobs.resolved(&claim, &target.key, source.clone())
        .await
        .unwrap();
    let mut changed = source.clone();
    changed.version = "v2".into();
    assert!(matches!(
        jobs.resolved(&claim, &target.key, changed).await,
        Err(JobError::SourceChanged)
    ));
    let before_rejection = jobs.query(&request.key).await.unwrap();
    for size in [1025, i64::MAX as u64] {
        let mut oversized = source.clone();
        oversized.size = Some(size);
        assert!(matches!(
            jobs.resolved(&claim, &target.key, oversized).await,
            Err(JobError::FileSizeLimit { observed, limit })
                if observed == size && limit == request.max_file_bytes
        ));
        assert_eq!(
            jobs.target(&request.key, &target.key).await.unwrap().source,
            source
        );
        assert_eq!(jobs.query(&request.key).await.unwrap(), before_rejection);
    }
    let mut changed = source.clone();
    changed.size = Some(11);
    assert!(matches!(
        jobs.resolved(&claim, &target.key, changed).await,
        Err(JobError::SourceChanged)
    ));
    assert_eq!(
        jobs.target(&request.key, &target.key).await.unwrap().source,
        source
    );
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    let intent = Some(ItemFile {
        hash: "a".repeat(64),
        size: 10,
        media_type: "application/octet-stream".into(),
    });
    assert!(matches!(
        jobs.prepare(&claim, &target.key, intent).await,
        Err(JobError::Invalid(_))
    ));
    assert!(matches!(
        jobs.complete(&claim).await,
        Err(JobError::Invalid(_))
    ));
    drop(jobs);
    store.close().await.unwrap();
}

async fn discovery_pages(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let mut request = request(&store).await;
    request.incremental = Some(IncrementalDiscovery::Backfill {
        after: vec![1],
        through: vec![9],
    });
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "page-worker", 60_000)
        .await
        .unwrap();
    let root = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                version: "v1".into(),
                size: None,
                public_metadata: Vec::new(),
                directory: true,
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(&store, &claim, &root.key)
        .await
        .unwrap();
    let file = |id: &str| SourceTarget {
        id: id.into(),
        name: id.into(),
        version: "v1".into(),
        size: Some(17),
        public_metadata: Vec::new(),
        directory: false,
    };
    let first = file("one");
    let second = file("two");
    let third = file("three");
    let initial = [second.clone(), first.clone(), second.clone()];
    let added = jobs
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[1],
                targets: &initial,
                confirmed_skips: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        added.iter().map(|t| &t.source).collect::<Vec<_>>(),
        [&second, &first]
    );
    let before = jobs.query_with_transfer(&request.key).await.unwrap();
    assert_eq!((before.1.files_known, before.1.known_bytes), (2, 34));
    let saved = before.0.clone().into_full().unwrap();
    assert_eq!(
        (saved.confirmed_skips, saved.candidate_checkpoint),
        (2, None)
    );
    assert!(
        jobs.record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                next_cursor: &[1],
                targets: &initial,
                confirmed_skips: 2,
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert!(
        jobs.record_page(
            &claim,
            &root.key,
            &[1],
            DiscoveryPage {
                next_cursor: &[2],
                candidate_checkpoint: &[9],
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert!(jobs.pending_projections(&request.key, "", 1).await.is_err());
    for conflict in [
        SourceTarget {
            version: "v2".into(),
            ..first.clone()
        },
        SourceTarget {
            name: "renamed".into(),
            ..first.clone()
        },
        SourceTarget {
            size: Some(19),
            ..third.clone()
        },
    ] {
        assert!(matches!(
            jobs.record_page(
                &claim,
                &root.key,
                &[1],
                DiscoveryPage {
                    targets: &[third.clone(), conflict],
                    candidate_checkpoint: &[9],
                    confirmed_skips: 5,
                    ..Default::default()
                }
            )
            .await,
            Err(JobError::SourceChanged)
        ));
        assert_eq!(
            jobs.query_with_transfer(&request.key).await.unwrap(),
            before
        );
        assert_eq!(
            jobs.target(&request.key, &root.key).await.unwrap().cursor,
            [1]
        );
        assert!(matches!(
            jobs.target(&request.key, &third.key()).await,
            Err(JobError::NotFound)
        ));
    }
    let added = jobs
        .record_page(
            &claim,
            &root.key,
            &[1],
            DiscoveryPage {
                targets: &[first, third.clone()],
                candidate_checkpoint: &[9],
                confirmed_skips: 5,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        added.into_iter().map(|t| t.source).collect::<Vec<_>>(),
        [third]
    );
    let (job, transfer) = jobs.query_with_transfer(&request.key).await.unwrap();
    let job = job.into_full().unwrap();
    assert_eq!(
        (job.targets, job.confirmed_skips, job.candidate_checkpoint),
        (4, 7, Some(vec![9]))
    );
    assert!(
        jobs.record_page(
            &claim,
            &root.key,
            &[1],
            DiscoveryPage {
                candidate_checkpoint: &[9],
                confirmed_skips: 5,
                ..Default::default()
            }
        )
        .await
        .is_err()
    );
    assert_eq!(
        (
            transfer.files_known,
            transfer.known_bytes,
            transfer.directories_pending
        ),
        (3, 51, 0)
    );
    store.close().await.unwrap();
}

async fn replay_large_control_frame(metadata_sizes: &[usize], candidate_bytes: usize) {
    use weft_plugin_sdk::{
        DiscoverRequest, DiscoveryFrame, DiscoveryValidator, Invocation, Target,
    };
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("control.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let mut request = request(&store).await;
    request.incremental = Some(IncrementalDiscovery::Initial);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    let directory = |id: &str, metadata: usize| SourceTarget {
        id: id.into(),
        name: id.into(),
        version: "v1".into(),
        directory: true,
        size: None,
        public_metadata: vec![0xff; metadata],
    };
    let root = jobs
        .record_root(&claim, directory("root", 0))
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    publish_job_target(&store, &claim, &root.key).await.unwrap();
    let sources: Vec<_> = metadata_sizes
        .iter()
        .enumerate()
        .map(|(i, size)| directory(&format!("entry-{i}"), *size))
        .collect();
    let candidate = vec![0xff; candidate_bytes];
    let wire = |source: &SourceTarget| Target {
        id: source.id.clone(),
        display_name: source.name.clone(),
        directory: true,
        version: source.version.clone(),
        public_metadata: source.public_metadata.clone(),
        ..Default::default()
    };
    let invocation = Invocation {
        request_id: "large-controls".into(),
        attempt: 1,
        ..Default::default()
    };
    let mut validator = DiscoveryValidator::new(&DiscoverRequest {
        invocation: Some(invocation.clone()).into(),
        incremental: Some(Default::default()).into(),
        target: "root".into(),
        page_size: MAX_PAGE,
        ..Default::default()
    })
    .unwrap();
    validator
        .accept(&DiscoveryFrame {
            invocation: Some(invocation).into(),
            entry: Some(wire(&root.source)).into(),
            targets: sources.iter().map(wire).collect(),
            candidate_checkpoint: candidate.clone(),
            r#final: true,
            sequence: 1,
            confirmed_skips: 7,
            ..Default::default()
        })
        .unwrap();
    let children = jobs
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                targets: &sources,
                candidate_checkpoint: &candidate,
                confirmed_skips: 7,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(children.len(), sources.len());
    for (child, source) in children.iter().zip(&sources) {
        assert_eq!(
            jobs.target(&request.key, &child.key).await.unwrap().source,
            *source
        );
        jobs.pin_publication(&claim, &child.key).await.unwrap();
        jobs.prepare(&claim, &child.key, None).await.unwrap();
        publish_job_target(&store, &claim, &child.key)
            .await
            .unwrap();
        jobs.record_page(&claim, &child.key, &[], DiscoveryPage::default())
            .await
            .unwrap();
    }
    let completed = jobs.complete(&claim).await.unwrap();
    assert_eq!(completed.candidate_checkpoint.as_ref(), Some(&candidate));
    let receipt = jobs.compact_completed(&request.key).await.unwrap();
    assert_eq!(receipt.candidate_checkpoint.as_ref(), Some(&candidate));
    assert_eq!(receipt.confirmed_skips, 7);
    drop(jobs);
    store.close().await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    assert_eq!(
        jobs.submit(request.clone()).await.unwrap(),
        JobRecord::Compacted(receipt)
    );
    request.key.command_id = uuid::Uuid::now_v7().to_string();
    request.incremental = Some(IncrementalDiscovery::Checkpoint(candidate));
    jobs.submit(request.clone()).await.unwrap();
    assert_eq!(
        jobs.query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .request,
        request
    );
    fixture_store::check(store.connection()).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn large_control_page_keeps_public_metadata() {
    replay_large_control_frame(&[8 * 1024; 48], 300 * 1024).await;
}

#[tokio::test]
async fn large_control_checkpoint_survives_completion_compaction_and_new_submission() {
    replay_large_control_frame(&[], MAX_CONTROL_BYTES - 256).await;
}

#[tokio::test]
async fn large_control_target_fits_its_durable_source_and_publish_intent() {
    replay_large_control_frame(&[MAX_CONTROL_BYTES - 512], 1).await;
}

#[tokio::test]
async fn sqlite_discovery_pages_only_enqueue_new_targets_and_rollback_changed_sources() {
    discovery_pages("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_discovery_pages_only_enqueue_new_targets_and_rollback_changed_sources() {
    discovery_pages(&postgres_url().await).await;
}

async fn guard_holds_until_transaction_finishes(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let other = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let cancelling = JobStore::new(&other);
    let request = request(&store).await;
    jobs.submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "publisher", 10_000)
        .await
        .unwrap();
    let tx = jobs.begin().await.unwrap();
    jobs.guard_in_transaction(&tx, &claim).await.unwrap();
    let key = request.key.clone();
    let mut cancel = tokio::spawn(async move { cancelling.cancel(&key).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), &mut cancel)
            .await
            .is_err()
    );
    // Rollback represents a failed Item publication. It releases the exact
    // claim lock on which the competing durable withdrawal is waiting.
    tx.rollback().await.unwrap();
    assert_eq!(cancel.await.unwrap().unwrap().state(), JobState::Cancelled);
    let tx = jobs.begin().await.unwrap();
    assert!(matches!(
        jobs.guard_in_transaction(&tx, &claim).await,
        Err(JobError::LeaseLost)
    ));
    tx.rollback().await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
    other.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_claim_lock_serializes_withdrawal_through_outer_rollback() {
    let directory = tempfile::tempdir().unwrap();
    guard_holds_until_transaction_finishes(&format!(
        "sqlite:{}",
        directory.path().join("locking.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
async fn postgres_url() -> String {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    fixture_store::migrate(&url).await.unwrap();
    url
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_expired_and_withdrawn_claims_cannot_write_frontier_or_results() {
    expired_and_withdrawn_claims(&postgres_url().await).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_inspected_claim_rejects_a_job_failed_by_its_worker_after_inspection() {
    let url = postgres_url().await;
    let first = fixture_store::open(&url).await.unwrap();
    let second = Store::open_existing(&url).await.unwrap();
    let worker = JobStore::new(&first);
    let pull = JobStore::new(&second);
    let request = request(&first).await;
    let key = &request.key;
    let node = &request.target_node;
    worker.submit(request.clone()).await.unwrap();
    let claim = worker.claim(key, node, "original", 60_000).await.unwrap();
    let (record, _, inspection) = pull.query_for_claim(key).await.unwrap();
    let observed = record.into_full().unwrap();
    assert_eq!(observed.state, JobState::Running);
    assert!(!observed.paused_by_user);

    let failure = JobFailure {
        kind: FailureKind::Provider,
        operation: "read".into(),
        detail: "provider stopped".into(),
    };
    let failed = worker.fail(&claim, failure.clone()).await.unwrap();
    assert_eq!(failed.state, JobState::Failed);
    assert_eq!(failed.failure, Some(failure));
    assert!(failed.revision > observed.revision);
    assert!(matches!(
        pull.claim_inspected(inspection, node, "automatic", 60_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert_eq!(pull.query(key).await.unwrap().into_full().unwrap(), failed);
    let explicit = pull.claim(key, node, "explicit", 60_000).await.unwrap();
    assert_eq!(explicit.snapshot().state, JobState::Running);
    assert_eq!(explicit.snapshot().attempt, failed.attempt + 1);
    first.close().await.unwrap();
    second.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_claim_lock_serializes_withdrawal_through_outer_rollback() {
    guard_holds_until_transaction_finishes(&postgres_url().await).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_claim_expiring_while_waiting_for_a_row_lock_is_rejected() {
    use std::time::Duration;
    use weft_storage::sea_orm::TransactionTrait;

    let store = fixture_store::open(&postgres_url().await).await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    jobs.submit(request.clone()).await.unwrap();
    let lease_ms = 3_000;
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", lease_ms)
        .await
        .unwrap();
    let held = store.connection().begin().await.unwrap();
    jobs.guard_in_transaction(&held, &claim).await.unwrap();
    let waiter = store.connection().begin().await.unwrap();
    {
        let guard = jobs.guard_in_transaction(&waiter, &claim);
        tokio::pin!(guard);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut guard)
                .await
                .is_err()
        );
        // The blocking transaction changes no data. Its unlock must still
        // cause the waiter to evaluate the lease against the current clock.
        tokio::time::sleep(Duration::from_millis(u64::from(lease_ms))).await;
        held.commit().await.unwrap();
        assert!(matches!(guard.await, Err(JobError::LeaseLost)));
    }
    waiter.rollback().await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_heartbeat_and_progress_commit_during_file_lifecycle_fence() {
    use std::time::{Duration, Instant};
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    fixture_store::migrate(&url).await.unwrap();
    let store = fixture_store::open(&url).await.unwrap();
    let request = request(&store).await;
    let jobs = JobStore::new(&store);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 20_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "root".into(),
                name: "file".into(),
                version: "1".into(),
                size: Some(10),
                public_metadata: Vec::new(),
                directory: false,
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.start_staging(&claim, &target.key, "data.part")
        .await
        .unwrap();
    let fence = jobs.begin().await.unwrap();
    let started = Instant::now();
    let writes = tokio::time::timeout(Duration::from_secs(1), async {
        jobs.heartbeat(&claim, 20_000).await.unwrap();
        jobs.progress(&claim, &target.key, "data.part", 7)
            .await
            .unwrap();
    })
    .await;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    fence.rollback().await.unwrap();
    let target = jobs.target(&request.key, &target.key).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
    println!(
        "METADATA_FENCE heartbeat_and_progress_ms={elapsed_ms:.3} staged_bytes={}",
        target.staged_bytes
    );
    assert!(writes.is_ok());
    assert_eq!(target.staged_bytes, 7);
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_checkpoint_batch_isolates_conflicted_expired_and_locked_jobs() {
    use std::time::Duration;
    use weft_storage::sea_orm::TransactionTrait;

    let store = fixture_store::open(&postgres_url().await).await.unwrap();
    let jobs = JobStore::new(&store);
    let mut claims = Vec::new();
    let mut updates = Vec::new();
    for _ in 0..5 {
        let request = request(&store).await;
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "worker", 20_000)
            .await
            .unwrap();
        let target = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "root".into(),
                    name: "file".into(),
                    version: "1".into(),
                    size: Some(10),
                    public_metadata: Vec::new(),
                    directory: false,
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &target.key).await.unwrap();
        jobs.start_staging(&claim, &target.key, "data.part")
            .await
            .unwrap();
        claims.push(claim);
        updates.push(vec![TransferCheckpoint {
            target: target.key,
            stage: "data.part".into(),
            bytes: 7,
        }]);
    }
    let incorrect = TransferCheckpoint {
        target: updates[0][0].target.clone(),
        stage: "wrong.part".into(),
        bytes: 8,
    };
    updates[0].push(incorrect);
    expire(&store, &claims[1].snapshot().request.key).await;
    let held = store.connection().begin().await.unwrap();
    jobs.guard_in_transaction(&held, &claims[2]).await.unwrap();
    let mut changes = store.changes().await.unwrap();
    let writes: Vec<_> = claims
        .iter()
        .zip(&updates)
        .map(|(claim, updates)| JobCheckpoints {
            claim,
            updates,
            renew_ms: 60_000,
        })
        .collect();
    let results = tokio::time::timeout(Duration::from_secs(3), jobs.progress_for_jobs(&writes))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        results.as_slice(),
        [
            Some(Err(JobError::Conflict)),
            Some(Err(JobError::LeaseLost)),
            None,
            Some(Ok(())),
            Some(Ok(()))
        ]
    ));
    for (index, claim) in claims.iter().enumerate() {
        let key = &claim.snapshot().request.key;
        let (_, transfer) = jobs.query_with_transfer(key).await.unwrap();
        let target = jobs.target(key, &updates[index][0].target).await.unwrap();
        let expected = if index >= 3 { 7 } else { 0 };
        assert_eq!(
            (target.staged_bytes, transfer.bytes_done_total),
            (expected, expected)
        );
    }
    held.rollback().await.unwrap();
    jobs.progress_batch(&claims[2], &updates[2], Some(60_000))
        .await
        .unwrap();
    jobs.heartbeat(&claims[3], 60_000).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), changes.changed())
            .await
            .is_err()
    );
    jobs.cancel(&claims[3].snapshot().request.key)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), changes.changed())
        .await
        .unwrap()
        .unwrap();
    drop(changes);
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn job_schema_requires_current_version() {
    use weft_storage::{StoreError, sea_orm::Database};
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("jobs-schema.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    store.close().await.unwrap();

    let conn = Database::connect(&url).await.unwrap();
    let version: i32 = conn
        .query_one(
            Query::select()
                .column(Alias::new("schema_version"))
                .from(Alias::new("weft_ingest_quota"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "schema_version")
        .unwrap();
    assert_eq!(version, 8);

    for old_version in [3, 4, 5, 6, 7, 9] {
        conn.execute(
            Query::update()
                .table(Alias::new("weft_ingest_quota"))
                .value(Alias::new("schema_version"), old_version)
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
        assert!(matches!(
            fixture_store::open(&url).await,
            Err(StoreError::Schema)
        ));
        assert!(matches!(
            fixture_store::migrate(&url).await,
            Err(StoreError::Schema)
        ));
        let stored: i32 = conn
            .query_one(
                Query::select()
                    .column(Alias::new("schema_version"))
                    .from(Alias::new("weft_ingest_quota"))
                    .and_where(Expr::col(Alias::new("id")).eq(1)),
            )
            .await
            .unwrap()
            .unwrap()
            .try_get("", "schema_version")
            .unwrap();
        assert_eq!(stored, old_version);
    }
    conn.close().await.unwrap();
}
