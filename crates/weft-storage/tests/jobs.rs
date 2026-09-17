#![cfg(not(target_arch = "wasm32"))]

use std::time::Duration;
use weft_storage::{Store, jobs::*};

fn request(namespace: &str, command: &str, target: &str) -> SubmitJob {
    SubmitJob {
        namespace: namespace.into(),
        command_id: command.into(),
        target_node: target.into(),
        steps: 2,
        step_ms: 10,
    }
}

async fn pair() -> (tempfile::TempDir, String, Store, Store) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("jobs.db").display());
    let one = Store::open(&url).await.unwrap();
    let two = Store::open(&url).await.unwrap();
    (dir, url, one, two)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_concurrent_open_preserves_existing_schema_and_job_receipt() {
    let (_dir, url, one, two) = pair().await;
    let expected_node = one.jobs().node_id().await.unwrap();
    let submitted = request("bootstrap", "accepted", &expected_node);
    let receipt = one.jobs().submit(submitted.clone()).await.unwrap();
    two.close().await.unwrap();
    // Test concurrent open independently, without starting the Runtime, so initialization errors are not mistaken for claim contention.
    for _ in 0..8 {
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let mut opening = Vec::new();
        for _ in 0..2 {
            let url = url.clone();
            let barrier = barrier.clone();
            opening.push(tokio::spawn(async move {
                barrier.wait().await;
                Store::open(&url).await
            }));
        }
        for opened in opening {
            let store = opened.await.unwrap().expect("concurrent SQLite bootstrap");
            assert_eq!(store.jobs().node_id().await.unwrap(), expected_node);
            assert_eq!(
                store.jobs().submit(submitted.clone()).await.unwrap(),
                receipt
            );
            store.close().await.unwrap();
        }
    }
    one.close().await.unwrap();
}

async fn contention_contract(one: &Store, two: &Store, ns: &str) {
    let a = one.jobs();
    let b = two.jobs();
    assert_eq!(a.node_id().await.unwrap(), b.node_id().await.unwrap());
    // Distinct target per fixture avoids claiming unrelated PG fixture jobs.
    let target = format!("{ns}-target");
    let job = request(ns, "one", &target);
    let (left, right) = tokio::join!(a.submit(job.clone()), b.submit(job.clone()));
    assert_eq!(left.unwrap(), right.unwrap());
    let mut conflict = job.clone();
    conflict.step_ms += 1;
    assert_eq!(b.submit(conflict).await.unwrap_err(), JobError::Conflict);
    assert!(a.claim("wrong-target", "a", 1000).await.unwrap().is_none());
    let (left, right) = tokio::join!(a.claim(&target, "a", 1000), b.claim(&target, "b", 1000));
    let left = left.unwrap();
    let right = right.unwrap();
    assert_ne!(left.is_some(), right.is_some(), "one active claim only");
    let claim = left.or(right).unwrap();
    assert_eq!(claim.snapshot().attempt, 1);
    assert_eq!(claim.snapshot().fencing_token, 1);
    // Capability may be used through another connection to the same database.
    b.advance(&claim, 0).await.unwrap();
    assert_eq!(a.advance(&claim, 0).await.unwrap_err(), JobError::LeaseLost);
    a.advance(&claim, 1).await.unwrap();
    let key = job.key();
    let (cancel, complete) = tokio::join!(a.cancel(&key), b.complete(&claim));
    let cancelled = cancel.unwrap();
    let finished = complete.unwrap();
    assert!(matches!(
        cancelled.state,
        JobState::CancelRequested | JobState::Completed
    ));
    assert!(matches!(
        finished.state,
        JobState::Cancelled | JobState::Completed
    ));
    let terminal = a.query(&job.key()).await.unwrap().unwrap();
    assert_eq!(terminal, finished);
    assert_eq!(b.cancel(&job.key()).await.unwrap(), terminal);
    assert_eq!(a.submit(job.clone()).await.unwrap(), terminal);
    assert_eq!(
        a.heartbeat(&claim, 1000).await.unwrap_err(),
        JobError::LeaseLost
    );
    assert_eq!(
        a.fail(&claim, JobFailure::Execution).await.unwrap_err(),
        JobError::LeaseLost
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_independent_pools_claim_idempotency_and_cancel_complete_race() {
    let (_dir, _url, one, two) = pair().await;
    for i in 0..12 {
        contention_contract(&one, &two, &format!("race-{i}")).await;
    }
    one.close().await.unwrap();
    two.close().await.unwrap();
}

async fn recovery_contract(one: &Store, two: &Store, ns: &str) {
    let a = one.jobs();
    let b = two.jobs();
    let target = format!("{ns}-target");
    let job = request(ns, "recover", &target);
    a.submit(job.clone()).await.unwrap();
    let old = a.claim(&target, "old", 100).await.unwrap().unwrap();
    a.advance(&old, 0).await.unwrap();
    tokio::time::sleep(Duration::from_millis(160)).await;
    // An expired owner loses writes even before another process reclaims it.
    assert_eq!(
        a.heartbeat(&old, 1000).await.unwrap_err(),
        JobError::LeaseLost
    );
    assert_eq!(a.advance(&old, 1).await.unwrap_err(), JobError::LeaseLost);
    let current = b.claim(&target, "new", 1000).await.unwrap().unwrap();
    assert_eq!(current.snapshot().attempt, 2);
    assert_eq!(current.snapshot().fencing_token, 2);
    assert_eq!(current.snapshot().completed_steps, 1);
    assert_eq!(a.complete(&old).await.unwrap_err(), JobError::LeaseLost);
    assert_eq!(
        a.fail(&old, JobFailure::Execution).await.unwrap_err(),
        JobError::LeaseLost
    );
    b.advance(&current, 1).await.unwrap();
    let done = b.complete(&current).await.unwrap();
    assert_eq!(done.state, JobState::Completed);
    assert_eq!(done.result.unwrap().completed_steps, 2);

    let cancelled = request(ns, "cancel-expired", &target);
    a.submit(cancelled.clone()).await.unwrap();
    let old = a.claim(&target, "old", 100).await.unwrap().unwrap();
    assert_eq!(
        a.cancel(&cancelled.key()).await.unwrap().state,
        JobState::CancelRequested
    );
    tokio::time::sleep(Duration::from_millis(160)).await;
    let current = b.claim(&target, "new", 1000).await.unwrap().unwrap();
    assert_eq!(current.snapshot().state, JobState::CancelRequested);
    assert_eq!(
        b.complete(&current).await.unwrap().state,
        JobState::Cancelled
    );
    assert_eq!(a.complete(&old).await.unwrap_err(), JobError::LeaseLost);
}

#[tokio::test]
async fn sqlite_lease_recovery_rejects_every_old_fence_write() {
    let (_dir, _url, one, two) = pair().await;
    recovery_contract(&one, &two, "lease").await;
    one.close().await.unwrap();
    two.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_restart_keeps_pending_progress_terminal_receipts_and_node_id() {
    let (dir, url, one, two) = pair().await;
    let jobs = one.jobs();
    let node = jobs.node_id().await.unwrap();
    let progress = request("restart", "progress", &node);
    let pending = request("restart", "pending", &node);
    jobs.submit(progress.clone()).await.unwrap();
    let claim = jobs.claim(&node, "before", 100).await.unwrap().unwrap();
    jobs.advance(&claim, 0).await.unwrap();
    jobs.submit(pending.clone()).await.unwrap();
    drop(jobs);
    one.close().await.unwrap();
    two.close().await.unwrap();
    tokio::time::sleep(Duration::from_millis(160)).await;
    let reopened = Store::open(&url).await.unwrap();
    let jobs = reopened.jobs();
    assert_eq!(jobs.node_id().await.unwrap(), node);
    assert_eq!(
        jobs.query(&progress.key())
            .await
            .unwrap()
            .unwrap()
            .completed_steps,
        1
    );
    assert_eq!(
        jobs.query(&pending.key()).await.unwrap().unwrap().state,
        JobState::Pending
    );
    // Resolve pending so recovery candidate is deterministic.
    assert_eq!(
        jobs.cancel(&pending.key()).await.unwrap().state,
        JobState::Cancelled
    );
    let recovered = jobs.claim(&node, "after", 1000).await.unwrap().unwrap();
    assert_eq!(recovered.snapshot().key, progress.key());
    jobs.advance(&recovered, 1).await.unwrap();
    let terminal = jobs.complete(&recovered).await.unwrap();
    drop(jobs);
    reopened.close().await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(reopened.jobs().submit(progress).await.unwrap(), terminal);
    reopened.close().await.unwrap();
    drop(dir);
}

#[tokio::test]
async fn sqlite_local_clone_notifications_follow_commits_and_subscription_capacity_is_reclaimed() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let jobs = store.jobs();
    let clone = jobs.clone();
    let mut changes = jobs.subscribe().unwrap();
    let job = request("notify", "job", "node");
    assert!(jobs.query(&job.key()).await.unwrap().is_none());
    clone.submit(job.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), changes.changed())
        .await
        .unwrap();
    assert_eq!(
        jobs.query(&job.key()).await.unwrap().unwrap().state,
        JobState::Pending
    );
    let mut conflict = job.clone();
    conflict.steps += 1;
    assert_eq!(
        clone.submit(conflict).await.unwrap_err(),
        JobError::Conflict
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), changes.changed())
            .await
            .is_err()
    );
    let claim = clone.claim("node", "worker", 1000).await.unwrap().unwrap();
    changes.changed().await;
    clone.advance(&claim, 0).await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), changes.changed())
        .await
        .unwrap();
    clone.cancel(&job.key()).await.unwrap();
    changes.changed().await;
    clone.complete(&claim).await.unwrap();
    changes.changed().await;
    let subscriptions = (0..63)
        .map(|_| jobs.subscribe().unwrap())
        .collect::<Vec<_>>();
    assert!(matches!(
        jobs.subscribe(),
        Err(JobError::SubscriptionCapacity)
    ));
    drop(subscriptions);
    assert!(jobs.subscribe().is_ok());
    drop(clone);
    drop(jobs);
    drop(changes);
    store.close().await.unwrap();
}

#[tokio::test]
async fn request_bounds_pagination_and_failure_are_persistent() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let jobs = store.jobs();
    for (steps, ms) in [(0, 1), (1, 0), (1001, 1), (1, 1001), (1000, 61)] {
        let mut job = request("bounds", "bad", "node");
        job.steps = steps;
        job.step_ms = ms;
        assert_eq!(
            jobs.submit(job).await.unwrap_err(),
            JobError::InvalidRequest
        );
    }
    for id in ["a", "b", "c"] {
        jobs.submit(request("bounds", id, "node")).await.unwrap();
    }
    assert_eq!(jobs.list("bounds", None, 2).await.unwrap().len(), 2);
    let tail = jobs.list("bounds", Some("b"), 2).await.unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].key.command_id, "c");
    assert_eq!(
        jobs.list("bounds", None, 65).await.unwrap_err(),
        JobError::InvalidRequest
    );
    let claim = jobs.claim("node", "worker", 1000).await.unwrap().unwrap();
    assert_eq!(
        jobs.complete(&claim).await.unwrap_err(),
        JobError::LeaseLost
    );
    let failed = jobs.fail(&claim, JobFailure::Execution).await.unwrap();
    assert_eq!(failed.state, JobState::Failed);
    assert_eq!(failed.failure, Some(JobFailure::Execution));
    assert_eq!(jobs.cancel(&failed.key).await.unwrap(), failed);
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn capacity_is_global_bounded_and_duplicate_receipts_survive_full_capacity() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let jobs = store.jobs();
    for i in 0..MAX_JOBS {
        jobs.submit(request("capacity", &format!("{i:04}"), "node"))
            .await
            .unwrap();
    }
    assert_eq!(
        jobs.submit(request("other", "extra", "node"))
            .await
            .unwrap_err(),
        JobError::Capacity
    );
    assert!(
        jobs.submit(request("capacity", "0000", "node"))
            .await
            .is_ok()
    );
    let key = request("capacity", "0000", "node").key();
    jobs.cancel(&key).await.unwrap();
    assert_eq!(
        jobs.submit(request("other", "extra", "node"))
            .await
            .unwrap_err(),
        JobError::Capacity
    );
    drop(jobs);
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_two_pools_contention_recovery_and_committed_invalidation() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    Store::migrate(&url).await.unwrap();
    let one = Store::open(&url).await.unwrap();
    let two = Store::open(&url).await.unwrap();
    let ns = uuid::Uuid::new_v4().to_string();
    contention_contract(&one, &two, &ns).await;
    recovery_contract(&one, &two, &format!("{ns}-recover")).await;
    let a = one.jobs();
    let b = two.jobs();
    let mut notifications = b.changes().await.unwrap();
    let job = request(&ns, "notification", "notification-node");
    assert!(b.query(&job.key()).await.unwrap().is_none());
    a.submit(job.clone()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), notifications.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        b.query(&job.key()).await.unwrap().unwrap().state,
        JobState::Pending
    );
    drop(notifications);
    drop(a);
    drop(b);
    one.close().await.unwrap();
    two.close().await.unwrap();
}
