use super::*;
use weft_core::{
    files::{FileStore, FileUse},
    managed_files::ManagedFiles,
};

async fn verified_file(dir: &std::path::Path) -> (FileUse, ItemFile) {
    let source = dir.join("source");
    std::fs::write(&source, b"abc").unwrap();
    let cas = ManagedFiles::new(FileStore::open(dir.join("cas")).unwrap());
    let guard = cas.acquire_use().await.unwrap();
    let manifest = cas.import_file(source).await.unwrap();
    assert_eq!(
        std::fs::read(cas.ready_path(&manifest.hash).await.unwrap()).unwrap(),
        b"abc"
    );
    (
        guard,
        ItemFile {
            hash: manifest.hash,
            size: 3,
            media_type: "application/octet-stream".into(),
        },
    )
}

fn source(id: &str, directory: bool) -> SourceTarget {
    SourceTarget {
        id: id.into(),
        name: id.into(),
        version: "v1".into(),
        directory,
        size: (!directory).then_some(3),
        public_metadata: vec![],
    }
}

fn delivery(request: &SubmitJob, target: &TargetSnapshot, file: &ItemFile) -> FileDelivery {
    FileDelivery {
        command_id: uuid::Uuid::now_v7().to_string(),
        publication_scope: request.publication_scope.clone(),
        target_key: target.key.clone(),
        source_version: target.source.version.clone(),
        parent_item_id: target.parent_item_id.clone(),
        name: target.name.clone(),
        file: file.clone(),
    }
}

fn exhausted() -> JobFailure {
    JobFailure {
        kind: FailureKind::Provider,
        operation: "read".into(),
        detail: "unavailable".into(),
    }
}

#[tokio::test]
async fn sqlite_pull_defers_unresolved_file_exclusion_until_version_is_pinned() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let (request, claim, root) = incremental_root(&store, &jobs).await;
    let mut listed = source("removed", false);
    listed.version.clear();
    jobs.record_page(
        &claim,
        &root.key,
        &[],
        DiscoveryPage {
            targets: &[listed],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let proof = claim.lease_proof();
    let policy = TargetExclusion {
        identity: |_, source| {
            if source.version.is_empty() {
                return Err(JobError::Conflict);
            }
            Ok(Some(source.id.clone()))
        },
        excluded: |_, _, id| {
            Box::pin(async move {
                Ok((id == "removed").then_some(weft_plugin_sdk::SkipReason::Suppressed))
            })
        },
        reuse: None,
        before_publish: None,
    };
    let dispatch = jobs
        .bind_lease(&proof)
        .await
        .unwrap()
        .with_target_exclusion(policy);
    let file = jobs
        .pending_files(&request.key, "", 1)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(!jobs.exclude_if_needed(&dispatch, &file).await.unwrap());

    // A separate pull update pins a version but still has no public metadata.
    let update = jobs
        .bind_lease(&proof)
        .await
        .unwrap()
        .with_target_exclusion(policy);
    let pinned = jobs
        .resolved(&update, &file.key, source("removed", false))
        .await
        .unwrap();
    assert!(jobs.exclude_if_needed(&update, &pinned).await.unwrap());
    let skipped = jobs.target(&request.key, &file.key).await.unwrap();
    assert!(skipped.excluded && skipped.intent.is_none() && skipped.publication.is_none());
    assert!(
        jobs.pending_files(&request.key, "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    let done = jobs.complete_pull(&update).await.unwrap();
    assert_eq!((done.confirmed_skips, done.published_files), (1, 0));
    store.close().await.unwrap();
}

struct Pair {
    request: SubmitJob,
    claim: JobClaim,
    original: FileDelivery,
    ack: PublicationReceipt,
    late: FileDelivery,
}

async fn pair(store: &Store, jobs: &JobStore, file: &ItemFile, aliases: bool) -> Pair {
    let (request, claim, root) = incremental_root(store, jobs).await;
    let key = &request.key;
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut sources = vec![source("A", false), source("B", false)];
    if aliases {
        sources.push(source("directory", true));
    }
    let targets = jobs
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                targets: &sources,
                candidate_checkpoint: &[9],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let original = delivery(&request, &targets[0], file);
    let ack = publish_delivered_file(store, &claim.lease_proof(), &original)
        .await
        .unwrap();
    let late = delivery(&request, &targets[1], file);
    assert!(matches!(
        jobs.complete_pull(&claim).await,
        Err(JobError::Conflict)
    ));
    jobs.mark_target_failed(&claim, &late.target_key, exhausted())
        .await
        .unwrap();
    if aliases {
        let directory = &targets[2].key;
        assert!(matches!(
            jobs.complete_pull(&claim).await,
            Err(JobError::Conflict)
        ));
        jobs.pin_publication(&claim, directory).await.unwrap();
        jobs.prepare(&claim, directory, None).await.unwrap();
        publish_job_target(store, &claim, directory).await.unwrap();
        jobs.record_page(
            &claim,
            directory,
            &[],
            DiscoveryPage {
                targets: &sources[..2],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        // A has a real placement left to publish, even though B is exhausted.
        assert!(matches!(
            jobs.complete_pull(&claim).await,
            Err(JobError::Conflict)
        ));
        let edge = jobs.next_placement(key).await.unwrap().unwrap();
        assert_eq!(edge.target_key, original.target_key);
        publish_job_placement(store, &claim, &edge.parent_item_id, &edge.target_key)
            .await
            .unwrap();
        assert!(jobs.next_placement(key).await.unwrap().is_none());
    }
    Pair {
        request,
        claim,
        original,
        ack,
        late,
    }
}

enum Order {
    DeliverFirst,
    CompleteFirst,
    Concurrent,
}

async fn terminal_orders(url: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let (_guard, file) = verified_file(tmp.path()).await;
    let store = fixture_store::open(url).await.unwrap();
    let peer = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let finisher = JobStore::new(&peer);
    for order in [Order::DeliverFirst, Order::CompleteFirst, Order::Concurrent] {
        let case = pair(&store, &jobs, &file, !matches!(order, Order::Concurrent)).await;
        let proof = case.claim.lease_proof();
        let key = &case.request.key;
        let deliver = publish_delivered_file(&store, &proof, &case.late);
        let complete = finisher.complete_pull(&case.claim);
        let (delivered, ended) = match order {
            Order::DeliverFirst => {
                let result = deliver.await.unwrap();
                // B's newly actionable second placement appeared after the caller's drain.
                assert!(matches!(complete.await, Err(JobError::Conflict)));
                let edge = jobs.next_placement(key).await.unwrap().unwrap();
                assert_eq!(edge.target_key, case.late.target_key);
                publish_job_placement(&store, &case.claim, &edge.parent_item_id, &edge.target_key)
                    .await
                    .unwrap();
                (Ok(result), finisher.complete_pull(&case.claim).await)
            }
            Order::CompleteFirst => {
                let ended = complete.await;
                (deliver.await, ended)
            }
            Order::Concurrent => tokio::join!(deliver, complete),
        };
        let ended = ended.unwrap();
        let target = jobs.target(key, &case.late.target_key).await.unwrap();
        match delivered {
            Ok(ack) => {
                assert_eq!(
                    (ended.state, ended.published_files, ended.failure),
                    (JobState::Completed, 2, None)
                );
                assert_eq!(target.publication.as_ref(), Some(&ack));
                assert_eq!(
                    publish_delivered_file(&store, &proof, &case.late)
                        .await
                        .unwrap(),
                    ack
                );
            }
            Err(JobError::LeaseLost) => {
                assert_eq!(
                    (ended.state, ended.published_files, ended.failure),
                    (JobState::Failed, 1, Some(exhausted()))
                );
                assert_eq!(target.failure, Some(exhausted()));
                assert!(target.publication.is_none());
                assert!(matches!(
                    publish_delivered_file(&store, &proof, &case.late).await,
                    Err(JobError::LeaseLost)
                ));
            }
            other => panic!("unexpected delivery outcome: {other:?}"),
        }
        assert_eq!(
            publish_delivered_file(&store, &proof, &case.original)
                .await
                .unwrap(),
            case.ack
        );
    }
    fixture_store::check(store.connection()).await.unwrap();
    peer.close().await.unwrap();
    store.close().await.unwrap();
}

async fn settle(jobs: &JobStore, key: &JobKey) -> bool {
    let tx = jobs.begin().await.unwrap();
    let archived = JobStore::settle_unsuccessful_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    archived
}

async fn budget_and_replay(url: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let (_guard, file) = verified_file(tmp.path()).await;
    let store = fixture_store::open(url).await.unwrap();
    let budget = JobBudget::new(1).unwrap();
    let jobs = JobStore::with_budget(&store, budget);
    let case = pair(&store, &jobs, &file, false).await;
    let key = &case.request.key;
    let old = case.claim.lease_proof();
    let mut next = case.request.clone();
    next.key.command_id = uuid::Uuid::now_v7().to_string();

    let authentication = JobFailure {
        kind: FailureKind::Authentication,
        operation: "pull".into(),
        detail: "1".into(),
    };
    jobs.fail(&case.claim, authentication.clone())
        .await
        .unwrap();
    assert_eq!(
        jobs.query(key).await.unwrap().into_full().unwrap().failure,
        Some(authentication)
    );
    assert!(matches!(
        jobs.submit(next.clone()).await,
        Err(JobError::Capacity)
    ));
    let resumed = jobs
        .claim(key, &case.request.target_node, "refreshed", 60_000)
        .await
        .unwrap();
    assert_eq!(resumed.snapshot().attempt, 2);
    assert_eq!(
        jobs.pending_files(key, "", MAX_PAGE).await.unwrap().len(),
        1
    );
    jobs.mark_target_failed(&resumed, &case.late.target_key, exhausted())
        .await
        .unwrap();
    assert_eq!(
        jobs.complete_pull(&resumed).await.unwrap().state,
        JobState::Failed
    );
    let tx = jobs.begin().await.unwrap();
    assert!(matches!(
        JobStore::settle_unsuccessful_in_transaction(&tx, key).await,
        Err(JobError::Conflict)
    ));
    tx.rollback().await.unwrap();
    jobs.mark_projected(key, &case.original.target_key)
        .await
        .unwrap();
    let evidence = jobs.targets(key, "", MAX_PAGE).await.unwrap();
    let tx = jobs.begin().await.unwrap();
    assert!(
        JobStore::settle_unsuccessful_in_transaction(&tx, key)
            .await
            .unwrap()
    );
    JobStore::submit_in_transaction(&tx, &next, budget)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(matches!(
        jobs.submit(next.clone()).await,
        Err(JobError::Capacity)
    ));
    assert!(settle(&jobs, key).await);
    let frozen = jobs.query(key).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();

    let store = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::with_budget(&store, budget);
    fixture_store::check(store.connection()).await.unwrap();
    jobs.submit(next.clone()).await.unwrap();
    assert!(settle(&jobs, key).await);
    assert_eq!(jobs.submit(case.request.clone()).await.unwrap(), frozen);
    assert_eq!(jobs.cancel(key).await.unwrap(), frozen);
    assert_eq!(jobs.targets(key, "", MAX_PAGE).await.unwrap(), evidence);
    assert!(matches!(
        jobs.claim(key, &case.request.target_node, "stale", 60_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    let mut changed = case.request.clone();
    changed.name = "different".into();
    assert!(matches!(
        jobs.submit(changed).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        publish_delivered_file(&store, &old, &case.original)
            .await
            .unwrap(),
        case.ack
    );
    let changed = FileDelivery {
        name: "different".into(),
        ..case.original.clone()
    };
    assert!(matches!(
        publish_delivered_file(&store, &old, &changed).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        publish_delivered_file(&store, &old, &case.late).await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs.submit(request(&store).await).await,
        Err(JobError::Capacity)
    ));

    let claim = jobs
        .claim(&next.key, &next.target_node, "successor", 60_000)
        .await
        .unwrap();
    let root = jobs
        .record_root(&claim, source(&next.source, true))
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    publish_job_target(&store, &claim, &root.key).await.unwrap();
    let children = jobs
        .record_page(
            &claim,
            &root.key,
            &[],
            DiscoveryPage {
                targets: &[source("A", false), source("B", false)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for target in children {
        let command = delivery(&next, &target, &file);
        let ack = publish_delivered_file(&store, &claim.lease_proof(), &command)
            .await
            .unwrap();
        if target.key == case.original.target_key {
            assert_eq!(ack.effect, PublicationEffect::Unchanged);
            assert_eq!(ack.object, case.ack.object);
        }
        jobs.mark_projected(&next.key, &target.key).await.unwrap();
    }
    assert_eq!(
        jobs.complete_pull(&claim).await.unwrap().state,
        JobState::Completed
    );
    jobs.compact_completed(&next.key).await.unwrap();
    let cancelled = pair(&store, &jobs, &file, false).await;
    let key = &cancelled.request.key;
    jobs.cancel(key).await.unwrap();
    jobs.mark_projected(key, &cancelled.original.target_key)
        .await
        .unwrap();
    let cancelled_targets = jobs.targets(key, "", MAX_PAGE).await.unwrap();
    assert!(settle(&jobs, key).await);
    assert_eq!(jobs.query(key).await.unwrap().state(), JobState::Cancelled);
    assert_eq!(
        jobs.targets(key, "", MAX_PAGE).await.unwrap(),
        cancelled_targets
    );
    fixture_store::check(store.connection()).await.unwrap();
    store.close().await.unwrap();
}

async fn full_archive(url: &str) {
    let store = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::with_budget(&store, JobBudget::new(1).unwrap());
    let (large, claim, root) = incremental_root(&store, &jobs).await;
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, &large.key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    // One job header, its root, then enough real files to fill the archive exactly.
    let file_count = MAX_ARCHIVE_ROWS - 2;
    let mut cursor = Vec::new();
    for start in (0..file_count).step_by(MAX_PAGE as usize) {
        let end = std::cmp::min(start + MAX_PAGE, file_count);
        let files: Vec<_> = (start..end)
            .map(|i| source(&format!("file-{i}"), false))
            .collect();
        let next = if end < file_count {
            end.to_be_bytes().to_vec()
        } else {
            vec![]
        };
        jobs.record_page(
            &claim,
            &root.key,
            &cursor,
            DiscoveryPage {
                targets: &files,
                next_cursor: &next,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        cursor = next;
    }
    jobs.cancel(&large.key).await.unwrap();
    assert!(settle(&jobs, &large.key).await);
    let (overflow, claim, root) = incremental_root(&store, &jobs).await;
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, &overflow.key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    jobs.fail(&claim, exhausted()).await.unwrap();
    assert!(!settle(&jobs, &overflow.key).await);
    let frozen = jobs.query(&overflow.key).await.unwrap();
    assert!(!settle(&jobs, &overflow.key).await);
    assert_eq!(jobs.query(&overflow.key).await.unwrap(), frozen);
    assert!(matches!(
        jobs.submit(request(&store).await).await,
        Err(JobError::Capacity)
    ));
    assert!(matches!(
        jobs.claim(&overflow.key, &overflow.target_node, "again", 60_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(
        jobs.target(&overflow.key, &root.key)
            .await
            .unwrap()
            .publication
            .is_some()
    );
    fixture_store::check(store.connection()).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_full_archive_keeps_evidence_in_its_original_slot() {
    let tmp = tempfile::tempdir().unwrap();
    full_archive(&format!("sqlite:{}", tmp.path().join("jobs.db").display())).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_full_archive_keeps_evidence_in_its_original_slot() {
    full_archive(&postgres_url().await).await;
}

#[tokio::test]
async fn sqlite_pull_complete_orders_delivery_and_rechecks_placements() {
    let tmp = tempfile::tempdir().unwrap();
    terminal_orders(&format!("sqlite:{}", tmp.path().join("jobs.db").display())).await;
}

#[tokio::test]
async fn sqlite_settled_partial_job_releases_one_slot_and_preserves_original_evidence() {
    let tmp = tempfile::tempdir().unwrap();
    budget_and_replay(&format!("sqlite:{}", tmp.path().join("jobs.db").display())).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_pull_complete_orders_delivery_and_rechecks_placements() {
    terminal_orders(&postgres_url().await).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_deliver_and_complete_wait_on_the_same_claim_in_both_orders() {
    use std::time::Duration;
    use weft_storage::sea_orm::{DbBackend, Statement, TransactionTrait};

    async fn wait_for_locks(store: &Store, count: i64) {
        let waiters = Statement::from_string(
            DbBackend::Postgres,
            "SELECT count(*) AS waiting FROM pg_stat_activity
             WHERE datname = current_database() AND wait_event_type = 'Lock'",
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let row = store
                    .connection()
                    .query_one_raw(waiters.clone())
                    .await
                    .unwrap()
                    .unwrap();
                if row.try_get::<i64>("", "waiting").unwrap() == count {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("expected blocked transactions in this isolated database");
    }
    let tmp = tempfile::tempdir().unwrap();
    let (_guard, file) = verified_file(tmp.path()).await;
    let url = postgres_url().await;
    let store = fixture_store::open(&url).await.unwrap();
    let peer = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&peer);
    for deliver_first in [true, false] {
        let case = pair(&store, &jobs, &file, false).await;
        let proof = case.claim.lease_proof();
        let gate = store.connection().begin().await.unwrap();
        // Hold the first operation after it owns the job row. The second operation
        // can only wait on that row; it never touches the deliberately locked table.
        gate.execute_unprepared(if deliver_first {
            "LOCK TABLE weft_ingest_delivery IN ACCESS EXCLUSIVE MODE"
        } else {
            "LOCK TABLE weft_ingest_target IN ACCESS EXCLUSIVE MODE"
        })
        .await
        .unwrap();
        let mut deliver = Box::pin(publish_delivered_file(&store, &proof, &case.late));
        let mut complete = Box::pin(jobs.complete_pull(&case.claim));
        if deliver_first {
            tokio::select! {
                _ = &mut deliver => panic!("delivery passed the gate"),
                _ = wait_for_locks(&peer, 1) => {}
            }
        } else {
            tokio::select! {
                _ = &mut complete => panic!("completion passed the gate"),
                _ = wait_for_locks(&peer, 1) => {}
            }
        }
        tokio::select! {
            _ = &mut deliver => panic!("delivery did not wait"),
            _ = &mut complete => panic!("completion did not wait"),
            _ = wait_for_locks(&peer, 2) => {}
        }
        gate.commit().await.unwrap();
        let (delivered, ended) = tokio::join!(deliver, complete);
        if deliver_first {
            assert_eq!(ended.unwrap().state, JobState::Completed);
            assert_eq!(
                publish_delivered_file(&store, &proof, &case.late)
                    .await
                    .unwrap(),
                delivered.unwrap()
            );
        } else {
            assert_eq!(ended.unwrap().state, JobState::Failed);
            assert!(matches!(delivered, Err(JobError::LeaseLost)));
            assert!(matches!(
                publish_delivered_file(&store, &proof, &case.late).await,
                Err(JobError::LeaseLost)
            ));
        }
        assert_eq!(
            publish_delivered_file(&store, &proof, &case.original)
                .await
                .unwrap(),
            case.ack
        );
    }
    fixture_store::check(store.connection()).await.unwrap();
    peer.close().await.unwrap();
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database"]
async fn postgres_settled_partial_job_releases_one_slot_and_preserves_original_evidence() {
    budget_and_replay(&postgres_url().await).await;
}
