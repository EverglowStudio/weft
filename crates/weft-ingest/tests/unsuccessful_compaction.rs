#![cfg(not(target_arch = "wasm32"))]
//! Contracts for settled unsuccessful job compaction, crash recovery,
//! quota reclamation, strict eligibility, fencing, and file obligations.

#[path = "support/store.rs"]
mod fixture_store;

use std::{
    collections::BTreeSet,
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{net::UnixListener, sync::Notify};
use weft_core::{ConnectError, files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{Config, Error, IngestRuntime, ProgressSnapshot, jobs::*};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, CancellationToken, DiscoverRequest, DiscoverySkip, DiscoveryStream, Manifest,
    PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, Server as PluginServer,
};
use weft_storage::{
    Store, StoreError, WriterFence,
    items::{ItemFile, ItemSpaceKey},
    lock_file_lifecycle,
    sea_orm::{
        ConnectionTrait, Database, DatabaseTransaction, DbBackend, IsolationLevel,
        SqliteTransactionMode, TransactionOptions, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, Table},
    },
};

fn make_request(namespace: &str, command_id: &str, target_node: &str) -> SubmitJob {
    let scope = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: namespace.into(),
            command_id: command_id.into(),
        },
        publication_scope: scope.clone(),
        target_node: target_node.into(),
        plugin_id: "test-provider".into(),
        artifact: "fixture-v1".into(),
        space: ItemSpaceKey {
            app_id: "unsuccessful-compaction".into(),
            workspace_id: scope,
        },
        parent_item_id: None,
        source: format!("root-{command_id}"),
        incremental: None,
        expected_root: None,
        name: format!("Root {command_id}"),
        max_file_bytes: 16 * 1024,
    }
}

fn dir_source(id: &str, name: &str) -> SourceTarget {
    SourceTarget {
        id: id.into(),
        name: name.into(),
        version: "v1".into(),
        size: None,
        directory: true,
        public_metadata: Vec::new(),
    }
}

fn file_source(id: &str, name: &str, size: u64) -> SourceTarget {
    SourceTarget {
        id: id.into(),
        name: name.into(),
        version: "v1".into(),
        size: Some(size),
        directory: false,
        public_metadata: Vec::new(),
    }
}

fn sample_failure(detail: &str) -> JobFailure {
    JobFailure {
        kind: FailureKind::Provider,
        operation: "download".into(),
        detail: detail.into(),
    }
}

async fn publish_folder(store: &Store, jobs: &JobStore, claim: &JobClaim, target_key: &str) {
    jobs.pin_publication(claim, target_key).await.unwrap();
    jobs.prepare(claim, target_key, None).await.unwrap();
    publish_job_target(store, claim, target_key).await.unwrap();
}

async fn retain(jobs: &JobStore, key: &JobKey) {
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn settle(jobs: &JobStore, key: &JobKey) -> bool {
    let tx = jobs.begin().await.unwrap();
    let archived = JobStore::settle_unsuccessful_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    archived
}

async fn count_rows(connection: &impl ConnectionTrait, table: &str, key: &JobKey) -> i64 {
    connection
        .query_one(
            Query::select()
                .expr_as(Expr::val(1).count(), Alias::new("n"))
                .from(Alias::new(table))
                .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}

/// Create a failed retained job with `num_files` file targets under one published root directory
/// and `num_extra_placements` extra placement rows under a second published directory.
/// Total archive rows = 1 (job) + (2 + num_files) (targets) + num_extra_placements (placements)
/// when `num_extra_placements > 0`, or 1 + (1 + num_files) when `num_extra_placements == 0`.
async fn create_failed_job_with_children(
    store: &Store,
    jobs: &JobStore,
    request: &SubmitJob,
    num_files: usize,
    num_extra_placements: usize,
) {
    assert!(num_extra_placements <= num_files);
    jobs.submit(request.clone()).await.unwrap();
    retain(jobs, &request.key).await;
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    let root = dir_source(&request.source, &request.name);
    jobs.record_root(&claim, root.clone()).await.unwrap();
    publish_folder(store, jobs, &claim, &root.key()).await;

    let mut files = Vec::with_capacity(num_files);
    for i in 0..num_files {
        files.push(file_source(
            &format!("{}-file-{i:04}", request.key.command_id),
            &format!("file-{i:04}.bin"),
            128,
        ));
    }

    let extra_dir = (num_extra_placements > 0).then(|| {
        dir_source(
            &format!("{}-extra-dir", request.key.command_id),
            "extra-dir",
        )
    });

    // Record targets in 128-row discovery pages under root.
    let mut all_root_children: Vec<SourceTarget> = Vec::new();
    if let Some(dir) = &extra_dir {
        all_root_children.push(dir.clone());
    }
    all_root_children.extend(files.iter().cloned());

    let mut cursor: Vec<u8> = Vec::new();
    let chunks: Vec<&[SourceTarget]> = if all_root_children.is_empty() {
        vec![&[]]
    } else {
        all_root_children.chunks(MAX_PAGE as usize).collect()
    };
    for (idx, chunk) in chunks.iter().enumerate() {
        let next = if idx + 1 < chunks.len() {
            format!("page-{}", idx + 1).into_bytes()
        } else {
            Vec::new()
        };
        jobs.record_page(
            &claim,
            &root.key(),
            &cursor,
            DiscoveryPage {
                next_cursor: &next,
                targets: chunk,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        cursor = next;
    }

    if let Some(dir) = &extra_dir {
        publish_folder(store, jobs, &claim, &dir.key()).await;
        let placement_files = &files[..num_extra_placements];
        let mut p_cursor: Vec<u8> = Vec::new();
        let p_chunks: Vec<&[SourceTarget]> = placement_files.chunks(MAX_PAGE as usize).collect();
        for (idx, chunk) in p_chunks.iter().enumerate() {
            let next = if idx + 1 < p_chunks.len() {
                format!("p-page-{}", idx + 1).into_bytes()
            } else {
                Vec::new()
            };
            jobs.record_page(
                &claim,
                &dir.key(),
                &p_cursor,
                DiscoveryPage {
                    next_cursor: &next,
                    targets: chunk,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            p_cursor = next;
        }
    }

    jobs.fail(&claim, sample_failure("simulated failure"))
        .await
        .unwrap();
}

async fn create_unrooted_failed_retained(jobs: &JobStore, request: &SubmitJob) {
    jobs.submit(request.clone()).await.unwrap();
    retain(jobs, &request.key).await;
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    jobs.fail(&claim, sample_failure("unrooted failure"))
        .await
        .unwrap();
}

async fn interrupt_unsuccessful(store: &Store, keys: &[JobKey], table: &str) {
    let connection = store.connection();
    connection
        .execute(Table::rename().table(Alias::new(table), "fixture_compaction_missing"))
        .await
        .unwrap();
    let jobs = JobStore::new(store);
    for key in keys {
        assert!(matches!(
            jobs.compact_unsuccessful(key).await,
            Err(JobError::Database(_))
        ));
    }
    connection
        .execute(Table::rename().table("fixture_compaction_missing", Alias::new(table)))
        .await
        .unwrap();
}

async fn lock_tx(store: &Store) -> DatabaseTransaction {
    let backend = store.connection().get_database_backend();
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(SqliteTransactionMode::Immediate),
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(IsolationLevel::ReadCommitted),
            ..Default::default()
        })
        .await
        .unwrap();
    lock_file_lifecycle(&tx).await.unwrap();
    tx
}

#[tokio::test]
async fn saturated_accepted_and_archive_deadlock_recovers_via_unsuccessful_compaction() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let budget = JobBudget::new(6).unwrap();
    let jobs = JobStore::with_budget(&store, budget);
    let node = store.identity().await.unwrap();
    let ns = "prod-deadlock";

    // Fill archived_rows to exact MAX_ARCHIVE_ROWS (8192) using 8 real archived failed jobs:
    // Each job has 1 job row + 1 root dir + 1022 file targets = 1024 archive rows.
    // 8 * 1024 = 8192.
    let mut archived_keys = Vec::new();
    for i in 0..8 {
        let req = make_request(ns, &format!("01-arch-{i:02}"), &node);
        create_failed_job_with_children(&store, &jobs, &req, 1022, 0).await;
        assert!(settle(&jobs, &req.key).await);
        archived_keys.push(req.key);
    }

    let usage = jobs.quota_usage(budget).await.unwrap();
    assert_eq!(
        usage,
        JobQuotaUsage {
            accepted: 0,
            max_jobs: 6,
            archived_rows: MAX_ARCHIVE_ROWS as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    // Fill all 6 accepted slots with a mix of production states:
    // 1. settled_full failed (with children)
    let sf_failed = make_request(ns, "02-sf-failed", &node);
    create_failed_job_with_children(&store, &jobs, &sf_failed, 3, 2).await;
    assert!(!settle(&jobs, &sf_failed.key).await);

    // 2. settled_full cancelled (unrooted)
    let sf_cancelled = make_request(ns, "03-sf-cancelled", &node);
    jobs.submit(sf_cancelled.clone()).await.unwrap();
    retain(&jobs, &sf_cancelled.key).await;
    jobs.cancel(&sf_cancelled.key).await.unwrap();
    assert!(!settle(&jobs, &sf_cancelled.key).await);

    // 3. full failed (retryable, NOT settled)
    let full_failed = make_request(ns, "04-full-failed", &node);
    jobs.submit(full_failed.clone()).await.unwrap();
    let claim = jobs
        .claim(&full_failed.key, &node, "w", 60_000)
        .await
        .unwrap();
    jobs.fail(&claim, sample_failure("transient"))
        .await
        .unwrap();

    // 4. full_retained failed (credential-retryable, NOT settled)
    let retained_failed = make_request(ns, "05-retained-failed", &node);
    create_unrooted_failed_retained(&jobs, &retained_failed).await;

    // 5. paused by user
    let paused_user = make_request(ns, "06-paused-user", &node);
    jobs.submit(paused_user.clone()).await.unwrap();
    jobs.pause_by_user(&paused_user.key).await.unwrap();

    // 6. completed (full)
    let completed = make_request(ns, "07-completed", &node);
    jobs.submit(completed.clone()).await.unwrap();
    let c_claim = jobs
        .claim(&completed.key, &node, "w", 60_000)
        .await
        .unwrap();
    let c_root = dir_source(&completed.source, &completed.name);
    jobs.record_root(&c_claim, c_root.clone()).await.unwrap();
    publish_folder(&store, &jobs, &c_claim, &c_root.key()).await;
    jobs.record_page(&c_claim, &c_root.key(), &[], Default::default())
        .await
        .unwrap();
    jobs.complete(&c_claim).await.unwrap();

    // Verify exact saturation in both quota_usage and quota_usage_in_transaction.
    let saturated = JobQuotaUsage {
        accepted: 6,
        max_jobs: 6,
        archived_rows: MAX_ARCHIVE_ROWS as usize,
        max_archive_rows: MAX_ARCHIVE_ROWS as usize,
    };
    assert_eq!(jobs.quota_usage(budget).await.unwrap(), saturated);
    let tx = jobs.begin().await.unwrap();
    assert_eq!(
        JobStore::quota_usage_in_transaction(&tx, budget)
            .await
            .unwrap(),
        saturated
    );
    tx.rollback().await.unwrap();

    // New submission fails with JobError::Capacity (production deadlock!).
    let blocked = make_request(ns, "08-new-job", &node);
    assert!(matches!(
        jobs.submit(blocked.clone()).await,
        Err(JobError::Capacity)
    ));
    fixture_store::check(store.connection()).await.unwrap();

    // Verify list_jobs_by_details ordering, pagination, and input validation.
    assert_eq!(
        jobs.list_jobs_by_details(ns, JobDetailsState::SettledFull, "", MAX_PAGE)
            .await
            .unwrap(),
        vec![sf_failed.key.clone(), sf_cancelled.key.clone()]
    );
    let first_arch_page = jobs
        .list_jobs_by_details(ns, JobDetailsState::ArchivedUnsuccessful, "", 3)
        .await
        .unwrap();
    assert_eq!(first_arch_page, archived_keys[..3]);
    let second_arch_page = jobs
        .list_jobs_by_details(
            ns,
            JobDetailsState::ArchivedUnsuccessful,
            &first_arch_page[2].command_id,
            10,
        )
        .await
        .unwrap();
    assert_eq!(second_arch_page, archived_keys[3..]);
    assert_eq!(
        jobs.list_jobs_by_details(ns, JobDetailsState::FullRetained, "", MAX_PAGE)
            .await
            .unwrap(),
        vec![retained_failed.key.clone()]
    );
    for invalid_limit in [0, MAX_PAGE + 1] {
        assert!(matches!(
            jobs.list_jobs_by_details(ns, JobDetailsState::SettledFull, "", invalid_limit)
                .await,
            Err(JobError::Invalid(_))
        ));
    }
    assert!(matches!(
        jobs.list_jobs_by_details("", JobDetailsState::SettledFull, "", 10)
            .await,
        Err(JobError::Invalid(_))
    ));

    // Compact both settled_full jobs: accepted drops 6 -> 4, archived_rows unchanged.
    let r_failed = jobs.compact_unsuccessful(&sf_failed.key).await.unwrap();
    assert_eq!(r_failed.state, JobState::Failed);
    assert_eq!(r_failed.targets, 5); // root + extra_dir + 3 files
    assert_eq!(r_failed.placements, 2);
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &sf_failed.key).await,
        0
    );
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_placement", &sf_failed.key).await,
        0
    );

    let r_cancelled = jobs.compact_unsuccessful(&sf_cancelled.key).await.unwrap();
    assert_eq!(r_cancelled.state, JobState::Cancelled);
    assert_eq!(r_cancelled.targets, 0);
    assert_eq!(r_cancelled.placements, 0);
    assert_eq!(r_cancelled.root_target, None);

    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 4,
            max_jobs: 6,
            archived_rows: MAX_ARCHIVE_ROWS as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    // Compact the oldest archived_unsuccessful job: archived_rows drops by exact 1024.
    let r_arch = jobs.compact_unsuccessful(&archived_keys[0]).await.unwrap();
    assert_eq!(r_arch.state, JobState::Failed);
    assert_eq!(r_arch.targets, 1023);
    assert_eq!(r_arch.placements, 0);
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 4,
            max_jobs: 6,
            archived_rows: (MAX_ARCHIVE_ROWS - 1024) as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    assert_eq!(
        jobs.list_jobs_by_details(ns, JobDetailsState::CompactedUnsuccessful, "", MAX_PAGE)
            .await
            .unwrap(),
        vec![
            archived_keys[0].clone(),
            sf_failed.key.clone(),
            sf_cancelled.key.clone(),
        ]
    );

    // Idempotent replay of compact_unsuccessful does NOT double-decrement quota.
    assert_eq!(
        jobs.compact_unsuccessful(&sf_failed.key).await.unwrap(),
        r_failed
    );
    assert_eq!(
        jobs.compact_unsuccessful(&archived_keys[0]).await.unwrap(),
        r_arch
    );
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 4,
            max_jobs: 6,
            archived_rows: (MAX_ARCHIVE_ROWS - 1024) as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    // Deadlock is broken: new submission succeeds, and settling the retained failed job
    // now archives cleanly into the freed archive rows!
    jobs.submit(blocked.clone()).await.unwrap();
    assert!(settle(&jobs, &retained_failed.key).await);
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 4,
            max_jobs: 6,
            archived_rows: (MAX_ARCHIVE_ROWS - 1024 + 1) as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    fixture_store::check(store.connection()).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn compact_unsuccessful_strictly_refuses_non_settled_active_completed_and_unprojected() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();
    let ns = "strict-refusal";

    // Absent key -> NotFound.
    let absent = JobKey {
        namespace: ns.into(),
        command_id: "missing".into(),
    };
    assert!(matches!(
        jobs.compact_unsuccessful(&absent).await,
        Err(JobError::NotFound)
    ));

    // Pending (full)
    let pending = make_request(ns, "01-pending", &node);
    jobs.submit(pending.clone()).await.unwrap();

    // Running (full)
    let running = make_request(ns, "02-running", &node);
    jobs.submit(running.clone()).await.unwrap();
    let _running_claim = jobs.claim(&running.key, &node, "w", 60_000).await.unwrap();

    // Paused (system)
    let paused = make_request(ns, "03-paused", &node);
    jobs.submit(paused.clone()).await.unwrap();
    let p_claim = jobs.claim(&paused.key, &node, "w", 60_000).await.unwrap();
    jobs.pause(&p_claim).await.unwrap();

    // Paused by user
    let paused_user = make_request(ns, "04-paused-user", &node);
    jobs.submit(paused_user.clone()).await.unwrap();
    jobs.pause_by_user(&paused_user.key).await.unwrap();

    // Failed (full, retryable)
    let failed_full = make_request(ns, "05-failed-full", &node);
    jobs.submit(failed_full.clone()).await.unwrap();
    let ff_claim = jobs
        .claim(&failed_full.key, &node, "w", 60_000)
        .await
        .unwrap();
    jobs.fail(&ff_claim, sample_failure("retryable"))
        .await
        .unwrap();

    // Cancelled (full, not settled)
    let cancelled_full = make_request(ns, "06-cancelled-full", &node);
    jobs.submit(cancelled_full.clone()).await.unwrap();
    jobs.cancel(&cancelled_full.key).await.unwrap();

    // Failed (full_retained, e.g. credential refresh retry)
    let failed_retained = make_request(ns, "07-failed-retained", &node);
    create_unrooted_failed_retained(&jobs, &failed_retained).await;

    // Cancelled (full_retained, not settled)
    let cancelled_retained = make_request(ns, "08-cancelled-retained", &node);
    jobs.submit(cancelled_retained.clone()).await.unwrap();
    retain(&jobs, &cancelled_retained.key).await;
    jobs.cancel(&cancelled_retained.key).await.unwrap();

    // Completed (full) and Completed (compacted)
    let completed = make_request(ns, "09-completed", &node);
    jobs.submit(completed.clone()).await.unwrap();
    let c_claim = jobs
        .claim(&completed.key, &node, "w", 60_000)
        .await
        .unwrap();
    let c_root = dir_source(&completed.source, &completed.name);
    jobs.record_root(&c_claim, c_root.clone()).await.unwrap();
    publish_folder(&store, &jobs, &c_claim, &c_root.key()).await;
    jobs.record_page(&c_claim, &c_root.key(), &[], Default::default())
        .await
        .unwrap();
    jobs.complete(&c_claim).await.unwrap();

    let compacted_completed = make_request(ns, "10-compacted-completed", &node);
    jobs.submit(compacted_completed.clone()).await.unwrap();
    let cc_claim = jobs
        .claim(&compacted_completed.key, &node, "w", 60_000)
        .await
        .unwrap();
    let cc_root = dir_source(&compacted_completed.source, &compacted_completed.name);
    jobs.record_root(&cc_claim, cc_root.clone()).await.unwrap();
    publish_folder(&store, &jobs, &cc_claim, &cc_root.key()).await;
    jobs.record_page(&cc_claim, &cc_root.key(), &[], Default::default())
        .await
        .unwrap();
    jobs.complete(&cc_claim).await.unwrap();
    jobs.compact_completed(&compacted_completed.key)
        .await
        .unwrap();

    for key in [
        &pending.key,
        &running.key,
        &paused.key,
        &paused_user.key,
        &failed_full.key,
        &cancelled_full.key,
        &failed_retained.key,
        &cancelled_retained.key,
        &completed.key,
        &compacted_completed.key,
    ] {
        assert!(
            matches!(
                jobs.compact_unsuccessful(key).await,
                Err(JobError::Conflict)
            ),
            "expected Conflict for ineligible job {}",
            key.command_id
        );
    }

    // Settled unsuccessful job that somehow has an unprojected published projectable target
    // must be refused with Conflict without deleting its targets.
    let unprojected = make_request(ns, "11-unprojected-settled", &node);
    jobs.submit(unprojected.clone()).await.unwrap();
    retain(&jobs, &unprojected.key).await;
    let u_claim = jobs
        .claim(&unprojected.key, &node, "w", 60_000)
        .await
        .unwrap();
    let file = ItemFile {
        hash: "a".repeat(64),
        size: 16,
        media_type: "application/octet-stream".into(),
    };
    let u_target = jobs
        .record_root(
            &u_claim,
            file_source(&unprojected.source, &unprojected.name, file.size),
        )
        .await
        .unwrap();
    jobs.pin_publication(&u_claim, &u_target.key).await.unwrap();
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.start_staging(&u_claim, &u_target.key, &stage)
        .await
        .unwrap();
    jobs.progress(&u_claim, &u_target.key, &stage, file.size)
        .await
        .unwrap();
    jobs.prepare(&u_claim, &u_target.key, Some(file.clone()))
        .await
        .unwrap();
    jobs.sealed(&u_claim, &u_target.key, &file.hash, file.size)
        .await
        .unwrap();
    publish_job_target(&store, &u_claim, &u_target.key)
        .await
        .unwrap();
    jobs.fail(&u_claim, sample_failure("after publish"))
        .await
        .unwrap();
    // Force details to settled_full directly in SQL to verify compact_unsuccessful
    // independently enforces unprojected_targets == false.
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("details"), "settled_full")
                .and_where(Expr::col(Alias::new("namespace")).eq(&unprojected.key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&unprojected.key.command_id)),
        )
        .await
        .unwrap();
    assert!(matches!(
        jobs.compact_unsuccessful(&unprojected.key).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &unprojected.key).await,
        1
    );

    // Once projected, compaction succeeds cleanly.
    jobs.mark_projected(&unprojected.key, &u_target.key)
        .await
        .unwrap();
    let compacted = jobs.compact_unsuccessful(&unprojected.key).await.unwrap();
    assert_eq!(compacted.published_files, 1);
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &unprojected.key).await,
        0
    );

    // Verify retention, claim, projection, and settled queries on compacted_unsuccessful.
    assert!(
        jobs.is_settled_unsuccessful(&unprojected.key)
            .await
            .unwrap()
    );
    assert!(
        jobs.pending_projections(&unprojected.key, "", MAX_PAGE)
            .await
            .unwrap()
            .is_empty()
    );
    jobs.mark_projected(&unprojected.key, &u_target.key)
        .await
        .unwrap();
    assert!(matches!(
        jobs.claim(&unprojected.key, &node, "w", 60_000).await,
        Err(JobError::LeaseLost)
    ));
    let tx = jobs.begin().await.unwrap();
    JobStore::release_details_in_transaction(&tx, &unprojected.key)
        .await
        .unwrap();
    assert!(matches!(
        JobStore::retain_details_in_transaction(&tx, &unprojected.key).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        JobStore::settle_unsuccessful_in_transaction(&tx, &unprojected.key).await,
        Err(JobError::Conflict)
    ));
    tx.commit().await.unwrap();

    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn crash_recovery_mid_compacting_settled_full_and_compacting_archived() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("recovery.sqlite").display());
    let store = fixture_store::open(&url).await.unwrap();
    let budget = JobBudget::default();
    let jobs = JobStore::with_budget(&store, budget);
    let node = store.identity().await.unwrap();
    let ns = "crash-recovery";

    // Create 1 archived_unsuccessful job with >128 targets (135 files + 2 dirs = 137 targets)
    // and >128 extra placements (132 placements) so BOTH placement deletion and target
    // deletion span multiple 128-row pages!
    // Total archived rows = 1 + 137 + 132 = 270.
    let arch_req = make_request(ns, "01-archived-big", &node);
    create_failed_job_with_children(&store, &jobs, &arch_req, 135, 132).await;
    assert!(settle(&jobs, &arch_req.key).await);

    // Create a second archived job to keep some archived_rows alive after recovery.
    let arch_keep = make_request(ns, "02-archived-keep", &node);
    create_failed_job_with_children(&store, &jobs, &arch_keep, 10, 0).await;
    assert!(settle(&jobs, &arch_keep.key).await); // 1 + 11 = 12 rows

    // Create a settled_full job with >128 targets (137) and >128 placements (132)
    // by saturating the remaining archive rows with real archived jobs.
    let mut filler_keys = Vec::new();
    let remaining = MAX_ARCHIVE_ROWS as usize - (270 + 12); // 7910
    let mut left = remaining;
    let mut idx = 0;
    while left > 0 {
        let req = make_request(ns, &format!("03-filler-{idx:02}"), &node);
        idx += 1;
        if left >= 1024 {
            create_failed_job_with_children(&store, &jobs, &req, 1022, 0).await;
            left -= 1024;
        } else if left >= 2 {
            create_failed_job_with_children(&store, &jobs, &req, left - 2, 0).await;
            left = 0;
        } else {
            create_unrooted_failed_retained(&jobs, &req).await;
            left = 0;
        }
        assert!(settle(&jobs, &req.key).await);
        filler_keys.push(req.key);
    }
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap().archived_rows,
        MAX_ARCHIVE_ROWS as usize
    );

    let sf_req = make_request(ns, "04-settled-full-big", &node);
    create_failed_job_with_children(&store, &jobs, &sf_req, 135, 132).await;
    assert!(!settle(&jobs, &sf_req.key).await);
    assert_eq!(jobs.quota_usage(budget).await.unwrap().accepted, 1);

    // Stage 1 crash: abort once <= 4 placements remain (after the first 128-row placement
    // page commits, leaving 4 placements and all 137 targets intact!).
    store
        .connection()
        .execute_unprepared(
            "CREATE TRIGGER fixture_crash_mid_placements \
             BEFORE DELETE ON weft_ingest_placement \
             WHEN (SELECT COUNT(*) FROM weft_ingest_placement \
                   WHERE namespace = OLD.namespace AND command_id = OLD.command_id) <= 4 \
             BEGIN SELECT RAISE(ABORT, 'simulated mid-placement crash'); END;",
        )
        .await
        .unwrap();
    for key in [&arch_req.key, &sf_req.key] {
        assert!(matches!(
            jobs.compact_unsuccessful(key).await,
            Err(JobError::Database(_))
        ));
        assert_eq!(
            count_rows(store.connection(), "weft_ingest_placement", key).await,
            4
        );
        assert_eq!(
            count_rows(store.connection(), "weft_ingest_target", key).await,
            137
        );
        assert!(matches!(
            jobs.query(key).await.unwrap(),
            JobRecord::CompactingUnsuccessful(_)
        ));
        assert!(jobs.is_settled_unsuccessful(key).await.unwrap());
    }
    store
        .connection()
        .execute_unprepared("DROP TRIGGER fixture_crash_mid_placements;")
        .await
        .unwrap();
    // Quota MUST still hold full charges mid-compaction!
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 1,
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: MAX_ARCHIVE_ROWS as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );
    // Strict offline check rejects unrecovered compaction; recoverable check passes!
    assert!(matches!(
        fixture_store::check(store.connection()).await,
        Err(StoreError::Schema)
    ));
    fixture_store::check_recoverable(store.connection())
        .await
        .unwrap();

    // Stage 2 crash: finish remaining 4 placements and first 128-row target page,
    // then abort with 9 partial targets remaining!
    store
        .connection()
        .execute_unprepared(
            "CREATE TRIGGER fixture_crash_mid_targets \
             BEFORE DELETE ON weft_ingest_target \
             WHEN (SELECT COUNT(*) FROM weft_ingest_target \
                   WHERE namespace = OLD.namespace AND command_id = OLD.command_id) <= 9 \
             BEGIN SELECT RAISE(ABORT, 'simulated mid-target crash'); END;",
        )
        .await
        .unwrap();
    for key in [&arch_req.key, &sf_req.key] {
        assert!(matches!(
            jobs.compact_unsuccessful(key).await,
            Err(JobError::Database(_))
        ));
        assert_eq!(
            count_rows(store.connection(), "weft_ingest_placement", key).await,
            0
        );
        assert_eq!(
            count_rows(store.connection(), "weft_ingest_target", key).await,
            9
        );
        assert!(matches!(
            jobs.query(key).await.unwrap(),
            JobRecord::CompactingUnsuccessful(_)
        ));
    }
    store
        .connection()
        .execute_unprepared("DROP TRIGGER fixture_crash_mid_targets;")
        .await
        .unwrap();
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 1,
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: MAX_ARCHIVE_ROWS as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );
    fixture_store::check_recoverable(store.connection())
        .await
        .unwrap();

    // Stage 3 crash: interrupt right before final quota release (0 placements, 0 targets left!).
    interrupt_unsuccessful(
        &store,
        &[arch_req.key.clone(), sf_req.key.clone()],
        "weft_ingest_quota",
    )
    .await;

    for key in [&arch_req.key, &sf_req.key] {
        assert_eq!(
            count_rows(store.connection(), "weft_ingest_placement", key).await,
            0
        );
        assert_eq!(
            count_rows(store.connection(), "weft_ingest_target", key).await,
            0
        );
        assert!(matches!(
            jobs.query(key).await.unwrap(),
            JobRecord::CompactingUnsuccessful(_)
        ));
    }
    assert_eq!(
        jobs.quota_usage(budget).await.unwrap(),
        JobQuotaUsage {
            accepted: 1,
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: MAX_ARCHIVE_ROWS as usize,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );
    fixture_store::check_recoverable(store.connection())
        .await
        .unwrap();

    // Reopen pool and run resume_offline_job_compactions.
    drop(jobs);
    store.close().await.unwrap();

    let connection = Database::connect(format!("{url}?mode=rw")).await.unwrap();
    let page = resume_offline_job_compactions(&connection, &WriterFence::Unfenced, None, 128)
        .await
        .unwrap();
    assert_eq!(page.jobs, vec![arch_req.key.clone(), sf_req.key.clone()]);
    assert_eq!(page.through, Some(sf_req.key.clone()));
    assert!(page.exhausted);

    // Re-running is a no-op and does not double-decrement.
    let repeated = resume_offline_job_compactions(&connection, &WriterFence::Unfenced, None, 128)
        .await
        .unwrap();
    assert!(repeated.jobs.is_empty() && repeated.exhausted);

    let after_usage = JobStore::quota_usage_connection(&connection, budget)
        .await
        .unwrap();
    assert_eq!(
        after_usage,
        JobQuotaUsage {
            accepted: 0,
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: MAX_ARCHIVE_ROWS as usize - 270,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );
    for key in [&arch_req.key, &sf_req.key] {
        assert!(matches!(
            JobStore::query_connection(&connection, key).await.unwrap(),
            JobRecord::CompactedUnsuccessful(_)
        ));
    }
    // Strict offline check now passes cleanly!
    fixture_store::check(&connection).await.unwrap();

    // A foreign-node compacting_archived row (e.g. from another node sharing the DB)
    // must be rejected by recoverable check and offline recovery.
    let store = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let foreign_node = format!("foreign-{}", uuid::Uuid::now_v7());
    let local_interrupted = make_request(ns, "05-foreign", &node);
    create_unrooted_failed_retained(&jobs, &local_interrupted).await;
    assert!(settle(&jobs, &local_interrupted.key).await);
    interrupt_unsuccessful(
        &store,
        std::slice::from_ref(&local_interrupted.key),
        "weft_ingest_quota",
    )
    .await;
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("target_node"), foreign_node.clone())
                .and_where(Expr::col(Alias::new("namespace")).eq(&local_interrupted.key.namespace))
                .and_where(
                    Expr::col(Alias::new("command_id")).eq(&local_interrupted.key.command_id),
                ),
        )
        .await
        .unwrap();
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_publication_scope"))
                .value(Alias::new("target_node"), foreign_node)
                .and_where(
                    Expr::col(Alias::new("publication_scope"))
                        .eq(&local_interrupted.publication_scope),
                ),
        )
        .await
        .unwrap();
    assert!(
        fixture_store::check_recoverable(store.connection())
            .await
            .is_err()
    );
    assert!(matches!(
        resume_offline_job_compactions(store.connection(), &WriterFence::Unfenced, None, 128).await,
        Err(JobError::Schema)
    ));

    drop(jobs);
    store.close().await.unwrap();
    connection.close().await.unwrap();
}

#[tokio::test]
async fn compact_unsuccessful_preserves_idempotency_receipt_skips_failure_delivery_and_ledger() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();

    let mut req = make_request("preserve-ns", "01-incremental-delivery", &node);
    req.incremental = Some(IncrementalDiscovery::Initial);
    jobs.submit(req.clone()).await.unwrap();
    retain(&jobs, &req.key).await;

    let claim = jobs.claim(&req.key, &node, "worker", 60_000).await.unwrap();
    let proof = claim.lease_proof();

    let root = dir_source(&req.source, &req.name);
    jobs.record_root(&claim, root.clone()).await.unwrap();
    let root_pub = {
        jobs.pin_publication(&claim, &root.key()).await.unwrap();
        jobs.prepare(&claim, &root.key(), None).await.unwrap();
        publish_job_target(&store, &claim, &root.key())
            .await
            .unwrap()
    };

    let delivered_file = ItemFile {
        hash: "b".repeat(64),
        size: 32,
        media_type: "application/octet-stream".into(),
    };
    let f1 = file_source("f1", "delivered.bin", delivered_file.size);
    let f2 = file_source("f2", "failed.bin", 64);
    let skip = DiscoverySkip {
        unit: SkipUnit::Attachment.into(),
        reason: SkipReason::PermissionDenied.into(),
        count: 2,
        ..Default::default()
    };
    jobs.record_page(
        &claim,
        &root.key(),
        &[],
        DiscoveryPage {
            next_cursor: &[],
            targets: &[f1.clone(), f2.clone()],
            checkpoints: &[],
            candidate_checkpoint: b"ckpt-v1",
            confirmed_skips: 2,
            skip_counts: std::slice::from_ref(&skip),
        },
    )
    .await
    .unwrap();

    let delivery = FileDelivery {
        command_id: uuid::Uuid::now_v7().to_string(),
        publication_scope: req.publication_scope.clone(),
        target_key: f1.key(),
        source_version: f1.version.clone(),
        parent_item_id: Some(root_pub.object.item_id.clone()),
        name: f1.name.clone(),
        file: delivered_file.clone(),
    };
    let delivery_receipt = publish_delivered_file(&store, &proof, &delivery)
        .await
        .unwrap();
    jobs.mark_projected(&req.key, &f1.key()).await.unwrap();

    let failure = JobFailure {
        kind: FailureKind::Provider,
        operation: "read".into(),
        detail: "remote 404 on f2".into(),
    };
    let failed_snapshot = jobs.fail(&claim, failure.clone()).await.unwrap();
    assert!(settle(&jobs, &req.key).await);
    let settled_snapshot = jobs.query(&req.key).await.unwrap().into_full().unwrap();

    // Compact unsuccessful and verify every field of SettledJobReceipt.
    let receipt = jobs.compact_unsuccessful(&req.key).await.unwrap();
    assert_eq!(receipt.key, req.key);
    assert_eq!(receipt.request_digest, req.digest().unwrap());
    assert_eq!(receipt.state, JobState::Failed);
    assert_eq!(receipt.attempt, failed_snapshot.attempt);
    assert_eq!(receipt.revision, settled_snapshot.revision);
    assert_eq!(receipt.root_target, Some(root.key()));
    assert_eq!(
        receipt.candidate_checkpoint.as_deref(),
        Some(b"ckpt-v1".as_slice())
    );
    assert_eq!(receipt.confirmed_skips, 2);
    assert_eq!(
        receipt.skip_counts,
        SkipCounts::from_page(2, &[skip]).unwrap()
    );
    assert_eq!(receipt.targets, 3);
    assert_eq!(receipt.placements, 0);
    assert_eq!(receipt.published_files, 1);
    assert_eq!(receipt.published_bytes, delivered_file.size);
    assert_eq!(receipt.failure, Some(failure));

    let expected_record = JobRecord::CompactedUnsuccessful(Box::new(receipt.clone()));
    assert_eq!(expected_record.key(), &req.key);
    assert_eq!(expected_record.request_digest(), receipt.request_digest);
    assert_eq!(expected_record.state(), JobState::Failed);
    assert!(matches!(
        expected_record.clone().into_full(),
        Err(JobError::Invalid(_))
    ));

    // Query and submit idempotency / conflict.
    let (queried, transfer) = jobs.query_with_transfer(&req.key).await.unwrap();
    assert_eq!(queried, expected_record);
    assert_eq!(jobs.submit(req.clone()).await.unwrap(), expected_record);
    let mut conflicting = req.clone();
    conflicting.name = "Different Name".into();
    assert!(matches!(
        jobs.submit(conflicting).await,
        Err(JobError::Conflict)
    ));

    // ProgressSnapshot::restored handles CompactedUnsuccessful and CompactingUnsuccessful.
    let restored = ProgressSnapshot::restored(&queried, node.clone(), &transfer);
    assert_eq!(restored.durable_state, Some(JobState::Failed));
    assert!(restored.restored);
    assert_eq!(restored.targets_done, 1);

    // JSON roundtrip for JobRecord (including skip_counts validation on SettledJobReceipt).
    for record in [
        JobRecord::CompactingUnsuccessful(Box::new(receipt.clone())),
        expected_record.clone(),
    ] {
        let json = serde_json::to_vec(&record).unwrap();
        assert_eq!(serde_json::from_slice::<JobRecord>(&json).unwrap(), record);
        let mut value = serde_json::to_value(&record).unwrap();
        value["value"]["skip_counts"] = serde_json::Value::Null;
        assert!(serde_json::from_value::<JobRecord>(value.clone()).is_err());
        value["value"]["skip_counts"] = serde_json::to_value(SkipCounts::unknown(1)).unwrap();
        assert!(serde_json::from_value::<JobRecord>(value).is_err());
    }

    // weft_ingest_delivery and weft_publication_object / placement survive intact!
    assert_eq!(
        jobs.recorded_delivery(&req.key, &delivery)
            .await
            .unwrap()
            .unwrap()
            .receipt,
        Some(delivery_receipt.clone())
    );
    assert_eq!(
        publish_delivered_file(&store, &proof, &delivery)
            .await
            .unwrap(),
        delivery_receipt
    );
    assert_eq!(
        jobs.publication_object(&delivery_receipt.object.reference)
            .await
            .unwrap(),
        Some(delivery_receipt.object)
    );
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &req.key).await,
        0
    );
    fixture_store::check(store.connection()).await.unwrap();

    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn writer_fence_rejects_compact_unsuccessful_on_readonly_and_stale_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("fence.sqlite").display());
    fixture_store::migrate(&url).await.unwrap();

    let store_a = Store::open_existing(&url).await.unwrap();
    let store_b = Store::open_existing(&url).await.unwrap();
    let store_ro = Store::open_existing(&url).await.unwrap();
    store_ro.set_writer_fence(WriterFence::ReadOnly);

    let node = store_a.identity().await.unwrap();
    let epoch_a = store_a
        .promote_writer_epoch(Some(1), "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);

    let jobs_a = JobStore::new(&store_a);
    let jobs_b = JobStore::new(&store_b);
    let jobs_ro = JobStore::new(&store_ro);

    let req = make_request("fence-ns", "01-fenced", &node);
    create_unrooted_failed_retained(&jobs_a, &req).await;
    assert!(settle(&jobs_a, &req.key).await);

    // ReadOnly fence -> JobError::Fenced.
    assert!(matches!(
        jobs_ro.compact_unsuccessful(&req.key).await,
        Err(JobError::Fenced)
    ));
    // Unfenced handle after epoch promotion -> JobError::Fenced.
    assert!(matches!(
        jobs_b.compact_unsuccessful(&req.key).await,
        Err(JobError::Fenced)
    ));

    // Host B promotes 2 -> 3; Host A's active epoch (2) is now stale -> JobError::Fenced.
    let epoch_b = store_b
        .promote_writer_epoch(Some(2), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);
    assert!(matches!(
        jobs_a.compact_unsuccessful(&req.key).await,
        Err(JobError::Fenced)
    ));

    // Still uncompacted until active writer Host B runs it.
    assert!(matches!(
        jobs_b.query(&req.key).await.unwrap(),
        JobRecord::Full(_)
    ));
    let receipt = jobs_b.compact_unsuccessful(&req.key).await.unwrap();
    assert_eq!(receipt.key, req.key);
    fixture_store::check(store_b.connection()).await.unwrap();

    drop((jobs_a, jobs_b, jobs_ro));
    store_a.close().await.unwrap();
    store_b.close().await.unwrap();
    store_ro.close().await.unwrap();
}

#[tokio::test]
async fn file_obligations_ignores_more_than_128_unrooted_settled_and_compacted_jobs() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();
    let ns = "obligations-unrooted";
    let candidate_hash = "c".repeat(64);

    // Create 135 unrooted failed jobs and settle them across archived_unsuccessful,
    // settled_full, compacting_*, and compacted_unsuccessful.
    let mut keys = Vec::new();
    for i in 0..135 {
        let req = make_request(ns, &format!("u-{i:03}"), &node);
        create_unrooted_failed_retained(&jobs, &req).await;
        assert!(settle(&jobs, &req.key).await);
        keys.push(req.key);
    }
    // Compact the first 50 into compacted_unsuccessful.
    for key in &keys[..50] {
        jobs.compact_unsuccessful(key).await.unwrap();
    }
    // Leave 1 job mid-compacting_archived and 1 job as settled_full (by saturating archive).
    interrupt_unsuccessful(&store, &keys[50..51], "weft_ingest_quota").await;

    // file_obligations_in_transaction MUST NOT return JobError::Capacity despite 135 unrooted jobs!
    let tx = lock_tx(&store).await;
    let obligations = JobStore::file_obligations_in_transaction(&tx, &candidate_hash, MAX_PAGE)
        .await
        .unwrap();
    assert!(obligations.unresolved_jobs.is_empty());
    assert!(obligations.targets.is_empty());
    assert!(obligations.publications.is_empty());
    tx.rollback().await.unwrap();

    // Finish the interrupted compaction so offline::check passes.
    resume_offline_job_compactions(store.connection(), &WriterFence::Unfenced, None, MAX_PAGE)
        .await
        .unwrap();

    // An active unrooted Pending job MUST still be reported in unresolved_jobs.
    let active_pending = make_request(ns, "z-active-pending", &node);
    jobs.submit(active_pending.clone()).await.unwrap();

    let tx = lock_tx(&store).await;
    let obligations = JobStore::file_obligations_in_transaction(&tx, &candidate_hash, MAX_PAGE)
        .await
        .unwrap();
    assert_eq!(obligations.unresolved_jobs.len(), 1);
    assert_eq!(obligations.unresolved_jobs[0].key(), &active_pending.key);
    tx.rollback().await.unwrap();

    // A settled failed job WITH a published target still reports its target BEFORE compaction,
    // and after compact_unsuccessful its target disappears while its publication object remains!
    let rooted = make_request(ns, "z-rooted-settled", &node);
    jobs.submit(rooted.clone()).await.unwrap();
    retain(&jobs, &rooted.key).await;
    let claim = jobs.claim(&rooted.key, &node, "w", 60_000).await.unwrap();
    let f = ItemFile {
        hash: candidate_hash.clone(),
        size: 64,
        media_type: "application/octet-stream".into(),
    };
    let t = jobs
        .record_root(&claim, file_source(&rooted.source, &rooted.name, f.size))
        .await
        .unwrap();
    jobs.pin_publication(&claim, &t.key).await.unwrap();
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.start_staging(&claim, &t.key, &stage).await.unwrap();
    jobs.progress(&claim, &t.key, &stage, f.size).await.unwrap();
    jobs.prepare(&claim, &t.key, Some(f.clone())).await.unwrap();
    jobs.sealed(&claim, &t.key, &f.hash, f.size).await.unwrap();
    publish_job_target(&store, &claim, &t.key).await.unwrap();
    jobs.mark_projected(&rooted.key, &t.key).await.unwrap();
    jobs.fail(&claim, sample_failure("post-publish"))
        .await
        .unwrap();
    assert!(settle(&jobs, &rooted.key).await);

    let tx = lock_tx(&store).await;
    let before = JobStore::file_obligations_in_transaction(&tx, &candidate_hash, MAX_PAGE)
        .await
        .unwrap();
    assert_eq!(before.targets.len(), 1);
    assert_eq!(before.publications.len(), 1);
    tx.rollback().await.unwrap();

    jobs.compact_unsuccessful(&rooted.key).await.unwrap();
    let tx = lock_tx(&store).await;
    let after = JobStore::file_obligations_in_transaction(&tx, &candidate_hash, MAX_PAGE)
        .await
        .unwrap();
    assert!(after.targets.is_empty());
    assert_eq!(after.publications.len(), 1);
    tx.rollback().await.unwrap();

    fixture_store::check(store.connection()).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

struct StubPlugin;

impl Plugin for StubPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "test-provider".into(),
            artifact: "fixture-v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            max_concurrent_jobs: Some(2),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _call: Call,
        _request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        Err(ConnectError::unimplemented("stub plugin"))
    }

    async fn read(
        &self,
        _call: Call,
        _request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("stub plugin"))
    }
}

async fn stage_and_fail_retained(
    jobs: &JobStore,
    staging_root: &Path,
    request: &SubmitJob,
    stage_name: &str,
    stage_bytes: usize,
) {
    jobs.submit(request.clone()).await.unwrap();
    retain(jobs, &request.key).await;
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker-1", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            file_source(&request.source, &request.name, stage_bytes as u64),
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.start_staging(&claim, &target.key, stage_name)
        .await
        .unwrap();
    jobs.progress(&claim, &target.key, stage_name, stage_bytes as u64)
        .await
        .unwrap();
    let part_path = staging_root.join(stage_name);
    std::fs::write(&part_path, vec![0xAB; stage_bytes]).unwrap();
    std::fs::write(part_path.with_extension("chunks"), b"chunks").unwrap();
    jobs.fail(&claim, sample_failure("staged failure"))
        .await
        .unwrap();
}

#[tokio::test]
async fn runtime_compact_unsuccessful_joins_worker_removes_local_stages_handles_foreign_and_guards_observer()
 {
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();
    let ns = "runtime-compact";

    // Local failed+retained job with staged scratch files.
    let local_req = make_request(ns, "01-local-live", &node);
    let local_stage = format!("{}.part", uuid::Uuid::now_v7());
    stage_and_fail_retained(&jobs, &staging_root, &local_req, &local_stage, 512).await;

    // Foreign settled unsuccessful job (target_node != local_node).
    let foreign_node = format!("foreign-{}", uuid::Uuid::now_v7());
    let foreign_req = make_request(ns, "02-foreign-settled", &foreign_node);
    create_unrooted_failed_retained(&jobs, &foreign_req).await;
    assert!(settle(&jobs, &foreign_req.key).await);

    // Retained job that must NOT be compacted or lose its stage files.
    let keep_req = make_request(ns, "03-keep-retained", &node);
    let keep_stage = format!("{}.part", uuid::Uuid::now_v7());
    stage_and_fail_retained(&jobs, &staging_root, &keep_req, &keep_stage, 256).await;

    // Standby runtime rejects compact_unsuccessful with Error::Fenced.
    let host = Host::new();
    let sock = tmp.path().join("stub.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let server = PluginServer::new(StubPlugin).unwrap();
    let plugin_stop = CancellationToken::new();
    let server_stop = plugin_stop.clone();
    let server_task = tokio::spawn(async move { server.serve(listener, server_stop).await });
    let plugin = host
        .register(Registration {
            plugin_id: "test-provider".into(),
            artifact: "fixture-v1".into(),
            endpoint: Endpoint::DevelopmentSocket(sock),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        })
        .await
        .unwrap();

    let runtime_cell: Arc<OnceLock<std::sync::Weak<IngestRuntime>>> = Arc::new(OnceLock::new());
    let observer_result: Arc<std::sync::Mutex<Option<String>>> = Arc::new(Default::default());
    let obs_runtime = runtime_cell.clone();
    let obs_key = local_req.key.clone();
    let obs_out = observer_result.clone();
    let observer: weft_ingest::CompletionObserver = Arc::new(move || {
        let rt = obs_runtime.get().and_then(std::sync::Weak::upgrade);
        let k = obs_key.clone();
        let out = obs_out.clone();
        Box::pin(async move {
            if let Some(rt) = rt {
                let msg = match rt.compact_unsuccessful(&k).await {
                    Err(Error::Invalid(s)) => format!("invalid:{s}"),
                    other => format!("unexpected:{other:?}"),
                };
                *out.lock().unwrap() = Some(msg);
            }
            Ok(())
        })
    });

    let config = Config {
        provider_capacity: host.capacity(),
        lease_ms: 60_000,
        call_timeout: Duration::from_secs(15),
        max_staging_bytes: 2048,
    };
    let runtime = Arc::new(
        IngestRuntime::open_standby(
            store.clone(),
            cas,
            &staging_root,
            config,
            Some(observer),
            None,
        )
        .await
        .unwrap(),
    );
    let _ = runtime_cell.set(Arc::downgrade(&runtime));

    assert!(matches!(
        runtime.compact_unsuccessful(&foreign_req.key).await,
        Err(Error::Fenced)
    ));
    runtime
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(runtime.reserved_staging_bytes(), 512 + 256);

    // Calling compact_unsuccessful on full_retained fails closed with Conflict and keeps stage files.
    assert!(matches!(
        runtime.compact_unsuccessful(&keep_req.key).await,
        Err(Error::Job(JobError::Conflict))
    ));
    assert!(staging_root.join(&keep_stage).exists());
    assert_eq!(runtime.reserved_staging_bytes(), 512 + 256);

    // Start local_req so it has an active local worker; calling compact_unsuccessful while it is
    // still Running (not settled) MUST return Conflict and NOT cancel the worker.
    let entered = Arc::new(Notify::new());
    let saw_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_cb = entered.clone();
    let saw_cancel_cb = saw_cancel.clone();
    let prepare: weft_ingest::ContextPreparation = Arc::new(move |_attempt, stop| {
        let entered = entered_cb.clone();
        let saw_cancel = saw_cancel_cb.clone();
        Box::pin(async move {
            entered.notify_one();
            stop.cancelled().await;
            saw_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
            Err(ConnectError::canceled("stopped for compaction"))
        })
    });
    let _handle = runtime
        .start_with_context(&local_req.key, plugin, prepare)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("worker entered preparation");

    assert!(matches!(
        runtime.compact_unsuccessful(&local_req.key).await,
        Err(Error::Job(JobError::Conflict))
    ));
    assert!(!saw_cancel.load(std::sync::atomic::Ordering::SeqCst));

    // Externally cancel + settle in SQL while the local worker is still active.
    jobs.cancel(&local_req.key).await.unwrap();
    assert!(settle(&jobs, &local_req.key).await);

    // Now runtime.compact_unsuccessful joins the active worker, removes local stage files,
    // and compacts SQL rows + frees archived_rows.
    let receipt = tokio::time::timeout(
        Duration::from_secs(5),
        runtime.compact_unsuccessful(&local_req.key),
    )
    .await
    .expect("compact_unsuccessful must not stall on active worker")
    .unwrap();
    assert_eq!(receipt.state, JobState::Cancelled);
    assert!(saw_cancel.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(runtime.reserved_staging_bytes(), 256);
    assert!(!staging_root.join(&local_stage).exists());
    assert!(
        !staging_root
            .join(&local_stage)
            .with_extension("chunks")
            .exists()
    );
    assert!(staging_root.join(&keep_stage).exists());
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &local_req.key).await,
        0
    );

    // CompletionObserver re-entry returned Err(Error::Invalid(_)).
    let obs = observer_result.lock().unwrap().clone().unwrap_or_default();
    assert!(
        obs.starts_with("invalid:"),
        "expected Invalid from completion observer, got {obs}"
    );

    // Foreign-node settled job compacts cleanly without touching local stages.
    let foreign_receipt = runtime
        .compact_unsuccessful(&foreign_req.key)
        .await
        .unwrap();
    assert_eq!(foreign_receipt.key, foreign_req.key);
    assert_eq!(foreign_receipt.state, JobState::Failed);
    assert_eq!(runtime.reserved_staging_bytes(), 256);

    // Concurrent idempotent calls return the same receipt without double-decrement.
    let (a, b) = tokio::join!(
        runtime.compact_unsuccessful(&local_req.key),
        runtime.compact_unsuccessful(&local_req.key),
    );
    assert_eq!(a.unwrap(), receipt);
    assert_eq!(b.unwrap(), receipt);

    assert_eq!(
        jobs.quota_usage(JobBudget::default()).await.unwrap(),
        JobQuotaUsage {
            accepted: 1, // keep_req only
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: 0,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    runtime.close().await.unwrap();
    assert!(matches!(
        runtime.compact_unsuccessful(&local_req.key).await,
        Err(Error::Closed)
    ));

    plugin_stop.cancel();
    let _ = server_task.await;
    host.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn unreclaimed_file_obligations_block_unsuccessful_compaction_and_offline_compacting() {
    let tmp = tempfile::tempdir().unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();
    let ns = "unreclaimed-obligations";

    // Case 1: Settled failed job with a prepared & sealed UNPUBLISHED file intent
    // (file_hash IS NOT NULL, intent IS NOT NULL, item_id IS NULL, publication IS NULL).
    let file_req = make_request(ns, "01-sealed-unpublished", &node);
    let file_hash = "d".repeat(64);
    let f = ItemFile {
        hash: file_hash.clone(),
        size: 128,
        media_type: "application/octet-stream".into(),
    };
    jobs.submit(file_req.clone()).await.unwrap();
    retain(&jobs, &file_req.key).await;
    let claim = jobs
        .claim(&file_req.key, &node, "worker-1", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            file_source(&file_req.source, &file_req.name, f.size),
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.start_staging(&claim, &target.key, &stage)
        .await
        .unwrap();
    jobs.progress(&claim, &target.key, &stage, f.size)
        .await
        .unwrap();
    std::fs::write(staging_root.join(&stage), vec![0xCD; f.size as usize]).unwrap();
    jobs.prepare(&claim, &target.key, Some(f.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &target.key, &f.hash, f.size)
        .await
        .unwrap();
    // Fail BEFORE publish_job_target so item_id and publication remain NULL.
    jobs.fail(&claim, sample_failure("failed before publish"))
        .await
        .unwrap();
    assert!(settle(&jobs, &file_req.key).await);

    // Case 2: Settled failed job with a prepared unpublished directory intent
    // (intent IS NOT NULL, item_id IS NULL, file_hash IS NULL).
    let dir_req = make_request(ns, "02-prepared-dir", &node);
    jobs.submit(dir_req.clone()).await.unwrap();
    retain(&jobs, &dir_req.key).await;
    let d_claim = jobs
        .claim(&dir_req.key, &node, "worker-1", 60_000)
        .await
        .unwrap();
    let d_target = jobs
        .record_root(&d_claim, dir_source(&dir_req.source, &dir_req.name))
        .await
        .unwrap();
    jobs.pin_publication(&d_claim, &d_target.key).await.unwrap();
    jobs.prepare(&d_claim, &d_target.key, None).await.unwrap();
    jobs.fail(&d_claim, sample_failure("dir failed before publish"))
        .await
        .unwrap();
    assert!(settle(&jobs, &dir_req.key).await);

    // Strict offline::check ALLOWS unreclaimed obligations on settled/archived jobs.
    fixture_store::check(store.connection()).await.unwrap();
    let usage_before = jobs.quota_usage(JobBudget::default()).await.unwrap();
    assert_eq!(usage_before.archived_rows, 4);

    // SQL-level compact_unsuccessful MUST reject both with JobError::Conflict.
    assert!(matches!(
        jobs.compact_unsuccessful(&file_req.key).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        jobs.compact_unsuccessful(&dir_req.key).await,
        Err(JobError::Conflict)
    ));

    // Runtime-level compact_unsuccessful MUST reject with Conflict and leave target,
    // file_obligations, and quota untouched.
    let runtime = IngestRuntime::open(
        store.clone(),
        cas,
        &staging_root,
        Config {
            provider_capacity: Host::new().capacity(),
            lease_ms: 30_000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes: 2048,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        runtime.compact_unsuccessful(&file_req.key).await,
        Err(Error::Job(JobError::Conflict))
    ));
    assert!(matches!(
        runtime.compact_unsuccessful(&dir_req.key).await,
        Err(Error::Job(JobError::Conflict))
    ));
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &file_req.key).await,
        1
    );
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &dir_req.key).await,
        1
    );
    assert_eq!(
        jobs.quota_usage(JobBudget::default()).await.unwrap(),
        usage_before
    );
    let tx = lock_tx(&store).await;
    let obligations = JobStore::file_obligations_in_transaction(&tx, &file_hash, MAX_PAGE)
        .await
        .unwrap();
    assert!(
        obligations
            .targets
            .iter()
            .any(|t| t.job.key() == &file_req.key && t.role == JobTargetFileRole::RetainedWork)
    );
    assert!(
        obligations
            .targets
            .iter()
            .any(|t| t.job.key() == &dir_req.key && t.role == JobTargetFileRole::UnresolvedHash)
    );
    tx.rollback().await.unwrap();

    // offline::check MUST reject a forced compacting_archived row that still carries
    // an unreclaimed file obligation.
    let tx = lock_tx(&store).await;
    tx.execute(
        Query::update()
            .table(Alias::new("weft_ingest_job"))
            .value(Alias::new("details"), "compacting_archived")
            .value(Alias::new("request"), Option::<Vec<u8>>::None)
            .and_where(Expr::col(Alias::new("namespace")).eq(&file_req.key.namespace))
            .and_where(Expr::col(Alias::new("command_id")).eq(&file_req.key.command_id)),
    )
    .await
    .unwrap();
    assert!(fixture_store::check_recoverable(&tx).await.is_err());
    tx.rollback().await.unwrap();

    runtime.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn runtime_compact_unsuccessful_stale_epoch_fences_before_stage_removal_and_db_mutation() {
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let db_url = format!("sqlite:{}", tmp.path().join("runtime-fence.db").display());
    fixture_store::migrate(&db_url).await.unwrap();

    let store_a = Arc::new(Store::open_existing(&db_url).await.unwrap());
    let store_b = Arc::new(Store::open_existing(&db_url).await.unwrap());
    let epoch_a = store_a
        .promote_writer_epoch(Some(1), "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);

    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let jobs_a = JobStore::new(&store_a);
    let jobs_b = JobStore::new(&store_b);
    let node = store_a.identity().await.unwrap();
    let ns = "runtime-stale-fence";

    // Timing A: job settled before Host B promotes writer_epoch (2 -> 3).
    let req_stale = make_request(ns, "01-stale-before-call", &node);
    let stage_stale = format!("{}.part", uuid::Uuid::now_v7());
    stage_and_fail_retained(&jobs_a, &staging_root, &req_stale, &stage_stale, 512).await;

    // Timing B: job with an active local worker where Host B promotes epoch DURING join.
    let req_mid_join = make_request(ns, "02-promoted-mid-join", &node);
    let stage_mid_join = format!("{}.part", uuid::Uuid::now_v7());
    stage_and_fail_retained(&jobs_a, &staging_root, &req_mid_join, &stage_mid_join, 384).await;

    let host = Host::new();
    let sock = tmp.path().join("stub.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let server = PluginServer::new(StubPlugin).unwrap();
    let plugin_stop = CancellationToken::new();
    let server_stop = plugin_stop.clone();
    let server_task = tokio::spawn(async move { server.serve(listener, server_stop).await });
    let plugin = host
        .register(Registration {
            plugin_id: "test-provider".into(),
            artifact: "fixture-v1".into(),
            endpoint: Endpoint::DevelopmentSocket(sock),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        })
        .await
        .unwrap();

    let runtime_a = IngestRuntime::open(
        store_a.clone(),
        cas,
        &staging_root,
        Config {
            provider_capacity: host.capacity(),
            lease_ms: 60_000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes: 4096,
        },
    )
    .await
    .unwrap();
    assert_eq!(runtime_a.reserved_staging_bytes(), 512 + 384);

    // Start local worker for req_mid_join whose prepare callback promotes store_b (2 -> 3)
    // right as it exits on cancellation!
    let entered = Arc::new(Notify::new());
    let entered_cb = entered.clone();
    let promote_store_b = store_b.clone();
    let prepare: weft_ingest::ContextPreparation = Arc::new(move |_attempt, stop| {
        let entered = entered_cb.clone();
        let store_b = promote_store_b.clone();
        Box::pin(async move {
            entered.notify_one();
            stop.cancelled().await;
            let next_epoch = store_b
                .promote_writer_epoch(Some(2), "host-b")
                .await
                .unwrap();
            assert_eq!(next_epoch, 3);
            Err(ConnectError::canceled("host-b promoted during join"))
        })
    });
    let _handle = runtime_a
        .start_with_context(&req_mid_join.key, plugin, prepare)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("worker entered preparation");

    // Settle BOTH jobs under Host A (epoch 2).
    assert!(settle(&jobs_a, &req_stale.key).await);
    jobs_a.cancel(&req_mid_join.key).await.unwrap();
    assert!(settle(&jobs_a, &req_mid_join.key).await);

    // Timing B check: precheck succeeds at epoch 2, worker join triggers Host B promotion
    // to epoch 3, then revalidation right before remove_withdrawn_stages MUST abort with
    // Error::Fenced WITHOUT deleting stage_mid_join or mutating DB state!
    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(5),
            runtime_a.compact_unsuccessful(&req_mid_join.key),
        )
        .await
        .expect("compact_unsuccessful timed out"),
        Err(Error::Fenced)
    ));
    assert!(staging_root.join(&stage_mid_join).exists());
    assert!(
        staging_root
            .join(&stage_mid_join)
            .with_extension("chunks")
            .exists()
    );
    assert_eq!(runtime_a.reserved_staging_bytes(), 512 + 384);
    assert!(matches!(
        jobs_b.query(&req_mid_join.key).await.unwrap(),
        JobRecord::Full(_)
    ));
    assert_eq!(
        count_rows(
            store_b.connection(),
            "weft_ingest_target",
            &req_mid_join.key
        )
        .await,
        1
    );

    // Timing A check: Host A is now ALREADY stale (epoch 2 vs DB epoch 3). Calling
    // runtime_a.compact_unsuccessful on req_stale MUST fail immediately with Error::Fenced
    // WITHOUT removing stage_stale or mutating DB state!
    assert!(matches!(
        runtime_a.compact_unsuccessful(&req_stale.key).await,
        Err(Error::Fenced)
    ));
    assert!(staging_root.join(&stage_stale).exists());
    assert!(
        staging_root
            .join(&stage_stale)
            .with_extension("chunks")
            .exists()
    );
    assert_eq!(runtime_a.reserved_staging_bytes(), 512 + 384);
    assert!(matches!(
        jobs_b.query(&req_stale.key).await.unwrap(),
        JobRecord::Full(_)
    ));
    assert_eq!(
        count_rows(store_b.connection(), "weft_ingest_target", &req_stale.key).await,
        1
    );

    // Authorized Host B (epoch 3) can compact both cleanly.
    jobs_b.compact_unsuccessful(&req_stale.key).await.unwrap();
    jobs_b
        .compact_unsuccessful(&req_mid_join.key)
        .await
        .unwrap();
    assert_eq!(
        jobs_b
            .quota_usage(JobBudget::default())
            .await
            .unwrap()
            .archived_rows,
        0
    );

    // runtime_a retained the Fenced error from Timing B's spawned task on close(); verify drain.
    let _ = runtime_a.close().await;
    plugin_stop.cancel();
    let _ = server_task.await;
    host.close().await.unwrap();
    drop(runtime_a);
    drop((jobs_a, jobs_b));
    fixture_store::check(store_b.connection()).await.unwrap();
    Arc::try_unwrap(store_a)
        .unwrap_or_else(|_| panic!("store_a still referenced"))
        .close()
        .await
        .unwrap();
    Arc::try_unwrap(store_b)
        .unwrap_or_else(|_| panic!("store_b still referenced"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn offline_recovery_resumes_completed_and_unsuccessful_on_promoted_db_with_authorized_fence()
{
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        dir.path().join("promoted-recovery.db").display()
    );
    fixture_store::migrate(&url).await.unwrap();

    let store = Store::open_existing(&url).await.unwrap();
    let epoch = store
        .promote_writer_epoch(Some(1), "host-promoted")
        .await
        .unwrap();
    assert_eq!(epoch, 2);
    let authorized_fence = WriterFence::Active {
        epoch,
        holder_id: "host-promoted".into(),
    };
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();
    let ns = "promoted-recovery";

    // 1. Completed job interrupted in `compacting`.
    let completed_req = make_request(ns, "01-completed", &node);
    jobs.submit(completed_req.clone()).await.unwrap();
    let c_claim = jobs
        .claim(&completed_req.key, &node, "w", 60_000)
        .await
        .unwrap();
    let c_root = dir_source(&completed_req.source, &completed_req.name);
    jobs.record_root(&c_claim, c_root.clone()).await.unwrap();
    publish_folder(&store, &jobs, &c_claim, &c_root.key()).await;
    jobs.record_page(&c_claim, &c_root.key(), &[], Default::default())
        .await
        .unwrap();
    jobs.complete(&c_claim).await.unwrap();
    store
        .connection()
        .execute(Table::rename().table(Alias::new("weft_ingest_quota"), "fixture_quota_missing"))
        .await
        .unwrap();
    assert!(matches!(
        jobs.compact_completed(&completed_req.key).await,
        Err(JobError::Database(_))
    ));
    store
        .connection()
        .execute(Table::rename().table("fixture_quota_missing", Alias::new("weft_ingest_quota")))
        .await
        .unwrap();

    // 2. Archived unsuccessful job interrupted in `compacting_archived`.
    let arch_req = make_request(ns, "02-archived", &node);
    create_failed_job_with_children(&store, &jobs, &arch_req, 3, 2).await;
    assert!(settle(&jobs, &arch_req.key).await);
    interrupt_unsuccessful(
        &store,
        std::slice::from_ref(&arch_req.key),
        "weft_ingest_quota",
    )
    .await;

    assert!(matches!(
        jobs.query(&completed_req.key).await.unwrap(),
        JobRecord::Compacting(_)
    ));
    assert!(matches!(
        jobs.query(&arch_req.key).await.unwrap(),
        JobRecord::CompactingUnsuccessful(_)
    ));
    drop(jobs);
    store.close().await.unwrap();

    let connection = Database::connect(format!("{url}?mode=rw")).await.unwrap();

    // Unauthorized fences (Unfenced, ReadOnly, stale epoch, wrong holder) MUST fail with Fenced
    // and make zero progress.
    for bad_fence in [
        WriterFence::Unfenced,
        WriterFence::ReadOnly,
        WriterFence::Active {
            epoch: 1,
            holder_id: "host-promoted".into(),
        },
        WriterFence::Active {
            epoch: 2,
            holder_id: "wrong-holder".into(),
        },
    ] {
        assert!(
            matches!(
                resume_offline_job_compactions(&connection, &bad_fence, None, 128).await,
                Err(JobError::Fenced)
            ),
            "expected Fenced for {bad_fence:?}"
        );
    }
    assert!(matches!(
        JobStore::query_connection(&connection, &completed_req.key)
            .await
            .unwrap(),
        JobRecord::Compacting(_)
    ));
    assert!(matches!(
        JobStore::query_connection(&connection, &arch_req.key)
            .await
            .unwrap(),
        JobRecord::CompactingUnsuccessful(_)
    ));

    // Authorized fence succeeds and completes both jobs!
    let page = resume_offline_job_compactions(&connection, &authorized_fence, None, 128)
        .await
        .unwrap();
    assert_eq!(
        page.jobs,
        vec![completed_req.key.clone(), arch_req.key.clone()]
    );
    assert!(page.exhausted);
    assert!(matches!(
        JobStore::query_connection(&connection, &completed_req.key)
            .await
            .unwrap(),
        JobRecord::Compacted(_)
    ));
    assert!(matches!(
        JobStore::query_connection(&connection, &arch_req.key)
            .await
            .unwrap(),
        JobRecord::CompactedUnsuccessful(_)
    ));
    assert_eq!(
        JobStore::quota_usage_connection(&connection, JobBudget::default())
            .await
            .unwrap(),
        JobQuotaUsage {
            accepted: 0,
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: 0,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );
    fixture_store::check(&connection).await.unwrap();
    connection.close().await.unwrap();
}

#[tokio::test]
async fn compact_completed_rejects_compacting_and_compacted_unsuccessful_with_zero_deletions() {
    let tmp = tempfile::tempdir().unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();
    let ns = "completed-compactor-guard";

    // Create an archived unsuccessful job with 132 targets (130 files + 2 dirs) and
    // 130 extra placements (> MAX_PAGE=128) so page 1 commits `compacting_archived`
    // and deletes 128 placements, and page 2 aborts leaving 2 placements AND 132 targets!
    let req = make_request(ns, "01-compacting-unsuccessful", &node);
    create_failed_job_with_children(&store, &jobs, &req, 130, 130).await;
    assert!(settle(&jobs, &req.key).await);

    store
        .connection()
        .execute_unprepared(
            "CREATE TRIGGER fixture_keep_details \
             BEFORE DELETE ON weft_ingest_placement \
             WHEN (SELECT COUNT(*) FROM weft_ingest_placement \
                   WHERE namespace = OLD.namespace AND command_id = OLD.command_id) <= 2 \
             BEGIN SELECT RAISE(ABORT, 'hold placements'); END;",
        )
        .await
        .unwrap();
    assert!(matches!(
        jobs.compact_unsuccessful(&req.key).await,
        Err(JobError::Database(_))
    ));
    store
        .connection()
        .execute_unprepared("DROP TRIGGER fixture_keep_details;")
        .await
        .unwrap();

    // Still has 2 placements and 132 targets in CompactingUnsuccessful.
    assert!(matches!(
        jobs.query(&req.key).await.unwrap(),
        JobRecord::CompactingUnsuccessful(_)
    ));
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_placement", &req.key).await,
        2
    );
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &req.key).await,
        132
    );

    // Calling JobStore::compact_completed MUST return Conflict with ZERO deletions!
    assert!(matches!(
        jobs.compact_completed(&req.key).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_placement", &req.key).await,
        2
    );
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &req.key).await,
        132
    );

    // Calling IngestRuntime::compact_completed MUST also return Conflict with ZERO deletions!
    let runtime = IngestRuntime::open(
        store.clone(),
        cas,
        &staging_root,
        Config {
            provider_capacity: Host::new().capacity(),
            lease_ms: 30_000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes: 2048,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        runtime.compact_completed(&req.key).await,
        Err(Error::Job(JobError::Conflict))
    ));
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_placement", &req.key).await,
        2
    );
    assert_eq!(
        count_rows(store.connection(), "weft_ingest_target", &req.key).await,
        132
    );

    // Finish unsuccessful compaction cleanly, then verify compact_completed also rejects
    // CompactedUnsuccessful with Conflict.
    jobs.compact_unsuccessful(&req.key).await.unwrap();
    assert!(matches!(
        jobs.query(&req.key).await.unwrap(),
        JobRecord::CompactedUnsuccessful(_)
    ));
    assert!(matches!(
        jobs.compact_completed(&req.key).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        runtime.compact_completed(&req.key).await,
        Err(Error::Job(JobError::Conflict))
    ));

    let _ = runtime.close().await;
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn foreign_node_unsuccessful_compaction_atomic_zero_detail_and_rejects_detail_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let local_node = store.identity().await.unwrap();
    let foreign_node = format!("foreign-{}", uuid::Uuid::now_v7());
    let ns = "foreign-compaction";

    // 1. Foreign job WITH detail rows (targets + placements) -> MUST be rejected with Conflict!
    let foreign_with_details = make_request(ns, "01-foreign-details", &foreign_node);
    create_failed_job_with_children(&store, &jobs, &foreign_with_details, 2, 1).await;
    assert!(settle(&jobs, &foreign_with_details.key).await); // 1 + 4 + 1 = 6 archive rows

    // 2. Foreign zero-detail archived job (0 targets, 0 placements).
    let foreign_zero_arch = make_request(ns, "02-foreign-zero-arch", &foreign_node);
    create_unrooted_failed_retained(&jobs, &foreign_zero_arch).await;
    assert!(settle(&jobs, &foreign_zero_arch.key).await); // +1 archive row = 7

    // Fill remaining archive rows using local jobs so we can also create a zero-detail
    // foreign `settled_full` job!
    let mut left = MAX_ARCHIVE_ROWS as usize - 7;
    let mut idx = 0;
    while left > 0 {
        let req = make_request(ns, &format!("03-local-fill-{idx:02}"), &local_node);
        idx += 1;
        if left >= 1024 {
            create_failed_job_with_children(&store, &jobs, &req, 1022, 0).await;
            left -= 1024;
        } else if left >= 2 {
            create_failed_job_with_children(&store, &jobs, &req, left - 2, 0).await;
            left = 0;
        } else {
            create_unrooted_failed_retained(&jobs, &req).await;
            left = 0;
        }
        assert!(settle(&jobs, &req.key).await);
    }
    assert_eq!(
        jobs.quota_usage(JobBudget::default())
            .await
            .unwrap()
            .archived_rows,
        MAX_ARCHIVE_ROWS as usize
    );

    // 3. Foreign zero-detail settled_full job (0 targets, 0 placements, accepted += 1).
    let foreign_zero_sf = make_request(ns, "04-foreign-zero-sf", &foreign_node);
    create_unrooted_failed_retained(&jobs, &foreign_zero_sf).await;
    assert!(!settle(&jobs, &foreign_zero_sf.key).await);
    assert_eq!(
        jobs.quota_usage(JobBudget::default())
            .await
            .unwrap()
            .accepted,
        1
    );

    // Foreign job WITH details is rejected by both JobStore and IngestRuntime without mutation.
    assert!(matches!(
        jobs.compact_unsuccessful(&foreign_with_details.key).await,
        Err(JobError::Conflict)
    ));
    let runtime = IngestRuntime::open(
        store.clone(),
        cas,
        &staging_root,
        Config {
            provider_capacity: Host::new().capacity(),
            lease_ms: 30_000,
            call_timeout: Duration::from_secs(15),
            max_staging_bytes: 2048,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        runtime
            .compact_unsuccessful(&foreign_with_details.key)
            .await,
        Err(Error::Job(JobError::Conflict))
    ));
    assert_eq!(
        count_rows(
            store.connection(),
            "weft_ingest_target",
            &foreign_with_details.key
        )
        .await,
        4
    );
    assert_eq!(
        count_rows(
            store.connection(),
            "weft_ingest_placement",
            &foreign_with_details.key
        )
        .await,
        1
    );

    // Interrupting weft_ingest_quota on zero-detail foreign jobs MUST NOT strand them in an
    // intermediate foreign `compacting_*` state: single atomic tx rolls back cleanly and
    // strict offline::check stays green!
    interrupt_unsuccessful(
        &store,
        &[foreign_zero_arch.key.clone(), foreign_zero_sf.key.clone()],
        "weft_ingest_quota",
    )
    .await;
    assert!(matches!(
        jobs.query(&foreign_zero_arch.key).await.unwrap(),
        JobRecord::Full(_)
    ));
    assert!(matches!(
        jobs.query(&foreign_zero_sf.key).await.unwrap(),
        JobRecord::Full(_)
    ));
    fixture_store::check(store.connection()).await.unwrap();

    // Now compact both zero-detail foreign jobs cleanly (one via JobStore, one via Runtime).
    let r_arch = jobs
        .compact_unsuccessful(&foreign_zero_arch.key)
        .await
        .unwrap();
    assert_eq!(r_arch.state, JobState::Failed);
    let r_sf = runtime
        .compact_unsuccessful(&foreign_zero_sf.key)
        .await
        .unwrap();
    assert_eq!(r_sf.state, JobState::Failed);

    assert!(matches!(
        jobs.query(&foreign_zero_arch.key).await.unwrap(),
        JobRecord::CompactedUnsuccessful(_)
    ));
    assert!(matches!(
        jobs.query(&foreign_zero_sf.key).await.unwrap(),
        JobRecord::CompactedUnsuccessful(_)
    ));
    assert_eq!(
        jobs.quota_usage(JobBudget::default()).await.unwrap(),
        JobQuotaUsage {
            accepted: 0,
            max_jobs: DEFAULT_JOB_BUDGET as usize,
            archived_rows: MAX_ARCHIVE_ROWS as usize - 1,
            max_archive_rows: MAX_ARCHIVE_ROWS as usize,
        }
    );

    runtime.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}
