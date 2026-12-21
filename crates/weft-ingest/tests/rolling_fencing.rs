#![cfg(unix)]

#[path = "support/store.rs"]
mod fixture_store;

use std::{collections::BTreeSet, fs, sync::Arc, time::Duration};
use weft_core::{
    files::{FileStore, FileWriterFence},
    managed_files::ManagedFiles,
};
use weft_ingest::{
    Config, Error, HandoffClaimExpectation, IngestRuntime, JobKey, JobState, JobStore,
    ProviderCapacity, SubmitJob,
    jobs::{JobCheckpoints, JobError, SourceTarget, TransferCheckpoint, publish_job_target},
};
use weft_storage::{
    Store, WriterFence,
    items::{ItemFile, ItemSpaceKey},
};

fn runtime_config() -> Config {
    Config {
        provider_capacity: ProviderCapacity::new(2, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: Duration::from_secs(5),
        max_staging_bytes: 16 * 1024 * 1024,
    }
}

fn submit_request_in_namespace(namespace: &str, node: &str, command_id: &str) -> SubmitJob {
    SubmitJob {
        key: JobKey {
            namespace: namespace.into(),
            command_id: command_id.into(),
        },
        publication_scope: "scope-1".into(),
        target_node: node.into(),
        plugin_id: "test-plugin".into(),
        artifact: "v1".into(),
        space: ItemSpaceKey {
            app_id: "rolling-app".into(),
            workspace_id: "ws-1".into(),
        },
        parent_item_id: None,
        source: format!("source/{namespace}/{command_id}"),
        incremental: None,
        expected_root: None,
        name: format!("file-{command_id}.bin"),
        max_file_bytes: 8 * 1024 * 1024,
    }
}

fn submit_request(node: &str, command_id: &str) -> SubmitJob {
    submit_request_in_namespace("rolling", node, command_id)
}

fn file_source(id: &str, size: u64) -> SourceTarget {
    SourceTarget {
        id: id.into(),
        version: "v1".into(),
        name: format!("{id}.bin"),
        directory: false,
        size: Some(size),
        public_metadata: Vec::new(),
    }
}

#[tokio::test]
async fn stale_epoch_fences_all_job_store_writes_with_zero_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("ingest-fence.db").display());
    fixture_store::migrate(&url).await.unwrap();

    let store_a = Store::open_existing(&url).await.unwrap();
    let store_b = Store::open_existing(&url).await.unwrap();
    let store_ro = Store::open_existing(&url).await.unwrap();
    store_ro.set_writer_fence(WriterFence::ReadOnly);

    let node = store_a.identity().await.unwrap();
    let worker_a = uuid::Uuid::now_v7().to_string();

    // Host A promotes 1 -> 2 and sets up a running job with staged progress.
    let epoch_a = store_a
        .promote_writer_epoch(Some(1), "host-a")
        .await
        .unwrap();
    assert_eq!(epoch_a, 2);

    let jobs_a = JobStore::new(&store_a);
    let jobs_b = JobStore::new(&store_b);
    let jobs_ro = JobStore::new(&store_ro);

    let req = submit_request(&node, "cmd-1");
    let key = req.key.clone();
    jobs_a.submit(req.clone()).await.unwrap();
    let claim_a = jobs_a.claim(&key, &node, &worker_a, 30_000).await.unwrap();
    let root = jobs_a
        .record_root(&claim_a, file_source("f1", 1024))
        .await
        .unwrap();
    jobs_a.pin_publication(&claim_a, &root.key).await.unwrap();
    let stage_name = format!("{}.part", uuid::Uuid::now_v7());
    jobs_a
        .start_staging(&claim_a, &root.key, &stage_name)
        .await
        .unwrap();
    jobs_a
        .progress(&claim_a, &root.key, &stage_name, 512)
        .await
        .unwrap();

    let expect_a = HandoffClaimExpectation {
        attempt: claim_a.snapshot().attempt as i64,
        worker_id: worker_a.clone(),
        claim_token: Some(claim_a.lease_proof().token),
    };

    // ReadOnly store rejects writes immediately with JobError::Fenced.
    assert!(matches!(
        jobs_ro.submit(submit_request(&node, "cmd-ro")).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_ro.claim(&key, &node, &worker_a, 30_000).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_ro.heartbeat(&claim_a, 30_000).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_ro
            .adopt_lease_for_handoff(&key, &expect_a, "ro-worker", 30_000)
            .await,
        Err(JobError::Fenced)
    ));

    // Reopened Unfenced Store + JobStore must fail closed once an epoch has been promoted (P0 #1).
    let store_reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(store_reopened.writer_fence(), WriterFence::Unfenced);
    let jobs_reopened = JobStore::new(&store_reopened);
    assert!(matches!(
        jobs_reopened
            .submit(submit_request(&node, "cmd-reopen"))
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_reopened.heartbeat(&claim_a, 30_000).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_reopened
            .adopt_lease_for_handoff(&key, &expect_a, "reopen-worker", 30_000)
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(jobs_reopened.begin().await, Err(JobError::Fenced)));
    drop(jobs_reopened);
    store_reopened.close().await.unwrap();

    // Host B promotes epoch 2 -> 3, fencing Host A!
    let epoch_b = store_b
        .promote_writer_epoch(Some(epoch_a), "host-b")
        .await
        .unwrap();
    assert_eq!(epoch_b, 3);

    let before_job = jobs_b.query(&key).await.unwrap().into_full().unwrap();
    let before_target = jobs_b.target(&key, &root.key).await.unwrap();

    let item_file = ItemFile {
        hash: "b".repeat(64),
        size: 1024,
        media_type: "application/octet-stream".into(),
    };
    let progress_update = [TransferCheckpoint {
        target: root.key.clone(),
        stage: stage_name.clone(),
        bytes: 1024,
    }];

    // Every write path on stale Host A must fail with JobError::Fenced.
    assert!(matches!(
        jobs_a.submit(submit_request(&node, "cmd-stale")).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a.heartbeat(&claim_a, 30_000).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a
            .progress_batch(&claim_a, &progress_update, Some(30_000))
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a
            .progress_for_jobs(&[JobCheckpoints {
                claim: &claim_a,
                updates: &progress_update,
                renew_ms: 30_000,
            }])
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a
            .prepare_with_progress(
                &claim_a,
                &root.key,
                item_file.clone(),
                &progress_update,
                30_000
            )
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        publish_job_target(&store_a, &claim_a, &root.key).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a.complete(&claim_a).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(jobs_a.cancel(&key).await, Err(JobError::Fenced)));
    assert!(matches!(
        jobs_a.pause(&claim_a).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a.mark_projected(&key, &root.key).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_a
            .adopt_lease_for_handoff(&key, &expect_a, "stale-worker", 30_000)
            .await,
        Err(JobError::Fenced)
    ));

    // Zero DB mutation occurred on any table!
    assert!(matches!(
        jobs_b
            .query(&JobKey {
                namespace: "rolling".into(),
                command_id: "cmd-stale".into(),
            })
            .await,
        Err(JobError::NotFound)
    ));
    let after_job = jobs_b.query(&key).await.unwrap().into_full().unwrap();
    let after_target = jobs_b.target(&key, &root.key).await.unwrap();
    assert_eq!(after_job.state, before_job.state);
    assert_eq!(after_job.revision, before_job.revision);
    assert_eq!(after_target.staged_bytes, before_target.staged_bytes);
    assert_eq!(
        after_target.high_water_bytes,
        before_target.high_water_bytes
    );
    assert!(after_target.intent.is_none());

    // Host B (active epoch 3) adopts the lease and finishes the job cleanly.
    let adopted = jobs_b
        .adopt_lease_for_handoff(&key, &expect_a, "host-b-worker", 30_000)
        .await
        .unwrap();
    jobs_b
        .prepare_with_progress(
            &adopted,
            &root.key,
            item_file.clone(),
            &progress_update,
            30_000,
        )
        .await
        .unwrap();
    jobs_b
        .sealed(&adopted, &root.key, &item_file.hash, item_file.size)
        .await
        .unwrap();
    publish_job_target(&store_b, &adopted, &root.key)
        .await
        .unwrap();
    let completed = jobs_b.complete(&adopted).await.unwrap();
    assert_eq!(completed.state, JobState::Completed);

    drop((jobs_ro, jobs_a, jobs_b));
    store_ro.close().await.unwrap();
    store_a.close().await.unwrap();
    store_b.close().await.unwrap();
}

#[tokio::test]
async fn adopt_lease_for_handoff_preserves_attempt_and_target_progress() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("handoff.db").display());
    fixture_store::migrate(&url).await.unwrap();

    let store_a = Store::open_existing(&url).await.unwrap();
    let store_b = Store::open_existing(&url).await.unwrap();
    let node = store_a.identity().await.unwrap();
    let worker_a = uuid::Uuid::now_v7().to_string();
    let worker_b = uuid::Uuid::now_v7().to_string();

    store_a
        .promote_writer_epoch(Some(1), "host-a")
        .await
        .unwrap();
    let jobs_a = JobStore::new(&store_a);
    let jobs_b = JobStore::new(&store_b);

    let req = submit_request(&node, "cmd-handoff");
    let key = req.key.clone();
    jobs_a.submit(req).await.unwrap();

    // Non-running (pending) job cannot be adopted.
    let initial_expect = HandoffClaimExpectation {
        attempt: 1,
        worker_id: worker_a.clone(),
        claim_token: None,
    };
    assert!(matches!(
        jobs_a
            .adopt_lease_for_handoff(&key, &initial_expect, &worker_b, 30_000)
            .await,
        Err(JobError::LeaseLost)
    ));

    let claim_a = jobs_a.claim(&key, &node, &worker_a, 30_000).await.unwrap();
    assert_eq!(claim_a.snapshot().attempt, 1);
    let root = jobs_a
        .record_root(&claim_a, file_source("big-file", 8192))
        .await
        .unwrap();
    jobs_a.pin_publication(&claim_a, &root.key).await.unwrap();
    let stage_name = format!("{}.part", uuid::Uuid::now_v7());
    jobs_a
        .start_staging(&claim_a, &root.key, &stage_name)
        .await
        .unwrap();
    jobs_a
        .progress(&claim_a, &root.key, &stage_name, 4096)
        .await
        .unwrap();
    // Simulate restart on the same stage with fewer verified prefix bytes so
    // staged_bytes (2048) < high_water_bytes (4096).
    jobs_a
        .start_staging(&claim_a, &root.key, &stage_name)
        .await
        .unwrap();
    jobs_a
        .progress(&claim_a, &root.key, &stage_name, 2048)
        .await
        .unwrap();
    let before_job = jobs_a.query(&key).await.unwrap().into_full().unwrap();
    let before_target = jobs_a.target(&key, &root.key).await.unwrap();
    assert_eq!(
        before_target.stage_name.as_deref(),
        Some(stage_name.as_str())
    );
    assert_eq!(before_target.staged_bytes, 2048);
    assert_eq!(before_target.high_water_bytes, 4096);

    // Cutover: Host B promotes epoch 2 -> 3 and validates expected claim identity atomically.
    store_b
        .promote_writer_epoch(Some(2), "host-b")
        .await
        .unwrap();

    // Mismatched attempt, worker_id, or claim_token must fail with LeaseLost without mutating the row.
    assert!(matches!(
        jobs_b
            .adopt_lease_for_handoff(
                &key,
                &HandoffClaimExpectation {
                    attempt: 2,
                    worker_id: worker_a.clone(),
                    claim_token: None,
                },
                &worker_b,
                45_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_b
            .adopt_lease_for_handoff(
                &key,
                &HandoffClaimExpectation {
                    attempt: 1,
                    worker_id: "other-worker".into(),
                    claim_token: None,
                },
                &worker_b,
                45_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_b
            .adopt_lease_for_handoff(
                &key,
                &HandoffClaimExpectation {
                    attempt: 1,
                    worker_id: worker_a.clone(),
                    claim_token: Some("0".repeat(64)),
                },
                &worker_b,
                45_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));

    let expect_a = HandoffClaimExpectation {
        attempt: before_job.attempt as i64,
        worker_id: worker_a.clone(),
        claim_token: Some(claim_a.lease_proof().token.clone()),
    };
    let claim_b = jobs_b
        .adopt_lease_for_handoff(&key, &expect_a, &worker_b, 45_000)
        .await
        .unwrap();

    assert_eq!(claim_b.snapshot().state, JobState::Running);
    assert_eq!(claim_b.snapshot().attempt, before_job.attempt);
    assert_eq!(
        claim_b.snapshot().worker_id.as_deref(),
        Some(worker_b.as_str())
    );
    assert_eq!(claim_b.snapshot().revision, before_job.revision + 1);
    assert_ne!(claim_b.lease_proof().token, claim_a.lease_proof().token);

    // Target stage_name, staged_bytes, and high_water_bytes are preserved intact.
    let after_target = jobs_b.target(&key, &root.key).await.unwrap();
    assert_eq!(after_target.stage_name, before_target.stage_name);
    assert_eq!(after_target.staged_bytes, 2048);
    assert_eq!(after_target.high_water_bytes, 4096);

    // Old claim token is invalidated even against Host B's store.
    assert!(matches!(
        jobs_b.heartbeat(&claim_a, 30_000).await,
        Err(JobError::LeaseLost)
    ));
    // New adopted claim can heartbeat and advance progress cleanly.
    jobs_b.heartbeat(&claim_b, 30_000).await.unwrap();
    jobs_b
        .progress(&claim_b, &root.key, &stage_name, 6144)
        .await
        .unwrap();
    let progressed = jobs_b.target(&key, &root.key).await.unwrap();
    assert_eq!(progressed.staged_bytes, 6144);
    assert_eq!(progressed.high_water_bytes, 6144);

    // Reclaim scenario (P1 #11): pause and reclaim job on attempt 2; a delayed handoff
    // expecting attempt 1 must fail with LeaseLost and leave attempt 2 untouched.
    jobs_b.pause(&claim_b).await.unwrap();
    let claim_attempt_2 = jobs_b.claim(&key, &node, &worker_b, 30_000).await.unwrap();
    assert_eq!(claim_attempt_2.snapshot().attempt, 2);
    assert!(matches!(
        jobs_b
            .adopt_lease_for_handoff(
                &key,
                &HandoffClaimExpectation {
                    attempt: 1,
                    worker_id: worker_b.clone(),
                    claim_token: None,
                },
                "late-handoff-worker",
                30_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));
    let after_late = jobs_b.query(&key).await.unwrap().into_full().unwrap();
    assert_eq!(after_late.attempt, 2);
    assert_eq!(after_late.worker_id.as_deref(), Some(worker_b.as_str()));
    jobs_b.heartbeat(&claim_attempt_2, 30_000).await.unwrap();

    // Adopting attempt 2 with matching (attempt, worker_id) and claim_token: None succeeds.
    let adopted_2 = jobs_b
        .adopt_lease_for_handoff(
            &key,
            &HandoffClaimExpectation {
                attempt: 2,
                worker_id: worker_b.clone(),
                claim_token: None,
            },
            "worker-c",
            30_000,
        )
        .await
        .unwrap();
    assert_eq!(adopted_2.snapshot().attempt, 2);
    assert_eq!(adopted_2.snapshot().worker_id.as_deref(), Some("worker-c"));

    drop((jobs_a, jobs_b));
    store_a.close().await.unwrap();
    store_b.close().await.unwrap();
}

#[tokio::test]
async fn standby_open_protected_activation_and_rollback_reactivation() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("standby.db").display());
    fixture_store::migrate(&url).await.unwrap();
    let cas_root = dir.path().join("cas");
    let staging_root = dir.path().join("staging");

    let store_a = Arc::new(Store::open_existing(&url).await.unwrap());
    let store_b = Arc::new(Store::open_existing(&url).await.unwrap());
    let node = store_a.identity().await.unwrap();

    let files_a = Arc::new(ManagedFiles::new(FileStore::open(&cas_root).unwrap()));
    let files_b = Arc::new(ManagedFiles::new(FileStore::open(&cas_root).unwrap()));

    // Host A opens actively and holds staging/writer.lock.
    let runtime_a = IngestRuntime::open(
        store_a.clone(),
        files_a.clone(),
        &staging_root,
        runtime_config(),
    )
    .await
    .unwrap();

    // Read persisted worker_id from staging/owner-id so we can claim jobs as this worker.
    let worker_id = uuid::Uuid::from_slice(&fs::read(staging_root.join("owner-id")).unwrap())
        .unwrap()
        .to_string();

    // Create running jobs owned by this worker, including two namespaces sharing
    // the exact same `command_id` to prove P1 #12 preserves full `(namespace, command_id)`.
    let adopted_req = submit_request_in_namespace("ns-a", &node, "cmd-shared");
    let sibling_ns_req = submit_request_in_namespace("ns-b", &node, "cmd-shared");
    let paused_req = submit_request(&node, "cmd-unadopted");
    runtime_a.submit(adopted_req.clone()).await.unwrap();
    runtime_a.submit(sibling_ns_req.clone()).await.unwrap();
    runtime_a.submit(paused_req.clone()).await.unwrap();
    let claim_adopted = runtime_a
        .jobs()
        .claim(&adopted_req.key, &node, &worker_id, 30_000)
        .await
        .unwrap();
    let _claim_sibling_ns = runtime_a
        .jobs()
        .claim(&sibling_ns_req.key, &node, &worker_id, 30_000)
        .await
        .unwrap();
    let _claim_paused = runtime_a
        .jobs()
        .claim(&paused_req.key, &node, &worker_id, 30_000)
        .await
        .unwrap();

    // Seed staging files:
    // 1. Orphan unrecoverable .part + .chunks family (must be swept by activate_writer).
    // 2. Protected UUID stage passed via `.chunks` (BOTH `.chunks` AND `.part` must be preserved — P1 #13).
    // 3. Protected UUID stage passed via bare stem (BOTH `.chunks` AND `.part` must be preserved — P1 #13).
    // 4. Protected non-UUID `"abc.chunks"` + `"abc.part"` (BOTH must be preserved — P1 #13).
    // 5. Protected custom detached file (must NOT error or be swept).
    // 6. staging/transfers/detached.bin (must NOT error or be swept).
    let orphan_id = uuid::Uuid::now_v7().to_string();
    let orphan_stage = format!("{orphan_id}.part");
    let orphan_chunks = format!("{orphan_id}.chunks");
    let protected_uuid = uuid::Uuid::now_v7().to_string();
    let protected_stage = format!("{protected_uuid}.part");
    let protected_chunks = format!("{protected_uuid}.chunks");
    let protected_stem_uuid = uuid::Uuid::now_v7().to_string();
    let protected_stem_part = format!("{protected_stem_uuid}.part");
    let protected_stem_chunks = format!("{protected_stem_uuid}.chunks");
    let protected_custom = "detached-job-42.stage".to_owned();
    let transfers_dir = staging_root.join("transfers");
    fs::create_dir_all(&transfers_dir).unwrap();
    fs::write(staging_root.join(&orphan_stage), b"orphan-bytes").unwrap();
    fs::write(staging_root.join(&orphan_chunks), b"orphan-chunks").unwrap();
    fs::write(staging_root.join(&protected_stage), b"protected-part-bytes").unwrap();
    fs::write(
        staging_root.join(&protected_chunks),
        b"protected-chunks-bytes",
    )
    .unwrap();
    fs::write(staging_root.join(&protected_stem_part), b"stem-part").unwrap();
    fs::write(staging_root.join(&protected_stem_chunks), b"stem-chunks").unwrap();
    fs::write(staging_root.join("abc.part"), b"abc-part-bytes").unwrap();
    fs::write(staging_root.join("abc.chunks"), b"abc-chunks-bytes").unwrap();
    fs::write(
        staging_root.join(&protected_custom),
        b"protected-custom-bytes",
    )
    .unwrap();
    fs::write(transfers_dir.join("detached.bin"), b"transfer-bytes").unwrap();

    // Host B opens in standby while Host A STILL holds staging/writer.lock!
    let runtime_b = IngestRuntime::open_standby(
        store_b.clone(),
        files_b.clone(),
        &staging_root,
        runtime_config(),
        None,
        None,
    )
    .await
    .unwrap();

    // Standby did NOT acquire writer.lock, sweep any file, or alter active jobs.
    assert!(staging_root.join(&orphan_stage).exists());
    assert!(staging_root.join(&protected_stage).exists());
    assert!(staging_root.join(&protected_chunks).exists());
    assert!(staging_root.join("abc.part").exists());
    assert!(staging_root.join("abc.chunks").exists());
    assert!(staging_root.join(&protected_custom).exists());
    assert!(transfers_dir.join("detached.bin").exists());
    // Read-only queries on standby runtime_b.jobs() remain allowed (P1 #8).
    assert_eq!(
        runtime_b
            .jobs()
            .query(&adopted_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Running
    );
    assert!(
        runtime_b
            .jobs()
            .query_with_transfer(&adopted_req.key)
            .await
            .is_ok()
    );
    assert!(
        runtime_b
            .jobs()
            .pending_projections(&adopted_req.key, "", 16)
            .await
            .is_ok()
    );
    assert_eq!(
        runtime_b
            .jobs()
            .query(&sibling_ns_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Running
    );
    assert_eq!(
        runtime_b
            .jobs()
            .query(&paused_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Running
    );

    // Standby rejects BOTH runtime writes AND direct runtime.jobs() writes with Fenced
    // even when the underlying Store is Unfenced (P1 #8)!
    assert!(matches!(
        runtime_b.submit(submit_request(&node, "cmd-standby")).await,
        Err(Error::Fenced)
    ));
    assert!(matches!(
        runtime_b
            .jobs()
            .submit(submit_request(&node, "cmd-standby-direct"))
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        runtime_b
            .jobs()
            .claim(&paused_req.key, &node, &worker_id, 30_000)
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        runtime_b.jobs().cancel(&paused_req.key).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        runtime_b.jobs().heartbeat(&claim_adopted, 30_000).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        runtime_b.jobs().compact_completed(&paused_req.key).await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        runtime_b
            .jobs()
            .adopt_lease_for_handoff(
                &adopted_req.key,
                &HandoffClaimExpectation {
                    attempt: 1,
                    worker_id: worker_id.clone(),
                    claim_token: None,
                },
                "standby-worker",
                30_000,
            )
            .await,
        Err(JobError::Fenced)
    ));
    // Activating Host B while Host A still holds staging/writer.lock fails cleanly.
    assert!(matches!(
        runtime_b
            .activate_writer(&BTreeSet::new(), &BTreeSet::new())
            .await,
        Err(Error::Invalid(_))
    ));

    // Cutover: Host A deactivates (releases staging/writer.lock without closing permanently).
    runtime_a.deactivate_writer().await.unwrap();
    assert!(matches!(
        runtime_a
            .submit(submit_request(&node, "cmd-after-deact"))
            .await,
        Err(Error::Fenced)
    ));
    // Deactivated runtime_a.jobs() ALSO rejects all write mutations with JobError::Fenced (P1 #8).
    assert!(matches!(
        runtime_a
            .jobs()
            .submit(submit_request(&node, "cmd-after-deact-direct"))
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        runtime_a.jobs().cancel(&paused_req.key).await,
        Err(JobError::Fenced)
    ));
    // Read-only queries still succeed on deactivated runtime_a.jobs().
    assert_eq!(
        runtime_a
            .jobs()
            .query(&adopted_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Running
    );

    // Host B activates, protecting stage families via `.chunks` / bare stem and skipping
    // ONLY the exact `(ns-a, cmd-shared)` JobKey (P1 #12 & P1 #13).
    let protected: BTreeSet<String> = [
        protected_chunks.clone(),
        protected_stem_uuid.clone(),
        "abc.chunks".to_owned(),
        protected_custom.clone(),
    ]
    .into_iter()
    .collect();
    let skip_recovery: BTreeSet<JobKey> = [adopted_req.key.clone()].into_iter().collect();
    runtime_b
        .activate_writer(&protected, &skip_recovery)
        .await
        .unwrap();

    // Verify sweeping and normalized stage-family protection (P1 #13)!
    assert!(
        !staging_root.join(&orphan_stage).exists(),
        "unrecoverable orphan .part stage must be swept"
    );
    assert!(
        !staging_root.join(&orphan_chunks).exists(),
        "unrecoverable orphan .chunks stage must be swept"
    );
    assert!(
        staging_root.join(&protected_stage).exists(),
        "protecting <uuid>.chunks must preserve <uuid>.part"
    );
    assert!(
        staging_root.join(&protected_chunks).exists(),
        "protecting <uuid>.chunks must preserve <uuid>.chunks"
    );
    assert!(
        staging_root.join(&protected_stem_part).exists(),
        "protecting bare <uuid> stem must preserve <uuid>.part"
    );
    assert!(
        staging_root.join(&protected_stem_chunks).exists(),
        "protecting bare <uuid> stem must preserve <uuid>.chunks"
    );
    assert!(
        staging_root.join("abc.part").exists(),
        "protecting abc.chunks must preserve abc.part"
    );
    assert!(
        staging_root.join("abc.chunks").exists(),
        "protecting abc.chunks must preserve abc.chunks"
    );
    assert!(
        staging_root.join(&protected_custom).exists(),
        "protected detached file must be preserved"
    );
    assert!(
        transfers_dir.join("detached.bin").exists(),
        "staging/transfers/ contents must be preserved"
    );
    // Verify namespace-aware selective worker recovery (P1 #12)!
    assert_eq!(
        runtime_b
            .jobs()
            .query(&adopted_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Running,
        "exact JobKey (ns-a, cmd-shared) in skip_worker_recovery must remain running"
    );
    assert_eq!(
        runtime_b
            .jobs()
            .query(&sibling_ns_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused,
        "sibling namespace (ns-b, cmd-shared) with same command_id must be recovered to Paused"
    );
    assert_eq!(
        runtime_b
            .jobs()
            .query(&paused_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused,
        "command not in skip_worker_recovery must be paused"
    );

    // Rollback check: Host B deactivates and Host A re-activates on the SAME IngestRuntime!
    runtime_b.deactivate_writer().await.unwrap();
    runtime_a
        .activate_writer(&protected, &skip_recovery)
        .await
        .unwrap();
    let rolled_back = runtime_a
        .submit(submit_request(&node, "cmd-rollback"))
        .await
        .unwrap();
    assert_eq!(rolled_back.state(), JobState::Pending);

    runtime_a.close().await.unwrap();
    runtime_b.close().await.unwrap();
    drop((runtime_a, runtime_b));
    files_a.close().await.unwrap();
    files_b.close().await.unwrap();
    Arc::try_unwrap(store_a)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    Arc::try_unwrap(store_b)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn seal_staged_file_verifies_size_sha256_and_enforces_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("seal.db").display());
    fixture_store::migrate(&url).await.unwrap();
    let cas_root = dir.path().join("cas");
    let staging_root = dir.path().join("staging");

    let store = Arc::new(Store::open_existing(&url).await.unwrap());
    let file_store = FileStore::open(&cas_root).unwrap();
    file_store.advance_writer_epoch(None, 1, "host-a").unwrap();
    let files = Arc::new(ManagedFiles::new(file_store.clone()));

    let runtime = IngestRuntime::open_standby(
        store.clone(),
        files.clone(),
        &staging_root,
        runtime_config(),
        None,
        None,
    )
    .await
    .unwrap();

    let transfers = staging_root.join("transfers");
    fs::create_dir_all(&transfers).unwrap();
    let staged = transfers.join("detached-abc.bin");
    // Known FIPS 180-4 SHA-256 of b"abc":
    let payload = b"abc";
    let expected_sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    fs::write(&staged, payload).unwrap();

    // Standby runtime rejects seal_staged_file with Error::Fenced.
    assert!(matches!(
        runtime.seal_staged_file(&staged, 3, expected_sha256).await,
        Err(Error::Fenced)
    ));

    // Activate runtime.
    runtime
        .activate_writer(&BTreeSet::new(), &BTreeSet::new())
        .await
        .unwrap();

    // Invalid sha256 syntax is rejected.
    assert!(matches!(
        runtime.seal_staged_file(&staged, 3, "not-a-sha256").await,
        Err(Error::Invalid(_))
    ));
    // Symlink path is rejected.
    let symlink = transfers.join("link.bin");
    std::os::unix::fs::symlink(&staged, &symlink).unwrap();
    assert!(matches!(
        runtime.seal_staged_file(&symlink, 3, expected_sha256).await,
        Err(Error::Invalid(_))
    ));
    // Wrong size or wrong sha256 returns Error::SourceChanged without publishing any CAS object
    // or leaking staging temps (P0 #3).
    assert!(matches!(
        runtime.seal_staged_file(&staged, 4, expected_sha256).await,
        Err(Error::SourceChanged)
    ));
    assert!(matches!(
        runtime.seal_staged_file(&staged, 3, &"0".repeat(64)).await,
        Err(Error::SourceChanged)
    ));
    assert_eq!(
        fs::read_dir(cas_root.join("objects")).unwrap().count(),
        0,
        "failed seal_staged_file must never publish a CAS object"
    );
    assert_eq!(
        fs::read_dir(cas_root.join("manifests")).unwrap().count(),
        0,
        "failed seal_staged_file must never publish a CAS manifest"
    );
    assert_eq!(
        fs::read_dir(cas_root.join("staging")).unwrap().count(),
        0,
        "failed seal_staged_file must discard its owned staging temp cleanly"
    );

    // Matching size + sha256 seals cleanly into CAS and returns FileManifest.
    let manifest = runtime
        .seal_staged_file(&staged, 3, expected_sha256)
        .await
        .unwrap();
    assert_eq!(manifest.size, 3);
    assert_eq!(
        fs::read_dir(cas_root.join("staging")).unwrap().count(),
        0,
        "successful seal_staged_file must leave CAS staging clean"
    );
    let mut reader = file_store.open_reader(&manifest.hash).unwrap();
    assert_eq!(reader.read_at(0, 3).unwrap().as_ref(), payload);
    drop(reader);

    // When CAS writer epoch is superseded (1 -> 2), seal_staged_file fails with Error::Fenced!
    let other_cas = FileStore::open(&cas_root).unwrap();
    other_cas
        .advance_writer_epoch(Some(1), 2, "host-b")
        .unwrap();

    let staged_2 = transfers.join("detached-def.bin");
    // Empty file FIPS 180-4 SHA-256:
    let empty_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    fs::write(&staged_2, b"").unwrap();
    assert!(matches!(
        runtime.seal_staged_file(&staged_2, 0, empty_sha256).await,
        Err(Error::Fenced)
    ));

    // ReadOnly CAS fence also returns Error::Fenced.
    file_store.set_writer_fence(FileWriterFence::ReadOnly);
    assert!(matches!(
        runtime.seal_staged_file(&staged_2, 0, empty_sha256).await,
        Err(Error::Fenced)
    ));

    runtime.close().await.unwrap();
    drop(runtime);
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn reclaim_interrupted_handoff_lease_handles_secondary_takeover_and_rejects_invalid_states() {
    use weft_ingest::{
        ExpectedClaimPrecondition,
        jobs::{TargetExclusion, publish_job_target},
    };

    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        dir.path().join("secondary-takeover.db").display()
    );
    fixture_store::migrate(&url).await.unwrap();

    let store_a = Store::open_existing(&url).await.unwrap();
    let store_b = Store::open_existing(&url).await.unwrap();
    let store_c = Store::open_existing(&url).await.unwrap();
    let store_ro = Store::open_existing(&url).await.unwrap();
    store_ro.set_writer_fence(WriterFence::ReadOnly);

    let node = store_a.identity().await.unwrap();
    let worker_a = uuid::Uuid::now_v7().to_string();
    let worker_b = uuid::Uuid::now_v7().to_string();
    let worker_c = uuid::Uuid::now_v7().to_string();

    // Host A promotes 1 -> 2, claims job on attempt 1, stages partial bytes.
    assert_eq!(
        store_a
            .promote_writer_epoch(Some(1), "host-a")
            .await
            .unwrap(),
        2
    );
    let jobs_a = JobStore::new(&store_a);
    let jobs_b = JobStore::new(&store_b);
    let jobs_c = JobStore::new(&store_c);
    let jobs_ro = JobStore::new(&store_ro);

    let req = submit_request(&node, "cmd-secondary");
    let key = req.key.clone();
    jobs_a.submit(req).await.unwrap();
    let claim_a = jobs_a.claim(&key, &node, &worker_a, 30_000).await.unwrap();
    assert_eq!(claim_a.snapshot().attempt, 1);
    let root = jobs_a
        .record_root(&claim_a, file_source("video-1", 4096))
        .await
        .unwrap();
    jobs_a.pin_publication(&claim_a, &root.key).await.unwrap();
    let stage_name = format!("{}.part", uuid::Uuid::now_v7());
    jobs_a
        .start_staging(&claim_a, &root.key, &stage_name)
        .await
        .unwrap();
    jobs_a
        .progress(&claim_a, &root.key, &stage_name, 1024)
        .await
        .unwrap();

    // Host B promotes 2 -> 3 and rotates the DB lease via adopt_lease_for_handoff,
    // then crashes BEFORE updating TransferWorker credentials!
    assert_eq!(
        store_b
            .promote_writer_epoch(Some(2), "host-b")
            .await
            .unwrap(),
        3
    );
    let expect_a = HandoffClaimExpectation {
        attempt: 1,
        worker_id: worker_a.clone(),
        claim_token: Some(claim_a.lease_proof().token.clone()),
    };
    let claim_b = jobs_b
        .adopt_lease_for_handoff(&key, &expect_a, &worker_b, 30_000)
        .await
        .unwrap();
    let rev_after_b = claim_b.snapshot().revision;
    assert_eq!(claim_b.snapshot().attempt, 1);
    assert_eq!(
        claim_b.snapshot().worker_id.as_deref(),
        Some(worker_b.as_str())
    );

    // Host C promotes 3 -> 4 to take over after Host B crashed.
    assert_eq!(
        store_c
            .promote_writer_epoch(Some(3), "host-c")
            .await
            .unwrap(),
        4
    );

    // Normal adopt_lease_for_handoff expecting worker_a fails because Host B already rotated DB.
    assert!(matches!(
        jobs_c
            .adopt_lease_for_handoff(&key, &expect_a, &worker_c, 30_000)
            .await,
        Err(JobError::LeaseLost)
    ));

    // Observe the interrupted claim snapshot from DB to form the atomic precondition.
    let interrupted_snapshot = jobs_c
        .current_claim_snapshot(&key)
        .await
        .unwrap()
        .expect("running interrupted claim must have a snapshot");
    assert_eq!(interrupted_snapshot.attempt, 1);
    assert_eq!(interrupted_snapshot.worker_id, worker_b);
    assert_eq!(interrupted_snapshot.revision, rev_after_b);
    let expected_b = interrupted_snapshot.precondition();

    // Fenced Host B and ReadOnly store must be rejected with JobError::Fenced.
    assert!(matches!(
        jobs_b
            .reclaim_interrupted_handoff_lease(&key, 1, &expected_b, "stale-b", 30_000)
            .await,
        Err(JobError::Fenced)
    ));
    assert!(matches!(
        jobs_ro
            .reclaim_interrupted_handoff_lease(&key, 1, &expected_b, "ro", 30_000)
            .await,
        Err(JobError::Fenced)
    ));

    // Wrong attempt (0 or 2), wrong expected worker_id, or stale revision must fail closed.
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(&key, 0, &expected_b, &worker_c, 30_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(&key, 2, &expected_b, &worker_c, 30_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(
                &key,
                1,
                &ExpectedClaimPrecondition {
                    worker_id: worker_a.clone(),
                    revision: rev_after_b,
                },
                &worker_c,
                30_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(
                &key,
                1,
                &ExpectedClaimPrecondition {
                    worker_id: worker_b.clone(),
                    revision: rev_after_b - 1,
                },
                &worker_c,
                30_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));

    // Secondary takeover succeeds on matching expected_attempt + precondition without incrementing attempt!
    let claim_c = jobs_c
        .reclaim_interrupted_handoff_lease(&key, 1, &expected_b, &worker_c, 30_000)
        .await
        .unwrap();
    assert_eq!(claim_c.snapshot().state, JobState::Running);
    assert_eq!(claim_c.snapshot().attempt, 1);
    assert_eq!(
        claim_c.snapshot().worker_id.as_deref(),
        Some(worker_c.as_str())
    );
    assert_eq!(claim_c.snapshot().revision, rev_after_b + 1);
    assert_ne!(claim_c.lease_proof().token, claim_b.lease_proof().token);
    assert_ne!(claim_c.lease_proof().token, claim_a.lease_proof().token);

    // Replaying the stale `expected_b` precondition AFTER valid adoption/reclaim by worker_c
    // MUST fail closed and MUST NOT supersede worker_c!
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(&key, 1, &expected_b, "late-replay", 30_000)
            .await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(
                &key,
                1,
                &ExpectedClaimPrecondition {
                    worker_id: worker_c.clone(),
                    revision: rev_after_b,
                },
                "late-replay-wrong-rev",
                30_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));

    // Stage progress is completely preserved.
    let target = jobs_c.target(&key, &root.key).await.unwrap();
    assert_eq!(target.stage_name.as_deref(), Some(stage_name.as_str()));
    assert_eq!(target.staged_bytes, 1024);
    assert_eq!(target.high_water_bytes, 1024);

    // Old claims A and B are both invalidated; claim C can heartbeat, publish, and complete!
    assert!(matches!(
        jobs_c.heartbeat(&claim_a, 30_000).await,
        Err(JobError::LeaseLost)
    ));
    assert!(matches!(
        jobs_c.heartbeat(&claim_b, 30_000).await,
        Err(JobError::LeaseLost)
    ));
    jobs_c.heartbeat(&claim_c, 30_000).await.unwrap();

    // Finish the job cleanly under claim_c, then prove completed job cannot be reclaimed.
    let item_file = ItemFile {
        hash: "c".repeat(64),
        size: 4096,
        media_type: "application/octet-stream".into(),
    };
    jobs_c
        .prepare_with_progress(
            &claim_c,
            &root.key,
            item_file.clone(),
            &[TransferCheckpoint {
                target: root.key.clone(),
                stage: stage_name.clone(),
                bytes: 4096,
            }],
            30_000,
        )
        .await
        .unwrap();
    jobs_c
        .sealed(&claim_c, &root.key, &item_file.hash, item_file.size)
        .await
        .unwrap();
    publish_job_target(&store_c, &claim_c, &root.key)
        .await
        .unwrap();
    let completed = jobs_c.complete(&claim_c).await.unwrap();
    assert_eq!(completed.state, JobState::Completed);

    assert_eq!(jobs_c.current_claim_snapshot(&key).await.unwrap(), None);
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(
                &key,
                1,
                &ExpectedClaimPrecondition {
                    worker_id: worker_c.clone(),
                    revision: completed.revision,
                },
                "after-complete",
                30_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));

    // Also verify paused job cannot be reclaimed and exclusion-attached adopt/bind enforce exclusion.
    let mut excl_req = submit_request(&node, "cmd-excl-adopt");
    excl_req.incremental = Some(weft_ingest::IncrementalDiscovery::Initial);
    jobs_c.submit(excl_req.clone()).await.unwrap();
    let excl_claim = jobs_c
        .claim(&excl_req.key, &node, &worker_c, 30_000)
        .await
        .unwrap();
    let dir_root = jobs_c
        .record_root(
            &excl_claim,
            SourceTarget {
                id: "dir-root".into(),
                version: "v1".into(),
                name: "dir".into(),
                directory: true,
                size: None,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    jobs_c
        .pin_publication(&excl_claim, &dir_root.key)
        .await
        .unwrap();
    jobs_c
        .prepare(&excl_claim, &dir_root.key, None)
        .await
        .unwrap();
    publish_job_target(&store_c, &excl_claim, &dir_root.key)
        .await
        .unwrap();
    let files = jobs_c
        .record_page(
            &excl_claim,
            &dir_root.key,
            &[],
            weft_ingest::jobs::DiscoveryPage {
                next_cursor: &[],
                targets: &[file_source("deleted-file", 64)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let policy = TargetExclusion {
        identity: |_, source| Ok(Some(source.id.clone())),
        excluded: |_, _, id| {
            Box::pin(async move {
                Ok((id == "deleted-file").then_some(weft_plugin_sdk::SkipReason::Suppressed))
            })
        },
        reuse: None,
        before_publish: None,
    };
    let rebound = jobs_c
        .bind_lease_with_exclusion(&excl_claim.lease_proof(), policy)
        .await
        .unwrap();
    assert!(jobs_c.exclude_if_needed(&rebound, &files[0]).await.unwrap());

    // Adopting with exclusion preserves exclusion on another non-excluded target too.
    let mut excl_req2 = submit_request(&node, "cmd-excl-adopt-2");
    excl_req2.incremental = Some(weft_ingest::IncrementalDiscovery::Initial);
    jobs_c.submit(excl_req2.clone()).await.unwrap();
    let excl_claim2 = jobs_c
        .claim(&excl_req2.key, &node, &worker_c, 30_000)
        .await
        .unwrap();
    let dir_root2 = jobs_c
        .record_root(
            &excl_claim2,
            SourceTarget {
                id: "dir-root-2".into(),
                version: "v1".into(),
                name: "dir".into(),
                directory: true,
                size: None,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    jobs_c
        .pin_publication(&excl_claim2, &dir_root2.key)
        .await
        .unwrap();
    jobs_c
        .prepare(&excl_claim2, &dir_root2.key, None)
        .await
        .unwrap();
    publish_job_target(&store_c, &excl_claim2, &dir_root2.key)
        .await
        .unwrap();
    let files2 = jobs_c
        .record_page(
            &excl_claim2,
            &dir_root2.key,
            &[],
            weft_ingest::jobs::DiscoveryPage {
                next_cursor: &[],
                targets: &[file_source("deleted-file", 64)],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let adopted_excl = jobs_c
        .adopt_lease_for_handoff_with_exclusion(
            &excl_req2.key,
            &HandoffClaimExpectation {
                attempt: 1,
                worker_id: worker_c.clone(),
                claim_token: Some(excl_claim2.lease_proof().token.clone()),
            },
            "worker-d",
            30_000,
            policy,
        )
        .await
        .unwrap();
    assert!(
        jobs_c
            .exclude_if_needed(&adopted_excl, &files2[0])
            .await
            .unwrap()
    );
    // Reclaiming with exclusion enforces the expected precondition AND preserves exclusion.
    let adopted_precond = jobs_c
        .current_claim_snapshot(&excl_req2.key)
        .await
        .unwrap()
        .expect("adopted job is running")
        .precondition();
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease_with_exclusion(
                &excl_req2.key,
                1,
                &ExpectedClaimPrecondition {
                    worker_id: worker_c.clone(),
                    revision: adopted_precond.revision,
                },
                "stale-reclaim-excl",
                30_000,
                policy,
            )
            .await,
        Err(JobError::LeaseLost)
    ));
    let reclaimed_excl = jobs_c
        .reclaim_interrupted_handoff_lease_with_exclusion(
            &excl_req2.key,
            1,
            &adopted_precond,
            "worker-d2",
            30_000,
            policy,
        )
        .await
        .unwrap();
    assert!(
        jobs_c
            .exclude_if_needed(&reclaimed_excl, &files2[0])
            .await
            .unwrap()
    );
    let paused_excl = jobs_c.pause(&reclaimed_excl).await.unwrap();
    assert_eq!(
        jobs_c.current_claim_snapshot(&excl_req2.key).await.unwrap(),
        None
    );
    assert!(matches!(
        jobs_c
            .reclaim_interrupted_handoff_lease(
                &excl_req2.key,
                1,
                &ExpectedClaimPrecondition {
                    worker_id: "worker-d2".into(),
                    revision: paused_excl.revision,
                },
                "worker-e",
                30_000,
            )
            .await,
        Err(JobError::LeaseLost)
    ));

    drop((jobs_a, jobs_b, jobs_c, jobs_ro));
    store_ro.close().await.unwrap();
    store_a.close().await.unwrap();
    store_b.close().await.unwrap();
    store_c.close().await.unwrap();
}
