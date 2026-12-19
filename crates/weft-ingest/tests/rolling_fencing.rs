#![cfg(unix)]

#[path = "support/store.rs"]
mod fixture_store;

use std::{
    collections::BTreeSet,
    fs,
    sync::Arc,
    time::Duration,
};
use weft_core::{
    files::{FileStore, FileWriterFence},
    managed_files::ManagedFiles,
};
use weft_ingest::{
    Config, Error, IngestRuntime, JobKey, JobState, JobStore, ProviderCapacity, SubmitJob,
    jobs::{
        JobCheckpoints, JobError, SourceTarget, TransferCheckpoint, publish_job_target,
    },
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

fn submit_request(node: &str, command_id: &str) -> SubmitJob {
    SubmitJob {
        key: JobKey {
            namespace: "rolling".into(),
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
        source: format!("source/{command_id}"),
        incremental: None,
        expected_root: None,
        name: format!("file-{command_id}.bin"),
        max_file_bytes: 8 * 1024 * 1024,
    }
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
        jobs_ro.adopt_lease_for_handoff(&key, "ro-worker", 30_000).await,
        Err(JobError::Fenced)
    ));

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
            .prepare_with_progress(&claim_a, &root.key, item_file.clone(), &progress_update, 30_000)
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
    assert!(matches!(
        jobs_a.cancel(&key).await,
        Err(JobError::Fenced)
    ));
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
            .adopt_lease_for_handoff(&key, "stale-worker", 30_000)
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
    assert_eq!(after_target.high_water_bytes, before_target.high_water_bytes);
    assert!(after_target.intent.is_none());

    // Host B (active epoch 3) adopts the lease and finishes the job cleanly.
    let adopted = jobs_b
        .adopt_lease_for_handoff(&key, "host-b-worker", 30_000)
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

    store_a.promote_writer_epoch(Some(1), "host-a").await.unwrap();
    let jobs_a = JobStore::new(&store_a);
    let jobs_b = JobStore::new(&store_b);

    let req = submit_request(&node, "cmd-handoff");
    let key = req.key.clone();
    jobs_a.submit(req).await.unwrap();

    // Non-running (pending) job cannot be adopted.
    assert!(matches!(
        jobs_a
            .adopt_lease_for_handoff(&key, &worker_b, 30_000)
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
    assert_eq!(before_target.stage_name.as_deref(), Some(stage_name.as_str()));
    assert_eq!(before_target.staged_bytes, 2048);
    assert_eq!(before_target.high_water_bytes, 4096);

    // Cutover: Host B promotes epoch 2 -> 3 and adopts the running lease.
    store_b.promote_writer_epoch(Some(2), "host-b").await.unwrap();
    let claim_b = jobs_b
        .adopt_lease_for_handoff(&key, &worker_b, 45_000)
        .await
        .unwrap();

    assert_eq!(claim_b.snapshot().state, JobState::Running);
    assert_eq!(claim_b.snapshot().attempt, before_job.attempt);
    assert_eq!(claim_b.snapshot().worker_id.as_deref(), Some(worker_b.as_str()));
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

    // Create two running jobs owned by this worker: one adopted (skipped from recovery),
    // one not adopted (must be paused on activation).
    let adopted_req = submit_request(&node, "cmd-adopted");
    let paused_req = submit_request(&node, "cmd-unadopted");
    runtime_a.submit(adopted_req.clone()).await.unwrap();
    runtime_a.submit(paused_req.clone()).await.unwrap();
    let _claim_adopted = runtime_a
        .jobs()
        .claim(&adopted_req.key, &node, &worker_id, 30_000)
        .await
        .unwrap();
    let _claim_paused = runtime_a
        .jobs()
        .claim(&paused_req.key, &node, &worker_id, 30_000)
        .await
        .unwrap();

    // Seed staging files:
    // 1. Orphan unrecoverable .part file (must be swept by activate_writer).
    // 2. Protected .part file (must NOT be swept by activate_writer).
    // 3. Protected non-UUID detached file (must NOT error or be swept).
    // 4. staging/transfers/detached.bin (must NOT error or be swept).
    let orphan_stage = format!("{}.part", uuid::Uuid::now_v7());
    let protected_stage = format!("{}.part", uuid::Uuid::now_v7());
    let protected_custom = "detached-job-42.stage".to_owned();
    let transfers_dir = staging_root.join("transfers");
    fs::create_dir_all(&transfers_dir).unwrap();
    fs::write(staging_root.join(&orphan_stage), b"orphan-bytes").unwrap();
    fs::write(staging_root.join(&protected_stage), b"protected-part-bytes").unwrap();
    fs::write(staging_root.join(&protected_custom), b"protected-custom-bytes").unwrap();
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
    assert!(staging_root.join(&protected_custom).exists());
    assert!(transfers_dir.join("detached.bin").exists());
    assert_eq!(
        runtime_b
            .jobs()
            .query(&adopted_req.key)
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

    // Standby rejects writes with Error::Fenced.
    assert!(matches!(
        runtime_b.submit(submit_request(&node, "cmd-standby")).await,
        Err(Error::Fenced)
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
        runtime_a.submit(submit_request(&node, "cmd-after-deact")).await,
        Err(Error::Fenced)
    ));

    // Host B activates, protecting the detached stage names and skipping adopted command recovery.
    let protected: BTreeSet<String> = [protected_stage.clone(), protected_custom.clone()]
        .into_iter()
        .collect();
    let skip_recovery: BTreeSet<String> = ["cmd-adopted".to_owned()].into_iter().collect();
    runtime_b
        .activate_writer(&protected, &skip_recovery)
        .await
        .unwrap();

    // Verify sweeping and selective worker recovery!
    assert!(
        !staging_root.join(&orphan_stage).exists(),
        "unrecoverable orphan stage must be swept"
    );
    assert!(
        staging_root.join(&protected_stage).exists(),
        "protected .part stage must be preserved"
    );
    assert!(
        staging_root.join(&protected_custom).exists(),
        "protected detached file must be preserved"
    );
    assert!(
        transfers_dir.join("detached.bin").exists(),
        "staging/transfers/ contents must be preserved"
    );
    assert_eq!(
        runtime_b
            .jobs()
            .query(&adopted_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Running,
        "command in skip_worker_recovery_commands must remain running"
    );
    assert_eq!(
        runtime_b
            .jobs()
            .query(&paused_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused,
        "command not in skip_worker_recovery_commands must be paused"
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
    Arc::try_unwrap(store_a).ok().unwrap().close().await.unwrap();
    Arc::try_unwrap(store_b).ok().unwrap().close().await.unwrap();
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
    // Wrong size or wrong sha256 returns Error::SourceChanged without importing.
    assert!(matches!(
        runtime.seal_staged_file(&staged, 4, expected_sha256).await,
        Err(Error::SourceChanged)
    ));
    assert!(matches!(
        runtime
            .seal_staged_file(&staged, 3, &"0".repeat(64))
            .await,
        Err(Error::SourceChanged)
    ));

    // Matching size + sha256 seals cleanly into CAS and returns FileManifest.
    let manifest = runtime
        .seal_staged_file(&staged, 3, expected_sha256)
        .await
        .unwrap();
    assert_eq!(manifest.size, 3);
    let mut reader = file_store.open_reader(&manifest.hash).unwrap();
    assert_eq!(reader.read_at(0, 3).unwrap().as_ref(), payload);
    drop(reader);

    // When CAS writer epoch is superseded (1 -> 2), seal_staged_file fails with Error::Fenced!
    let other_cas = FileStore::open(&cas_root).unwrap();
    other_cas.advance_writer_epoch(Some(1), 2, "host-b").unwrap();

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
