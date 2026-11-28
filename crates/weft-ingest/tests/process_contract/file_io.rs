use crate::support::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;
use weft_core::{
    ConnectError,
    diagnostics::{
        Outcome,
        file_io::{self, Counter, Phase, Task, TaskKind, TaskSnapshot, WaitReason},
    },
};
use weft_ingest::{ContextPreparation, Error, JobState};
use weft_storage::items::LocalFileStatus;

fn completed(run: u64) -> TaskSnapshot {
    file_io::snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == run)
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_new_and_deduplicated_files_count_actual_ingest_and_cas_work() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    for deduplicated in [false, true] {
        let request = h.request("a").await;
        h.runtime.submit(request.clone()).await.unwrap();
        let run = h
            .runtime
            .start(&request.key, h.plugin.clone(), b"private-context".to_vec())
            .await
            .unwrap();
        let id = run.observation_run_id();
        let job = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(job.state, JobState::Completed);
        assert_eq!(job.published_bytes, SIZE);
        let observed = completed(id);
        assert_eq!(observed.attempt, job.attempt);
        assert_eq!(observed.outcome, Some(Outcome::Succeeded));
        assert!(observed.drained && observed.active.is_empty());
        assert_eq!(observed.count(Counter::ReceivedBytes), SIZE);
        assert_eq!(observed.count(Counter::RemoteAcks), 0);
        assert_eq!(observed.phases[Phase::RemoteAck as usize].started, 0);
        let (whole, chunks, reads, writes, copies) = (1, 1, 0, 1, 0);
        assert_eq!(observed.count(Counter::WholeHashPasses), whole);
        assert_eq!(observed.count(Counter::WholeHashCompleted), whole);
        assert_eq!(observed.count(Counter::WholeHashBytes), whole * SIZE);
        assert_eq!(observed.count(Counter::ChunkHashPasses), chunks);
        assert_eq!(observed.count(Counter::ChunkHashCompleted), chunks);
        assert_eq!(observed.count(Counter::ChunkHashBytes), chunks * SIZE);
        assert_eq!(observed.count(Counter::ReadBytes), reads * SIZE);
        assert_eq!(observed.count(Counter::WriteBytes), writes * SIZE);
        assert_eq!(observed.count(Counter::CopyPasses), copies);
        assert_eq!(observed.count(Counter::DedupHits), u64::from(deduplicated));
        for phase in [
            Phase::Queue,
            Phase::Execute,
            Phase::Resolve,
            Phase::Download,
            Phase::DiskDrain,
            Phase::RpcDrain,
            Phase::Prepare,
            Phase::CasReady,
            Phase::Publish,
            Phase::Cleanup,
            Phase::HeartbeatDrain,
        ] {
            assert!(observed.phases[phase as usize].started > 0, "{phase:?}");
        }
        // Use the real committed proof, Ready projection and bytes; no fabricated Ready.
        let target = h
            .runtime
            .jobs()
            .targets(&request.key, "", 128)
            .await
            .unwrap()
            .remove(0);
        let item = target.item_id.as_ref().unwrap();
        let ready = h
            .store
            .item_local_file(&request.space, item)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ready.status, LocalFileStatus::Ready);
        assert_eq!(ready.verified_bytes, SIZE);
        let file = target.intent.unwrap().file.unwrap();
        let path = h.files.ready_path(&file.hash).await.unwrap();
        assert_eq!(std::fs::read(path).unwrap(), bytes(0, SIZE as usize));
        let text = format!("{observed:?}");
        for secret in [
            &request.key.command_id,
            &request.publication_scope,
            &file.hash,
            "private-context",
        ] {
            assert!(!text.contains(secret));
        }
    }
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_owned_run_is_visible_without_a_claim_and_survives_observer_drop() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let entered = Arc::new(Semaphore::new(0));
    let prepare: ContextPreparation = {
        let entered = entered.clone();
        Arc::new(move |_, stop| {
            let entered = entered.clone();
            Box::pin(async move {
                entered.add_permits(1);
                stop.cancelled().await;
                Err(ConnectError::canceled("preparation stopped"))
            })
        })
    };
    for _ in 0..weft_ingest::ProviderCapacity::DEFAULT.per_provider() {
        let request = h.request("a").await;
        h.runtime.submit(request.clone()).await.unwrap();
        drop(
            h.runtime
                .start_with_context(&request.key, h.plugin.clone(), prepare.clone())
                .await
                .unwrap(),
        );
        tokio::time::timeout(WAIT, entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let id = run.observation_run_id();
    drop(run);
    let active = file_io::snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == id)
        .unwrap();
    assert_eq!(active.attempt, 0);
    assert_eq!(active.phases[Phase::Execute as usize].started, 0);
    assert!(
        active
            .active
            .iter()
            .any(|phase| phase.phase == Phase::Queue && phase.wait == WaitReason::IngestSlot)
    );
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        JobState::Pending
    );
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    let stopped = completed(id);
    assert_eq!(stopped.attempt, 0);
    assert_eq!(stopped.outcome, Some(Outcome::Interrupted));
    assert!(stopped.drained && stopped.active.is_empty());
    assert_eq!(stopped.count(Counter::ReceivedBytes), 0);
    assert!(!h.marker.exists());
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_attempt_reuses_live_task_correlation_without_predicting_claims() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let prepare: ContextPreparation = Arc::new(move |_, _| {
        let call = calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if call == 0 {
                Err(ConnectError::canceled("first actual attempt"))
            } else {
                Ok(Vec::new())
            }
        })
    });
    let first = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare.clone())
        .await
        .unwrap();
    let first_id = first.observation_run_id();
    assert!(matches!(
        first.wait().await,
        Err(Error::ContextPreparation(_))
    ));
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        JobState::Paused
    );
    let second = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    let second_id = second.observation_run_id();
    let result = tokio::time::timeout(WAIT, second.wait())
        .await
        .unwrap()
        .unwrap();
    let (first, second) = (completed(first_id), completed(second_id));
    assert_eq!(first.task_id, second.task_id);
    assert_ne!(first.run_id, second.run_id);
    assert_eq!((first.attempt, second.attempt, result.attempt), (1, 2, 2));
    assert_eq!(first.count(Counter::RetryAttempts), 0);
    assert_eq!(second.count(Counter::RetryAttempts), 1);
    assert_eq!(second.count(Counter::WholeHashPasses), 1);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_raw_scratch_after_reopen_is_reverified_without_a_live_owned_capability() {
    use weft_core::{CancellationToken, files::FileStore};
    use weft_ingest::jobs::SourceTarget;
    use weft_ingest::{Config, IngestRuntime};
    use weft_storage::items::ItemFile;

    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    let name = format!("{}.part", uuid::Uuid::now_v7());
    let raw = h.root.path().join("staging").join(&name);
    let hash;
    {
        let jobs = h.runtime.jobs();
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "prepared", 3_000)
            .await
            .unwrap();
        let target = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: "a".into(),
                    name: "a".into(),
                    version: "v1".into(),
                    size: Some(SIZE),
                    public_metadata: Vec::new(),
                    directory: false,
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &target.key).await.unwrap();
        jobs.start_staging(&claim, &target.key, &name)
            .await
            .unwrap();
        let cas = FileStore::open(h.root.path().join("cas")).unwrap();
        let stop = CancellationToken::new();
        let mut writer = cas.create_owned_file(&raw, SIZE).unwrap();
        writer.write(&bytes(0, SIZE as usize), &stop).unwrap();
        let owned = writer.finish(&stop).unwrap();
        hash = owned.manifest().hash.clone();
        jobs.progress(&claim, &target.key, &name, SIZE)
            .await
            .unwrap();
        jobs.prepare(
            &claim,
            &target.key,
            Some(ItemFile {
                hash: hash.clone(),
                size: SIZE,
                media_type: "application/octet-stream".into(),
            }),
        )
        .await
        .unwrap();
        assert!(cas.open_reader(&hash).is_err());
        // Only raw scratch/SQL survive; a digest reconstructed from SQL is not a capability.
        drop(owned);
        jobs.pause(&claim).await.unwrap();
    }
    h.runtime.close().await.unwrap();
    h.runtime = IngestRuntime::open(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE * 4,
        },
    )
    .await
    .unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let id = run.observation_run_id();
    let job = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (job.state, job.attempt, job.published_files),
        (JobState::Completed, 2, 1)
    );
    let observed = completed(id);
    assert_eq!(observed.count(Counter::ReceivedBytes), 0);
    assert_eq!(observed.count(Counter::WholeHashPasses), 3);
    assert_eq!(observed.count(Counter::ChunkHashPasses), 3);
    assert_eq!(observed.count(Counter::ReadBytes), 3 * SIZE);
    assert_eq!(observed.count(Counter::WriteBytes), SIZE);
    assert_eq!(observed.count(Counter::CopyPasses), 1);
    assert!(!raw.exists());
    let target = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let fact = h
        .store
        .item_local_file(&request.space, target.item_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.status, fact.verified_bytes),
        (LocalFileStatus::Ready, SIZE)
    );
    assert_eq!(
        std::fs::read(h.files.ready_path(&hash).await.unwrap()).unwrap(),
        bytes(0, SIZE as usize)
    );
    assert!(
        !std::fs::read_to_string(&h.marker)
            .unwrap_or_default()
            .lines()
            .any(|line| line == "read")
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_download_cannot_repair_corrupt_existing_cas_or_publish_ready() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let source = h.root.path().join("existing");
    std::fs::write(&source, bytes(0, SIZE as usize)).unwrap();
    let manifest = h.files.import_file(&source).await.unwrap();
    let path = h.files.ready_path(&manifest.hash).await.unwrap();
    let corrupt = vec![0; SIZE as usize];
    std::fs::write(&path, &corrupt).unwrap();
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::Cas(_))
    ));
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((job.state, job.published_files), (JobState::Failed, 0));
    assert!(
        h.store
            .item_children(&request.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(std::fs::read(path).unwrap(), corrupt);
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central serial capacity contract; deliberately fills process-global diagnostics"]
async fn full_diagnostic_table_does_not_reject_or_change_real_ingest() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let held: Vec<_> = (0..file_io::MAX_ACTIVE_TASKS)
        .map(|_| Task::begin(TaskKind::Ingest, None))
        .collect();
    let before = file_io::snapshot().omitted_tasks;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let id = run.observation_run_id();
    let result = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.state, JobState::Completed);
    assert_eq!(result.published_bytes, SIZE);
    assert_eq!(file_io::snapshot().omitted_tasks, before + 1);
    assert!(
        !file_io::snapshot()
            .completed
            .iter()
            .any(|value| value.run_id == id)
    );
    drop(held);
    let target = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let fact = h
        .store
        .item_local_file(&request.space, target.item_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fact.status, LocalFileStatus::Ready);
    h.close(false).await;
}
