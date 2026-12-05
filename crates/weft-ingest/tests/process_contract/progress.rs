use super::*;
use weft_ingest::{ProgressOutcome, ProgressSnapshot, ProgressStream};
use weft_plugin_sdk::{MAX_CHUNK_BYTES, ProgressPhase, ProgressStageState};

async fn observe(
    stream: &mut ProgressStream,
    matches: impl Fn(&ProgressSnapshot) -> bool,
) -> ProgressSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = stream.message().await.expect("owned run remains live");
            if matches(&snapshot) {
                return snapshot;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_resolve_progress_uses_claim_and_store_identity_then_reopen_is_unobserved() {
    let mut h = Harness::open("progress-resolve", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let mut progress = run.progress();
    let live = observe(&mut progress, |s| {
        s.stage
            .as_ref()
            .is_some_and(|p| p.phase == ProgressPhase::Resolve && p.completed == 1)
    })
    .await;
    let durable = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(live.job, request.key);
    assert_eq!(live.execution_node_id, h.store.identity().await.unwrap());
    assert_eq!(live.attempt, Some(durable.attempt));
    assert_eq!(live.durable_state, Some(JobState::Running));
    assert_eq!(
        live.target_key, None,
        "root target has not been recorded yet"
    );
    assert!(durable.root_target.is_none());
    assert!(matches!(live.outcome, ProgressOutcome::Running));
    drop(progress);
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        JobState::Running
    );
    assert!(matches!(
        run.pause_and_wait().await,
        Err(weft_ingest::Error::Provider(
            weft_plugin_host::Error::Cancelled
        )) | Err(weft_ingest::Error::Cancelled)
    ));
    assert!(matches!(
        run.progress().latest().outcome,
        ProgressOutcome::Interrupted
    ));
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
    let reopened = h.runtime.progress(&request.key).unwrap();
    assert!(matches!(reopened.outcome, ProgressOutcome::Unobserved));
    assert!(reopened.attempt.is_none() && reopened.stage.is_none());
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        JobState::Paused
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_read_progress_paths_keep_writer_receipts_separate_and_drop_does_not_cancel() {
    for mode in ["progress-transfer", "progress-read-frame"] {
        let h = Harness::open(mode, WAIT, SIZE * 4).await;
        let request = h.request("a").await;
        h.runtime.submit(request.clone()).await.unwrap();
        let run = h
            .runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap();
        let mut progress = h.runtime.watch_progress(&request.key).unwrap();
        let live = observe(&mut progress, |s| {
            s.received_bytes > 0
                && s.stage
                    .as_ref()
                    .is_some_and(|p| p.phase == ProgressPhase::SourceDownload && p.completed > 0)
        })
        .await;
        let targets = h
            .runtime
            .jobs()
            .targets(&request.key, "", 128)
            .await
            .unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(live.target_key.as_deref(), Some(targets[0].key.as_str()));
        assert_eq!(live.received_bytes, MAX_CHUNK_BYTES as u64);
        assert_eq!(live.received_total, Some(SIZE));
        let stage = live.stage.unwrap();
        assert_eq!(
            stage.completed, MAX_CHUNK_BYTES as u64,
            "source and writer counts are not added"
        );
        assert_eq!(stage.total, Some(SIZE));
        assert_eq!(stage.stage_state, ProgressStageState::Running);
        drop(progress);
        assert_eq!(
            h.runtime.jobs().query(&request.key).await.unwrap().state(),
            JobState::Running
        );
        assert!(run.pause_and_wait().await.is_err());
        assert!(matches!(
            run.progress().latest().outcome,
            ProgressOutcome::Interrupted
        ));
        h.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn five_files_with_an_unannounced_length_keep_byte_and_retry_totals() {
    use tokio::io::AsyncWriteExt;
    use weft_core::{
        diagnostics::file_io::{self, Counter},
        files::CHUNK_SIZE,
    };
    let h = Harness::open("mixed-sizes", WAIT, SIZE * 6).await;
    let request = h.request("root").await;
    let gate = tokio::net::UnixListener::bind(h.marker.with_extension("first-attempt")).unwrap();
    h.runtime.submit(request.clone()).await.unwrap();
    let first = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let (mut gate, _) = tokio::time::timeout(WAIT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            let files = h
                .runtime
                .jobs()
                .targets(&request.key, "", 128)
                .await
                .unwrap();
            if files
                .iter()
                .any(|t| t.source.id == "unannounced" && t.staged_bytes == CHUNK_SIZE as u64)
                && files
                    .iter()
                    .any(|t| t.source.id == "b" && t.staged_bytes == SIZE)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let original = first.progress().latest();
    assert_ne!(
        original.total_kind,
        weft_plugin_sdk::ProgressTotalKind::Exact
    );
    assert!(original.percent.is_none_or(|p| p <= 99));
    gate.write_u8(1).await.unwrap();
    assert!(first.wait().await.is_err());
    let (_, persisted) = h
        .runtime
        .jobs()
        .query_with_transfer(&request.key)
        .await
        .unwrap();
    let files = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    let failed: Vec<_> = files
        .iter()
        .filter(|t| t.failure.is_some())
        .map(|t| t.source.id.as_str())
        .collect();
    assert_eq!(failed, ["b"]);
    assert_eq!(
        files
            .iter()
            .filter(|t| !t.source.directory && t.publication.is_some())
            .count(),
        4
    );
    let events = std::fs::read_to_string(&h.marker).unwrap();
    let offsets = |id: &str| -> Vec<u64> {
        let prefix = format!("file-read {id} 1 ");
        events
            .lines()
            .filter_map(|s| s.strip_prefix(&prefix))
            .map(|s| s.parse().unwrap())
            .collect()
    };
    assert_eq!(offsets("unannounced"), [0, CHUNK_SIZE as u64]);
    assert_eq!(offsets("b"), [0, SIZE - SIZE % CHUNK_SIZE as u64]);
    // Only the unverified short tail needs replay on the next claim.
    let remaining_retried: u64 = files
        .iter()
        .filter(|target| !target.source.directory && target.intent.is_none())
        .map(|target| target.high_water_bytes % CHUNK_SIZE as u64)
        .sum();
    assert_eq!(remaining_retried, SIZE % CHUNK_SIZE as u64);
    let before_retry = file_io::snapshot();
    let retry = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let mut updates = retry.progress();
    let mut last = 0;
    let mut samples = 0;
    while let Some(update) = updates.message().await {
        assert!(update.bytes_done_total >= last);
        if update.attempt == Some(2) {
            assert!(update.restored && update.bytes_done_total >= persisted.bytes_done_total);
        }
        if !matches!(update.outcome, ProgressOutcome::Succeeded) {
            assert!(update.percent.is_none_or(|p| p <= 99));
        }
        last = update.bytes_done_total;
        samples += 1;
    }
    let record = retry.wait().await.unwrap();
    let done = updates.latest();
    assert_eq!(done.percent, Some(100));
    assert_eq!(done.bytes_done_total, 5 * SIZE);
    assert_eq!(done.bytes_total, Some(5 * SIZE));
    assert_eq!(done.total_kind, weft_plugin_sdk::ProgressTotalKind::Exact);
    assert_eq!(
        (done.targets_done, done.targets_known, done.targets_final),
        (5, 5, true)
    );
    assert_eq!(
        done.bytes_retried,
        persisted.bytes_retried + remaining_retried
    );
    let events = std::fs::read_to_string(&h.marker).unwrap();
    let wire: u64 = events
        .lines()
        .filter_map(|event| event.strip_prefix("file-data 2 "))
        .map(|bytes| bytes.parse::<u64>().unwrap())
        .sum();
    assert_eq!(
        wire,
        5 * SIZE - persisted.bytes_done_total + remaining_retried
    );
    // Public diagnostics share a bounded registry with other concurrent jobs.
    let diagnostics = file_io::snapshot();
    if let Some(observed) = diagnostics
        .completed
        .iter()
        .find(|r| r.run_id == retry.observation_run_id())
    {
        assert_eq!(observed.count(Counter::ReceivedBytes), wire);
    } else {
        assert!(
            diagnostics.omitted_tasks > before_retry.omitted_tasks
                || diagnostics.evicted_completions > before_retry.evicted_completions
        );
    }
    let (_, saved) = h
        .runtime
        .jobs()
        .query_with_transfer(&request.key)
        .await
        .unwrap();
    assert_eq!(saved.bytes_retried, done.bytes_retried);
    assert_eq!(record.published_bytes, done.bytes_done_total);
    println!(
        "MIXED files={} bytes={} retried={} wire={wire} projections={samples}",
        done.targets_done, done.bytes_done_total, done.bytes_retried
    );
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interleaved_concurrent_targets_keep_active_targets_separate_and_remove_finished_targets() {
    use tokio::io::AsyncWriteExt;

    let h = Harness::open("progress-interleaved", WAIT, SIZE * 4).await;
    let gate_a =
        tokio::net::UnixListener::bind(h.marker.with_extension("interleaved-a")).unwrap();
    let gate_b_start =
        tokio::net::UnixListener::bind(h.marker.with_extension("interleaved-b-start")).unwrap();
    let gate_b_done =
        tokio::net::UnixListener::bind(h.marker.with_extension("interleaved-b-done")).unwrap();

    let request = h.request("interleaved-root").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let mut stream = run.progress();

    // Wait until Target A is in active_targets with completed == 20 (higher sequence),
    // while Target B is blocked at gate_b_start.
    let (mut conn_a, _) = tokio::time::timeout(WAIT, gate_a.accept())
        .await
        .unwrap()
        .unwrap();
    let (mut conn_b_start, _) = tokio::time::timeout(WAIT, gate_b_start.accept())
        .await
        .unwrap()
        .unwrap();
    let snap_a = observe(&mut stream, |s| {
        s.active_targets.iter().any(|t| {
            t.phase == ProgressPhase::SourceDownload && t.completed == 20
        })
    })
    .await;
    let key_a = snap_a
        .active_targets
        .iter()
        .find(|t| t.phase == ProgressPhase::SourceDownload && t.completed == 20)
        .unwrap()
        .target_key
        .clone();
    assert_eq!(
        snap_a
            .discover_stage
            .as_ref()
            .map(|d| (d.phase, d.stage_state)),
        Some((ProgressPhase::Discover, ProgressStageState::Finished))
    );

    // Unblock Target B to emit its sequence-1 Remux update while Target A is still active.
    conn_b_start.write_u8(1).await.unwrap();
    let (mut conn_b_done, _) = tokio::time::timeout(WAIT, gate_b_done.accept())
        .await
        .unwrap()
        .unwrap();
    let snap_both = observe(&mut stream, |s| {
        s.active_targets.len() == 2
            && s.active_targets
                .iter()
                .any(|t| t.target_key == key_a && t.phase == ProgressPhase::SourceDownload)
            && s.active_targets
                .iter()
                .any(|t| t.target_key != key_a && t.phase == ProgressPhase::Remux && t.completed == 1)
    })
    .await;
    let key_b = snap_both
        .active_targets
        .iter()
        .find(|t| t.target_key != key_a)
        .unwrap()
        .target_key
        .clone();

    // Release Target A to finish & publish while Target B stays active.
    conn_a.write_u8(1).await.unwrap();
    let snap_after_a = observe(&mut stream, |s| {
        s.targets_done >= 1
            && s.active_targets.len() == 1
            && s.active_targets[0].target_key == key_b
            && s.active_targets[0].phase == ProgressPhase::Remux
    })
    .await;
    assert!(!snap_after_a.active_targets.iter().any(|t| t.target_key == key_a));
    assert_eq!(
        snap_after_a
            .publish_stage
            .as_ref()
            .map(|p| (p.phase, p.stage_state)),
        Some((ProgressPhase::Publish, ProgressStageState::Finished))
    );

    // Release Target B and verify clean completion with empty active_targets.
    conn_b_done.write_u8(1).await.unwrap();
    let done = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.state, JobState::Completed);
    assert_eq!(done.published_files, 2);
    let final_snap = run.progress().latest();
    assert!(final_snap.active_targets.is_empty());
    assert_eq!(
        final_snap
            .cleanup_stage
            .as_ref()
            .map(|c| (c.phase, c.stage_state)),
        Some((ProgressPhase::Cleanup, ProgressStageState::Finished))
    );
    h.close(false).await;
}
