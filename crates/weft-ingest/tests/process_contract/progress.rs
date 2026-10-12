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
