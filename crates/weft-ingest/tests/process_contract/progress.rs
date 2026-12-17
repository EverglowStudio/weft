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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdrawal_joins_a_committed_publication_without_reversing_it() {
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let release = Arc::new(Semaphore::new(0));
    install_completion(&mut h, {
        let release = release.clone();
        Arc::new(move || {
            let release = release.clone();
            Box::pin(async move {
                release.acquire().await.unwrap().forget();
                Ok(())
            })
        })
    })
    .await;
    let request = h.request("a").await;
    let key = &request.key;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    observe(&mut run.progress(), |snapshot| {
        snapshot.durable_state == Some(JobState::Completed)
            && matches!(snapshot.outcome, ProgressOutcome::Draining)
    })
    .await;
    let completed = h
        .runtime
        .jobs()
        .query(key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (completed.state, completed.published_files),
        (JobState::Completed, 1)
    );

    let mut cancel = Box::pin(h.runtime.cancel_and_wait(key));
    assert!(futures::poll!(cancel.as_mut()).is_pending());
    release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap(),
        completed
    );
    assert!(futures::poll!(cancel.as_mut()).is_pending());
    release.add_permits(1);
    let result = tokio::time::timeout(WAIT, cancel).await.unwrap().unwrap();
    assert_eq!(result, h.runtime.jobs().query(key).await.unwrap());
    assert_eq!(result.into_full().unwrap(), completed);
    assert_eq!(h.runtime.active_attempts(), 0);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_sql_withdrawal_pauses_and_retains_scratch_and_both_errors() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use weft_ingest::{Error, jobs::JobError};
    use weft_storage::sea_orm::{ConnectionTrait, sea_query::Index};

    let mut h = Harness::open("stall", WAIT, SIZE * 4).await;
    let fail_worker = AtomicBool::new(true);
    install_completion(
        &mut h,
        Arc::new(move || {
            let fail = fail_worker.swap(false, Ordering::SeqCst);
            Box::pin(async move {
                if fail {
                    return Err(weft_core::ConnectError::unavailable("worker notification"));
                }
                Ok(())
            })
        }),
    )
    .await;
    let seed = h.request("seed").await;
    h.runtime.submit(seed.clone()).await.unwrap();
    h.runtime.jobs().cancel(&seed.key).await.unwrap();
    let request = h.request("a").await;
    let key = &request.key;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let writing = observe(&mut run.progress(), |snapshot| snapshot.received_bytes > 0).await;
    let target = h
        .runtime
        .jobs()
        .target(key, writing.target_key.as_deref().unwrap())
        .await
        .unwrap();
    let stage = h
        .root
        .path()
        .join("staging")
        .join(target.stage_name.unwrap());

    // The other row is already Cancelled. Only the attempted withdrawal
    // violates this temporary constraint. A local pause remains writable.
    let index = "one_job_per_state";
    h.store
        .connection()
        .execute(
            Index::create()
                .name(index)
                .table("weft_ingest_job")
                .col("state")
                .unique(),
        )
        .await
        .unwrap();
    let result = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(key))
        .await
        .unwrap();
    let Err(Error::Cleanup { cause, cleanup }) = result else {
        panic!("missing the SQL or worker failure");
    };
    assert!(matches!(cause.as_ref(), Error::Job(JobError::Database(db))
        if db.code().is_some_and(|code| code.value() == "2067")));
    assert!(matches!(cleanup.as_ref(), Error::Cleanup { cleanup, .. }
        if matches!(cleanup.as_ref(), Error::Completion(_))));
    assert!(matches!(
        run.progress().latest().outcome,
        ProgressOutcome::Failed(_)
    ));
    assert_eq!(h.runtime.active_attempts(), 0);
    assert_eq!(
        h.runtime.jobs().query(key).await.unwrap().state(),
        JobState::Paused
    );
    assert!(stage.metadata().unwrap().len() > 0);
    assert!(h.runtime.reserved_staging_bytes() > 0);

    h.store
        .connection()
        .execute(Index::drop().name(index))
        .await
        .unwrap();
    let retry = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(key))
        .await
        .unwrap();
    assert!(matches!(retry, Err(Error::Cleanup { cause, .. })
        if matches!(cause.as_ref(), Error::Job(JobError::Database(_)))));
    assert_eq!(
        h.runtime.jobs().query(key).await.unwrap().state(),
        JobState::Cancelled
    );
    assert_staging_drained(&h);
    assert_eq!(h.runtime.reserved_staging_bytes(), 0);
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interleaved_concurrent_targets_keep_active_targets_separate_and_remove_finished_targets() {
    use tokio::io::AsyncWriteExt;

    let h = Harness::open("progress-interleaved", WAIT, SIZE * 4).await;
    let gate_a = tokio::net::UnixListener::bind(h.marker.with_extension("interleaved-a")).unwrap();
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
        s.active_targets
            .iter()
            .any(|t| t.phase == ProgressPhase::SourceDownload && t.completed == 20)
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
            && s.active_targets.iter().any(|t| {
                t.target_key != key_a && t.phase == ProgressPhase::Remux && t.completed == 1
            })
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
            && s.publish_stage.as_ref().is_some_and(|p| {
                p.phase == ProgressPhase::Publish
                    && p.stage_state == ProgressStageState::Finished
                    && p.target_key.as_deref() == Some(key_a.as_str())
            })
    })
    .await;
    assert!(
        !snap_after_a
            .active_targets
            .iter()
            .any(|t| t.target_key == key_a)
    );
    assert_eq!(
        snap_after_a.publish_stage.as_ref().map(|p| (
            p.phase,
            p.stage_state,
            p.target_key.as_deref()
        )),
        Some((
            ProgressPhase::Publish,
            ProgressStageState::Finished,
            Some(key_a.as_str()),
        ))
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

#[tokio::test]
async fn queued_stage_event_allows_synchronous_runtime_queries_without_deadlock() {
    use buffa::Enumeration;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tracing::Metadata;
    use tracing::field::{Field, Visit};
    use tracing::subscriber::Interest;
    use tracing::{Event, Subscriber};

    struct PhaseVisitor {
        event: Option<String>,
        phase: Option<i64>,
    }
    impl Visit for PhaseVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            if field.name() == "event" {
                self.event = Some(format!("{value:?}"));
            }
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "event" {
                self.event = Some(value.to_owned());
            }
        }
        fn record_i64(&mut self, field: &Field, value: i64) {
            if field.name() == "phase" {
                self.phase = Some(value);
            }
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            if field.name() == "phase" {
                self.phase = Some(value as i64);
            }
        }
    }

    struct ReentrantSubscriber {
        runtime: Arc<IngestRuntime>,
        key: weft_ingest::JobKey,
        queued_hits: Arc<AtomicUsize>,
        observed_active: Arc<AtomicUsize>,
    }
    impl Subscriber for ReentrantSubscriber {
        fn enabled(&self, meta: &Metadata<'_>) -> bool {
            meta.target() == "weft.ingest"
        }
        fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
            if meta.target() == "weft.ingest" {
                Interest::always()
            } else {
                Interest::never()
            }
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut visitor = PhaseVisitor {
                event: None,
                phase: None,
            };
            event.record(&mut visitor);
            if visitor.event.as_deref() == Some("ingest.stage")
                && visitor.phase == Some(i64::from(ProgressPhase::Queued.to_i32()))
            {
                // Both synchronous methods acquire `Inner.admission`; this deadlocks
                // if `start_inner` emits the `Queued` stage event while still holding it.
                let active = self.runtime.active_attempts();
                let snapshot = self.runtime.progress(&self.key).unwrap();
                assert_eq!(
                    snapshot.stage.as_ref().and_then(|s| s.phase.as_known()),
                    Some(ProgressPhase::Queued)
                );
                self.observed_active.fetch_add(active, Ordering::SeqCst);
                self.queued_hits.fetch_add(1, Ordering::SeqCst);
            }
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let Harness {
        root: _root,
        store,
        files,
        host,
        plugin,
        runtime,
        marker: _marker,
    } = h;
    let runtime = Arc::new(runtime);
    let queued_hits = Arc::new(AtomicUsize::new(0));
    let observed_active = Arc::new(AtomicUsize::new(0));
    let subscriber = ReentrantSubscriber {
        runtime: runtime.clone(),
        key: request.key.clone(),
        queued_hits: queued_hits.clone(),
        observed_active: observed_active.clone(),
    };

    let run = {
        let _guard = tracing::subscriber::set_default(subscriber);
        tokio::time::timeout(
            WAIT,
            runtime.start(&request.key, plugin.clone(), Vec::new()),
        )
        .await
        .expect("start must not deadlock when tracing subscriber queries runtime")
        .unwrap()
    };

    assert_eq!(queued_hits.load(Ordering::SeqCst), 1);
    assert!(observed_active.load(Ordering::SeqCst) >= 1);
    let completed = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.state, JobState::Completed);

    runtime.close().await.unwrap();
    host.close().await.unwrap();
    drop(runtime);
    drop(plugin);
    drop(files);
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_after_drains_the_started_sibling_before_failing_the_job() {
    sibling_wait(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_after_from_both_live_readers_does_not_fail_shutdown() {
    sibling_wait(true).await;
}

async fn sibling_wait(both: bool) {
    use tokio::{io::AsyncWriteExt, net::UnixListener};
    use weft_plugin_host::Error as HostError;
    let h = Harness::open("sibling-wait", WAIT, SIZE * 4).await;
    let a = UnixListener::bind(h.marker.with_extension("a")).unwrap();
    let b = UnixListener::bind(h.marker.with_extension("b")).unwrap();
    let request = h.request("root").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let context = if both { b"both".to_vec() } else { Vec::new() };
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), context)
        .await
        .unwrap();
    let mut progress = run.progress();
    let (mut first, _) = tokio::time::timeout(WAIT, a.accept())
        .await
        .unwrap()
        .unwrap();
    let (mut second, _) = tokio::time::timeout(WAIT, b.accept())
        .await
        .unwrap()
        .unwrap();
    observe(&mut progress, |s| {
        s.active_targets.len() == 2
            && s.active_targets
                .iter()
                .all(|t| t.received_bytes == MAX_CHUNK_BYTES as u64)
    })
    .await;

    // Both reads delivered bytes. The remaining one may finish only after the
    // refused file has left its slot, including its SDK and disk cleanup.
    second.write_u8(1).await.unwrap();
    let survivor = observe(&mut progress, |s| s.active_targets.len() < 2).await;
    let released = first.write_u8(1).await;
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let files = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    drop(progress);
    drop(run);
    let shutdown = h.runtime.close_for_shutdown().await;
    h.close(true).await;
    assert_eq!(
        (job.state, job.published_files, job.published_bytes),
        (
            JobState::Failed,
            u64::from(!both),
            if both { 0 } else { SIZE }
        )
    );
    assert_eq!(survivor.active_targets.len(), 1);
    released.unwrap();
    let file = |id: &str| files.iter().find(|f| f.source.id == id).unwrap();
    assert_eq!(survivor.active_targets[0].target_key, file("a").key);
    assert_eq!(file("a").item_id.is_some(), !both);
    assert!(file("b").item_id.is_none());
    assert!(error.is_provider_failure(), "{error:?}");
    shutdown.unwrap();
    let mut cause = &error;
    while let weft_ingest::Error::Cleanup { cause: primary, .. } = cause {
        cause = primary;
    }
    let weft_ingest::Error::Provider(HostError::Rpc(rpc)) = cause else {
        panic!("missing provider refusal");
    };
    let values: Vec<_> = rpc
        .trailers()
        .get_all("retry-after")
        .iter()
        .map(|v| v.to_str().unwrap())
        .collect();
    if both {
        assert_eq!(values, ["97", "900"]);
    } else {
        assert_eq!(values, ["97"]);
    }
}

#[tokio::test]
async fn retry_after_during_discovery_holds_buffered_files_but_drains_the_reader() {
    listing_wait(false).await;
}

#[tokio::test]
async fn retry_after_does_not_hide_independent_discovery_cleanup_failure() {
    listing_wait(true).await;
}

async fn listing_wait(cleanup_failure: bool) {
    use std::sync::Arc;
    use tokio::{io::AsyncWriteExt, net::UnixListener};
    use weft_plugin_sdk::{ConnectError, ProviderCapacity};
    struct Notice(tokio::sync::Notify);
    impl weft_plugin_host::DataCallPolicy for Notice {
        fn admit(&self) -> Result<(), ConnectError> {
            Ok(())
        }
        fn failed(&self, error: &ConnectError) {
            if error
                .trailers()
                .get("retry-after")
                .is_some_and(|v| v == "97")
            {
                self.0.notify_one();
            }
        }
    }
    let mode = if cleanup_failure {
        "listing-wait-cleanup"
    } else {
        "listing-wait"
    };
    let h = Harness::database_config(
        mode,
        Config {
            lease_ms: 3000,
            call_timeout: WAIT,
            provider_capacity: ProviderCapacity::new(2, 1).unwrap(),
            max_staging_bytes: SIZE * 4,
        },
        None,
    )
    .await;
    let read = UnixListener::bind(h.marker.with_extension("reading")).unwrap();
    let listing = UnixListener::bind(h.marker.with_extension("listing")).unwrap();
    let request = h.request("root").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let wait = Arc::new(Notice(tokio::sync::Notify::new()));
    let hook = wait.clone();
    let run = h
        .runtime
        .start_with_context(
            &request.key,
            h.plugin.clone(),
            Arc::new(move |attempt, _| {
                attempt.bind_data_policy(hook.clone()).unwrap();
                Box::pin(async { Ok(Vec::new()) })
            }),
        )
        .await
        .unwrap();
    let mut progress = run.progress();
    let (mut first, _) = tokio::time::timeout(WAIT, read.accept())
        .await
        .unwrap()
        .unwrap();
    let (mut next_page, _) = tokio::time::timeout(WAIT, listing.accept())
        .await
        .unwrap()
        .unwrap();
    observe(&mut progress, |s| {
        s.active_targets.len() == 1 && s.active_targets[0].received_bytes == MAX_CHUNK_BYTES as u64
    })
    .await;
    // The page was committed and two other files are queued behind a live Read.
    let entries = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    assert_eq!(entries.iter().filter(|x| !x.source.directory).count(), 3);
    next_page.write_u8(1).await.unwrap();
    tokio::time::timeout(WAIT, wait.0.notified()).await.unwrap();
    if !cleanup_failure {
        first.write_u8(1).await.unwrap();
    }
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let files = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    let markers = std::fs::read_to_string(&h.marker).unwrap();
    drop(progress);
    drop(run);
    h.close(true).await;
    assert_eq!(job.state, JobState::Failed);
    assert_eq!(error.is_provider_failure(), !cleanup_failure, "{error:?}");
    assert_eq!(
        markers.lines().any(|s| s == "failed-listing-cleanup"),
        cleanup_failure
    );
    assert_eq!(job.published_files, if cleanup_failure { 0 } else { 1 });
    assert_eq!(job.published_bytes, if cleanup_failure { 0 } else { SIZE });
    let root = files.iter().find(|t| t.source.directory).unwrap();
    assert!(!root.enumerated);
    assert_eq!(root.cursor, [1]);
    for file in files.iter().filter(|t| !t.source.directory) {
        if file.source.id == "a" {
            assert_eq!(file.item_id.is_some(), !cleanup_failure);
        } else {
            assert!(
                file.item_id.is_none() && file.stage_name.is_none() && file.high_water_bytes == 0
            );
        }
    }
}

#[tokio::test]
async fn publication_claim_rechecks_ready_without_blocking_another_scope() {
    concurrent_publication(false).await;
}

#[tokio::test]
async fn publication_claim_hands_off_a_failed_read_to_only_one_waiter() {
    concurrent_publication(true).await;
}

async fn concurrent_publication(reject: bool) {
    use tokio::{io::AsyncWriteExt, net::UnixListener};
    use weft_ingest::{IncrementalDiscovery, jobs::PublicationEffect};
    let h = Harness::open("publication-claim", WAIT, SIZE * 8).await;
    let mut request = h.request("root").await;
    request.incremental = Some(IncrementalDiscovery::Initial);
    let listener = UnixListener::bind(h.marker.with_extension("leader")).unwrap();
    h.runtime.submit(request.clone()).await.unwrap();
    let ctx = if reject {
        b"reject".to_vec()
    } else {
        b"hold".to_vec()
    };
    let leader = h
        .runtime
        .start(&request.key, h.plugin.clone(), ctx)
        .await
        .unwrap();
    let (mut gate, _) = tokio::select! {
        result=tokio::time::timeout(WAIT, listener.accept())=>result.unwrap().unwrap(),
        ended=leader.wait()=>panic!("leader ended before transfer: {ended:?}"),
    };
    let live = observe(&mut leader.progress(), |s| {
        s.active_targets
            .iter()
            .any(|a| a.received_bytes == MAX_CHUNK_BYTES as u64)
    })
    .await;
    let key = &live.active_targets[0].target_key;
    let mut followers = Vec::new();
    for _ in 0..2 {
        let mut peer = request.clone();
        peer.key.command_id = uuid::Uuid::now_v7().to_string();
        h.runtime.submit(peer.clone()).await.unwrap();
        let run = h
            .runtime
            .start(&peer.key, h.plugin.clone(), vec![])
            .await
            .unwrap();
        observe(&mut run.progress(), |s| {
            s.active_targets.iter().any(|a| &a.target_key == key)
        })
        .await;
        // A waiting command can be paused and recovered while the owner
        // keeps its claim. Neither the writer nor its SDK call is cancelled.
        let run = if followers.is_empty() {
            let paused = tokio::time::timeout(WAIT, run.pause_and_wait())
                .await
                .unwrap();
            assert!(matches!(paused, Err(weft_ingest::Error::Cancelled)));
            let (state, transfer) = h
                .runtime
                .jobs()
                .query_with_transfer(&peer.key)
                .await
                .unwrap();
            assert_eq!(state.state(), JobState::Paused);
            assert_eq!((transfer.bytes_done_total, transfer.bytes_retried), (0, 0));
            let resumed = h
                .runtime
                .start(&peer.key, h.plugin.clone(), Vec::new())
                .await
                .unwrap();
            observe(&mut resumed.progress(), |s| {
                s.active_targets.iter().any(|a| &a.target_key == key)
            })
            .await;
            resumed
        } else {
            run
        };
        followers.push((peer.key, run));
    }
    // This independent scope must transfer its own bytes while the first
    // publisher is still blocked on the wire, even for the same source ID.
    let mut separate = request.clone();
    separate.key.command_id = uuid::Uuid::now_v7().to_string();
    separate.publication_scope = separate.key.command_id.clone();
    h.runtime.submit(separate.clone()).await.unwrap();
    let independent = h
        .runtime
        .start(&separate.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    let done = tokio::time::timeout(WAIT, independent.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done.published_bytes, SIZE);
    let jobs = h.runtime.jobs();
    let other = jobs
        .target(&separate.key, key)
        .await
        .unwrap()
        .publication
        .unwrap();
    gate.write_u8(1).await.unwrap();
    let result = tokio::time::timeout(WAIT, leader.wait()).await.unwrap();
    let mut receipts = Vec::new();
    let mut transferred = 0;
    for (id, run) in followers {
        let done = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.state, JobState::Completed);
        receipts.push(jobs.target(&id, key).await.unwrap().publication.unwrap());
        transferred += jobs
            .query_with_transfer(&id)
            .await
            .unwrap()
            .1
            .bytes_done_total;
    }
    if reject {
        assert!(result.unwrap_err().is_provider_failure());
        assert!(
            jobs.target(&request.key, key)
                .await
                .unwrap()
                .publication
                .is_none()
        );
    } else {
        result.unwrap();
        receipts.push(
            jobs.target(&request.key, key)
                .await
                .unwrap()
                .publication
                .unwrap(),
        );
    }
    assert_eq!(
        receipts
            .iter()
            .filter(|p| p.effect == PublicationEffect::Created)
            .count(),
        1
    );
    assert!(
        receipts
            .iter()
            .all(|p| p.object == receipts[0].object && p.effect != PublicationEffect::Updated)
    );
    assert_ne!(other.object.item_id, receipts[0].object.item_id);
    assert_eq!(transferred, if reject { SIZE } else { 0 });
    let file = receipts[0].object.file.as_ref().unwrap();
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&file.hash).await.unwrap())
            .await
            .unwrap(),
        bytes(0, SIZE as usize)
    );
    drop(leader);
    drop(independent);
    h.close(reject).await;
}
