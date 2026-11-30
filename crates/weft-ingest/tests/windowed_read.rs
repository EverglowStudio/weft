#![cfg(unix)]
//! Real SDK subprocess/UDS, SQLite and CAS contracts for sequential Read windows.

#[path = "support/events.rs"]
mod events;
mod support;

use events::until_event;

use std::{fs, io::Read, sync::atomic::AtomicUsize};
use support::*;
use tokio::{io::AsyncWriteExt, net::UnixListener};
use weft_core::{
    diagnostics::file_io::{self, Counter, Phase},
    files::{CHUNK_SIZE, FileError},
    managed_files::ManagedFileError,
};
use weft_ingest::jobs::{FailureKind, TargetSnapshot};
use weft_ingest::{
    Config, Error, IngestRuntime, JobState, ProgressOutcome, ProgressSnapshot, ProgressStream,
    SubmitJob,
};
use weft_plugin_host::Error as HostError;
use weft_plugin_sdk::{CancellationToken, ErrorCode, MAX_CHUNK_BYTES, ProgressPhase, Server};
use weft_storage::items::LocalFileStatus;

#[test]
#[ignore = "launched only by the existing process contract harness"]
fn plugin_child() {
    if let Some(path) = std::env::var_os("INGEST_FIXTURE_PID") {
        fs::write(path, std::process::id().to_string()).unwrap();
    }
    let fixture = Fixture {
        mode: std::env::var("INGEST_FIXTURE_MODE").unwrap(),
        marker: std::env::var_os("INGEST_FIXTURE_MARKER").unwrap().into(),
        resolutions: AtomicUsize::new(0),
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

async fn submit(h: &Harness, source: &str) -> SubmitJob {
    let mut request = h.request(source).await;
    request.max_file_bytes = 2 * WINDOW_BYTES + WINDOW_TAIL;
    h.runtime.submit(request.clone()).await.unwrap();
    request
}

fn events(h: &Harness) -> Vec<String> {
    fs::read_to_string(&h.marker)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn reads(h: &Harness) -> Vec<(u64, u64, u64)> {
    events(h)
        .iter()
        .filter_map(|line| line.strip_prefix("window-read "))
        .map(|range| {
            let mut fields = range.split_whitespace().map(|field| field.parse().unwrap());
            let value = (
                fields.next().unwrap(),
                fields.next().unwrap(),
                fields.next().unwrap(),
            );
            assert!(fields.next().is_none());
            value
        })
        .collect()
}

fn assert_ranges(h: &Harness, expected: &[(u64, u64)], resolutions: usize) {
    let events = events(h);
    let calls = reads(h);
    assert_eq!(
        calls
            .iter()
            .map(|&(_, offset, length)| (offset, length))
            .collect::<Vec<_>>(),
        expected
    );
    // A new job resolves its root and download pin. A reopened job already has
    // its root, so only the download pin resolves again, never once per window.
    assert_eq!(
        events.iter().filter(|line| *line == "resolve").count(),
        resolutions
    );
    for pair in calls.windows(2) {
        assert_ne!(pair[0].0, pair[1].0, "each Read has its own real lease");
        let joined = events
            .iter()
            .position(|event| *event == format!("window-cleanup-done {}", pair[0].1))
            .unwrap();
        let next = events
            .iter()
            .position(|event| {
                *event == format!("window-read {} {} {}", pair[1].0, pair[1].1, pair[1].2)
            })
            .unwrap();
        assert!(joined < next, "cleanup must finish before the next Read");
    }
}

fn assert_drained(run_id: u64, read_count: u64, published: bool) {
    let run = file_io::snapshot()
        .completed
        .into_iter()
        .find(|run| run.run_id == run_id)
        .unwrap();
    assert!(run.drained && run.active.is_empty());
    assert_eq!(run.phases[Phase::StageWrite as usize].started, 1);
    assert_eq!(run.phases[Phase::DiskDrain as usize].started, 1);
    assert_eq!(run.phases[Phase::RpcDrain as usize].started, read_count);
    assert_eq!(
        run.phases[Phase::Prepare as usize].started,
        u64::from(published)
    );
    assert_eq!(
        run.phases[Phase::Publish as usize].started,
        u64::from(published)
    );
    if published {
        assert_eq!(run.count(Counter::WholeHashPasses), 1);
        assert_eq!(run.count(Counter::WholeHashCompleted), 1);
        assert_eq!(run.phases[Phase::ObjectPublish as usize].started, 1);
    }
}

async fn assert_unpublished(h: &Harness, request: &SubmitJob) {
    let targets = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    assert_eq!(targets.len(), 1);
    let target = &targets[0];
    assert!(target.intent.is_none() && target.item_id.is_none() && target.publication.is_none());
    assert!(!target.sealed);
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((job.published_files, job.published_bytes), (0, 0));
    assert!(
        h.store
            .item_children(&request.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
}

async fn assert_complete_bytes(h: &Harness, request: &SubmitJob, size: u64) {
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(job.state, JobState::Completed);
    assert_eq!((job.published_files, job.published_bytes), (1, size));
    let target = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    assert!(target.sealed && target.publication.is_some());
    assert_eq!(target.staged_bytes, size);
    assert_eq!(target.source.size, Some(size));
    assert_eq!(target.source.version, "v1");
    // These Read calls require private Target.metadata from Describe. The
    // durable projection contains only the provider's empty public field.
    assert!(target.source.public_metadata.is_empty());
    let file = target.intent.unwrap().file.unwrap();
    assert_eq!(file.size, size);
    let fact = h
        .store
        .item_local_file(&request.space, target.item_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.status, fact.verified_bytes),
        (LocalFileStatus::Ready, size)
    );
    let mut input = fs::File::open(h.files.ready_path(&file.hash).await.unwrap()).unwrap();
    assert_eq!(input.metadata().unwrap().len(), size);
    let mut hash = blake3::Hasher::new();
    let mut offset = 0;
    let mut buffer = vec![0; MAX_CHUNK_BYTES];
    while offset < size {
        let count = (size - offset).min(buffer.len() as u64) as usize;
        input.read_exact(&mut buffer[..count]).unwrap();
        assert_eq!(buffer[..count], bytes(offset, count));
        hash.update(&buffer[..count]);
        offset += count as u64;
    }
    assert_eq!(input.read(&mut buffer).unwrap(), 0);
    assert_eq!(hash.finalize().to_hex().as_str(), file.hash);
    assert!(
        fs::read_dir(h.root.path().join("cas/staging"))
            .unwrap()
            .next()
            .is_none()
    );
}

fn release(h: &Harness, offset: u64) {
    fs::write(h.marker.with_extension(format!("release-{offset}")), []).unwrap();
}

async fn checkpoint(h: &Harness, request: &SubmitJob, received: u64) -> TargetSnapshot {
    // Provider cleanup and in-memory progress can precede the SQL commit.
    // Synchronize with the durable checkpoint itself, as in the H1 contract.
    tokio::time::timeout(WAIT, async {
        loop {
            let target = h
                .runtime
                .jobs()
                .targets(&request.key, "", 128)
                .await
                .unwrap()
                .remove(0);
            if target.staged_bytes >= received {
                break target;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("durable checkpoint deadline")
}

async fn resume_after_checkpoint(
    h: &Harness,
    request: &SubmitJob,
    gate: &UnixListener,
    bytes: u64,
) {
    let (mut socket, _) = tokio::time::timeout(WAIT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint(h, request, bytes).await.staged_bytes, bytes);
    assert!(
        !events(h)
            .iter()
            .any(|event| event == "window-cleanup-start 0")
    );
    assert_unpublished(h, request).await;
    socket.write_u8(1).await.unwrap();
}

async fn progress_at(stream: &mut ProgressStream, received: u64, total: u64) -> ProgressSnapshot {
    tokio::time::timeout(WAIT, async {
        loop {
            let snapshot = stream
                .message()
                .await
                .expect("run remains owned at cleanup gate");
            if snapshot.received_bytes == received
                && snapshot.stage.as_ref().is_some_and(|stage| {
                    stage.phase == ProgressPhase::SourceDownload
                        && stage.completed == total
                        && stage.total == Some(total)
                })
            {
                return snapshot;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_tail_waits_for_each_cleanup_and_preserves_both_progress_paths() {
    for mode in ["window-split-gated", "window-frame-gated"] {
        let h = Harness::open(mode, WAIT, 3 * WINDOW_BYTES).await;
        let gate = UnixListener::bind(h.marker.with_extension("checkpoint")).unwrap();
        let request = submit(&h, "window-tail").await;
        let run = h
            .runtime
            .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
            .await
            .unwrap();
        let mut stream = run.progress();
        // Force the interval to commit the prefix before the provider sends the last chunk.
        // The remaining chunk cannot trigger a checkpoint by exhausting the byte budget.
        let prefix = WINDOW_BYTES - MAX_CHUNK_BYTES as u64;
        resume_after_checkpoint(&h, &request, &gate, prefix).await;
        if mode == "window-frame-gated" {
            // This provider holds transport EOF after the complete frame. Verify the SQL
            // checkpoint while remote cleanup has not started and nothing can be published.
            resume_after_checkpoint(&h, &request, &gate, WINDOW_BYTES).await;
        }
        until_event(&h.marker, "window-cleanup-start 0").await;
        let first = progress_at(&mut stream, WINDOW_BYTES, WINDOW_BYTES).await;
        assert_eq!(first.received_total, Some(WINDOW_BYTES + WINDOW_TAIL));
        assert_ranges(&h, &[(0, WINDOW_BYTES)], 2);
        assert_unpublished(&h, &request).await;
        let stage = checkpoint(&h, &request, WINDOW_BYTES).await;
        assert_eq!(stage.staged_bytes, WINDOW_BYTES);
        assert!(stage.stage_name.is_some());
        let mut waiting = Box::pin(run.wait());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        release(&h, 0);

        until_event(&h.marker, &format!("window-cleanup-start {WINDOW_BYTES}")).await;
        let last = progress_at(&mut stream, WINDOW_BYTES + WINDOW_TAIL, WINDOW_TAIL).await;
        assert_eq!(last.received_total, first.received_total);
        assert!(last.sequence > first.sequence);
        let first_call = first.provider.unwrap().invocation.unwrap();
        let last_call = last.provider.unwrap().invocation.unwrap();
        assert_eq!(first_call.request_id, request.key.request_id().unwrap());
        assert_eq!(first_call.request_id, last_call.request_id);
        assert_eq!(first_call.attempt, last_call.attempt);
        assert_ne!(first_call.lease_id, last_call.lease_id);
        let current = h
            .runtime
            .jobs()
            .targets(&request.key, "", 128)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(current.stage_name, stage.stage_name);
        assert!((WINDOW_BYTES..=WINDOW_BYTES + WINDOW_TAIL).contains(&current.staged_bytes));
        assert_unpublished(&h, &request).await;
        release(&h, WINDOW_BYTES);

        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_complete_bytes(&h, &request, WINDOW_BYTES + WINDOW_TAIL).await;
        assert_ranges(&h, &[(0, WINDOW_BYTES), (WINDOW_BYTES, WINDOW_TAIL)], 2);
        assert_drained(run.observation_run_id(), 2, true);
        let progress = run.progress().latest();
        assert_eq!(progress.received_bytes, WINDOW_BYTES + WINDOW_TAIL);
        assert!(matches!(progress.outcome, ProgressOutcome::Succeeded));
        h.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_and_exact_window_files_each_issue_one_read() {
    for (source, size) in [("window-empty", 0), ("window-exact", WINDOW_BYTES)] {
        let h = Harness::open("window-normal", WAIT, 3 * WINDOW_BYTES).await;
        let request = submit(&h, source).await;
        let run = h
            .runtime
            .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
            .await
            .unwrap();
        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_complete_bytes(&h, &request, size).await;
        assert_ranges(&h, &[(0, size)], 2);
        assert!(
            events(&h)
                .iter()
                .any(|event| event == "window-cleanup-done 0")
        );
        assert_drained(run.observation_run_id(), 1, true);
        h.close(false).await;
    }
}

fn primary(error: &Error) -> &Error {
    match error {
        Error::Cleanup { cause, .. } => primary(cause),
        other => other,
    }
}

fn provider_cause(error: &HostError) -> &HostError {
    match error {
        HostError::CallCleanup { cause, .. } | HostError::CallObservation { cause, .. } => {
            provider_cause(cause)
        }
        other => other,
    }
}

fn cleanup_unavailable(error: &HostError) -> bool {
    match error {
        HostError::Cleanup(cleanup) | HostError::CallCleanup { cleanup, .. } => {
            matches!(provider_cause(cleanup), HostError::Rpc(rpc) if rpc.code == ErrorCode::Unavailable)
        }
        HostError::CallObservation { cause, .. } => cleanup_unavailable(cause),
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_second_read_preserves_typed_primary_and_cleanup_without_a_third_read() {
    for mode in ["window-partial-failure", "window-dual-failure"] {
        let h = Harness::open(mode, WAIT, 3 * WINDOW_BYTES).await;
        let request = submit(&h, "window-three").await;
        let run = h
            .runtime
            .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
            .await
            .unwrap();
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        let Error::Provider(provider) = primary(&error) else {
            panic!("lost provider primary: {error:?}")
        };
        assert!(
            matches!(provider_cause(provider), HostError::Rpc(rpc) if rpc.code == ErrorCode::PermissionDenied),
            "{error:?}"
        );
        assert_eq!(
            cleanup_unavailable(provider),
            mode == "window-dual-failure",
            "{error:?}"
        );
        if mode == "window-dual-failure" {
            // The SDK reports the retained cleanup failure on Shutdown, then
            // the fixture exits nonzero. Both original causes remain observable.
            let terminal = tokio::time::timeout(WAIT, h.plugin.wait_exit())
                .await
                .unwrap()
                .unwrap_err();
            assert!(matches!(
                provider_cause(&terminal),
                HostError::Rpc(rpc) if rpc.code == ErrorCode::PermissionDenied
            ));
            assert!(cleanup_unavailable(&terminal));
        }
        assert_ranges(&h, &[(0, WINDOW_BYTES), (WINDOW_BYTES, WINDOW_BYTES)], 2);
        assert_unpublished(&h, &request).await;
        let job = h
            .runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!(job.state, JobState::Failed);
        assert_eq!(job.failure.unwrap().kind, FailureKind::Authentication);
        let progress = run.progress().latest();
        assert_eq!(
            progress.received_bytes,
            WINDOW_BYTES + MAX_CHUNK_BYTES as u64
        );
        assert_eq!(
            progress.received_total,
            Some(2 * WINDOW_BYTES + WINDOW_TAIL)
        );
        assert!(matches!(progress.outcome, ProgressOutcome::Failed(_)));
        assert_drained(run.observation_run_id(), 2, false);
        h.close(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_invalid_offset_late_eos_and_cleanup_errors_never_start_the_next_window() {
    for mode in [
        "window-short",
        "window-wrong-offset",
        "window-late-error",
        "window-cleanup-failure",
    ] {
        let h = Harness::open(mode, WAIT, 3 * WINDOW_BYTES).await;
        let request = submit(&h, "window-tail").await;
        let run = h
            .runtime
            .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
            .await
            .unwrap();
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        let Error::Provider(provider) = primary(&error) else {
            panic!("lost provider failure: {error:?}")
        };
        if mode == "window-cleanup-failure" {
            assert!(cleanup_unavailable(provider), "{error:?}");
        } else {
            assert!(
                matches!(provider_cause(provider), HostError::Rpc(rpc) if rpc.code == ErrorCode::DataLoss),
                "{mode}: {error:?}"
            );
        }
        assert_ranges(&h, &[(0, WINDOW_BYTES)], 2);
        assert_unpublished(&h, &request).await;
        assert_drained(run.observation_run_id(), 1, false);
        h.close(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_data_loss_retries_only_the_failed_read_window() {
    let mut h = Harness::open("window-corrupt-complete", WAIT, 3 * WINDOW_BYTES).await;
    let request = submit(&h, "window-three").await;
    let context = b"windowed-context".to_vec();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), context.clone())
        .await
        .unwrap();
    let error = run.wait().await.unwrap_err();
    assert!(
        matches!(primary(&error), Error::Provider(provider)
        if matches!(provider_cause(provider), HostError::Rpc(rpc) if rpc.code == ErrorCode::DataLoss)),
        "{error:?}"
    );
    assert_drained(run.observation_run_id(), 2, false);
    assert_unpublished(&h, &request).await;
    assert_ranges(&h, &[(0, WINDOW_BYTES), (WINDOW_BYTES, WINDOW_BYTES)], 2);
    let failed = checkpoint(&h, &request, 2 * WINDOW_BYTES).await;
    let raw = h
        .root
        .path()
        .join("staging")
        .join(failed.stage_name.unwrap());
    assert_eq!(raw.metadata().unwrap().len(), 2 * WINDOW_BYTES);
    assert_eq!(
        raw.with_extension("chunks").metadata().unwrap().len(),
        (1 + WINDOW_BYTES / CHUNK_SIZE as u64) * blake3::OUT_LEN as u64
    );
    // Replace the failing fixture with a healthy provider of the same immutable version.
    let _ = h.host.remove("ingest-fixture").await;
    h.marker = h.root.path().join("retry.events");
    h.plugin = register(&h.host, "window-normal", &h.marker).await;
    let retry = h
        .runtime
        .start(&request.key, h.plugin.clone(), context)
        .await
        .unwrap();
    assert_eq!(retry.wait().await.unwrap().attempt, 2);
    assert_ranges(
        &h,
        &[
            (WINDOW_BYTES, WINDOW_BYTES),
            (2 * WINDOW_BYTES, WINDOW_TAIL),
        ],
        1,
    );
    assert_complete_bytes(&h, &request, 2 * WINDOW_BYTES + WINDOW_TAIL).await;
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_joins_the_partial_window_and_writer_after_the_observer_is_dropped() {
    let h = Harness::open("window-cancel", WAIT, 3 * WINDOW_BYTES).await;
    let request = submit(&h, "window-three").await;
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
        .await
        .unwrap();
    until_event(&h.marker, "window-stalled").await;
    let mut pause = Box::pin(run.pause_and_wait());
    assert!(futures::poll!(pause.as_mut()).is_pending());
    drop(pause);
    until_event(&h.marker, &format!("window-cleanup-start {WINDOW_BYTES}")).await;
    assert_ranges(&h, &[(0, WINDOW_BYTES), (WINDOW_BYTES, WINDOW_BYTES)], 2);
    assert_unpublished(&h, &request).await;
    let active = file_io::snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == run.observation_run_id())
        .unwrap();
    assert!(!active.drained && active.outcome.is_none());
    let mut waiting = Box::pin(run.wait());
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    release(&h, WINDOW_BYTES);
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(
            primary(&error),
            Error::Cancelled | Error::Provider(HostError::Cancelled)
        ),
        "{error:?}"
    );
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        JobState::Paused
    );
    assert!(
        events(&h)
            .iter()
            .any(|event| *event == format!("window-cleanup-done {WINDOW_BYTES}"))
    );
    assert_ranges(&h, &[(0, WINDOW_BYTES), (WINDOW_BYTES, WINDOW_BYTES)], 2);
    assert_unpublished(&h, &request).await;
    assert_drained(run.observation_run_id(), 2, false);
    assert!(matches!(
        run.progress().latest().outcome,
        ProgressOutcome::Interrupted
    ));
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopen_after_partial_window_resumes_at_first_corrupt_block() {
    let mut h = Harness::open("window-cancel", WAIT, 3 * WINDOW_BYTES).await;
    let request = submit(&h, "window-three").await;
    let interrupted = h
        .runtime
        .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
        .await
        .unwrap();
    until_event(&h.marker, "window-stalled").await;
    let previous = checkpoint(&h, &request, WINDOW_BYTES).await;
    let old_stage = previous.stage_name.as_ref().unwrap();
    assert_unpublished(&h, &request).await;
    h.runtime.begin_close();
    until_event(&h.marker, &format!("window-cleanup-start {WINDOW_BYTES}")).await;
    release(&h, WINDOW_BYTES);
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    let error = interrupted.wait().await.unwrap_err();
    assert!(
        matches!(
            primary(&error),
            Error::Cancelled | Error::Provider(HostError::Cancelled)
        ),
        "{error:?}"
    );
    let (paused, transfer) = h
        .runtime
        .jobs()
        .query_with_transfer(&request.key)
        .await
        .unwrap();
    let paused = paused.into_full().unwrap();
    assert_eq!((paused.state, paused.attempt), (JobState::Paused, 1));
    let high_water = transfer.bytes_done_total;
    assert!((WINDOW_BYTES..=2 * WINDOW_BYTES).contains(&high_water));
    assert_eq!(transfer.bytes_retried, 0);
    assert_ranges(&h, &[(0, WINDOW_BYTES), (WINDOW_BYTES, WINDOW_BYTES)], 2);
    assert_unpublished(&h, &request).await;
    assert_drained(interrupted.observation_run_id(), 2, false);
    h.host.remove("ingest-fixture").await.unwrap();

    // Reuse the existing passive reopen lifecycle. Only the explicit start
    // below supplies context and authorizes another attempt of this Paused job.
    let resume = WINDOW_BYTES - weft_core::files::CHUNK_SIZE as u64;
    let old_path = h.root.path().join("staging").join(old_stage);
    // Keep the length and the SQL checkpoint intact. Only rehashing the
    // prefix discovers the damage one block before the second Read window.
    std::os::unix::fs::FileExt::write_all_at(
        &fs::OpenOptions::new().write(true).open(&old_path).unwrap(),
        &[0xff],
        resume + 7,
    )
    .unwrap();
    h.marker = h.root.path().join("resumed.events");
    h.plugin = register(&h.host, "window-gated", &h.marker).await;
    h.runtime = IngestRuntime::open(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: 3 * WINDOW_BYTES,
        },
    )
    .await
    .unwrap();
    let reopened = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (reopened.state, reopened.attempt, reopened.revision),
        (JobState::Paused, 1, paused.revision)
    );
    assert_eq!(
        checkpoint(&h, &request, WINDOW_BYTES).await.stage_name,
        previous.stage_name
    );
    assert!(!h.marker.exists(), "reopen must not schedule provider work");

    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
        .await
        .unwrap();
    let stream = run.progress();
    let queued = stream.latest();
    assert!(queued.restored && queued.bytes_done_total >= high_water);
    let mut last_bytes = queued.bytes_done_total;
    for offset in [resume, resume + WINDOW_BYTES] {
        let received = resume + WINDOW_BYTES;
        until_event(&h.marker, &format!("window-cleanup-start {offset}")).await;
        let current = checkpoint(&h, &request, received).await;
        let progress = stream.latest();
        assert!(progress.restored);
        assert!(progress.bytes_done_total >= last_bytes);
        assert!(progress.percent.is_some_and(|p| p <= 99));
        assert_eq!(progress.bytes_total, Some(2 * WINDOW_BYTES + WINDOW_TAIL));
        last_bytes = progress.bytes_done_total;
        assert_eq!(current.source, previous.source);
        assert_eq!(current.stage_name, previous.stage_name);
        assert!(old_path.exists());
        assert_unpublished(&h, &request).await;
        release(&h, offset);
    }
    // The recovered raw file is verified by ordinary CAS import after the RPCs drain.
    let complete = tokio::time::timeout(WAIT * 6, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(complete.attempt, 2);
    let final_progress = stream.latest();
    assert_eq!(
        final_progress.bytes_done_total,
        2 * WINDOW_BYTES + WINDOW_TAIL
    );
    assert_eq!(final_progress.bytes_retried, high_water - resume);
    let (_, saved) = h
        .runtime
        .jobs()
        .query_with_transfer(&request.key)
        .await
        .unwrap();
    assert_eq!(final_progress.bytes_retried, saved.bytes_retried);
    assert_eq!(final_progress.bytes_done_total, saved.bytes_done_total);
    assert_eq!(final_progress.percent, Some(100));
    assert_eq!(
        (
            final_progress.targets_done,
            final_progress.targets_known,
            final_progress.targets_final
        ),
        (1, 1, true)
    );
    assert_complete_bytes(&h, &request, 2 * WINDOW_BYTES + WINDOW_TAIL).await;
    assert_ranges(
        &h,
        &[
            (resume, WINDOW_BYTES),
            (resume + WINDOW_BYTES, WINDOW_BYTES + WINDOW_TAIL - resume),
        ],
        1,
    );
    let observed = file_io::snapshot()
        .completed
        .into_iter()
        .find(|r| r.run_id == run.observation_run_id())
        .unwrap();
    assert!(observed.drained);
    assert_eq!(
        observed.count(Counter::ReceivedBytes),
        2 * WINDOW_BYTES + WINDOW_TAIL - resume
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_staging_failure_remains_primary_and_joins_without_another_read() {
    let h = Harness::open("window-normal", WAIT, 3 * WINDOW_BYTES).await;
    // A real test-owned filesystem failure, not a production injection hook.
    let staging = h.root.path().join("cas/staging");
    let saved = h.root.path().join("cas/staging-saved");
    fs::rename(&staging, &saved).unwrap();
    fs::write(&staging, b"not a directory").unwrap();
    let request = submit(&h, "window-tail").await;
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), b"windowed-context".to_vec())
        .await
        .unwrap();
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(primary(&error), Error::Cas(error) if matches!(error.as_ref(), ManagedFileError::File(FileError::Invalid("non-directory or symlink in file store")))),
        "{error:?}"
    );
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(job.failure.unwrap().kind, FailureKind::Disk);
    assert_ranges(&h, &[(0, WINDOW_BYTES)], 2);
    assert_unpublished(&h, &request).await;
    assert_drained(run.observation_run_id(), 1, false);
    fs::remove_file(&staging).unwrap();
    fs::rename(saved, staging).unwrap();
    h.close(true).await;
}
