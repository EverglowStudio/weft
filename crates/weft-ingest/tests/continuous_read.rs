#![cfg(unix)]
//! Real SDK subprocess/UDS, SQLite and CAS contracts for continuous file Reads.

#[path = "support/events.rs"]
mod events;
#[path = "support/stages.rs"]
mod stages;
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
    request.max_file_bytes = LARGE_FILE_BYTES;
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
        .filter_map(|line| line.strip_prefix("continuous-read "))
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

fn assert_read(h: &Harness, offset: u64, size: u64, resolutions: usize) {
    let calls = reads(h);
    assert_eq!(calls.len(), 1, "expected a single file Read: {calls:?}");
    assert_eq!((calls[0].1, calls[0].2), (offset, size - offset));
    // A reopened job already has its root, so only the download pin resolves again.
    assert_eq!(
        events(h).iter().filter(|line| *line == "resolve").count(),
        resolutions
    );
}

fn assert_drained(run_id: u64, published: bool) {
    let run = file_io::snapshot()
        .completed
        .into_iter()
        .find(|run| run.run_id == run_id)
        .unwrap();
    assert!(run.drained && run.active.is_empty());
    assert_eq!(run.phases[Phase::StageWrite as usize].started, 1);
    assert_eq!(run.phases[Phase::DiskDrain as usize].started, 1);
    assert_eq!(run.phases[Phase::RpcDrain as usize].started, 1);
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
    // Synchronize with the durable checkpoint itself.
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
            .any(|event| event == "continuous-cleanup-start 0")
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

#[test]
fn producer_stages_follow_durable_ready_and_late_read_failure() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for (mode, fails) in [
        ("continuous-normal", false),
        ("continuous-late-error", true),
    ] {
        let h = runtime.block_on(Harness::open(mode, WAIT, 3 * PREFIX_BYTES));
        let request = runtime.block_on(submit(&h, "continuous-tail"));
        let events = stages::capture_stage_events(|| {
            runtime.block_on(async {
                let run = h
                    .runtime
                    .start(
                        &request.key,
                        h.plugin.clone(),
                        b"continuous-context".to_vec(),
                    )
                    .await
                    .unwrap();
                let outcome = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
                assert_eq!(outcome.is_err(), fails);
            });
        });
        let key = blake3::hash(request.source.as_bytes()).to_hex().to_string();
        let host: Vec<_> = events
            .iter()
            .filter(|event| event["operation"] != "provider")
            .collect();
        assert!(!host.is_empty());
        for (index, event) in events.iter().enumerate() {
            assert_eq!(event["event"], "ingest.stage");
            assert_eq!(event["job_id"], request.key.command_id);
            assert_eq!(event["run_id"], events[0]["run_id"]);
            assert_eq!(event["sequence"], (index + 1).to_string());
            if let Some(target) = event.get("target_key") {
                assert_eq!(target, &key);
                assert_eq!(event["attempt"], "1");
            }
            assert!(!event.values().any(|value| value.contains("continuous-")));
        }
        for event in &host {
            let pair: Vec<_> = host
                .iter()
                .filter(|other| other["stage_id"] == event["stage_id"])
                .collect();
            assert_eq!(pair.len(), 2);
            assert_eq!(pair[0]["stage_state"], "1");
            assert_ne!(pair[1]["stage_state"], "1");
            assert_eq!(pair[0]["operation"], pair[1]["operation"]);
            assert_eq!(pair[0].get("target_key"), pair[1].get("target_key"));
        }
        let terminal = |operation: &str| {
            host.iter()
                .copied()
                .find(|e| e["operation"] == operation && e["stage_state"] != "1")
                .unwrap()
        };
        assert_eq!(terminal("claim")["attempt"], "1");
        assert_eq!(terminal("queue")["stage_state"], "2");
        assert_eq!(terminal("read_admission")["target_key"], key);
        if fails {
            runtime.block_on(assert_unpublished(&h, &request));
            assert!(host.iter().any(|event| matches!(
                event["operation"].as_str(),
                "prefetch" | "transfer" | "rpc_drain"
            ) && event["failed"] == "true"));
            assert_eq!(terminal("verify")["stage_state"], "0");
            assert!(
                host.iter()
                    .all(|event| event["operation"] != "publish" && !event.contains_key("ready"))
            );
        } else {
            runtime.block_on(assert_complete_bytes(&h, &request, PREFIX_BYTES + TAIL));
            for operation in [
                "prefetch",
                "transfer",
                "stage_write",
                "finalize_sync",
                "verify",
                "prepare",
                "seal",
                "publish",
                "cleanup",
            ] {
                let done = terminal(operation);
                assert_eq!(done["stage_state"], "2");
                assert_eq!(done["target_key"], key);
            }
            assert_eq!(terminal("publish")["publication_effect"], "created");
            assert_eq!(terminal("publish")["ready"], "true");
            assert_eq!(
                terminal("publish")["received_bytes"],
                (PREFIX_BYTES + TAIL).to_string()
            );

            // A fresh job for the same pinned object reuses the Ready file
            // without a second Read, and has a distinct publication receipt.
            let mut repeat = request.clone();
            repeat.key.command_id = uuid::Uuid::now_v7().to_string();
            let reused = stages::capture_stage_events(|| {
                runtime.block_on(async {
                    h.runtime.submit(repeat.clone()).await.unwrap();
                    let run = h
                        .runtime
                        .start(
                            &repeat.key,
                            h.plugin.clone(),
                            b"continuous-context".to_vec(),
                        )
                        .await
                        .unwrap();
                    let job = tokio::time::timeout(WAIT, run.wait())
                        .await
                        .unwrap()
                        .unwrap();
                    assert_eq!(job.published_files, 1);
                });
            });
            assert_eq!(reads(&h).len(), 1);
            assert_ne!(reused[0]["run_id"], events[0]["run_id"]);
            assert_eq!(reused[0]["sequence"], "1");
            assert!(reused.iter().all(|event| event["operation"] != "transfer"));
            for operation in ["ready_reuse", "publish"] {
                let event = reused
                    .iter()
                    .find(|event| event["operation"] == operation && event["stage_state"] == "3")
                    .unwrap();
                assert_eq!(event["job_id"], repeat.key.command_id);
                assert_eq!(event["target_key"], key);
                assert_eq!(event["received_bytes"], "0");
            }
        }
        runtime.block_on(h.close(fails));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_waits_for_clean_eof_and_cleanup_on_both_progress_paths() {
    for mode in ["continuous-split-gated", "continuous-frame-gated"] {
        let h = Harness::open(mode, WAIT, 3 * PREFIX_BYTES).await;
        let gate = UnixListener::bind(h.marker.with_extension("checkpoint")).unwrap();
        let request = submit(&h, "continuous-tail").await;
        let run = h
            .runtime
            .start(
                &request.key,
                h.plugin.clone(),
                b"continuous-context".to_vec(),
            )
            .await
            .unwrap();
        let mut stream = run.progress();
        // Force the interval to commit the prefix before the provider sends the last chunk.
        // The remaining chunk cannot trigger a checkpoint by exhausting the byte budget.
        let total = PREFIX_BYTES + TAIL;
        resume_after_checkpoint(&h, &request, &gate, PREFIX_BYTES).await;
        if mode == "continuous-frame-gated" {
            // A complete frame alone cannot authorize publication.
            resume_after_checkpoint(&h, &request, &gate, total).await;
        }
        until_event(&h.marker, "continuous-cleanup-start 0").await;
        let progress = progress_at(&mut stream, total, total).await;
        assert_eq!(progress.received_total, Some(total));
        let call = progress.provider.unwrap().invocation.unwrap();
        assert_eq!(call.request_id, request.key.request_id().unwrap());
        assert_eq!(call.lease_id, reads(&h)[0].0);
        assert_read(&h, 0, total, 2);
        assert_unpublished(&h, &request).await;
        let mut waiting = Box::pin(run.wait());
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        release(&h, 0);

        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_complete_bytes(&h, &request, PREFIX_BYTES + TAIL).await;
        assert_read(&h, 0, total, 2);
        assert_drained(run.observation_run_id(), true);
        let progress = run.progress().latest();
        assert_eq!(progress.received_bytes, PREFIX_BYTES + TAIL);
        assert!(matches!(progress.outcome, ProgressOutcome::Succeeded));
        h.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_and_block_aligned_files_each_issue_one_read() {
    for (source, size) in [
        ("continuous-empty", 0),
        ("continuous-exact", SQL_LAG_BYTES + MAX_CHUNK_BYTES as u64),
    ] {
        let h = Harness::open("continuous-normal", WAIT, size.max(1)).await;
        let request = submit(&h, source).await;
        let run = h
            .runtime
            .start(
                &request.key,
                h.plugin.clone(),
                b"continuous-context".to_vec(),
            )
            .await
            .unwrap();
        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        assert_complete_bytes(&h, &request, size).await;
        assert_read(&h, 0, size, 2);
        assert!(
            events(&h)
                .iter()
                .any(|event| event == "continuous-cleanup-done 0")
        );
        assert_drained(run.observation_run_id(), true);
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
async fn partial_read_preserves_typed_primary_and_cleanup_without_redispatch() {
    for mode in ["continuous-partial-failure", "continuous-dual-failure"] {
        let h = Harness::open(mode, WAIT, 3 * PREFIX_BYTES).await;
        let request = submit(&h, "continuous-multi").await;
        let run = h
            .runtime
            .start(
                &request.key,
                h.plugin.clone(),
                b"continuous-context".to_vec(),
            )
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
            mode == "continuous-dual-failure",
            "{error:?}"
        );
        if mode == "continuous-dual-failure" {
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
        assert_read(&h, 0, 2 * PREFIX_BYTES + TAIL, 2);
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
            PREFIX_BYTES + MAX_CHUNK_BYTES as u64
        );
        assert_eq!(progress.received_total, Some(2 * PREFIX_BYTES + TAIL));
        assert!(matches!(progress.outcome, ProgressOutcome::Failed(_)));
        assert_drained(run.observation_run_id(), false);
        h.close(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_invalid_offset_late_eos_and_cleanup_errors_prevent_publication() {
    for mode in [
        "continuous-short",
        "continuous-wrong-offset",
        "continuous-late-error",
        "continuous-cleanup-failure",
    ] {
        let h = Harness::open(mode, WAIT, 3 * PREFIX_BYTES).await;
        let request = submit(&h, "continuous-tail").await;
        let run = h
            .runtime
            .start(
                &request.key,
                h.plugin.clone(),
                b"continuous-context".to_vec(),
            )
            .await
            .unwrap();
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        let Error::Provider(provider) = primary(&error) else {
            panic!("lost provider failure: {error:?}")
        };
        if mode == "continuous-cleanup-failure" {
            assert!(cleanup_unavailable(provider), "{error:?}");
        } else {
            assert!(
                matches!(provider_cause(provider), HostError::Rpc(rpc) if rpc.code == ErrorCode::DataLoss),
                "{mode}: {error:?}"
            );
        }
        assert_read(&h, 0, PREFIX_BYTES + TAIL, 2);
        assert_unpublished(&h, &request).await;
        assert_drained(run.observation_run_id(), false);
        h.close(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_data_loss_discards_only_bytes_from_the_untrusted_read() {
    let mut h = Harness::open("continuous-cancel", WAIT, 3 * PREFIX_BYTES).await;
    let request = submit(&h, "continuous-multi").await;
    let total = 2 * PREFIX_BYTES + TAIL;
    let prefix = PREFIX_BYTES + MAX_CHUNK_BYTES as u64;
    let context = b"continuous-context".to_vec();
    let first = h
        .runtime
        .start(&request.key, h.plugin.clone(), context.clone())
        .await
        .unwrap();
    until_event(&h.marker, "continuous-stalled").await;
    let staged = checkpoint(&h, &request, prefix).await;
    let raw = h
        .root
        .path()
        .join("staging")
        .join(staged.stage_name.unwrap());
    release(&h, 0);
    let error = first.pause_and_wait().await.unwrap_err();
    assert!(matches!(
        primary(&error),
        Error::Cancelled | Error::Provider(HostError::Cancelled)
    ));
    assert_drained(first.observation_run_id(), false);
    assert_eq!(raw.metadata().unwrap().len(), prefix);
    assert_read(&h, 0, total, 2);

    h.host.remove("ingest-fixture").await.unwrap();
    h.marker = h.root.path().join("corrupt.events");
    h.plugin = register(&h.host, "continuous-corrupt-complete", &h.marker).await;
    let corrupt = h
        .runtime
        .start(&request.key, h.plugin.clone(), context.clone())
        .await
        .unwrap();
    let error = corrupt.wait().await.unwrap_err();
    assert!(
        matches!(primary(&error), Error::Provider(provider)
        if matches!(provider_cause(provider), HostError::Rpc(rpc) if rpc.code == ErrorCode::DataLoss)),
        "{error:?}"
    );
    assert_drained(corrupt.observation_run_id(), false);
    assert_unpublished(&h, &request).await;
    assert_read(&h, prefix, total, 1);
    assert_eq!(raw.metadata().unwrap().len(), total);
    assert_eq!(
        raw.with_extension("chunks").metadata().unwrap().len(),
        (1 + prefix / CHUNK_SIZE as u64) * blake3::OUT_LEN as u64
    );

    let _ = h.host.remove("ingest-fixture").await;
    h.marker = h.root.path().join("retry.events");
    h.plugin = register(&h.host, "continuous-normal", &h.marker).await;
    let retry = h
        .runtime
        .start(&request.key, h.plugin.clone(), context)
        .await
        .unwrap();
    assert_eq!(retry.wait().await.unwrap().attempt, 3);
    assert_read(&h, prefix, total, 1);
    assert_complete_bytes(&h, &request, total).await;
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_joins_the_partial_read_and_writer_after_the_observer_is_dropped() {
    let h = Harness::open("continuous-cancel", WAIT, 3 * PREFIX_BYTES).await;
    let request = submit(&h, "continuous-multi").await;
    let run = h
        .runtime
        .start(
            &request.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
        .await
        .unwrap();
    until_event(&h.marker, "continuous-stalled").await;
    let mut pause = Box::pin(run.pause_and_wait());
    assert!(futures::poll!(pause.as_mut()).is_pending());
    drop(pause);
    until_event(&h.marker, "continuous-cleanup-start 0").await;
    assert_read(&h, 0, 2 * PREFIX_BYTES + TAIL, 2);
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
    release(&h, 0);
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
            .any(|event| event == "continuous-cleanup-done 0")
    );
    assert_read(&h, 0, 2 * PREFIX_BYTES + TAIL, 2);
    assert_unpublished(&h, &request).await;
    assert_drained(run.observation_run_id(), false);
    assert!(matches!(
        run.progress().latest().outcome,
        ProgressOutcome::Interrupted
    ));
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopen_after_partial_read_resumes_at_first_corrupt_block() {
    let mut h = Harness::open("continuous-cancel", WAIT, 3 * PREFIX_BYTES).await;
    let request = submit(&h, "continuous-multi").await;
    let interrupted = h
        .runtime
        .start(
            &request.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
        .await
        .unwrap();
    until_event(&h.marker, "continuous-stalled").await;
    let previous = checkpoint(&h, &request, PREFIX_BYTES).await;
    let old_stage = previous.stage_name.as_ref().unwrap();
    assert_unpublished(&h, &request).await;
    h.runtime.begin_close();
    until_event(&h.marker, "continuous-cleanup-start 0").await;
    release(&h, 0);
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
    assert!((PREFIX_BYTES..=2 * PREFIX_BYTES).contains(&high_water));
    assert_eq!(transfer.bytes_retried, 0);
    assert_read(&h, 0, 2 * PREFIX_BYTES + TAIL, 2);
    assert_unpublished(&h, &request).await;
    assert_drained(interrupted.observation_run_id(), false);
    h.host.remove("ingest-fixture").await.unwrap();

    // Reuse the existing passive reopen lifecycle. Only the explicit start
    // below supplies context and authorizes another attempt of this Paused job.
    let resume = PREFIX_BYTES - weft_core::files::CHUNK_SIZE as u64;
    let old_path = h.root.path().join("staging").join(old_stage);
    // Keep the length and the SQL checkpoint intact. Only rehashing the
    // prefix discovers the damage before the last checkpoint.
    std::os::unix::fs::FileExt::write_all_at(
        &fs::OpenOptions::new().write(true).open(&old_path).unwrap(),
        &[0xff],
        resume + 7,
    )
    .unwrap();
    h.marker = h.root.path().join("resumed.events");
    h.plugin = register(&h.host, "continuous-gated", &h.marker).await;
    h.runtime = IngestRuntime::open(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: 3 * PREFIX_BYTES,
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
        checkpoint(&h, &request, PREFIX_BYTES).await.stage_name,
        previous.stage_name
    );
    assert!(!h.marker.exists(), "reopen must not schedule provider work");

    let run = h
        .runtime
        .start(
            &request.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
        .await
        .unwrap();
    let stream = run.progress();
    let queued = stream.latest();
    assert!(queued.restored && queued.bytes_done_total >= high_water);
    let total = 2 * PREFIX_BYTES + TAIL;
    until_event(&h.marker, &format!("continuous-cleanup-start {resume}")).await;
    let current = checkpoint(&h, &request, total).await;
    let progress = stream.latest();
    assert!(progress.restored);
    assert!(progress.bytes_done_total >= queued.bytes_done_total);
    assert!(progress.percent.is_some_and(|p| p <= 99));
    assert_eq!(progress.bytes_total, Some(total));
    assert_eq!(current.source, previous.source);
    assert_eq!(current.stage_name, previous.stage_name);
    assert!(old_path.exists());
    assert_unpublished(&h, &request).await;
    release(&h, resume);
    // The recovered raw file is verified by ordinary CAS import after the RPC drains.
    let complete = tokio::time::timeout(WAIT * 6, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(complete.attempt, 2);
    let final_progress = stream.latest();
    assert_eq!(final_progress.bytes_done_total, 2 * PREFIX_BYTES + TAIL);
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
    assert_complete_bytes(&h, &request, 2 * PREFIX_BYTES + TAIL).await;
    assert_read(&h, resume, total, 1);
    let observed = file_io::snapshot()
        .completed
        .into_iter()
        .find(|r| r.run_id == run.observation_run_id())
        .unwrap();
    assert!(observed.drained);
    assert_eq!(
        observed.count(Counter::ReceivedBytes),
        2 * PREFIX_BYTES + TAIL - resume
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_staging_failure_remains_primary_and_joins_without_another_read() {
    let h = Harness::open("continuous-normal", WAIT, 3 * PREFIX_BYTES).await;
    // A real test-owned filesystem failure, not a production injection hook.
    let staging = h.root.path().join("cas/staging");
    let saved = h.root.path().join("cas/staging-saved");
    fs::rename(&staging, &saved).unwrap();
    fs::write(&staging, b"not a directory").unwrap();
    let request = submit(&h, "continuous-tail").await;
    let run = h
        .runtime
        .start(
            &request.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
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
    assert_read(&h, 0, PREFIX_BYTES + TAIL, 2);
    assert_unpublished(&h, &request).await;
    assert_drained(run.observation_run_id(), false);
    fs::remove_file(&staging).unwrap();
    fs::rename(saved, staging).unwrap();
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_read_crosses_256_mib_and_checkpoints_before_eof() {
    use weft_plugin_host::Attempt;
    use weft_plugin_sdk::{ReadRequest, Target};

    let h = Harness::database_config(
        "continuous-lag",
        Config {
            lease_ms: 10_000,
            call_timeout: std::time::Duration::from_secs(600),
            provider_capacity: weft_ingest::ProviderCapacity::new(1, 1).unwrap(),
            max_staging_bytes: LARGE_FILE_BYTES,
        },
        None,
    )
    .await;
    let gate = UnixListener::bind(h.marker.with_extension("lag-past-cap")).unwrap();
    let request = submit(&h, "continuous-large").await;
    let run = h
        .runtime
        .start(
            &request.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
        .await
        .unwrap();
    // Hold the provider past the SQL lag cap. Its single lease is still live.
    let (mut socket, _) = tokio::time::timeout(WAIT * 4, gate.accept())
        .await
        .unwrap()
        .unwrap();
    let mid = checkpoint(&h, &request, SQL_LAG_BYTES).await;
    assert!((SQL_LAG_BYTES..LARGE_FILE_BYTES).contains(&mid.staged_bytes));
    assert_unpublished(&h, &request).await;
    assert_read(&h, 0, LARGE_FILE_BYTES, 2);

    // A competing Read must wait for the same lease to finish, even across
    // the next checkpoint and the 256 MiB boundary.
    let mut slots = h.host.file_slot_status();
    let mut waiter = h
        .plugin
        .read(
            &Attempt::new("waiter", 1).unwrap(),
            ReadRequest {
                target: Some(Target {
                    id: "a".into(),
                    display_name: "a".into(),
                    version: "v1".into(),
                    size: Some(SIZE),
                    ..Default::default()
                })
                .into(),
                offset: SIZE - 1,
                length: Some(1),
                ..Default::default()
            },
            WAIT * 10,
        )
        .unwrap();
    tokio::time::timeout(WAIT, slots.wait_for(|s| s.active == 1 && s.queued == 1))
        .await
        .unwrap()
        .unwrap();
    socket.write_u8(1).await.unwrap();
    let frame = waiter.message().await.unwrap().unwrap();
    assert_eq!(frame.offset, SIZE - 1);
    assert_eq!(frame.data, bytes(SIZE - 1, 1));
    assert!(waiter.message().await.unwrap().unwrap().complete);
    assert!(waiter.message().await.unwrap().is_none());
    waiter.cancel_and_wait().await.unwrap();
    let log = events(&h);
    let drained = log
        .iter()
        .position(|event| event == "continuous-cleanup-done 0")
        .unwrap();
    let admitted = log.iter().rposition(|event| event == "read").unwrap();
    assert!(drained < admitted);
    tokio::time::timeout(WAIT, slots.wait_for(|s| s.active == 0 && s.queued == 0))
        .await
        .unwrap()
        .unwrap();

    tokio::time::timeout(WAIT * 10, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_complete_bytes(&h, &request, LARGE_FILE_BYTES).await;
    assert_read(&h, 0, LARGE_FILE_BYTES, 2);
    assert_drained(run.observation_run_id(), true);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_jobs_keep_one_read_per_file() {
    let h = Harness::database_config(
        "continuous-priority",
        Config {
            lease_ms: 10_000,
            call_timeout: WAIT,
            provider_capacity: weft_ingest::ProviderCapacity::new(2, 2).unwrap(),
            max_staging_bytes: 8 * PREFIX_BYTES,
        },
        None,
    )
    .await;
    let mut long_job = h.request("priority-long-root").await;
    long_job.max_file_bytes = 3 * PREFIX_BYTES;
    let short_job = h.request("a").await;
    h.runtime.submit(long_job.clone()).await.unwrap();
    h.runtime.submit(short_job.clone()).await.unwrap();

    let long_run = h
        .runtime
        .start(
            &long_job.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
        .await
        .unwrap();
    let short_run = h
        .runtime
        .start(
            &short_job.key,
            h.plugin.clone(),
            b"continuous-context".to_vec(),
        )
        .await
        .unwrap();

    let (long_done, short_done) = tokio::time::timeout(WAIT * 10, async {
        tokio::join!(long_run.wait(), short_run.wait())
    })
    .await
    .unwrap();
    let long_done = long_done.unwrap();
    let short_done = short_done.unwrap();
    assert_eq!(long_done.state, JobState::Completed);
    assert_eq!(long_done.published_files, 2);
    assert_eq!(long_done.published_bytes, 2 * (2 * PREFIX_BYTES + TAIL));
    assert_eq!(short_done.state, JobState::Completed);
    assert_eq!(short_done.published_files, 1);
    assert_eq!(short_done.published_bytes, SIZE);

    let mut files: Vec<_> = events(&h)
        .into_iter()
        .filter_map(|line| line.strip_prefix("priority-read ").map(str::to_owned))
        .collect();
    files.sort();
    let size = 2 * PREFIX_BYTES + TAIL;
    assert_eq!(
        files,
        [
            format!("continuous-long-0 0 {size}"),
            format!("continuous-long-1 0 {size}")
        ]
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_concurrent_job_plugin_serializes_three_jobs_with_zero_cache_thrashing() {
    let h = Harness::database_config(
        "single-job-lru",
        Config {
            lease_ms: 10_000,
            call_timeout: WAIT,
            provider_capacity: weft_ingest::ProviderCapacity::new(12, 4).unwrap(),
            max_staging_bytes: 8 * PREFIX_BYTES,
        },
        None,
    )
    .await;
    assert_eq!(h.plugin.manifest().max_concurrent_jobs, Some(1));
    assert!(h.plugin.cache_stats().is_none());

    let mut runs = Vec::new();
    for idx in 0..3 {
        let mut req = h.request(&format!("lru-root-{idx}")).await;
        req.max_file_bytes = 2 * PREFIX_BYTES;
        h.runtime.submit(req.clone()).await.unwrap();
        let run = h
            .runtime
            .start(&req.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap();
        runs.push((req, run));
    }

    let results = tokio::time::timeout(
        WAIT * 10,
        futures::future::join_all(runs.iter().map(|(_, run)| run.wait())),
    )
    .await
    .unwrap();
    for done in results {
        let done = done.unwrap();
        assert_eq!(done.state, JobState::Completed);
        assert_eq!(done.published_files, 4);
        assert_eq!(done.published_bytes, 4 * (PREFIX_BYTES + TAIL));
    }

    // Verify strict serial execution across all 3 jobs: request_ids form at most 3
    // contiguous runs (zero interleaving between jobs).
    let job_sequence: Vec<String> = events(&h)
        .into_iter()
        .filter_map(|line| {
            line.strip_prefix("job-read ")
                .and_then(|rest| rest.split_whitespace().next())
                .map(str::to_owned)
        })
        .collect();
    assert_eq!(job_sequence.len(), 12, "3 jobs x 4 files x 1 Read per file");
    let mut contiguous_runs = 0;
    let mut prev: Option<&str> = None;
    for req_id in &job_sequence {
        if prev != Some(req_id.as_str()) {
            contiguous_runs += 1;
            prev = Some(req_id.as_str());
        }
    }
    assert_eq!(
        contiguous_runs, 3,
        "max_concurrent_jobs=1 must serialize all 3 jobs without interleaving: {job_sequence:?}"
    );

    // Verify zero cache thrashing via host-observed CacheStats.
    let stats = h
        .plugin
        .cache_stats()
        .expect("plugin reported runtime cache stats");
    assert_eq!(stats.instance_id, h.plugin.manifest().instance_id);
    assert_eq!(stats.cache_misses, 12);
    assert_eq!(stats.cache_hits, 0);
    assert_eq!(stats.cold_rebuilds, 0);
    assert_eq!(stats.cache_evictions, 8);
    assert_eq!(stats.cache_entries, 4);

    h.close(false).await;
}
