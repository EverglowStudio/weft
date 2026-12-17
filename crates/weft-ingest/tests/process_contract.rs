#![cfg(unix)]
#[path = "process_contract/capacity.rs"]
mod capacity;
#[path = "process_contract/catalog.rs"]
mod catalog;
#[path = "process_contract/checkpoint_crash.rs"]
mod checkpoint_crash;
#[path = "process_contract/context_preparation.rs"]
mod context_preparation;
#[path = "support/events.rs"]
mod events;
#[path = "process_contract/file_io.rs"]
mod file_io;
#[path = "process_contract/incremental.rs"]
mod incremental;
#[path = "process_contract/progress.rs"]
mod progress;
#[path = "process_contract/reclamation.rs"]
mod reclamation;
#[path = "process_contract/redescribe.rs"]
mod redescribe;
mod support;

use events::until_event;

use std::{sync::atomic::AtomicUsize, time::Duration};
use support::*;
use weft_ingest::jobs::FailureKind;
use weft_ingest::{Config, IngestRuntime, JobState};
use weft_plugin_sdk::{CancellationToken, Server};
use weft_storage::items::LocalFileStatus;

async fn install_completion(h: &mut Harness, callback: weft_ingest::CompletionObserver) {
    h.runtime.close().await.unwrap();
    h.runtime = IngestRuntime::open_with_completion(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE * 4,
        },
        callback,
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_completion_notification_does_not_undo_or_retry_completed_job() {
    use std::sync::{Arc, atomic::Ordering};
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    install_completion(
        &mut h,
        Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(weft_core::ConnectError::unavailable("notification fixture")) })
        }),
    )
    .await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let progress = run.progress();
    let failure = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let final_progress = progress.latest();
    assert_eq!(final_progress.durable_state, Some(JobState::Completed));
    assert!(matches!(
        final_progress.outcome,
        weft_ingest::ProgressOutcome::Failed(weft_ingest::Error::Completion(_))
    ));
    assert!(matches!(failure, weft_ingest::Error::Completion(_)));
    assert_eq!(
        h.runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        JobState::Completed
    );
    for _ in 0..2 {
        assert_eq!(
            format!("{:?}", h.runtime.close().await.unwrap_err()),
            format!("{failure:?}")
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .filter(|line| *line == "read")
            .count(),
        1
    );
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_completion_observers_still_join_notification_after_commit() {
    use std::sync::{Arc, atomic::Ordering};
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let store = h.store.clone();
    let key = request.key.clone();
    let callback: weft_ingest::CompletionObserver = {
        let (entered, release, calls) = (entered.clone(), release.clone(), calls.clone());
        Arc::new(move || {
            let (entered, release, calls, store, key) = (
                entered.clone(),
                release.clone(),
                calls.clone(),
                store.clone(),
                key.clone(),
            );
            Box::pin(async move {
                assert_eq!(
                    weft_ingest::jobs::JobStore::new(&store)
                        .query(&key)
                        .await
                        .unwrap()
                        .into_full()
                        .unwrap()
                        .state,
                    JobState::Completed
                );
                calls.fetch_add(1, Ordering::SeqCst);
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(())
            })
        })
    };
    install_completion(&mut h, callback).await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let observation_run = run.observation_run_id();
    let progress = run.progress();
    drop(run);
    tokio::time::timeout(WAIT, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_eq!(progress.latest().durable_state, Some(JobState::Completed));
    assert!(matches!(
        progress.latest().outcome,
        weft_ingest::ProgressOutcome::Draining
    ));
    let active = weft_core::diagnostics::file_io::snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == observation_run)
        .unwrap();
    assert!(active.outcome.is_none() && !active.drained);
    assert!(
        active
            .active
            .iter()
            .any(|phase| phase.phase == weft_core::diagnostics::file_io::Phase::CompletionDrain)
    );
    let mut close = Box::pin(h.runtime.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    release.add_permits(1);
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        progress.latest().outcome,
        weft_ingest::ProgressOutcome::Succeeded
    ));
    let complete = weft_core::diagnostics::file_io::snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == observation_run)
        .unwrap();
    assert!(complete.drained && complete.active.is_empty());
    assert_eq!(
        complete.outcome,
        Some(weft_core::diagnostics::Outcome::Succeeded)
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_publication_and_notification_errors_survive_repeated_close() {
    use std::sync::{Arc, atomic::Ordering};
    let mut h = Harness::open("partial-failure", WAIT, SIZE * 4).await;
    let failure_gate = tokio::net::UnixListener::bind(h.marker.with_extension("failure")).unwrap();
    let last_gate = tokio::net::UnixListener::bind(h.marker.with_extension("last")).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    install_completion(
        &mut h,
        Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(weft_core::ConnectError::unavailable("notification fixture")) })
        }),
    )
    .await;
    let request = h.request("root").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let progress = run.progress();
    let mut updates = run.progress();
    tokio::time::timeout(WAIT, async {
        use tokio::io::AsyncWriteExt;
        let (mut socket, _) = failure_gate.accept().await.unwrap();
        while h
            .runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .published_files
            == 0
        {
            updates.message().await.unwrap();
        }
        let jobs = h.runtime.jobs();
        let published = jobs.pending_projections(&request.key, "", 8).await.unwrap();
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].source.id, "a");
        jobs.mark_projected(&request.key, &published[0].key)
            .await
            .unwrap();
        socket.write_u8(1).await.unwrap();
        let (mut last, _) = last_gate.accept().await.unwrap();
        while jobs
            .first_target_failure(&request.key)
            .await
            .unwrap()
            .is_none()
        {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            jobs.query(&request.key).await.unwrap().state(),
            JobState::Running
        );
        last.write_u8(1).await.unwrap();
    })
    .await
    .unwrap();
    let failure = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let final_progress = progress.latest();
    assert_eq!(final_progress.durable_state, Some(JobState::Failed));
    assert!(matches!(
        final_progress.outcome,
        weft_ingest::ProgressOutcome::Failed(weft_ingest::Error::Cleanup { .. })
    ));
    assert!(
        matches!(&failure, weft_ingest::Error::Cleanup { cleanup, .. }
        if matches!(cleanup.as_ref(), weft_ingest::Error::Completion(_)))
    );
    let snapshot = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(snapshot.state, JobState::Failed);
    assert_eq!(snapshot.published_files, 2);
    let targets = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    let a = targets
        .iter()
        .find(|target| target.source.id == "a" && target.item_id.is_some())
        .unwrap();
    assert!(a.projected);
    let bad = targets.iter().find(|t| t.source.id == "b").unwrap();
    assert_eq!(
        bad.failure.as_ref().unwrap().kind,
        FailureKind::SourceChanged
    );
    assert!(bad.publication.is_none());
    let pending = h
        .runtime
        .jobs()
        .pending_projections(&request.key, "", 8)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].source.id, "c");
    assert_eq!(
        h.store
            .item_local_file(&request.space, a.item_id.as_ref().unwrap())
            .await
            .unwrap()
            .unwrap()
            .status,
        LocalFileStatus::Ready
    );
    for _ in 0..2 {
        assert_eq!(
            format!("{:?}", h.runtime.close().await.unwrap_err()),
            format!("{failure:?}")
        );
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a failed notification never retries business work"
    );
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_withdraw_notifies_after_provider_and_staging_cleanup() {
    use std::sync::{Arc, Mutex};
    let mut h = Harness::open("stall", WAIT, SIZE * 4).await;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let callback = {
        let observed = observed.clone();
        let marker = h.marker.clone();
        let staging = h.root.path().join("staging");
        Arc::new(move || {
            let (observed, marker, staging) = (observed.clone(), marker.clone(), staging.clone());
            Box::pin(async move {
                let joined = std::fs::read_to_string(marker)
                    .unwrap()
                    .lines()
                    .any(|line| line == "read-closed");
                let scratch = std::fs::read_dir(staging)
                    .unwrap()
                    .filter_map(|entry| {
                        let entry = entry.unwrap();
                        entry
                            .path()
                            .extension()
                            .is_some_and(|extension| extension == "part")
                            .then_some(entry)
                    })
                    .count();
                observed.lock().unwrap().push((joined, scratch));
                Ok(())
            }) as futures::future::BoxFuture<'static, _>
        })
    };
    install_completion(&mut h, callback).await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    drop(
        h.runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap(),
    );
    until_event(&h.marker, "stalled").await;
    let mut cancel = Box::pin(h.runtime.cancel_and_wait(&request.key));
    assert!(futures::poll!(cancel.as_mut()).is_pending());
    drop(cancel);
    let cancelled = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(&request.key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled.state(), JobState::Cancelled);
    assert_eq!(
        observed.lock().unwrap().len(),
        2,
        "start and withdrawal each notify once"
    );
    assert_eq!(observed.lock().unwrap().last(), Some(&(true, 0)));
    h.close(false).await;
}

/// The very same test artifact is a real SDK/UDS provider subprocess. It never
/// sees Store, CAS or Item publication; only the parent performs ingestion.
#[test]
#[ignore = "launched only by the process contract harness"]
fn plugin_child() {
    if let Some(path) = std::env::var_os("INGEST_FIXTURE_PID") {
        std::fs::write(path, std::process::id().to_string()).unwrap();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_bytes_reach_cas_item_and_ready_in_non_trove_namespace() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    let submitted = h
        .runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        h.runtime
            .submit(request.clone())
            .await
            .unwrap()
            .into_full()
            .unwrap(),
        submitted
    );
    let completed = tokio::time::timeout(
        WAIT,
        h.runtime
            .start(&request.key, h.plugin.clone(), b"private-context".to_vec())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(
        (completed.published_files, completed.published_bytes),
        (1, SIZE)
    );
    let target = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let id = target.item_id.as_ref().unwrap();
    assert_eq!(uuid::Uuid::parse_str(id).unwrap().to_string(), *id);
    let file = target.intent.unwrap().file.unwrap();
    let path = h.files.ready_path(&file.hash).await.unwrap();
    assert_eq!(std::fs::read(path).unwrap(), bytes(0, SIZE as usize));
    let fact = h
        .store
        .item_local_file(&request.space, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fact.status, LocalFileStatus::Ready);
    assert_eq!(fact.verified_bytes, SIZE);
    assert!(!fact.selected && fact.source_pairing_id.is_none());
    assert_eq!(
        h.runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait()
            .await
            .unwrap(),
        completed
    );
    assert_eq!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .filter(|line| *line == "read")
            .count(),
        1
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_pages_deduplicate_targets_and_preserve_multiple_parents() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("root").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let completed = tokio::time::timeout(
        WAIT,
        h.runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(
        (
            completed.targets,
            completed.published_files,
            completed.published_bytes
        ),
        (4, 2, SIZE * 2)
    );
    let targets = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap();
    assert!(
        targets
            .iter()
            .filter(|target| target.source.directory)
            .all(|target| target.enumerated && target.cursor.is_empty())
    );
    let mut references = std::collections::HashSet::new();
    let mut hashes = std::collections::HashSet::new();
    for target in targets.iter().filter(|target| !target.source.directory) {
        let item = target.item_id.as_deref().unwrap();
        let fact = h
            .store
            .item_local_file(&request.space, item)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (fact.status, fact.verified_bytes),
            (LocalFileStatus::Ready, SIZE)
        );
        references.insert(item);
        hashes.insert(fact.hash);
    }
    assert_eq!(references.len(), 2);
    assert_eq!(hashes.len(), 1);
    let hash = hashes.into_iter().next().unwrap();
    for area in ["objects", "manifests"] {
        let mut path = h.root.path().join("cas").join(area);
        for part in [&hash[..2], &hash[2..4], hash.as_str()] {
            let files = std::fs::read_dir(&path)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<Vec<_>>();
            assert_eq!(files, [std::ffi::OsStr::new(part)]);
            path.push(part);
        }
        assert!(path.is_file());
    }
    println!(
        "CAS_IDENTICAL managed_references={} objects=1 manifests=1",
        references.len()
    );
    let file = targets
        .iter()
        .find(|target| target.source.id == "a")
        .unwrap();
    let parents = h
        .store
        .item_parents(&request.space, file.item_id.as_deref().unwrap(), "", 128)
        .await
        .unwrap();
    assert_eq!(parents.entries.len(), 2);
    assert!(
        parents
            .entries
            .iter()
            .all(|entry| entry.edge.as_ref().unwrap().name == "a")
    );
    assert_eq!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .filter(|line| *line == "page")
            .count(),
        3
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_wait_joins_provider_and_writer_after_observer_is_dropped() {
    let h = Harness::open("stall", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let observation_run = run.observation_run_id();
    drop(run);
    until_event(&h.marker, "stalled").await;
    let active = weft_core::diagnostics::file_io::snapshot()
        .active
        .into_iter()
        .find(|value| value.run_id == observation_run)
        .unwrap();
    assert!(active.outcome.is_none() && !active.drained);
    assert!(
        active
            .active
            .iter()
            .any(|phase| phase.phase == weft_core::diagnostics::file_io::Phase::Download)
    );
    let state = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(&request.key))
        .await
        .unwrap()
        .unwrap();
    let state = state.into_full().unwrap();
    let stopped = weft_core::diagnostics::file_io::snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == observation_run)
        .unwrap();
    assert!(stopped.drained && stopped.active.is_empty());
    assert_eq!(
        stopped.outcome,
        Some(weft_core::diagnostics::Outcome::Interrupted)
    );
    assert_eq!(
        stopped.phases[weft_core::diagnostics::file_io::Phase::DiskDrain as usize].started,
        1
    );
    assert_eq!(
        stopped.phases[weft_core::diagnostics::file_io::Phase::RpcDrain as usize].started,
        1
    );
    assert_eq!(state.state, JobState::Cancelled);
    assert_eq!(state.published_files, 0);
    assert!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .any(|line| line == "read-closed")
    );
    assert!(
        h.runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .is_err()
    );
    assert!(
        h.store
            .item_children(&request.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandoned_cancel_and_close_observers_retain_sql_and_cleanup_joins() {
    let h = Harness::open("stall", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    drop(
        h.runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap(),
    );
    until_event(&h.marker, "stalled").await;
    // Hold the actual SQLite writer connection so neither withdrawal nor the
    // worker's final pause can finish before their observers are dropped.
    let held = h.runtime.jobs().begin().await.unwrap();
    let mut cancel = Box::pin(h.runtime.cancel_and_wait(&request.key));
    assert!(futures::poll!(cancel.as_mut()).is_pending());
    drop(cancel);
    let mut close = Box::pin(h.runtime.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    held.rollback().await.unwrap();
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    let state = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (state.state, state.published_files),
        (JobState::Cancelled, 0)
    );
    assert!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .any(|line| line == "read-closed")
    );
    assert_staging_drained(&h);
    h.close(false).await;
}

fn assert_staging_drained(h: &Harness) {
    let staging = h.root.path().join("staging");
    let mut names: Vec<_> = std::fs::read_dir(&staging)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["owner-id", "writer.lock"]);
    let owner = uuid::Uuid::from_slice(&std::fs::read(staging.join("owner-id")).unwrap()).unwrap();
    assert!(!owner.is_nil());
}

async fn failed_download_withdrawal_reclaims_budget(reject_first_cleanup: bool) {
    let h = Harness::open("late-error", WAIT, SIZE).await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let failed = tokio::time::timeout(
        WAIT,
        h.runtime
            .start(&request.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    let before = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (before.state, before.published_files),
        (JobState::Failed, 0)
    );
    assert!(before.failure.is_some());
    let target = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let stage = h
        .root
        .path()
        .join("staging")
        .join(target.stage_name.as_ref().unwrap());
    assert!(stage.metadata().unwrap().len() > 0);
    assert!(target.intent.is_none() && target.item_id.is_none());
    until_event(&h.marker, "read-closed").await;

    if reject_first_cleanup {
        // The failed writer is joined. Replace only its test-owned scratch with
        // a directory to make real filesystem cleanup fail deterministically.
        std::fs::remove_file(&stage).unwrap();
        std::fs::create_dir(&stage).unwrap();
    }
    let cancelled = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(&request.key))
        .await
        .unwrap()
        .unwrap_err();
    if reject_first_cleanup {
        let weft_ingest::Error::Cleanup { cause, cleanup } = &cancelled else {
            panic!("withdrawal must retain the business and cleanup errors");
        };
        assert_eq!(format!("{cause:?}"), format!("{failed:?}"));
        assert!(matches!(
            cleanup.as_ref(),
            weft_ingest::Error::Invalid("staging entry is not a regular file")
        ));
        assert!(stage.is_dir());
        std::fs::remove_dir(&stage).unwrap();
    } else {
        assert_eq!(format!("{cancelled:?}"), format!("{failed:?}"));
        assert!(!stage.exists());
    }

    // A finished failed cancellation is not an immutable cached answer: a new
    // call retries cleanup, while its already-observed errors remain errors.
    let retried = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(&request.key))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(format!("{retried:?}"), format!("{cancelled:?}"));
    let withdrawn = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (withdrawn.state, withdrawn.published_files),
        (JobState::Cancelled, 0)
    );
    assert_eq!(withdrawn.failure, before.failure);
    assert!(
        h.store
            .item_children(&request.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_staging_drained(&h);

    // One file exhausts the configured reservation budget. Another real read
    // can complete only if withdrawal released that reservation in this runtime.
    let _ = tokio::time::timeout(WAIT, h.host.remove("ingest-fixture"))
        .await
        .unwrap();
    let plugin = register(&h.host, "normal", &h.marker).await;
    let next = h.request("a").await;
    h.runtime
        .submit(next.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let completed = tokio::time::timeout(
        WAIT,
        h.runtime
            .start(&next.key, plugin, Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            completed.state,
            completed.published_files,
            completed.published_bytes
        ),
        (JobState::Completed, 1, SIZE)
    );
    let target = h
        .runtime
        .jobs()
        .targets(&next.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let fact = h
        .store
        .item_local_file(&next.space, target.item_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.status, fact.verified_bytes),
        (LocalFileStatus::Ready, SIZE)
    );
    let closed = tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(format!("{closed:?}"), format!("{failed:?}"));
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_provider_withdrawal_reclaims_staging_and_preserves_failure() {
    failed_download_withdrawal_reclaims_budget(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_withdrawal_cleanup_can_retry_without_discarding_errors() {
    failed_download_withdrawal_reclaims_budget(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_submit_observer_keeps_close_waiting_for_occupied_connection() {
    let h = Harness::open("normal", WAIT, SIZE).await;
    let request = h.request("a").await;
    // Store has one SQLite connection. Keep it checked out in an actual writer
    // transaction until submit and close have both been observed as pending.
    let held = h.runtime.jobs().begin().await.unwrap();
    let mut submit = Box::pin(h.runtime.submit(request.clone()));
    assert!(futures::poll!(submit.as_mut()).is_pending());
    drop(submit);
    let mut close = Box::pin(h.runtime.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    assert!(matches!(
        h.runtime.submit(request.clone()).await,
        Err(weft_ingest::Error::Closed)
    ));
    held.rollback().await.unwrap();
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    let stored = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(stored.request, request);
    assert_eq!(
        (stored.state, stored.attempt, stored.published_files),
        (JobState::Pending, 0, 0)
    );
    assert!(
        !h.marker.exists(),
        "submission must not schedule provider work"
    );
    h.close(false).await;
}

#[tokio::test]
async fn close_joins_each_admitted_command_when_a_batch_contains_a_conflict() {
    use weft_ingest::jobs::JobError;
    let h = Harness::open("normal", WAIT, SIZE).await;
    let first = h.request("a").await;
    let second = h.request("b").await;
    let mut conflict = first.clone();
    conflict.key.command_id = uuid::Uuid::now_v7().to_string();
    conflict.plugin_id = "conflicting-provider".into();
    let held = h.runtime.jobs().begin().await.unwrap();
    let mut a = Box::pin(h.runtime.submit(first.clone()));
    let mut bad = Box::pin(h.runtime.submit(conflict.clone()));
    let mut b = Box::pin(h.runtime.submit(second.clone()));
    assert!(futures::poll!(a.as_mut()).is_pending());
    assert!(futures::poll!(bad.as_mut()).is_pending());
    assert!(futures::poll!(b.as_mut()).is_pending());
    drop((a, bad));
    let mut close = Box::pin(h.runtime.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    held.rollback().await.unwrap();
    assert_eq!(b.await.unwrap().key(), &second.key);
    assert!(matches!(
        close.await,
        Err(weft_ingest::Error::Job(JobError::Conflict))
    ));
    let jobs = h.runtime.jobs();
    assert_eq!(jobs.query(&first.key).await.unwrap().key(), &first.key);
    assert!(matches!(
        jobs.query(&conflict.key).await,
        Err(JobError::NotFound)
    ));
    assert!(!h.marker.exists());
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_submit_failure_survives_external_writer_lock_and_repeated_close() {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Table},
    };

    let h = Harness::open("normal", WAIT, SIZE).await;
    let request = h.request("a").await;
    let original = h
        .runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let pending = h.request("a").await;
    let blocker = fixture_store::open(&format!(
        "sqlite:{}",
        h.root.path().join("jobs.db").display()
    ))
    .await
    .unwrap();
    let blocker_jobs = weft_ingest::jobs::JobStore::new(&blocker);
    let held = blocker_jobs.begin().await.unwrap();
    // Remove only this temporary database's quota table behind an independent
    // writer lock. The admitted submit cannot discover the real SQL error
    // until that lock commits; previously committed jobs remain queryable.
    held.execute(Table::drop().table(Alias::new("weft_ingest_quota")))
        .await
        .unwrap();
    let mut submit = Box::pin(h.runtime.submit(pending.clone()));
    assert!(futures::poll!(submit.as_mut()).is_pending());
    drop(submit);
    let mut close = Box::pin(h.runtime.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    held.commit().await.unwrap();
    for _ in 0..2 {
        assert!(matches!(
            tokio::time::timeout(WAIT, h.runtime.close()).await.unwrap(),
            Err(weft_ingest::Error::Job(
                weft_ingest::jobs::JobError::Database(_)
            ))
        ));
    }
    assert_eq!(
        h.runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap(),
        original
    );
    assert!(matches!(
        h.runtime.jobs().query(&pending.key).await,
        Err(weft_ingest::jobs::JobError::NotFound)
    ));
    assert!(
        !h.marker.exists(),
        "failed submit must not schedule provider work"
    );
    drop(blocker_jobs);
    blocker.close().await.unwrap();
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_pauses_then_reopen_requires_explicit_context_and_attempt() {
    let h = Harness::open("stall", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    drop(
        h.runtime
            .start(&request.key, h.plugin.clone(), b"first-route".to_vec())
            .await
            .unwrap(),
    );
    until_event(&h.marker, "stalled").await;
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        h.runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        JobState::Paused
    );
    h.host.remove("ingest-fixture").await.unwrap();
    let plugin = register(&h.host, "normal", &h.marker).await;
    let resumed = IngestRuntime::open(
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
    assert_eq!(
        resumed
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .attempt,
        1
    );
    let completed = tokio::time::timeout(
        WAIT,
        resumed
            .start(&request.key, plugin, b"explicit-new-route".to_vec())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.attempt, 2);
    assert_eq!(
        (completed.state, completed.published_files),
        (JobState::Completed, 1)
    );
    resumed.close().await.unwrap();
    drop(resumed);
    h.close(false).await;
}

async fn fails_without_publication(
    mode: &str,
    timeout: Duration,
    budget: u64,
    expected: FailureKind,
) {
    let h = Harness::open(mode, timeout, budget).await;
    let request = h.request("a").await;
    h.runtime
        .submit(request.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let result = tokio::time::timeout(
        WAIT,
        h.runtime
            .start(
                &request.key,
                h.plugin.clone(),
                b"secret-context-must-not-persist".to_vec(),
            )
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert!(result.is_err());
    let failed = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (failed.state, failed.published_files),
        (JobState::Failed, 0)
    );
    let failure = failed.failure.unwrap();
    if mode == "crash" {
        // A broken transport or its Cancel cleanup can reach the caller before
        // the supervisor reports the exit. Verify the actual reaped status as
        // well as the durable failure, independently of that ordering.
        assert!(matches!(
            failure.kind,
            FailureKind::Provider | FailureKind::Route
        ));
        assert!(matches!(
            tokio::time::timeout(WAIT, h.plugin.wait_exit()).await.unwrap(),
            Err(weft_plugin_host::Error::Crashed(status)) if status.code() == Some(73)
        ));
    } else {
        assert_eq!(failure.kind, expected);
    }
    if mode == "stall" {
        use weft_ingest::Error;
        use weft_plugin_host::Error as Host;
        let error = result.unwrap_err();
        assert!(error.is_provider_failure(), "{error:?}");
        // The worker timeout is reported by both message() and the same
        // stream's drain. Neither strict observer loses a failure branch.
        for error in [error, h.runtime.close().await.unwrap_err()] {
            assert!(matches!(error, Error::Cleanup { cause, cleanup }
                if matches!(cause.as_ref(), Error::Provider(Host::Timeout))
                && matches!(cleanup.as_ref(), Error::Provider(Host::Timeout))
                && std::sync::Arc::ptr_eq(&cause, &cleanup)));
        }
        h.runtime.close_for_shutdown().await.unwrap();
    }
    assert!(!failure.detail.contains("secret-context"));
    assert!(
        h.store
            .item_children(&request.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_version_never_mixes_bytes_or_publishes() {
    fails_without_publication("changed", WAIT, SIZE * 4, FailureKind::SourceChanged).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn truncated_stream_requires_completion_and_clean_connect_eos() {
    // SDK data-loss errors are delivered as RPC errors; no quarantine claim is
    // made for this `weft-plugin-host` P2 branch. Ingest still cannot prepare or publish them.
    fails_without_publication("truncated", WAIT, SIZE * 4, FailureKind::Provider).await;
    fails_without_publication("late-error", WAIT, SIZE * 4, FailureKind::Provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeout_and_process_crash_fail_queryably_without_ready() {
    fails_without_publication(
        "stall",
        Duration::from_millis(150),
        SIZE * 4,
        FailureKind::Provider,
    )
    .await;
    fails_without_publication("crash", WAIT, SIZE * 4, FailureKind::Provider).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authentication_and_staging_capacity_are_queryable_without_context() {
    fails_without_publication("auth", WAIT, SIZE * 4, FailureKind::Authentication).await;
    fails_without_publication("normal", WAIT, SIZE - 1, FailureKind::Capacity).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blocked_provider_leaves_global_slots_for_other_providers() {
    blocked_provider_limit(
        "normal",
        weft_ingest::ProviderCapacity::DEFAULT.per_provider() as u32,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_manifest_can_limit_its_plugin_to_one_running_job() {
    blocked_provider_limit("single-job", 1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_processing_publishes_while_all_download_slots_are_occupied() {
    let capacity = weft_ingest::ProviderCapacity::default();
    let h = Harness::open(
        "normal",
        Duration::from_secs(60),
        SIZE * (capacity.global() as u64 + 1),
    )
    .await;
    let mut downloads = Vec::new();
    let mut markers = Vec::new();
    for index in 0..capacity.global() / capacity.per_provider() {
        let id = format!("stall-provider-{index}");
        let marker = h.root.path().join(&id);
        let provider = register(&h.host, &id, &marker).await;
        for _ in 0..capacity.per_provider() {
            let mut request = h.request("a").await;
            request.plugin_id.clone_from(&id);
            h.runtime.submit(request.clone()).await.unwrap();
            h.runtime
                .start(&request.key, provider.clone(), vec![])
                .await
                .unwrap();
            downloads.push(request.key);
        }
        markers.push(marker);
    }
    tokio::time::timeout(WAIT, async {
        while !markers.iter().all(|path| {
            std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .filter(|event| *event == "stalled")
                .count()
                == capacity.per_provider()
        }) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let waiting = h.request("a").await;
    h.runtime.submit(waiting.clone()).await.unwrap();
    h.runtime
        .start(&waiting.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    // A local media worker owns its own provider process and plugin host.
    let worker_host = weft_plugin_host::Host::new();
    let worker = register(
        &worker_host,
        "second-provider",
        &h.root.path().join("derived"),
    )
    .await;
    let mut request = h.request("a").await;
    request.plugin_id.clone_from(&worker.manifest().plugin_id);
    h.runtime.submit(request.clone()).await.unwrap();
    let started = std::time::Instant::now();
    let derived = h
        .runtime
        .start_processing(&request.key, worker)
        .await
        .unwrap();
    let result = tokio::time::timeout(WAIT, derived.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (result.state, result.published_bytes),
        (JobState::Completed, SIZE)
    );
    let hash = blake3::hash(&bytes(0, SIZE as usize)).to_string();
    assert_eq!(
        std::fs::metadata(h.files.ready_path(&hash).await.unwrap())
            .unwrap()
            .len(),
        SIZE
    );
    for key in &downloads {
        assert_eq!(
            h.runtime.jobs().query(key).await.unwrap().state(),
            JobState::Running
        );
    }
    let queued = h
        .runtime
        .jobs()
        .query(&waiting.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((queued.state, queued.attempt), (JobState::Pending, 0));
    println!(
        "PROCESSING_ADMISSION active_downloads={} waiting_downloads=1 published_bytes={SIZE} elapsed_ms={:.3}",
        downloads.len(),
        started.elapsed().as_secs_f64() * 1000.0
    );
    h.runtime.cancel_and_wait(&waiting.key).await.unwrap();
    for key in &downloads {
        h.runtime.cancel_and_wait(key).await.unwrap();
    }
    worker_host.close().await.unwrap();
    h.close(false).await;
}

async fn blocked_provider_limit(mode: &str, expected: u32) {
    use std::sync::Arc;
    use tokio::sync::Semaphore;
    use weft_ingest::ContextPreparation;
    let h = Harness::open(mode, WAIT, SIZE * 10).await;
    let healthy = register(&h.host, "second-provider", &h.root.path().join("healthy")).await;
    let entered = Arc::new(Semaphore::new(0));
    let prepare: ContextPreparation = {
        let entered = entered.clone();
        Arc::new(move |_, stop| {
            let entered = entered.clone();
            Box::pin(async move {
                entered.add_permits(1);
                stop.cancelled().await;
                Err(weft_core::ConnectError::canceled("stopped"))
            })
        })
    };
    let mut keys = Vec::new();
    for _ in 0..weft_ingest::ProviderCapacity::DEFAULT.global() {
        let request = h.request("a").await;
        h.runtime.submit(request.clone()).await.unwrap();
        h.runtime
            .start_with_context(&request.key, h.plugin.clone(), prepare.clone())
            .await
            .unwrap();
        keys.push(request.key);
    }
    tokio::time::timeout(WAIT, entered.acquire_many(expected))
        .await
        .unwrap()
        .unwrap()
        .forget();
    let mut b = h.request("a").await;
    b.plugin_id.clone_from(&healthy.manifest().plugin_id);
    h.runtime.submit(b.clone()).await.unwrap();
    let started = std::time::Instant::now();
    let run = h.runtime.start(&b.key, healthy, Vec::new()).await.unwrap();
    let mut progress = run.progress();
    let admitted = tokio::time::timeout(Duration::from_secs(1), async {
        while let Some(sample) = progress.message().await {
            if sample.attempt.is_some() {
                return true;
            }
        }
        false
    })
    .await;
    let admission_ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut running = 0;
    for key in &keys {
        running +=
            usize::from(h.runtime.jobs().query(key).await.unwrap().state() == JobState::Running);
    }
    eprintln!("PROVIDER_ADMISSION healthy_ms={admission_ms:.3} blocked_running={running}");
    // Withdraw queued attempts first so released permits cannot start another one.
    for key in keys.iter().rev() {
        let before = h
            .runtime
            .jobs()
            .query(key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .attempt;
        let cancelled = h
            .runtime
            .cancel_and_wait(key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!(
            (cancelled.state, cancelled.attempt),
            (JobState::Cancelled, before)
        );
    }
    run.wait().await.unwrap();
    h.close(false).await;
    assert_eq!(admitted.ok(), Some(true));
    assert_eq!(running, expected as usize);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_bounds_active_and_waiting_jobs_and_close_drains_abandoned_handles() {
    let h = Harness::open("stall", WAIT, SIZE * 10).await;
    let mut running = Vec::new();
    for _ in 0..weft_ingest::ProviderCapacity::DEFAULT.per_provider() {
        let request = h.request("a").await;
        h.runtime
            .submit(request.clone())
            .await
            .unwrap()
            .into_full()
            .unwrap();
        drop(
            h.runtime
                .start(&request.key, h.plugin.clone(), Vec::new())
                .await
                .unwrap(),
        );
        running.push(request.key);
    }
    for key in &running {
        let mut progress = h.runtime.watch_progress(key).unwrap();
        tokio::time::timeout(WAIT, async {
            while progress.message().await.unwrap().attempt.is_none() {}
        })
        .await
        .unwrap();
    }
    let mut queued = Vec::new();
    for _ in 0..weft_plugin_sdk::MAX_QUEUED {
        let request = h.request("a").await;
        h.runtime
            .submit(request.clone())
            .await
            .unwrap()
            .into_full()
            .unwrap();
        drop(
            h.runtime
                .start(&request.key, h.plugin.clone(), Vec::new())
                .await
                .unwrap(),
        );
        queued.push(request.key);
    }
    let extra = h.request("a").await;
    h.runtime
        .submit(extra.clone())
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert!(matches!(
        h.runtime
            .start(&extra.key, h.plugin.clone(), Vec::new())
            .await,
        Err(weft_ingest::Error::Capacity)
    ));
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    for key in running {
        let state = h
            .runtime
            .jobs()
            .query(&key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!((state.state, state.published_files), (JobState::Paused, 0));
    }
    for key in queued {
        let state = h
            .runtime
            .jobs()
            .query(&key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        assert_eq!((state.state, state.attempt), (JobState::Pending, 0));
    }
    h.close(false).await;
}

#[test]
#[ignore = "abrupt-stop subprocess, launched only by its recovery contract"]
fn ingest_worker_child() {
    let root = std::path::PathBuf::from(std::env::var_os("INGEST_WORKER_ROOT").unwrap());
    let single_file = std::env::var("INGEST_SINGLE_FILE_BYTES")
        .ok()
        .map(|bytes| bytes.parse::<u64>().unwrap());
    let database_url = std::env::var("INGEST_WORKER_DATABASE_URL")
        .unwrap_or_else(|_| format!("sqlite:{}", root.join("state.db").display()));
    let identity = std::env::var("INGEST_WORKER_COMMAND_ID").ok();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let store = std::sync::Arc::new(fixture_store::open(&database_url).await.unwrap());
            let files = std::sync::Arc::new(weft_core::managed_files::ManagedFiles::new(
                weft_core::files::FileStore::open(root.join("cas")).unwrap(),
            ));
            let host = weft_plugin_host::Host::new();
            let plugin = match std::env::var_os("INGEST_CATALOG_SOCKET") {
                Some(socket) => host
                    .register(weft_plugin_host::Registration {
                        plugin_id: "fixture".into(),
                        artifact: "fixture-v1".into(),
                        endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(socket.into()),
                        startup_timeout: WAIT,
                        shutdown_timeout: WAIT,
                    })
                    .await
                    .unwrap(),
                None => register(&host, "crash-frontier", &root.join("events")).await,
            };
            let runtime = IngestRuntime::open(
                store.clone(),
                files,
                root.join("staging"),
                Config {
                    lease_ms: 1_000,
                    call_timeout: WAIT,
                    provider_capacity: Default::default(),
                    max_staging_bytes: single_file.unwrap_or(SIZE * 4),
                },
            )
            .await
            .unwrap();
            let request = weft_ingest::SubmitJob {
                key: weft_ingest::JobKey {
                    namespace: "abrupt-stop".into(),
                    command_id: identity.clone().unwrap_or_else(|| "one".into()),
                },
                publication_scope: identity.unwrap_or_else(|| "test-scope".into()),
                incremental: std::env::var_os("INGEST_WORKER_BACKFILL").map(|_| {
                    weft_ingest::IncrementalDiscovery::Backfill {
                        after: 1_u64.to_le_bytes().to_vec(),
                        through: 5_u64.to_le_bytes().to_vec(),
                    }
                }),
                expected_root: None,
                target_node: store.identity().await.unwrap(),
                plugin_id: plugin.manifest().plugin_id.clone(),
                artifact: plugin.manifest().artifact.clone(),
                space: weft_storage::items::ItemSpaceKey {
                    app_id: "aster".into(),
                    workspace_id: "abrupt-stop".into(),
                },
                parent_item_id: None,
                source: if single_file.is_some() {
                    "file-0"
                } else {
                    "root"
                }
                .into(),
                name: "root".into(),
                max_file_bytes: single_file.unwrap_or(SIZE * 2),
            };
            runtime
                .submit(request.clone())
                .await
                .unwrap()
                .into_full()
                .unwrap();
            runtime
                .start(&request.key, plugin, Vec::new())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            panic!("parent must terminate the stalled worker process");
        });
}

struct OrphanProvider(std::path::PathBuf);
impl Drop for OrphanProvider {
    fn drop(&mut self) {
        // The abruptly killed worker cannot supervise its child. This fixture
        // owns the exact PID recorded by that child, not a name/process search.
        if let Ok(pid) = std::fs::read_to_string(&self.0)
            && let Ok(pid) = pid.parse::<u32>()
        {
            let _ = std::process::Command::new("/bin/kill")
                .arg("-KILL")
                .arg(pid.to_string())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_ingest_process_reopens_durable_frontier_and_resumes_explicitly() {
    let root = tempfile::tempdir().unwrap();
    let orphan = OrphanProvider(root.path().join("events.pid"));
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ingest_worker_child", "--ignored", "--nocapture"])
        .env("INGEST_WORKER_ROOT", root.path())
        .stdout(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    until_event(&root.path().join("events"), "stalled").await;
    // Kill only after the real blocking writer has created partial CAS bytes.
    // Neither the writer nor StagedFile destructors can clean these names on SIGKILL.
    tokio::time::timeout(WAIT, async {
        loop {
            let started = std::fs::read_dir(root.path().join("cas/staging"))
                .unwrap()
                .any(|entry| {
                    let entry = entry.unwrap();
                    entry.file_name().to_string_lossy().ends_with("-data.tmp")
                        && entry.metadata().is_ok_and(|metadata| metadata.len() > 0)
                });
            if started {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    child.kill().await.unwrap();
    assert!(!child.wait().await.unwrap().success());
    assert_eq!(
        std::fs::read_dir(root.path().join("cas/staging"))
            .unwrap()
            .count(),
        2
    );
    // The parent fixture reaps the supervised worker; the OS reaps its orphan
    // provider after this exact recorded PID is terminated.
    drop(orphan);
    let store = std::sync::Arc::new(
        fixture_store::open(&format!(
            "sqlite:{}",
            root.path().join("state.db").display()
        ))
        .await
        .unwrap(),
    );
    let jobs = weft_ingest::JobStore::new(&store);
    let key = weft_ingest::JobKey {
        namespace: "abrupt-stop".into(),
        command_id: "one".into(),
    };
    let old = jobs.query(&key).await.unwrap().into_full().unwrap();
    assert_eq!(
        (old.state, old.attempt, old.published_files),
        (JobState::Running, 1, 0)
    );
    assert!(old.root_target.is_some());
    let frontier = jobs.targets(&key, "", 128).await.unwrap();
    let root_target = frontier
        .iter()
        .find(|target| target.source.id == "root")
        .unwrap();
    assert_eq!(root_target.cursor, vec![1]);
    assert!(!root_target.enumerated && root_target.item_id.is_some());
    assert_eq!(frontier.len(), 3);
    let files = std::sync::Arc::new(weft_core::managed_files::ManagedFiles::new(
        weft_core::files::FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let host = weft_plugin_host::Host::new();
    let plugin = register(&host, "normal", &root.path().join("resumed-events")).await;
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE * 4,
        },
    )
    .await
    .unwrap();
    // Runtime open is passive. This driver explicitly retries admission until
    // the dead process's database-clock lease has naturally expired.
    assert_eq!(
        jobs.query(&key).await.unwrap().into_full().unwrap().attempt,
        1
    );
    let complete = tokio::time::timeout(WAIT, async {
        loop {
            let result = runtime
                .start(&key, plugin.clone(), b"fresh-explicit-route".to_vec())
                .await
                .unwrap()
                .wait()
                .await;
            match result {
                Ok(result) => break result,
                Err(weft_ingest::Error::Job(weft_ingest::jobs::JobError::LeaseLost)) => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                Err(error) => panic!("unexpected recovery error: {error}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        (complete.state, complete.attempt, complete.published_files),
        (JobState::Completed, 2, 2)
    );
    assert!(
        std::fs::read_dir(root.path().join("cas/staging"))
            .unwrap()
            .next()
            .is_none()
    );
    let target = jobs
        .targets(&key, "", 128)
        .await
        .unwrap()
        .into_iter()
        .find(|target| target.source.id == "a")
        .unwrap();
    let fact = store
        .item_local_file(&complete.request.space, target.item_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.status, fact.verified_bytes),
        (LocalFileStatus::Ready, SIZE)
    );
    runtime.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    drop(runtime);
    drop(files);
    drop(jobs);
    std::sync::Arc::try_unwrap(store)
        .ok()
        .expect("recovery users drained")
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_joins_completion_and_survives_dropped_observer() {
    use std::sync::{Arc, atomic::Ordering};
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    install_completion(
        &mut h,
        Arc::new({
            let (calls, entered, release) = (calls.clone(), entered.clone(), release.clone());
            move || {
                let (calls, entered, release) = (calls.clone(), entered.clone(), release.clone());
                Box::pin(async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered.add_permits(1);
                        release.acquire().await.unwrap().forget();
                    }
                    Ok(())
                })
            }
        }),
    )
    .await;
    let r = h.request("a").await;
    h.runtime.submit(r.clone()).await.unwrap();
    drop(
        h.runtime
            .start(&r.key, h.plugin.clone(), Vec::new())
            .await
            .unwrap(),
    );
    tokio::time::timeout(WAIT, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let proof = h
        .runtime
        .jobs()
        .targets(&r.key, "", 128)
        .await
        .unwrap()
        .remove(0)
        .publication
        .unwrap();
    let mut compact = Box::pin(h.runtime.compact_completed(&r.key));
    assert!(futures::poll!(compact.as_mut()).is_pending());
    drop(compact);
    assert!(matches!(
        h.runtime.jobs().query(&r.key).await.unwrap(),
        weft_ingest::JobRecord::Full(_)
    ));
    release.add_permits(1);
    let summary = tokio::time::timeout(WAIT, h.runtime.compact_completed(&r.key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(summary.root_item_id, proof.object.item_id);
    assert!(
        h.runtime
            .jobs()
            .targets(&r.key, "", 128)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        h.runtime.submit(r.clone()).await.unwrap(),
        weft_ingest::JobRecord::Compacted(summary)
    );
    assert_eq!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .filter(|line| *line == "read")
            .count(),
        1
    );
    assert_eq!(
        std::fs::read(
            h.files
                .ready_path(&proof.object.file.unwrap().hash)
                .await
                .unwrap()
        )
        .unwrap(),
        bytes(0, SIZE as usize)
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expected_inspection_version_rejects_new_resolve_before_read_or_publication() {
    let h = Harness::open("changed-root", WAIT, SIZE * 4).await;
    let mut r = h.request("a").await;
    r.expected_root = Some(weft_ingest::jobs::SourceTarget {
        id: "a".into(),
        name: "inspection label".into(),
        version: "v1".into(),
        size: Some(SIZE),
        public_metadata: Vec::new(),
        directory: false,
    });
    h.runtime.submit(r.clone()).await.unwrap();
    let failure = h
        .runtime
        .start(&r.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    assert!(matches!(
        failure,
        weft_ingest::Error::Job(weft_ingest::jobs::JobError::SourceChanged)
    ));
    assert!(
        h.runtime
            .jobs()
            .targets(&r.key, "", 128)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        h.store
            .item_children(&r.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let marker = std::fs::read_to_string(&h.marker).unwrap_or_default();
    assert!(!marker.lines().any(|line| line == "read"));
    h.close(true).await;
}

#[tokio::test]
async fn changed_recovery_bytes_block_shutdown_after_failure_is_committed() {
    use weft_ingest::{Error, jobs::SourceTarget};
    use weft_storage::items::ItemFile;

    let h = Harness::open("normal", WAIT, SIZE).await;
    let request = h.request("a").await;
    let jobs = h.runtime.jobs();
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "first", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "a".into(),
                name: "a".into(),
                version: "v1".into(),
                size: Some(4),
                directory: false,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    let name = format!("{}.part", uuid::Uuid::now_v7());
    let path = h.root.path().join("staging").join(&name);
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.start_staging(&claim, &target.key, &name)
        .await
        .unwrap();
    std::fs::write(&path, b"good").unwrap();
    jobs.progress(&claim, &target.key, &name, 4).await.unwrap();
    jobs.prepare(
        &claim,
        &target.key,
        Some(ItemFile {
            hash: blake3::hash(b"good").to_hex().to_string(),
            size: 4,
            media_type: "application/octet-stream".into(),
        }),
    )
    .await
    .unwrap();
    jobs.pause(&claim).await.unwrap();
    // Preserve the recorded length, but invalidate the immutable hash.
    std::fs::write(&path, b"oops").unwrap();
    let handle = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    assert!(matches!(handle.wait().await, Err(Error::SourceChanged)));
    assert_eq!(
        jobs.query(&request.key).await.unwrap().state(),
        JobState::Failed
    );
    assert!(matches!(
        h.runtime.close_for_shutdown().await,
        Err(Error::SourceChanged)
    ));
    assert!(matches!(h.runtime.close().await, Err(Error::SourceChanged)));
    h.close(true).await;
}
