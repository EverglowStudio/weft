#![cfg(unix)]
//! Real tempCAS/SQLite and existing SDK process contracts; no filesystem doubles.

mod support;

use futures::poll;
use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use support::*;
use tokio::sync::Semaphore;
use weft_core::{
    ConnectError, ErrorCode,
    files::{ExactReleaseGuard, FileError, FileResult, FileStore, Manifest},
    managed_files::ManagedFileError,
};
use weft_ingest::{
    CompletionObserver, Config, ContextPreparation, Error, IngestRuntime, JobState, ProgressOutcome,
};
use weft_plugin_sdk::{CancellationToken, Server};
use weft_storage::items::LocalFileStatus;

async fn entered(signal: &Semaphore) {
    tokio::time::timeout(WAIT, signal.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

async fn sentinel(h: &Harness) -> Manifest {
    let input = h.root.path().join("sentinel");
    let write = input.clone();
    tokio::task::spawn_blocking(move || {
        fs::write(write, b"unrelated exact object remains retained").unwrap()
    })
    .await
    .unwrap();
    h.files.import_file(input).await.unwrap()
}

async fn release(h: &Harness, expected: &Manifest) -> FileResult<ExactReleaseGuard> {
    let root = h.root.path().join("cas");
    let expected = expected.clone();
    tokio::task::spawn_blocking(move || FileStore::open(root).unwrap().try_release_exact(&expected))
        .await
        .unwrap()
}

async fn busy(h: &Harness, expected: &Manifest) {
    assert!(matches!(release(h, expected).await, Err(FileError::Busy)));
}

// Deliberately do not yield the current-thread executor: the newly spawned run has not
// been polled. Actual filesystem/lock work still runs on a separate blocking thread.
fn busy_before_run_poll(h: &Harness, expected: &Manifest) {
    let root = h.root.path().join("cas");
    let expected = expected.clone();
    let result =
        std::thread::spawn(move || FileStore::open(root).unwrap().try_release_exact(&expected))
            .join()
            .unwrap();
    assert!(matches!(result, Err(FileError::Busy)));
}

async fn completion(h: &mut Harness, callback: CompletionObserver) {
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
async fn run_use_spans_claim_publication_cleanup_and_detached_completion() {
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let expected = sentinel(&h).await;
    drop(release(&h, &expected).await.unwrap());
    let notified = Arc::new(Semaphore::new(0));
    let finish = Arc::new(Semaphore::new(0));
    completion(&mut h, {
        let (notified, finish) = (notified.clone(), finish.clone());
        Arc::new(move || {
            let (notified, finish) = (notified.clone(), finish.clone());
            Box::pin(async move {
                notified.add_permits(1);
                finish.acquire().await.unwrap().forget();
                Ok(())
            })
        })
    })
    .await;
    let preparing = Arc::new(Semaphore::new(0));
    let prepared = Arc::new(Semaphore::new(0));
    let prepare: ContextPreparation = {
        let (preparing, prepared) = (preparing.clone(), prepared.clone());
        Arc::new(move |_, _| {
            let (preparing, prepared) = (preparing.clone(), prepared.clone());
            Box::pin(async move {
                preparing.add_permits(1);
                prepared.acquire().await.unwrap().forget();
                Ok(Vec::new())
            })
        })
    };
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&preparing).await;
    busy(&h, &expected).await;
    assert!(!h.marker.exists());
    drop(run);
    prepared.add_permits(1);
    entered(&notified).await;
    let record = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(record.state, JobState::Completed);
    assert_eq!((record.published_files, record.published_bytes), (1, SIZE));
    let target = h
        .runtime
        .jobs()
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .remove(0);
    let fact = h
        .store
        .item_local_file(&request.space, target.item_id.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.status, fact.verified_bytes),
        (LocalFileStatus::Ready, SIZE)
    );
    let file = target.intent.unwrap().file.unwrap();
    let path = h.files.ready_path(&file.hash).await.unwrap();
    let stage = h
        .root
        .path()
        .join("staging")
        .join(target.stage_name.as_ref().unwrap());
    tokio::task::spawn_blocking(move || {
        assert_eq!(fs::read(path).unwrap(), bytes(0, SIZE as usize));
        assert!(
            !stage.exists(),
            "original pipeline cleanup must precede completion"
        );
    })
    .await
    .unwrap();
    busy(&h, &expected).await;
    let mut close = Box::pin(h.runtime.close());
    assert!(poll!(close.as_mut()).is_pending());
    drop(close);
    busy(&h, &expected).await;
    finish.add_permits(1);
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    drop(release(&h, &expected).await.unwrap());
    h.close(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn returned_handle_holds_use_before_run_poll_and_close_still_joins() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let expected = sentinel(&h).await;
    drop(release(&h, &expected).await.unwrap());
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    // No await/yield since start spawned and registered the original run task.
    busy_before_run_poll(&h, &expected);
    assert_eq!(run.progress().latest().attempt, None);
    drop(run);
    let mut close = Box::pin(h.runtime.close());
    assert!(poll!(close.as_mut()).is_pending());
    busy_before_run_poll(&h, &expected);
    drop(close);
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    drop(release(&h, &expected).await.unwrap());
    let record = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((record.state, record.attempt), (JobState::Pending, 0));
    assert!(record.root_target.is_none());
    assert!(!h.marker.exists());
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guard_conflict_rejects_start_without_claim_provider_active_or_completion() {
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let expected = sentinel(&h).await;
    let completions = Arc::new(AtomicUsize::new(0));
    completion(&mut h, {
        let completions = completions.clone();
        Arc::new(move || {
            completions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(ConnectError::unavailable("completion fixture")) })
        })
    })
    .await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let guard = release(&h, &expected).await.unwrap();
    let result = tokio::time::timeout(
        WAIT,
        h.runtime.start(&request.key, h.plugin.clone(), Vec::new()),
    )
    .await
    .unwrap();
    let error = match result {
        Err(error) => error,
        Ok(_) => panic!("exclusive CAS gate must reject before returning a RunHandle"),
    };
    assert!(matches!(&error, Error::Cas(e)
        if matches!(e.as_ref(), ManagedFileError::File(FileError::Busy))));
    assert!(matches!(
        h.runtime.progress(&request.key).unwrap().outcome,
        ProgressOutcome::Unobserved
    ));
    assert_eq!(completions.load(Ordering::SeqCst), 0);
    let record = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((record.state, record.attempt), (JobState::Pending, 0));
    assert!(record.root_target.is_none());
    assert!(!h.marker.exists());
    drop(guard);
    drop(release(&h, &expected).await.unwrap());
    for _ in 0..2 {
        h.runtime.close().await.unwrap();
    }
    assert_eq!(completions.load(Ordering::SeqCst), 0);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_wait_joins_preparation_cleanup_before_releasing_run_use() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let expected = sentinel(&h).await;
    let preparing = Arc::new(Semaphore::new(0));
    let cancelled = Arc::new(Semaphore::new(0));
    let finish = Arc::new(Semaphore::new(0));
    let prepare: ContextPreparation = {
        let (preparing, cancelled, finish) = (preparing.clone(), cancelled.clone(), finish.clone());
        Arc::new(move |_, stop| {
            let (preparing, cancelled, finish) =
                (preparing.clone(), cancelled.clone(), finish.clone());
            Box::pin(async move {
                preparing.add_permits(1);
                stop.cancelled().await;
                cancelled.add_permits(1);
                finish.acquire().await.unwrap().forget();
                Err(ConnectError::canceled("preparation cleanup joined"))
            })
        })
    };
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&preparing).await;
    let mut pause = Box::pin(run.pause_and_wait());
    assert!(poll!(pause.as_mut()).is_pending());
    entered(&cancelled).await;
    busy(&h, &expected).await;
    drop(pause);
    finish.add_permits(1);
    assert!(matches!(
        tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::Cancelled)
    ));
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
    assert!(!h.marker.exists());
    // Retaining the completed RunHandle must not retain the CAS guard.
    drop(release(&h, &expected).await.unwrap());
    drop(run);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn business_and_completion_failures_keep_use_until_actual_failure_settle() {
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let expected = sentinel(&h).await;
    let notified = Arc::new(Semaphore::new(0));
    let finish = Arc::new(Semaphore::new(0));
    completion(&mut h, {
        let (notified, finish) = (notified.clone(), finish.clone());
        Arc::new(move || {
            let (notified, finish) = (notified.clone(), finish.clone());
            Box::pin(async move {
                notified.add_permits(1);
                finish.acquire().await.unwrap().forget();
                Err(ConnectError::unavailable("completion cleanup fixture"))
            })
        })
    })
    .await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let prepare: ContextPreparation = Arc::new(|_, _| {
        Box::pin(async { Err(ConnectError::unauthenticated("preparation fixture")) })
    });
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&notified).await;
    busy(&h, &expected).await;
    assert_eq!(
        h.runtime
            .jobs()
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        JobState::Failed
    );
    assert!(!h.marker.exists());
    finish.add_permits(1);
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(&error, Error::Cleanup { cause, cleanup }
        if matches!(cause.as_ref(), Error::ContextPreparation(e) if e.code == ErrorCode::Unauthenticated)
        && matches!(cleanup.as_ref(), Error::Completion(e) if e.code == ErrorCode::Unavailable)));
    drop(release(&h, &expected).await.unwrap());
    assert_eq!(
        format!("{:?}", h.runtime.close().await.unwrap_err()),
        format!("{error:?}")
    );
    drop(run);
    h.close(true).await;
}

// The existing Harness launches this exact test artifact as the SDK/UDS provider.
#[test]
#[ignore = "launched only by the process contract harness"]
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
