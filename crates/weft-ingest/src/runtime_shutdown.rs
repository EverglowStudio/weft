use super::*;
use weft_core::files::FileStore;
use weft_plugin_host::Error as Host;
use weft_plugin_sdk::ConnectError;
use weft_storage::items::ItemSpaceKey;

fn denied() -> Error {
    Error::Provider(Host::from(ConnectError::permission_denied("denied")))
}

async fn setup(completion: Option<CompletionObserver>) -> (tempfile::TempDir, IngestRuntime) {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("jobs.db").display());
    let store = Arc::new(crate::fixture_store::open(&url).await.unwrap());
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let runtime = IngestRuntime::open_with_hooks(
        store,
        files,
        root.path().join("staging"),
        Config {
            provider_capacity: Default::default(),
            lease_ms: 60_000,
            call_timeout: Duration::from_secs(10),
            max_staging_bytes: 1024,
        },
        completion,
        None,
    )
    .await
    .unwrap();
    (root, runtime)
}

async fn claim(runtime: &IngestRuntime, id: &str) -> JobClaim {
    let node = &runtime.inner.node;
    let key = JobKey {
        namespace: "shutdown".into(),
        command_id: id.into(),
    };
    runtime
        .submit(SubmitJob {
            key: key.clone(),
            publication_scope: id.into(),
            target_node: node.clone(),
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            space: ItemSpaceKey {
                app_id: "fixture".into(),
                workspace_id: id.into(),
            },
            parent_item_id: None,
            source: "file".into(),
            incremental: None,
            expected_root: None,
            name: "file".into(),
            max_file_bytes: 1024,
        })
        .await
        .unwrap();
    runtime
        .jobs()
        .claim(&key, node, "worker", 60_000)
        .await
        .unwrap()
}

// Start at the provider result, using the real claim transaction, observer,
// tracked worker and admission map. No plugin, network or timer is needed.
fn finish_attempt(runtime: &IngestRuntime, claim: JobClaim, error: Error) -> RunHandle {
    let inner = runtime.inner.clone();
    let key = claim.snapshot().request.key.clone();
    let progress = ProgressState::new(key.clone(), inner.node.clone(), true);
    let task_progress = progress.clone();
    let task = tokio::spawn(async move {
        let failure = inner.persist_failure(&claim, &task_progress, error).await;
        let result = inner.completed(Err(failure)).await;
        task_progress.finish(public_result(&result));
        result
    });
    let done = tracked_completion(task, progress.clone(), &runtime.inner);
    let stop = CancellationToken::new();
    runtime.inner.admission.lock().unwrap().active.insert(
        key,
        Active {
            stop: stop.clone(),
            done: done.clone(),
            cancelling: false,
            compacting: false,
            reclaiming: false,
            observation_task_id: 0,
            progress: progress.clone(),
        },
    );
    RunHandle {
        done,
        stop,
        observation_run_id: 0,
        progress,
    }
}

async fn record_file(runtime: &IngestRuntime, claim: &JobClaim) -> String {
    runtime
        .jobs()
        .record_root(
            claim,
            crate::jobs::SourceTarget {
                id: "file".into(),
                name: "file".into(),
                version: "v1".into(),
                size: None,
                directory: false,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap()
        .key
}

#[tokio::test]
async fn settled_failures_survive_reap_and_withdrawal_only_on_strict_close() {
    let (_root, runtime) = setup(None).await;
    let first = claim(&runtime, "first").await;
    let key = first.snapshot().request.key.clone();
    let handle = finish_attempt(&runtime, first, denied());
    assert!(handle.wait().await.unwrap_err().is_provider_failure());
    assert_eq!(
        runtime.jobs().query(&key).await.unwrap().state(),
        JobState::Failed
    );
    {
        let mut admission = runtime.inner.admission.lock().unwrap();
        runtime.inner.reap_completed(&mut admission.active, None);
        assert!(admission.active.is_empty());
    }
    let second = claim(&runtime, "second").await;
    let key = second.snapshot().request.key.clone();
    let target = record_file(&runtime, &second).await;
    let error = Error::Job(JobError::FileSizeLimit {
        observed: 1025,
        limit: 1024,
    });
    runtime
        .jobs()
        .mark_target_failed(&second, &target, error.failure())
        .await
        .unwrap();
    let file = finish_attempt(&runtime, second, error);
    assert!(matches!(
        file.wait().await,
        Err(Error::Job(JobError::FileSizeLimit { .. }))
    ));
    assert!(matches!(
        runtime.cancel_and_wait(&key).await,
        Err(Error::Job(JobError::FileSizeLimit { .. }))
    ));
    for _ in 0..2 {
        let (strict, shutdown) = tokio::join!(runtime.close(), runtime.close_for_shutdown());
        assert!(strict.unwrap_err().is_provider_failure());
        shutdown.unwrap();
    }
    assert!(handle.wait().await.unwrap_err().is_provider_failure());
    assert_eq!(runtime.active_attempts(), 0);
}

#[tokio::test]
async fn lost_claim_cannot_borrow_another_attempts_failure_receipt() {
    let (_root, runtime) = setup(None).await;
    let first = claim(&runtime, "first").await;
    assert!(
        finish_attempt(&runtime, first, denied())
            .wait()
            .await
            .is_err()
    );
    let stale = claim(&runtime, "stale").await;
    runtime
        .jobs()
        .cancel(&stale.snapshot().request.key)
        .await
        .unwrap();
    let failed = finish_attempt(&runtime, stale, denied());
    assert!(failed.wait().await.unwrap_err().is_provider_failure());
    assert!(
        runtime
            .close_for_shutdown()
            .await
            .unwrap_err()
            .is_provider_failure()
    );
}

#[tokio::test]
async fn shutdown_joins_later_notification_and_preserves_both_causes() {
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let observer: CompletionObserver = {
        let (entered, release) = (entered.clone(), release.clone());
        Arc::new(move || {
            let (entered, release) = (entered.clone(), release.clone());
            Box::pin(async move {
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                Err(weft_core::ConnectError::unavailable("notification"))
            })
        })
    };
    let (_root, runtime) = setup(Some(observer)).await;
    let first = claim(&runtime, "first").await;
    let progress = ProgressState::new(
        first.snapshot().request.key.clone(),
        runtime.inner.node.clone(),
        true,
    );
    runtime.inner.retain_failure(
        runtime
            .inner
            .persist_failure(&first, &progress, denied())
            .await,
    );
    let second = claim(&runtime, "second").await;
    let handle = finish_attempt(&runtime, second, denied());
    entered.acquire().await.unwrap().forget();
    let mut close = Box::pin(runtime.close_for_shutdown());
    assert!(futures::poll!(close.as_mut()).is_pending());
    drop(close);
    release.add_permits(1);
    let (strict, shutdown, waited) =
        tokio::join!(runtime.close(), runtime.close_for_shutdown(), handle.wait());
    assert!(strict.unwrap_err().is_provider_failure());
    for error in [
        shutdown.unwrap_err(),
        waited.unwrap_err(),
        runtime.close_for_shutdown().await.unwrap_err(),
    ] {
        assert!(matches!(error, Error::Cleanup { cause, cleanup }
            if cause.is_provider_failure() && matches!(cleanup.as_ref(), Error::Completion(_))));
    }
}

#[test]
fn only_an_identical_terminal_rpc_replay_is_a_pure_provider_failure() {
    let rpc = denied();
    assert!(rpc.is_provider_failure());
    assert!(Error::combine(rpc.clone(), rpc.clone()).is_provider_failure());
    let db = JobError::from(sea_orm::DbErr::Custom("db".into()));
    for error in [
        Error::combine(rpc.clone(), denied()),
        Error::Provider(Host::WorkerStopped),
        Error::Provider(Host::Cleanup(Arc::new(Host::Timeout))),
        Error::Provider(Host::CallObservation {
            cause: Arc::new(Host::Timeout),
            observation: Arc::new(Host::WorkerStopped),
        }),
        Error::Provider(Host::CallCleanup {
            cause: Arc::new(Host::Timeout),
            cleanup: Arc::new(Host::Timeout),
        }),
        Error::combine(
            rpc.clone(),
            Error::combine(denied(), std::io::Error::other("disk").into()),
        ),
        Error::Job(db.clone()),
    ] {
        assert!(!error.is_provider_failure());
    }
    let mut failures = Failures::default();
    failures.retain(RunFailure::Settled(rpc.clone()));
    failures.retain(RunFailure::after_persistence(rpc.clone(), Err(db)));
    failures.retain(Error::Invalid("late staging error").into());
    assert!(failures.first.unwrap().is_provider_failure());
    assert!(
        matches!(failures.shutdown, Some(Error::Cleanup { cleanup, .. })
        if matches!(cleanup.as_ref(), Error::Job(JobError::Database(_))))
    );
}

#[tokio::test]
async fn failed_stage_release_after_denial_is_a_shutdown_error() {
    let (_root, runtime) = setup(None).await;
    let job = claim(&runtime, "staged").await;
    let key = job.snapshot().request.key.clone();
    let target = record_file(&runtime, &job).await;
    let name = format!("{}.part", uuid::Uuid::now_v7());
    runtime.jobs().pin_publication(&job, &target).await.unwrap();
    runtime
        .jobs()
        .start_staging(&job, &target, &name)
        .await
        .unwrap();
    let path = runtime.inner.staging().unwrap().path(&name).unwrap();
    std::fs::create_dir(&path).unwrap();
    let handle = finish_attempt(&runtime, job, denied());
    assert!(handle.wait().await.unwrap_err().is_provider_failure());
    let withdrawal = runtime.cancel_and_wait(&key).await.unwrap_err();
    assert!(runtime.close().await.unwrap_err().is_provider_failure());
    for error in [withdrawal, runtime.close_for_shutdown().await.unwrap_err()] {
        assert!(matches!(error, Error::Cleanup { cause, cleanup }
            if cause.is_provider_failure() && matches!(cleanup.as_ref(), Error::Invalid("staging entry is not a regular file"))));
    }
}

#[tokio::test]
async fn worker_join_failure_is_retained_before_any_later_fault() {
    let (_root, runtime) = setup(None).await;
    let job = claim(&runtime, "first").await;
    let handle = finish_attempt(&runtime, job, denied());
    assert!(handle.wait().await.unwrap_err().is_provider_failure());
    let task = tokio::spawn(std::future::pending::<RunResult<JobRecord>>());
    task.abort();
    let done = tracked_completion(task, handle.progress.clone(), &runtime.inner);
    assert!(matches!(
        done.await,
        Err(RunFailure::Shutdown(Error::Worker(_)))
    ));
    runtime.inner.retain_failure(JobError::Schema.into());
    assert!(matches!(
        runtime.close_for_shutdown().await,
        Err(Error::Worker(_))
    ));
    assert!(runtime.close().await.unwrap_err().is_provider_failure());
}

#[tokio::test]
async fn independent_timeouts_are_not_one_read_replay() {
    let (_root, runtime) = setup(None).await;
    let job = claim(&runtime, "independent-timeouts").await;
    let error = Error::combine(
        Error::Provider(Host::Timeout),
        Error::Provider(Host::Timeout),
    );
    assert!(!error.is_provider_failure());
    assert!(matches!(
        error.file_failure(),
        crate::error::FileFailure::Abort
    ));
    let handle = finish_attempt(&runtime, job, error);
    for error in [
        handle.wait().await.unwrap_err(),
        runtime.close_for_shutdown().await.unwrap_err(),
        runtime.close().await.unwrap_err(),
    ] {
        assert!(matches!(error, Error::Cleanup { cause, cleanup }
            if matches!(cause.as_ref(), Error::Provider(Host::Timeout))
            && matches!(cleanup.as_ref(), Error::Provider(Host::Timeout))
            && !Arc::ptr_eq(&cause, &cleanup)));
    }
}

#[tokio::test]
async fn local_integrity_failure_after_changed_provider_still_blocks_shutdown() {
    let (_root, runtime) = setup(None).await;
    let changed = claim(&runtime, "provider-change").await;
    let remote = finish_attempt(&runtime, changed, JobError::SourceChanged.into());
    assert!(matches!(
        remote.wait().await,
        Err(Error::Job(JobError::SourceChanged))
    ));
    let damaged = claim(&runtime, "damaged-stage").await;
    let local = finish_attempt(&runtime, damaged, Error::SourceChanged);
    assert!(matches!(local.wait().await, Err(Error::SourceChanged)));
    assert!(matches!(
        runtime.close().await,
        Err(Error::Job(JobError::SourceChanged))
    ));
    assert!(matches!(
        runtime.close_for_shutdown().await,
        Err(Error::SourceChanged)
    ));
}
