use crate::{install_completion, support::*};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;
use weft_core::{ConnectError, ErrorCode, service::Owner};
use weft_ingest::jobs::FailureKind;
use weft_ingest::{Config, ContextPreparation, Error, IngestRuntime, JobState, SubmitJob};
use weft_plugin_sdk::{CancellationToken, MAX_CONTROL_BYTES};
use weft_route::{AcquireRoute, RoutePermit, RouteSelection};

async fn entered(signal: &Semaphore) {
    tokio::time::timeout(WAIT, signal.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

async fn assert_unresolved(h: &Harness, request: &SubmitJob) {
    let job = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert!(job.root_target.is_none());
    assert_eq!(
        (job.targets, job.published_files, job.published_bytes),
        (0, 0, 0)
    );
    assert!(
        h.runtime
            .jobs()
            .targets(&request.key, "", 128)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        h.store
            .item_children(&request.space, None, "", 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert!(
        !h.marker.exists(),
        "preparation must finish before the first Resolve"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_directory_targets_use_the_same_prepared_job_identity() {
    let h = Harness::open("bound-account", WAIT, SIZE * 8).await;
    let prepare: ContextPreparation = Arc::new(|attempt, _| {
        Box::pin(async move {
            attempt.bind_account_ref(Some(FIXTURE_ACCOUNT)).unwrap();
            let invocation = attempt.invocation();
            Ok(format!("{}:{}", invocation.request_id, invocation.attempt).into_bytes())
        })
    });
    let mut runs = Vec::new();
    for _ in 0..2 {
        let request = h.request("root").await;
        h.runtime.submit(request.clone()).await.unwrap();
        runs.push(
            h.runtime
                .start_with_context(&request.key, h.plugin.clone(), prepare.clone())
                .await
                .unwrap(),
        );
    }
    for run in runs {
        let result = run.wait().await.unwrap();
        assert_eq!(result.published_files, 2);
        assert_eq!(run.progress().latest().bytes_done_total, 2 * SIZE);
    }
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumable_denial_is_persisted_with_the_shortest_lease() {
    let h = Harness::database_config(
        "bound-account",
        Config {
            lease_ms: weft_ingest::jobs::MIN_LEASE_MS,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE * 4,
        },
        None,
    )
    .await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start_resumable(
            &request.key,
            h.plugin.clone(),
            Arc::new(|_, _| Box::pin(async { Ok(Vec::new()) })),
            weft_ingest::jobs::TargetExclusion {
                identity: |_, _| Ok(None),
                excluded: |_, _, _| Box::pin(async { Ok(None) }),
                reuse: None,
                before_publish: None,
            },
        )
        .await
        .unwrap();
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error, Error::Provider(weft_plugin_host::Error::Rpc(rpc))
        if rpc.code == ErrorCode::PermissionDenied)
    );
    let failed = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        (failed.state, failed.lease_until_ms),
        (JobState::Failed, None)
    );
    assert_eq!(failed.failure.unwrap().kind, FailureKind::Authentication);
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_heartbeat_drains_preparation_and_preserves_durable_cancellation() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let preparing = Arc::new(Semaphore::new(0));
    let ready = preparing.clone();
    let prepare: ContextPreparation = Arc::new(move |_, stop| {
        let ready = ready.clone();
        Box::pin(async move {
            ready.add_permits(1);
            stop.cancelled().await;
            Ok(Vec::new())
        })
    });
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&preparing).await;
    // A different owner withdraws the claim without signalling this runtime.
    let withdrawn = h.runtime.jobs().cancel(&request.key).await.unwrap();
    let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
    assert!(
        matches!(
            result,
            Err(Error::Job(weft_ingest::jobs::JobError::LeaseLost))
        ),
        "{result:?}"
    );
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap(),
        withdrawn
    );
    assert_unresolved(&h, &request).await;
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopened_claim_prepares_exact_route_attempt_keeps_heartbeat_and_skips_completed() {
    let mut h = Harness::open("bound-context", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let first = h
        .runtime
        .jobs()
        .claim(&request.key, &request.target_node, "previous-worker", 3_000)
        .await
        .unwrap();
    assert_eq!(first.snapshot().attempt, 1);
    h.runtime.jobs().pause(&first).await.unwrap();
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

    // A real direct RouteLease is held by this caller through the original run.
    // The child fixture checks its request/attempt bytes on both Resolve and Read.
    weft_route::ensure_schema(h.store.connection())
        .await
        .unwrap();
    let owner = Owner::open_existing(&format!(
        "sqlite:{}",
        h.root.path().join("jobs.db").display()
    ))
    .await
    .unwrap();
    let routes = weft_route::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let route: Arc<Mutex<Option<RoutePermit>>> = Arc::new(Mutex::new(None));
    let prepared = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let request_id = request.key.request_id().unwrap();
    let prepare: ContextPreparation = {
        let (route, prepared, release, calls) = (
            route.clone(),
            prepared.clone(),
            release.clone(),
            calls.clone(),
        );
        Arc::new(move |attempt, stop: CancellationToken| {
            let (routes, route, prepared, release, calls, request_id) = (
                routes.clone(),
                route.clone(),
                prepared.clone(),
                release.clone(),
                calls.clone(),
                request_id.clone(),
            );
            Box::pin(async move {
                let invocation = attempt.invocation();
                assert_eq!(invocation.request_id, request_id);
                assert_eq!(invocation.attempt, 2);
                assert!(!stop.is_cancelled());
                let permit = routes
                    .acquire(
                        AcquireRoute {
                            plugin_id: "ingest-fixture".into(),
                            request_id: invocation.request_id.clone(),
                            attempt: invocation.attempt,
                            selection: RouteSelection::Direct,
                        },
                        stop,
                    )
                    .await
                    .unwrap();
                let lease = permit.lease();
                lease.validate().unwrap();
                assert_eq!(lease.request_id, invocation.request_id);
                assert_eq!(lease.attempt, invocation.attempt);
                let context = format!("{}:{}", lease.request_id, lease.attempt).into_bytes();
                *route.lock().unwrap() = Some(permit);
                calls.fetch_add(1, Ordering::SeqCst);
                prepared.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(context)
            })
        })
    };
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&prepared).await;
    let before = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((before.state, before.attempt), (JobState::Running, 2));
    // The blocked callback owns no job/space transaction. A real SQL lease must advance.
    tokio::time::timeout(WAIT, async {
        loop {
            let next = h
                .runtime
                .jobs()
                .query(&request.key)
                .await
                .unwrap()
                .into_full()
                .unwrap();
            if next.lease_until_ms.unwrap() > before.lease_until_ms.unwrap() {
                assert_eq!(next.attempt, before.attempt);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_unresolved(&h, &request).await;
    release.add_permits(1);
    let completed = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            completed.state,
            completed.attempt,
            completed.published_files
        ),
        (JobState::Completed, 2, 1)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let permit = route.lock().unwrap().take().unwrap();
    assert!(!permit.cancellation().is_cancelled());
    permit.release().await.unwrap();

    let replay_calls = Arc::new(AtomicUsize::new(0));
    let count = replay_calls.clone();
    let prepare: ContextPreparation = Arc::new(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(ConnectError::internal("completed job prepared again")) })
    });
    let replay = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, replay.wait())
            .await
            .unwrap()
            .unwrap(),
        completed
    );
    assert_eq!(replay_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .filter(|line| *line == "read")
            .count(),
        1
    );
    owner.close().await.unwrap();
    h.close(false).await;
}

async fn preparation_joins_after_abandoned_observers(withdraw: bool) {
    use weft_core::diagnostics::file_io::{self, Phase, TaskKind};

    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let prepared = Arc::new(Semaphore::new(0));
    let inspect = Arc::new(Semaphore::new(0));
    let (report, mut observed) = tokio::sync::mpsc::channel(1);
    let cancelled = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let finished = Arc::new(AtomicBool::new(false));
    let prepare: ContextPreparation = {
        let inspect = inspect.clone();
        let (prepared, cancelled, release, finished) = (
            prepared.clone(),
            cancelled.clone(),
            release.clone(),
            finished.clone(),
        );
        Arc::new(move |_, stop: CancellationToken| {
            let (inspect, report) = (inspect.clone(), report.clone());
            let (prepared, cancelled, release, finished) = (
                prepared.clone(),
                cancelled.clone(),
                release.clone(),
                finished.clone(),
            );
            Box::pin(async move {
                prepared.add_permits(1);
                inspect.acquire().await.unwrap().forget();
                report.send(stop.is_cancelled()).await.unwrap();
                stop.cancelled().await;
                cancelled.add_permits(1);
                release.acquire().await.unwrap().forget();
                finished.store(true, Ordering::SeqCst);
                // Even an Ok callback after cancellation must not call Resolve.
                Ok(Vec::new())
            })
        })
    };
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    let task_id = run.observation_run_id();
    drop(run);
    entered(&prepared).await;
    let held = h.runtime.jobs().begin().await.unwrap();
    let mut stopping = Box::pin(async {
        if withdraw {
            h.runtime.cancel_and_wait(&request.key).await.map(|_| ())
        } else {
            h.runtime.close().await
        }
    });
    assert!(futures::poll!(stopping.as_mut()).is_pending());
    if withdraw {
        tokio::time::timeout(WAIT, async {
            while !file_io::snapshot().active.iter().any(|task| {
                task.task_id == task_id
                    && task.kind == TaskKind::Withdraw
                    && task.active.iter().any(|phase| phase.phase == Phase::Sql)
            }) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    // Poll the actual preparation again behind the SQLite writer lock.
    // A local close can interrupt it now. A permanent withdrawal cannot.
    inspect.add_permits(1);
    assert_eq!(
        tokio::time::timeout(WAIT, observed.recv()).await.unwrap(),
        Some(!withdraw)
    );
    held.rollback().await.unwrap();
    entered(&cancelled).await;
    assert!(futures::poll!(stopping.as_mut()).is_pending());
    assert!(!finished.load(Ordering::SeqCst));
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        if withdraw {
            JobState::Cancelled
        } else {
            JobState::Running
        },
    );
    assert_unresolved(&h, &request).await;
    drop(stopping);
    release.add_permits(1);
    tokio::time::timeout(WAIT, h.runtime.close())
        .await
        .unwrap()
        .unwrap();
    assert!(finished.load(Ordering::SeqCst));
    assert_eq!(
        h.runtime.jobs().query(&request.key).await.unwrap().state(),
        if withdraw {
            JobState::Cancelled
        } else {
            JobState::Paused
        }
    );
    assert_unresolved(&h, &request).await;
    h.close(false).await;
}

#[tokio::test]
async fn cancel_joins_context_after_run_and_cancel_observers_are_dropped() {
    preparation_joins_after_abandoned_observers(true).await;
}

#[tokio::test]
async fn close_joins_context_after_run_and_close_observers_are_dropped() {
    preparation_joins_after_abandoned_observers(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withdrawal_drains_a_queued_attempt_when_another_owner_completed_the_job() {
    let h = Harness::open("single-job", WAIT, SIZE * 4).await;
    let occupied = h.request("a").await;
    h.runtime.submit(occupied.clone()).await.unwrap();
    let preparing = Arc::new(Semaphore::new(0));
    let ready = preparing.clone();
    let prepare: ContextPreparation = Arc::new(move |_, stop| {
        let ready = ready.clone();
        Box::pin(async move {
            ready.add_permits(1);
            stop.cancelled().await;
            Ok(Vec::new())
        })
    });
    let busy = h
        .runtime
        .start_with_context(&occupied.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&preparing).await;
    let request = h.request("a").await;
    let key = &request.key;
    h.runtime.submit(request.clone()).await.unwrap();
    let queued = h
        .runtime
        .start(key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    assert_eq!(queued.progress().latest().attempt, None);

    // The local permit is still occupied. A different owner can claim and
    // publish this Pending job using its own staging directory.
    let other = IngestRuntime::open(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("other-staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE * 4,
        },
    )
    .await
    .unwrap();
    let winner = other
        .start(key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    let completed = tokio::time::timeout(WAIT, winner.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (completed.state, completed.published_files),
        (JobState::Completed, 1)
    );
    other.close().await.unwrap();
    drop(other);

    let result = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.into_full().unwrap(), completed);
    assert!(matches!(queued.wait().await, Err(Error::Cancelled)));
    assert!(matches!(busy.pause_and_wait().await, Err(Error::Cancelled)));
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_error_is_typed_redacted_and_preserved_with_notification_cleanup() {
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    install_completion(
        &mut h,
        Arc::new(|| Box::pin(async { Err(ConnectError::unavailable("notification fixture")) })),
    )
    .await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let prepare: ContextPreparation = Arc::new(|_, _| {
        Box::pin(async {
            Err(ConnectError::unauthenticated(
                "secret-route-context-must-not-persist",
            ))
        })
    });
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    let observation_run = run.observation_run_id();
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(&error, Error::Cleanup { cause, cleanup }
        if matches!(cause.as_ref(), Error::ContextPreparation(e) if e.code == ErrorCode::Unauthenticated)
        && matches!(cleanup.as_ref(), Error::Completion(e) if e.code == ErrorCode::Unavailable)));
    // Diagnostics must not format these errors or change the full typed return.
    assert!(format!("{error:?}").contains("secret-route-context-must-not-persist"));
    assert!(format!("{error:?}").contains("notification fixture"));
    let observed = weft_core::diagnostics::file_io::snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == observation_run)
        .unwrap();
    assert!(observed.drained && observed.active.is_empty());
    assert_eq!(
        observed.outcome,
        Some(weft_core::diagnostics::Outcome::Failed)
    );
    assert!(!format!("{observed:?}").contains("secret-route-context"));
    assert_eq!(
        observed.phases[weft_core::diagnostics::file_io::Phase::CompletionDrain as usize].failed,
        1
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
    let failure = snapshot.failure.unwrap();
    assert_eq!(failure.kind, FailureKind::Authentication);
    assert_eq!(
        failure.detail,
        "context preparation Connect code: Unauthenticated"
    );
    assert_unresolved(&h, &request).await;
    for _ in 0..2 {
        assert_eq!(
            format!("{:?}", h.runtime.close().await.unwrap_err()),
            format!("{error:?}")
        );
    }
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_prepared_context_fails_before_resolve() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let prepare: ContextPreparation =
        Arc::new(|_, _| Box::pin(async { Ok(vec![0; MAX_CONTROL_BYTES + 1]) }));
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::Capacity)
    ));
    let snapshot = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(snapshot.state, JobState::Failed);
    assert_eq!(snapshot.failure.unwrap().kind, FailureKind::Capacity);
    assert_unresolved(&h, &request).await;
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_context_code_pauses_without_failed_durable_result() {
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    let prepare: ContextPreparation =
        Arc::new(|_, _| Box::pin(async { Err(ConnectError::canceled("preparation cancelled")) }));
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    assert!(
        matches!(tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::ContextPreparation(e)) if e.code == ErrorCode::Canceled)
    );
    let snapshot = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(snapshot.state, JobState::Paused);
    assert!(snapshot.failure.is_none());
    assert_unresolved(&h, &request).await;
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pause_handle_joins_preparation_and_completion_then_resumes_exact_key() {
    let mut h = Harness::open("normal", WAIT, SIZE * 4).await;
    let armed = Arc::new(AtomicBool::new(false));
    let notifying = Arc::new(Semaphore::new(0));
    let notification_release = Arc::new(Semaphore::new(0));
    install_completion(&mut h, {
        let (armed, notifying, release) = (
            armed.clone(),
            notifying.clone(),
            notification_release.clone(),
        );
        Arc::new(move || {
            let (armed, notifying, release) = (armed.clone(), notifying.clone(), release.clone());
            Box::pin(async move {
                if armed.load(Ordering::SeqCst) {
                    notifying.add_permits(1);
                    release.acquire().await.unwrap().forget();
                }
                Ok(())
            })
        })
    })
    .await;
    let request = h.request("a").await;
    h.runtime.submit(request.clone()).await.unwrap();
    armed.store(true, Ordering::SeqCst);
    let prepared = Arc::new(Semaphore::new(0));
    let cancelled = Arc::new(Semaphore::new(0));
    let cleanup_release = Arc::new(Semaphore::new(0));
    let prepare: ContextPreparation = {
        let (prepared, cancelled, release) =
            (prepared.clone(), cancelled.clone(), cleanup_release.clone());
        Arc::new(move |_, stop| {
            let (prepared, cancelled, release) =
                (prepared.clone(), cancelled.clone(), release.clone());
            Box::pin(async move {
                prepared.add_permits(1);
                stop.cancelled().await;
                cancelled.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(Vec::new())
            })
        })
    };
    let run = h
        .runtime
        .start_with_context(&request.key, h.plugin.clone(), prepare)
        .await
        .unwrap();
    entered(&prepared).await;
    let mut pause = Box::pin(run.pause_and_wait());
    assert!(futures::poll!(&mut pause).is_pending());
    entered(&cancelled).await;
    assert!(futures::poll!(&mut pause).is_pending());
    assert_unresolved(&h, &request).await;
    drop(pause);
    cleanup_release.add_permits(1);
    entered(&notifying).await;
    let paused = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!((paused.state, paused.attempt), (JobState::Paused, 1));
    assert_eq!(paused.request, request);
    assert!(paused.failure.is_none());
    let mut wait = Box::pin(run.wait());
    assert!(futures::poll!(&mut wait).is_pending());
    drop(wait);
    notification_release.add_permits(1);
    assert!(matches!(
        tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::Cancelled)
    ));
    armed.store(false, Ordering::SeqCst);
    let next = h
        .runtime
        .start(&request.key, h.plugin.clone(), Vec::new())
        .await
        .unwrap();
    assert!(matches!(run.pause_and_wait().await, Err(Error::Cancelled)));
    let completed = tokio::time::timeout(WAIT, next.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(completed.request, request);
    assert_eq!(
        (
            completed.state,
            completed.attempt,
            completed.published_files
        ),
        (JobState::Completed, 2, 1)
    );
    assert_eq!(next.pause_and_wait().await.unwrap(), completed);
    h.close(false).await;
}
