use super::*;
use weft_plugin_host::{ProgressAvailability, ProgressReceiver, ProgressSink, ProgressUpdate};

async fn counter(receiver: &mut ProgressReceiver) -> ProgressUpdate {
    tokio::time::timeout(CALL_TIMEOUT, async {
        loop {
            let value = receiver.changed().await.expect("live progress sender");
            if value.progress.as_ref().is_some_and(|p| p.completed == 1) {
                return value;
            }
        }
    })
    .await
    .unwrap()
}

fn protocol_failure(error: &Error) -> bool {
    match error {
        Error::Protocol(_) => true,
        Error::CallCleanup { cause, .. } => protocol_failure(cause),
        Error::CallObservation { cause, observation } => {
            protocol_failure(cause) || protocol_failure(observation)
        }
        _ => false,
    }
}

#[tokio::test]
async fn owned_process_reports_before_resolve_and_read_future_return() {
    for mode in ["progress-resolve", "progress-read-future"] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let (sink, mut receiver) = ProgressSink::channel();
        let original = Attempt::new("before-response", 1).unwrap();
        let attempt = original.with_progress(sink);
        let task_attempt = attempt.clone();
        let task = tokio::spawn(async move {
            if mode == "progress-resolve" {
                plugin
                    .describe(
                        &task_attempt,
                        DiscoverRequest {
                            target: "file-0".into(),
                            ..Default::default()
                        },
                        CALL_TIMEOUT,
                    )
                    .await
                    .map(|_| ())
            } else {
                let mut stream = plugin.read(&task_attempt, read_request(), CALL_TIMEOUT)?;
                let result = stream.message().await.map(|_| ());
                let cleanup = stream.cancel_and_wait().await;
                result.and(cleanup)
            }
        });
        let value = counter(&mut receiver).await;
        let invocation = value.invocation.unwrap();
        assert_eq!(invocation.attempt, 1);
        assert_ne!(invocation.lease_id, 0);
        assert!(!invocation.instance_id.is_empty());
        assert!(!task.is_finished());
        drop(receiver);
        original.cancel(); // with_progress retained this exact cancellation lineage.
        assert!(matches!(task.await.unwrap(), Err(Error::Cancelled)));
        if mode == "progress-read-future" {
            let lines = events(&marker);
            assert!(lines.iter().any(|line| line == "read-dropped"));
            assert!(lines.iter().any(|line| line == "read-cancelled"));
        }
        host.close().await.unwrap();
        assert_reaped(&marker);
    }
}

#[tokio::test]
async fn read_reporter_and_read_frames_keep_data_credit_and_one_stage_each() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "progress-reporter", "fixture").await;
    let (sink, receiver) = ProgressSink::channel();
    let attempt = Attempt::new("two-paths", 1).unwrap().with_progress(sink);
    let mut read = plugin.read(&attempt, read_request(), CALL_TIMEOUT).unwrap();
    let mut bytes = 0;
    let mut progress_frames = 0;
    let mut sequence = 0;
    while let Some(frame) = read.message().await.unwrap() {
        sequence += 1;
        assert_eq!(frame.sequence, sequence);
        bytes += frame.data.len() as u64;
        progress_frames += usize::from(frame.progress.is_set());
    }
    assert_eq!(bytes, read_request().target.size.unwrap());
    assert_eq!(progress_frames, 1);
    let latest = receiver.latest(); // Intentionally never consumed this slow reader.
    assert!(latest.finished);
    assert!(matches!(
        latest.availability,
        ProgressAvailability::Available
    ));
    let stage = latest.progress.unwrap();
    assert_eq!(stage.stage_instance, 2);
    assert_eq!(stage.completed, bytes);
    assert_eq!(stage.total, Some(bytes));
    read.cancel_and_wait().await.unwrap();
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn malformed_observation_is_typed_and_retains_original_cleanup_failure() {
    for mode in [
        "wire-progress-binding",
        "wire-progress-oversize",
        "wire-progress-invalid",
        "wire-progress-stale",
        "wire-progress-order",
        "wire-progress-dual-error",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let error = plugin
            .describe(
                &Attempt::new("bad-progress", 1).unwrap(),
                DiscoverRequest {
                    target: "file-0".into(),
                    ..Default::default()
                },
                CALL_TIMEOUT,
            )
            .await
            .unwrap_err();
        assert!(protocol_failure(&error), "{error:?}");
        if mode == "wire-progress-dual-error" {
            let (cause, cleanup) = call_cleanup(&error);
            assert!(protocol_failure(cause));
            assert!(
                matches!(cleanup.as_ref(), Error::Rpc(error) if error.code == ErrorCode::Unavailable)
            );
        }
        assert!(host.close().await.is_err());
        assert_reaped(&marker);
    }
}

#[tokio::test]
async fn business_failure_observation_tail_and_cleanup_remain_three_typed_causes() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "wire-progress-tail-error", "fixture").await;
    let error = plugin
        .describe(
            &Attempt::new("three-causes", 1).unwrap(),
            DiscoverRequest {
                target: "missing".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap_err();
    let (cause, cleanup) = call_cleanup(&error);
    let Error::CallObservation { cause, observation } = cause.as_ref() else {
        panic!("business and observation must remain typed: {error:?}");
    };
    assert!(matches!(cause.as_ref(), Error::Rpc(error) if error.code == ErrorCode::NotFound));
    assert!(matches!(observation.as_ref(), Error::Protocol(_)));
    assert!(matches!(cleanup.as_ref(), Error::Rpc(error) if error.code == ErrorCode::Unavailable));
    assert_reaped(&marker);
    same_call_cleanup(&host.close().await.unwrap_err(), &error);
}

#[tokio::test]
async fn lost_or_stuck_observation_is_unavailable_without_replaying_business() {
    for mode in ["wire-progress-loss", "wire-progress-stall"] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let (sink, receiver) = ProgressSink::channel();
        let attempt = Attempt::new("lost-progress", 1)
            .unwrap()
            .with_progress(sink);
        plugin
            .describe(
                &attempt,
                DiscoverRequest {
                    target: "file-0".into(),
                    ..Default::default()
                },
                Duration::from_millis(250),
            )
            .await
            .unwrap();
        assert!(matches!(
            receiver.latest().availability,
            ProgressAvailability::Unavailable(_)
        ));
        assert!(receiver.latest().finished);
        assert_eq!(
            events(&marker)
                .iter()
                .filter(|line| *line == "resolve")
                .count(),
            1
        );
        host.close().await.unwrap();
        assert_reaped(&marker);
    }
}

#[tokio::test]
async fn superseded_progress_view_cannot_cancel_or_replace_new_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "progress-resolve", "fixture").await;
    let (sink, mut receiver) = ProgressSink::channel();
    let old = Attempt::new("supersede-progress", 1)
        .unwrap()
        .with_progress(sink);
    let run = |attempt: Attempt, plugin: PluginHandle| {
        tokio::spawn(async move {
            plugin
                .describe(
                    &attempt,
                    DiscoverRequest {
                        target: "file-0".into(),
                        ..Default::default()
                    },
                    CALL_TIMEOUT,
                )
                .await
        })
    };
    let old_work = run(old.clone(), plugin.clone());
    counter(&mut receiver).await;
    let current = old.supersede(2).unwrap();
    let current_work = run(current.clone(), plugin);
    assert!(matches!(old_work.await.unwrap(), Err(Error::StaleAttempt)));
    loop {
        let update = counter(&mut receiver).await;
        if update.invocation.unwrap().attempt == 2 {
            break;
        }
    }
    old.cancel();
    current.ensure_current().unwrap();
    assert_eq!(receiver.latest().invocation.unwrap().attempt, 2);
    current.cancel();
    assert!(matches!(current_work.await.unwrap(), Err(Error::Cancelled)));
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn cancelled_attempt_validates_tail_without_publishing_late_counters() {
    for mode in [
        "wire-progress-cancel-tail",
        "wire-progress-cancel-missing",
        "wire-progress-cancel-invalid",
        "wire-progress-cancel-stale",
        "wire-progress-cancel-duplicate-terminal",
        "wire-progress-cancel-after-terminal",
        "wire-progress-cancel-tail-error",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let (sink, mut receiver) = ProgressSink::channel();
        let attempt = Attempt::new("cancelled-tail", 1)
            .unwrap()
            .with_progress(sink);
        let call_attempt = attempt.clone();
        let task = tokio::spawn(async move {
            plugin
                .describe(
                    &call_attempt,
                    DiscoverRequest {
                        target: "file-0".into(),
                        ..Default::default()
                    },
                    CALL_TIMEOUT,
                )
                .await
        });
        let before = counter(&mut receiver).await;
        wait_for(&marker, |lines| lines.iter().any(|line| line == "resolve")).await;
        attempt.cancel();
        let error = tokio::time::timeout(CALL_TIMEOUT, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        let after = receiver.latest();
        assert_eq!(after.invocation, before.invocation);
        assert!(after.finished);
        match mode {
            "wire-progress-cancel-tail" => {
                assert!(matches!(error, Error::Cancelled));
                assert!(matches!(
                    after.availability,
                    ProgressAvailability::Available
                ));
                assert_eq!(
                    after.progress.unwrap().completed,
                    1,
                    "cancelled tail count 2 is fenced"
                );
                assert_eq!(
                    after.sequence,
                    before.sequence + 1,
                    "only final disposition may publish"
                );
                host.close().await.unwrap();
            }
            "wire-progress-cancel-missing" => {
                assert!(matches!(error, Error::Cancelled));
                assert!(
                    matches!(after.availability, ProgressAvailability::Unavailable(Error::Rpc(ref error)) if error.code == ErrorCode::Unavailable)
                );
                assert!(after.progress.is_none());
                host.close().await.unwrap();
            }
            _ => {
                let cause = if mode == "wire-progress-cancel-tail-error" {
                    let (cause, cleanup) = call_cleanup(&error);
                    assert!(
                        matches!(cleanup.as_ref(), Error::Rpc(error) if error.code == ErrorCode::Unavailable)
                    );
                    assert_reaped(&marker); // Cleanup failure awaits original supervisor, before close.
                    cause.as_ref()
                } else {
                    &error
                };
                let Error::CallObservation { cause, observation } = cause else {
                    panic!("cancelled business and invalid tail must remain typed: {error:?}");
                };
                assert!(matches!(cause.as_ref(), Error::Cancelled));
                assert!(matches!(observation.as_ref(), Error::Protocol(_)));
                assert!(matches!(
                    after.availability,
                    ProgressAvailability::Unavailable(Error::Protocol(_))
                ));
                assert!(after.progress.is_none());
                let close = host.close().await.unwrap_err();
                if mode == "wire-progress-cancel-tail-error" {
                    same_call_cleanup(&close, &error);
                } else {
                    assert!(protocol_failure(&close));
                }
            }
        }
        assert_reaped(&marker);
        assert_eq!(
            events(&marker)
                .iter()
                .filter(|line| *line == "resolve")
                .count(),
            1
        );
        assert_eq!(
            events(&marker)
                .iter()
                .filter(|line| *line == "cancel")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn failed_cancel_with_unfinished_observe_reaps_before_long_business_deadline() {
    for mode in [
        "wire-progress-cancel-no-finish-error",
        "wire-progress-cancel-no-finish-timeout",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let (sink, mut receiver) = ProgressSink::channel();
        let attempt = Attempt::new("long-unfinished-raw", 1)
            .unwrap()
            .with_progress(sink);
        let call_attempt = attempt.clone();
        let task = tokio::spawn(async move {
            plugin
                .describe(
                    &call_attempt,
                    DiscoverRequest {
                        target: "file-0".into(),
                        ..Default::default()
                    },
                    Duration::from_secs(60),
                )
                .await
        });
        counter(&mut receiver).await;
        wait_for(&marker, |lines| lines.iter().any(|line| line == "resolve")).await;
        attempt.cancel();
        let error = tokio::time::timeout(CALL_TIMEOUT, task).await
            .expect("Cancel/Observe must release the tracked worker within the original control/reap budgets")
            .unwrap().unwrap_err();
        let (cause, cleanup) = call_cleanup(&error);
        let Error::CallObservation { cause, observation } = cause.as_ref() else {
            panic!(
                "unfinished observation and cancelled business must both be retained: {error:?}"
            );
        };
        assert!(matches!(cause.as_ref(), Error::Cancelled));
        assert!(matches!(observation.as_ref(), Error::Timeout));
        if mode == "wire-progress-cancel-no-finish-error" {
            assert!(
                matches!(cleanup.as_ref(), Error::Rpc(error) if error.code == ErrorCode::Unavailable)
            );
        } else {
            assert!(matches!(cleanup.as_ref(), Error::Timeout), "{error:?}");
        }
        assert!(matches!(
            receiver.latest().availability,
            ProgressAvailability::Unavailable(Error::Timeout)
        ));
        assert!(receiver.latest().progress.is_none());
        assert!(receiver.latest().finished);
        assert_reaped(&marker); // No subsequent close/wait can rescue this assertion.
        let lines = events(&marker);
        assert!(lines.iter().any(|line| line == "cancel"));
        assert!(lines.iter().any(|line| line == "shutdown"));
        assert!(!lines.iter().any(|line| line == "closed"));
        same_call_cleanup(&host.close().await.unwrap_err(), &error);
    }
}

#[tokio::test]
async fn sdk_stuck_finish_releases_host_tracker_for_original_shutdown_and_reap() {
    for close in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), "progress-finish-stall", "fixture").await;
        let (sink, mut receiver) = ProgressSink::channel();
        let attempt = Attempt::new("long-sdk-finish", 1)
            .unwrap()
            .with_progress(sink);
        let call_attempt = attempt.clone();
        let caller = plugin.clone();
        let task = tokio::spawn(async move {
            caller
                .describe(
                    &call_attempt,
                    DiscoverRequest {
                        target: "file-0".into(),
                        ..Default::default()
                    },
                    Duration::from_secs(60),
                )
                .await
        });
        counter(&mut receiver).await; // The real SDK/provider future has started.
        let error = tokio::time::timeout(CALL_TIMEOUT, async {
            if close {
                let (call, closed) = tokio::join!(task, plugin.close());
                let error = call.unwrap().unwrap_err();
                same_call_cleanup(&closed.unwrap_err(), &error);
                error
            } else {
                attempt.cancel();
                task.await.unwrap().unwrap_err()
            }
        })
        .await
        .expect("stuck finish cannot postpone reaping to the 60-second business deadline");
        let (cause, cleanup) = call_cleanup(&error);
        let Error::CallObservation { cause, observation } = cause.as_ref() else {
            panic!("business, observation and Cancel timeout must remain typed: {error:?}");
        };
        if close {
            assert!(matches!(cause.as_ref(), Error::Closed));
        } else {
            assert!(matches!(cause.as_ref(), Error::Cancelled));
        }
        assert!(matches!(observation.as_ref(), Error::Timeout));
        assert!(matches!(cleanup.as_ref(), Error::Timeout), "{error:?}");
        assert!(matches!(
            receiver.latest().availability,
            ProgressAvailability::Unavailable(Error::Timeout)
        ));
        assert!(receiver.latest().progress.is_none());
        assert!(receiver.latest().finished);
        assert_reaped(&marker);
        let lines = events(&marker);
        assert_eq!(
            lines.iter().filter(|line| *line == "finish-start").count(),
            1
        );
        assert!(!lines.iter().any(|line| line == "closed"));
        same_call_cleanup(&host.close().await.unwrap_err(), &error);
    }
}

#[tokio::test]
async fn observe_only_stage_regression_is_protocol_even_with_increasing_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(
        &host,
        dir.path(),
        "wire-progress-stage-regression",
        "fixture",
    )
    .await;
    let (sink, receiver) = ProgressSink::channel();
    let attempt = Attempt::new("observe-stage-regression", 1)
        .unwrap()
        .with_progress(sink);
    let error = plugin
        .describe(
            &attempt,
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap_err();
    assert!(protocol_failure(&error), "{error:?}");
    assert!(matches!(
        receiver.latest().availability,
        ProgressAvailability::Unavailable(Error::Protocol(_))
    ));
    assert!(!events(&marker).iter().any(|line| line == "read"));
    assert!(protocol_failure(&host.close().await.unwrap_err()));
    assert_reaped(&marker);
}

#[tokio::test]
async fn legal_cross_channel_late_stages_do_not_replace_newer_snapshot() {
    for mode in ["wire-progress-late-observe", "wire-progress-late-read"] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let (sink, mut receiver) = ProgressSink::channel();
        let attempt = Attempt::new("late-channel-stage", 1)
            .unwrap()
            .with_progress(sink);
        let mut read = plugin
            .read(
                &attempt,
                ReadRequest {
                    length: Some(1),
                    ..read_request()
                },
                CALL_TIMEOUT,
            )
            .unwrap();
        let first = read.message().await.unwrap().unwrap();
        assert_eq!(first.sequence, 1);
        if mode == "wire-progress-late-observe" {
            assert_eq!(first.progress.stage_instance, 2);
            assert_eq!(receiver.latest().progress.unwrap().stage_instance, 2);
        } else {
            assert_eq!(first.data, [0]);
            assert_eq!(
                counter(&mut receiver)
                    .await
                    .progress
                    .unwrap()
                    .stage_instance,
                2
            );
        }
        // The next real ACK releases the deliberately late, older stage.
        let second = read.message().await.unwrap().unwrap();
        assert_eq!(second.sequence, 2);
        let terminal = read.message().await.unwrap().unwrap();
        assert_eq!(terminal.sequence, 3);
        assert!(terminal.complete);
        assert!(read.message().await.unwrap().is_none());
        let latest = receiver.latest();
        assert!(latest.finished);
        assert!(matches!(
            latest.availability,
            ProgressAvailability::Available
        ));
        let value = latest.progress.unwrap();
        assert_eq!(value.stage_instance, 2);
        assert_eq!(value.completed, 1);
        read.cancel_and_wait().await.unwrap();
        host.close().await.unwrap();
        assert_reaped(&marker);
    }
}
