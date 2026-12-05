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
        let error = tokio::time::timeout(CONTROL_REAP_TIMEOUT, task).await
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
        let error = tokio::time::timeout(CONTROL_REAP_TIMEOUT, async {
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

#[tokio::test]
async fn plugin_handle_exposes_health_quarantine_failure_and_monotonic_cache_stats() {
    use weft_plugin_host::{CONTROL_TIMEOUT, ObservedCacheStats};

    assert_eq!(CONTROL_TIMEOUT, Duration::from_secs(5));
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();

    // 1. Default plugin never reports CacheStats -> cache_stats() MUST remain None.
    let (plain, plain_marker) = start(&host, dir.path(), "", "plain").await;
    assert!(!plain.is_stopped());
    assert!(plain.failure().is_none());
    assert!(plain.cache_stats().is_none());
    plain
        .describe(
            &Attempt::new("plain-describe", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert!(!plain.is_stopped());
    assert!(plain.failure().is_none());
    assert!(plain.cache_stats().is_none());

    // 2. Plugin implementing cache_stats() reports monotonic stats per instance_id.
    let (cached, cached_marker) = start(&host, dir.path(), "cache-stats", "cached").await;
    assert!(cached.cache_stats().is_none());
    let mut r1 = cached
        .read(
            &Attempt::new("cache-miss", 1).unwrap(),
            ReadRequest {
                offset: 0,
                length: Some(64),
                ..read_request()
            },
            CALL_TIMEOUT,
        )
        .unwrap();
    while r1.message().await.unwrap().is_some() {}
    r1.cancel_and_wait().await.unwrap();
    let stats1 = cached.cache_stats().expect("observed first cache stats");
    assert!(stats1.sample_revision > 0);
    assert_eq!(
        stats1,
        ObservedCacheStats {
            instance_id: cached.manifest().instance_id.clone(),
            sample_revision: stats1.sample_revision,
            cache_hits: 0,
            cache_misses: 1,
            cache_evictions: 0,
            cold_rebuilds: 0,
            cache_entries: 1,
            cache_bytes: 64,
        }
    );
    let mut r2 = cached
        .read(
            &Attempt::new("cache-hit", 1).unwrap(),
            ReadRequest {
                offset: 64,
                length: Some(32),
                ..read_request()
            },
            CALL_TIMEOUT,
        )
        .unwrap();
    while r2.message().await.unwrap().is_some() {}
    r2.cancel_and_wait().await.unwrap();
    let stats2 = cached.cache_stats().expect("observed second cache stats");
    assert!(stats2.sample_revision > stats1.sample_revision);
    assert_eq!(
        stats2,
        ObservedCacheStats {
            instance_id: cached.manifest().instance_id.clone(),
            sample_revision: stats2.sample_revision,
            cache_hits: 1,
            cache_misses: 1,
            cache_evictions: 0,
            cold_rebuilds: 0,
            cache_entries: 1,
            cache_bytes: 64,
        }
    );
    // Restarting under a new instance_id resets cache_stats() back to None until observed.
    let old_instance = cached.manifest().instance_id.clone();
    host.remove("cached").await.unwrap();
    assert!(cached.is_stopped());
    assert!(cached.failure().is_none());
    let (restarted, restarted_marker) = start(&host, dir.path(), "cache-stats", "cached").await;
    assert_ne!(restarted.manifest().instance_id, old_instance);
    assert!(restarted.cache_stats().is_none());

    // 3. Regressing cumulative counters for the same instance_id are ignored.
    let (regressing, reg_marker) =
        start(&host, dir.path(), "wire-cache-stats-regress", "regress").await;
    regressing
        .describe(
            &Attempt::new("regress-describe", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert_eq!(
        regressing.cache_stats(),
        Some(ObservedCacheStats {
            instance_id: regressing.manifest().instance_id.clone(),
            sample_revision: 1,
            cache_hits: 10,
            cache_misses: 3,
            cache_evictions: 2,
            cold_rebuilds: 1,
            cache_entries: 4,
            cache_bytes: 4096,
        })
    );

    // 3b. Delayed older sample_revision frames do not overwrite newer gauges, while a
    // newer sample_revision with decreased cache_entries/cache_bytes is accepted.
    let (stale_rev, stale_rev_marker) =
        start(&host, dir.path(), "wire-cache-stats-stale-rev", "stale-rev").await;
    stale_rev
        .describe(
            &Attempt::new("stale-rev-describe", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert_eq!(
        stale_rev.cache_stats(),
        Some(ObservedCacheStats {
            instance_id: stale_rev.manifest().instance_id.clone(),
            sample_revision: 6,
            cache_hits: 10,
            cache_misses: 3,
            cache_evictions: 2,
            cold_rebuilds: 1,
            cache_entries: 2,
            cache_bytes: 2048,
        })
    );

    // 4. Quarantined plugins expose is_stopped() == true and exact typed failure().
    let (bad_proto, proto_marker) =
        start(&host, dir.path(), "wire-progress-invalid", "bad-proto").await;
    assert!(
        bad_proto
            .describe(
                &Attempt::new("bad-proto", 1).unwrap(),
                DiscoverRequest {
                    target: "file-0".into(),
                    ..Default::default()
                },
                CALL_TIMEOUT,
            )
            .await
            .is_err()
    );
    assert!(bad_proto.is_stopped());
    assert!(bad_proto.failure().is_some_and(|err| err.is_protocol()));
    let _ = host.remove("bad-proto").await;

    let (bad_cleanup, cleanup_marker) =
        start(&host, dir.path(), "wire-cancel-error", "bad-cleanup").await;
    assert!(
        bad_cleanup
            .describe(
                &Attempt::new("bad-cleanup", 1).unwrap(),
                DiscoverRequest {
                    target: "file-0".into(),
                    ..Default::default()
                },
                CALL_TIMEOUT,
            )
            .await
            .is_err()
    );
    assert!(bad_cleanup.is_stopped());
    let cleanup_failure = bad_cleanup.failure().expect("sticky cleanup failure");
    assert!(cleanup_failure.has_cleanup());
    assert!(!cleanup_failure.is_protocol());
    let _ = host.remove("bad-cleanup").await;

    host.close().await.unwrap();
    for marker in [
        plain_marker,
        cached_marker,
        restarted_marker,
        reg_marker,
        stale_rev_marker,
        proto_marker,
        cleanup_marker,
    ] {
        assert_reaped(&marker);
    }
}

#[tokio::test]
async fn continuation_priority_k4_yields_to_short_fresh_read_and_drains_prior_window() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let gate_path = dir.path().join("frame.gate");
    let gate = tokio::net::UnixListener::bind(&gate_path).unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(1, 1).unwrap());
    let mut slots = host.file_slot_status();
    let marker = dir.path().join("slot-order.events");
    let mut spec = registration("slot-order", &marker, "slot-order");
    let Endpoint::Executable(exec) = &mut spec.endpoint else {
        unreachable!()
    };
    exec.env
        .insert("WEFT_FIXTURE_FRAME_GATE".into(), gate_path.into_os_string());
    let plugin = host.register(spec).await.unwrap();

    let range_req = |offset: u64| ReadRequest {
        offset,
        length: Some(1),
        ..read_request()
    };

    // Hold the single plugin slot with an active read paused at the frame gate.
    let mut holder = plugin
        .read(
            &Attempt::new("holder", 1).unwrap(),
            range_req(0),
            CALL_TIMEOUT,
        )
        .unwrap();
    let (mut holder_gate, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(holder_gate.read_u64().await.unwrap(), 1);

    // Queue each waiter in deterministic order synchronized by Host::file_slot_status(),
    // including a first-time non-zero-offset read() that must stay regular (not continuation).
    let mut cancel_c = plugin
        .read_continuation(
            &Attempt::new("cancel-cont", 1).unwrap(),
            range_req(50),
            CALL_TIMEOUT,
        )
        .unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 1 && s.queued_regular == 0),
    )
    .await
    .unwrap()
    .unwrap();

    let mut cancel_r = plugin
        .read(
            &Attempt::new("cancel-reg", 1).unwrap(),
            range_req(0),
            CALL_TIMEOUT,
        )
        .unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 1 && s.queued_regular == 1),
    )
    .await
    .unwrap()
    .unwrap();

    let fresh = plugin
        .read(
            &Attempt::new("fresh-job", 1).unwrap(),
            range_req(0),
            CALL_TIMEOUT,
        )
        .unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 1 && s.queued_regular == 2),
    )
    .await
    .unwrap()
    .unwrap();

    let range_fresh = plugin
        .read(
            &Attempt::new("range-fresh", 1).unwrap(),
            range_req(77),
            CALL_TIMEOUT,
        )
        .unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 1 && s.queued_regular == 3),
    )
    .await
    .unwrap()
    .unwrap();

    let mut continuations = Vec::new();
    for idx in 0..5u64 {
        let offset = (idx + 1) * 100;
        let stream = plugin
            .read_continuation(
                &Attempt::new(format!("cont-{idx}"), 1).unwrap(),
                range_req(offset),
                CALL_TIMEOUT,
            )
            .unwrap();
        let expected_cont = idx as usize + 2;
        tokio::time::timeout(
            CALL_TIMEOUT,
            slots.wait_for(|s| s.queued_continuations == expected_cont && s.queued_regular == 3),
        )
        .await
        .unwrap()
        .unwrap();
        continuations.push((offset, format!("cont-{idx}"), stream));
    }

    // Cancel both queued waiters before releasing the holder and verify removal.
    cancel_c.cancel_and_wait().await.unwrap();
    cancel_r.cancel_and_wait().await.unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 5 && s.queued_regular == 2),
    )
    .await
    .unwrap()
    .unwrap();

    // Release holder and wait for full cleanup drain.
    holder_gate.write_u8(1).await.unwrap();
    while holder.message().await.unwrap().is_some() {}
    holder.cancel_and_wait().await.unwrap();

    let mut streams: std::collections::HashMap<u64, (&'static str, weft_plugin_host::ReadStream)> =
        std::collections::HashMap::new();
    streams.insert(0, ("fresh-job", fresh));
    streams.insert(77, ("range-fresh", range_fresh));
    let names = ["cont-0", "cont-1", "cont-2", "cont-3", "cont-4"];
    for ((offset, _, stream), name) in continuations.into_iter().zip(names) {
        streams.insert(offset, (name, stream));
    }

    let mut observed_order = Vec::new();
    for _ in 0..7 {
        let (mut conn, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
            .await
            .unwrap()
            .unwrap();
        let end_offset = conn.read_u64().await.unwrap();
        let start_offset = end_offset - 1;
        let (name, mut stream) = streams.remove(&start_offset).expect("matching stream");
        observed_order.push(name);
        conn.write_u8(1).await.unwrap();
        while stream.message().await.unwrap().is_some() {}
        stream.cancel_and_wait().await.unwrap();
    }

    // Exact K = 4 continuation priority, then yield to fresh-job, then cont-4,
    // and finally the first-time offset > 0 regular read (which never jumped the queue).
    assert_eq!(
        observed_order,
        vec![
            "cont-0",
            "cont-1",
            "cont-2",
            "cont-3",
            "fresh-job",
            "cont-4",
            "range-fresh",
        ]
    );

    // Verify cancelled waiters never executed and every prior window finished
    // cleanup before the next window started.
    let lines = events(&marker);
    assert!(!lines.iter().any(|l| l.contains("cancel-cont")));
    assert!(!lines.iter().any(|l| l.contains("cancel-reg")));
    let full_order = [
        "holder",
        "cont-0",
        "cont-1",
        "cont-2",
        "cont-3",
        "fresh-job",
        "cont-4",
        "range-fresh",
    ];
    for pair in full_order.windows(2) {
        let prev_finish = lines
            .iter()
            .position(|l| l == &format!("finish:{}", pair[0]))
            .expect("prior window finish marker");
        let next_start = lines
            .iter()
            .position(|l| l.starts_with(&format!("read-start:{}:", pair[1])))
            .expect("next window start marker");
        assert!(
            prev_finish < next_start,
            "{} must finish cleanup before {} starts: {lines:?}",
            pair[0],
            pair[1]
        );
    }

    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn shared_global_slot_enforces_k4_yield_across_two_plugins() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let gate_path = dir.path().join("shared.gate");
    let gate = tokio::net::UnixListener::bind(&gate_path).unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(1, 1).unwrap());
    let mut slots = host.file_slot_status();

    let marker_a = dir.path().join("plugin-a.events");
    let mut spec_a = registration("slot-order", &marker_a, "plugin-a");
    let Endpoint::Executable(exec_a) = &mut spec_a.endpoint else {
        unreachable!()
    };
    exec_a.env.insert(
        "WEFT_FIXTURE_FRAME_GATE".into(),
        gate_path.clone().into_os_string(),
    );
    let plugin_a = host.register(spec_a).await.unwrap();

    let marker_b = dir.path().join("plugin-b.events");
    let mut spec_b = registration("slot-order", &marker_b, "plugin-b");
    let Endpoint::Executable(exec_b) = &mut spec_b.endpoint else {
        unreachable!()
    };
    exec_b
        .env
        .insert("WEFT_FIXTURE_FRAME_GATE".into(), gate_path.into_os_string());
    let plugin_b = host.register(spec_b).await.unwrap();

    let range_req = |offset: u64| ReadRequest {
        offset,
        length: Some(1),
        ..read_request()
    };

    // Hold the single shared global slot on plugin A.
    let mut holder = plugin_a
        .read(
            &Attempt::new("holder-a", 1).unwrap(),
            range_req(0),
            CALL_TIMEOUT,
        )
        .unwrap();
    let (mut holder_gate, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(holder_gate.read_u64().await.unwrap(), 1);

    // Queue a regular read on plugin A, a continuation on plugin B, and four continuations on A.
    let a_reg = plugin_a
        .read(
            &Attempt::new("a-reg", 1).unwrap(),
            range_req(10),
            CALL_TIMEOUT,
        )
        .unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 0 && s.queued_regular == 1),
    )
    .await
    .unwrap()
    .unwrap();

    let b_cont = plugin_b
        .read_continuation(
            &Attempt::new("b-cont", 1).unwrap(),
            range_req(20),
            CALL_TIMEOUT,
        )
        .unwrap();
    tokio::time::timeout(
        CALL_TIMEOUT,
        slots.wait_for(|s| s.queued_continuations == 1 && s.queued_regular == 1),
    )
    .await
    .unwrap()
    .unwrap();

    let mut a_conts = Vec::new();
    for idx in 0..4u64 {
        let offset = (idx + 1) * 100;
        let stream = plugin_a
            .read_continuation(
                &Attempt::new(format!("a-cont-{idx}"), 1).unwrap(),
                range_req(offset),
                CALL_TIMEOUT,
            )
            .unwrap();
        let expected_cont = idx as usize + 2;
        tokio::time::timeout(
            CALL_TIMEOUT,
            slots.wait_for(|s| s.queued_continuations == expected_cont && s.queued_regular == 1),
        )
        .await
        .unwrap()
        .unwrap();
        a_conts.push((offset, stream));
    }

    // Release holder and drain all 6 queued reads.
    holder_gate.write_u8(1).await.unwrap();
    while holder.message().await.unwrap().is_some() {}
    holder.cancel_and_wait().await.unwrap();

    let mut streams: std::collections::HashMap<u64, (&'static str, weft_plugin_host::ReadStream)> =
        std::collections::HashMap::new();
    streams.insert(10, ("a-reg", a_reg));
    streams.insert(20, ("b-cont", b_cont));
    for ((offset, stream), name) in a_conts
        .into_iter()
        .zip(["a-cont-0", "a-cont-1", "a-cont-2", "a-cont-3"])
    {
        streams.insert(offset, (name, stream));
    }

    let mut observed_order = Vec::new();
    for _ in 0..6 {
        let (mut conn, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
            .await
            .unwrap()
            .unwrap();
        let end_offset = conn.read_u64().await.unwrap();
        let start_offset = end_offset - 1;
        let (name, mut stream) = streams.remove(&start_offset).expect("matching stream");
        observed_order.push(name);
        conn.write_u8(1).await.unwrap();
        while stream.message().await.unwrap().is_some() {}
        stream.cancel_and_wait().await.unwrap();
    }

    // Across plugin B and plugin A combined, at most K = 4 consecutive continuations
    // run before the waiting fresh read `a-reg` is admitted.
    assert_eq!(
        observed_order,
        vec![
            "b-cont", "a-cont-0", "a-cont-1", "a-cont-2", "a-reg", "a-cont-3"
        ]
    );

    host.close().await.unwrap();
    assert_reaped(&marker_a);
    assert_reaped(&marker_b);
}
