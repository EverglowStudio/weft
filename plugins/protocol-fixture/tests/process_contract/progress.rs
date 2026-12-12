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

async fn gated_reader(host: &Host, dir: &Path, gate: &Path, id: &str) -> (PluginHandle, PathBuf) {
    let marker = dir.join(format!("{id}.events"));
    let mut spec = registration("slot-order", &marker, id);
    let Endpoint::Executable(exec) = &mut spec.endpoint else {
        unreachable!()
    };
    exec.env.insert(
        "WEFT_FIXTURE_FRAME_GATE".into(),
        gate.as_os_str().to_owned(),
    );
    exec.env
        .insert("WEFT_FIXTURE_CHUNK_BYTES".into(), "1".into());
    (host.register(spec).await.unwrap(), marker)
}

async fn advance_host(by: Duration) {
    // Resume before waiting for child I/O so Tokio cannot auto-advance over it.
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

#[tokio::test]
async fn read_bytes_extend_one_lease_across_deadlines_and_credit_windows() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read.gate");
    let gate = tokio::net::UnixListener::bind(&path).unwrap();
    let host = Host::new();
    let (plugin, marker) = gated_reader(&host, dir.path(), &path, "long").await;
    let (sink, progress) = ProgressSink::channel();
    let attempt = Attempt::new("long", 1).unwrap().with_progress(sink);
    let mut read = plugin
        .read_when_ready(
            &attempt,
            ReadRequest {
                length: Some(12),
                ..read_request()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    let (mut conn, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    for offset in 0..12 {
        assert_eq!(
            tokio::time::timeout(CALL_TIMEOUT, conn.read_u64())
                .await
                .unwrap()
                .unwrap(),
            offset + 1
        );
        advance_host(Duration::from_secs(2)).await;
        conn.write_u8(1).await.unwrap();
        let frame = read.message().await.unwrap().unwrap();
        assert_eq!(frame.offset, offset);
        assert_eq!(frame.data, [offset as u8]);
    }
    assert!(read.message().await.unwrap().unwrap().progress.is_set());
    assert!(read.message().await.unwrap().unwrap().complete);
    assert!(read.message().await.unwrap().is_none());
    assert!(matches!(
        progress.latest().availability,
        ProgressAvailability::Available
    ));
    assert!(progress.latest().finished);
    assert_eq!(events(&marker).iter().filter(|s| *s == "read").count(), 1);
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn stalled_read_releases_slot_without_consumer_polling() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(1, 1).unwrap());
    let mut slots = host.file_slot_status();
    let (plugin, marker) = start(&host, dir.path(), "stream-stall", "stall").await;
    let mut read = plugin
        .read(
            &Attempt::new("stall", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    assert!(!read.message().await.unwrap().unwrap().data.is_empty());
    advance_host(CALL_TIMEOUT).await;
    tokio::time::timeout(CALL_TIMEOUT, slots.wait_for(|s| s.active == 0))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(read.message().await, Err(Error::Timeout)));
    assert!(matches!(read.cancel_and_wait().await, Err(Error::Timeout)));
    assert!(events(&marker).iter().any(|s| s == "read-cancelled"));
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn reads_keep_fifo_across_plugins_and_drop_cancelled_waiters() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("slot.gate");
    let gate = tokio::net::UnixListener::bind(&path).unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(1, 1).unwrap());
    let mut slots = host.file_slot_status();
    let (a, marker_a) = gated_reader(&host, dir.path(), &path, "a").await;
    let (b, marker_b) = gated_reader(&host, dir.path(), &path, "b").await;
    let enqueue = |plugin: &PluginHandle, name, offset| {
        plugin
            .read(
                &Attempt::new(name, 1).unwrap(),
                ReadRequest {
                    offset,
                    length: Some(1),
                    ..read_request()
                },
                CALL_TIMEOUT,
            )
            .unwrap()
    };
    let mut holder = enqueue(&a, "holder", 0);
    let (mut conn, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(conn.read_u64().await.unwrap(), 1);
    let mut cancelled = enqueue(&a, "cancelled", 1);
    let mut waiting = Vec::new();
    for (queued, (plugin, name, offset)) in
        [(&a, "first", 10), (&b, "second", 20), (&a, "third", 0)]
            .into_iter()
            .enumerate()
    {
        tokio::time::timeout(CALL_TIMEOUT, slots.wait_for(|s| s.queued == queued + 1))
            .await
            .unwrap()
            .unwrap();
        waiting.push((offset, enqueue(plugin, name, offset)));
    }
    tokio::time::timeout(CALL_TIMEOUT, slots.wait_for(|s| s.queued == 4))
        .await
        .unwrap()
        .unwrap();
    cancelled.cancel_and_wait().await.unwrap();
    assert_eq!(slots.borrow().queued, 3);
    holder.cancel_and_wait().await.unwrap();
    for (offset, mut read) in waiting {
        let (mut conn, _) = tokio::time::timeout(CALL_TIMEOUT, gate.accept())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(conn.read_u64().await.unwrap(), offset + 1);
        conn.write_u8(1).await.unwrap();
        assert_eq!(read.message().await.unwrap().unwrap().data, [offset as u8]);
        while read.message().await.unwrap().is_some() {}
    }
    let lines = events(&marker_a);
    assert!(!lines.iter().any(|l| l.contains("read-start:cancelled:")));
    assert!(
        lines.iter().position(|l| l == "finish:holder").unwrap()
            < lines
                .iter()
                .position(|l| l == "read-start:first:10")
                .unwrap()
    );
    assert_eq!(slots.borrow().active, 0);
    host.close().await.unwrap();
    assert_reaped(&marker_a);
    assert_reaped(&marker_b);
}

#[tokio::test]
async fn read_progress_observation_and_ack_cannot_extend_an_idle_lease() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "wire-progress-read-idle", "idle").await;
    let mut read = plugin
        .read(
            &Attempt::new("idle", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    assert_eq!(read.message().await.unwrap().unwrap().progress.completed, 1);
    advance_host(Duration::from_secs(3)).await;
    // The ACK releases both a second Read progress frame and an Observe update.
    assert_eq!(read.message().await.unwrap().unwrap().progress.completed, 2);
    advance_host(Duration::from_secs(3)).await;
    let outcome = tokio::time::timeout(Duration::from_secs(1), read.message())
        .await
        .unwrap();
    assert!(matches!(outcome, Err(Error::Timeout)));
    assert!(matches!(read.cancel_and_wait().await, Err(Error::Timeout)));
    assert!(events(&marker).iter().any(|s| s == "cancel"));
    host.close().await.unwrap();
    assert_reaped(&marker);
}
