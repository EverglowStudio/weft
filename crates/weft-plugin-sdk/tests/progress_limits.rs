use weft_plugin_sdk::*;

fn value() -> Progress {
    Progress {
        stage_instance: 1,
        phase: ProgressPhase::SourceDownload.into(),
        unit: ProgressUnit::Bytes.into(),
        completed: 1,
        total: Some(2),
        total_kind: ProgressTotalKind::Exact.into(),
        stage_state: ProgressStageState::Running.into(),
        ..Default::default()
    }
}

#[test]
fn counters_require_new_stage_for_denominator_units_or_estimate_withdrawal() {
    let mut validator = ProgressValidator::default();
    validator.accept(&value()).unwrap();
    for bad in [
        Progress {
            total: Some(3),
            ..value()
        },
        Progress {
            completed: 0,
            ..value()
        },
        Progress {
            unit: ProgressUnit::Items.into(),
            ..value()
        },
        Progress {
            phase: ProgressPhase::Remux.into(),
            ..value()
        },
        Progress {
            total: None,
            total_kind: ProgressTotalKind::Unknown.into(),
            ..value()
        },
        Progress {
            phase: 999.into(),
            ..value()
        },
        Progress {
            stage_instance: MAX_PROGRESS_STAGES + 1,
            ..value()
        },
        Progress {
            completed: 3,
            total_kind: ProgressTotalKind::Estimated.into(),
            ..value()
        },
    ] {
        assert!(validator.accept(&bad).is_err());
    }
    validator
        .accept(&Progress {
            stage_instance: 2,
            completed: 3,
            total: None,
            total_kind: ProgressTotalKind::Unknown.into(),
            ..value()
        })
        .unwrap();
    assert!(validator.accept(&value()).is_err());
    let finished = Progress {
        stage_instance: 2,
        completed: 3,
        total: None,
        total_kind: ProgressTotalKind::Unknown.into(),
        stage_state: ProgressStageState::Finished.into(),
        ..value()
    };
    validator.accept(&finished).unwrap();
    assert!(
        validator
            .accept(&Progress {
                completed: 4,
                ..finished.clone()
            })
            .is_err()
    );
    assert!(
        validator
            .accept(&Progress {
                stage_state: ProgressStageState::Running.into(),
                ..finished
            })
            .is_err()
    );
}

#[test]
fn progress_terminal_and_binding_are_distinct_bounded_identity_frames() {
    let invocation = Invocation {
        request_id: "progress".into(),
        attempt: 1,
        lease_id: 1,
        instance_id: "instance".into(),
        ..Default::default()
    };
    let binding = ProgressFrame {
        invocation: Some(invocation.clone()).into(),
        ..Default::default()
    };
    check_progress_frame(&binding, &invocation).unwrap();
    let terminal = ProgressFrame {
        sequence: 7,
        finished: true,
        ..binding.clone()
    };
    check_progress_frame(&terminal, &invocation).unwrap();
    assert!(
        check_progress_frame(
            &ProgressFrame {
                sequence: 7,
                ..binding.clone()
            },
            &invocation
        )
        .is_err()
    );
    assert!(
        check_progress_frame(
            &ProgressFrame {
                progress: Some(value()).into(),
                ..terminal
            },
            &invocation
        )
        .is_err()
    );
    let mut wrong = invocation.clone();
    wrong.lease_id += 1;
    assert!(check_progress_frame(&binding, &wrong).is_err());
    let huge = Invocation {
        request_id: "a".repeat(MAX_PROGRESS_BYTES),
        ..invocation
    };
    assert_eq!(
        check_progress_frame(
            &ProgressFrame {
                invocation: Some(huge.clone()).into(),
                ..Default::default()
            },
            &huge
        )
        .unwrap_err()
        .code,
        ErrorCode::ResourceExhausted
    );
}

#[cfg(unix)]
#[test]
fn reporter_limits_stages_and_reports_only_latest_without_a_reader() {
    let reporter = ProgressReporter::new(Invocation {
        request_id: "reporter".into(),
        attempt: 1,
        lease_id: 1,
        instance_id: "instance".into(),
        ..Default::default()
    })
    .unwrap();
    for expected in 1..=MAX_PROGRESS_STAGES {
        assert_eq!(
            reporter
                .begin(
                    ProgressPhase::Probe,
                    ProgressUnit::None,
                    None,
                    ProgressTotalKind::Unknown
                )
                .unwrap(),
            expected
        );
    }
    assert_eq!(
        reporter.latest().unwrap().stage_instance,
        MAX_PROGRESS_STAGES
    );
    assert_eq!(
        reporter
            .begin(
                ProgressPhase::Probe,
                ProgressUnit::None,
                None,
                ProgressTotalKind::Unknown
            )
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
}

#[test]
fn cache_stats_is_additive_v4_optional_and_bounded_on_progress_frames() {
    use buffa::Message;

    assert_eq!(PROTOCOL_VERSION, 4);
    let invocation = Invocation {
        request_id: "cache-stats".into(),
        attempt: 1,
        lease_id: 1,
        instance_id: "instance-v4".into(),
        ..Default::default()
    };

    // Absent cache_stats stays None across wire roundtrip.
    let absent = ProgressFrame {
        invocation: Some(invocation.clone()).into(),
        sequence: 1,
        finished: true,
        ..Default::default()
    };
    check_progress_frame(&absent, &invocation).unwrap();
    let decoded = ProgressFrame::decode_from_slice(&absent.encode_to_vec()).unwrap();
    assert!(decoded.cache_stats.as_option().is_none());

    // Explicit all-zero CacheStats remains Some(...) across wire roundtrip (distinct from None).
    let zero = ProgressFrame {
        invocation: Some(invocation.clone()).into(),
        cache_stats: Some(CacheStats::default()).into(),
        ..Default::default()
    };
    check_progress_frame(&zero, &invocation).unwrap();
    let decoded = ProgressFrame::decode_from_slice(&zero.encode_to_vec()).unwrap();
    assert_eq!(
        decoded.cache_stats.as_option(),
        Some(&CacheStats::default())
    );

    // Nonzero CacheStats on binding, progress, and terminal frames all validate and roundtrip.
    let stats = CacheStats {
        cache_hits: 11,
        cache_misses: 3,
        cache_evictions: 1,
        cold_rebuilds: 0,
        cache_entries: 4,
        cache_bytes: 512 * 1024 * 1024,
        sample_revision: 7,
        ..Default::default()
    };
    for frame in [
        ProgressFrame {
            invocation: Some(invocation.clone()).into(),
            cache_stats: Some(stats.clone()).into(),
            ..Default::default()
        },
        ProgressFrame {
            invocation: Some(invocation.clone()).into(),
            sequence: 1,
            progress: Some(value()).into(),
            cache_stats: Some(stats.clone()).into(),
            ..Default::default()
        },
        ProgressFrame {
            invocation: Some(invocation.clone()).into(),
            sequence: 2,
            finished: true,
            cache_stats: Some(stats.clone()).into(),
            ..Default::default()
        },
    ] {
        check_progress_frame(&frame, &invocation).unwrap();
        let decoded = ProgressFrame::decode_from_slice(&frame.encode_to_vec()).unwrap();
        assert_eq!(decoded.cache_stats.as_option(), Some(&stats));
    }

    // Invalid frame combinations are still rejected when cache_stats is present.
    assert_eq!(
        check_progress_frame(
            &ProgressFrame {
                invocation: Some(invocation.clone()).into(),
                sequence: 1,
                cache_stats: Some(stats).into(),
                ..Default::default()
            },
            &invocation
        )
        .unwrap_err()
        .code,
        ErrorCode::DataLoss
    );
}
