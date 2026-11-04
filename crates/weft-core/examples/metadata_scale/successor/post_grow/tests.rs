//! In-memory contracts only. No database, process, fixture, or runtime receipts.
use super::*;

fn progress() -> Result<Value> {
    let initial = grow::advanced(&state7097()?, 0, 6)?;
    let edges = 10_000_000 - initial.edge_count;
    // Deliberately a mock batch count: expected state must use receipts, not a constant.
    let batches = 5_000;
    let state = grow::advanced(&initial, edges, batches)?;
    let before = grow::advanced(&initial, edges - 1, batches - 1)?;
    Ok(json!({"initial_state": initial, "last_state": state,
        "formula": {"target_edges": 10000000, "extra_edges": edges},
        "committed_extra_edges": edges, "committed_batches": batches,
        "complete": true, "normal_closed": true, "pending": null,
        "last": {"start": edges - 1, "end": edges, "before": before,
            "receipt": {"applied": true, "durable": true, "duplicate": false,
                "sequence": state.head}}}))
}

#[test]
fn fixed_phase_scope_and_formal_samples() -> Result<()> {
    for (name, step, phase, formal) in [
        ("08-grown-plan", Step::Plan, "plan", false),
        ("09-grown-view", Step::View, "view-probe", true),
        ("10-grown-grow-duplicate", Step::Duplicate, "grow", false),
        ("11-grown-probe-duplicate", Step::Probe, "probe", false),
        ("12-grown-matrix", Step::Matrix, "sample", true),
        ("13a-rebuild-only", Step::Rebuild, "audit", false),
        ("13b-sync-only", Step::Sync, "audit", false),
        ("14-source-reopen", Step::Reopen, "reopen", false),
    ] {
        assert_eq!(serde_json::from_value::<Step>(json!(name))?, step);
        assert_eq!(serde_json::to_value(step)?, json!(name));
        assert_eq!((step.phase(), step.formal()), (phase, formal));
    }
    assert!(serde_json::from_value::<Step>(json!("audit")).is_err());
    assert_eq!(serde_json::to_value(Action::PostGrow)?, json!("post-grow"));
    Ok(())
}

#[test]
fn post_flags_cannot_leak_to_fresh_resume_repeat_or_grow() -> Result<()> {
    for action in [Action::Fresh, Action::Resume, Action::Repeat, Action::Grow] {
        assert!(
            parse(
                action,
                &mut BTreeMap::from([("--step".into(), "08-grown-plan".into())])
            )
            .is_err()
        );
    }
    assert!(parse(Action::PostGrow, &mut BTreeMap::new()).is_err());
    assert!(
        parse(
            Action::PostGrow,
            &mut BTreeMap::from([("--step".into(), "12-grown-matrix".into())])
        )
        .is_err()
    );
    assert!(
        parse(
            Action::PostGrow,
            &mut BTreeMap::from([
                ("--step".into(), "08-grown-plan".into()),
                ("--case".into(), "all".into())
            ])
        )
        .is_err()
    );
    assert_eq!(
        parse(
            Action::PostGrow,
            &mut BTreeMap::from([
                ("--step".into(), "12-grown-matrix".into()),
                ("--case".into(), "all".into())
            ])
        )?,
        (Some(Step::Matrix), Some("all".into()))
    );
    Ok(())
}

#[test]
fn complete_state_is_derived_from_actual_counts_without_refreshing_7103() -> Result<()> {
    let initial = grow::advanced(&state7097()?, 0, 6)?;
    let p = progress()?;
    let grown = complete_state(&p, &initial)?;
    assert_eq!(
        (grown.head, grown.change_head, grown.edge_count),
        (12103, 12103, 10000000)
    );
    assert_eq!(grown.applied_version[0].counter, 5933);
    assert_eq!(grown.applied_version[1], initial.applied_version[1]);
    assert_eq!(
        (grown.item_count, grown.key, grown.peer_id, grown.epoch),
        (
            initial.item_count,
            initial.key.clone(),
            initial.peer_id,
            initial.epoch.clone()
        )
    );
    for (key, value) in [
        ("complete", json!(false)),
        ("normal_closed", json!(false)),
        ("pending", json!({})),
        ("committed_batches", json!(5001)),
        ("committed_extra_edges", json!(4713354)),
    ] {
        let mut changed = p.clone();
        changed[key] = value;
        assert!(complete_state(&changed, &initial).is_err(), "{key}");
    }
    for key in ["durable", "applied"] {
        let mut changed = p.clone();
        changed["last"]["receipt"][key] = json!(false);
        assert!(complete_state(&changed, &initial).is_err());
    }
    let mut changed = p;
    changed["last"]["receipt"]["duplicate"] = json!(true);
    assert!(complete_state(&changed, &initial).is_err());
    Ok(())
}

#[test]
fn ordered_matrix_has_no_skips_repeats_or_early_final_audit() {
    let owned: Vec<_> = (0..37).map(|i| format!("mock-case-{i}")).collect();
    let cases: Vec<_> = owned.iter().map(String::as_str).collect();
    assert!(ordered(Some(Step::Plan), None, "grow", None, None, &cases));
    assert!(ordered(None, None, "grow", None, None, &cases));
    assert!(ordered(
        Some(Step::Plan),
        None,
        "repeat",
        None,
        None,
        &cases
    ));
    assert!(!ordered(
        Some(Step::Plan),
        None,
        "fresh",
        None,
        None,
        &cases
    ));
    for (next, prior) in [
        (Step::View, Step::Plan),
        (Step::Duplicate, Step::View),
        (Step::Probe, Step::Duplicate),
        (Step::Sync, Step::Rebuild),
        (Step::Reopen, Step::Sync),
    ] {
        assert!(ordered(
            Some(next),
            None,
            "post-grow",
            Some(prior),
            None,
            &cases
        ));
        assert!(!ordered(
            Some(next),
            None,
            "post-grow",
            Some(next),
            None,
            &cases
        ));
    }
    for (i, case) in cases.iter().enumerate() {
        let prior = if i == 0 { Step::Probe } else { Step::Matrix };
        let prior_case = i.checked_sub(1).map(|n| cases[n]);
        assert!(ordered(
            Some(Step::Matrix),
            Some(case),
            "post-grow",
            Some(prior),
            prior_case,
            &cases
        ));
        assert!(!ordered(
            Some(Step::Matrix),
            Some(case),
            "post-grow",
            Some(Step::Matrix),
            Some(case),
            &cases
        ));
    }
    assert!(!ordered(
        Some(Step::Rebuild),
        None,
        "post-grow",
        Some(Step::Matrix),
        Some(cases[35]),
        &cases
    ));
    assert!(ordered(
        Some(Step::Rebuild),
        None,
        "post-grow",
        Some(Step::Matrix),
        Some(cases[36]),
        &cases
    ));
}

fn closed() -> Value {
    json!({"status": "passed", "phase": "audit", "process": {"exit_code": 0},
        "collector_exit_code": 0, "shutdown_errors": [], "timeout_seconds": 7200,
        "measurement": {"status": "passed", "error": null, "resources": {
            "store_closed": true, "identity_map_closed": true, "close_error": null,
            "map_close_error": null, "growth_close_error": null, "views_close_error": null,
            "growth_manifest_closed": null, "views_manifest_closed": null}}})
}

#[test]
fn failure_missing_close_or_expanded_window_cannot_admit_postgrow() {
    let r = closed();
    assert!(native_closed(&r));
    for (key, value) in [
        ("status", json!("failed")),
        ("collector_exit_code", json!(1)),
        ("timeout_seconds", json!(7201)),
        ("shutdown_errors", json!(["mock error"])),
    ] {
        let mut changed = r.clone();
        changed[key] = value;
        assert!(!native_closed(&changed));
    }
    let mut changed = r.clone();
    changed["measurement"]["resources"]["identity_map_closed"] = json!(false);
    assert!(!native_closed(&changed));
    changed = r;
    changed["phase"] = json!("grow");
    assert!(!native_closed(&changed));
    changed["measurement"]["resources"]["growth_manifest_closed"] = json!(true);
    assert!(native_closed(&changed));
}

fn mock_anchor(name: &str) -> Anchor {
    Anchor {
        path: PathBuf::from(format!("/mock/{name}")),
        sha256: "a".repeat(64),
    }
}

fn mock_invocation() -> Result<Invocation> {
    // None of these in-memory anchors is written or offered as runtime evidence.
    let reference = mock_anchor("not-a-runtime-receipt");
    let origin = serde_json::from_value(json!({
        "seed_report": reference, "seed_measurement": reference, "build_report": reference,
        "executable_sha256": OLD_EXECUTABLE, "fixture_sha256": "b".repeat(64),
        "input_fingerprint": "mock", "identity_blake3": "mock", "root": "/mock/data",
        "count": 1000000, "seed": "metadata-graph-v2", "batch_size": 1024,
        "command_byte_budget": 4194304, "command_mutation_budget": 1024,
        "formula_id": "metadata-query-growth-v1", "formula_sha256": HISTORICAL_GROW_FORMULA,
        "boundary_version": "grow-v1-deciles-v1", "seed_state": state7097()?,
        "transfer": {"report": reference, "binding": reference, "expected_source": reference,
            "database": "/mock/data/library.sqlite", "replica_seed_state": state7097()?}, "views": null
    }))?;
    let input = Input {
        format: 1,
        kind: HISTORICAL_KIND.into(),
        attempt_id: "mock-attempt".into(),
        historical_origin: origin,
        recovery: reference.clone(),
        failed_first_report: reference.clone(),
        failed_first_chain: reference.clone(),
        execution_build: reference.clone(),
        historical_sources: BTreeMap::new(),
        historical_witnesses: BTreeMap::new(),
        d_query: vec![],
        d_harness: vec![],
    };
    let (program, parent) = super::super::parent::test_fixture(&input);
    Ok(Invocation {
        continuation: None,
        input_anchor: reference.clone(),
        input,
        source: Source::Settled { program, parent },
        action: Action::PostGrow,
        predecessor: Some(mock_anchor("mock13b")),
        post_step: Some(Step::Reopen),
        formal_case: None,
    })
}

#[test]
fn only_proven_same_attempt_sync_advances_marker_for_step14() -> Result<()> {
    let invocation = mock_invocation()?;
    let initial = grow::advanced(&state7097()?, 0, 6)?;
    let historical = mock_anchor("sync/raw-sync.json");
    let current = Anchor {
        sha256: "c".repeat(64),
        ..historical.clone()
    };
    let p = progress()?;
    let state = p["last_state"].clone();
    let marker = json!({"source_epoch": state["epoch"], "input_fingerprint": "mock", "through": state["head"]});
    let old_marker =
        json!({"source_epoch": state["epoch"], "input_fingerprint": "mock", "through": 6172});
    let old_record =
        json!({"sha256": historical.sha256, "value": old_marker, "allocated_bytes": 4096});
    let recovery = json!({"configuration": {"replica_root": "/mock/sync"},
        "measurement": {"input": {"input_fingerprint": "mock"}},
        "files_after": {"sync/raw-sync.json": old_record}});
    let mut report = closed();
    report["successor_input"] = json!(invocation.input_anchor);
    report["step"] = json!("13b-sync-only");
    report["files_before"] = json!({"sync/raw-sync.json": old_record, FILES[3]: {"progress": p, "allocated_bytes": 4096}});
    report["files_after"] = report["files_before"].clone();
    report["files_after"]["sync/raw-sync.json"] =
        json!({"sha256": current.sha256, "value": marker});
    report["measurement"]["successor"] = json!({"input": invocation.input_anchor,
        "execution_build": invocation.input.execution_build, "attempt_id": invocation.input.attempt_id,
        "action": "post-grow", "post_step": "13b-sync-only", "expected_grown": state});
    report["measurement"]["result"] = json!({"state": state, "raw_sync": {
        "mode": "catch-up", "target_reused": true,
        "source_database": "/mock/data/library.sqlite", "target_database": "/mock/sync/graph.sqlite3",
        "transfer": {"status": "passed", "target_closed": true, "error": null, "close_error": null,
            "result": {"full": {"source_state": state, "from": 6172, "through": state["head"]},
                "incremental": {"source_state": state, "from": state["head"], "through": state["head"]},
                "source_edit": {"duplicate": true, "receipt": {"duplicate": true},
                    "expected_state_delta": 0, "state_before": state, "state_after": state},
                "full_index_counts_equal": true, "incremental_index_counts_equal": true, "nested_converged": true}},
        "replica_reopen": {"status": "passed", "closed": true, "error": null, "close_error": null,
            "result": {"index_counts_equal": true}}}});
    check_sync_advance(
        &invocation,
        &recovery,
        &historical,
        &report,
        &current,
        &marker,
        &initial,
    )?;
    report["files_before"]["sync/raw-sync.json"]["allocated_bytes"] = json!(0);
    report["files_after"][FILES[3]]["allocated_bytes"] = json!(8192);
    check_sync_advance(
        &invocation,
        &recovery,
        &historical,
        &report,
        &current,
        &marker,
        &initial,
    )?;
    for pointer in [
        "/measurement/result/raw_sync/transfer/target_closed",
        "/measurement/result/raw_sync/replica_reopen/closed",
        "/measurement/result/raw_sync/transfer/result/source_edit/receipt/duplicate",
    ] {
        let mut changed = report.clone();
        *changed.pointer_mut(pointer).unwrap() = json!(false);
        assert!(
            check_sync_advance(
                &invocation,
                &recovery,
                &historical,
                &changed,
                &current,
                &marker,
                &initial
            )
            .is_err()
        );
    }
    let mut changed = report.clone();
    changed["measurement"]["successor"]["attempt_id"] = json!("another-mock-attempt");
    assert!(
        check_sync_advance(
            &invocation,
            &recovery,
            &historical,
            &changed,
            &current,
            &marker,
            &initial
        )
        .is_err()
    );
    let mut changed = report;
    changed["files_before"]["sync/raw-sync.json"]["sha256"] = json!(current.sha256);
    assert!(
        check_sync_advance(
            &invocation,
            &recovery,
            &historical,
            &changed,
            &current,
            &marker,
            &initial
        )
        .is_err()
    );
    let mut wrong_marker = marker;
    wrong_marker["through"] = json!(999999);
    assert!(
        check_sync_advance(
            &invocation,
            &recovery,
            &historical,
            &changed,
            &current,
            &wrong_marker,
            &initial
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn allocation_observation_is_only_a_fixed_top_level_exception() {
    let record = json!({"allocated_bytes": 4096, "inode": 7, "sha256": "mock",
        "value": {"allocated_bytes": 19}});
    let mut other = record.clone();
    other["allocated_bytes"] = json!(0);
    assert!(same_physical_record(&record, &other));
    for bad in [
        Value::Null,
        json!(false),
        json!(-1),
        json!(1.5),
        json!("4096"),
    ] {
        other["allocated_bytes"] = bad;
        assert!(!same_physical_record(&record, &other));
    }
    other.as_object_mut().unwrap().remove("allocated_bytes");
    assert!(!same_physical_record(&record, &other));
    other = record.clone();
    other["value"]["allocated_bytes"] = json!(20);
    assert!(!same_physical_record(&record, &other));
    other = record.clone();
    other["inode"] = json!(8);
    assert!(!same_physical_record(&record, &other));
}
