//! Pure mock identity/duplicate contracts; no files, Store, or build is opened.
use super::*;

#[test]
fn explicit_format_and_one_stopped_parent_do_not_accept_old_cli_or_extra_fields() -> Result<()> {
    let (mut program, _) = test_fixture(&super::super::tests::input()?);
    identity(&program)?;
    for action in [
        Action::Fresh,
        Action::Resume,
        Action::Repeat,
        Action::Grow,
        Action::PostGrow,
    ] {
        // Rejected before resolving any mock path.
        assert!(resolve(&program, action).is_err());
    }
    let mut raw = json!(program);
    raw["automatic_retry"] = json!(true);
    assert!(serde_json::from_value::<Program>(raw).is_err());
    program.format = 1;
    assert!(identity(&program).is_err());
    program.format = 2;
    program.kind = HISTORICAL_KIND.into();
    assert!(identity(&program).is_err());
    Ok(())
}

#[test]
fn stopped_saved_evidence_requires_all_six_real_same_receipts_and_release() -> Result<()> {
    let applied: Vec<_> = (0..6)
        .map(|index| {
            json!({"result": {"receipt": {
        "durable": true, "applied": true, "duplicate": false,
        "batch_id": format!("mock-{index}"), "sequence": index + 1}}})
        })
        .collect();
    let proofs: Vec<_> = applied
        .iter()
        .map(|row| {
            let mut receipt = row["result"]["receipt"].clone();
            receipt["duplicate"] = json!(true);
            json!({"receipt": receipt, "state_unchanged": true})
        })
        .collect();
    let raw = json!({"applied": applied, "evidence": {"status": "passed", "resumed": false,
        "release": {"released": true, "released_token_rejected": true}, "duplicate_proofs": proofs}});
    original_duplicates(&raw)?;
    for (pointer, value) in [
        ("/evidence/release/released", json!(false)),
        ("/evidence/resumed", json!(true)),
        (
            "/evidence/duplicate_proofs/0/receipt/duplicate",
            json!(false),
        ),
        (
            "/evidence/duplicate_proofs/0/receipt/batch_id",
            json!("other-command"),
        ),
        ("/evidence/duplicate_proofs/0/state_unchanged", json!(false)),
    ] {
        let mut changed = raw.clone();
        *changed.pointer_mut(pointer).unwrap() = value;
        assert!(original_duplicates(&changed).is_err(), "{pointer}");
    }
    Ok(())
}

#[test]
fn witness_namespaces_do_not_reuse_stopped_root_or_another_attempt() {
    let root = Path::new("/mock/data");
    let settle = witness_root(root, "settlement");
    let fresh = witness_root(root, "fresh");
    assert_eq!(settle, root.join("million-successor-attempts/settlement"));
    assert_ne!(settle, fresh);
    for name in FILES {
        assert_ne!(settle.join(name), root.join(name));
        assert_ne!(settle.join(name), fresh.join(name));
    }
    assert!(view_action_allowed(Action::SettleOnly, true, true));
    assert!(!view_action_allowed(Action::SettleOnly, false, false));
    assert!(!view_action_allowed(Action::SettleOnly, true, false));
}

#[test]
fn second_stop_uses_its_actual_collector_and_preserves_unknown_close() -> Result<()> {
    let (_, bound) = test_fixture(&super::super::tests::input()?);
    let input = &bound.stopped.input_anchor;
    let root = Path::new("/mock/data");
    let report = json!({"successor_input": input, "phase": "view-probe", "status": "failed",
        "process": {"exit_code": -15}, "collector_exit_code": 143, "measurement": null,
        "closure": {"normal_close": null}, "finished": "mock-terminal", "predecessor": null,
        "formal_view": null, "configuration": {"data_root": root}});
    terminal_stop(&report, input, root, 143)?;
    assert!(terminal_stop(&report, input, root, 1).is_err());
    for (pointer, value) in [
        ("/collector_exit_code", json!(1)),
        ("/status", json!("passed")),
        ("/process/exit_code", json!(0)),
        ("/measurement", json!({"status": "passed"})),
        ("/closure/normal_close", json!(true)),
        ("/predecessor", json!({"path": "/mock/another"})),
    ] {
        let mut changed = report.clone();
        *changed.pointer_mut(pointer).unwrap() = value;
        assert!(
            terminal_stop(&changed, input, root, 143).is_err(),
            "{pointer}"
        );
    }
    Ok(())
}

#[test]
fn history_is_one_explicit_closed_settlement_not_recursive_parent_resolution() -> Result<()> {
    let (program, bound) = test_fixture(&super::super::tests::input()?);
    let (_, _, _, history) = second_parent(&program.parent)?;
    let mut stopped = program.clone();
    stopped.parent = Parent::SettledView {
        input: history.input.clone(),
        report: history.report.clone(),
    };
    let mut historical = program.clone();
    historical.parent = Parent::StoppedView {
        input: bound.historical_stop.input_anchor.clone(),
        report: bound.historical_stop.report_anchor.clone(),
        sources: BTreeMap::new(),
    };
    history_link(&stopped, history, &historical)?;
    let mut other = history.clone();
    other.report.sha256 = "b".repeat(64);
    assert!(history_link(&stopped, &other, &historical).is_err());
    historical.parent = program.parent.clone();
    assert!(history_link(&stopped, history, &historical).is_err());
    assert!(second_parent(&stopped.parent).is_err());
    let legacy = Parent::StoppedView {
        input: history.input.clone(),
        report: history.report.clone(),
        sources: BTreeMap::new(),
    };
    assert!(second_parent(&legacy).is_err());
    let mut value = json!(program);
    value["parent"]["history"]["next"] = json!({});
    assert!(serde_json::from_value::<Program>(value).is_err());
    Ok(())
}

#[test]
fn every_new_attempt_is_distinct_from_both_stops_and_both_settlements() -> Result<()> {
    let names = [
        "current",
        "original-stop",
        "second-stop",
        "historical-settlement",
        "parent-settlement",
    ];
    unique_attempts(&names)?;
    for i in 1..names.len() {
        let mut changed = names;
        changed[0] = changed[i];
        assert!(unique_attempts(&changed).is_err());
    }
    let (_, mut bound) = test_fixture(&super::super::tests::input()?);
    bound.historical_stop.report = json!({"files_after": {FILES[1]: {"progress": {"evidence": {
        "input": {"retention_id": "old-first"}}}}}});
    bound.stopped.report = json!({"files_after": {FILES[1]: {"progress": {"evidence": {
        "input": {"retention_id": "old-second"}}}}}});
    assert!(historical_retention(&bound, "old-first"));
    assert!(historical_retention(&bound, "old-second"));
    assert!(!historical_retention(&bound, "new-owner"));
    Ok(())
}

fn mock_cycle(state: &ItemSpaceState, attempt: &str, input: &Anchor) -> Result<(Value, Value)> {
    use weft_storage::items::ItemMutation;
    let initial = state.clone();
    let mut state = state.clone();
    let mut applied: Vec<view_input::Applied> = vec![];
    for index in 0..6 {
        let name = format!("million-query-successor-v1-{attempt}-{index}");
        let mutations: Vec<ItemMutation> = serde_json::from_value(json!([{
            "op": "edit_properties", "item": {"id": "mock-item"}, "mutations": [{
                "op": "map_set", "path": [{"key": "nested"}], "key": "vq_visible",
                "value": {"kind": "json", "value": index < 3}}]}]))?;
        let payload =
            serde_json::to_vec(&(space(), &name, Some(&state.applied_version), &mutations))?;
        let next = grow::advanced(&state, 0, 1)?;
        applied.push(serde_json::from_value(json!({"command": {"name": name, "before": state,
            "end": index + 1, "mutations": mutations, "command_bytes": payload.len(),
            "payload_sha256": format!("{:x}", Sha256::digest(payload))},
            "result": {"state": next, "receipt": {"durable": true, "applied": true, "duplicate": false,
                "batch_id": format!("mock-{attempt}-{index}"), "sequence": next.head},
                "created_items": {}, "created_edges": {}}}))?);
        state = next;
    }
    let binding = json!({"format": 1, "formula_id": "mock", "formula_sha256": "a".repeat(64),
        "fixture_sha256": "b".repeat(64), "input_fingerprint": "mock", "identity_blake3": "mock",
        "count": 1000000, "batch": 1024, "transfer_origin": null});
    let raw = json!({"revision": 1, "previous_sha256": null, "binding": binding,
        "successor_input": input, "attempt_id": attempt, "close_id": "mock-close", "invocation_id": "mock-call",
        "initial_state": initial, "state": state, "completed": 6, "pending": null,
        "last": applied.last(), "applied": applied, "evidence": null, "token": null,
        "acquisition_committed": true, "releasing": false, "finished": true, "closed": false, "successful": false});
    Ok((raw, binding))
}

#[test]
fn two_typed_folds_keep_full_version_counts_and_chain_without_a_live_baseline() -> Result<()> {
    let (program, _) = test_fixture(&super::super::tests::input()?);
    let input = program.execution_build;
    let state: ItemSpaceState = serde_json::from_value(json!({"key": space(),
        "epoch": "mock-epoch", "peer_id": 7, "head": 41, "change_head": 41,
        "applied_version": [{"peer_id": 7, "counter": 4}, {"peer_id": 19, "counter": 37}],
        "pending": 0, "item_count": 17, "edge_count": 23}))?;
    let history = view_input::SettledViews {
        initial_state: state.clone(),
        state,
        new_batches: 11,
        input_batches: 5,
        edit_batches: 6,
        receipt_chain_sha256: "a".repeat(64),
        projection_delta: json!({"mock": true}),
    };
    let (first, first_binding) = mock_cycle(&history.state, "mock-first", &input)?;
    let folded = view_input::fold_parent(&first, &first_binding, &input, "mock-first", &history)?;
    let (second, second_binding) = mock_cycle(&folded.state, "mock-second", &input)?;
    let terminal =
        view_input::fold_parent(&second, &second_binding, &input, "mock-second", &folded)?;
    let count =
        first["applied"].as_array().unwrap().len() + second["applied"].as_array().unwrap().len();
    assert_eq!(
        terminal.state,
        grow::advanced(&history.state, 0, count as u64)?
    );
    assert_eq!(terminal.input_batches, history.input_batches);
    assert_eq!(terminal.new_batches, history.new_batches + count as u64);
    assert_eq!(terminal.edit_batches, history.edit_batches + count as u64);
    assert_eq!(terminal.projection_delta, history.projection_delta);
    let mut chain = history.receipt_chain_sha256.clone();
    for raw in [first, second.clone()] {
        let typed: Vec<view_input::Applied> = serde_json::from_value(raw["applied"].clone())?;
        for applied in typed {
            let mut digest = Sha256::new();
            digest.update(chain.as_bytes());
            digest.update(serde_json::to_vec(&applied)?);
            chain = format!("{:x}", digest.finalize());
        }
    }
    assert_eq!(terminal.receipt_chain_sha256, chain);
    assert!(
        view_input::fold_parent(&second, &second_binding, &input, "mock-second", &history).is_err()
    );
    let mut wrong = folded.clone();
    wrong.state.applied_version[1].counter += 1;
    assert!(
        view_input::fold_parent(&second, &second_binding, &input, "mock-second", &wrong).is_err()
    );
    Ok(())
}
