//! Pure in-memory admission contracts; no artifact here is a runtime receipt.
use super::*;

fn program() -> Result<(Program, Input, Value)> {
    let historical = super::super::tests::input()?;
    let anchor = historical.execution_build.clone();
    let attempt = "bd2491fb-1a67-4f4d-b58d-ea169d5e5907";
    let program = Program {
        format: 1,
        kind: KIND.into(),
        attempt_id: attempt.into(),
        historical_input: anchor.clone(),
        clone_receipt: anchor.clone(),
        execution_build: anchor,
        d_query: vec![],
        d_harness: vec![],
        paths: Paths {
            data_root: "/mock-isolated-data".into(),
            database: "/mock-isolated-data/library.sqlite".into(),
            replica_root: "/mock-isolated-sync".into(),
            sync_database: "/mock-isolated-sync/graph.sqlite3".into(),
            witness_root: PathBuf::from("/mock-isolated-data/million-successor-attempts")
                .join(attempt),
        },
    };
    Ok((
        program,
        historical,
        json!({"configuration": {"replica_root": "/mock-original-sync"}}),
    ))
}

fn record(inode: u64) -> Value {
    json!({"device": 1, "inode": inode, "mode": 384, "uid": 501, "gid": 20,
        "bytes": 4096, "mtime_ns": 10, "allocated_bytes": 4096})
}

fn copies(database: bool) -> (Value, Value, Value) {
    let sha = if database {
        Value::Null
    } else {
        json!("c".repeat(64))
    };
    (
        json!({"path": "/mock-source", "record": record(10), "sha256": sha}),
        json!({"path": "/mock-target", "record": record(11), "sha256": sha}),
        json!({"method": if database { "clonefile" } else { "copy" }, "return_code": 0,
         "fallback": false, "file_fsynced": true, "file_closed": true,
         "parent_fsynced": true, "parent_closed": true}),
    )
}

#[test]
fn isolated_entry_requires_fixed_kind_fresh_attempt_and_disjoint_paths() -> Result<()> {
    let (p, historical, recovery) = program()?;
    identity(&p, Action::Fresh, &historical, &recovery)?;
    assert!(identity(&p, Action::SettleOnly, &historical, &recovery).is_err());
    let mut changed = p.clone();
    changed.attempt_id = historical.attempt_id.clone();
    assert!(identity(&changed, Action::Fresh, &historical, &recovery).is_err());
    changed = p.clone();
    changed.kind = super::super::KIND.into();
    assert!(identity(&changed, Action::Fresh, &historical, &recovery).is_err());
    changed = p.clone();
    changed.paths.replica_root = changed.paths.data_root.join("sync");
    changed.paths.sync_database = changed.paths.replica_root.join("graph.sqlite3");
    assert!(identity(&changed, Action::Fresh, &historical, &recovery).is_err());
    changed = p;
    changed.paths.database = historical.historical_origin.root.join("library.sqlite");
    assert!(identity(&changed, Action::Fresh, &historical, &recovery).is_err());
    Ok(())
}

#[test]
fn database_copy_requires_independent_clone_and_all_durable_closes() -> Result<()> {
    let (source, target, copy) = copies(true);
    let check = |target: &Value, copy: &Value| {
        copy_proof(
            "library.sqlite",
            &source,
            target,
            copy,
            Path::new("/mock-source"),
            Path::new("/mock-target"),
        )
    };
    check(&target, &copy)?;
    let mut alias = target.clone();
    alias["record"]["inode"] = source["record"]["inode"].clone();
    assert!(check(&alias, &copy).is_err());
    let mut fallback = copy.clone();
    fallback["method"] = json!("copy");
    assert!(check(&target, &fallback).is_err());
    fallback = copy.clone();
    fallback["fallback"] = json!(true);
    assert!(check(&target, &fallback).is_err());
    for field in [
        "file_fsynced",
        "file_closed",
        "parent_fsynced",
        "parent_closed",
    ] {
        let mut incomplete = copy.clone();
        incomplete[field] = json!(false);
        assert!(check(&target, &incomplete).is_err());
    }
    Ok(())
}

#[test]
fn immutable_copy_cannot_reencode_old_ledger_or_use_db_hash_placeholder() -> Result<()> {
    let (source, target, copy) = copies(false);
    copy_proof(
        "views-edit.json",
        &source,
        &target,
        &copy,
        Path::new("/mock-source"),
        Path::new("/mock-target"),
    )?;
    let mut changed = target.clone();
    changed["sha256"] = json!("d".repeat(64));
    assert!(
        copy_proof(
            "views-edit.json",
            &source,
            &changed,
            &copy,
            Path::new("/mock-source"),
            Path::new("/mock-target")
        )
        .is_err()
    );
    let (source, mut target, copy) = copies(true);
    target["sha256"] = json!("0".repeat(64));
    assert!(
        copy_proof(
            "library.sqlite",
            &source,
            &target,
            &copy,
            Path::new("/mock-source"),
            Path::new("/mock-target")
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn physical_allocation_is_observation_but_identity_and_mtime_stay_exact() -> Result<()> {
    let before = record(1);
    let mut after = before.clone();
    after["allocated_bytes"] = json!(8192);
    same_physical(&before, &after)?;
    for field in PHYSICAL {
        let mut changed = after.clone();
        changed[field] = json!(changed[field].as_u64().unwrap() + 1);
        assert!(same_physical(&before, &changed).is_err());
    }
    after.as_object_mut().unwrap().remove("allocated_bytes");
    assert!(same_physical(&before, &after).is_err());
    Ok(())
}

#[test]
fn adjacent_legacy_atomic_replacement_keeps_original_sha_and_stable_fields() -> Result<()> {
    let initial = record(10);
    let sha = "f".repeat(64);
    let mut previous = initial.clone();
    previous["inode"] = json!(20);
    previous["mtime_ns"] = json!(30);
    previous["sha256"] = json!(sha);
    legacy_live_record(&initial, &previous, &sha)?;
    for field in ["device", "mode", "uid", "gid", "bytes"] {
        let mut changed = previous.clone();
        changed[field] = json!(changed[field].as_u64().unwrap() + 1);
        assert!(legacy_live_record(&initial, &changed, &sha).is_err());
    }
    previous["sha256"] = json!("e".repeat(64));
    assert!(legacy_live_record(&initial, &previous, &sha).is_err());
    Ok(())
}

#[test]
fn fixed_mapping_preserves_old_close_basename_and_relocates_only_marker_path() -> Result<()> {
    let (p, _, mut recovery) = program()?;
    recovery["files_after"]["views_edit_attempt"] = json!({"name": "views-attempt-mock.json"});
    assert_eq!(
        mapping_path(&p.paths, "views_edit_attempt", &recovery)?,
        p.paths.data_root.join("views-attempt-mock.json")
    );
    assert_eq!(
        mapping_path(&p.paths, "sync/raw-sync.json", &recovery)?,
        p.paths.replica_root.join("raw-sync.json")
    );
    recovery["files_after"]["views_edit_attempt"]["name"] = json!("../views-attempt-mock.json");
    assert!(mapping_path(&p.paths, "views_edit_attempt", &recovery).is_err());
    Ok(())
}

#[test]
fn sync_clone_requires_full_target_state_and_the_new_root() -> Result<()> {
    let (p, _, mut recovery) = program()?;
    let expected = state7097()?; // Synthetic complete State, not a claimed6172 receipt.
    recovery["functional_lineage"]["same_sync_identity"]["target_after"] = json!(expected);
    check_sync_target(&p, &recovery, &p.paths.replica_root, &expected)?;
    assert!(check_sync_target(&p, &recovery, Path::new("/mock-original-sync"), &expected).is_err());
    let mut wrong = expected.clone();
    wrong.peer_id += 1;
    assert!(check_sync_target(&p, &recovery, &p.paths.replica_root, &wrong).is_err());
    wrong = expected.clone();
    wrong.applied_version[0].counter += 1;
    assert!(check_sync_target(&p, &recovery, &p.paths.replica_root, &wrong).is_err());
    wrong = expected;
    wrong.pending = 1;
    assert!(check_sync_target(&p, &recovery, &p.paths.replica_root, &wrong).is_err());
    Ok(())
}

#[test]
fn clone_receipt_requires_both_db_rows_and_explicit_all_absences() -> Result<()> {
    let (p, input, _) = program()?;
    let rows: serde_json::Map<String, Value> =
        NAMES.into_iter().map(|n| (n.into(), json!({}))).collect();
    let mut report = json!({"mode": "million-isolated-baseline-clone", "status": "passed", "finished": "mock",
        "attempt_id": p.attempt_id, "paths": p.paths,
        "baseline": {"recovery": input.recovery, "historical_input": p.historical_input, "e_report": {"sha256": E_SHA}},
        "source_unchanged": true, "all_files_closed": true, "central_lock": {"held": false, "released": true},
        "shutdown_errors": [], "postflight_errors": [],
        "fd_checks": {"before": {"positive_probe": true, "no_other_fds": true}, "after": {"positive_probe": true, "no_other_fds": true}},
        "source_files": rows, "clone_files": rows, "copies": rows, "files_after": {}});
    for name in FILES.into_iter().chain([
        "successor_view_attempt",
        "successor_growth_attempt",
        "successor_witness_root",
    ]) {
        report["files_after"][name] = Value::Null;
    }
    for base in ["library.sqlite", "sync/graph.sqlite3"] {
        for suffix in ["-wal", "-shm", "-journal"] {
            report["files_after"][format!("{base}{suffix}")] = Value::Null;
        }
    }
    receipt_shape(&p, &input, &report)?;
    let mut missing = report.clone();
    missing["clone_files"]
        .as_object_mut()
        .unwrap()
        .remove("sync/graph.sqlite3");
    assert!(receipt_shape(&p, &input, &missing).is_err());
    missing = report.clone();
    missing["files_after"]
        .as_object_mut()
        .unwrap()
        .remove("library.sqlite-wal");
    assert!(receipt_shape(&p, &input, &missing).is_err());
    report["fd_checks"]["after"]["no_other_fds"] = json!(false);
    assert!(receipt_shape(&p, &input, &report).is_err());
    Ok(())
}
