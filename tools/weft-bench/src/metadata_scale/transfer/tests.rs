use super::super::{audit, database_url};
use super::*;
use std::fs;

fn seed() -> ItemSpaceState {
    ItemSpaceState {
        key: space(),
        epoch: "00000000-0000-4000-8000-000000000001".into(),
        peer_id: 11,
        head: 20,
        change_head: 20,
        applied_version: vec![ItemPeerVersion {
            peer_id: 11,
            counter: 20,
        }],
        item_count: 10_017,
        edge_count: 52_000,
        pending: 0,
    }
}

fn empty() -> ItemSpaceState {
    ItemSpaceState {
        key: space(),
        epoch: "00000000-0000-4000-8000-000000000002".into(),
        peer_id: 22,
        head: 0,
        change_head: 0,
        applied_version: vec![],
        item_count: 0,
        edge_count: 0,
        pending: 0,
    }
}

// Synthetic JSON is only a parser rejection fixture, never execution evidence.
fn report() -> Value {
    let seed = seed();
    let empty = empty();
    let after = replica(&seed, &empty).unwrap();
    let mut report = json!({
        "mode": "metadata-graph-transfer", "status": "passed", "scope": {"resume": false, "space": space()},
        "all_wrappers_waited": true, "remaining_objects": [], "shutdown_errors": [], "postflight_errors": [],
        "source_identity_unchanged": true,
        "result": {"transfer_complete": true, "resources_closed": true, "cancelled": false, "outcome": "completed"},
        "expected_source": {"ready_checked_before_receive": true, "inputs_unchanged": true, "expected": seed},
        "ready_source": seed, "results": {}, "children": {},
        "import_lock": {"present": false, "created": false},
        "fd_checks": {"after": {"positive_probe": true, "no_other_fds": true}}
    });
    for phase in ["serve", "receive"] {
        report["children"][phase] =
            json!({"exit_code": 0, "wait4": {"exit_code": 0, "wait_status": 0, "pid": 123}});
        report["results"][phase] = json!({
            "wait4_received": true, "normal_close": true, "unknown": false, "errors": [],
            "process": {"schema_version": 1, "status": "passed", "exit_code": 0, "error": null},
            "measurement": {
                "schema_version": 1, "suite": "metadata_transfer", "phase": phase,
                "status": "passed", "business_status": "passed", "cleanup_status": "passed",
                "error": null, "evidence_error": null, "report_write_error": null, "terminal_observation_error": null,
                "input": {"resume": false, "space": space(), "transfer_concurrency": 1},
                "resources": {"lifetimes_closed": true, "resources_zero": true,
                    "owner_close_attempted": true, "owner_closed": true, "binding_lock_released": true,
                    "server_joined": phase == "serve", "client_local_drained": phase == "receive",
                    "owner_close_error": null, "server_close_error": null, "binding_unlock_error": null,
                    "owner_calls": 0, "owner_watches": 0, "client_calls": 0, "client_watches": 0, "buffered_bytes": 0},
                "result": {"source_before": seed, "source_after": seed, "target_before": empty,
                    "target_after": after, "through": 20, "batches": 20, "durable_batches_at_receive": 20,
                    "applied_batches_at_receive": 20, "recovery_rounds": 0, "chunks": 40, "durable_chunks": 40,
                    "pages": 5, "terminal_pending_page": {"entries": [], "has_more": false, "through": ""}}
            }
        });
    }
    report
}

#[test]
fn exact_seed_to_new_replica_derivation_rejects_every_changed_state_field() {
    let good = report();
    assert_eq!(
        completed(&good, &seed()).unwrap(),
        replica(&seed(), &empty()).unwrap()
    );
    let changes = [
        (
            "key",
            json!({"app_id": "other", "workspace_id": "single-library"}),
        ),
        ("epoch", json!("00000000-0000-4000-8000-000000000099")),
        ("peer_id", json!(99)),
        ("head", json!(21)),
        ("change_head", json!(21)),
        ("applied_version", json!([{"peer_id": 11, "counter": 21}])),
        ("pending", json!(1)),
        ("item_count", json!(10_018)),
        ("edge_count", json!(52_001)),
    ];
    for phase in ["serve", "receive"] {
        for position in ["source_before", "source_after"] {
            for (field, value) in &changes {
                let mut bad = good.clone();
                bad["results"][phase]["measurement"]["result"][position][field] = value.clone();
                assert!(
                    completed(&bad, &seed()).is_err(),
                    "{phase}/{position}/{field}"
                );
            }
        }
    }
    for (field, value) in &changes {
        let mut bad = good.clone();
        bad["results"]["receive"]["measurement"]["result"]["target_after"][field] = value.clone();
        assert!(completed(&bad, &seed()).is_err(), "target_after/{field}");
    }
    for (field, value) in [
        ("head", json!(1)),
        ("change_head", json!(1)),
        ("pending", json!(1)),
        ("item_count", json!(1)),
        ("edge_count", json!(1)),
        ("applied_version", json!([{"peer_id": 22, "counter": 0}])),
        ("epoch", json!(seed().epoch)),
        ("peer_id", json!(seed().peer_id)),
    ] {
        let mut bad = good.clone();
        bad["results"]["receive"]["measurement"]["result"]["target_before"][field] = value;
        assert!(completed(&bad, &seed()).is_err(), "target_before/{field}");
    }
    let mut bad = good.clone();
    bad["results"]["receive"]["measurement"]["result"]["target_after"]["ignored"] = json!(true);
    assert!(completed(&bad, &seed()).is_err());
    let mut wrong_seed = seed();
    wrong_seed.applied_version.push(ItemPeerVersion {
        peer_id: 99,
        counter: 1,
    });
    assert!(replica(&wrong_seed, &empty()).is_err());
    let mut blank = empty();
    blank.epoch = "not-an-epoch".into();
    assert!(replica(&seed(), &blank).is_err());
}

#[test]
fn terminal_transfer_requires_real_waits_closes_frontiers_and_formats() {
    let good = report();
    for (pointer, value) in [
        ("/fd_checks/after/no_other_fds", json!(false)),
        ("/fd_checks/after/positive_probe", json!(false)),
        ("/mode", json!("another-mode")),
        ("/status", json!("failed")),
        ("/scope/resume", json!(true)),
        ("/all_wrappers_waited", json!(false)),
        ("/remaining_objects", json!(["live"])),
        ("/shutdown_errors", json!(["failed"])),
        ("/postflight_errors", json!(["failed"])),
        ("/result/resources_closed", json!(false)),
        ("/result/transfer_complete", json!(false)),
        ("/result/cancelled", json!(true)),
        ("/source_identity_unchanged", json!(false)),
        ("/expected_source/inputs_unchanged", json!(false)),
        (
            "/expected_source/ready_checked_before_receive",
            json!(false),
        ),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(pointer).unwrap() = value;
        assert!(completed(&bad, &seed()).is_err(), "{pointer}");
    }
    let mut locked = good.clone();
    locked["import_lock"] = json!({"released": true, "all_wrappers_waited": true,
        "after_fd_clear": true, "supervisor_descriptor_closed": true});
    assert!(completed(&locked, &seed()).is_ok());
    for field in [
        "released",
        "all_wrappers_waited",
        "after_fd_clear",
        "supervisor_descriptor_closed",
    ] {
        let mut bad = locked.clone();
        bad["import_lock"][field] = json!(false);
        assert!(completed(&bad, &seed()).is_err(), "import_lock/{field}");
    }
    for phase in ["serve", "receive"] {
        for (suffix, value) in [
            ("wait4_received", json!(false)),
            ("normal_close", json!(false)),
            ("unknown", json!(true)),
            ("process/exit_code", json!(1)),
            ("process/schema_version", json!(2)),
            ("measurement/schema_version", json!(2)),
            ("measurement/suite", json!("other")),
            ("measurement/business_status", json!("failed")),
            ("measurement/cleanup_status", json!("failed")),
            ("measurement/resources/binding_lock_released", json!(false)),
            ("measurement/resources/owner_closed", json!(false)),
            ("measurement/resources/owner_close_error", json!("failed")),
            ("measurement/resources/client_calls", json!(1)),
            ("measurement/report_write_error", json!("failed")),
        ] {
            let mut bad = good.clone();
            *bad.pointer_mut(&format!("/results/{phase}/{suffix}"))
                .unwrap() = value;
            assert!(completed(&bad, &seed()).is_err(), "{phase}/{suffix}");
        }
        let mut bad = good.clone();
        bad["children"][phase]["wait4"]["exit_code"] = json!(1);
        assert!(completed(&bad, &seed()).is_err());
    }
    for (key, value) in [
        ("through", json!(19)),
        ("batches", json!(19)),
        ("durable_batches_at_receive", json!(19)),
        ("applied_batches_at_receive", json!(19)),
        ("durable_chunks", json!(39)),
        ("recovery_rounds", json!(1)),
        (
            "terminal_pending_page",
            json!({"entries": [], "has_more": true, "through": ""}),
        ),
    ] {
        let mut bad = good.clone();
        bad["results"]["receive"]["measurement"]["result"][key] = value;
        assert!(completed(&bad, &seed()).is_err(), "{key}");
    }
}

#[test]
fn fixed_receipt_hash_root_database_and_binding_are_not_relocated_or_rebaselined() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("replica");
    fs::create_dir(&root)?;
    let path = directory.path().join("report.json");
    let mut value = report();
    value["scope"]["target_data_root"] = json!(root);
    value["scope"]["target_database"] = json!(root.join("library.sqlite"));
    fs::write(root.join("library.sqlite"), b"path-only fixture")?;
    fs::write(&path, serde_json::to_vec(&value)?)?;
    let sha = grow::file_digest(&path)?;
    assert!(fixed_report(&path, &sha).is_ok());
    for wrong in ["0".repeat(64), sha.to_uppercase(), "bad-sha".into()] {
        assert!(fixed_report(&path, &wrong).is_err());
    }
    assert!(fixed_report(Path::new("relative.json"), &sha).is_err());
    fs::write(&path, b"{}")?;
    assert!(fixed_report(&path, &sha).is_err());
    assert_eq!(
        database(&value, &root)?,
        root.canonicalize()?.join("library.sqlite")
    );
    let other = directory.path().join("other");
    fs::create_dir(&other)?;
    assert!(database(&value, &other).is_err());
    let mut bad = value.clone();
    bad["scope"]["target_data_root"] = json!(other);
    assert!(database(&bad, &root).is_err());
    for filename in ["graph.sqlite3", "another.sqlite"] {
        fs::write(root.join(filename), b"path-only fixture")?;
        let mut bad = value.clone();
        bad["scope"]["target_database"] = json!(root.join(filename));
        assert!(database(&bad, &root).is_err());
    }
    let mut bad = value.clone();
    bad["scope"]["target_database"] = json!("relative/library.sqlite");
    assert!(database(&bad, &root).is_err());
    #[cfg(unix)]
    {
        let linkroot = directory.path().join("linked");
        fs::create_dir(&linkroot)?;
        std::os::unix::fs::symlink(root.join("library.sqlite"), linkroot.join("library.sqlite"))?;
        let mut bad = value.clone();
        bad["scope"]["target_data_root"] = json!(linkroot);
        bad["scope"]["target_database"] = json!(linkroot.join("library.sqlite"));
        assert!(database(&bad, &linkroot).is_err());
    }
    let replica = replica(&seed(), &empty())?;
    let binding = json!({"schema_version": 1, "source": seed(), "target_node": "owner-00000000-0000-4000-8000-000000000003", "target_epoch": replica.epoch});
    validate_binding(&binding, &seed(), &replica)?;
    for (field, changed) in [
        ("schema_version", json!(2)),
        ("target_node", json!("other")),
        ("target_epoch", json!(seed().epoch)),
        ("source", json!(empty())),
        ("extra", json!(true)),
    ] {
        let mut bad = binding.clone();
        bad[field] = changed;
        assert!(
            validate_binding(&bad, &seed(), &replica).is_err(),
            "binding/{field}"
        );
    }
    Ok(())
}

fn fixture_options(root: PathBuf) -> Options {
    Options {
        phase: "seed".into(),
        root,
        count: 1000,
        seed: "metadata-graph-v2".into(),
        batch: 512,
        samples: 1,
        warmup: 0,
        page_size: 128,
        rebuild: false,
        from_genesis: false,
        sync_target: None,
        apply_timing: false,
        full_traversal: false,
        case: None,
        target_edges: None,
        max_batches: None,
        resume_from: None,
        seed_report: None,
        build_report: None,
        transfer_report: None,
        transfer_report_sha256: None,
        baseline_report: None,
    }
}

#[test]
fn transfer_flags_are_explicit_paired_and_never_enable_seed() {
    let mut options = fixture_options(PathBuf::from("/replica"));
    options.count = 10_000;
    options.phase = "probe".into();
    assert!(super::options(&options).is_ok());
    options.transfer_report = Some("/receipt.json".into());
    assert!(super::options(&options).is_err());
    options.transfer_report_sha256 = Some("a".repeat(64));
    assert!(super::options(&options).is_err());
    options.seed_report = Some("/seed/report.json".into());
    options.build_report = Some("/build/report.json".into());
    assert!(super::options(&options).is_ok());
    options.phase = "seed".into();
    assert!(super::options(&options).is_err());
    options.phase = "probe".into();
    options.transfer_report = Some("relative.json".into());
    assert!(super::options(&options).is_err());
    options.transfer_report = None;
    assert!(super::options(&options).is_err());
}

#[test]
fn raw_seed_replica_uses_real_legacy_receipts_and_manifestless_noop_is_not_transferred() {
    // The source, receiver and mirror run nested CLI audits on the same debug thread.
    std::thread::Builder::new()
        .name("replica-audit".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(check_raw_seed_replica())
                .unwrap();
        })
        .unwrap()
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn check_raw_seed_replica() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let source_options = fixture_options(directory.path().join("source"));
    let mut original = Fixture::open(&source_options)?;
    let source = Store::open(&database_url(&source_options.root)).await?;
    let root = directory.path().join("replica");
    fs::create_dir(&root)?;
    let target_path = root.join("library.sqlite");
    let target = Store::open(&format!("sqlite://{}", target_path.display())).await?;
    let mirror = Store::open(&format!(
        "sqlite://{}",
        directory.path().join("mirror.sqlite").display()
    ))
    .await?;
    let mut replica_fixture = None;
    let checked: Result<()> = async {
        original.seed(&source).await?;
        let seed = source.item_state(&space()).await?;
        let children = source
            .item_children(&space(), Some(&original.id(0)?), "", 1)
            .await?;
        let edge = children
            .entries
            .first()
            .ok_or("fixture directory child missing")?
            .edge
            .as_ref()
            .ok_or("fixture edge missing")?
            .id
            .clone();
        let noop = [ItemMutation::ReorderEdge {
            edge_id: edge.clone(),
            order: ItemOrderTarget::Before { edge_id: edge },
        }];
        let local_noop = source
            .item_mutate(
                &space(),
                "transfer-fixture-local-noop",
                Some(&seed.applied_version),
                &noop,
            )
            .await?;
        assert_eq!(local_noop.state, seed);
        assert_eq!(local_noop.receipt.sequence, 0);
        assert!(!local_noop.receipt.duplicate);
        let before = target.item_state(&space()).await?;
        let expected = replica(&seed, &before)?;
        let transfer = audit::catch_up(
            &source,
            &target,
            &seed,
            0,
            &root.join("fixture-raw-sync.json"),
            &original.manifest.input_fingerprint,
        )
        .await?;
        assert_eq!(transfer["batches"], seed.head);
        assert_eq!(target.item_state(&space()).await?, expected);
        assert_eq!(source.item_state(&space()).await?, seed);
        assert!(
            target
                .item_manifest(&space(), &local_noop.receipt.batch_id)
                .await?
                .is_none()
        );
        let received_noop = target
            .item_mutate(
                &space(),
                "transfer-fixture-local-noop",
                Some(&seed.applied_version),
                &noop,
            )
            .await?;
        assert!(!received_noop.receipt.duplicate);
        assert_eq!(received_noop.state, expected);
        for name in ["fixture.json", "identities.bin"] {
            fs::copy(original.root().join(name), root.join(name))?;
        }
        let mut options = fixture_options(root.clone());
        options.phase = "probe".into();
        let mut fixture = Fixture::open(&options)?;
        let anchor = grow::Anchor {
            path: root.join("in-process-fixture-no-report"),
            sha256: "test-only".into(),
        };
        fixture.transfer_origin = Some(grow::test_transfer_origin(
            &fixture,
            seed.clone(),
            Transfer {
                report: anchor.clone(),
                binding: anchor.clone(),
                expected_source: anchor,
                database: target_path.clone(),
                replica_seed_state: expected.clone(),
            },
        )?);
        replica_fixture = Some(fixture);
        let fixture = replica_fixture.as_mut().unwrap();
        admit(&target, fixture, &options).await?;
        let local = edit::local_edit(&target, fixture, false).await?;
        assert_eq!(local["duplicate"], false);
        verify_final(&target, fixture, &options).await?;
        assert_eq!(
            target.item_state(&space()).await?,
            grow::advanced(&expected, 0, 1)?
        );
        options.phase = "audit".into();
        options.sync_target = Some(directory.path().join("audit-replica"));
        admit(&target, fixture, &options).await?;
        let audit = audit::run(&target, fixture, &options).await?;
        assert_eq!(
            audit["raw_sync"]["transfer"]["result"]["source_edit"]["duplicate"],
            false
        );
        verify_final(&target, fixture, &options).await?;
        let after = grow::advanced(&expected, 0, 2)?;
        assert_eq!(target.item_state(&space()).await?, after);
        for sync in [false, true] {
            assert_eq!(
                edit::local_edit(&target, fixture, sync).await?["duplicate"],
                true
            );
        }
        audit::catch_up(
            &target,
            &mirror,
            &after,
            0,
            &directory.path().join("mirror-progress.json"),
            &fixture.manifest.input_fingerprint,
        )
        .await?;
        let mirror_before = mirror.item_state(&space()).await?;
        // Reuse the original payload/witness; the replicated manifest returns the
        // original receipt even though the receiving replica has another writer.
        for sync in [false, true] {
            assert_eq!(
                edit::local_edit(&mirror, fixture, sync).await?["duplicate"],
                true
            );
        }
        assert_eq!(mirror.item_state(&space()).await?, mirror_before);
        assert_eq!(target.item_state(&space()).await?, after);
        assert_eq!(source.item_state(&space()).await?, seed);
        let id = fixture.id(WORK_START)?;
        target
            .item_mutate(
                &space(),
                "undeclared-writer",
                None,
                &[ItemMutation::EditProperties {
                    item: ItemRef::Id(id),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: vec![ItemPropertyPathSegment::Key("nested".into())],
                        key: "counter".into(),
                        value: ItemPropertyValue::Json(json!(99)),
                    }],
                }],
            )
            .await?;
        assert!(admit(&target, fixture, &options).await.is_err());
        Ok(())
    }
    .await;
    let source_close = source.close().await;
    let target_close = target.close().await;
    let mirror_close = mirror.close().await;
    let original_close = original.close();
    let replica_close = replica_fixture.as_mut().map(Fixture::close).transpose();
    source_close?;
    target_close?;
    mirror_close?;
    original_close?;
    replica_close?;
    checked
}
