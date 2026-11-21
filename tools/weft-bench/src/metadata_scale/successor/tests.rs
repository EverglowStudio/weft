//! Pure in-memory contracts. These values are mocks, never durable run receipts.
use super::*;

fn anchor() -> Anchor {
    Anchor {
        path: PathBuf::from("/mock/not-a-runtime-receipt"),
        sha256: "a".repeat(64),
    }
}

pub(super) fn input() -> Result<Input> {
    let origin = serde_json::from_value(json!({
        "seed_report": anchor(), "seed_measurement": anchor(), "build_report": anchor(),
        "executable_sha256": OLD_EXECUTABLE, "fixture_sha256": "b".repeat(64),
        "input_fingerprint": "mock", "identity_blake3": "mock", "root": "/mock/data",
        "count": 1000000, "seed": "metadata-graph-v2", "batch_size": 1024,
        "command_byte_budget": 4194304, "command_mutation_budget": 1024,
        "formula_id": "metadata-query-growth-v1", "formula_sha256": HISTORICAL_GROW_FORMULA,
        "boundary_version": "grow-v1-deciles-v1", "seed_state": state7097()?,
        "transfer": null, "views": null
    }))?;
    Ok(Input {
        format: 1,
        kind: HISTORICAL_KIND.into(),
        attempt_id: "64e71b0d-883b-44fa-9474-c6163c6ee7df".into(),
        historical_origin: origin,
        recovery: Anchor {
            sha256: RECOVERY_SHA.into(),
            ..anchor()
        },
        failed_first_report: Anchor {
            sha256: FAILED_SHA.into(),
            ..anchor()
        },
        failed_first_chain: Anchor {
            sha256: CHAIN_SHA.into(),
            ..anchor()
        },
        historical_sources: BTreeMap::new(),
        historical_witnesses: BTreeMap::new(),
        execution_build: anchor(),
        d_query: vec![],
        d_harness: vec![],
    })
}

fn context() -> Result<Context> {
    let expected_initial = state7097()?;
    let input = input()?;
    let (program, parent) = parent::test_fixture(&input);
    Ok(Context {
        expected_after: grow::advanced(&expected_initial, 0, 6)?,
        invocation: Invocation {
            continuation: None,
            input_anchor: anchor(),
            input,
            source: Source::Settled { program, parent },
            action: Action::Fresh,
            predecessor: None,
            post_step: None,
            formal_case: None,
        },
        expected_initial,
        history: None,
        historical_view_formula: HISTORICAL_VIEW_FORMULA.into(),
        executable_sha256: "e".repeat(64),
        witness_root: PathBuf::from("/mock/attempt"),
        parent_binding: None,
        parent_token: Some(RetainedItemInput {
            database_id: "mock-original-database".into(),
            space: space(),
            version: ItemReadVersion::from(&state7097()?),
            retention_id: "mock-parent-retention".into(),
        }),
        formal_view: None,
        expected_grown: None,
        sync_marker_advance: None,
        readonly_positions: [("mock-readonly".into(), "first".into())].into(),
        old_token: RetainedItemInput {
            database_id: "mock-original-database".into(),
            space: space(),
            version: ItemReadVersion {
                epoch: "mock-epoch".into(),
                change_head: 7091,
            },
            retention_id: "mock-old-retention".into(),
        },
    })
}

#[test]
fn six_receipts_advance_heads_and_only_local_counter() -> Result<()> {
    let before = state7097()?;
    let after = grow::advanced(&before, 0, 6)?;
    assert_eq!((after.head, after.change_head), (7103, 7103));
    assert_eq!(after.applied_version[0].counter, 933);
    assert_eq!(after.applied_version[1].counter, 6170);
    assert_eq!(
        (after.item_count, after.edge_count, after.pending),
        (1000017, 5286645, 0)
    );
    assert_eq!(
        (after.key, after.peer_id, after.epoch),
        (before.key, before.peer_id, before.epoch)
    );
    Ok(())
}

#[test]
fn unexpected_pending_and_counter_overflow_cannot_rebaseline() -> Result<()> {
    let mut state = state7097()?;
    state.pending = 1;
    assert!(grow::advanced(&state, 0, 6).is_err());
    state.pending = 0;
    state.applied_version[0].counter = u32::MAX;
    assert!(grow::advanced(&state, 0, 6).is_err());
    Ok(())
}

#[test]
fn original_attempt_and_other_recovery_are_rejected() -> Result<()> {
    let mut value = input()?;
    validate_input_identity(&value)?;
    value.attempt_id = "ac6fa009-04d3-4cd9-b8b1-44f2147b71c5".into();
    assert!(validate_input_identity(&value).is_err());
    value = input()?;
    value.recovery.sha256 = "0".repeat(64);
    assert!(validate_input_identity(&value).is_err());
    value = input()?;
    value.attempt_id = value.attempt_id.replace('-', "");
    assert!(validate_input_identity(&value).is_err());
    Ok(())
}

#[test]
fn existing_attempt_never_silently_reenters_fresh() {
    assert!(view_action_allowed(Action::Fresh, false, false));
    assert!(!view_action_allowed(Action::Fresh, true, false));
    assert!(!view_action_allowed(Action::Fresh, false, true));
    assert!(view_action_allowed(Action::Resume, true, true));
    assert!(view_action_allowed(Action::Resume, false, true));
    assert!(view_action_allowed(Action::Resume, true, false));
    assert!(view_action_allowed(Action::Repeat, true, false));
    assert!(!view_action_allowed(Action::Repeat, true, true));
    assert!(!view_action_allowed(Action::Repeat, false, false));
    assert!(!view_action_allowed(Action::Grow, true, false));
}

fn build(repository: &str, sources: Value) -> Value {
    json!({"result": {"repository": repository, "suite": "scale", "example": "metadata_scale",
        "profile": {"opt_level": "3"}, "features": [], "cargo_lock_sha256": "f".repeat(64),
        "compilation_inputs": {"source_files": sources}}})
}

#[test]
fn compiled_query_and_harness_deltas_are_disjoint_and_exhaustive() -> Result<()> {
    let query = "crates/weft-storage/src/items/graph_queries/filters.rs";
    let harness = format!("{SOURCE_DIR}successor.rs");
    let old = build(
        "/old",
        json!({format!("/old/{query}"): "a".repeat(64), "/registry/unchanged.rs": "c".repeat(64)}),
    );
    let mut new = build(
        "/new",
        json!({format!("/new/{query}"): "b".repeat(64),
        format!("/new/{harness}"): "d".repeat(64), "/registry/unchanged.rs": "c".repeat(64)}),
    );
    let mut value = input()?;
    value.d_query = vec![Delta {
        path: query.into(),
        before: Some("a".repeat(64)),
        after: Some("b".repeat(64)),
    }];
    value.d_harness = vec![Delta {
        path: harness,
        before: None,
        after: Some("d".repeat(64)),
    }];
    compile_delta(&old, &new, &value)?;
    value.d_query.clear();
    assert!(compile_delta(&old, &new, &value).is_err());
    value.d_query = vec![Delta {
        path: query.into(),
        before: Some("a".repeat(64)),
        after: Some("b".repeat(64)),
    }];
    new["result"]["compilation_inputs"]["source_files"]["/registry/unchanged.rs"] =
        json!("e".repeat(64));
    assert!(compile_delta(&old, &new, &value).is_err());
    new["result"]["compilation_inputs"]["source_files"]["/registry/unchanged.rs"] =
        json!("c".repeat(64));
    new["result"]["features"] = json!(["unexpected"]);
    assert!(compile_delta(&old, &new, &value).is_err());
    Ok(())
}

fn current_delta_fixture() -> Result<(Value, Value, Input)> {
    // Exact current path set; digest values are in-memory mocks, never receipts.
    let mut old_sources = serde_json::Map::new();
    let mut new_sources = serde_json::Map::new();
    let mut value = input()?;
    for path in [
        "crates/weft-storage/src/items/graph_queries/filters.rs",
        "crates/weft-storage/src/items/date_queries/selection.rs",
        "crates/weft-storage/src/items/schema.rs",
    ] {
        old_sources.insert(format!("/old/{path}"), json!("a".repeat(64)));
        new_sources.insert(format!("/new/{path}"), json!("b".repeat(64)));
        value.d_query.push(Delta {
            path: path.into(),
            before: Some("a".repeat(64)),
            after: Some("b".repeat(64)),
        });
    }
    for (name, existing) in [
        ("fixture.rs", true),
        ("grow.rs", true),
        ("mod.rs", true),
        ("successor.rs", false),
        ("successor/post_grow.rs", false),
        ("view_input.rs", true),
        ("view_probe.rs", true),
    ] {
        let path = format!("{SOURCE_DIR}{name}");
        let before = existing.then(|| "c".repeat(64));
        if let Some(sha) = &before {
            old_sources.insert(format!("/old/{path}"), json!(sha));
        }
        new_sources.insert(format!("/new/{path}"), json!("d".repeat(64)));
        value.d_harness.push(Delta {
            path,
            before,
            after: Some("d".repeat(64)),
        });
    }
    Ok((
        build("/old", json!(old_sources)),
        build("/new", json!(new_sources)),
        value,
    ))
}

#[test]
fn current_three_query_seven_harness_paths_still_require_exact_compiled_union() -> Result<()> {
    let (old, new, input) = current_delta_fixture()?;
    assert_eq!((input.d_query.len(), input.d_harness.len()), (3, 7));
    compile_delta(&old, &new, &input)?;
    for index in 0..3 {
        let mut changed = input.clone();
        changed.d_query.remove(index);
        assert!(compile_delta(&old, &new, &changed).is_err());
    }
    let mut changed = input.clone();
    changed.d_query[1].after = Some("e".repeat(64));
    assert!(compile_delta(&old, &new, &changed).is_err());
    changed = input.clone();
    changed.d_query.push(changed.d_query[2].clone());
    assert!(compile_delta(&old, &new, &changed).is_err());
    changed = input.clone();
    let schema = changed.d_query.pop().unwrap();
    changed.d_harness.push(schema);
    assert!(compile_delta(&old, &new, &changed).is_err());
    let mut changed_build = new;
    changed_build["result"]["compilation_inputs"]["source_files"]["/new/undeclared.rs"] =
        json!("f".repeat(64));
    assert!(compile_delta(&old, &changed_build, &input).is_err());
    Ok(())
}

#[test]
fn exact_date_and_schema_additions_do_not_admit_neighbor_or_parent_paths() -> Result<()> {
    for path in [
        "crates/weft-storage/src/items/date_queries/other.rs",
        "crates/weft-storage/src/items/date_queries.rs.extra",
        "crates/weft-storage/src/items/date_queries.rs/child.rs",
        "crates/weft-storage/src/items/date_queries/../date_queries.rs",
        "/crates/weft-storage/src/items/date_queries.rs",
        "crates/weft-storage/src/items/schema.rs.extra",
        "crates/weft-storage/src/items/other.rs",
        "crates/weft-storage/src/items/date_queries/../schema.rs",
        "crates/weft-storage/src/items/graph_queries/../../outside.rs",
        "/crates/weft-storage/src/items/schema.rs",
    ] {
        let (mut old, mut new, mut input) = current_delta_fixture()?;
        old["result"]["compilation_inputs"]["source_files"][format!("/old/{path}")] =
            json!("a".repeat(64));
        new["result"]["compilation_inputs"]["source_files"][format!("/new/{path}")] =
            json!("b".repeat(64));
        input.d_query.push(Delta {
            path: path.into(),
            before: Some("a".repeat(64)),
            after: Some("b".repeat(64)),
        });
        // The added delta exactly matches the mock build; scope must still reject it.
        assert!(compile_delta(&old, &new, &input).is_err(), "{path}");
    }
    Ok(())
}

#[test]
fn candidate_count_entry_sql_and_parent_require_exact_actual_compiled_delta() -> Result<()> {
    let (mut old, mut new, mut input) = current_delta_fixture()?;
    for query in [
        "crates/weft-storage/src/items/date_queries/sql.rs",
        "crates/weft-storage/src/items/date_queries.rs",
    ] {
        old["result"]["compilation_inputs"]["source_files"][format!("/old/{query}")] =
            json!("a".repeat(64));
        new["result"]["compilation_inputs"]["source_files"][format!("/new/{query}")] =
            json!("b".repeat(64));
        input.d_query.push(Delta {
            path: query.into(),
            before: Some("a".repeat(64)),
            after: Some("b".repeat(64)),
        });
    }
    let parent = format!("{SOURCE_DIR}successor/parent.rs");
    new["result"]["compilation_inputs"]["source_files"][format!("/new/{parent}")] =
        json!("c".repeat(64));
    input.d_harness.push(Delta {
        path: parent,
        before: None,
        after: Some("c".repeat(64)),
    });
    assert_eq!((input.d_query.len(), input.d_harness.len()), (5, 8));
    compile_delta(&old, &new, &input)?;
    for index in 0..input.d_query.len() {
        let mut missing = input.clone();
        missing.d_query.remove(index);
        assert!(compile_delta(&old, &new, &missing).is_err());
    }
    let mut missing = input.clone();
    let entry = input.d_query.last().unwrap().clone();
    missing.d_query.push(entry.clone());
    assert!(compile_delta(&old, &new, &missing).is_err());
    missing = input.clone();
    missing.d_harness.push(entry);
    assert!(compile_delta(&old, &new, &missing).is_err());
    missing = input.clone();
    missing.d_query.last_mut().unwrap().before = Some("d".repeat(64));
    assert!(compile_delta(&old, &new, &missing).is_err());
    missing = input.clone();
    missing.d_query.last_mut().unwrap().after = Some("B".repeat(64));
    assert!(compile_delta(&old, &new, &missing).is_err());
    missing = input.clone();
    missing.d_harness.pop();
    assert!(compile_delta(&old, &new, &missing).is_err());
    input.d_query.last_mut().unwrap().after = Some("d".repeat(64));
    assert!(compile_delta(&old, &new, &input).is_err());
    Ok(())
}

fn cases() -> Vec<Value> {
    let mut rows = vec![];
    for step in [
        "initial-799",
        "rise-800",
        "rise-801",
        "fall-800",
        "fall-799",
    ] {
        for mode in ["bounded-800", "exact-count"] {
            rows.push(
                json!({"case": format!("threshold/{step}/{mode}"), "position": "count",
                "phase": "warm-formal", "n": 100, "warmup": 5, "raw_ms": vec![1.0; 100],
                "failures": 0, "truncated": false}),
            );
        }
    }
    rows.push(
        json!({"case": "mock-readonly", "position": "first", "phase": "warm-formal",
        "n": 100, "warmup": 5, "raw_ms": vec![1.0; 100], "failures": 0, "truncated": false}),
    );
    rows
}

#[test]
fn missing_fall799_or_partial_samples_never_qualify() {
    let readonly = [("mock-readonly".into(), "first".into())].into();
    let mut result = json!({"cases": cases()});
    assert!(formal_cases(&result, &readonly));
    result["cases"].as_array_mut().unwrap().remove(8);
    assert!(!formal_cases(&result, &readonly));
    result = json!({"cases": cases()});
    result["cases"][8]["raw_ms"] = json!([1.0]);
    assert!(!formal_cases(&result, &readonly));
    result = json!({"cases": cases()});
    result["cases"][8]["warmup"] = json!(0);
    assert!(!formal_cases(&result, &readonly));
    result = json!({"cases": cases()});
    let duplicate = result["cases"][8].clone();
    result["cases"].as_array_mut().unwrap().push(duplicate);
    assert!(!formal_cases(&result, &readonly));
}

#[test]
fn fresh_eligibility_rejects_old_token_resume_and_duplicate_substitution() -> Result<()> {
    let c = context()?;
    let mut result = json!({"new_batches": 6, "duplicate_batches": 6,
        "initial_state": c.expected_initial, "state": c.expected_after,
        "threshold_transitions": {"resumed": false}, "resume_from": null,
        "cases": cases(), "date_refresh": {"checks": ["mock-check"]},
        "retained": {"resumed": false, "status": "passed", "acquire_ms": 1.0,
            "cold": {"old_count": 799, "current_count": 801},
            "input": {"version": ItemReadVersion::from(&c.expected_initial),
                "database_id": c.old_token.database_id, "retention_id": "mock-new-retention"},
            "initial_page": {"limit": 2, "rows": ["mock-a", "mock-b"]},
            "release": {"released": true, "released_token_rejected": true},
            "duplicate_proofs": vec![json!({"receipt": {"duplicate": true}, "state_unchanged": true}); 6]}});
    assert!(fresh_result(&c, &result)?);
    result["retained"]["input"]["retention_id"] = json!(c.old_token.retention_id);
    assert!(!fresh_result(&c, &result)?);
    result["retained"]["input"]["retention_id"] =
        json!(c.parent_token.as_ref().unwrap().retention_id);
    assert!(!fresh_result(&c, &result)?);
    result["retained"]["input"]["retention_id"] = json!("mock-new-retention");
    result["threshold_transitions"]["resumed"] = json!(true);
    assert!(!fresh_result(&c, &result)?);
    result["threshold_transitions"]["resumed"] = json!(false);
    result["new_batches"] = json!(0);
    assert!(!fresh_result(&c, &result)?);
    Ok(())
}
mod continuation_single_space {
    use super::*;

    fn added_sources() -> Vec<(&'static str, String)> {
        [
            "apply_timing.rs",
            "graph_index.rs",
            "graph_index/auxiliary.rs",
            "mutation.rs",
            "persistence.rs",
            "transport.rs",
        ]
        .into_iter()
        .map(|path| ("d_rebuild", format!("crates/weft-storage/src/items/{path}")))
        .chain(std::iter::once((
            "d_admission",
            format!("{SOURCE_DIR}timing.rs"),
        )))
        .collect()
    }

    fn fixture() -> (Value, Value, Value) {
        let a = anchor();
        let mut input = json!({
            "format":3, "kind":"million-rebuild-continuation-current",
            "continuation_id":"00000000-0000-0000-0000-000000000002",
            "source_input":a, "previous_attempt":a, "failed_rebuild":a,
            "stopped_terminal":a, "last_validated":a, "recovery":a, "execution_build":a,
            "last_validation":{"command":a,"exit":a,"stdout":a,"stderr":a},
            "witness_sources":{}, "d_rebuild":[], "d_admission":[]
        });
        let rebuild = [
            "repository.rs",
            "items/rebuild.rs",
            "items/projection.rs",
            "items/graph_schema.rs",
        ]
        .map(|path| ("d_rebuild", format!("crates/weft-storage/src/{path}")));
        let admission = [
            "successor.rs",
            "successor/continuation.rs",
            "successor/isolated.rs",
            "successor/post_grow.rs",
            "grow.rs",
            "view_input.rs",
            "edit.rs",
        ]
        .map(|path| ("d_admission", format!("{SOURCE_DIR}{path}")));
        let mut old_sources = BTreeMap::new();
        let mut new_sources = BTreeMap::new();
        for (group, path) in rebuild.into_iter().chain(admission).chain(added_sources()) {
            old_sources.insert(format!("/old/{path}"), "a".repeat(64));
            new_sources.insert(format!("/new/{path}"), "b".repeat(64));
            input[group].as_array_mut().unwrap().push(json!({
                "path":path,"before":"a".repeat(64),"after":"b".repeat(64)
            }));
        }
        let helper = "crates/weft-storage/src/items/projection/rebuild_reads.rs";
        let helper_sha = "014ffa8b2895ccca82c22701d2f4cc5cf518ac0814d275a6fcc5f5d1769debc6";
        new_sources.insert(format!("/new/{helper}"), helper_sha.to_owned());
        input["d_rebuild"].as_array_mut().unwrap().push(json!({
            "path":helper,"before":null,"after":helper_sha
        }));
        let build = |repository: &str, sources: BTreeMap<String, String>| {
            json!({
                "status":"passed", "result":{"repository":repository,"suite":"scale",
                    "example":"metadata_scale","profile":"profiling","features":[],
                    "cargo_lock_sha256":"c".repeat(64),
                    "compilation_inputs":{"source_files":sources}}
            })
        };
        (
            build("/old", old_sources),
            build("/new", new_sources),
            input,
        )
    }

    fn admit(old: &Value, new: &Value, input: &Value) -> Result<()> {
        let input: continuation::Input = serde_json::from_value(input.clone())?;
        continuation::compile_delta(old, new, &input)
    }

    fn row_index(input: &Value, group: &str, path: &str) -> usize {
        input[group]
            .as_array()
            .unwrap()
            .iter()
            .position(|row| row["path"].as_str() == Some(path))
            .unwrap()
    }

    fn rejected(old: &Value, new: &Value, input: &Value, reason: &str) {
        assert_eq!(admit(old, new, input).unwrap_err().to_string(), reason);
    }

    #[test]
    fn accepts_the_exact_nineteen_source_union() -> Result<()> {
        let (old, new, input) = fixture();
        assert_eq!(input["d_rebuild"].as_array().unwrap().len(), 11);
        assert_eq!(input["d_admission"].as_array().unwrap().len(), 8);
        admit(&old, &new, &input)
    }

    #[test]
    fn rejects_neighbor_paths() {
        for (group, path) in added_sources() {
            for neighbor in [
                path.replace(".rs", "_neighbor.rs"),
                format!("{path}/child.rs"),
            ] {
                let (mut old, mut new, mut input) = fixture();
                let index = row_index(&input, group, &path);
                input[group][index]["path"] = json!(neighbor);
                for (root, build) in [("/old", &mut old), ("/new", &mut new)] {
                    let sources = build["result"]["compilation_inputs"]["source_files"]
                        .as_object_mut()
                        .unwrap();
                    let sha = sources.remove(&format!("{root}/{path}")).unwrap();
                    sources.insert(format!("{root}/{neighbor}"), sha);
                }
                rejected(
                    &old,
                    &new,
                    &input,
                    "continuation delta changes a protected source or has no actual change",
                );
            }
        }
    }

    #[test]
    fn rejects_wrong_delta_groups() {
        for (group, path) in added_sources() {
            let (old, new, mut input) = fixture();
            let index = row_index(&input, group, &path);
            let row = input[group].as_array_mut().unwrap().remove(index);
            let other = if group == "d_rebuild" {
                "d_admission"
            } else {
                "d_rebuild"
            };
            input[other].as_array_mut().unwrap().push(row);
            rejected(
                &old,
                &new,
                &input,
                "continuation delta changes a protected source or has no actual change",
            );
        }
    }

    #[test]
    fn rejects_incomplete_actual_union() {
        for (group, path) in added_sources() {
            let (old, new, mut input) = fixture();
            let index = row_index(&input, group, &path);
            input[group].as_array_mut().unwrap().remove(index);
            rejected(
                &old,
                &new,
                &input,
                "actual compiled delta is not exactly d_rebuild union d_admission",
            );
            let (old, mut new, input) = fixture();
            new["result"]["compilation_inputs"]["source_files"]
                .as_object_mut()
                .unwrap()
                .remove(&format!("/new/{path}"));
            rejected(
                &old,
                &new,
                &input,
                "actual compiled delta is not exactly d_rebuild union d_admission",
            );
        }
    }

    #[test]
    fn rejects_duplicate_declarations_and_compiled_identities() {
        for (group, path) in added_sources() {
            let (old, new, mut input) = fixture();
            let index = row_index(&input, group, &path);
            let row = input[group][index].clone();
            input[group].as_array_mut().unwrap().push(row);
            rejected(&old, &new, &input, "continuation deltas overlap");
            let (old, mut new, input) = fixture();
            new["result"]["compilation_inputs"]["source_files"][format!("repo/{path}")] =
                json!("b".repeat(64));
            rejected(
                &old,
                &new,
                &input,
                "invalid or duplicate compiled source identity",
            );
        }
    }

    #[test]
    fn rejects_wrong_source_hashes() {
        for (group, path) in added_sources() {
            for field in ["before", "after"] {
                for (sha, reason) in [
                    (
                        "f".repeat(64),
                        "actual compiled delta is not exactly d_rebuild union d_admission",
                    ),
                    (
                        "not-a-sha256".to_owned(),
                        "continuation delta changes a protected source or has no actual change",
                    ),
                ] {
                    let (old, new, mut input) = fixture();
                    let index = row_index(&input, group, &path);
                    input[group][index][field] = json!(sha);
                    rejected(&old, &new, &input, reason);
                }
            }
            for root in ["/old", "/new"] {
                for (sha, reason) in [
                    (
                        "f".repeat(64),
                        "actual compiled delta is not exactly d_rebuild union d_admission",
                    ),
                    (
                        "not-a-sha256".to_owned(),
                        "invalid or duplicate compiled source identity",
                    ),
                ] {
                    let (mut old, mut new, input) = fixture();
                    let build = if root == "/old" { &mut old } else { &mut new };
                    build["result"]["compilation_inputs"]["source_files"]
                        [format!("{root}/{path}")] = json!(sha);
                    rejected(&old, &new, &input, reason);
                }
            }
        }
    }
}
