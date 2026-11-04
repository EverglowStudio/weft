//! One fixed, independently cloned E7097 baseline. No stopped-parent recursion.
use super::*;
use std::os::unix::fs::MetadataExt;

pub(super) const KIND: &str = "million-isolated-baseline-v1";
const E_SHA: &str = "62e59a80d27c37fb6d0a49ad66650aa830e2fd3393f78f1e158396a2662c88c4";
const NAMES: [&str; 14] = [
    "library.sqlite",
    "fixture.json",
    "identities.bin",
    "library.sqlite.metadata-transfer.json",
    "indexed-edit-local.json",
    "indexed-edit-sync.json",
    "views-input.json",
    "views-input-receipts.jsonl",
    "views-edit.json",
    "views_input_attempt",
    "views_edit_attempt",
    "query-witness-v2.json",
    "sync/graph.sqlite3",
    "sync/raw-sync.json",
];
const PHYSICAL: [&str; 7] = ["device", "inode", "mode", "uid", "gid", "bytes", "mtime_ns"];

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Paths {
    pub data_root: PathBuf,
    pub database: PathBuf,
    pub replica_root: PathBuf,
    pub sync_database: PathBuf,
    pub witness_root: PathBuf,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Program {
    format: u32,
    kind: String,
    attempt_id: String,
    historical_input: Anchor,
    pub clone_receipt: Anchor,
    execution_build: Anchor,
    d_query: Vec<Delta>,
    d_harness: Vec<Delta>,
    pub paths: Paths,
}

fn disjoint(left: &Path, right: &Path) -> bool {
    !left.starts_with(right) && !right.starts_with(left)
}

fn identity(program: &Program, action: Action, historical: &Input, recovery: &Value) -> Result<()> {
    let paths = &program.paths;
    let old_sync = Path::new(
        recovery["configuration"]["replica_root"]
            .as_str()
            .ok_or("old sync root missing")?,
    );
    require(
        program.format == 1
            && program.kind == KIND
            && action != Action::SettleOnly
            && uuid::Uuid::parse_str(&program.attempt_id)?
                .hyphenated()
                .to_string()
                == program.attempt_id
            && program.attempt_id != historical.attempt_id
            && paths.data_root.is_absolute()
            && paths.replica_root.is_absolute()
            && paths.database == paths.data_root.join("library.sqlite")
            && paths.sync_database == paths.replica_root.join("graph.sqlite3")
            && paths.witness_root
                == paths
                    .data_root
                    .join("million-successor-attempts")
                    .join(&program.attempt_id)
            && disjoint(&paths.data_root, &paths.replica_root)
            && [&paths.data_root, &paths.replica_root].iter().all(|root| {
                disjoint(root, &historical.historical_origin.root) && disjoint(root, old_sync)
            }),
        "isolated baseline requires a new fixed attempt and independent source/sync paths",
    )
}

pub(super) fn input(program: &Program, action: Action) -> Result<Input> {
    let mut historical: Input = serde_json::from_value(read(&program.historical_input)?)?;
    validate_input_identity(&historical)?;
    identity(program, action, &historical, &read(&historical.recovery)?)?;
    historical.attempt_id = program.attempt_id.clone();
    historical.execution_build = program.execution_build.clone();
    historical.d_query = program.d_query.clone();
    historical.d_harness = program.d_harness.clone();
    Ok(historical)
}

pub(super) fn summary(program: &Program) -> Value {
    json!({"historical_input": program.historical_input, "clone_receipt": program.clone_receipt,
        "paths": program.paths})
}

fn mapping_path(paths: &Paths, name: &str, recovery: &Value) -> Result<PathBuf> {
    if name == "sync/graph.sqlite3" {
        return Ok(paths.sync_database.clone());
    }
    if name == "sync/raw-sync.json" {
        return Ok(paths.replica_root.join("raw-sync.json"));
    }
    if name.ends_with("_attempt") {
        let filename = recovery["files_after"][name]["name"]
            .as_str()
            .ok_or("historical close filename missing")?;
        require(
            Path::new(filename).components().count() == 1 && filename.starts_with("views-attempt-"),
            "historical close filename is not one fixed basename",
        )?;
        return Ok(paths.data_root.join(filename));
    }
    Ok(paths.data_root.join(name))
}

fn physical(value: &Value) -> Result<()> {
    require(
        PHYSICAL
            .iter()
            .chain(["allocated_bytes"].iter())
            .all(|key| value[key].as_u64().is_some()),
        "clone file record omits a physical field or allocation observation",
    )
}

fn same_physical(left: &Value, right: &Value) -> Result<()> {
    physical(left)?;
    physical(right)?;
    require(
        PHYSICAL.iter().all(|key| left[key] == right[key]),
        "fixed source or clone file identity differs",
    )
}

fn live_file(path: &Path, record: &Value, stable_only: bool) -> Result<()> {
    physical(record)?;
    let metadata = std::fs::symlink_metadata(path)?;
    require(
        metadata.is_file()
            && !metadata.file_type().is_symlink()
            && metadata.nlink() == 1
            && path.canonicalize()? == path,
        "isolated file is not an independent canonical regular file",
    )?;
    let mtime = u64::try_from(
        i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec()),
    )?;
    require(
        record["device"] == metadata.dev()
            && record["inode"] == metadata.ino()
            && record["mode"] == (metadata.mode() & 0o7777)
            && record["uid"] == metadata.uid()
            && record["gid"] == metadata.gid()
            && (stable_only || (record["bytes"] == metadata.len() && record["mtime_ns"] == mtime)),
        "current isolated file differs from its actual clone receipt",
    )
}

fn exact_names(value: &Value) -> bool {
    value.as_object().is_some_and(|rows| {
        rows.len() == NAMES.len() && NAMES.iter().all(|name| rows.contains_key(*name))
    })
}

fn copy_proof(
    name: &str,
    source: &Value,
    target: &Value,
    copy: &Value,
    source_path: &Path,
    target_path: &Path,
) -> Result<()> {
    let database = matches!(name, "library.sqlite" | "sync/graph.sqlite3");
    require(
        source["path"] == json!(source_path)
            && target["path"] == json!(target_path)
            && copy["method"] == (if database { "clonefile" } else { "copy" })
            && copy["return_code"] == 0
            && copy["fallback"] == false
            && [
                "file_fsynced",
                "file_closed",
                "parent_fsynced",
                "parent_closed",
            ]
            .iter()
            .all(|key| copy[key] == true),
        "clone copy is not the declared exact independent source/destination",
    )?;
    physical(&source["record"])?;
    physical(&target["record"])?;
    require(
        source["record"]["bytes"] == target["record"]["bytes"]
            && (source["record"]["device"] != target["record"]["device"]
                || source["record"]["inode"] != target["record"]["inode"]),
        "copy aliases its source or changes byte length",
    )?;
    if database {
        require(
            source.get("sha256") == Some(&Value::Null)
                && target.get("sha256") == Some(&Value::Null),
            "DB clone proof must not fabricate a content digest",
        )
    } else {
        require(
            target["sha256"].as_str().is_some_and(valid_sha)
                && source["sha256"] == target["sha256"],
            "copied file lacks the same actual source and destination SHA",
        )
    }
}

fn receipt_shape(program: &Program, input: &Input, report: &Value) -> Result<()> {
    require(
        report["mode"] == "million-isolated-baseline-clone"
            && report["status"] == "passed"
            && report["finished"].is_string()
            && report["attempt_id"] == program.attempt_id
            && report["paths"] == json!(program.paths)
            && report["baseline"]["recovery"] == json!(input.recovery)
            && report["baseline"]["historical_input"] == json!(program.historical_input)
            && report["baseline"]["e_report"]["sha256"] == E_SHA
            && report["source_unchanged"] == true
            && report["all_files_closed"] == true
            && report["central_lock"]["held"] == false
            && report["central_lock"]["released"] == true
            && report["shutdown_errors"] == json!([])
            && report["postflight_errors"] == json!([])
            && ["before", "after"].iter().all(|side| {
                report["fd_checks"][side]["positive_probe"] == true
                    && report["fd_checks"][side]["no_other_fds"] == true
            })
            && exact_names(&report["source_files"])
            && exact_names(&report["clone_files"])
            && exact_names(&report["copies"]),
        "clone admission requires the complete actual closed fixed copy receipt",
    )?;
    for name in FILES.into_iter().chain([
        "successor_view_attempt",
        "successor_growth_attempt",
        "successor_witness_root",
    ]) {
        require(
            report["files_after"].get(name) == Some(&Value::Null),
            "clone receipt has a prior successor attempt",
        )?;
    }
    for prefix in ["library.sqlite", "sync/graph.sqlite3"] {
        for suffix in ["-wal", "-shm", "-journal"] {
            require(
                report["files_after"].get(format!("{prefix}{suffix}")) == Some(&Value::Null),
                "clone receipt omits a sidecar absence",
            )?;
        }
    }
    Ok(())
}

fn verify_e(input: &Input, recovery: &Value, report: &Value) -> Result<(Value, PathBuf)> {
    let e = read(&serde_json::from_value(
        report["baseline"]["e_report"].clone(),
    )?)?;
    let binding = read(&serde_json::from_value(e["binding"].clone())?)?;
    let state = &recovery["measurement"]["result"]["state"];
    let state_sha = format!("{:x}", Sha256::digest(serde_json::to_vec(state)?));
    let source = PathBuf::from(
        e["clonefile"]["destination"]
            .as_str()
            .ok_or("E clone destination missing")?,
    );
    require(
        e["status"] == "passed"
            && e["finished"].is_string()
            && e["clonefile"]["source"]
                == json!(
                    input
                        .historical_origin
                        .transfer
                        .as_ref()
                        .ok_or("transfer missing")?
                        .database
                )
            && e["clonefile"]["return_code"] == 0
            && e["clonefile"]["fallback"] == false
            && e["clonefile"]["fsynced"] == true
            && e["clonefile"]["descriptor_closed"] == true
            && e["postflight_errors"] == json!([])
            && e["central_lock"]["released"] == true
            && binding["anchors"]["closed"] == json!(input.recovery)
            && binding["exact"]["state"] == *state
            && e["result"]["complete_state_equal"] == true
            && ["before", "after"].iter().all(|side| {
                e[side]["normal_close"] == true
                    && e[side]["process"]["exit_code"] == 0
                    && e[side]["collector_exit_code"] == 0
                    && e[side]["measurement"]["state_before"]["local_state_hash"] == state_sha
                    && e[side]["measurement"]["state_after"]["local_state_hash"] == state_sha
            })
            && e["index"]["connection_closed"] == true
            && e["index"]["transaction"]["committed"] == true
            && e["index"]["transaction"]["total_changes_delta"] == 0
            && e["index"]["transaction"]["authorizer"] == json!({"create_index": 1, "denied": 0})
            && e["index"]["before"]["raw_state"] == e["index"]["after"]["raw_state"],
        "E must be the fixed closed same7097 single-index source",
    )?;
    for suffix in ["-wal", "-shm", "-journal"] {
        require(
            e["clone_after"].get(format!("{}{suffix}", source.display())) == Some(&Value::Null),
            "E clone was not recorded closed",
        )?;
    }
    Ok((e, source))
}

fn historical_sha(name: &str, input: &Input, recovery: &Value) -> Result<Option<String>> {
    let origin = &input.historical_origin;
    let sha = match name {
        "library.sqlite" | "sync/graph.sqlite3" | "identities.bin" => return Ok(None),
        "fixture.json" => origin.fixture_sha256.as_str(),
        "library.sqlite.metadata-transfer.json" => origin
            .transfer
            .as_ref()
            .ok_or("transfer binding missing")?
            .binding
            .sha256
            .as_str(),
        "query-witness-v2.json" => {
            recovery["functional_lineage"]["query_witness"]["after"]["record"]["sha256"]
                .as_str()
                .ok_or("query witness SHA missing")?
        }
        _ => recovery["files_after"][name]["sha256"]
            .as_str()
            .ok_or("historical copied SHA missing")?,
    };
    require(valid_sha(sha), "historical copied SHA invalid")?;
    Ok(Some(sha.into()))
}

fn historical_references(input: &Input, recovery: &Value) -> Result<()> {
    let names = [
        "indexed-edit-local.json",
        "indexed-edit-sync.json",
        "views-input.json",
        "views-input-receipts.jsonl",
        "views-edit.json",
        "views_input_attempt",
        "views_edit_attempt",
        "sync/raw-sync.json",
    ];
    require(
        input.historical_witnesses.len() == names.len(),
        "isolated historical anchor set differs",
    )?;
    let sync = PathBuf::from(
        recovery["configuration"]["replica_root"]
            .as_str()
            .ok_or("historical sync root missing")?,
    );
    let paths = Paths {
        data_root: input.historical_origin.root.clone(),
        database: PathBuf::new(),
        sync_database: sync.join("graph.sqlite3"),
        replica_root: sync,
        witness_root: PathBuf::new(),
    };
    for name in names {
        let anchor = input
            .historical_witnesses
            .get(name)
            .ok_or("explicit historical anchor missing")?;
        require(
            anchor.path == mapping_path(&paths, name, recovery)?
                && Some(anchor.sha256.clone()) == historical_sha(name, input, recovery)?,
            "historical anchor was rewritten as a clone or different receipt",
        )?;
    }
    Ok(())
}

fn legacy_live_record(initial: &Value, previous: &Value, sha: &str) -> Result<Value> {
    physical(initial)?;
    physical(previous)?;
    require(
        PHYSICAL
            .iter()
            .copied()
            .filter(|key| !matches!(*key, "inode" | "mtime_ns"))
            .all(|key| initial[key] == previous[key])
            && previous["sha256"] == sha,
        "adjacent legacy duplicate changed its original bytes, payload or stable identity",
    )?;
    Ok(previous.clone())
}

pub(super) fn admit(fixture: &Fixture, invocation: &Invocation, recovery: &Value) -> Result<()> {
    let program = invocation.isolated().ok_or("isolated program missing")?;
    let original: Input = serde_json::from_value(read(&program.historical_input)?)?;
    identity(program, invocation.action, &original, recovery)?;
    historical_references(&original, recovery)?;
    let report = read(&program.clone_receipt)?;
    receipt_shape(program, &invocation.input, &report)?;
    let (e, e_database) = verify_e(&invocation.input, recovery, &report)?;
    let predecessor = invocation
        .predecessor
        .as_ref()
        .map(|_| invocation.terminal())
        .transpose()?;
    if let Some(previous) = &predecessor {
        require(
            previous["successor_input"] == json!(invocation.input_anchor)
                && previous["configuration"]["data_root"] == json!(program.paths.data_root)
                && previous["process"]["exit_code"].is_i64()
                && previous["collector_exit_code"].is_i64()
                && previous["finished"].is_string(),
            "legacy witness identity requires this exact attempt's terminal predecessor",
        )?;
    }
    let old_root = &invocation.input.historical_origin.root;
    let old_sync = PathBuf::from(
        recovery["configuration"]["replica_root"]
            .as_str()
            .ok_or("old sync missing")?,
    );
    let e_root = e_database
        .parent()
        .and_then(Path::parent)
        .ok_or("E experiment root missing")?;
    for root in [&program.paths.data_root, &program.paths.replica_root] {
        require(
            root.canonicalize()? == *root && disjoint(root, e_root),
            "clone roots must be canonical and independent of E",
        )?;
    }
    require(
        fixture.root() == program.paths.data_root,
        "fixture did not open the actual isolated root",
    )?;
    let historical_paths = Paths {
        data_root: old_root.clone(),
        database: e_database.clone(),
        replica_root: old_sync.clone(),
        sync_database: old_sync.join("graph.sqlite3"),
        witness_root: PathBuf::new(),
    };
    for name in NAMES {
        let source = &report["source_files"][name];
        let target = &report["clone_files"][name];
        let copy = &report["copies"][name];
        let database = matches!(name, "library.sqlite" | "sync/graph.sqlite3");
        let source_path = if name == "library.sqlite" {
            e_database.clone()
        } else {
            mapping_path(&historical_paths, name, recovery)?
        };
        let target_path = mapping_path(&program.paths, name, recovery)?;
        copy_proof(name, source, target, copy, &source_path, &target_path)?;
        if name == "library.sqlite" {
            let old = &e["clone_after"][e_database.to_str().ok_or("E path UTF8")?];
            for (field, saved) in [
                ("device", "st_dev"),
                ("inode", "st_ino"),
                ("bytes", "st_size"),
                ("mtime_ns", "st_mtime_ns"),
            ] {
                require(
                    source["record"][field] == old[saved],
                    "E copy source identity differs",
                )?;
            }
            require(
                source["record"]["mode"].as_u64() == old["st_mode"].as_u64().map(|v| v & 0o7777),
                "E permissions differ",
            )?;
        } else {
            let expected = if name == "query-witness-v2.json" {
                &recovery["functional_lineage"]["query_witness"]["after"]["record"]
            } else {
                &recovery["files_after"][name]
            };
            same_physical(&source["record"], expected)?;
        }
        same_physical(&target["record"], &report["files_after"][name])?;
        if database {
            let stable = if name == "library.sqlite" {
                invocation.action != Action::Fresh
            } else {
                invocation.post_step == Some(post_grow::Step::Reopen)
            };
            live_file(&target_path, &target["record"], stable)?;
        } else {
            let sha = target["sha256"].as_str().ok_or("copied file SHA missing")?;
            require(
                valid_sha(sha)
                    && source["sha256"] == sha
                    && historical_sha(name, &invocation.input, recovery)?
                        .is_none_or(|old| old == sha),
                "copied historical bytes are not the original formula/receipt anchor",
            )?;
            if name != "sync/raw-sync.json" || invocation.post_step != Some(post_grow::Step::Reopen)
            {
                let current_record =
                    if matches!(name, "indexed-edit-local.json" | "indexed-edit-sync.json") {
                        predecessor
                            .as_ref()
                            .map(|previous| {
                                legacy_live_record(
                                    &target["record"],
                                    &previous["files_after"][name],
                                    sha,
                                )
                            })
                            .transpose()?
                    } else {
                        None
                    };
                live_file(
                    &target_path,
                    current_record.as_ref().unwrap_or(&target["record"]),
                    false,
                )?;
                require(
                    grow::file_digest(&target_path)? == sha,
                    "isolated historical file changed",
                )?;
            }
        }
    }
    for name in [
        "views-input.next.json",
        "views-edit.next.json",
        "growth.json",
        "growth.next.json",
        "indexed-edit-local.next.json",
        "indexed-edit-sync.next.json",
        "query-witness-v2.next.json",
    ] {
        require(
            !fixture.root().join(name).try_exists()?,
            "isolated root has an unexplained historical next/growth file",
        )?;
    }
    Ok(())
}

pub(super) fn witnesses(
    fixture: &Fixture,
    invocation: &Invocation,
    recovery: &Value,
) -> Result<Option<Anchor>> {
    let program = invocation.isolated().ok_or("isolated program missing")?;
    // admit() verified immutable copies, not historical live paths. Only step14
    // may observe a new marker, and only with the full same-attempt13b proof.
    if invocation.post_step == Some(post_grow::Step::Reopen) {
        let report = read(&program.clone_receipt)?;
        let marker = Anchor {
            path: program.paths.replica_root.join("raw-sync.json"),
            sha256: report["clone_files"]["sync/raw-sync.json"]["sha256"]
                .as_str()
                .ok_or("copied marker SHA missing")?
                .into(),
        };
        return Ok(Some(post_grow::sync_advance(
            invocation,
            recovery,
            &marker,
            &fixture
                .successor
                .as_ref()
                .ok_or("successor context missing")?
                .expected_after,
        )?));
    }
    Ok(None)
}

pub(super) fn check_sync_target(
    program: &Program,
    recovery: &Value,
    root: &Path,
    state: &ItemSpaceState,
) -> Result<()> {
    let expected: ItemSpaceState = serde_json::from_value(
        recovery["functional_lineage"]["same_sync_identity"]["target_after"].clone(),
    )?;
    require(
        root == program.paths.replica_root && state == &expected && expected.pending == 0,
        "new sync clone is not the complete original closed6172 target state",
    )
}

#[cfg(test)]
mod tests;
