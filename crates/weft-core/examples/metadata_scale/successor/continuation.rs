//! One current recovery terminal and one old witness generation, for 13a/13b/14 only.
//! Expected state comes from closed growth and validated114, never from Store.
use super::*;

const INPUT_SHA: &str = "c1d54bc7a18b43ed813894eca93adadd060746eb678c15ad275050dc672fa47d";
const OLD_BUILD: &str = "daeda2adcb634fc0f7b4452ebd0b29293440d9e7929ba94080f8da95071657d7";
const LAST_SHA: &str = "dd382705ab8008a979e488adb3f0d4708b1195078babd6723bded8c0337da6b5";

const REBUILD_READS: &str = "crates/weft-storage/src/items/projection/rebuild_reads.rs";
const REBUILD_READS_SHA: &str = "014ffa8b2895ccca82c22701d2f4cc5cf518ac0814d275a6fcc5f5d1769debc6";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Validation {
    command: Anchor,
    exit: Anchor,
    stdout: Anchor,
    stderr: Anchor,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    format: u32,
    kind: String,
    pub continuation_id: String,
    source_input: Anchor,
    previous_attempt: Anchor,
    failed_rebuild: Anchor,
    stopped_terminal: Anchor,
    pub last_validated: Anchor,
    last_validation: Validation,
    pub recovery: Anchor,
    pub execution_build: Anchor,
    witness_sources: BTreeMap<String, Anchor>,
    d_rebuild: Vec<Delta>,
    d_admission: Vec<Delta>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecoveryTerminal {
    format: u32,
    kind: String,
    report: Anchor,
    outer_wait: Anchor,
}

pub(super) struct Bound {
    pub anchor: Anchor,
    pub input: Input,
    pub recovery: Value,
    pub last: Value,
    pub witness_origin: Origin,
    pub growth_formula: String,
    pub view_formula: String,
}

fn raw(anchor: &Anchor) -> Result<Vec<u8>> {
    require(
        anchor.path.is_absolute()
            && valid_sha(&anchor.sha256)
            && grow::file_digest(&anchor.path)? == anchor.sha256,
        "continuation source Anchor differs",
    )?;
    Ok(std::fs::read(&anchor.path)?)
}

pub(super) fn compile_delta(old: &Value, new: &Value, input: &Input) -> Result<()> {
    for field in [
        "suite",
        "example",
        "profile",
        "features",
        "cargo_lock_sha256",
    ] {
        require(
            !old["result"][field].is_null() && old["result"][field] == new["result"][field],
            "continuation build profile/dependencies differ",
        )?;
    }
    let old = compiled_sources(old)?;
    let new = compiled_sources(new)?;
    let names: BTreeSet<_> = old.keys().chain(new.keys()).collect();
    let actual: BTreeMap<_, _> = names
        .into_iter()
        .filter_map(|name| {
            (old.get(name) != new.get(name)).then(|| {
                (
                    name.clone(),
                    (old.get(name).cloned(), new.get(name).cloned()),
                )
            })
        })
        .collect();
    let mut declared = BTreeMap::new();
    require(
        !input.d_rebuild.is_empty() && !input.d_admission.is_empty(),
        "both actual deltas required",
    )?;
    require(
        input.d_rebuild.iter().any(|row| {
            row.path == REBUILD_READS
                && row.before.is_none()
                && row.after.as_deref() == Some(REBUILD_READS_SHA)
        }),
        "exact new rebuild reads helper required",
    )?;
    for (admission, rows) in [(false, &input.d_rebuild), (true, &input.d_admission)] {
        for row in rows {
            let allowed = if admission {
                [
                    "successor.rs",
                    "successor/continuation.rs",
                    "successor/isolated.rs",
                    "successor/post_grow.rs",
                    "grow.rs",
                    "view_input.rs",
                    "edit.rs",
                    "timing.rs",
                ]
                .iter()
                .any(|p| row.path == format!("{SOURCE_DIR}{p}"))
            } else {
                row.path == "crates/weft-storage/src/repository.rs"
                    || row.path == REBUILD_READS
                    || [
                        "rebuild.rs",
                        "projection.rs",
                        "graph_schema.rs",
                        "apply_timing.rs",
                        "graph_index.rs",
                        "graph_index/auxiliary.rs",
                        "mutation.rs",
                        "persistence.rs",
                        "transport.rs",
                    ]
                    .iter()
                    .any(|p| row.path == format!("crates/weft-storage/src/items/{p}"))
            };
            require(
                allowed
                    && row.before.as_ref().is_none_or(|v| valid_sha(v))
                    && row.after.as_ref().is_some_and(|v| valid_sha(v))
                    && row.before != row.after,
                "continuation delta changes a protected source or has no actual change",
            )?;
            require(
                declared
                    .insert(
                        format!("repo/{}", row.path),
                        (row.before.clone(), row.after.clone()),
                    )
                    .is_none(),
                "continuation deltas overlap",
            )?;
        }
    }
    require(
        actual == declared,
        "actual compiled delta is not exactly d_rebuild union d_admission",
    )
}

pub(super) fn load(anchor: Anchor, source: &Anchor, original: &super::Input) -> Result<Bound> {
    let input: Input = serde_json::from_value(read(&anchor)?)?;
    require(
        input.format == 3
            && input.kind == "million-rebuild-continuation-current"
            && uuid::Uuid::parse_str(&input.continuation_id)?
                .hyphenated()
                .to_string()
                == input.continuation_id
            && input.continuation_id != original.attempt_id
            && input.source_input == *source
            && source.sha256 == INPUT_SHA
            && original.execution_build.sha256 == OLD_BUILD
            && input.last_validated.sha256 == LAST_SHA
            && input.execution_build != original.execution_build,
        "continuation current schema or original business identity differs",
    )?;
    // Read the exact historical input as data; never run its live admission or recurse its failures.
    let previous = read(&input.previous_attempt)?;
    require(
        previous["source_input"] == json!(source)
            && previous["last_validated"] == json!(input.last_validated)
            && previous["continuation_id"] != input.continuation_id
            && previous["execution_build"] != json!(input.execution_build)
            && previous["recovery"] != json!(input.recovery),
        "previous attempt binding differs",
    )?;
    let previous_build = read(&serde_json::from_value(
        previous["execution_build"].clone(),
    )?)?;
    let failed = read(&input.failed_rebuild)?;
    let stopped = read(&input.stopped_terminal)?;
    let last = read(&input.last_validated)?;
    require(
        failed["continuation_input"] == json!(input.previous_attempt)
            && failed["continuation_id"] == previous["continuation_id"]
            && failed["successor_input"] == json!(source)
            && failed["predecessor"] == previous["recovery"]
            && failed["business_predecessor"] == json!(input.last_validated)
            && failed["build_receipt"]["path"] == previous["execution_build"]["path"]
            && failed["build_receipt"]["sha256"] == previous["execution_build"]["sha256"]
            && previous_build["status"] == "passed"
            && failed["build_receipt"]["executable_sha256"]
                == previous_build["result"]["executable_sha256"]
            && failed["native_command"][0] == previous_build["result"]["executable"]
            && failed["status"] == "failed"
            && failed["step"] == "13a-rebuild-only"
            && failed["action"] == "post-grow"
            && failed["formal_case"].is_null()
            && failed["process"]["exit_code"] == -15
            && failed["collector_exit_code"] == 1
            && failed["timeout_seconds"].as_f64() == Some(7200.0)
            && failed["measurement"].is_null()
            && failed["validation"].is_null()
            && failed["closure"]["normal_close"].is_null()
            && failed["source_validation"] == json!({"before":"passed", "after":"passed"})
            && failed["lock_closure"] == json!({"acquired":true,"released":true,"error":null})
            && failed["shutdown_errors"] == json!([])
            && ["before", "after"].iter().all(|side| {
                failed["fd_checks"][side]["positive_probe"] == true
                    && failed["fd_checks"][side]["no_other_fds"] == true
                    && failed["fd_checks"][side]["open_files"] == json!([])
            }),
        "current failed rebuild source/wait/FD/lock evidence differs",
    )?;
    require(
        stopped["continuation_input"] == json!(input.previous_attempt)
            && stopped["status"] == "resources_settled_business_unknown"
            && stopped["report"] == json!(input.failed_rebuild)
            && stopped["former_recovery"] == previous["recovery"]
            && stopped["last_business_predecessor"] == json!(input.last_validated)
            && stopped["normal_close"].is_null()
            && stopped["current_G_verified"] == false
            && stopped["expected_grown"] == last["validation"]["last_state"]
            && failed["expected_grown"] == last["validation"]["last_state"]
            && stopped["last_files_after"] == failed["files_after"],
        "stopped history must remain failed/unknown",
    )?;
    let sequence_ref: Anchor = serde_json::from_value(stopped["sequence"].clone())?;
    let sequence = read(&sequence_ref)?;
    let call = &sequence["last_controller_call"];
    let wait = read(&serde_json::from_value(call["exit"].clone())?)?;
    let command = read(&serde_json::from_value(call["command"].clone())?)?;
    let outer_ref: Anchor = serde_json::from_value(stopped["outer_wait_ref"].clone())?;
    let outer = read(&outer_ref)?;
    let outer_command = read(&serde_json::from_value(outer["command"].clone())?)?;
    require(
        sequence["status"] == "stopped"
            && sequence["actual_reports"] == json!([])
            && sequence["last_validated_report"].is_null()
            && sequence["terminal_predecessor"].is_null()
            && sequence["execution_build"] == previous["execution_build"]
            && sequence["recovery"] == previous["recovery"]
            && stopped["controller_wait"] == call["exit"]
            && wait["waited"] == true
            && wait["exit_code"] == 1
            && wait["error"].is_null()
            && command["action"] == "run"
            && command["step"] == "13a-rebuild-only"
            && command["reference"] == previous["recovery"]
            && command["argv"].is_array()
            && outer == stopped["outer_wait"]
            && outer["waited"] == true
            && outer["exit_code"] == 1
            && outer["error"].is_null()
            && outer_command["argv"].is_array(),
        "current stopped driver actual waits missing",
    )?;
    require(
        raw(&serde_json::from_value(call["stdout"].clone())?)?
            == format!("{}\n", input.failed_rebuild.path.display()).as_bytes()
            && !raw(&serde_json::from_value(call["stderr"].clone())?)?.is_empty(),
        "current failed controller outputs differ",
    )?;
    let former_terminal: RecoveryTerminal = serde_json::from_value(read(
        &serde_json::from_value(previous["recovery"].clone())?,
    )?)?;
    let former = read(&former_terminal.report)?;
    recovery_files(
        &former["files_after"],
        &failed["files_before"],
        &failed["files_after"],
        false,
    )?;
    require(
        closed_report(&last)
            && last["step"] == "12-grown-matrix"
            && last["formal_case"] == "large_shuffle_max"
            && last["successor_input"] == json!(source)
            && last["measurement"]["successor"]["execution_build"]
                == json!(original.execution_build),
        "business predecessor must be actual old-build114",
    )?;
    require(
        input.last_validation.command.sha256
            == "ef320995c0f7fca3404d1df8b0919cbf006ed8c05d7321c47381279e8bda136a"
            && input.last_validation.exit.sha256
                == "26ce9e9c49e7f6174f25c22084af98b6d5b3766ddcfc72ed2945d14819d61aa3"
            && input.last_validation.stdout.sha256
                == "765e5932830506e91fb6fce1a39b14761c0132c18fbfc3662b64058c472c3f29"
            && input.last_validation.stderr.sha256
                == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "old validation must be the pinned original229 files",
    )?;
    let command = read(&input.last_validation.command)?;
    let exit = read(&input.last_validation.exit)?;
    let validated: Value = serde_json::from_slice(&raw(&input.last_validation.stdout)?)?;
    require(
        command["action"] == "validate"
            && command["reference"] == json!(input.last_validated)
            && exit["waited"] == true
            && exit["exit_code"] == 0
            && exit["error"].is_null()
            && raw(&input.last_validation.stderr)?.is_empty()
            && validated["validation"].is_object()
            && validated["validation"] == last["validation"]
            && validated["base"] == last["validation"]
            && validated["fresh"]["fresh_whole_view"] == true
            && validated["growth"].is_object(),
        "original complete validation output and actual wait required",
    )?;
    let terminal: RecoveryTerminal = serde_json::from_value(read(&input.recovery)?)?;
    require(
        terminal.format == 1 && terminal.kind == "million-rebuild-recovery-terminal-v1",
        "recovery terminal format differs",
    )?;
    let recovery = read(&terminal.report)?;
    let recovery_build = read(&Anchor {
        path: serde_json::from_value(recovery["build_receipt"]["path"].clone())?,
        sha256: serde_json::from_value(recovery["build_receipt"]["sha256"].clone())?,
    })?;
    require(
        recovery_build["status"] == "passed"
            && recovery_build["result"]["suite"] == "transfer"
            && recovery["build_receipt"]["executable_sha256"]
                == recovery_build["result"]["executable_sha256"]
            && recovery["native_command"][0] == recovery_build["result"]["executable"]
            && recovery["sources"]["transfer"]["sha256"]
                == recovery_build["result"]["source_snapshot"]["sha256"],
        "recovery actual transfer build/source differs",
    )?;

    let outer = read(&terminal.outer_wait)?;
    require(
        outer["waited"] == true
            && outer["exit_code"] == 0
            && outer["error"].is_null()
            && outer["command"].is_object()
            && outer["duration_seconds"]
                .as_f64()
                .is_some_and(|v| v.is_finite() && v >= 0.0),
        "recovery outer actual wait missing",
    )?;
    let outer_command = read(&serde_json::from_value(outer["command"].clone())?)?;
    require(
        outer_command["argv"].is_array(),
        "recovery outer command missing",
    )?;
    require(
        recovery["mode"] == "million-rebuild-recovery"
            && recovery["status"] == "passed"
            && recovery["predecessor"] == json!(input.stopped_terminal)
            && recovery["failed_rebuild"] == json!(input.failed_rebuild)
            && recovery["business_predecessor"] == json!(input.last_validated)
            && recovery["successor_input"] == json!(source)
            && recovery["configuration"] == failed["configuration"]
            && recovery["database"]
                == json!(
                    Path::new(
                        recovery["configuration"]["data_root"]
                            .as_str()
                            .ok_or("data root missing")?
                    )
                    .join("library.sqlite")
                )
            && recovery["timeout_seconds"].as_f64() == Some(7200.0)
            && recovery["process"]["exit_code"] == 0
            && recovery["collector_exit_code"] == 0
            && recovery["measurement"]["status"] == "passed"
            && recovery["measurement"]["business_status"] == "passed"
            && recovery["measurement"]["resources"]["owner_instances"] == 1
            && recovery["measurement"]["resources"]["owner_closed"] == true
            && recovery["result"]["recovery_passed"] == true
            && recovery["result"]["formal_rebuild_passed"] == false
            && recovery["result"]["old_failure_preserved"] == true
            && recovery["all_wrappers_waited"] == true
            && recovery["children"]["serve"]["wait4"]["exit_code"] == 0
            && recovery["children"]["serve"]["exit_code"] == 0
            && recovery["identity_map"] == json!({"owned": false, "closed": null})
            && recovery["closure"]["normal_close"] == true
            && recovery["closure"]["errors"] == json!([])
            && recovery["closure"]["unknown"] == false
            && recovery["shutdown_errors"] == json!([])
            && recovery["source_validation"] == json!({"before":"passed", "after":"passed"})
            && recovery["lock_closure"] == json!({"acquired":true,"released":true,"error":null})
            && ["before", "after"].iter().all(|side| {
                recovery["fd_checks"][side]["positive_probe"] == true
                    && recovery["fd_checks"][side]["no_other_fds"] == true
                    && recovery["fd_checks"][side]["open_files"] == json!([])
            }),
        "recovery actual close/source/FD/lock evidence incomplete",
    )?;
    let state = &last["validation"]["last_state"];
    require(
        state.is_object()
            && last["expected_grown"] == *state
            && last["measurement"]["result"]["state"] == *state
            && recovery["expected_state"] == *state
            && recovery["result"]["state"] == *state
            && recovery["measurement"]["result"]["source_before"] == *state
            && recovery["measurement"]["result"]["source_after"] == *state,
        "recovery changed complete validated G",
    )?;
    recovery_files(
        &failed["files_after"],
        &recovery["files_before"],
        &recovery["files_after"],
        true,
    )?;
    let build = read(&original.execution_build)?;
    let compiled = compiled_sources(&build)?;
    let mut bytes = BTreeMap::new();
    require(
        input.witness_sources.len() == 4,
        "four old actual formula sources required",
    )?;
    for name in ["model.rs", "grow.rs", "view_input.rs", "view_oracle.rs"] {
        let a = input
            .witness_sources
            .get(name)
            .ok_or("witness source absent")?;
        require(
            compiled.get(&format!("repo/{SOURCE_DIR}{name}")) == Some(&a.sha256),
            "witness source not old actual compiled bytes",
        )?;
        bytes.insert(name, raw(a)?);
    }
    let mut growth = Sha256::new();
    growth.update(b"metadata-query-growth-v1");
    growth.update(b"grow-v1-deciles-v1");
    growth.update(&bytes["model.rs"]);
    growth.update(&bytes["grow.rs"]);
    let growth_formula = format!("{:x}", growth.finalize());
    let mut view = Sha256::new();
    view.update(&bytes["view_input.rs"]);
    view.update(&bytes["view_oracle.rs"]);
    let view_formula = format!("{:x}", view.finalize());
    let mut origin = serde_json::to_value(&original.historical_origin)?;
    origin["build_report"] = json!(original.execution_build);
    origin["executable_sha256"] = build["result"]["executable_sha256"].clone();
    origin["formula_sha256"] = json!(growth_formula);
    origin["root"] = recovery["configuration"]["data_root"].clone();
    origin["transfer"]["database"] = recovery["database"].clone();
    let mut recorded = last["files_after"][FILES[3]]["progress"]["origin"].clone();
    recorded["views"] = Value::Null;
    require(
        origin == recorded,
        "old growth origin differs from original fixed input/build/formula",
    )?;
    let witness_origin = serde_json::from_value(origin)?;
    Ok(Bound {
        anchor,
        input,
        recovery,
        last,
        witness_origin,
        growth_formula,
        view_formula,
    })
}

fn physical(value: &Value) -> Value {
    let mut value = value.clone();
    if let Some(v) = value.as_object_mut() {
        v.remove("allocated_bytes");
    }
    value
}

fn recovery_files(failed: &Value, before: &Value, after: &Value, settled: bool) -> Result<()> {
    let before = before.as_object().ok_or("recovery before missing")?;
    let after = after.as_object().ok_or("recovery after missing")?;
    require(
        before.len() == 40
            && before.keys().eq(after.keys())
            && failed
                .as_object()
                .is_some_and(|v| v.keys().eq(before.keys())),
        "recovery full snapshot domain differs",
    )?;
    for (name, row) in before {
        require(
            physical(row) == physical(&failed[name]),
            "recovery does not start at actual stopped postimage",
        )?;
        if !matches!(
            name.as_str(),
            "library.sqlite"
                | "library.sqlite-wal"
                | "library.sqlite-shm"
                | "library.sqlite-journal"
        ) {
            require(
                physical(row) == physical(&after[name]),
                "recovery changed an immutable input or replica",
            )?;
        }
    }
    for name in ["device", "inode", "mode", "uid", "gid"] {
        require(
            before["library.sqlite"][name].is_number()
                && before["library.sqlite"][name] == after["library.sqlite"][name],
            "recovery replaced the source database",
        )?;
    }
    require(
        !settled
            || ["-wal", "-shm", "-journal"]
                .iter()
                .all(|suffix| after[&format!("library.sqlite{suffix}")].is_null()),
        "recovery sidecars remain",
    )
}

pub(super) fn admit(fixture: &mut Fixture, terminal: &Value) -> Result<()> {
    let context = fixture.successor.as_ref().ok_or("successor missing")?;
    let invocation = &context.invocation;
    let c = invocation
        .continuation
        .as_ref()
        .ok_or("continuation missing")?;
    let step = invocation.post_step.ok_or("continuation step missing")?;
    let previous = invocation
        .predecessor
        .as_ref()
        .ok_or("continuation predecessor missing")?;
    let business = if step == post_grow::Step::Rebuild {
        require(
            *previous == c.input.recovery && *terminal == c.recovery,
            "13a requires exact recovered terminal",
        )?;
        &c.last
    } else {
        let wanted = if step == post_grow::Step::Sync {
            "13a-rebuild-only"
        } else {
            "13b-sync-only"
        };
        let native = &terminal["measurement"]["successor"];
        require(
            matches!(step, post_grow::Step::Sync | post_grow::Step::Reopen)
                && closed_report(terminal)
                && terminal["step"] == wanted
                && terminal["formal_case"].is_null()
                && terminal["continuation_input"] == json!(c.anchor)
                && terminal["continuation_id"] == c.input.continuation_id
                && terminal["witness_execution_build"] == json!(invocation.input.execution_build)
                && native["continuation_input"] == json!(c.anchor)
                && native["continuation_id"] == c.input.continuation_id
                && native["action"] == "post-grow"
                && native["post_step"] == wanted
                && native["input"] == json!(invocation.input_anchor)
                && native["attempt_id"] == invocation.input.attempt_id
                && native["execution_build"] == json!(invocation.execution_build())
                && native["witness_execution_build"] == json!(invocation.input.execution_build)
                && terminal["validation"].is_object(),
            "continuation requires adjacent same-build successful terminal",
        )?;
        terminal
    };
    let formal: Anchor = serde_json::from_value(c.last["formal_view"].clone())?;
    require(
        business["formal_view"] == json!(formal),
        "continuation cannot replace old formal View",
    )?;
    validate_formal_view(fixture, &read(&formal)?)?;
    require(
        !witness_root(fixture).join(FILES[4]).try_exists()?,
        "continuation cannot recover pending growth",
    )?;
    let (_, progress) = grow::anchor_json(&witness_root(fixture).join(FILES[3]))?;
    require(
        progress == c.last["files_after"][FILES[3]]["progress"]
            && progress == terminal["files_after"][FILES[3]]["progress"],
        "continuation growth witness drift",
    )?;
    let expected = post_grow::complete_state(&progress, &context.expected_after)?;
    let state = json!(expected);
    require(
        business["measurement"]["result"]["state"] == state
            && business["validation"]["last_state"] == state
            && c.last["validation"]["last_state"] == state,
        "continuation G must derive from closed growth",
    )?;
    for (alias, prefix, id) in [
        (
            "successor_growth_attempt",
            "million-successor-growth-attempt",
            progress["attempt_id"].clone(),
        ),
        (
            "successor_view_attempt",
            "million-successor-view-attempt",
            c.last["files_after"][FILES[1]]["progress"]["close_id"].clone(),
        ),
    ] {
        let id = id.as_str().ok_or("close identity missing")?;
        require(
            uuid::Uuid::parse_str(id)?.hyphenated().to_string() == id,
            "noncanonical close identity",
        )?;
        let name = format!("{prefix}-{id}.json");
        require(
            terminal["files_after"][alias]["name"] == name
                && terminal["files_after"][alias]["sha256"].as_str()
                    == Some(grow::file_digest(&witness_root(fixture).join(&name))?.as_str())
                && physical(&terminal["files_after"][alias])
                    == physical(&c.last["files_after"][alias]),
            "original close receipt changed",
        )?;
    }
    let context = fixture.successor.as_mut().ok_or("successor missing")?;
    context.formal_view = Some(formal);
    context.expected_grown = Some(expected);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input_value() -> Value {
        let a = json!({"path":"/mock/anchor", "sha256":"a".repeat(64)});
        json!({
            "format":3, "kind":"million-rebuild-continuation-current",
            "continuation_id":"00000000-0000-0000-0000-000000000002",
            "source_input":a, "previous_attempt":a, "failed_rebuild":a,
            "stopped_terminal":a, "last_validated":a, "recovery":a, "execution_build":a,
            "last_validation":{"command":a,"exit":a,"stdout":a,"stderr":a},
            "witness_sources":{}, "d_rebuild":[], "d_admission":[]
        })
    }

    #[test]
    fn current_input_replaces_old_stopped_sequence() -> Result<()> {
        let value = input_value();
        let input: Input = serde_json::from_value(value.clone())?;
        assert_eq!(input.format, 3);
        assert_eq!(input.kind, "million-rebuild-continuation-current");
        let mut old = value.clone();
        let a = old
            .as_object_mut()
            .unwrap()
            .remove("previous_attempt")
            .unwrap();
        old["stopped_sequence"] = a;
        assert!(serde_json::from_value::<Input>(old).is_err());
        let mut extra = value;
        extra["stopped_sequence"] = json!({"path":"/mock/old", "sha256":"b".repeat(64)});
        assert!(serde_json::from_value::<Input>(extra).is_err());
        Ok(())
    }

    fn snapshots() -> (Value, Value) {
        let mut before = serde_json::Map::new();
        for n in 0..36 {
            before.insert(
                format!("immutable-{n}"),
                json!({"sha256":"b".repeat(64), "value":n}),
            );
        }
        before.insert(
            "library.sqlite".into(),
            json!({"device":1,"inode":2,"mode":384,"uid":501,"gid":20,"bytes":100}),
        );
        for name in [
            "library.sqlite-wal",
            "library.sqlite-shm",
            "library.sqlite-journal",
        ] {
            before.insert(name.into(), Value::Null);
        }
        before.insert(
            "library.sqlite-journal".into(),
            json!({"inode":3,"bytes":50}),
        );
        let mut after = before.clone();
        after.insert("library.sqlite-journal".into(), Value::Null);
        (Value::Object(before), Value::Object(after))
    }

    #[test]
    fn current_recovery_keeps_full_physical_domain_and_database_object() -> Result<()> {
        let (before, after) = snapshots();
        recovery_files(&before, &before, &after, true)?;
        let mut wrong = after.clone();
        wrong["library.sqlite"]["inode"] = json!(9);
        assert!(recovery_files(&before, &before, &wrong, true).is_err());
        wrong = after.clone();
        wrong["immutable-0"]["value"] = json!(99);
        assert!(recovery_files(&before, &before, &wrong, true).is_err());
        wrong = after.clone();
        wrong.as_object_mut().unwrap().remove("immutable-1");
        assert!(recovery_files(&before, &before, &wrong, true).is_err());
        assert!(recovery_files(&before, &before, &before, true).is_err());
        Ok(())
    }

    fn reads_delta_fixture() -> Result<(Value, Value, Input)> {
        let projection = "crates/weft-storage/src/items/projection.rs";
        let admission = format!("{SOURCE_DIR}successor/continuation.rs");
        let old_sources: BTreeMap<_, _> = [
            (format!("/old/{projection}"), "a".repeat(64)),
            (format!("/old/{admission}"), "b".repeat(64)),
        ]
        .into();
        let new_sources: BTreeMap<_, _> = [
            (format!("/new/{projection}"), "c".repeat(64)),
            (format!("/new/{admission}"), "d".repeat(64)),
            (
                format!("/new/{REBUILD_READS}"),
                REBUILD_READS_SHA.to_owned(),
            ),
        ]
        .into();
        let build = |repository: &str, sources: BTreeMap<String, String>| {
            json!({
                "status":"passed", "result":{"repository":repository,"suite":"scale","example":"metadata_scale",
                    "profile":"profiling","features":[],"cargo_lock_sha256":"e".repeat(64),
                    "compilation_inputs":{"source_files":sources}}
            })
        };
        let mut value = input_value();
        value["d_rebuild"] = json!([
            {"path":projection,"before":"a".repeat(64),"after":"c".repeat(64)},
            {"path":REBUILD_READS,"before":null,"after":REBUILD_READS_SHA}
        ]);
        value["d_admission"] =
            json!([{"path":admission,"before":"b".repeat(64),"after":"d".repeat(64)}]);
        Ok((
            build("/old", old_sources),
            build("/new", new_sources),
            serde_json::from_value(value)?,
        ))
    }

    #[test]
    fn rebuild_reads_requires_exact_new_source() -> Result<()> {
        let (old, new, mut input) = reads_delta_fixture()?;
        compile_delta(&old, &new, &input)?;
        input.d_rebuild[1].after = Some("f".repeat(64));
        assert!(compile_delta(&old, &new, &input).is_err());
        input.d_rebuild[1].after = Some(REBUILD_READS_SHA.to_owned());
        input.d_rebuild[1].before = Some("a".repeat(64));
        assert!(compile_delta(&old, &new, &input).is_err());
        input.d_rebuild[1].before = None;
        input.d_rebuild.pop();
        assert!(compile_delta(&old, &new, &input).is_err());
        Ok(())
    }

    #[test]
    fn rebuild_reads_rejects_neighbors_duplicates_and_incomplete_union() -> Result<()> {
        let (old, mut new, mut input) = reads_delta_fixture()?;
        input.d_rebuild.push(Delta {
            path: REBUILD_READS.into(),
            before: None,
            after: Some(REBUILD_READS_SHA.into()),
        });
        assert!(compile_delta(&old, &new, &input).is_err());
        input.d_rebuild.pop();
        let neighbor = "crates/weft-storage/src/items/projection/rebuild_reads_tests.rs";
        input.d_rebuild.push(Delta {
            path: neighbor.into(),
            before: None,
            after: Some("f".repeat(64)),
        });
        new["result"]["compilation_inputs"]["source_files"][format!("/new/{neighbor}")] =
            json!("f".repeat(64));
        assert!(compile_delta(&old, &new, &input).is_err());
        input.d_rebuild.pop();
        assert!(compile_delta(&old, &new, &input).is_err());
        let (old, mut new, input) = reads_delta_fixture()?;
        new["result"]["compilation_inputs"]["source_files"]
            .as_object_mut()
            .unwrap()
            .remove(&format!("/new/{REBUILD_READS}"));
        assert!(compile_delta(&old, &new, &input).is_err());
        Ok(())
    }
}
