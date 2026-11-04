//! Two fixed stopped View cycles, their explicit settlements, then one fresh cycle.
//! Historical bytes are read under their executed build; current code has its own build.
use super::*;
use std::io::Write;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Program {
    pub format: u32,
    pub kind: String,
    pub attempt_id: String,
    pub execution_build: Anchor,
    pub d_query: Vec<Delta>,
    pub d_harness: Vec<Delta>,
    pub parent: Parent,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub(super) enum Parent {
    StoppedView {
        input: Anchor,
        report: Anchor,
        sources: BTreeMap<String, Anchor>,
    },
    StoppedSuccessor {
        input: Anchor,
        report: Anchor,
        sources: BTreeMap<String, Anchor>,
        history: History,
    },
    SettledView {
        input: Anchor,
        report: Anchor,
    },
}

#[derive(Clone)]
pub(super) struct Settlement {
    input: Anchor,
    program: Program,
    report: Value,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct History {
    input: Anchor,
    report: Anchor,
}

#[derive(Clone)]
pub(super) struct Stopped {
    pub input_anchor: Anchor,
    report_anchor: Anchor,
    pub executed: Input,
    pub report: Value,
    sources: BTreeMap<String, Anchor>,
    root: PathBuf,
    marker_kind: &'static str,
}

#[derive(Clone)]
pub(super) struct Bound {
    pub original: Input,
    pub stopped: Stopped,
    historical_stop: Stopped,
    historical_settlement: Settlement,
    settlement: Option<Settlement>,
}

fn identity(program: &Program) -> Result<()> {
    require(
        program.format == 2
            && program.kind == KIND
            && uuid::Uuid::parse_str(&program.attempt_id)?
                .hyphenated()
                .to_string()
                == program.attempt_id,
        "current executor requires the explicit settled-parent input format",
    )
}

fn terminal_stop(report: &Value, input: &Anchor, root: &Path, collector: i64) -> Result<()> {
    require(
        report["successor_input"] == json!(input)
            && report["phase"] == "view-probe"
            && report["status"] == "failed"
            && report["process"]["exit_code"] == -15
            && report["collector_exit_code"] == collector
            && report["measurement"].is_null()
            && report["closure"]["normal_close"].is_null()
            && report["finished"].is_string()
            && report["predecessor"].is_null()
            && report["formal_view"].is_null()
            && report["configuration"]["data_root"] == json!(root),
        "parent must be the exact terminal stopped fresh, never passed, rebaselined or normally closed",
    )
}

fn unique_attempts(attempts: &[&str]) -> Result<()> {
    require(
        attempts.iter().copied().collect::<BTreeSet<_>>().len() == attempts.len(),
        "new attempts cannot reuse either stopped command namespace or a settlement UUID",
    )
}

fn second_parent(
    parent: &Parent,
) -> Result<(&Anchor, &Anchor, &BTreeMap<String, Anchor>, &History)> {
    let Parent::StoppedSuccessor {
        input,
        report,
        sources,
        history,
    } = parent
    else {
        return Err("this executor requires the explicit second stopped-successor parent".into());
    };
    Ok((input, report, sources, history))
}

fn history_link(stopped: &Program, history: &History, settled: &Program) -> Result<()> {
    require(
        json!(stopped.parent)
            == json!({"kind": "settled-view", "input": history.input, "report": history.report})
            && matches!(settled.parent, Parent::StoppedView { .. }),
        "fixed history must be the stopped successor's one closed settlement of the original stopped View",
    )
}

pub(super) fn resolve(program: &Program, action: Action) -> Result<Bound> {
    identity(program)?;
    let settlement = if let Parent::SettledView { input, report } = &program.parent {
        require(
            action != Action::SettleOnly,
            "settlement cannot settle another settlement",
        )?;
        let saved: Program = serde_json::from_value(read(input)?)?;
        identity(&saved)?;
        second_parent(&saved.parent)?;
        Some(Settlement {
            input: input.clone(),
            program: saved,
            report: read(report)?,
        })
    } else {
        require(
            action == Action::SettleOnly,
            "stopped successor only admits nonformal settle-only",
        )?;
        second_parent(&program.parent)?;
        None
    };
    let active_parent = settlement
        .as_ref()
        .map_or(&program.parent, |s| &s.program.parent);
    let (input, report, sources, history) = second_parent(active_parent)?;
    // Exactly two historical Programs and one original Input. No recursive resolver.
    let stopped_program: Program = serde_json::from_value(read(input)?)?;
    identity(&stopped_program)?;
    let historical_program: Program = serde_json::from_value(read(&history.input)?)?;
    identity(&historical_program)?;
    history_link(&stopped_program, history, &historical_program)?;
    let Parent::StoppedView {
        input: old_input,
        report: old_report,
        sources: old_sources,
    } = &historical_program.parent
    else {
        return Err("historical settlement must close the original format1 stopped View".into());
    };
    let original: Input = serde_json::from_value(read(old_input)?)?;
    validate_input_identity(&original)?;
    let root = &original.historical_origin.root;
    let old_report_value = read(old_report)?;
    terminal_stop(&old_report_value, old_input, root, 1)?;
    let report_value = read(report)?;
    terminal_stop(&report_value, input, root, 143)?;
    let mut attempts = vec![
        program.attempt_id.as_str(),
        original.attempt_id.as_str(),
        stopped_program.attempt_id.as_str(),
        historical_program.attempt_id.as_str(),
    ];
    if let Some(settlement) = &settlement {
        attempts.push(&settlement.program.attempt_id);
    }
    unique_attempts(&attempts)?;
    let mut executed = original.clone();
    executed.attempt_id = stopped_program.attempt_id.clone();
    executed.execution_build = stopped_program.execution_build.clone();
    executed.d_query = stopped_program.d_query.clone();
    executed.d_harness = stopped_program.d_harness.clone();
    let historical_stop = Stopped {
        input_anchor: old_input.clone(),
        report_anchor: old_report.clone(),
        executed: original.clone(),
        report: old_report_value,
        sources: old_sources.clone(),
        root: root.clone(),
        marker_kind: HISTORICAL_KIND,
    };
    let stopped = Stopped {
        input_anchor: input.clone(),
        report_anchor: report.clone(),
        executed,
        report: report_value,
        sources: sources.clone(),
        root: witness_root(root, &stopped_program.attempt_id),
        marker_kind: KIND,
    };
    let historical_settlement = Settlement {
        input: history.input.clone(),
        program: historical_program,
        report: read(&history.report)?,
    };
    Ok(Bound {
        original,
        stopped,
        historical_stop,
        historical_settlement,
        settlement,
    })
}

pub(super) fn historical_retention(bound: &Bound, retention: &str) -> bool {
    [&bound.historical_stop, &bound.stopped].iter().any(|stop| {
        stop.report["files_after"][FILES[1]]["progress"]["evidence"]["input"]["retention_id"]
            == retention
    })
}

pub(super) fn witness_root(root: &Path, attempt: &str) -> PathBuf {
    root.join("million-successor-attempts").join(attempt)
}

fn reference(root: &Path, report: &Value, name: &str) -> Result<Anchor> {
    let sha256 = report["files_after"][name]["sha256"]
        .as_str()
        .ok_or("parent witness SHA missing")?;
    require(valid_sha(sha256), "invalid parent witness SHA")?;
    Ok(Anchor {
        path: root.join(name),
        sha256: sha256.into(),
    })
}

fn exact_files(root: &Path, report: &Value) -> Result<()> {
    for name in FILES {
        let saved = report["files_after"]
            .get(name)
            .ok_or("parent file existence missing")?;
        let path = root.join(name);
        require(
            path.try_exists()? != saved.is_null(),
            "parent witness existence changed",
        )?;
        if !saved.is_null() {
            require(
                saved["sha256"].as_str() == Some(grow::file_digest(&path)?.as_str()),
                "parent witness bytes changed",
            )?;
        }
    }
    Ok(())
}

fn historical_formula(bound: &Stopped, old_build: &Value) -> Result<(String, Origin)> {
    let names = ["model.rs", "grow.rs", "view_input.rs", "view_oracle.rs"];
    require(
        bound.sources.len() == names.len(),
        "parent formula requires exactly four explicit source images",
    )?;
    let compiled = compiled_sources(old_build)?;
    let mut data = BTreeMap::new();
    for name in names {
        let source = bound
            .sources
            .get(name)
            .ok_or("parent formula image missing")?;
        require(
            source.path.is_absolute()
                && valid_sha(&source.sha256)
                && compiled.get(&format!("repo/{SOURCE_DIR}{name}")) == Some(&source.sha256)
                && grow::file_digest(&source.path)? == source.sha256,
            "parent formula image is not its historical executed source",
        )?;
        data.insert(name, std::fs::read(&source.path)?);
    }
    let mut view = Sha256::new();
    view.update(&data["view_input.rs"]);
    view.update(&data["view_oracle.rs"]);
    let mut growth = Sha256::new();
    growth.update(b"metadata-query-growth-v1");
    growth.update(b"grow-v1-deciles-v1");
    growth.update(&data["model.rs"]);
    growth.update(&data["grow.rs"]);
    let mut origin = serde_json::to_value(&bound.executed.historical_origin)?;
    origin["build_report"] = json!(bound.executed.execution_build);
    origin["executable_sha256"] = old_build["result"]["executable_sha256"].clone();
    origin["formula_sha256"] = json!(format!("{:x}", growth.finalize()));
    Ok((
        format!("{:x}", view.finalize()),
        serde_json::from_value(origin)?,
    ))
}

fn original_duplicates(raw: &Value) -> Result<()> {
    let applied = raw["applied"].as_array().ok_or("parent commands missing")?;
    let evidence = &raw["evidence"];
    let duplicates = evidence["duplicate_proofs"]
        .as_array()
        .ok_or("parent duplicates missing")?;
    require(
        applied.len() == 6
            && duplicates.len() == applied.len()
            && evidence["status"] == "passed"
            && evidence["resumed"] == false
            && evidence["release"]["released"] == true
            && evidence["release"]["released_token_rejected"] == true,
        "stopped parent lacks the actual restored six-command/released-token evidence",
    )?;
    for (original, duplicate) in applied.iter().zip(duplicates) {
        let mut receipt = duplicate["receipt"].clone();
        require(
            receipt["duplicate"] == true && duplicate["state_unchanged"] == true,
            "parent duplicate proof is not an actual duplicate",
        )?;
        receipt["duplicate"] = json!(false);
        require(
            receipt == original["result"]["receipt"],
            "parent duplicate receipt differs",
        )?;
    }
    Ok(())
}

fn fold_stopped(
    fixture: &Fixture,
    stopped: &Stopped,
    history: &view_input::SettledViews,
    database: &str,
) -> Result<(view_input::SettledViews, Value, Value)> {
    exact_files(&stopped.root, &stopped.report)?;
    require(
        stopped.report["files_after"][FILES[2]].is_null()
            && stopped.report["files_after"][FILES[3]].is_null()
            && stopped.report["files_after"][FILES[4]].is_null()
            && stopped.report["files_after"]["successor_view_attempt"].is_null()
            && stopped.report["files_after"]["successor_growth_attempt"].is_null(),
        "stopped parent cannot have pending growth or a normal-close receipt",
    )?;
    let marker = reference(&stopped.root, &stopped.report, MARKER)?;
    require(
        read(&marker)?
            == json!({"format": 1, "kind": stopped.marker_kind,
            "input": stopped.input_anchor, "attempt_id": stopped.executed.attempt_id,
            "execution_build": stopped.executed.execution_build}),
        "stopped marker/input/build changed",
    )?;
    let origin = serde_json::to_value(&stopped.executed.historical_origin)?;
    let historical_build = read(&serde_json::from_value(origin["build_report"].clone())?)?;
    let executed_build = read(&stopped.executed.execution_build)?;
    require(
        executed_build["status"] == "passed" && executed_build["mode"] == "metadata-graph-build",
        "parent executed build is not an actual successful build receipt",
    )?;
    compile_delta(&historical_build, &executed_build, &stopped.executed)?;
    let (formula, origin) = historical_formula(stopped, &executed_build)?;
    let binding = view_input::historical_successor_binding(fixture, origin, formula)?;
    let raw = read(&reference(&stopped.root, &stopped.report, FILES[1])?)?;
    let token: RetainedItemInput = serde_json::from_value(raw["evidence"]["input"].clone())?;
    require(
        raw["evidence"]["input"]
            == stopped.report["files_after"][FILES[1]]["progress"]["evidence"]["input"]
            && token.space == space()
            && token.database_id == database
            && token.version == ItemReadVersion::from(&history.state),
        "stopped Retained input does not belong to the receipt-derived source state/database",
    )?;
    original_duplicates(&raw)?;
    let folded = view_input::fold_parent(
        &raw,
        &binding,
        &stopped.input_anchor,
        &stopped.executed.attempt_id,
        history,
    )?;
    require(
        raw["state"] == stopped.report["files_after"][FILES[1]]["progress"]["state"],
        "stopped state differs from the exact saved snapshot",
    )?;
    let close_id = raw["close_id"].as_str().ok_or("stopped close id missing")?;
    require(
        uuid::Uuid::parse_str(close_id)?.hyphenated().to_string() == close_id
            && !stopped
                .root
                .join(format!("million-successor-view-attempt-{close_id}.json"))
                .try_exists()?,
        "stopped attempt unexpectedly has a normal-close witness",
    )?;
    Ok((folded, binding, raw))
}

pub(super) fn load(fixture: &mut Fixture) -> Result<()> {
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let bound = context.invocation.settled()?.1.clone();
    let history = context.history.as_ref().ok_or("original history missing")?;
    let (prior, _, original) = fold_stopped(
        fixture,
        &bound.historical_stop,
        history,
        &context.old_token.database_id,
    )?;
    validate_settlement(
        fixture,
        &bound.historical_settlement,
        &bound.historical_stop,
        &original,
        &prior,
    )?;
    let (folded, binding, raw) = fold_stopped(
        fixture,
        &bound.stopped,
        &prior,
        &context.old_token.database_id,
    )?;
    if let Some(settlement) = &bound.settlement {
        validate_settlement(fixture, settlement, &bound.stopped, &raw, &folded)?;
    }
    let context = fixture
        .successor
        .as_mut()
        .ok_or("successor context missing")?;
    context.expected_initial = folded.state.clone();
    context.expected_after = if context.invocation.action == Action::SettleOnly {
        folded.state.clone()
    } else {
        grow::advanced(&folded.state, 0, 6)?
    };
    context.history = Some(folded);
    context.parent_binding = Some(binding);
    Ok(())
}

fn validate_settlement(
    fixture: &Fixture,
    settled: &Settlement,
    bound: &Stopped,
    original: &Value,
    history: &view_input::SettledViews,
) -> Result<()> {
    // A settled build is historical evidence, never a request to match today's exe.
    let origin = serde_json::to_value(&bound.executed.historical_origin)?;
    let historical_build = read(&serde_json::from_value(origin["build_report"].clone())?)?;
    let executed_build = read(&settled.program.execution_build)?;
    require(
        executed_build["status"] == "passed" && executed_build["mode"] == "metadata-graph-build",
        "settlement execution_build is not an actual successful build receipt",
    )?;
    let mut declared = bound.executed.clone();
    declared.d_query = settled.program.d_query.clone();
    declared.d_harness = settled.program.d_harness.clone();
    compile_delta(&historical_build, &executed_build, &declared)?;
    let report = &settled.report;
    let measurement = &report["measurement"];
    let result = &measurement["result"];
    let native = &measurement["successor"];
    let root = witness_root(fixture.root(), &settled.program.attempt_id);
    let state = serde_json::to_value(&history.state)?;
    require(
        closed_report(report)
            && report["closure"]["normal_close"] == true
            && report["phase"] == "view-probe"
            && report["successor_input"] == json!(settled.input)
            && report["configuration"]["data_root"] == json!(fixture.root())
            && report["finished"].is_string()
            && report["formal_view"].is_null()
            && report["timeout_seconds"]
                .as_f64()
                .is_some_and(|s| s > 0.0 && s <= 7200.0)
            && native["kind"] == KIND
            && native["action"] == "settle-only"
            && native["input"] == json!(settled.input)
            && native["attempt_id"] == settled.program.attempt_id
            && native["execution_build"] == json!(settled.program.execution_build)
            && native["historical_origin"] == json!(bound.executed.historical_origin)
            && native["d_query"] == json!(settled.program.d_query)
            && native["d_harness"] == json!(settled.program.d_harness)
            && native["parent"] == json!(settled.program.parent)
            && native["witness_root"] == json!(root)
            && native["fresh_formal_eligible"] == false
            && native["formal_view"].is_null()
            && native["history"] == serde_json::to_value(history)?
            && native["expected_start"] == state
            && native["expected_after"] == state
            && measurement["resources"]["views_manifest_closed"] == true
            && measurement["resources"]["views_close_error"].is_null()
            && result["initial_state"] == state
            && result["state"] == state
            && result["new_batches"] == 0
            && result["duplicate_batches"] == 6
            && result["cases"] == json!([])
            && result["settlement"] == provenance_for(bound)?
            && result["retained"]["prior_input"] == original["evidence"]["input"]
            && result["retained"]["prior_release"] == original["evidence"]["release"]
            && result["retained"]["current_token_rejected"] == true
            && result["retained"]["release"]["attempted"] == true
            && result["retained"]["release"]["released"] == false
            && result["retained"]["release"]["already_absent"] == true
            && result["retained"]["release"]["released_token_rejected"] == true,
        "fresh requires a separate actual nonformal settlement with normal Store/map/manifest close",
    )?;
    let proofs = result["duplicate_proofs"]
        .as_array()
        .ok_or("settlement duplicates missing")?;
    let applied = original["applied"]
        .as_array()
        .ok_or("original commands missing")?;
    require(
        proofs.len() == applied.len(),
        "settlement must actually replay all six duplicates",
    )?;
    for (proof, applied) in proofs.iter().zip(applied) {
        let mut receipt = proof["receipt"].clone();
        require(
            receipt["duplicate"] == true && proof["state_unchanged"] == true,
            "settlement duplicate missing",
        )?;
        receipt["duplicate"] = json!(false);
        require(
            receipt == applied["result"]["receipt"],
            "settlement replayed a different command",
        )?;
    }
    exact_files(&root, report)?;
    require(
        report["files_after"][FILES[2]].is_null()
            && report["files_after"][FILES[3]].is_null()
            && report["files_after"][FILES[4]].is_null(),
        "settlement cannot create growth or pending intent",
    )?;
    let marker = read(&reference(&root, report, MARKER)?)?;
    require(
        marker
            == json!({"format": 1, "kind": KIND, "input": settled.input,
        "attempt_id": settled.program.attempt_id, "execution_build": settled.program.execution_build}),
        "settlement marker differs",
    )?;
    let copy = read(&reference(&root, report, FILES[1])?)?;
    view_input::verify_settlement_copy(original, &copy)?;
    let id = copy["close_id"]
        .as_str()
        .ok_or("settlement close id missing")?;
    require(
        uuid::Uuid::parse_str(id)?.hyphenated().to_string() == id,
        "invalid settlement close id",
    )?;
    let close = &report["files_after"]["successor_view_attempt"];
    let name = format!("million-successor-view-attempt-{id}.json");
    require(close["name"] == name, "settlement close name differs")?;
    let receipt = read(&Anchor {
        path: root.join(name),
        sha256: close["sha256"].as_str().ok_or("close SHA missing")?.into(),
    })?;
    require(
        receipt == close["closure"]
            && receipt["phase"] == "view-probe"
            && receipt["attempt_id"] == id
            && receipt["operation_passed"] == true
            && receipt["store_closed"] == true
            && receipt["identity_map_closed"] == true
            && receipt["views"]["successor_input"] == json!(settled.input)
            && receipt["views"]["attempt_id"] == bound.executed.attempt_id
            && receipt["views"]["invocation_attempt_id"] == id
            && receipt["views"]["edit_closed"] == true,
        "settlement immutable close is not the actual completed operation",
    )
}

pub(super) fn create_witness_root(fixture: &Fixture) -> Result<()> {
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let parent = context
        .witness_root
        .parent()
        .ok_or("witness parent missing")?;
    if !parent.try_exists()? {
        std::fs::create_dir(parent)?;
        File::open(fixture.root())?.sync_all()?;
    }
    require(
        !context.witness_root.try_exists()?,
        "attempt witness directory already exists; no implicit fresh or settlement replay",
    )?;
    std::fs::create_dir(&context.witness_root)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub(super) fn copy_for_settlement(fixture: &Fixture) -> Result<()> {
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let stopped = &context.invocation.settled()?.1.stopped;
    let source = reference(&stopped.root, &stopped.report, FILES[1])?;
    let data = std::fs::read(&source.path)?;
    require(
        format!("{:x}", Sha256::digest(&data)) == source.sha256,
        "stopped edit changed before settlement copy",
    )?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(context.witness_root.join(FILES[1]))?;
    file.write_all(&data)?;
    file.sync_all()?;
    drop(file);
    File::open(&context.witness_root)?.sync_all()?;
    Ok(())
}

fn provenance_for(bound: &Stopped) -> Result<Value> {
    Ok(
        json!({"source_input": bound.input_anchor, "source_report": bound.report_anchor,
        "source_marker": reference(&bound.root, &bound.report, MARKER)?,
        "source_edit": reference(&bound.root, &bound.report, FILES[1])?,
        "original_status": "failed", "original_normal_close": null, "formal": false}),
    )
}

pub(super) fn provenance(fixture: &Fixture) -> Result<Value> {
    provenance_for(
        &fixture
            .successor
            .as_ref()
            .ok_or("successor context missing")?
            .invocation
            .settled()?
            .1
            .stopped,
    )
}

#[cfg(test)]
pub(super) fn test_fixture(input: &Input) -> (Program, Bound) {
    let anchor = Anchor {
        path: PathBuf::from("/mock/never-runtime"),
        sha256: "a".repeat(64),
    };
    let program = Program {
        format: 2,
        kind: KIND.into(),
        attempt_id: input.attempt_id.clone(),
        execution_build: anchor.clone(),
        d_query: vec![],
        d_harness: vec![],
        parent: Parent::StoppedSuccessor {
            input: anchor.clone(),
            report: anchor.clone(),
            sources: BTreeMap::new(),
            history: History {
                input: anchor.clone(),
                report: anchor.clone(),
            },
        },
    };
    let mut original = input.clone();
    original.attempt_id = "b1d5ba7c-5cfb-4adc-8097-793a94d07fde".into();
    let historical_stop = Stopped {
        input_anchor: anchor.clone(),
        report_anchor: anchor.clone(),
        executed: original.clone(),
        report: Value::Null,
        sources: BTreeMap::new(),
        root: PathBuf::from("/mock/data"),
        marker_kind: HISTORICAL_KIND,
    };
    let mut stopped = historical_stop.clone();
    stopped.marker_kind = KIND;
    stopped.executed.attempt_id = "91111111-2222-4333-8444-555555555555".into();
    stopped.root = witness_root(Path::new("/mock/data"), &stopped.executed.attempt_id);
    let historical_settlement = Settlement {
        input: anchor,
        program: program.clone(),
        report: Value::Null,
    };
    let bound = Bound {
        original,
        stopped,
        historical_stop,
        historical_settlement,
        settlement: None,
    };
    (program, bound)
}

#[cfg(test)]
mod tests;
