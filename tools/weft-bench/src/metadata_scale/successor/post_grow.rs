//! Fixed continuation of this successor's closed ten-million-edge growth.
//! This module admits and routes existing kernels; it does not refresh a baseline.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Step {
    #[serde(rename = "08-grown-plan")]
    Plan,
    #[serde(rename = "09-grown-view")]
    View,
    #[serde(rename = "10-grown-grow-duplicate")]
    Duplicate,
    #[serde(rename = "11-grown-probe-duplicate")]
    Probe,
    #[serde(rename = "12-grown-matrix")]
    Matrix,
    #[serde(rename = "13a-rebuild-only")]
    Rebuild,
    #[serde(rename = "13b-sync-only")]
    Sync,
    #[serde(rename = "14-source-reopen")]
    Reopen,
}

impl Step {
    pub(super) fn phase(self) -> &'static str {
        match self {
            Self::Plan => "plan",
            Self::View => "view-probe",
            Self::Duplicate => "grow",
            Self::Probe => "probe",
            Self::Matrix => "sample",
            Self::Rebuild | Self::Sync => "audit",
            Self::Reopen => "reopen",
        }
    }

    pub(super) fn formal(self) -> bool {
        matches!(self, Self::View | Self::Matrix)
    }
}

pub(super) fn parse(
    action: Action,
    flags: &mut BTreeMap<String, String>,
) -> Result<(Option<Step>, Option<String>)> {
    let step = flags.remove("--step");
    let case = flags.remove("--case");
    if action != Action::PostGrow {
        require(
            step.is_none() && case.is_none(),
            "post-grow options require post-grow",
        )?;
        return Ok((None, None));
    }
    let step: Step = serde_json::from_value(json!(step.ok_or("post-grow requires fixed --step")?))?;
    require(
        (step == Step::Matrix) == case.is_some()
            && case.as_ref().is_none_or(|name| !name.is_empty()),
        "only step12 requires one original matrix case",
    )?;
    Ok((Some(step), case))
}

pub(super) fn sync_target(invocation: &Invocation) -> Result<Option<PathBuf>> {
    if invocation.post_step != Some(Step::Sync) {
        return Ok(None);
    }
    if let Some(program) = invocation.isolated() {
        return Ok(Some(program.paths.replica_root.clone()));
    }
    let recovery = read(&invocation.input.recovery)?;
    let root = PathBuf::from(
        recovery["configuration"]["replica_root"]
            .as_str()
            .ok_or("original sync target missing")?,
    );
    require(
        root.is_absolute() && root != invocation.input.historical_origin.root,
        "final sync must use the original distinct replica",
    )?;
    Ok(Some(root))
}

pub(super) fn complete_state(progress: &Value, initial: &ItemSpaceState) -> Result<ItemSpaceState> {
    let edges = progress["committed_extra_edges"]
        .as_u64()
        .ok_or("growth edges missing")?;
    let batches = progress["committed_batches"]
        .as_u64()
        .ok_or("growth receipts missing")?;
    let expected = grow::advanced(initial, edges, batches)?;
    let last = &progress["last"];
    let before: ItemSpaceState = serde_json::from_value(last["before"].clone())?;
    let start = last["start"].as_u64().ok_or("last growth start missing")?;
    let end = last["end"].as_u64().ok_or("last growth end missing")?;
    require(
        progress["complete"] == true
            && progress["normal_closed"] == true
            && progress["pending"].is_null()
            && progress["initial_state"] == serde_json::to_value(initial)?
            && batches > 0
            && expected.edge_count == 10_000_000
            && expected.pending == 0
            && progress["formula"]["target_edges"] == 10_000_000
            && progress["formula"]["extra_edges"] == edges
            && progress["last_state"] == serde_json::to_value(&expected)?
            && start < end
            && end == edges
            && end - start <= 1024
            && last["receipt"]["applied"] == true
            && last["receipt"]["durable"] == true
            && last["receipt"]["duplicate"] == false
            && last["receipt"]["sequence"] == expected.head
            && grow::advanced(&before, end - start, 1)? == expected,
        "post-grow requires the complete normally closed ten-million durable receipt chain",
    )?;
    Ok(expected)
}

fn native_closed(report: &Value) -> bool {
    let resources = &report["measurement"]["resources"];
    closed_report(report)
        && report["measurement"]["error"].is_null()
        && resources["growth_close_error"].is_null()
        && resources["views_close_error"].is_null()
        && resources["growth_manifest_closed"] != false
        && resources["views_manifest_closed"] != false
        && (report["phase"] != "grow" || resources["growth_manifest_closed"] == true)
        && report["timeout_seconds"]
            .as_f64()
            .is_some_and(|n| n > 0.0 && n <= 7200.0)
}

fn ordered(
    step: Option<Step>,
    case: Option<&str>,
    prior_action: &str,
    prior_step: Option<Step>,
    prior_case: Option<&str>,
    cases: &[&str],
) -> bool {
    if (step == Some(Step::Matrix)) != case.is_some()
        || (prior_step == Some(Step::Matrix)) != prior_case.is_some()
    {
        return false;
    }
    match step {
        None | Some(Step::Plan) => {
            case.is_none()
                && prior_step.is_none()
                && prior_case.is_none()
                && matches!(prior_action, "grow" | "repeat")
        }
        Some(Step::View) => prior_action == "post-grow" && prior_step == Some(Step::Plan),
        Some(Step::Duplicate) => prior_action == "post-grow" && prior_step == Some(Step::View),
        Some(Step::Probe) => prior_action == "post-grow" && prior_step == Some(Step::Duplicate),
        Some(Step::Matrix) => {
            if prior_action != "post-grow" || cases.len() != 37 {
                return false;
            }
            match cases.iter().position(|name| Some(*name) == case) {
                Some(0) => prior_step == Some(Step::Probe) && prior_case.is_none(),
                Some(index) => {
                    prior_step == Some(Step::Matrix) && prior_case == Some(cases[index - 1])
                }
                None => false,
            }
        }
        Some(Step::Rebuild) => {
            prior_action == "post-grow"
                && prior_step == Some(Step::Matrix)
                && cases.len() == 37
                && prior_case == cases.last().copied()
        }
        Some(Step::Sync) => prior_action == "post-grow" && prior_step == Some(Step::Rebuild),
        Some(Step::Reopen) => prior_action == "post-grow" && prior_step == Some(Step::Sync),
    }
}

pub(super) fn admit(fixture: &mut Fixture, report: &Value) -> Result<()> {
    if fixture
        .successor
        .as_ref()
        .is_some_and(|c| c.invocation.continuation.is_some())
    {
        return continuation::admit(fixture, report);
    }
    // Original cases come from the existing map/oracle definitions, never a new list.
    let cases: Vec<_> = super::super::probe::cases(fixture)?
        .iter()
        .map(|c| c.name)
        .collect();
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let invocation = &context.invocation;
    let previous = &report["measurement"]["successor"];
    let prior_step: Option<Step> = serde_json::from_value(previous["post_step"].clone())?;
    let prior_case = previous["formal_case"].as_str();
    let prior_action = previous["action"]
        .as_str()
        .ok_or("successor predecessor action missing")?;
    require(
        native_closed(report)
            && previous["input"] == serde_json::to_value(&invocation.input_anchor)?
            && previous["execution_build"] == serde_json::to_value(invocation.execution_build())?
            && previous["attempt_id"] == invocation.input.attempt_id
            && ordered(
                invocation.post_step,
                invocation.formal_case.as_deref(),
                prior_action,
                prior_step,
                prior_case,
                &cases,
            )
            && report["measurement"]["phase"] == report["phase"]
            && report["phase"]
                == prior_step
                    .map(Step::phase)
                    .unwrap_or(if prior_action == "grow" {
                        "grow"
                    } else {
                        "view-probe"
                    })
            && (prior_step.is_none() || report["step"] == previous["post_step"])
            && (prior_step.is_none() || report["formal_case"] == previous["formal_case"]),
        "post-grow requires the exact adjacent successful terminal invocation",
    )?;
    let formal: Anchor = serde_json::from_value(report["formal_view"].clone())?;
    require(
        previous["formal_view"] == serde_json::to_value(&formal)?,
        "formal View anchor differs",
    )?;
    validate_formal_view(fixture, &read(&formal)?)?;
    require(
        !witness_root(fixture).join(FILES[4]).try_exists()?,
        "post-grow cannot settle a pending growth intent",
    )?;
    let (_, progress) = grow::anchor_json(&witness_root(fixture).join(FILES[3]))?;
    require(
        progress == report["files_after"][FILES[3]]["progress"],
        "complete growth snapshot differs",
    )?;
    let expected = complete_state(&progress, &context.expected_after)?;
    let state = serde_json::to_value(&expected)?;
    require(
        report["measurement"]["result"]["state"] == state,
        "predecessor state must derive from the actual complete growth receipts",
    )?;
    let growth = &report["measurement"]["growth"];
    for key in [
        "origin",
        "attempt_id",
        "committed_batches",
        "committed_extra_edges",
        "complete",
        "normal_closed",
        "pending",
    ] {
        require(
            growth[key] == progress[key],
            "predecessor growth summary differs from durable progress",
        )?;
    }
    for (alias, prefix, id) in [
        (
            "successor_growth_attempt",
            "million-successor-growth-attempt",
            progress["attempt_id"].clone(),
        ),
        (
            "successor_view_attempt",
            "million-successor-view-attempt",
            report["files_after"][FILES[1]]["progress"]["close_id"].clone(),
        ),
    ] {
        let id = id.as_str().ok_or("successor close identity missing")?;
        require(
            uuid::Uuid::parse_str(id)?.hyphenated().to_string() == id,
            "noncanonical successor close identity",
        )?;
        let name = format!("{prefix}-{id}.json");
        let saved = &report["files_after"][alias];
        require(
            saved["name"] == name
                && saved["sha256"].as_str()
                    == Some(grow::file_digest(&witness_root(fixture).join(&name))?.as_str()),
            "actual successor close receipt differs from the predecessor snapshot",
        )?;
    }
    let context = fixture
        .successor
        .as_mut()
        .ok_or("successor context missing")?;
    context.formal_view = Some(formal);
    context.expected_grown = Some(expected);
    Ok(())
}

// The sole runtime exception to the historical marker bytes. The historical
// anchor stays unchanged; the new bytes must have been produced by step13b.
pub(super) fn sync_advance(
    invocation: &Invocation,
    recovery: &Value,
    historical: &Anchor,
    initial: &ItemSpaceState,
) -> Result<Anchor> {
    require(
        invocation.action == Action::PostGrow && invocation.post_step == Some(Step::Reopen),
        "only step14 consumes a proven sync marker advancement",
    )?;
    let anchor = invocation
        .predecessor
        .as_ref()
        .ok_or("step14 requires actual step13b")?;
    let report = read(anchor)?;
    let (current, value) = grow::anchor_json(&historical.path)?;
    check_sync_advance(
        invocation, recovery, historical, &report, &current, &value, initial,
    )?;
    Ok(anchor.clone())
}

fn same_physical_record(left: &Value, right: &Value) -> bool {
    let (Some(left), Some(right)) = (left.as_object(), right.as_object()) else {
        return false;
    };
    // APFS allocation is an observation, not file identity or content. Only
    // these fixed outer records receive the exception; nested values stay exact.
    if !left
        .get("allocated_bytes")
        .is_some_and(|v| v.as_u64().is_some())
        || !right
            .get("allocated_bytes")
            .is_some_and(|v| v.as_u64().is_some())
    {
        return false;
    }
    let (mut left, mut right) = (left.clone(), right.clone());
    left.remove("allocated_bytes");
    right.remove("allocated_bytes");
    left == right
}

fn check_sync_advance(
    invocation: &Invocation,
    recovery: &Value,
    historical: &Anchor,
    report: &Value,
    current: &Anchor,
    value: &Value,
    initial: &ItemSpaceState,
) -> Result<()> {
    let successor = &report["measurement"]["successor"];
    let before = &report["files_before"]["sync/raw-sync.json"];
    let after = &report["files_after"]["sync/raw-sync.json"];
    let expected = complete_state(&report["files_before"][FILES[3]]["progress"], initial)?;
    let state = serde_json::to_value(&expected)?;
    let sync = &report["measurement"]["result"]["raw_sync"];
    let transfer = &sync["transfer"];
    let result = &transfer["result"];
    let reopened = &sync["replica_reopen"];
    let (replica, source_database, marker_before) = if let Some(program) = invocation.isolated() {
        let prepared = read(&program.clone_receipt)?;
        (
            program.paths.replica_root.clone(),
            program.paths.database.clone(),
            prepared["files_after"]["sync/raw-sync.json"].clone(),
        )
    } else {
        (
            PathBuf::from(
                recovery["configuration"]["replica_root"]
                    .as_str()
                    .ok_or("replica missing")?,
            ),
            invocation
                .input
                .historical_origin
                .transfer
                .as_ref()
                .ok_or("source transfer missing")?
                .database
                .clone(),
            recovery["files_after"]["sync/raw-sync.json"].clone(),
        )
    };
    require(
        native_closed(report)
            && report["phase"] == "audit"
            && report["step"] == "13b-sync-only"
            && report["successor_input"] == serde_json::to_value(&invocation.input_anchor)?
            && successor["input"] == serde_json::to_value(&invocation.input_anchor)?
            && successor["execution_build"] == serde_json::to_value(invocation.execution_build())?
            && successor["attempt_id"] == invocation.input.attempt_id
            && successor["action"] == "post-grow"
            && successor["post_step"] == "13b-sync-only"
            && same_physical_record(before, &marker_before)
            && before["sha256"] == historical.sha256
            && current.path == historical.path
            && after["sha256"] == current.sha256
            && after["value"] == *value
            && *value
                == json!({"source_epoch": expected.epoch,
                "input_fingerprint": recovery["measurement"]["input"]["input_fingerprint"], "through": expected.head})
            && report["measurement"]["result"]["state"] == state
            && successor["expected_grown"] == state
            && same_physical_record(
                &report["files_after"][FILES[3]],
                &report["files_before"][FILES[3]],
            )
            && sync["mode"] == "catch-up"
            && sync["target_reused"] == true
            && sync["source_database"] == json!(source_database)
            && sync["target_database"] == json!(replica.join("graph.sqlite3"))
            && transfer["status"] == "passed"
            && transfer["target_closed"] == true
            && transfer["error"].is_null()
            && transfer["close_error"].is_null()
            && reopened["status"] == "passed"
            && reopened["closed"] == true
            && reopened["error"].is_null()
            && reopened["close_error"].is_null()
            && result["full"]["source_state"] == state
            && result["incremental"]["source_state"] == state
            && result["full"]["from"] == before["value"]["through"]
            && result["full"]["through"] == expected.head
            && result["incremental"]["from"] == expected.head
            && result["incremental"]["through"] == expected.head
            && result["source_edit"]["duplicate"] == true
            && result["source_edit"]["receipt"]["duplicate"] == true
            && result["source_edit"]["expected_state_delta"] == 0
            && result["source_edit"]["state_before"] == state
            && result["source_edit"]["state_after"] == state
            && result["full_index_counts_equal"] == true
            && result["incremental_index_counts_equal"] == true
            && result["nested_converged"] == true
            && reopened["result"]["index_counts_equal"] == true,
        "step14 requires the original marker followed by this attempt's actual closed same-replica sync",
    )
}

#[cfg(test)]
mod tests;
