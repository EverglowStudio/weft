//! One fixed, explicit successor of the closed million-item View recovery.
//! Historical provenance is immutable; this executable has its own build identity.
use super::{
    Options, Result,
    fixture::{Fixture, space},
    grow::{self, Anchor, Origin},
    require, view_input,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
};
use weft_storage::items::{ItemReadVersion, ItemSpaceState, RetainedItemInput};

mod continuation;
mod isolated;
mod parent;
mod post_grow;

const HISTORICAL_KIND: &str = "million-query-successor-v1";
const KIND: &str = "million-query-settled-parent-v1";
const RECOVERY_SHA: &str = "3b1efc88dcebe3fe93be299c6b97c271754edd38106373a63089f0d6101a12c1";
const FAILED_SHA: &str = "7ffc51fdd98a893f68e252147db4bb9fcb34d781ba2d8127c849aeaaafbe42a6";
const CHAIN_SHA: &str = "cd11e5b6b74d1ecc2d5baec30103afa8e773e569f0aae39acfef489bc4fe2e00";
const BUILD_SHA: &str = "1988826e6562a0b41d5938962abd614b6fa7d60d9b5788ecda5fe01f6d556e78";
const OLD_EXECUTABLE: &str = "0cdc6bd60ccb7f8855f7dc61e82c24fd240d1ba51b82f6d0e465ad69d44e68f5";
const HISTORICAL_VIEW_FORMULA: &str =
    "996478d426f1cbfa49a9cf2d62bf2500097731d32bb96ec788e1d014c44c4b9d";
const HISTORICAL_GROW_FORMULA: &str =
    "ed31793daeac134e0c9bbbc477b7e66b45490db75aa6756e62ec02e01347fef0";
const MARKER: &str = "million-query-successor.json";
const FILES: [&str; 5] = [
    MARKER,
    "million-successor-edit.json",
    "million-successor-edit.next.json",
    "million-successor-growth.json",
    "million-successor-growth.next.json",
];
const SOURCE_DIR: &str = "tools/weft-bench/src/metadata_scale/";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Action {
    #[serde(rename = "settle-only")]
    SettleOnly,
    Fresh,
    Resume,
    Repeat,
    Grow,
    #[serde(rename = "post-grow")]
    PostGrow,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Delta {
    path: String,
    before: Option<String>,
    after: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Input {
    format: u32,
    kind: String,
    pub attempt_id: String,
    historical_origin: Origin,
    recovery: Anchor,
    failed_first_report: Anchor,
    failed_first_chain: Anchor,
    historical_sources: BTreeMap<String, Anchor>,
    historical_witnesses: BTreeMap<String, Anchor>,
    pub execution_build: Anchor,
    d_query: Vec<Delta>,
    d_harness: Vec<Delta>,
}

pub(super) struct Invocation {
    pub input_anchor: Anchor,
    pub input: Input,
    source: Source,
    continuation: Option<continuation::Bound>,
    action: Action,
    predecessor: Option<Anchor>,
    post_step: Option<post_grow::Step>,
    formal_case: Option<String>,
}

enum Source {
    Settled {
        program: parent::Program,
        parent: parent::Bound,
    },
    Isolated(isolated::Program),
}

impl Invocation {
    fn execution_build(&self) -> &Anchor {
        self.continuation
            .as_ref()
            .map_or(&self.input.execution_build, |c| &c.input.execution_build)
    }

    fn terminal(&self) -> Result<Value> {
        let anchor = self.predecessor.as_ref().ok_or("predecessor missing")?;
        if let Some(c) = &self.continuation
            && self.post_step == Some(post_grow::Step::Rebuild)
        {
            require(
                *anchor == c.input.recovery,
                "13a must follow actual recovery terminal",
            )?;
            return Ok(c.recovery.clone());
        }
        read(anchor)
    }

    fn isolated(&self) -> Option<&isolated::Program> {
        match &self.source {
            Source::Isolated(program) => Some(program),
            Source::Settled { .. } => None,
        }
    }

    fn settled(&self) -> Result<(&parent::Program, &parent::Bound)> {
        match &self.source {
            Source::Settled { program, parent } => Ok((program, parent)),
            Source::Isolated(_) => Err("isolated baseline has no stopped parent".into()),
        }
    }

    fn kind(&self) -> &'static str {
        if self.isolated().is_some() {
            isolated::KIND
        } else {
            KIND
        }
    }

    fn program_value(&self) -> Result<Value> {
        match &self.source {
            Source::Settled { program, .. } => Ok(serde_json::to_value(program)?),
            Source::Isolated(program) => Ok(serde_json::to_value(program)?),
        }
    }

    fn historical_retention(&self, id: &str) -> bool {
        match &self.source {
            Source::Settled { parent, .. } => parent::historical_retention(parent, id),
            Source::Isolated(_) => false,
        }
    }
}

pub(super) struct Context {
    pub invocation: Invocation,
    pub expected_initial: ItemSpaceState,
    pub expected_after: ItemSpaceState,
    pub history: Option<view_input::SettledViews>,
    pub historical_view_formula: String,
    pub executable_sha256: String,
    pub witness_root: PathBuf,
    parent_binding: Option<Value>,
    parent_token: Option<RetainedItemInput>,
    old_token: RetainedItemInput,
    readonly_positions: BTreeSet<(String, String)>,
    formal_view: Option<Anchor>,
    expected_grown: Option<ItemSpaceState>,
    sync_marker_advance: Option<Anchor>,
}

fn valid_sha(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|v| v.is_ascii_digit() || (b'a'..=b'f').contains(&v))
}

fn read(anchor: &Anchor) -> Result<Value> {
    require(
        valid_sha(&anchor.sha256),
        "successor requires a lowercase SHA256",
    )?;
    let (actual, value) = grow::anchor_json(&anchor.path)?;
    require(actual == *anchor, "successor reference path/SHA differs")?;
    Ok(value)
}

fn state7097() -> Result<ItemSpaceState> {
    Ok(serde_json::from_value(
        json!({"key": {"app_id": "metadata-scale", "workspace_id": "single-library"},
        "peer_id": 4905070940825887059_u64, "epoch": "7c863f72-c921-4bf8-9378-53063c96d4a5",
        "head": 7097, "change_head": 7097, "applied_version": [
            {"counter": 927, "peer_id": 4905070940825887059_u64},
            {"counter": 6170, "peer_id": 14146351924044535836_u64}],
        "item_count": 1000017, "edge_count": 5286645, "pending": 0}),
    )?)
}

fn cli(args: impl IntoIterator<Item = String>, isolated_entry: bool) -> Result<Invocation> {
    let usage = if isolated_entry {
        "metadata_scale million-isolated fresh|resume|repeat|grow|post-grow [--step 固定08至14 --case 仅12原case] --input 绝对JSON --input-sha256 SHA [--predecessor 绝对报告 --predecessor-sha256 SHA]；固定隔离7097，单窗口7200秒，不自动重试"
    } else {
        "metadata_scale million-successor settle-only|fresh|resume|repeat|grow|post-grow [--step 固定08至14 --case 仅12原case] --input 绝对JSON --input-sha256 SHA [--predecessor 绝对报告 --predecessor-sha256 SHA]；固定单窗口7200秒由监督器执行，不自动重试"
    };
    let mut args = args.into_iter();
    let action = match args.next().as_deref() {
        Some("settle-only") => Action::SettleOnly,
        Some("fresh") => Action::Fresh,
        Some("resume") => Action::Resume,
        Some("repeat") => Action::Repeat,
        Some("grow") => Action::Grow,
        Some("post-grow") => Action::PostGrow,
        _ => return Err(usage.into()),
    };
    let mut flags = BTreeMap::new();
    while let Some(flag) = args.next() {
        require(
            [
                "--input",
                "--input-sha256",
                "--predecessor",
                "--predecessor-sha256",
                "--step",
                "--case",
                "--continuation",
                "--continuation-sha256",
            ]
            .contains(&flag.as_str()),
            usage,
        )?;
        let value = args.next().ok_or(usage)?;
        require(
            flags.insert(flag, value).is_none(),
            "duplicate successor option",
        )?;
    }
    let input_anchor = Anchor {
        path: flags.remove("--input").ok_or(usage)?.into(),
        sha256: flags.remove("--input-sha256").ok_or(usage)?,
    };
    let (input, source) = if isolated_entry {
        let program: isolated::Program = serde_json::from_value(read(&input_anchor)?)?;
        let input = isolated::input(&program, action)?;
        (input, Source::Isolated(program))
    } else {
        let program: parent::Program = serde_json::from_value(read(&input_anchor)?)?;
        let parent = parent::resolve(&program, action)?;
        let mut input = parent.original.clone();
        input.attempt_id = program.attempt_id.clone();
        input.execution_build = program.execution_build.clone();
        input.d_query = program.d_query.clone();
        input.d_harness = program.d_harness.clone();
        (input, Source::Settled { program, parent })
    };
    let (post_step, formal_case) = post_grow::parse(action, &mut flags)?;
    let continuation_path = flags.remove("--continuation");
    let continuation_sha = flags.remove("--continuation-sha256");
    require(
        continuation_path.is_some() == continuation_sha.is_some(),
        "continuation path/SHA must be paired",
    )?;
    let continuation = continuation_path
        .zip(continuation_sha)
        .map(|(path, sha256)| {
            require(
                isolated_entry
                    && action == Action::PostGrow
                    && formal_case.is_none()
                    && matches!(
                        post_step,
                        Some(
                            post_grow::Step::Rebuild
                                | post_grow::Step::Sync
                                | post_grow::Step::Reopen
                        )
                    ),
                "continuation admits only isolated13a/13b/14",
            )?;
            continuation::load(
                Anchor {
                    path: path.into(),
                    sha256,
                },
                &input_anchor,
                &input,
            )
        })
        .transpose()?;
    let predecessor = if matches!(action, Action::Fresh | Action::SettleOnly) {
        require(
            flags.is_empty(),
            "fresh successor cannot consume or replay a predecessor",
        )?;
        None
    } else {
        Some(Anchor {
            path: flags.remove("--predecessor").ok_or(usage)?.into(),
            sha256: flags.remove("--predecessor-sha256").ok_or(usage)?,
        })
    };
    require(flags.is_empty(), usage)?;
    validate_input_identity(&input)?;
    Ok(Invocation {
        input_anchor,
        input,
        source,
        continuation,
        action,
        predecessor,
        post_step,
        formal_case,
    })
}

fn validate_input_identity(input: &Input) -> Result<()> {
    require(
        input.format == 1
            && input.kind == HISTORICAL_KIND
            && uuid::Uuid::parse_str(&input.attempt_id)?
                .hyphenated()
                .to_string()
                == input.attempt_id
            && input.attempt_id != "ac6fa009-04d3-4cd9-b8b1-44f2147b71c5"
            && input.recovery.sha256 == RECOVERY_SHA
            && input.failed_first_report.sha256 == FAILED_SHA
            && input.failed_first_chain.sha256 == CHAIN_SHA,
        "successor is only for the pinned7097 recovery and a new explicit attempt",
    )
}

pub(super) async fn run() -> Result<()> {
    let invocation = cli(
        std::env::args().skip(2),
        std::env::args().nth(1).as_deref() == Some("million-isolated"),
    )?;
    let old: Value = serde_json::to_value(&invocation.input.historical_origin)?;
    let phase = invocation.post_step.map(post_grow::Step::phase).unwrap_or(
        if invocation.action == Action::Grow {
            "grow"
        } else {
            "view-probe"
        },
    );
    let formal = matches!(invocation.action, Action::Fresh | Action::Repeat)
        || invocation.post_step.is_some_and(post_grow::Step::formal);
    // Every knob is the already accepted fixed workload. No arbitrary phase flags.
    let resume_from = match invocation.action {
        Action::Resume => invocation.predecessor.as_ref().map(|a| a.path.clone()),
        Action::Grow => {
            let prior = read(
                invocation
                    .predecessor
                    .as_ref()
                    .ok_or("grow predecessor missing")?,
            )?;
            (prior["phase"] == "grow")
                .then(|| invocation.predecessor.as_ref().unwrap().path.clone())
        }
        _ => None,
    };
    let options = Options {
        phase: phase.into(),
        root: invocation.isolated().map_or_else(
            || invocation.input.historical_origin.root.clone(),
            |p| p.paths.data_root.clone(),
        ),
        count: 1_000_000,
        seed: "metadata-graph-v2".into(),
        batch: 1024,
        samples: if formal { 100 } else { 1 },
        warmup: if formal { 5 } else { 0 },
        page_size: 128,
        rebuild: invocation.post_step == Some(post_grow::Step::Rebuild),
        from_genesis: false,
        sync_target: post_grow::sync_target(&invocation)?,
        apply_timing: true,
        full_traversal: false,
        case: invocation.formal_case.clone(),
        target_edges: (phase == "grow").then_some(10_000_000),
        max_batches: (phase == "grow").then_some(64),
        resume_from,
        seed_report: Some(serde_json::from_value::<Anchor>(old["seed_report"].clone())?.path),
        build_report: Some(invocation.execution_build().path.clone()),
        transfer_report: Some(
            serde_json::from_value::<Anchor>(old["transfer"]["report"].clone())?.path,
        ),
        transfer_report_sha256: old["transfer"]["report"]["sha256"]
            .as_str()
            .map(str::to_owned),
        baseline_report: None,
    };
    let timing = super::timing::Collector::default();
    use tracing::instrument::WithSubscriber;
    super::run_with_options(options, Some(&timing), Some(invocation))
        .with_subscriber(timing.subscriber())
        .await
}

fn compiled_sources(build: &Value) -> Result<BTreeMap<String, String>> {
    let root = build["result"]["repository"]
        .as_str()
        .ok_or("build repository missing")?;
    let prefix = format!("{root}/");
    let sources = build["result"]["compilation_inputs"]["source_files"]
        .as_object()
        .ok_or("actual compiled source set missing")?;
    let mut result = BTreeMap::new();
    for (path, sha) in sources {
        let name = path
            .strip_prefix(&prefix)
            .map_or_else(|| path.clone(), |p| format!("repo/{p}"));
        let sha = sha.as_str().ok_or("compiled source SHA missing")?;
        require(
            valid_sha(sha) && result.insert(name, sha.to_owned()).is_none(),
            "invalid or duplicate compiled source identity",
        )?;
    }
    Ok(result)
}

fn compile_delta(old: &Value, new: &Value, input: &Input) -> Result<()> {
    for field in [
        "suite",
        "example",
        "profile",
        "features",
        "cargo_lock_sha256",
    ] {
        require(
            !old["result"][field].is_null() && old["result"][field] == new["result"][field],
            "successor build profile/features/dependencies differ",
        )?;
    }
    let old = compiled_sources(old)?;
    let new = compiled_sources(new)?;
    let names: BTreeSet<_> = old.keys().chain(new.keys()).cloned().collect();
    let actual: BTreeMap<_, _> = names
        .into_iter()
        .filter_map(|name| {
            (old.get(&name) != new.get(&name)).then(|| {
                let before = old.get(&name).cloned();
                let after = new.get(&name).cloned();
                (name, (before, after))
            })
        })
        .collect();
    let mut declared = BTreeMap::new();
    require(
        !input.d_harness.is_empty(),
        "successor requires its actual D_harness",
    )?;
    for (harness, rows) in [(false, &input.d_query), (true, &input.d_harness)] {
        for row in rows {
            let path = Path::new(&row.path);
            require(
                !path.is_absolute()
                    && path
                        .components()
                        .all(|c| matches!(c, std::path::Component::Normal(_)))
                    && row.before.as_ref().is_none_or(|v| valid_sha(v))
                    && row.after.as_ref().is_some_and(|v| valid_sha(v))
                    && if harness {
                        row.path.starts_with(SOURCE_DIR)
                    } else {
                        row.path
                            .starts_with("crates/weft-storage/src/items/graph_queries/")
                            || matches!(
                                row.path.as_str(),
                                "crates/weft-storage/src/items/date_queries/selection.rs"
                                    | "crates/weft-storage/src/items/schema.rs"
                                    | "crates/weft-storage/src/items/date_queries/sql.rs"
                                    | "crates/weft-storage/src/items/date_queries.rs"
                            )
                    },
                "declared query/harness delta is outside this fixed successor",
            )?;
            require(
                declared
                    .insert(
                        format!("repo/{}", row.path),
                        (row.before.clone(), row.after.clone()),
                    )
                    .is_none(),
                "D_query and D_harness must be disjoint exact compiled changes",
            )?;
        }
    }
    require(
        actual == declared,
        "actual compiled delta differs from D_query union D_harness",
    )
}

fn check_historical_sources(input: &Input, old_build: &Value) -> Result<String> {
    let names = ["model.rs", "grow.rs", "view_input.rs", "view_oracle.rs"];
    require(
        input.historical_sources.len() == names.len(),
        "four explicit historical formula sources required",
    )?;
    let compiled = compiled_sources(old_build)?;
    let mut data = BTreeMap::new();
    for name in names {
        let anchor = input
            .historical_sources
            .get(name)
            .ok_or("historical formula source missing")?;
        require(
            anchor.path.is_absolute()
                && valid_sha(&anchor.sha256)
                && compiled.get(&format!("repo/{SOURCE_DIR}{name}")) == Some(&anchor.sha256)
                && grow::file_digest(&anchor.path)? == anchor.sha256,
            "historical formula bytes differ from the historical compiled inputs",
        )?;
        data.insert(name, std::fs::read(&anchor.path)?);
    }
    let mut view = Sha256::new();
    view.update(&data["view_input.rs"]);
    view.update(&data["view_oracle.rs"]);
    let view = format!("{:x}", view.finalize());
    let mut growth = Sha256::new();
    growth.update(b"metadata-query-growth-v1");
    growth.update(b"grow-v1-deciles-v1");
    growth.update(&data["model.rs"]);
    growth.update(&data["grow.rs"]);
    require(
        view == HISTORICAL_VIEW_FORMULA
            && format!("{:x}", growth.finalize()) == HISTORICAL_GROW_FORMULA,
        "historical formula differs; current include_bytes cannot reinterpret it",
    )?;
    Ok(view)
}

fn check_witnesses(
    fixture: &Fixture,
    invocation: &Invocation,
    recovery: &Value,
) -> Result<Option<Anchor>> {
    if invocation.isolated().is_some() {
        return isolated::witnesses(fixture, invocation, recovery);
    }
    let input = &invocation.input;
    let mut sync_marker_advance = None;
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
        "explicit historical witness set differs",
    )?;
    for name in names {
        let anchor = input
            .historical_witnesses
            .get(name)
            .ok_or("historical witness reference missing")?;
        let saved = &recovery["files_after"][name];
        let expected_path = if name == "sync/raw-sync.json" {
            PathBuf::from(
                recovery["configuration"]["replica_root"]
                    .as_str()
                    .ok_or("sync root missing")?,
            )
            .join("raw-sync.json")
        } else if name.ends_with("_attempt") {
            fixture.root().join(
                saved["name"]
                    .as_str()
                    .ok_or("historical close name missing")?,
            )
        } else {
            fixture.root().join(name)
        };
        require(
            anchor.path == expected_path
                && saved["sha256"].as_str() == Some(anchor.sha256.as_str()),
            "historical witness reference differs from the pinned recovery",
        )?;
        if name == "sync/raw-sync.json" && invocation.post_step == Some(post_grow::Step::Reopen) {
            sync_marker_advance = Some(post_grow::sync_advance(
                invocation,
                recovery,
                anchor,
                &fixture
                    .successor
                    .as_ref()
                    .ok_or("successor context missing")?
                    .expected_after,
            )?);
        } else {
            require(
                grow::file_digest(&anchor.path)? == anchor.sha256,
                "historical witness changed outside the explicit final sync transition",
            )?;
        }
    }
    for name in [
        "views-input.next.json",
        "views-edit.next.json",
        "growth.json",
        "growth.next.json",
        "indexed-edit-local.next.json",
        "indexed-edit-sync.next.json",
    ] {
        require(
            recovery["files_after"][name].is_null() && !fixture.root().join(name).try_exists()?,
            "unsettled or foreign original witness cannot be ignored",
        )?;
    }
    Ok(sync_marker_advance)
}

fn check_origin(
    fixture: &Fixture,
    input: &Input,
    recovery: &Value,
    isolated: bool,
) -> Result<Value> {
    let origin = serde_json::to_value(&input.historical_origin)?;
    require(
        origin == recovery["source"]["origin"]
            && origin == recovery["measurement"]["transfer"]
            && origin["build_report"]["sha256"] == BUILD_SHA
            && origin["executable_sha256"] == OLD_EXECUTABLE
            && origin["formula_sha256"] == HISTORICAL_GROW_FORMULA
            && origin["views"].is_null()
            && (isolated || origin["root"].as_str() == fixture.root().canonicalize()?.to_str())
            && origin["count"] == 1_000_000
            && origin["batch_size"] == 1024
            && origin["fixture_sha256"].as_str()
                == Some(grow::file_digest(&fixture.root().join("fixture.json"))?.as_str())
            && recovery["measurement"]["input"] == serde_json::to_value(&fixture.manifest)?,
        "historical Origin/fixture differs from the pinned closed recovery",
    )?;
    // These are explicit input references, not guessed adjacent files.
    for value in [
        &origin["seed_report"],
        &origin["seed_measurement"],
        &origin["transfer"]["report"],
        &origin["transfer"]["binding"],
        &origin["transfer"]["expected_source"],
    ] {
        read(&serde_json::from_value::<Anchor>(value.clone())?)?;
    }
    read(&serde_json::from_value::<Anchor>(
        origin["build_report"].clone(),
    )?)
}

pub(super) fn load(fixture: &mut Fixture, invocation: Invocation) -> Result<()> {
    match &invocation.source {
        Source::Settled { parent, .. } => validate_input_identity(&parent.original)?,
        Source::Isolated(_) => validate_input_identity(&invocation.input)?,
    }
    require(
        read(&invocation.input_anchor)? == invocation.program_value()?,
        "successor input changed",
    )?;
    let input = &invocation.input;
    let recovery = read(&input.recovery)?;
    let failed = read(&input.failed_first_report)?;
    let chain = read(&input.failed_first_chain)?;
    require(
        recovery["status"] == "passed"
            && recovery["not_formal"] == true
            && recovery["no_grow_admission"] == true
            && recovery["formal_first_view_passed"] == false
            && recovery["shutdown_errors"] == json!([])
            && recovery["process"]["exit_code"] == 0
            && recovery["collector_exit_code"] == 0
            && recovery["closure"]["normal_close"] == true
            && failed["status"] == "failed"
            && chain["status"] == "failed"
            && recovery["failed_first_report"] == serde_json::to_value(&input.failed_first_report)?
            && recovery["failed_first_chain"] == serde_json::to_value(&input.failed_first_chain)?,
        "successor historical failure/recovery boundary differs",
    )?;
    if invocation.isolated().is_some() {
        isolated::admit(fixture, &invocation, &recovery)?;
    }
    let old_build = check_origin(fixture, input, &recovery, invocation.isolated().is_some())?;

    let historical_view_formula = check_historical_sources(input, &old_build)?;
    let build = read(invocation.execution_build())?;
    let executable_sha256 = grow::file_digest(&std::env::current_exe()?)?;
    require(
        build["status"] == "passed"
            && build["mode"] == "metadata-graph-build"
            && build["result"]["suite"] == "scale"
            && build["result"]["example"] == "metadata_scale"
            && build["result"]["executable_sha256"].as_str() == Some(executable_sha256.as_str())
            && executable_sha256 != OLD_EXECUTABLE
            && input.execution_build.sha256 != BUILD_SHA,
        "current executable must match the new execution_build, never the historical binary",
    )?;
    if let Some(c) = &invocation.continuation {
        continuation::compile_delta(&read(&input.execution_build)?, &build, &c.input)?;
    } else {
        compile_delta(&old_build, &build, input)?;
    }
    let old_token: RetainedItemInput = serde_json::from_value(
        failed["files_after"]["views-edit.json"]["progress"]["token"].clone(),
    )?;
    let expected_initial = state7097()?;
    require(
        recovery["measurement"]["result"]["state"] == serde_json::to_value(&expected_initial)?,
        "recovery is not the fixed full7097 state",
    )?;
    let expected_after = expected_initial.clone();
    // Reuse only the fixed case/position names, never old timing or read results.
    let readonly_positions = case_positions(&recovery["measurement"]["result"], "diagnostic")?;
    require(
        !readonly_positions.is_empty(),
        "historical readonly contract missing",
    )?;
    let witness_root = invocation.isolated().map_or_else(
        || parent::witness_root(&input.historical_origin.root, &input.attempt_id),
        |p| p.paths.witness_root.clone(),
    );
    let parent_token = match &invocation.source {
        Source::Settled { parent, .. } => Some(serde_json::from_value(
            parent.stopped.report["files_after"][FILES[1]]["progress"]["evidence"]["input"].clone(),
        )?),
        Source::Isolated(_) => None,
    };
    fixture.transfer_origin = Some(input.historical_origin.clone());
    fixture.successor = Some(Context {
        invocation,
        expected_initial,
        expected_after,
        history: None,
        historical_view_formula,
        executable_sha256,
        witness_root,
        parent_binding: None,
        parent_token,
        old_token,
        readonly_positions,
        formal_view: None,
        expected_grown: None,
        sync_marker_advance: None,
    });
    let start =
        grow::legacy_start(fixture)?.ok_or("historical transfer/legacy receipts missing")?;
    require(
        super::edit::settled_receipts(fixture)?.len() == 2 && start.head == 6172,
        "successor requires the original two durable legacy batches",
    )?;
    let history =
        view_input::historical_settled(fixture, &start)?.ok_or("historical View chain missing")?;
    let context = fixture
        .successor
        .as_mut()
        .ok_or("successor context missing")?;
    require(
        history.state == context.expected_initial
            && history.input_batches == 919
            && history.edit_batches == 6
            && history.new_batches == 925,
        "7097 must derive from the original919 receipts and original six edits",
    )?;
    context.history = Some(history);
    if context.invocation.isolated().is_some() {
        context.expected_after = grow::advanced(&context.expected_initial, 0, 6)?;
    } else {
        parent::load(fixture)?;
    }
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let advance = check_witnesses(fixture, &context.invocation, &recovery)?;
    fixture
        .successor
        .as_mut()
        .ok_or("successor context missing")?
        .sync_marker_advance = advance;
    fixture.lock_growth()?;
    admit_invocation(fixture)
}

fn snapshot_matches(fixture: &Fixture, report: &Value) -> Result<()> {
    for name in FILES {
        let expected = report["files_after"]
            .get(name)
            .ok_or("predecessor omits successor file existence")?;
        let path = witness_root(fixture).join(name);
        require(
            path.try_exists()? != expected.is_null(),
            "predecessor successor file existence differs",
        )?;
        if !expected.is_null() {
            require(
                expected["sha256"].as_str() == Some(grow::file_digest(&path)?.as_str()),
                "predecessor successor witness SHA differs",
            )?;
        }
    }
    Ok(())
}

fn closed_report(report: &Value) -> bool {
    report["status"] == "passed"
        && report["process"]["exit_code"] == 0
        && report["collector_exit_code"] == 0
        && report["shutdown_errors"] == json!([])
        && report["measurement"]["status"] == "passed"
        && report["measurement"]["resources"]["store_closed"] == true
        && report["measurement"]["resources"]["identity_map_closed"] == true
        && report["measurement"]["resources"]["close_error"].is_null()
        && report["measurement"]["resources"]["map_close_error"].is_null()
}

fn case_positions(result: &Value, phase: &str) -> Result<BTreeSet<(String, String)>> {
    let rows = result["cases"].as_array().ok_or("case matrix missing")?;
    let mut positions = BTreeSet::new();
    for row in rows.iter().filter(|row| row["phase"] == phase) {
        let case = row["case"].as_str().ok_or("case name missing")?.to_owned();
        let position = row["position"]
            .as_str()
            .ok_or("case position missing")?
            .to_owned();
        require(
            positions.insert((case, position)),
            "duplicate case/position",
        )?;
    }
    Ok(positions)
}

fn formal_cases(result: &Value, readonly: &BTreeSet<(String, String)>) -> bool {
    let Some(cases) = result["cases"].as_array() else {
        return false;
    };
    let formal: Vec<_> = cases
        .iter()
        .filter(|r| r["phase"] == "warm-formal")
        .collect();
    if formal.len() != readonly.len() + 10
        || !formal.iter().all(|r| {
            r["n"] == 100
                && r["warmup"] == 5
                && r["failures"] == 0
                && r["truncated"] == false
                && r["raw_ms"].as_array().is_some_and(|v| {
                    v.len() == 100
                        && v.iter()
                            .all(|n| n.as_f64().is_some_and(|t| t.is_finite() && t >= 0.0))
                })
        })
    {
        return false;
    }
    for step in [
        "initial-799",
        "rise-800",
        "rise-801",
        "fall-800",
        "fall-799",
    ] {
        for mode in ["bounded-800", "exact-count"] {
            let name = format!("threshold/{step}/{mode}");
            if formal
                .iter()
                .filter(|r| r["case"].as_str() == Some(name.as_str()) && r["position"] == "count")
                .count()
                != 1
            {
                return false;
            }
        }
    }
    let mut expected = readonly.clone();
    for step in [
        "initial-799",
        "rise-800",
        "rise-801",
        "fall-800",
        "fall-799",
    ] {
        for mode in ["bounded-800", "exact-count"] {
            expected.insert((format!("threshold/{step}/{mode}"), "count".into()));
        }
    }
    case_positions(result, "warm-formal").is_ok_and(|actual| actual == expected)
}

fn fresh_result(context: &Context, result: &Value) -> Result<bool> {
    let retained = &result["retained"];
    Ok(result["new_batches"] == 6
        && result["duplicate_batches"] == 6
        && result["initial_state"] == serde_json::to_value(&context.expected_initial)?
        && result["state"] == serde_json::to_value(&context.expected_after)?
        && result["threshold_transitions"]["resumed"] == false
        && result["resume_from"].is_null()
        && retained["resumed"] == false
        && retained["acquire_ms"].is_number()
        && retained["status"] == "passed"
        && retained["cold"]["old_count"] == 799
        && retained["cold"]["current_count"] == 801
        && retained["input"]["version"]
            == serde_json::to_value(ItemReadVersion::from(&context.expected_initial))?
        && retained["input"]["database_id"] == context.old_token.database_id
        && retained["input"]["retention_id"].as_str().is_some_and(|s| {
            s != context.old_token.retention_id
                && context
                    .parent_token
                    .as_ref()
                    .is_none_or(|t| s != t.retention_id)
                && !context.invocation.historical_retention(s)
        })
        && retained["initial_page"]["limit"] == 2
        && retained["initial_page"]["rows"]
            .as_array()
            .is_some_and(|v| v.len() == 2)
        && retained["release"]["released"] == true
        && retained["release"]["released_token_rejected"] == true
        && retained["duplicate_proofs"].as_array().is_some_and(|v| {
            v.len() == 6
                && v.iter()
                    .all(|p| p["receipt"]["duplicate"] == true && p["state_unchanged"] == true)
        })
        && result["date_refresh"]["checks"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        && formal_cases(result, &context.readonly_positions))
}

fn validate_formal_view(fixture: &Fixture, report: &Value) -> Result<()> {
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let measurement = &report["measurement"];
    require(
        closed_report(report)
            && report["phase"] == "view-probe"
            && report["successor_input"] == serde_json::to_value(&context.invocation.input_anchor)?
            && measurement["successor"]["action"] == "fresh"
            && measurement["successor"]["input"]
                == serde_json::to_value(&context.invocation.input_anchor)?
            && measurement["successor"]["attempt_id"] == context.invocation.input.attempt_id
            && measurement["successor"]["execution_build"]
                == serde_json::to_value(&context.invocation.input.execution_build)?
            && measurement["resources"]["views_manifest_closed"] == true
            && measurement["resources"]["views_close_error"].is_null()
            && fresh_result(context, &measurement["result"])?
            && report["timeout_seconds"]
                .as_f64()
                .is_some_and(|n| n > 0.0 && n <= 7200.0),
        "grow requires this new attempt's actual fresh whole-View100/5 and normal close",
    )
}

fn admit_invocation(fixture: &mut Fixture) -> Result<()> {
    let context = fixture
        .successor
        .as_ref()
        .ok_or("successor context missing")?;
    let input = &context.invocation.input_anchor;
    let marker = json!({"format": 1, "kind": context.invocation.kind(), "input": input,
        "attempt_id": context.invocation.input.attempt_id,
        "execution_build": context.invocation.input.execution_build});
    if matches!(
        context.invocation.action,
        Action::Fresh | Action::SettleOnly
    ) {
        parent::create_witness_root(fixture)?;
        for name in FILES {
            require(
                !witness_root(fixture).join(name).try_exists()?,
                "fresh successor already has a witness; use explicit original-attempt recovery",
            )?;
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(witness_root(fixture).join(MARKER))?;
        serde_json::to_writer(&file, &marker)?;
        file.sync_all()?;
        drop(file);
        File::open(witness_root(fixture))?.sync_all()?;
        if context.invocation.action == Action::SettleOnly {
            parent::copy_for_settlement(fixture)?;
        }
        return Ok(());
    }
    let saved: Value = serde_json::from_reader(File::open(witness_root(fixture).join(MARKER))?)?;
    require(
        saved == marker,
        "successor input/build/attempt changed; no implicit rerun",
    )?;
    let predecessor = context
        .invocation
        .predecessor
        .as_ref()
        .ok_or("successor predecessor missing")?;
    let report = context.invocation.terminal()?;
    require(
        report["successor_input"] == serde_json::to_value(input)?
            && report["configuration"]["data_root"].as_str() == fixture.root().to_str()
            && report["process"]["exit_code"].is_i64()
            && report["collector_exit_code"].is_i64()
            && report["finished"].is_string(),
        "successor requires the exact terminal original invocation",
    )?;
    snapshot_matches(fixture, &report)?;
    match context.invocation.action {
        Action::Resume => require(
            report["phase"] == "view-probe" && report["status"] == "failed",
            "resume settles only the failed original successor View attempt",
        )?,
        Action::Repeat if witness_root(fixture).join(FILES[3]).try_exists()? => {
            post_grow::admit(fixture, &report)?;
        }
        Action::Repeat => require(
            report["phase"] == "view-probe" && closed_report(&report),
            "repeat requires the actual normally closed original successor",
        )?,
        Action::PostGrow => post_grow::admit(fixture, &report)?,
        Action::Grow => {
            let formal = if report["phase"] == "view-probe" {
                require(
                    !witness_root(fixture).join(FILES[3]).try_exists()?
                        && !witness_root(fixture).join(FILES[4]).try_exists()?,
                    "first growth cannot ignore existing growth witnesses",
                )?;
                validate_formal_view(fixture, &report)?;
                predecessor.clone()
            } else {
                require(
                    report["phase"] == "grow"
                        && (report["status"] == "passed" || report["status"] == "failed"),
                    "grow only resumes its exact last terminal grow report",
                )?;
                // Supervisor keeps this explicit anchor even if native output was lost.
                let anchor: Anchor = serde_json::from_value(report["formal_view"].clone())?;
                validate_formal_view(fixture, &read(&anchor)?)?;
                anchor
            };
            fixture
                .successor
                .as_mut()
                .ok_or("successor context missing")?
                .formal_view = Some(formal);
        }
        Action::Fresh | Action::SettleOnly => unreachable!(),
    }
    Ok(())
}

pub(super) fn check_view_action(
    fixture: &Fixture,
    edits: Option<&view_input::Edits>,
    needs_resume: bool,
) -> Result<()> {
    let Some(context) = &fixture.successor else {
        return Ok(());
    };
    require(
        view_action_allowed(context.invocation.action, edits.is_some(), needs_resume)
            && (context.invocation.action != Action::PostGrow
                || context.invocation.post_step == Some(post_grow::Step::View)),
        "successor fresh/resume/repeat action does not match its original durable witness",
    )
}

fn view_action_allowed(action: Action, present: bool, needs_resume: bool) -> bool {
    match action {
        Action::Fresh => !present && !needs_resume,
        Action::SettleOnly => present && needs_resume,
        Action::Resume => true,
        Action::Repeat | Action::PostGrow => present && !needs_resume,
        Action::Grow => false,
    }
}

pub(super) fn is_recovery(fixture: &Fixture) -> bool {
    fixture
        .successor
        .as_ref()
        .is_some_and(|c| c.invocation.action == Action::Resume)
}

pub(super) fn check_token(fixture: &Fixture, token: &RetainedItemInput) -> Result<()> {
    let Some(context) = &fixture.successor else {
        return Ok(());
    };
    require(
        token.space == space()
            && token.database_id == context.old_token.database_id
            && token.retention_id != context.old_token.retention_id
            && context
                .parent_token
                .as_ref()
                .is_none_or(|t| token.retention_id != t.retention_id)
            && !context.invocation.historical_retention(&token.retention_id)
            && token.version == ItemReadVersion::from(&context.expected_initial),
        "successor must acquire a new Retained owner at its derived starting state on the same database",
    )
}

pub(super) fn output(
    fixture: &Fixture,
    result: Option<&Value>,
    resources: &Value,
    passed: bool,
) -> Value {
    let Some(context) = &fixture.successor else {
        return Value::Null;
    };
    let eligible = passed
        && context.invocation.action == Action::Fresh
        && resources["views_manifest_closed"] == true
        && result.is_some_and(|v| fresh_result(context, v).unwrap_or(false));
    let mut output = json!({"kind": context.invocation.kind(), "input": context.invocation.input_anchor,
        "action": context.invocation.action, "attempt_id": context.invocation.input.attempt_id,
        "post_step": context.invocation.post_step, "formal_case": context.invocation.formal_case,
        "expected_grown": context.expected_grown, "sync_marker_advance": context.sync_marker_advance,
        "predecessor": context.invocation.predecessor,
        "historical_origin": context.invocation.input.historical_origin,
        "execution_build": context.invocation.execution_build(),
        "d_query": context.invocation.input.d_query, "d_harness": context.invocation.input.d_harness,
        "expected_start": context.expected_initial, "expected_after": context.expected_after,
        "parent": context.invocation.settled().ok().map(|(p, _)| &p.parent),
        "witness_root": context.witness_root,
        "history": context.history,
        "historical_batches": context.history.as_ref().map(|h| json!({"input": h.input_batches, "edits": h.edit_batches})), "successor_edit_batches": 6,
        "formal_view": context.formal_view, "fresh_formal_eligible": eligible,
        "supervisor_required": "actual exit/wait, source/build validation, exclusion, unchanged historical files and <=7200 seconds",
        "historical_first_view_passed": false, "historical_recovery_formal": false});
    if let Some(program) = context.invocation.isolated() {
        output["isolation"] = isolated::summary(program);
    }
    if let Some(c) = &context.invocation.continuation {
        output["continuation_input"] = json!(c.anchor);
        output["continuation_id"] = json!(c.input.continuation_id);
        output["witness_execution_build"] = json!(context.invocation.input.execution_build);
        output["business_predecessor"] = json!(if context.invocation.post_step
            == Some(post_grow::Step::Rebuild)
        {
            Some(&c.input.last_validated)
        } else {
            context.invocation.predecessor.as_ref()
        });
    }
    output
}

pub(super) fn continuation_origin(fixture: &Fixture) -> Option<&Origin> {
    fixture
        .successor
        .as_ref()?
        .invocation
        .continuation
        .as_ref()
        .map(|c| &c.witness_origin)
}

pub(super) fn continuation_formula(fixture: &Fixture) -> Option<&str> {
    fixture
        .successor
        .as_ref()?
        .invocation
        .continuation
        .as_ref()
        .map(|c| c.growth_formula.as_str())
}

pub(super) fn continuation_binding(fixture: &Fixture) -> Result<Option<Value>> {
    let Some(c) = fixture
        .successor
        .as_ref()
        .and_then(|s| s.invocation.continuation.as_ref())
    else {
        return Ok(None);
    };
    let expected = view_input::historical_successor_binding(
        fixture,
        c.witness_origin.clone(),
        c.view_formula.clone(),
    )?;
    require(
        expected == c.last["files_after"][FILES[1]]["progress"]["binding"],
        "continuation View binding differs from old compiled witness",
    )?;
    Ok(Some(expected))
}

pub(super) fn is_continuation(fixture: &Fixture) -> bool {
    fixture
        .successor
        .as_ref()
        .is_some_and(|c| c.invocation.continuation.is_some())
}

pub(super) fn witness_root(fixture: &Fixture) -> &Path {
    fixture
        .successor
        .as_ref()
        .map_or(fixture.root(), |c| c.witness_root.as_path())
}

pub(super) fn is_settlement(fixture: &Fixture) -> bool {
    fixture
        .successor
        .as_ref()
        .is_some_and(|c| c.invocation.action == Action::SettleOnly)
}

pub(super) fn settlement_binding(fixture: &Fixture) -> Option<&Value> {
    fixture
        .successor
        .as_ref()
        .filter(|_| is_settlement(fixture))
        .and_then(|c| c.parent_binding.as_ref())
}

pub(super) fn edit_identity(fixture: &Fixture) -> Option<(&Anchor, &str)> {
    fixture.successor.as_ref().map(|c| {
        if let Source::Settled { parent, .. } = &c.invocation.source
            && is_settlement(fixture)
        {
            (
                &parent.stopped.input_anchor,
                parent.stopped.executed.attempt_id.as_str(),
            )
        } else {
            (
                &c.invocation.input_anchor,
                c.invocation.input.attempt_id.as_str(),
            )
        }
    })
}

pub(super) fn settlement_provenance(fixture: &Fixture) -> Result<Value> {
    parent::provenance(fixture)
}

pub(super) fn isolated_database(fixture: &Fixture) -> Option<&Path> {
    fixture
        .successor
        .as_ref()
        .and_then(|c| c.invocation.isolated())
        .map(|p| p.paths.database.as_path())
}

pub(super) fn check_sync_target(
    fixture: &Fixture,
    root: &Path,
    state: &ItemSpaceState,
) -> Result<()> {
    if let Some(context) = &fixture.successor
        && let Some(program) = context.invocation.isolated()
    {
        let recovery = read(&context.invocation.input.recovery)?;
        return isolated::check_sync_target(program, &recovery, root, state);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
