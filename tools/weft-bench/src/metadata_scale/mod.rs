mod audit;
mod edit;
mod fixture;
mod grow;
mod model;
mod oracle;
mod probe;
mod shard_metrics;
mod stage3_metrics;
mod successor;
mod timing;
mod transfer;
mod view_input;
mod view_oracle;
mod view_probe;

use serde_json::{Value, json};
use std::{collections::BTreeMap, error::Error, path::PathBuf, time::Instant};
use tracing::instrument::WithSubscriber;
use weft_storage::Store;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub(super) fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

pub(super) fn millis(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

pub(super) struct Options {
    phase: String,
    root: PathBuf,
    count: u64,
    seed: String,
    batch: usize,
    samples: usize,
    warmup: usize,
    page_size: u32,
    rebuild: bool,
    from_genesis: bool,
    sync_target: Option<PathBuf>,
    apply_timing: bool,
    full_traversal: bool,
    case: Option<String>,
    target_edges: Option<u64>,
    max_batches: Option<u64>,
    resume_from: Option<PathBuf>,
    seed_report: Option<PathBuf>,
    build_report: Option<PathBuf>,
    transfer_report: Option<PathBuf>,
    transfer_report_sha256: Option<String>,
    baseline_report: Option<PathBuf>,
}

impl Options {
    fn parse() -> Result<Option<Self>> {
        let usage = "metadata_scale seed|shard-metrics|stage3-metrics|grow|view-input|view-probe|probe|reopen|audit|plan|sample|sample-cold --data-root 新目录 [--count 1000000] [--seed metadata-graph-v2] [--batch-size 512] [--samples 3] [--warmup 1] [--page-size 128] [--rebuild] [--from-genesis] [--sync-target 新目录] [--apply-timing] [--full-traversal] [--case query_name] [grow: --target-edges T --seed-report PATH --build-report PATH [--max-batches K] [--resume-from PATH]] [view-input: --max-batches K --resume-from PATH] [view-probe: --resume-from PATH]\n批次按实际 mutation 数（2..1024）与完整命令 4MiB 先到者截断。默认完整遍历代表查询；--full-traversal 遍历全部场景，百万随机续页可能重复扫描所有候选，请显式评估成本。重开前须先运行 probe 或 audit 生成独立 oracle 回执。";
        let mut args = std::env::args().skip(1);
        let phase = args.next().ok_or(usage)?;
        if matches!(phase.as_str(), "--help" | "-h") {
            eprintln!("{usage}");
            eprintln!(
                "Transfer replica phases also require --transfer-report PATH --transfer-report-sha256 HEX --seed-report ORIGINAL_PATH --build-report CURRENT_PATH. The verified report selects the existing library.sqlite; seed is not allowed."
            );
            return Ok(None);
        }
        require(
            matches!(
                phase.as_str(),
                "seed"
                    | "shard-metrics"
                    | "stage3-metrics"
                    | "grow"
                    | "view-input"
                    | "view-probe"
                    | "probe"
                    | "reopen"
                    | "audit"
                    | "plan"
                    | "sample"
                    | "sample-cold"
            ),
            usage,
        )?;
        let mut result = Self {
            phase,
            root: PathBuf::new(),
            count: 1_000_000,
            seed: "metadata-graph-v2".into(),
            batch: 512,
            samples: 3,
            warmup: 1,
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
        };
        let mut seen = std::collections::BTreeSet::new();
        while let Some(flag) = args.next() {
            require(seen.insert(flag.clone()), "duplicate option")?;
            if flag == "--rebuild" {
                result.rebuild = true;
                continue;
            }
            if flag == "--from-genesis" {
                result.from_genesis = true;
                continue;
            }
            if flag == "--apply-timing" {
                result.apply_timing = true;
                continue;
            }
            if flag == "--full-traversal" {
                result.full_traversal = true;
                continue;
            }
            let value = args.next().ok_or(usage)?;
            match flag.as_str() {
                "--data-root" => result.root = value.into(),
                "--count" => result.count = value.parse()?,
                "--seed" => result.seed = value,
                "--case" => result.case = Some(value),
                "--batch-size" => result.batch = value.parse()?,
                "--samples" => result.samples = value.parse()?,
                "--warmup" => result.warmup = value.parse()?,
                "--page-size" => result.page_size = value.parse()?,
                "--sync-target" => result.sync_target = Some(value.into()),
                "--target-edges" => result.target_edges = Some(value.parse()?),
                "--max-batches" => result.max_batches = Some(value.parse()?),
                "--resume-from" => result.resume_from = Some(value.into()),
                "--seed-report" => result.seed_report = Some(value.into()),
                "--build-report" => result.build_report = Some(value.into()),
                "--transfer-report" => result.transfer_report = Some(value.into()),
                "--transfer-report-sha256" => result.transfer_report_sha256 = Some(value),
                "--baseline-report" => result.baseline_report = Some(value.into()),
                _ => return Err(usage.into()),
            }
        }
        require(result.root.is_absolute(), "data-root must be absolute")?;
        require(
            (1_000..=10_000_000).contains(&result.count),
            "count must be 1000..10000000",
        )?;
        require(
            (2..=1024).contains(&result.batch),
            "batch-size must be 2..1024 actual mutations",
        )?;
        require(
            (1..=128).contains(&result.page_size),
            "page-size must be 1..128",
        )?;
        require(
            (1..=10_000).contains(&result.samples) && result.warmup <= 100,
            "invalid query sample count",
        )?;
        require(
            !result.seed.is_empty() && result.seed.len() <= 128,
            "invalid fixture seed",
        )?;
        require(
            result.phase == "audit" || (!result.rebuild && result.sync_target.is_none()),
            "rebuild/sync-target require audit",
        )?;
        require(
            !result.from_genesis || (result.phase == "audit" && result.rebuild),
            "--from-genesis requires audit --rebuild",
        )?;
        require(
            match result.phase.as_str() {
                "sample" | "sample-cold" => result.case.is_some(),
                "stage3-metrics" => true,
                _ => result.case.is_none(),
            },
            "--case is required for sample and optional only for stage3-metrics",
        )?;
        require(
            result.baseline_report.is_none()
                || (result.phase == "stage3-metrics"
                    && result
                        .baseline_report
                        .as_ref()
                        .is_some_and(|p| p.is_absolute())),
            "--baseline-report must be an absolute path and requires stage3-metrics",
        )?;
        transfer::options(&result)?;
        if result.phase == "grow" {
            require(
                matches!(result.count, 10_000 | 1_000_000)
                    && result.target_edges == Some(10 * result.count)
                    && result.seed_report.as_ref().is_some_and(|p| p.is_absolute())
                    && result
                        .build_report
                        .as_ref()
                        .is_some_and(|p| p.is_absolute())
                    && result.resume_from.as_ref().is_none_or(|p| p.is_absolute())
                    && result.max_batches.is_none_or(|n| n > 0),
                "grow requires N=10000/1000000, T=10*N, absolute seed/build receipts and positive max-batches",
            )?;
        } else if matches!(result.phase.as_str(), "view-input" | "view-probe") {
            require(
                matches!(result.count, 10_000 | 1_000_000)
                    && result.target_edges.is_none()
                    && (result.transfer_report.is_some()
                        || (result.seed_report.is_none() && result.build_report.is_none()))
                    && result.resume_from.as_ref().is_none_or(|p| p.is_absolute())
                    && result.max_batches.is_none_or(|n| n > 0)
                    && (result.phase == "view-input" || result.max_batches.is_none())
                    && (result.phase != "view-probe" || result.page_size == 128),
                "view phases require N=10000/1000000, absolute resume; input-only positive max-batches; probe page128",
            )?;
        } else {
            require(
                result.target_edges.is_none()
                    && result.max_batches.is_none()
                    && result.resume_from.is_none()
                    && (result.transfer_report.is_some()
                        || (result.seed_report.is_none() && result.build_report.is_none())),
                "growth options require grow phase",
            )?;
        }
        Ok(Some(result))
    }
}

pub(super) fn database_url(root: &std::path::Path) -> String {
    format!("sqlite://{}", root.join("graph.sqlite3").display())
}

pub async fn run() -> Result<()> {
    if matches!(
        std::env::args().nth(1).as_deref(),
        Some("million-successor" | "million-isolated")
    ) {
        return successor::run().await;
    }
    if std::env::args().nth(1).as_deref() == Some("replay-seed") {
        return stage3_metrics::run_replay_seed().await;
    }
    if std::env::args().nth(1).as_deref() == Some("crash-worker") {
        return stage3_metrics::run_crash_worker().await;
    }
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    if options.apply_timing {
        let timing = timing::Collector::default();
        run_with_options(options, Some(&timing), None)
            .with_subscriber(timing.subscriber())
            .await
    } else {
        run_with_options(options, None, None).await
    }
}

async fn run_with_options(
    options: Options,
    timing: Option<&timing::Collector>,
    successor: Option<successor::Invocation>,
) -> Result<()> {
    let started = Instant::now();
    let mut phases = BTreeMap::new();
    let mut fixture = match fixture::Fixture::open(&options) {
        Ok(fixture) => fixture,
        Err(error) => {
            println!(
                "{}",
                serde_json::to_string(&json!({
                    "schema_version": 1, "suite": "metadata_scale", "phase": options.phase,
                    "status": "failed", "input": null, "result": null, "growth": null, "views": null,
                    "database": null, "transfer": null,
                    "error": error.to_string(), "elapsed_ms": millis(started),
                    "resources": {"store_opened": false, "store_closed": null,
                        "identity_map_opened": null, "identity_map_closed": null,
                        "growth_manifest_closed": null, "growth_close_error": null,
                        "views_manifest_closed": null, "views_close_error": null,
                        "close_error": null, "map_close_error": null,
                        "scope": "Fixture open failed before ownership returned; internal map closure is unknown"}
                }))?
            );
            return Err(error);
        }
    };
    let admission = match successor {
        Some(invocation) => successor::load(&mut fixture, invocation),
        None => transfer::load(&mut fixture, &options),
    }
    .and_then(|()| grow::load(&mut fixture, &options))
    .and_then(|()| view_probe::guard(&fixture, &options.phase))
    .and_then(|()| {
        if options.phase == "view-input" {
            require(
                edit::settled_receipts(&mut fixture)?.len() == 2,
                "base probe and base sync must settle both legacy edits before view-input",
            )?;
        }
        Ok(())
    });
    let open_started = Instant::now();
    let mut store = None;
    let mut open_error = None;
    if admission.is_ok() {
        let url = fixture.database_url();
        let opened = if options.phase == "seed" {
            Store::open(&url).await
        } else {
            Store::open_existing(&url).await
        };
        match opened {
            Ok(opened) => store = Some(opened),
            Err(error) => open_error = Some(error),
        }
    }
    phases.insert("open_ms", millis(open_started));
    let operation_started = Instant::now();
    let mut outcome: Result<Value> = match admission {
        Err(error) => Err(error),
        Ok(()) => match store.as_ref() {
            None => match open_error.take() {
                Some(error) => Err(error.into()),
                None => Err("Store was not opened".into()),
            },
            Some(store) => match transfer::admit(store, &mut fixture, &options).await {
                Err(error) => Err(error),
                Ok(()) => match options.phase.as_str() {
                    "seed" => fixture.seed(store).await,
                    "shard-metrics" => shard_metrics::run(store, &options).await,
                    "stage3-metrics" => stage3_metrics::run(store, &mut fixture, &options).await,
                    "grow" => grow::run(store, &mut fixture, &options).await,
                    "view-input" => {
                        view_probe::input(
                            store,
                            &mut fixture,
                            options.max_batches,
                            options.resume_from.as_deref(),
                        )
                        .await
                    }
                    "view-probe" => {
                        view_probe::run(
                            store,
                            &mut fixture,
                            &options,
                            options.resume_from.as_deref(),
                        )
                        .await
                    }
                    "sample" | "sample-cold" => {
                        probe::sample_case(store, &mut fixture, &options).await
                    }
                    "plan" => probe::plans(store, &mut fixture, options.page_size).await,
                    "probe" => probe::run(store, &mut fixture, &options).await,
                    "reopen" => probe::reopen(store, &mut fixture, options.page_size).await,
                    "audit" => audit::run(store, &mut fixture, &options).await,
                    _ => unreachable!(),
                },
            },
        },
    };
    if outcome.is_ok() {
        if let Some(store) = store.as_ref() {
            if let Err(error) = transfer::verify_final(store, &mut fixture, &options).await {
                outcome = Err(error);
            }
        }
    }
    phases.insert("operation_ms", millis(operation_started));
    let close_started = Instant::now();
    let store_opened = store.is_some();
    let close = match store {
        Some(store) => Some(store.close().await),
        None => None,
    };
    phases.insert("close_ms", millis(close_started));
    let map_close = fixture.close();
    let mut resources = json!({"store_opened": store_opened, "identity_map_opened": true,
        "store_closed": close.as_ref().map(|r| r.is_ok()), "identity_map_closed": map_close.is_ok(),
        "close_error": close.as_ref().and_then(|r| r.as_ref().err()).map(ToString::to_string),
        "map_close_error": map_close.as_ref().err().map(ToString::to_string),
        "owner_instances": 0, "background_workers_started": 0});
    let growth_close = if options.phase == "grow" && fixture.growth_attempt_id.is_some() {
        Some(grow::finish(
            &mut fixture,
            outcome.is_ok(),
            &resources,
            outcome.as_ref().err().map(ToString::to_string),
        ))
    } else {
        None
    };
    resources["growth_manifest_closed"] = json!(growth_close.as_ref().map(|r| r.is_ok()));
    resources["growth_close_error"] = json!(
        growth_close
            .as_ref()
            .and_then(|r| r.as_ref().err())
            .map(ToString::to_string)
    );
    let growth = grow::summary(&fixture);
    if let (Some(summary), Ok(result)) = (&growth, &mut outcome) {
        if options.phase == "grow" {
            let initial = result["growth"]["initial_extra_edges"].clone();
            result["growth"] = summary.clone();
            result["growth"]["initial_extra_edges"] = initial;
        }
    }
    let view_phase = matches!(options.phase.as_str(), "view-input" | "view-probe");
    // Only an opened phase can own a new view attempt. The hook also checks
    // its process nonce, so admission/open failures never re-close prior work.
    let views = if view_phase && store_opened {
        view_probe::close(
            &fixture,
            &options.phase,
            outcome.is_ok(),
            close.as_ref().is_some_and(|r| r.is_ok()),
            map_close.is_ok(),
        )
    } else {
        view_probe::summary(&fixture)
    };
    let views_owned = views
        .as_ref()
        .ok()
        .is_some_and(|v| v["invocation_attempt_id"].is_string());
    resources["views_manifest_closed"] = json!(
        (view_phase && store_opened && (views_owned || views.is_err())).then(|| views.is_ok())
    );
    resources["views_close_error"] = json!(views.as_ref().err().map(ToString::to_string));
    if view_phase {
        if let (Ok(summary), Ok(result)) = (&views, &mut outcome) {
            result["views"] = summary.clone();
        }
    }
    let passed = outcome.is_ok()
        && close.as_ref().is_some_and(|r| r.is_ok())
        && map_close.is_ok()
        && growth_close.as_ref().is_none_or(|r| r.is_ok())
        && views.is_ok();
    let successor = successor::output(&fixture, outcome.as_ref().ok(), &resources, passed);
    let report = json!({
        "successor": successor,
        "schema_version": 1, "suite": "metadata_scale", "phase": options.phase,
        "status": if passed { "passed" } else { "failed" },
        "input": fixture.manifest, "result": outcome.as_ref().ok(), "growth": growth, "views": views.as_ref().ok(),
        "database": if options.transfer_report.is_some() && fixture.transfer_origin.is_none() {
            None
        } else { Some(fixture.database_path()) }, "transfer": fixture.transfer_origin,
        "error": outcome.as_ref().err().map(ToString::to_string),
        "phases_ms": phases, "elapsed_ms": millis(started),
        "apply_timing": timing::report(timing), "resources": resources,
        "measurement": "Native production Store, one logical SQLite space. Instant wall milliseconds; external runner retains whole-process CPU/RSS including oracle, validation and map reads. Query-call timers exclude preparation; open/operation/close are separate. Reopen retains OS caches; no cold-cache, HTTP, PG, NAS, body or CAS claim.",
    });
    println!("{}", serde_json::to_string(&report)?);
    require(passed, "metadata scale phase failed; see structured result")
}
