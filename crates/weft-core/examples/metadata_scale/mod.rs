mod audit;
mod edit;
mod fixture;
mod model;
mod oracle;
mod probe;
mod timing;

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
    sync_target: Option<PathBuf>,
    apply_timing: bool,
    full_traversal: bool,
}

impl Options {
    fn parse() -> Result<Option<Self>> {
        let usage = "metadata_scale seed|probe|reopen|audit --data-root 新目录 [--count 1000000] [--seed metadata-graph-v2] [--batch-size 512] [--samples 3] [--warmup 1] [--page-size 128] [--rebuild] [--sync-target 新目录] [--apply-timing] [--full-traversal]\n批次按实际 mutation 数（2..1024）与完整命令 4MiB 先到者截断。默认完整遍历代表查询；--full-traversal 遍历全部场景，百万随机续页可能重复扫描所有候选，请显式评估成本。重开前须先运行 probe 或 audit 生成独立 oracle 回执。";
        let mut args = std::env::args().skip(1);
        let phase = args.next().ok_or(usage)?;
        if matches!(phase.as_str(), "--help" | "-h") {
            eprintln!("{usage}");
            return Ok(None);
        }
        require(
            matches!(phase.as_str(), "seed" | "probe" | "reopen" | "audit"),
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
            sync_target: None,
            apply_timing: false,
            full_traversal: false,
        };
        let mut seen = std::collections::BTreeSet::new();
        while let Some(flag) = args.next() {
            require(seen.insert(flag.clone()), "duplicate option")?;
            if flag == "--rebuild" {
                result.rebuild = true;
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
                "--batch-size" => result.batch = value.parse()?,
                "--samples" => result.samples = value.parse()?,
                "--warmup" => result.warmup = value.parse()?,
                "--page-size" => result.page_size = value.parse()?,
                "--sync-target" => result.sync_target = Some(value.into()),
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
        Ok(Some(result))
    }
}

pub(super) fn database_url(root: &std::path::Path) -> String {
    format!("sqlite://{}", root.join("graph.sqlite3").display())
}

pub async fn run() -> Result<()> {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    if options.apply_timing {
        let timing = timing::Collector::default();
        run_with_options(options, Some(&timing))
            .with_subscriber(timing.subscriber())
            .await
    } else {
        run_with_options(options, None).await
    }
}

async fn run_with_options(options: Options, timing: Option<&timing::Collector>) -> Result<()> {
    let started = Instant::now();
    let mut fixture = fixture::Fixture::open(&options)?;
    let mut phases = BTreeMap::new();
    let open_started = Instant::now();
    let url = database_url(&options.root);
    let store = if options.phase == "seed" {
        Store::open(&url).await?
    } else {
        Store::open_existing(&url).await?
    };
    phases.insert("open_ms", millis(open_started));
    let operation_started = Instant::now();
    let outcome: Result<Value> = match options.phase.as_str() {
        "seed" => fixture.seed(&store).await,
        "probe" => probe::run(&store, &mut fixture, &options).await,
        "reopen" => probe::reopen(&store, &mut fixture, options.page_size).await,
        "audit" => audit::run(&store, &mut fixture, &options).await,
        _ => unreachable!(),
    };
    phases.insert("operation_ms", millis(operation_started));
    let close_started = Instant::now();
    let close = store.close().await;
    phases.insert("close_ms", millis(close_started));
    let map_close = fixture.close();
    let passed = outcome.is_ok() && close.is_ok() && map_close.is_ok();
    let report = json!({
        "schema_version": 1, "suite": "metadata_scale", "phase": options.phase,
        "status": if passed { "passed" } else { "failed" },
        "input": fixture.manifest, "result": outcome.as_ref().ok(),
        "error": outcome.as_ref().err().map(ToString::to_string),
        "phases_ms": phases, "elapsed_ms": millis(started),
        "apply_timing": timing::report(timing),
        "resources": {"store_closed": close.is_ok(), "identity_map_closed": map_close.is_ok(),
            "close_error": close.err().map(|e| e.to_string()),
            "map_close_error": map_close.err().map(|e| e.to_string()),
            "owner_instances": 0, "background_workers_started": 0},
        "measurement": "Native production Store, one logical SQLite space. Instant wall milliseconds; external runner must retain whole-process CPU/RSS, including oracle preparation, validation, and map reads. Individual query-call timers exclude oracle/construction/validation; open/operation/close are separate. Fixed seeds can scan every candidate again on continuation. Reopen means a fresh process/Store with OS caches retained; no cold-cache, HTTP, PG, NAS, body or CAS claim.",
    });
    println!("{}", serde_json::to_string(&report)?);
    require(passed, "metadata scale phase failed; see structured result")
}
