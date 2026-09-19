use super::*;
use std::collections::BTreeMap;

const DEFAULT_SCENARIOS: [&str; 3] = [
    "sqlite_edit_persist_visible",
    "job_cancel_close",
    "file_8mib_transfer_cancel_resume",
];
const EXTRA_SCENARIOS: [&str; 3] = ["document_scale", "sync_catchup", "lifecycle"];
const USAGE: &str = "用法：quality_baseline [--scenario NAME] [--samples 1..100] [--warmup 0..10]\n默认 samples=3、warmup=1，运行三个既有场景。\n场景：sqlite_edit_persist_visible、job_cancel_close、file_8mib_transfer_cancel_resume、document_scale、sync_catchup、lifecycle";

pub(super) struct Sample {
    elapsed_ms: f64,
    phases_ms: BTreeMap<String, f64>,
    pub(super) metrics: BTreeMap<String, f64>,
    resources: Value,
}

pub(super) struct Timer {
    started: Instant,
    previous: Instant,
    phases_ms: BTreeMap<String, f64>,
}
impl Timer {
    pub(super) fn new() -> Self {
        let started = Instant::now();
        Self {
            started,
            previous: started,
            phases_ms: BTreeMap::new(),
        }
    }
    pub(super) fn mark(&mut self, name: impl Into<String>) -> Result<()> {
        let now = Instant::now();
        let value = now.duration_since(self.previous).as_secs_f64() * 1000.0;
        require(
            self.phases_ms.insert(name.into(), value).is_none(),
            "duplicate phase name",
        )?;
        self.previous = now;
        Ok(())
    }
    pub(super) fn finish(self, resources: Value) -> Result<Sample> {
        require(
            resources["resources_zero"] == true,
            "sample did not verify resources",
        )?;
        Ok(Sample {
            elapsed_ms: self.started.elapsed().as_secs_f64() * 1000.0,
            phases_ms: self.phases_ms,
            metrics: BTreeMap::new(),
            resources,
        })
    }
}

struct Options {
    scenario: Option<String>,
    samples: usize,
    warmup: usize,
}
impl Options {
    fn parse() -> Result<Option<Self>> {
        let mut result = Self {
            scenario: None,
            samples: 3,
            warmup: 1,
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            if flag == "--help" || flag == "-h" {
                eprintln!("{USAGE}");
                return Ok(None);
            }
            require(
                matches!(flag.as_str(), "--scenario" | "--samples" | "--warmup"),
                USAGE,
            )?;
            require(seen.insert(flag.clone()), "duplicate CLI option")?;
            let value = args.next().ok_or_else(|| std::io::Error::other(USAGE))?;
            match flag.as_str() {
                "--scenario" => {
                    require(
                        DEFAULT_SCENARIOS.contains(&value.as_str())
                            || EXTRA_SCENARIOS.contains(&value.as_str()),
                        USAGE,
                    )?;
                    result.scenario = Some(value);
                }
                "--samples" => result.samples = value.parse()?,
                "--warmup" => result.warmup = value.parse()?,
                _ => unreachable!(),
            }
        }
        require(
            (1..=100).contains(&result.samples) && result.warmup <= 10,
            USAGE,
        )?;
        Ok(Some(result))
    }
}

fn workload(name: &str) -> Value {
    match name {
        "sqlite_edit_persist_visible" => json!({
            "storage": "temporary SQLite file", "transport": "direct", "edits": 1,
            "body_bytes": "SQLite document visible to another session 🦀\n".repeat(32).len(),
            "owners": 2, "clients": 2, "reopens": 1,
            "timing_start": "after open and initial watch; before edit"
        }),
        "job_cancel_close" => json!({
            "storage": "temporary SQLite file", "transport": "authenticated loopback HTTP Connect",
            "workers": 1, "jobs": 1, "steps": 60, "step_ms": 1000,
            "timing_start": "after running state; before cancel request"
        }),
        "file_8mib_transfer_cancel_resume" => json!({
            "storage": "temporary filesystem CAS and SQLite file",
            "transport": "authenticated loopback HTTP Connect", "file_bytes": FILE_FIXTURE_BYTES,
            "chunk_bytes": CHUNK_SIZE, "durable_prefix_bytes": CHUNK_SIZE,
            "full_downloads": 1, "cancelled_downloads": 1, "resumed_downloads": 1, "completed_reopens": 1,
            "cancel_gate": "after HTTP chunk 1 arrives, before Transfer receives it",
            "timing_start": "after source import and server readiness; before full download"
        }),
        _ => extended::workload(name),
    }
}

async fn sample(name: &str) -> Result<Sample> {
    match name {
        "sqlite_edit_persist_visible" => document_sample().await,
        "job_cancel_close" => cancel_sample().await,
        "file_8mib_transfer_cancel_resume" => file_sample().await,
        "document_scale" => extended::document_scale().await,
        "sync_catchup" => extended::sync_catchup().await,
        "lifecycle" => extended::lifecycle().await,
        _ => Err(std::io::Error::other("unknown scenario").into()),
    }
}

pub async fn run() -> Result<()> {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    let names = match options.scenario.as_deref() {
        Some(name) => vec![name],
        None => DEFAULT_SCENARIOS.to_vec(),
    };
    let mut scenarios = Vec::new();
    for name in names {
        let mut samples_ms = Vec::with_capacity(options.samples);
        let mut resources = Vec::with_capacity(options.samples);
        let mut phases_ms: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        let mut metrics: BTreeMap<String, Vec<f64>> = BTreeMap::new();
        let mut phase_keys = None;
        let mut metric_keys = None;
        for index in 0..options.warmup + options.samples {
            let timeout = if EXTRA_SCENARIOS.contains(&name) {
                Duration::from_secs(180)
            } else {
                WAIT
            };
            let result = tokio::time::timeout(timeout, sample(name)).await??;
            require(
                result.elapsed_ms.is_finite() && result.elapsed_ms > 0.0,
                "invalid total time",
            )?;
            require(!result.phases_ms.is_empty(), "missing phase measurements")?;
            require(
                result
                    .phases_ms
                    .values()
                    .chain(result.metrics.values())
                    .all(|v| v.is_finite() && *v >= 0.0),
                "invalid phase or metric",
            )?;
            let keys = result.phases_ms.keys().cloned().collect::<Vec<_>>();
            let mkeys = result.metrics.keys().cloned().collect::<Vec<_>>();
            require(
                phase_keys.get_or_insert_with(|| keys.clone()) == &keys,
                "phase names changed between samples",
            )?;
            require(
                metric_keys.get_or_insert_with(|| mkeys.clone()) == &mkeys,
                "metric names changed between samples",
            )?;
            if index < options.warmup {
                continue;
            }
            samples_ms.push(result.elapsed_ms);
            resources.push(result.resources);
            for (key, value) in result.phases_ms {
                phases_ms.entry(key).or_default().push(value);
            }
            for (key, value) in result.metrics {
                metrics.entry(key).or_default().push(value);
            }
        }
        let mut scenario = json!({
            "name": name, "workload": workload(name), "samples_ms": samples_ms,
            "phases_ms": phases_ms, "resources": resources
        });
        if !metrics.is_empty() {
            scenario["metrics"] = json!(metrics);
        }
        scenarios.push(scenario);
    }
    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema_version": 2, "suite": "core", "samples": options.samples, "warmup": options.warmup,
            "measurement": "Wall-clock milliseconds from Instant. Timing starts are scenario-specific in workload. Phases are successive non-overlapping intervals including their assertions; total also includes timer/bookkeeping overhead. Each run uses a fresh temporary fixture; warmup runs are checked but excluded from all reported arrays. Lifecycle ps RSS sampling is timed separately and included in total.",
            "resource_scope": "Public Owner/Client counters and lifetimes, successful database close, joined fixture/transfer tasks and reacquired file writer lock where applicable. Lifecycle checkpoints measure current-process RSS in KiB with ps after dropping closed handles, including allocator/runtime residency. Other CPU/RSS and process resources belong to the external runner.",
            "scenarios": scenarios
        }))?
    );
    Ok(())
}
