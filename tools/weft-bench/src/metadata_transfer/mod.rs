mod files;
mod options;
mod resources;
mod transfer;

use files::Output;
use options::Options;
use resources::{Resources, Server};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Write,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use weft_core::CancellationToken;
use weft_core::{
    items::*,
    lan::{self, AccessConfig},
    service::Owner,
};

type Result<T> = std::result::Result<T, &'static str>;

fn require(condition: bool, error: &'static str) -> Result<()> {
    if condition { Ok(()) } else { Err(error) }
}

fn millis(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn unix_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

#[derive(Default, Serialize)]
struct Progress {
    source_before: Option<ItemSpaceState>,
    source_after: Option<ItemSpaceState>,
    target_before: Option<ItemSpaceState>,
    target_after: Option<ItemSpaceState>,
    terminal_pending_page: Option<ItemPendingPage>,
    through: u64,
    pages: u64,
    batches: u64,
    chunks: u64,
    raw_bytes: u64,
    durable_chunks: u64,
    durable_batches_at_receive: u64,
    applied_batches_at_receive: u64,
    recovery_rounds: u64,
}

pub async fn run() -> Result<()> {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    let started = Instant::now();
    let started_unix_ms = unix_ms();
    let mut output = Output::open(&options.output, started)?;
    let mut resources = Resources::default();
    let mut progress = Progress::default();
    let mut phases = BTreeMap::new();
    let business_started = Instant::now();
    let outcome = async {
        files::check_stop(&options.stop_file)?;
        let token = files::token(&options.token_file)?;
        if options.phase == "serve" {
            serve(&options, &token, &mut resources, &mut output, &mut progress).await
        } else {
            transfer::receive(&options, &token, &mut resources, &mut output, &mut progress).await
        }
    }
    .await;
    phases.insert("business_ms", millis(business_started));
    let observation_started = Instant::now();
    let terminal_observation_error =
        if outcome.is_err() && options.phase == "receive" && progress.target_before.is_some() {
            transfer::observe_target(&options, &resources, &mut progress)
                .await
                .err()
        } else {
            None
        };
    phases.insert("terminal_observation_ms", millis(observation_started));
    let close_started = Instant::now();
    let (cleanup_passed, resource_report) = resources.close().await;
    phases.insert("close_ms", millis(close_started));
    let evidence_error = output.finish_events().err();
    let business_status = match outcome {
        Ok(()) => "passed",
        Err("cancelled") => "cancelled",
        Err(_) => "failed",
    };
    let passed = outcome.is_ok() && cleanup_passed && evidence_error.is_none();
    let status = if !cleanup_passed || evidence_error.is_some() {
        "failed"
    } else {
        business_status
    };
    let mut report = json!({
        "schema_version": 1, "suite": "metadata_transfer", "phase": options.phase,
        "status": status, "business_status": business_status,
        "cleanup_status": if cleanup_passed { "passed" } else { "failed" },
        "started_unix_ms": started_unix_ms, "finished_unix_ms": unix_ms(),
        "input": {"space": options.space, "resume": options.resume,
            "page_size": options.page_size, "max_chunk_bytes": MAX_ITEM_FRAGMENT_CHUNK_BYTES,
            "transfer_concurrency": 1},
        "result": progress, "error": outcome.err(), "evidence_error": evidence_error,
        "terminal_observation_error": terminal_observation_error,
        "report_write_error": Value::Null,
        "phases_ms": phases, "elapsed_ms": millis(started), "resources": resource_report,
        "full_properties_relationship_audit": "not_performed_use_trove_import_audit",
        "measurement": "Two independent native processes, authenticated loopback Core Connect raw organization transfer. Wall milliseconds include validation/evidence IO. No comparison with in-process Store sync throughput; no body/CAS or importer success claim. Supervisor must collect both process reports.",
    });
    let report_error = output.finish_report(&report).err();
    if let Some(error) = report_error {
        report["status"] = json!("failed");
        report["report_write_error"] = json!(error);
    }
    let stdout = std::io::stdout();
    let mut stdout = stdout.lock();
    serde_json::to_writer(&mut stdout, &report).map_err(|_| "stdout_write_failed")?;
    stdout.write_all(b"\n").map_err(|_| "stdout_write_failed")?;
    stdout.flush().map_err(|_| "stdout_flush_failed")?;
    require(
        passed && report_error.is_none(),
        "transfer_failed_see_result",
    )
}

async fn serve(
    options: &Options,
    token: &str,
    resources: &mut Resources,
    output: &mut Output,
    progress: &mut Progress,
) -> Result<()> {
    drop(files::existing(&options.database, false, false)?);
    let owner = Owner::open_existing(&options.database_url())
        .await
        .map_err(|_| "source_open_failed")?;
    resources.owner = Some(owner.clone());
    // Page observes the journal without State's recovery pass. The source must
    // already be quiescent; this tool does not finish a pending source import.
    let before = owner
        .item_page(PageItems {
            space: options.space.clone(),
            epoch: None,
            after: 0,
            limit: 1,
        })
        .await
        .map_err(|_| "source_state_failed")?
        .state;
    progress.source_before = Some(before.clone());
    require(
        before.key == options.space && before.pending == 0,
        "source_not_quiescent",
    )?;
    let access = AccessConfig::new(token).map_err(|_| "access_config_failed")?;
    let listener = tokio::net::TcpListener::bind(options.listen.ok_or("missing_listener")?)
        .await
        .map_err(|_| "listener_bind_failed")?;
    let endpoint = format!(
        "http://{}",
        listener
            .local_addr()
            .map_err(|_| "listener_address_failed")?
    );
    let stop = CancellationToken::new();
    resources.server = Some(Server {
        stop: stop.clone(),
        task: tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner.clone(),
            std::sync::Arc::new(|_, _| Ok(())),
            stop,
            access,
        )),
    });
    let ready = json!({"schema_version": 1, "suite": "metadata_transfer", "phase": "serve",
        "status": "ready", "endpoint": endpoint, "source": before});
    files::publish_ready(
        options.ready_file.as_ref().ok_or("missing_ready_file")?,
        &ready,
    )?;
    output.event("ready", ready)?;
    output.flush()?;
    loop {
        if files::stop_requested(&options.stop_file)? {
            break;
        }
        require(
            resources
                .server
                .as_ref()
                .is_some_and(|server| !server.task.is_finished()),
            "server_stopped_early",
        )?;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let after = owner
        .item_page(PageItems {
            space: options.space.clone(),
            epoch: Some(before.epoch.clone()),
            after: 0,
            limit: 1,
        })
        .await
        .map_err(|_| "source_final_state_failed")?
        .state;
    progress.source_after = Some(after.clone());
    output.event("source_final", json!(after))?;
    require(after == before, "source_changed")
}
