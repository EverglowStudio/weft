//! Current first-page plans for fixed requests; no result-page calls or timings.
//! Keep metadata_query_probe unchanged: its A/B input and binary contract is separate.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use weft_storage::{
    Store, StoreError,
    items::{ItemQuery, ItemReadVersion, ItemSpaceKey, ItemSpaceState},
};

type Result<T> = std::result::Result<T, &'static str>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Requests {
    space: ItemSpaceKey,
    state_item_id: String,
    queries: Vec<NamedQuery>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedQuery {
    name: String,
    query: ItemQuery,
    page_size: u32,
    traverse: bool,
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn canonical<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let mut value = serde_json::to_value(value).map_err(|_| "serialize_failed")?;
    value.sort_all_objects();
    serde_json::to_vec(&value).map_err(|_| "serialize_failed")
}

fn state_summary(state: &ItemSpaceState) -> Result<Value> {
    Ok(json!({
        "local_state_hash": hash(&canonical(state)?),
        "local_read_version_hash": hash(&canonical(&ItemReadVersion::from(state))?),
        "head": state.head, "change_head": state.change_head, "pending": state.pending,
        "item_count": state.item_count, "edge_count": state.edge_count,
    }))
}

fn failure(report: &mut Value, stage: &'static str, error: impl Serialize) {
    if let Some(failures) = report["failures"].as_array_mut() {
        failures.push(json!({"stage": stage, "error": error}));
    }
}

fn store_error(error: StoreError) -> Value {
    match error {
        StoreError::InvalidDatabase => json!("invalid_database"),
        StoreError::Schema => json!("schema"),
        StoreError::Fenced => json!("fenced"),
        StoreError::Database(_) => json!("database"),
        StoreError::BrowserStorage => json!("browser_storage"),
        StoreError::Cleanup { primary, cleanup } => {
            json!({"primary": store_error(*primary), "cleanup": store_error(*cleanup)})
        }
    }
}

fn load_requests(path: &Path, report: &mut Value) -> Result<Requests> {
    let mut file = File::open(path).map_err(|_| "requests_open_failed")?;
    let result = (|| {
        let mut bytes = Vec::new();
        (&mut file)
            .take(1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "requests_read_failed")?;
        if bytes.len() > 1024 * 1024 {
            return Err("requests_too_large");
        }
        report["requests_sha256"] = json!(hash(&bytes));
        let requests: Requests =
            serde_json::from_slice(&bytes).map_err(|_| "requests_decode_failed")?;
        if requests.queries.len() != 7
            || requests
                .queries
                .iter()
                .any(|q| q.page_size != 128 || q.traverse)
        {
            return Err("requires_seven_first_page_requests");
        }
        Ok(requests)
    })();
    let closed = nix::unistd::close(file).is_ok();
    report["cleanup"]["requests_closed"] = json!(closed);
    if !closed {
        failure(report, "requests_close", "close_failed");
    }
    let requests = result?;
    if !closed {
        return Err("requests_close_failed");
    }
    Ok(requests)
}

async fn read_state(store: &Store, requests: &Requests) -> Result<ItemSpaceState> {
    // item_state may recover pending operations; item_snapshot does not.
    store
        .item_snapshot(&requests.space, &requests.state_item_id)
        .await
        .map(|snapshot| snapshot.state)
        .map_err(|_| "state_snapshot_failed")
}

async fn explain(database: &Path, requests: &Requests, report: &mut Value) {
    let store = match Store::open_existing(&format!("sqlite://{}", database.display())).await {
        Ok(store) => store,
        Err(error) => {
            failure(report, "store_open_existing", store_error(error));
            return;
        }
    };
    let mut before = None;
    let outcome: Result<()> = async {
        let state = read_state(&store, requests).await?;
        report["state_before"] = state_summary(&state)?;
        if state.pending != 0 {
            return Err("initial_pending_nonzero");
        }
        before = Some(state);
        let mut plans = Vec::new();
        for request in &requests.queries {
            // The public API runs its bounded planner proof, then EXPLAIN QUERY PLAN.
            // It does not execute the selected result page or EXPLAIN ANALYZE.
            let plan = store
                .item_query_explain(&requests.space, &request.query, "", request.page_size)
                .await
                .map_err(|_| "public_explain_failed")?;
            plans.push(json!({"name": request.name, "query": request.query,
                "page_size": request.page_size, "after": "", "plan": plan}));
            report["plans"] = json!(plans);
        }
        Ok(())
    }
    .await;
    if let Err(error) = outcome {
        failure(report, "explain", error);
    }
    // Final state and owned close are attempted independently of Explain failure.
    match read_state(&store, requests).await {
        Ok(after) => {
            match state_summary(&after) {
                Ok(summary) => report["state_after"] = summary,
                Err(error) => failure(report, "final_state_summary", error),
            }
            let same = before.as_ref().is_some_and(|before| before == &after);
            report["same_state"] = json!(same);
            if !same || after.pending != 0 {
                failure(report, "final_state", "state_not_proven_equal");
            }
        }
        Err(error) => failure(report, "final_state", error),
    }
    let close = store.close().await;
    report["cleanup"]["store_closed"] = json!(close.is_ok());
    if let Err(error) = close {
        failure(report, "store_close", store_error(error));
    }
}

fn options() -> Result<BTreeMap<String, PathBuf>> {
    let mut args = std::env::args().skip(1);
    let mut paths = BTreeMap::new();
    while let Some(flag) = args.next() {
        if !matches!(flag.as_str(), "--database" | "--requests" | "--output") {
            return Err("use_database_requests_output_only");
        }
        let path = PathBuf::from(args.next().ok_or("missing_option_value")?);
        if !path.is_absolute() || paths.insert(flag, path).is_some() {
            return Err("absolute_unique_options_required");
        }
    }
    if paths.len() != 3 {
        return Err("missing_required_option");
    }
    Ok(paths)
}

async fn run(paths: BTreeMap<String, PathBuf>) -> bool {
    let mut output = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&paths["--output"])
    {
        Ok(file) => file,
        Err(_) => {
            eprintln!("metadata_query_explain: output_create_failed");
            return false;
        }
    };
    let mut report = json!({
        "schema": 1, "suite": "metadata_query_explain", "passed": false,
        "read_point": "current", "position": "first", "requests_sha256": null,
        "query_result_scans": false, "query_timings": null, "percentiles": null,
        "business_writes_requested": false, "retained": false,
        "state_before": null, "state_after": null, "same_state": null,
        "plans": [], "failures": [],
        "cleanup": {"requests_closed": null, "store_closed": null},
        "scope": "Public Explain with bounded planner proof; EQP rows are plan structure, not execution counts or speed evidence"
    });
    match load_requests(&paths["--requests"], &mut report) {
        Ok(requests) => explain(&paths["--database"], &requests, &mut report).await,
        Err(error) => failure(&mut report, "requests", error),
    }
    let passed = report["failures"].as_array().is_some_and(Vec::is_empty);
    report["passed"] = json!(passed);
    let written = serde_json::to_writer_pretty(&mut output, &report).is_ok();
    let synced = output.sync_all().is_ok();
    let closed = nix::unistd::close(output).is_ok();
    let passed = passed && written && synced && closed;
    let receipt = json!({"passed": passed, "exit_code": if passed { 0 } else { 1 },
        "output_written": written, "output_synced": synced, "output_closed": closed, "report": report});
    let mut stdout = std::io::stdout().lock();
    let emitted = serde_json::to_writer(&mut stdout, &receipt).is_ok()
        && stdout.write_all(b"\n").is_ok()
        && stdout.flush().is_ok();
    passed && emitted
}

fn main() -> std::process::ExitCode {
    nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o077));
    let paths = match options() {
        Ok(paths) => paths,
        Err(error) => {
            eprintln!("metadata_query_explain: {error}");
            return std::process::ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            eprintln!("metadata_query_explain: runtime_start_failed");
            return std::process::ExitCode::FAILURE;
        }
    };
    let passed = runtime.block_on(run(paths));
    drop(runtime);
    if passed {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::FAILURE
    }
}
