use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    future::Future,
    io::{Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use weft_storage::{
    Store, StoreError,
    items::{
        ItemError, ItemReadPoint, ItemReadVersion, ItemSelectionExplainRequest,
        ItemSelectionMemberPage, ItemSelectionMemberRequest, ItemSpaceState,
    },
};

type Result<T> = std::result::Result<T, &'static str>;
const MAX_INPUT_BYTES: u64 = 1024 * 1024;
const QUERY_SECONDS: u64 = 30;
const TOTAL_QUERY_SECONDS: u64 = 120;
const HELP: &str = r#"metadata_selection_member_probe
  --database ABS --input ABS --output NEW --read-point current|retained
  --samples 1|100 --warmup 0|5

All six options are required. Paths must be absolute; NEW must not exist.
Input is a regular JSON file, at most 1 MiB, containing exactly:
  {"state_item_id": "EXISTING-ITEM-UUID", "expected": ItemSpaceState,
   "requests": [ItemSelectionMemberRequest, ...]}
The 1..3 requests use the public DTO unchanged, with empty after and limit1..128.
expected is the COMPLETE previously saved state, including expected.key; it is
never refreshed from this database. The controller supplies the original case
requests and binds expected's provenance externally. No case is built into Rust.

Each warmup/sample reads the first page, then one continuation only if has_more.
No traversal, counts, business edits, recovery or migration. Both actual states
must equal saved expected. Retained mode really acquires and releases one owner;
these are control writes, and database/WAL byte identity is not claimed.

raw_ns covers only awaited public members calls. Hashing/validation and actual
public Members EXPLAIN (once for each observed page after sampling) are separate.
Hash the complete ordered Vec<ItemSummary> as compact serde JSON with recursively
sorted object keys. No titles, bodies, IDs, request data or cursors are emitted.
No percentiles. Failed observations never fill a successful timing slot.

All reads share 120 seconds, including intervening hashing; each read gets at
most 30 seconds. Retain acquisition is paused out of that budget and is awaited
fully. Timeout stops measurement; the final state check uses remaining budget.
Release and Store::close are always awaited fully, outside query timing, without
timeouts. Read cancellation need not interrupt SQLite immediately. The owner
and runtime drain normally; no forced process exit is used.

NEW is published exclusively by hard-linking a fully written, synced and closed
temporary file in the same directory. A file's probe_passed describes the probe
and input/Store cleanup, not its own publication. The final stdout JSON receipt
adds actual output open/write/sync/close/publish/removal results and exit_code.
Success requires receipt.passed plus actual process exit0. Keep failed reports
and receipts. Forced termination is not a normal-close guarantee.
"#;

struct Options {
    database: PathBuf,
    input: PathBuf,
    output: PathBuf,
    read_point: ReadMode,
    samples: usize,
    warmup: usize,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ReadMode {
    Current,
    Retained,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    state_item_id: String,
    expected: ItemSpaceState,
    requests: Vec<ItemSelectionMemberRequest>,
}

#[derive(PartialEq, Eq, Serialize)]
struct PageSummary {
    entries_sha256: String,
    count: usize,
    has_more: bool,
}

#[derive(Default, Serialize)]
struct Measurements {
    summary: Option<PageSummary>,
    raw_ns: Vec<u64>,
    warmup_raw_ns: Vec<u64>,
    explain: Option<Vec<String>>,
}

#[derive(Serialize)]
struct RequestReport {
    index: usize,
    passed: bool,
    first: Measurements,
    continuation: Measurements,
}

struct ReadFailure {
    error: &'static str,
    elapsed_ns: Option<u64>,
}

fn require(condition: bool, error: &'static str) -> Result<()> {
    if condition { Ok(()) } else { Err(error) }
}

fn absolute(value: String) -> Result<PathBuf> {
    let path = PathBuf::from(value);
    require(path.is_absolute(), "paths_must_be_absolute")?;
    Ok(path
        .parent()
        .ok_or("invalid_path")?
        .canonicalize()
        .map_err(|_| "path_parent_unavailable")?
        .join(path.file_name().ok_or("invalid_path")?))
}

fn options() -> Result<Option<Options>> {
    let mut args = std::env::args_os().skip(1);
    let mut values = BTreeMap::new();
    while let Some(flag) = args.next() {
        let flag = flag.into_string().map_err(|_| "invalid_option")?;
        if matches!(flag.as_str(), "--help" | "-h") && values.is_empty() && args.next().is_none() {
            eprintln!("{HELP}");
            return Ok(None);
        }
        require(
            matches!(
                flag.as_str(),
                "--database" | "--input" | "--output" | "--read-point" | "--samples" | "--warmup"
            ),
            "unknown_option",
        )?;
        let value = args
            .next()
            .ok_or("missing_option_value")?
            .into_string()
            .map_err(|_| "invalid_option_value")?;
        require(values.insert(flag, value).is_none(), "duplicate_option")?;
    }
    let mut take = |key: &str| values.remove(key).ok_or("missing_required_option_use_help");
    let database = absolute(take("--database")?)?
        .canonicalize()
        .map_err(|_| "database_unavailable")?;
    let input = absolute(take("--input")?)?
        .canonicalize()
        .map_err(|_| "input_unavailable")?;
    let output = absolute(take("--output")?)?;
    let read_point = match take("--read-point")?.as_str() {
        "current" => ReadMode::Current,
        "retained" => ReadMode::Retained,
        _ => return Err("invalid_read_point"),
    };
    let samples = take("--samples")?.parse().map_err(|_| "invalid_samples")?;
    let warmup = take("--warmup")?.parse().map_err(|_| "invalid_warmup")?;
    require([1, 100].contains(&samples), "invalid_samples")?;
    require([0, 5].contains(&warmup), "invalid_warmup")?;
    require(
        database.is_file() && input.is_file(),
        "inputs_must_be_regular_files",
    )?;
    let database_text = database.to_str().ok_or("unsupported_database_path")?;
    require(
        !database_text.contains(['?', '#', '%']) && !database_text.contains(":memory:"),
        "unsupported_database_path",
    )?;
    require(
        database != input && output != input && output != database,
        "paths_must_differ",
    )?;
    for suffix in ["-wal", "-shm", "-journal"] {
        require(
            output != PathBuf::from(format!("{database_text}{suffix}")),
            "output_is_database_sidecar",
        )?;
    }
    match std::fs::symlink_metadata(&output) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Ok(_) => return Err("output_exists"),
        Err(_) => return Err("output_metadata_failed"),
    }
    Ok(Some(Options {
        database,
        input,
        output,
        read_point,
        samples,
        warmup,
    }))
}

fn canonical_hash<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let mut value = serde_json::to_value(value).map_err(|_| "serialize_failed")?;
    value.sort_all_objects();
    let bytes = serde_json::to_vec(&value).map_err(|_| "serialize_failed")?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn failure(report: &mut Value, stage: &str, error: impl Serialize) {
    // Only this program constructs the report and its failure array.
    if let Some(failures) = report["failures"].as_array_mut() {
        failures.push(json!({"stage": stage, "error": error,
            "request_index": null, "phase": null, "index": null, "elapsed_ns": null}));
    }
}

fn read_failure(
    report: &mut Value,
    stage: &str,
    error: ReadFailure,
    request_index: Option<usize>,
    observation: Option<(&str, usize)>,
) {
    if let Some(failures) = report["failures"].as_array_mut() {
        failures.push(json!({"stage": stage, "error": error.error,
            "request_index": request_index, "phase": observation.map(|o| o.0),
            "index": observation.map(|o| o.1), "elapsed_ns": error.elapsed_ns}));
    }
}

fn load_input(path: &Path, report: &mut Value) -> Result<Input> {
    let mut file = File::open(path).map_err(|_| "input_open_failed")?;
    report["lifecycle"]["input_opened"] = json!(true);
    let result: Result<Input> = (|| {
        let metadata = file.metadata().map_err(|_| "input_metadata_failed")?;
        require(
            metadata.is_file() && metadata.len() <= MAX_INPUT_BYTES,
            "input_size_or_type_invalid",
        )?;
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_INPUT_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "input_read_failed")?;
        require(bytes.len() as u64 <= MAX_INPUT_BYTES, "input_too_large")?;
        let input: Input = serde_json::from_slice(&bytes).map_err(|_| "input_decode_failed")?;
        require(
            uuid::Uuid::parse_str(&input.state_item_id).is_ok(),
            "invalid_state_item_id",
        )?;
        require(input.expected.pending == 0, "expected_pending_nonzero")?;
        require(
            (1..=3).contains(&input.requests.len()),
            "invalid_request_count",
        )?;
        for request in &input.requests {
            require(
                request.after.is_empty(),
                "first_request_after_must_be_empty",
            )?;
            require((1..=128).contains(&request.limit), "invalid_page_limit")?;
        }
        report["expected_state_sha256"] = json!(canonical_hash(&input.expected)?);
        Ok(input)
    })();
    let closed = nix::unistd::close(file).is_ok();
    report["lifecycle"]["input_closed"] = json!(closed);
    if !closed {
        failure(report, "input_close", "close_failed");
    }
    let input = result?;
    require(closed, "input_close_failed")?;
    Ok(input)
}

fn item_error(error: ItemError) -> &'static str {
    match error {
        ItemError::InvalidKey => "invalid_key",
        ItemError::InvalidMutation => "invalid_mutation",
        ItemError::InvalidVersion => "invalid_version",
        ItemError::InvalidBatch => "invalid_batch",
        ItemError::InvalidPage => "invalid_page",
        ItemError::NotFound => "not_found",
        ItemError::Conflict => "conflict",
        ItemError::BodyNotReady => "body_not_ready",
        ItemError::StaleVersion => "stale_version",
        ItemError::Capacity => "capacity",
        ItemError::Schema => "schema",
        ItemError::SchemaViolation => "schema_violation",
        ItemError::PropertyNotIndexed { .. } => "property_not_indexed",
        ItemError::RebuildRequired => "rebuild_required",
        ItemError::Crdt => "crdt",
        ItemError::Database(_) => "database",
    }
}

fn store_error(error: StoreError) -> Value {
    match error {
        StoreError::InvalidDatabase => json!("invalid_database"),
        StoreError::Schema => json!("schema"),
        StoreError::Database(_) => json!("database"),
        StoreError::BrowserStorage => json!("browser_storage"),
        StoreError::Cleanup { primary, cleanup } => {
            json!({"primary": store_error(*primary), "cleanup": store_error(*cleanup)})
        }
    }
}

async fn bounded_read<T>(
    deadline: Instant,
    call: impl Future<Output = std::result::Result<T, ItemError>>,
) -> std::result::Result<(T, u64), ReadFailure> {
    let started = Instant::now();
    if started >= deadline {
        return Err(ReadFailure {
            error: "total_query_budget_exhausted",
            elapsed_ns: None,
        });
    }
    let call_deadline = (started + Duration::from_secs(QUERY_SECONDS)).min(deadline);
    let timed = async {
        let query_start = Instant::now();
        let result = call.await;
        (result, query_start.elapsed().as_nanos() as u64)
    };
    let outcome =
        tokio::time::timeout_at(tokio::time::Instant::from_std(call_deadline), timed).await;
    match outcome {
        Ok((Ok(value), raw_ns)) if Instant::now() <= call_deadline => Ok((value, raw_ns)),
        Ok((Err(error), elapsed_ns)) => Err(ReadFailure {
            error: item_error(error),
            elapsed_ns: Some(elapsed_ns),
        }),
        // Check elapsed time as well: a non-yielding future may finish beyond its deadline.
        _ => Err(ReadFailure {
            error: if call_deadline == deadline {
                "total_query_timeout"
            } else {
                "query_timeout"
            },
            elapsed_ns: Some(started.elapsed().as_nanos() as u64),
        }),
    }
}

async fn check_state(
    store: &Store,
    input: &Input,
    deadline: Instant,
    stage: &str,
    report: &mut Value,
) -> bool {
    // item_state can recover pending operations; an existing-item snapshot never does.
    match bounded_read(
        deadline,
        store.item_snapshot(&input.expected.key, &input.state_item_id),
    )
    .await
    {
        Ok((snapshot, _)) => {
            let matches_expected = snapshot.state == input.expected;
            match canonical_hash(&snapshot.state) {
                Ok(sha256) => {
                    report[stage] = json!({"sha256": sha256, "matches_expected": matches_expected})
                }
                Err(error) => {
                    failure(report, stage, error);
                    return false;
                }
            }
            if !matches_expected {
                failure(report, stage, "state_differs_from_saved_expected");
            }
            if Instant::now() >= deadline {
                failure(report, stage, "total_query_budget_exhausted");
                return false;
            }
            matches_expected
        }
        Err(error) => {
            read_failure(report, stage, error, None, None);
            false
        }
    }
}

fn summarize(
    page: &ItemSelectionMemberPage,
    request: &ItemSelectionMemberRequest,
    expected: &ItemSpaceState,
) -> Result<PageSummary> {
    require(
        page.version == ItemReadVersion::from(expected),
        "page_version_differs_from_saved_expected",
    )?;
    require(
        page.entries.len() <= request.limit as usize,
        "oversized_page",
    )?;
    require(
        !page.has_more
            || (!page.entries.is_empty()
                && !page.through.is_empty()
                && page.through != request.after),
        "nonadvancing_page",
    )?;
    Ok(PageSummary {
        entries_sha256: canonical_hash(&page.entries)?,
        count: page.entries.len(),
        has_more: page.has_more,
    })
}

async fn measure(
    store: &Store,
    input: &Input,
    request_index: usize,
    point: &ItemReadPoint,
    options: &Options,
    deadline: Instant,
    report: &mut Value,
) -> RequestReport {
    let first_request = &input.requests[request_index];
    let mut measured = RequestReport {
        index: request_index,
        passed: false,
        first: Measurements::default(),
        continuation: Measurements::default(),
    };
    let mut continuation_request = None;
    for (phase, count) in [("warmup", options.warmup), ("sample", options.samples)] {
        for index in 0..count {
            let mut request = first_request.clone();
            for page_index in 0..2 {
                let stage = if page_index == 0 {
                    "first"
                } else {
                    "continuation"
                };
                let (page, raw_ns) = match bounded_read(
                    deadline,
                    store.item_selection_members_at(&input.expected.key, point, &request),
                )
                .await
                {
                    Ok(value) => value,
                    Err(error) => {
                        read_failure(
                            report,
                            stage,
                            error,
                            Some(request_index),
                            Some((phase, index)),
                        );
                        return measured;
                    }
                };
                let samples = if page_index == 0 {
                    &mut measured.first
                } else {
                    &mut measured.continuation
                };
                let summary = summarize(&page, &request, &input.expected).and_then(|summary| {
                    require(
                        samples
                            .summary
                            .as_ref()
                            .is_none_or(|previous| previous == &summary),
                        "page_summary_changed",
                    )?;
                    require(Instant::now() < deadline, "total_query_budget_exhausted")?;
                    Ok(summary)
                });
                match summary {
                    Ok(summary) => samples.summary = Some(summary),
                    Err(error) => {
                        read_failure(
                            report,
                            stage,
                            ReadFailure {
                                error,
                                elapsed_ns: Some(raw_ns),
                            },
                            Some(request_index),
                            Some((phase, index)),
                        );
                        return measured;
                    }
                }
                if phase == "warmup" {
                    samples.warmup_raw_ns.push(raw_ns);
                } else {
                    samples.raw_ns.push(raw_ns);
                }
                if page_index == 1 || !page.has_more {
                    break;
                }
                request.after = page.through;
                continuation_request = Some(request.clone());
            }
        }
    }
    for (stage, request, is_first) in [
        ("first_explain", Some(first_request), true),
        ("continuation_explain", continuation_request.as_ref(), false),
    ] {
        if let Some(request) = request {
            let explain = ItemSelectionExplainRequest::Members {
                request: request.clone(),
            };
            match bounded_read(
                deadline,
                store.item_selection_explain_at(&input.expected.key, point, &explain),
            )
            .await
            {
                Ok((rows, _)) if !rows.is_empty() => {
                    if is_first {
                        measured.first.explain = Some(rows);
                    } else {
                        measured.continuation.explain = Some(rows);
                    }
                }
                Ok(_) => {
                    read_failure(
                        report,
                        stage,
                        ReadFailure {
                            error: "empty_explain",
                            elapsed_ns: None,
                        },
                        Some(request_index),
                        None,
                    );
                    return measured;
                }
                Err(error) => {
                    read_failure(report, stage, error, Some(request_index), None);
                    return measured;
                }
            }
        }
    }
    measured.passed = true;
    measured
}

async fn probe(options: &Options, input: &Input, report: &mut Value) {
    report["lifecycle"]["store_open_attempted"] = json!(true);
    let store =
        match Store::open_existing(&format!("sqlite://{}", options.database.display())).await {
            Ok(store) => store,
            Err(error) => {
                failure(report, "store_open_existing", store_error(error));
                return;
            }
        };
    report["lifecycle"]["store_opened"] = json!(true);
    let mut deadline = Instant::now() + Duration::from_secs(TOTAL_QUERY_SECONDS);
    let mut retained = None;
    let outcome: Result<()> = async {
        require(
            check_state(&store, input, deadline, "state_before", report).await,
            "initial_state_not_verified",
        )?;
        let point = match options.read_point {
            ReadMode::Current => ItemReadPoint::Current,
            ReadMode::Retained => {
                report["lifecycle"]["retain_attempted"] = json!(true);
                let started = Instant::now();
                let acquired = store
                    .item_retain_current(
                        &input.expected.key,
                        &format!("selection-probe-{}", uuid::Uuid::new_v4()),
                    )
                    .await;
                deadline += started.elapsed();
                retained = Some(acquired.map_err(item_error)?);
                report["lifecycle"]["retained"] = json!(true);
                let token = retained.as_ref().ok_or("retained_input_missing")?;
                let matches = token.version == ItemReadVersion::from(&input.expected);
                report["retained_matches_expected"] = json!(matches);
                require(matches, "retained_version_differs_from_saved_expected")?;
                ItemReadPoint::Retained(token.clone())
            }
        };
        for index in 0..input.requests.len() {
            let measured = measure(&store, input, index, &point, options, deadline, report).await;
            let passed = measured.passed;
            if let Some(requests) = report["requests"].as_array_mut() {
                requests.push(json!(measured));
            }
            require(passed, "measurement_failed")?;
        }
        Ok(())
    }
    .await;
    if let Err(error) = outcome {
        failure(report, "probe", error);
    }
    // Release, final state and close remain independent after every opened-Store path.
    if let Some(token) = retained {
        report["lifecycle"]["release_attempted"] = json!(true);
        let started = Instant::now();
        let released = store.item_release_retained(&token).await;
        deadline += started.elapsed();
        report["lifecycle"]["retained_released"] = json!(released.is_ok());
        if let Err(error) = released {
            failure(report, "release_retained", item_error(error));
        }
    }
    check_state(&store, input, deadline, "state_after", report).await;
    report["lifecycle"]["store_close_attempted"] = json!(true);
    let closed = store.close().await;
    report["lifecycle"]["store_closed"] = json!(closed.is_ok());
    if let Err(error) = closed {
        failure(report, "store_close", store_error(error));
    }
}

fn emit_receipt(receipt: &Value) -> bool {
    let mut stdout = std::io::stdout().lock();
    let emitted = serde_json::to_writer(&mut stdout, receipt).is_ok()
        && stdout.write_all(b"\n").is_ok()
        && stdout.flush().is_ok();
    if !emitted {
        eprintln!("metadata_selection_member_probe: exit_receipt_write_failed");
    }
    emitted
}

pub(super) async fn run() -> bool {
    let options = match options() {
        Ok(Some(options)) => options,
        Ok(None) => return true,
        Err(error) => {
            eprintln!("metadata_selection_member_probe: {error}");
            return false;
        }
    };
    let mut output_status = json!({"opened": false, "written": null, "synced": null,
        "closed": null, "published": false, "temporary_removed": null});
    let Some(output_parent) = options.output.parent() else {
        eprintln!("metadata_selection_member_probe: invalid_output_parent");
        return false;
    };
    let temporary = match tempfile::Builder::new()
        .prefix(".metadata-selection-member-")
        .tempfile_in(output_parent)
    {
        Ok(file) => file,
        Err(_) => {
            emit_receipt(
                &json!({"schema": 1, "passed": false, "exit_code": 1, "output": output_status,
                "output_error": "temporary_open_failed", "report": null}),
            );
            return false;
        }
    };
    output_status["opened"] = json!(true);
    let (mut output, temporary_path) = temporary.into_parts();
    let mut report = json!({"schema": 1, "probe_passed": false, "read_point": options.read_point,
        "samples": options.samples, "warmup": options.warmup, "expected_state_sha256": null,
        "state_before": null, "state_after": null, "retained_matches_expected": null,
        "requests": [], "failures": [],
        "limits": {"query_seconds": QUERY_SECONDS, "total_query_seconds": TOTAL_QUERY_SECONDS, "input_bytes": MAX_INPUT_BYTES},
        "lifecycle": {"input_opened": false, "input_closed": null, "store_open_attempted": false,
            "store_opened": false, "store_close_attempted": false, "store_closed": null,
            "retain_attempted": false, "retained": false, "release_attempted": false, "retained_released": null}});
    match load_input(&options.input, &mut report) {
        Ok(input) => probe(&options, &input, &mut report).await,
        Err(error) => failure(&mut report, "input", error),
    }
    let probe_passed = report["failures"]
        .as_array()
        .is_some_and(|failures| failures.is_empty());
    report["probe_passed"] = json!(probe_passed);
    let written = serde_json::to_writer_pretty(&mut output, &report).is_ok();
    let synced = output.sync_all().is_ok();
    let closed = nix::unistd::close(output).is_ok();
    output_status["written"] = json!(written);
    output_status["synced"] = json!(synced);
    output_status["closed"] = json!(closed);
    // hard_link publishes complete closed bytes atomically and cannot replace NEW.
    let published =
        written && synced && closed && std::fs::hard_link(&temporary_path, &options.output).is_ok();
    output_status["published"] = json!(published);
    let removed = temporary_path.close().is_ok();
    output_status["temporary_removed"] = json!(removed);
    let output_error = if !written {
        Some("output_write_failed")
    } else if !synced {
        Some("output_sync_failed")
    } else if !closed {
        Some("output_close_failed")
    } else if !published {
        Some("output_publish_failed")
    } else if !removed {
        Some("temporary_remove_failed")
    } else {
        None
    };
    let passed = probe_passed && output_error.is_none();
    let emitted = emit_receipt(
        &json!({"schema": 1, "passed": passed, "exit_code": if passed { 0 } else { 1 },
        "output": output_status, "output_error": output_error, "report": report}),
    );
    if !passed {
        eprintln!("metadata_selection_member_probe: failed; preserve report and exit receipt");
    }
    passed && emitted
}
