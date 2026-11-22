use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use weft_storage::{
    Store, StoreError,
    items::{
        ItemError, ItemList, ItemQuery, ItemReadPoint, ItemReadVersion, ItemSpaceKey,
        ItemSpaceState,
    },
};

type Result<T> = std::result::Result<T, &'static str>;
const MAX_REQUEST_BYTES: u64 = 1024 * 1024;
const MAX_QUERIES: usize = 64;
const MAX_TRAVERSAL_PAGES: usize = 65_536;
const QUERY_SECONDS: u64 = 600;
const RUN_SECONDS: u64 = 3600;

const HELP: &str = r#"metadata_query_probe
  --database ABS --requests ABS --output NEW --samples N --warmup W
  --read-point current|retained

All paths must be absolute; NEW must not exist. N=1..1000, W=0..100.
Requests are a regular UTF-8 JSON file, at most 1 MiB, with this shape:
{
  "space": {"app_id": "fixture", "workspace_id": "fixed"},
  "state_item_id": "FIXED-FIXTURE-ITEM-UUID",
  "queries": [{
    "name": "all_items", "page_size": 128, "traverse": false,
    "query": {"scope": {"kind": "all"},
              "predicate": {"kind": "and", "predicates": []}, "order": []}
  }]
}
There must be 1..64 uniquely named queries, page_size=1..128. Names are
non-sensitive ASCII labels (letters/digits/_/-), at most 64 bytes, not UUIDs.
query is deserialized directly as the public ItemQuery, without another DSL.
state_item_id must come from the SAME fixed fixture as the queries. Its public
item_snapshot supplies state without recovery or initialization. This probe
never obtains fixture expectations or replacement IDs from the database.

Each warmup/sample calls the first page, then a continuation ONLY if has_more.
W is separate from N. Successful raw_ns contains only public item_query_at wall
time, excluding JSON, hashing, state checks, retain/release and close. Failures
have separate elapsed_ns; failed observations never fill a sample slot. There
are no percentiles, including for N=1. The continuation may be absent.

traverse=true adds ONE separate streaming traversal after fixed-page sampling,
at most 65536 pages. Each named query has a 600-second budget including hashing;
all queries share a 3600-second budget. Read timeouts stop admission and fail;
they do not promise to interrupt SQLite's worker. Owned cleanup is drained,
without a timeout or forced exit, and may outlast the measurement deadline.
Hitting any limit is failure, never a successful truncated traversal.

Current uses the ordinary public Current path, with no retained owner. Retained
fixes ALL queries to one actual input and releases it before Store::close.
Retention acquisition/release are CONTROL WRITES, including lifecycle fences.
The database/WAL is NOT promised byte-identical in either mode. No recovery,
initialization, business mutation, CAS, marker or transfer-journal operation is
requested. Initial/final full state must match locally and pending must be zero.
Current observations are accepted only when that full-state equality holds. Local
state/version hashes are evidence ONLY: different database epochs/node IDs
must not reject logically equal entries across runs. Compare query summaries,
with source provenance and expected counts bound externally by the supervisor.

entries_hash is SHA-256 of compact serde JSON of the complete ItemEntry array,
recursively sorting object keys while preserving arrays and scalar values.
Traversal SHA-256 starts with metadata_query_probe/traversal/v1 followed by NUL;
each page contributes big-endian u64 ordinal (zero based), u64 JSON byte length,
the canonical array bytes, and one has_more byte (0/1). A final ASCII 'E' and
u64 page/entry totals finish the stream. Cursors are neither hashed nor emitted.
Only complete traversals have digest; failed traversal counts are partial.

The output JSON preserves failures and Store/input-file cleanup. Its own write,
sync and close results can only be known afterwards: capture the final stdout
JSON exit receipt as well (it also contains the report). Success requires BOTH
and native exit 0. Errors contain fixed categories, never query data or URLs.
Signals/forced termination are not a normal-close protocol.
"#;

struct Options {
    database: PathBuf,
    requests: PathBuf,
    output: PathBuf,
    samples: usize,
    warmup: usize,
    read_point: ReadMode,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ReadMode {
    Current,
    Retained,
}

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
    #[serde(default)]
    traverse: bool,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
struct PageSummary {
    entries_hash: String,
    count: usize,
    has_more: bool,
}

#[derive(Default, Serialize)]
struct Measurements {
    summary: Option<PageSummary>,
    raw_ns: Vec<u64>,
    warmup_raw_ns: Vec<u64>,
    failures: Vec<Value>,
}

#[derive(Default, Serialize)]
struct Traversal {
    complete: bool,
    digest: Option<String>,
    count: u64,
    pages: usize,
    raw_ns: Vec<u64>,
    failures: Vec<Value>,
}

#[derive(Serialize)]
struct QueryReport {
    name: String,
    page_size: u32,
    passed: bool,
    first: Measurements,
    continuation: Measurements,
    traversal: Option<Traversal>,
    failure: Option<&'static str>,
}

struct QueryRun<'a> {
    store: &'a Store,
    space: &'a ItemSpaceKey,
    spec: &'a NamedQuery,
    point: &'a ItemReadPoint,
    deadline: Instant,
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
                "--database"
                    | "--requests"
                    | "--output"
                    | "--samples"
                    | "--warmup"
                    | "--read-point"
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
    let requests = absolute(take("--requests")?)?
        .canonicalize()
        .map_err(|_| "requests_unavailable")?;
    let output = absolute(take("--output")?)?;
    let samples: usize = take("--samples")?.parse().map_err(|_| "invalid_samples")?;
    let warmup: usize = take("--warmup")?.parse().map_err(|_| "invalid_warmup")?;
    let read_point = match take("--read-point")?.as_str() {
        "current" => ReadMode::Current,
        "retained" => ReadMode::Retained,
        _ => return Err("invalid_read_point"),
    };
    require(
        (1..=1000).contains(&samples) && warmup <= 100,
        "invalid_sample_limits",
    )?;
    require(
        database.is_file() && requests.is_file(),
        "inputs_must_be_regular_files",
    )?;
    let database_text = database.to_str().ok_or("unsupported_database_path")?;
    require(
        !database_text.contains(['?', '#', '%']) && !database_text.contains(":memory:"),
        "unsupported_database_path",
    )?;
    require(
        output != database && output != requests && database != requests,
        "paths_must_differ",
    )?;
    for suffix in ["-wal", "-shm", "-journal"] {
        require(
            output != PathBuf::from(format!("{database_text}{suffix}")),
            "output_is_database_sidecar",
        )?;
    }
    Ok(Some(Options {
        database,
        requests,
        output,
        samples,
        warmup,
        read_point,
    }))
}

fn canonical<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>> {
    let mut value = serde_json::to_value(value).map_err(|_| "serialize_failed")?;
    value.sort_all_objects();
    serde_json::to_vec(&value).map_err(|_| "serialize_failed")
}

fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn failure(report: &mut Value, stage: &'static str, error: impl Serialize) {
    // This array is initialized once and never replaced by input data.
    if let Some(failures) = report["failures"].as_array_mut() {
        failures.push(json!({"stage": stage, "error": error}));
    }
}

fn load_requests(path: &Path, report: &mut Value) -> Result<Requests> {
    let mut file = File::open(path).map_err(|_| "requests_open_failed")?;
    let result: Result<Requests> = (|| {
        let metadata = file.metadata().map_err(|_| "requests_metadata_failed")?;
        require(
            metadata.is_file() && metadata.len() <= MAX_REQUEST_BYTES,
            "requests_size_or_type_invalid",
        )?;
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_REQUEST_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "requests_read_failed")?;
        require(
            bytes.len() as u64 <= MAX_REQUEST_BYTES,
            "requests_too_large",
        )?;
        report["requests_sha256"] = json!(hash(&bytes));
        let requests: Requests =
            serde_json::from_slice(&bytes).map_err(|_| "requests_decode_failed")?;
        require(
            (1..=MAX_QUERIES).contains(&requests.queries.len()),
            "invalid_query_count",
        )?;
        require(
            uuid::Uuid::parse_str(&requests.state_item_id).is_ok(),
            "invalid_state_item_id",
        )?;
        let mut names = BTreeSet::new();
        for query in &requests.queries {
            require(
                !query.name.is_empty()
                    && query.name.len() <= 64
                    && query
                        .name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
                    && uuid::Uuid::parse_str(&query.name).is_err()
                    && names.insert(&query.name),
                "invalid_or_duplicate_query_name",
            )?;
            require((1..=128).contains(&query.page_size), "invalid_page_size")?;
        }
        Ok(requests)
    })();
    let closed = nix::unistd::close(file).is_ok();
    report["cleanup"]["requests_closed"] = json!(closed);
    if !closed {
        failure(report, "requests_close", "close_failed");
    }
    let requests = result?;
    require(closed, "requests_close_failed")?;
    Ok(requests)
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

async fn read_state(store: &Store, requests: &Requests) -> Result<ItemSpaceState> {
    // item_state recovers pending operations; this existing-item read never does.
    store
        .item_snapshot(&requests.space, &requests.state_item_id)
        .await
        .map(|snapshot| snapshot.state)
        .map_err(item_error)
}

fn state_summary(state: &ItemSpaceState) -> Result<Value> {
    Ok(json!({
        "local_state_hash": hash(&canonical(state)?),
        "local_read_version_hash": hash(&canonical(&ItemReadVersion::from(state))?),
        "head": state.head, "change_head": state.change_head, "pending": state.pending,
        "item_count": state.item_count, "edge_count": state.edge_count,
    }))
}

async fn query_page(
    run: &QueryRun<'_>,
    after: &str,
) -> std::result::Result<(ItemList, u64), Value> {
    if Instant::now() >= run.deadline {
        return Err(json!({"error": "elapsed_limit", "elapsed_ns": null}));
    }
    let attempt = Instant::now();
    let call = async {
        let start = Instant::now();
        let result = run
            .store
            .item_query_at(
                run.space,
                run.point,
                &run.spec.query,
                after,
                run.spec.page_size,
            )
            .await;
        (result, start.elapsed().as_nanos() as u64)
    };
    match tokio::time::timeout_at(tokio::time::Instant::from_std(run.deadline), call).await {
        Ok((Ok(page), ns)) => Ok((page, ns)),
        Ok((Err(error), ns)) => Err(json!({"error": item_error(error), "elapsed_ns": ns})),
        Err(_) => Err(
            json!({"error": "elapsed_limit", "elapsed_ns": attempt.elapsed().as_nanos() as u64}),
        ),
    }
}

fn summarize(page: &ItemList, spec: &NamedQuery, after: &str) -> Result<(PageSummary, Vec<u8>)> {
    require(
        page.entries.len() <= spec.page_size as usize,
        "oversized_page",
    )?;
    require(
        !page.has_more
            || (!page.entries.is_empty() && !page.through.is_empty() && page.through != after),
        "nonadvancing_page",
    )?;
    let bytes = canonical(&page.entries)?;
    Ok((
        PageSummary {
            entries_hash: hash(&bytes),
            count: page.entries.len(),
            has_more: page.has_more,
        },
        bytes,
    ))
}

async fn sample_page(
    run: &QueryRun<'_>,
    after: &str,
    warmup: bool,
    index: usize,
    measurements: &mut Measurements,
) -> Result<ItemList> {
    let (page, ns) = match query_page(run, after).await {
        Ok(page) => page,
        Err(error) => {
            measurements
                .failures
                .push(json!({"warmup": warmup, "index": index, "call": error}));
            return Err("query_call_failed");
        }
    };
    let validation = summarize(&page, run.spec, after).and_then(|(summary, _)| {
        require(
            measurements
                .summary
                .as_ref()
                .is_none_or(|expected| expected == &summary),
            "page_changed",
        )?;
        measurements.summary = Some(summary);
        require(Instant::now() < run.deadline, "elapsed_limit")
    });
    if let Err(error) = validation {
        measurements
            .failures
            .push(json!({"warmup": warmup, "index": index, "error": error, "elapsed_ns": ns}));
        return Err(error);
    }
    if warmup {
        measurements.warmup_raw_ns.push(ns);
    } else {
        measurements.raw_ns.push(ns);
    }
    Ok(page)
}

async fn traverse(
    run: &QueryRun<'_>,
    first: &Measurements,
    continuation: &Measurements,
    result: &mut Traversal,
) -> Result<()> {
    let mut digest = Sha256::new();
    digest.update(b"metadata_query_probe/traversal/v1\0");
    let mut after = String::new();
    loop {
        require(result.pages < MAX_TRAVERSAL_PAGES, "traversal_page_limit")?;
        let (page, ns) = match query_page(run, &after).await {
            Ok(page) => page,
            Err(error) => {
                result.failures.push(error);
                return Err("traversal_call_failed");
            }
        };
        let validated = summarize(&page, run.spec, &after).and_then(|(summary, bytes)| {
            let expected = match result.pages {
                0 => first.summary.as_ref(),
                1 => continuation.summary.as_ref(),
                _ => None,
            };
            require(
                expected.is_none_or(|expected| expected == &summary),
                "traversal_page_changed",
            )?;
            require(Instant::now() < run.deadline, "elapsed_limit")?;
            Ok(bytes)
        });
        let bytes = match validated {
            Ok(bytes) => bytes,
            Err(error) => {
                result
                    .failures
                    .push(json!({"error": error, "elapsed_ns": ns}));
                return Err(error);
            }
        };
        digest.update((result.pages as u64).to_be_bytes());
        digest.update((bytes.len() as u64).to_be_bytes());
        digest.update(&bytes);
        digest.update([u8::from(page.has_more)]);
        result.count += page.entries.len() as u64;
        result.pages += 1;
        result.raw_ns.push(ns);
        require(Instant::now() < run.deadline, "elapsed_limit")?;
        if !page.has_more {
            digest.update(b"E");
            digest.update((result.pages as u64).to_be_bytes());
            digest.update(result.count.to_be_bytes());
            result.digest = Some(format!("{:x}", digest.finalize()));
            result.complete = true;
            return Ok(());
        }
        after = page.through;
    }
}

async fn measure(
    store: &Store,
    requests: &Requests,
    spec: &NamedQuery,
    point: &ItemReadPoint,
    options: &Options,
    run_deadline: Instant,
) -> QueryReport {
    let mut report = QueryReport {
        name: spec.name.clone(),
        page_size: spec.page_size,
        passed: false,
        first: Measurements::default(),
        continuation: Measurements::default(),
        traversal: spec.traverse.then(Traversal::default),
        failure: None,
    };
    let run = QueryRun {
        store,
        space: &requests.space,
        spec,
        point,
        deadline: run_deadline.min(Instant::now() + Duration::from_secs(QUERY_SECONDS)),
    };
    let result: Result<()> = async {
        for warmup in [true, false] {
            for index in 0..if warmup {
                options.warmup
            } else {
                options.samples
            } {
                let first = sample_page(&run, "", warmup, index, &mut report.first).await?;
                if first.has_more {
                    sample_page(
                        &run,
                        &first.through,
                        warmup,
                        index,
                        &mut report.continuation,
                    )
                    .await?;
                }
            }
        }
        if let Some(traversal) = &mut report.traversal {
            traverse(&run, &report.first, &report.continuation, traversal).await?;
        }
        Ok(())
    }
    .await;
    report.failure = result.err();
    report.passed = report.failure.is_none();
    report
}

async fn probe(options: &Options, requests: &Requests, report: &mut Value) {
    let store =
        match Store::open_existing(&format!("sqlite://{}", options.database.display())).await {
            Ok(store) => store,
            Err(error) => {
                failure(report, "store_open_existing", store_error(error));
                return;
            }
        };
    let mut before = None;
    let mut retained = None;
    let outcome: Result<()> = async {
        let state = read_state(&store, requests).await?;
        report["state_before"] = state_summary(&state)?;
        before = Some(state);
        require(
            before.as_ref().is_some_and(|state| state.pending == 0),
            "initial_pending_nonzero",
        )?;
        let point = match options.read_point {
            ReadMode::Current => ItemReadPoint::Current,
            ReadMode::Retained => {
                report["controlled_writes"]["retain_attempted"] = json!(true);
                retained = Some(
                    store
                        .item_retain_current(
                            &requests.space,
                            &format!("query-probe-{}", uuid::Uuid::new_v4()),
                        )
                        .await
                        .map_err(item_error)?,
                );
                report["controlled_writes"]["retained"] = json!(true);
                let input = retained.as_ref().ok_or("retained_input_missing")?;
                let matched = before
                    .as_ref()
                    .is_some_and(|state| input.version == ItemReadVersion::from(state));
                report["retained_matches_initial"] = json!(matched);
                require(matched, "state_changed_before_retain")?;
                ItemReadPoint::Retained(input.clone())
            }
        };
        let deadline = Instant::now() + Duration::from_secs(RUN_SECONDS);
        for spec in &requests.queries {
            let measured = measure(&store, requests, spec, &point, options, deadline).await;
            let passed = measured.passed;
            if let Some(queries) = report["queries"].as_array_mut() {
                queries.push(json!(measured));
            }
            require(passed, "query_measurement_failed")?;
        }
        Ok(())
    }
    .await;
    if let Err(error) = outcome {
        failure(report, "measurement", error);
    }
    // No early returns after open: release, final state and close are independent.
    if let Some(input) = &retained {
        report["controlled_writes"]["release_attempted"] = json!(true);
        let release = store.item_release_retained(input).await;
        report["cleanup"]["retained_released"] = json!(release.is_ok());
        if let Err(error) = release {
            failure(report, "release_retained", item_error(error));
        }
    }
    match read_state(&store, requests).await {
        Ok(after) => {
            match state_summary(&after) {
                Ok(summary) => report["state_after"] = summary,
                Err(error) => failure(report, "final_state_summary", error),
            }
            let same = before.as_ref().is_some_and(|before| before == &after);
            report["same_state"] = json!(same);
            if !same {
                failure(report, "final_state", "state_not_proven_equal");
            }
            if after.pending != 0 {
                failure(report, "final_state", "pending_nonzero");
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

pub(super) async fn run() -> bool {
    let options = match options() {
        Ok(Some(options)) => options,
        Ok(None) => return true,
        Err(error) => {
            eprintln!("metadata_query_probe: {error}");
            return false;
        }
    };
    let mut output = match OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&options.output)
    {
        Ok(file) => file,
        Err(_) => {
            eprintln!("metadata_query_probe: output_create_new_failed");
            return false;
        }
    };
    let mut report = json!({
        "schema": 1, "passed": false, "requests_sha256": null,
        "samples": options.samples, "warmup": options.warmup, "percentiles": null,
        "read_point": options.read_point,
        "sample_kind": if options.samples == 1 { "single_observation" } else { "raw_observations" },
        "limits": {"request_bytes": MAX_REQUEST_BYTES, "queries": MAX_QUERIES,
            "traversal_pages": MAX_TRAVERSAL_PAGES, "query_seconds": QUERY_SECONDS, "run_seconds": RUN_SECONDS},
        "query_count": null, "queries": [], "failures": [],
        "state_before": null, "state_after": null, "same_state": null, "retained_matches_initial": null,
        "state_hashes_are_local_only": true, "external_expectations_checked": false,
        "business_writes_requested": false, "database_bytes_unchanged_claimed": false,
        "controlled_writes": {"retain_attempted": false, "retained": false, "release_attempted": false},
        "cleanup": {"requests_closed": null, "retained_released": null, "store_closed": null},
        "output_file_cleanup": "see_final_stdout_exit_receipt"
    });
    match load_requests(&options.requests, &mut report) {
        Ok(requests) => {
            report["query_count"] = json!(requests.queries.len());
            probe(&options, &requests, &mut report).await;
        }
        Err(error) => failure(&mut report, "requests", error),
    }
    let passed = report["failures"]
        .as_array()
        .is_some_and(|failures| failures.is_empty());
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
    if !emitted {
        eprintln!("metadata_query_probe: exit_receipt_write_failed");
    }
    if !passed {
        eprintln!("metadata_query_probe: failed; preserve output and exit receipt");
    }
    passed && emitted
}
