mod http;
mod workload;

use http::{RAW_PAGE_BATCHES, Resources};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    future::Future,
    time::Instant,
};
use weft_core::{client::Client, items::*, service::Owner};
use workload::{
    BODY_BYTES, CHILDREN_PER_BATCH, PAGE_SIZE, all_children, body_receipt, catch_up_body, receipt,
    same_body, seed,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const USAGE: &str = "Usage: item_scale [--size 100|1000|10000] [--samples 1..100] [--warmup 0..10]\nDefaults: --size 100 --samples 1 --warmup 0. Stdout is one JSON report.";

fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

async fn timed<T, E: std::fmt::Display>(
    phases: &mut BTreeMap<&'static str, f64>,
    name: &'static str,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    require(!phases.contains_key(name), "duplicate measurement phase")?;
    let start = Instant::now();
    let result = operation.await;
    phases.insert(name, start.elapsed().as_secs_f64() * 1000.0);
    result.map_err(|error| std::io::Error::other(format!("{name}: {error}")).into())
}

struct Options {
    size: usize,
    samples: usize,
    warmup: usize,
}
impl Options {
    fn parse() -> Result<Option<Self>> {
        let mut options = Self {
            size: 100,
            samples: 1,
            warmup: 0,
        };
        let mut seen = BTreeSet::new();
        let mut args = std::env::args().skip(1);
        while let Some(flag) = args.next() {
            if flag == "--help" || flag == "-h" {
                eprintln!("{USAGE}");
                return Ok(None);
            }
            require(
                matches!(flag.as_str(), "--size" | "--samples" | "--warmup"),
                USAGE,
            )?;
            require(seen.insert(flag.clone()), "duplicate CLI option")?;
            let value: usize = args
                .next()
                .ok_or_else(|| std::io::Error::other(USAGE))?
                .parse()?;
            match flag.as_str() {
                "--size" => options.size = value,
                "--samples" => options.samples = value,
                "--warmup" => options.warmup = value,
                _ => unreachable!(),
            }
        }
        require(
            [100, 1000, 10000].contains(&options.size)
                && (1..=100).contains(&options.samples)
                && options.warmup <= 10,
            USAGE,
        )?;
        Ok(Some(options))
    }
}

async fn close_direct(client: &Client, owner: &Owner) -> Result<()> {
    require(
        client.close().await,
        "direct client did not acknowledge close",
    )?;
    owner.close().await?;
    Ok(())
}

async fn sample_workload(
    directory: &std::path::Path,
    size: usize,
    resources: &mut Resources,
    phases: &mut BTreeMap<&'static str, f64>,
) -> Result<(Value, Value)> {
    let database = format!("sqlite:{}", directory.join("source.db").display());
    let owner = timed(phases, "source_open", resources.open(&database)).await?;
    let client = resources.direct(owner.clone());
    let fixture = timed(phases, "seed", seed(&client, size)).await?;
    fixture.verify_state(&fixture.state)?;
    require(
        fixture.state.item_count == size as u64 + 3
            && fixture.state.edge_count == size as u64 + 5
            && fixture.state.head == size.div_ceil(CHILDREN_PER_BATCH) as u64 + 2,
        "seed counts differ from the measurement protocol",
    )?;

    let first = timed(
        phases,
        "children_first_page",
        client.item_children(fixture.list(&fixture.root, String::new())),
    )
    .await?;
    let pages = timed(
        phases,
        "children_keyset_all",
        all_children(&client, &fixture, size),
    )
    .await?;
    fixture.verify_pages(&pages, &fixture.root, false, &fixture.document)?;
    require(
        first == pages[0],
        "first page differs from complete traversal",
    )?;
    let middle_index = (size / 2) / PAGE_SIZE as usize;
    // Reuse a real opaque cursor returned by traversal; never synthesize one
    // from an offset or an item ID. Cursor discovery is outside this phase.
    let middle_request = fixture.list(&fixture.root, pages[middle_index - 1].through.clone());
    let middle = timed(
        phases,
        "children_middle_page",
        client.item_children(middle_request),
    )
    .await?;
    require(
        middle == pages[middle_index],
        "middle page differs from complete traversal",
    )?;
    let children_pages = pages.len();
    let original_first = first.entries[0]
        .edge
        .as_ref()
        .ok_or("missing first edge")?
        .id
        .clone();
    let last_edge = pages
        .last()
        .and_then(|page| page.entries.last())
        .and_then(|entry| entry.edge.as_ref())
        .ok_or("missing last edge")?
        .id
        .clone();
    drop(pages);
    drop(first);
    drop(middle);

    let request = fixture.edit(
        "reorder",
        &fixture.state.applied_version,
        ItemMutation::ReorderEdge {
            edge_id: last_edge.clone(),
            order: ItemOrderTarget::Start,
        },
    );
    let reordered = timed(phases, "reorder_edge", client.item_apply(request)).await?;
    receipt(&reordered, fixture.state.head)?;
    let reordered_page = timed(
        phases,
        "children_after_reorder",
        client.item_children(fixture.list(&fixture.root, String::new())),
    )
    .await?;
    require(
        reordered_page.entries[0]
            .edge
            .as_ref()
            .is_some_and(|e| e.id == last_edge)
            && reordered_page.entries[1]
                .edge
                .as_ref()
                .is_some_and(|e| e.id == original_first),
        "reorder did not change the SQL sequence",
    )?;

    let mut document = fixture.document.clone();
    document.summary.title = "Document after title edit".into();
    let request = fixture.edit(
        "edit-title",
        &reordered.state.applied_version,
        ItemMutation::SetTitle {
            item: ItemRef::Id(document.summary.id.clone()),
            title: document.summary.title.clone(),
        },
    );
    let title = timed(phases, "edit_title", client.item_apply(request)).await?;
    receipt(&title, reordered.state.head)?;
    fixture.verify_state(&title.state)?;
    require(
        client.item_get(fixture.get(&document.summary.id)).await? == document,
        "title edit changed unexpected fields",
    )?;

    same_body(
        &client.item_body_get(fixture.body_key()).await?,
        &fixture.body,
    )?;
    let mut body = fixture
        .body
        .text
        .clone()
        .ok_or_else(|| std::io::Error::other("missing seed body"))?;
    body.replace_range(BODY_BYTES - 1.., "!");
    let request = EditItemBody {
        key: fixture.body_key(),
        command_id: "edit-body".into(),
        expected_version: Some(fixture.body.state.applied_version.clone()),
        text: body.clone(),
    };
    let edited = timed(phases, "edit_body", client.item_body_edit(request)).await?;
    body_receipt(&edited, fixture.body.state.head)?;
    require(
        edited.snapshot.text.as_ref() == Some(&body),
        "body ACK differs from expected text",
    )?;
    same_body(
        &client.item_body_get(fixture.body_key()).await?,
        &edited.snapshot,
    )?;
    require(
        client.item_state(fixture.key.clone()).await? == title.state,
        "body edit changed organization state",
    )?;
    require(
        client.item_get(fixture.get(&document.summary.id)).await? == document,
        "body edit changed item metadata",
    )?;
    fixture.verify_extra_relations(&client, &document).await?;

    timed(phases, "source_close", close_direct(&client, &owner)).await?;
    let reopened = timed(phases, "source_reopen", resources.open(&database)).await?;
    let reopened_client = resources.direct(reopened.clone());
    let recovered = timed(phases, "reopen_get", async {
        let item = reopened_client
            .item_get(fixture.get(&document.summary.id))
            .await?;
        let body = reopened_client.item_body_get(fixture.body_key()).await?;
        Ok::<_, Box<dyn Error>>((item, body))
    })
    .await?;
    require(
        recovered.0 == document,
        "document did not survive close/reopen",
    )?;
    same_body(&recovered.1, &edited.snapshot)?;
    document.summary.title = "Document after reopen".into();
    let request = fixture.edit(
        "reopen-edit",
        &title.state.applied_version,
        ItemMutation::SetTitle {
            item: ItemRef::Id(document.summary.id.clone()),
            title: document.summary.title.clone(),
        },
    );
    let cold = timed(
        phases,
        "reopen_first_edit",
        reopened_client.item_apply(request),
    )
    .await?;
    receipt(&cold, title.state.head)?;
    fixture.verify_state(&cold.state)?;
    require(
        reopened_client
            .item_get(fixture.get(&document.summary.id))
            .await?
            == document,
        "first edit after reopen failed",
    )?;

    let target_database = format!("sqlite:{}", directory.join("target.db").display());
    let target = timed(phases, "target_open", resources.open(&target_database)).await?;
    let (source_http, target_http) = timed(phases, "http_ready", async {
        let source_http = resources.http(reopened.clone()).await?;
        let target_http = resources.http(target.clone()).await?;
        require(
            source_http.item_state(fixture.key.clone()).await? == cold.state,
            "HTTP source differs from direct source",
        )?;
        let empty = target_http.item_state(fixture.key.clone()).await?;
        require(
            empty.head == 0
                && empty.pending == 0
                && empty.item_count == 0
                && empty.edge_count == 0
                && empty.applied_version.is_empty(),
            "catchup destination is not empty",
        )?;
        Ok::<_, Box<dyn Error>>((source_http, target_http))
    })
    .await?;

    let transfer = timed(phases, "http_raw_catchup", async {
        let organization = http::catch_up(&source_http, &target_http, &cold.state).await?;
        let body = catch_up_body(&source_http, &target_http, &edited.snapshot).await?;
        Ok::<_, Box<dyn Error>>(json!({"organization": organization, "body": body}))
    })
    .await?;

    // Full SQL projection/body checks deliberately run after catchup timing.
    let source_state = source_http.item_state(fixture.key.clone()).await?;
    let target_state = target_http.item_state(fixture.key.clone()).await?;
    require(source_state == cold.state, "source changed during catchup")?;
    fixture.verify_state(&target_state)?;
    require(
        source_state.applied_version == target_state.applied_version,
        "replicas did not causally converge",
    )?;
    // This equality is specific to an initially empty target receiving only
    // fresh, nonduplicate batches. It is never used as a replication cursor.
    require(
        target_state.head == source_state.head,
        "empty target did not retain every imported batch",
    )?;
    require(
        source_http
            .item_get(fixture.get(&document.summary.id))
            .await?
            == document
            && target_http
                .item_get(fixture.get(&document.summary.id))
                .await?
                == document,
        "replicated document fields/body differ",
    )?;
    same_body(
        &source_http.item_body_get(fixture.body_key()).await?,
        &edited.snapshot,
    )?;
    same_body(
        &target_http.item_body_get(fixture.body_key()).await?,
        &edited.snapshot,
    )?;
    let source_pages = all_children(&source_http, &fixture, size).await?;
    let target_pages = all_children(&target_http, &fixture, size).await?;
    fixture.verify_pages(&source_pages, &fixture.root, false, &document)?;
    fixture.verify_pages(&target_pages, &fixture.root, false, &document)?;
    require(
        source_pages == target_pages,
        "replicas disagree on directory projection",
    )?;
    require(
        source_pages[0].entries[0]
            .edge
            .as_ref()
            .is_some_and(|e| e.id == last_edge),
        "reordered sequence did not survive reopen and replication",
    )?;
    fixture
        .verify_extra_relations(&source_http, &document)
        .await?;
    fixture
        .verify_extra_relations(&target_http, &document)
        .await?;

    Ok((
        json!({
            "seed_batches": fixture.state.head, "children_pages": children_pages,
            "middle_page_start_offset": middle_index * PAGE_SIZE as usize,
            "source_head": source_state.head, "target_head": target_state.head,
            "item_count": target_state.item_count, "edge_count": target_state.edge_count,
            "catchup": transfer
        }),
        json!({
            "counts_exact": true, "keyset_complete_no_duplicates": true,
            "first_and_middle_match_traversal": true, "multiple_parents": true, "cycle": true,
            "title_and_body_exact": true, "file_descriptor_exact": true,
            "reopen_persisted": true, "first_edit_after_reopen": true,
            "imports_durable_applied": true, "pending_zero": true,
            "causal_convergence": true, "projection_convergence": true,
            "order_persisted_and_converged": true
        }),
    ))
}

async fn sample(size: usize) -> Result<Value> {
    let started = Instant::now();
    let directory = tempfile::tempdir()?;
    let mut resources = Resources::default();
    let mut phases = BTreeMap::new();
    let outcome = sample_workload(directory.path(), size, &mut resources, &mut phases).await;
    let cleanup = timed(&mut phases, "final_close", resources.close()).await;
    let (observed, mut assertions) = outcome?;
    cleanup?;
    assertions["close"] = resources.evidence()?;
    require(
        phases.values().all(|time| time.is_finite() && *time >= 0.0),
        "invalid phase duration",
    )?;
    drop(resources);
    directory.close()?;
    Ok(json!({
        "elapsed_ms": started.elapsed().as_secs_f64() * 1000.0,
        "phases_ms": phases, "observed": observed, "assertions": assertions
    }))
}

fn protocol(size: usize) -> Value {
    json!({
        "storage": "two fresh temporary SQLite files per sample",
        "size": size, "size_unit": "direct children of the wide directory",
        "items": size + 3, "edges": size + 5,
        "folders": size + 1, "documents": 1, "files": 1,
        "auxiliary_folders": 2, "document_parents": 3, "file_parents": 2,
        "cycle_edges": 2, "parallel_edges": 0,
        "children_per_seed_batch": CHILDREN_PER_BATCH,
        "seed_batches": size.div_ceil(CHILDREN_PER_BATCH) + 2,
        "max_mutations_per_seed_batch": CHILDREN_PER_BATCH * 2,
        "document_body_bytes": BODY_BYTES,
        "body_pattern": "ASCII 0123456789abcdef repeated; EditItemBody replaces the last byte with !",
        "measurement_contract": "item-scale-independent-bodies-v2",
        "historical_comparability": "organization/body initialization, reads and raw transfer are separate APIs; do not compare old embedded-body percentages directly",
        "body_seed_batches": 2,
        "file_descriptor_bytes": 4096, "file_bytes_materialized_or_transferred": 0,
        "file_hash": "valid BLAKE3 fixture hash; descriptor only, no CAS readiness claim",
        "children_page_limit": PAGE_SIZE, "raw_page_batch_limit": RAW_PAGE_BATCHES,
        "raw_bytes_unit": "sum of returned Loro update blob lengths; excludes HTTP/Connect framing",
        "edits_after_seed": 4, "reopens": 1, "owner_instances": 3, "max_live_owners": 2,
        "direct_clients": 2, "http_clients": 2, "http_servers": 2, "watches": 0,
        "runtime_worker_threads": 2,
        "local_transport": "typed direct Client -> Owner actor -> SQLite",
        "catchup_transport": "authenticated loopback HTTP Connect on both Page and Import",
        "catchup_direction": "stable reopened source -> empty target, source cursor starts at zero",
        "catchup_excludes": "background pairing/reconnect/retry, TLS/WAN, file contents",
        "cache_conditions": "fresh Owner at sample start; seed-warmed local queries/edits; new Owner before reopen_get and reopen_first_edit; middle-page cursor obtained by preceding full traversal; OS caches are not flushed",
        "phase_order": ["source_open", "seed", "children_first_page", "children_keyset_all",
            "children_middle_page", "reorder_edge", "children_after_reorder", "edit_title", "edit_body", "source_close", "source_reopen",
            "reopen_get", "reopen_first_edit", "target_open", "http_ready", "http_raw_catchup", "final_close"]
    })
}

pub async fn run() -> Result<()> {
    let Some(options) = Options::parse()? else {
        return Ok(());
    };
    let mut samples = Vec::with_capacity(options.samples);
    for index in 0..options.warmup + options.samples {
        let value = sample(options.size).await?;
        if index >= options.warmup {
            samples.push(value);
        }
    }
    println!(
        "{}",
        serde_json::to_string(&json!({
            "schema_version": 1, "suite": "item_scale", "samples": options.samples, "warmup": options.warmup,
            "measurement": "Instant wall-clock milliseconds. phases_ms are disjoint intervals around awaited operations, including actual SQL reads/writes and durable replies. Request construction is excluded except seed and the pagination/catchup loops. Independent content/count/convergence validation is outside measured operations; HTTP readiness state checks and seed/traversal/catchup progress/receipt guards remain inside their phases. elapsed_ms includes fixture setup, untimed validation, cleanup and directory removal, excludes report serialization. It is not the sum of phases_ms. Warmups use fresh fixtures and are validated but omitted from sample_results. No percentiles are calculated.",
            "resource_scope": "Public Owner/Client call/watch/buffer counters, cancelled lifetimes, awaited database/actor close and joined HTTP servers. No watches or background peer sessions are started. CPU/RSS, file descriptors, toolchain, revision/dirty state and executable hash belong to the external runner. Process CPU/RSS also includes fixture summary/edge maps, collected pages and untimed validation; it does not isolate product memory.",
            "workload": protocol(options.size),
            "phase_boundaries": {
                "source_open": "Owner::open on a fresh source SQLite path until success; no seed",
                "seed": "construct and durably ApplyItems roots/cycle, width batches, extra parents, then seed independent body; includes automatic body initialization, ID bookkeeping and receipts",
                "children_first_page": "one direct item_children with empty cursor, until SQL summary page is returned",
                "children_keyset_all": "first direct item_children through final has_more=false; includes cursor handling and collecting every page; starts from empty cursor again",
                "children_middle_page": "one direct item_children using the actual preceding cursor for floor(size/2/page_limit); follows full traversal; excludes cursor discovery",
                "reorder_edge": "one direct ReorderEdge moving the last child to Start until durable applied response; excludes edge discovery and validation",
                "children_after_reorder": "first SQL page after reorder until returned; validation outside timer",
                "edit_title": "one direct ApplyItems(SetTitle) until durable applied response; request prepared before timer",
                "edit_body": "one direct EditItemBody until durable applied response; 64 KiB request prepared before timer",
                "source_close": "close first direct Client then await first Owner::close",
                "source_reopen": "Owner::open on the existing source SQLite path, new Store/cache",
                "reopen_get": "first metadata item_get followed by independent item_body_get on reopened Owner; both SQL reads are timed",
                "reopen_first_edit": "first ApplyItems on reopened Owner after get; SetTitle, including CRDT restore and SQL write",
                "target_open": "Owner::open on a separate fresh target SQLite path",
                "http_ready": "bind/spawn two authenticated loopback servers, create clients, await source and target Item state RPCs",
                "http_raw_catchup": "organization Page/Import followed by independent BodyPage/BodyImport from source cursor zero; every call uses real HTTP; includes encoding/decoding and cursor/ACK validation; excludes servers/readiness and post-transfer checks",
                "final_close": "close all clients, cancel/join both HTTP servers, await all Owners closing (first Owner close is idempotent); counter validation and temp directory removal follow timer"
            },
            "sample_results": samples
        }))?
    );
    Ok(())
}
