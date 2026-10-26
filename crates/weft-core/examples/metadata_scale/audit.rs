use super::{Options, Result, database_url, fixture::*, millis, probe, require};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs::File, path::Path, time::Instant};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

fn xor(accumulator: &mut [u8; 32], id: &str) {
    for (byte, next) in accumulator
        .iter_mut()
        .zip(blake3::hash(id.as_bytes()).as_bytes())
    {
        *byte ^= next;
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(super) async fn traversal(
    store: &Store,
    fixture: &mut Fixture,
    page_size: u32,
) -> Result<Value> {
    let mut results = Vec::new();
    for case in probe::cases(fixture)? {
        let started = Instant::now();
        let mut after = String::new();
        let mut previous: Option<(String, String)> = None;
        let mut digest = [0; 32];
        let mut rows = 0u64;
        let mut pages = 0;
        loop {
            let page = store
                .item_query(&space(), &case.query, &after, page_size)
                .await?;
            case.validate(&page, page_size, fixture.manifest.count)?;
            for entry in &page.entries {
                let order = match &case.query.scope {
                    ItemQueryScope::Children { .. } => {
                        let edge = entry.edge.as_ref().ok_or("missing ordered edge")?;
                        (edge.position.clone(), edge.id.clone())
                    }
                    ItemQueryScope::Parents { .. } => (
                        String::new(),
                        entry
                            .edge
                            .as_ref()
                            .ok_or("missing reverse edge")?
                            .id
                            .clone(),
                    ),
                    _ => (String::new(), entry.item.id.clone()),
                };
                require(
                    previous.as_ref().is_none_or(|previous| *previous < order),
                    "keyset repeated or reordered an entry",
                )?;
                previous = Some(order);
                xor(&mut digest, &entry.item.id);
                rows += 1;
            }
            pages += 1;
            if !page.has_more {
                break;
            }
            require(page.through != after, "keyset cursor did not advance")?;
            after = page.through;
        }
        // The oracle scans the fixed-width disk map, never a million-entry RAM index.
        let mut expected_rows = 0;
        let mut expected_digest = [0; 32];
        for index in 0..fixture.manifest.count {
            if case.matches(index) {
                xor(&mut expected_digest, &fixture.id(index)?);
                expected_rows += 1;
            }
        }
        require(
            rows == expected_rows && digest == expected_digest,
            "keyset count/identity fingerprint differs from deterministic fixture",
        )?;
        results.push(json!({"query": case.name, "rows": rows, "pages": pages,
            "identity_xor_blake3": hex(&digest), "complete_strict_order": true,
            "duration_ms": millis(started), "timing_scope": "query traversal, validation and independent disk-map oracle"}));
    }
    Ok(json!(results))
}

async fn projection_counts(store: &Store, fixture: &Fixture) -> Result<Value> {
    let mut counts = BTreeMap::new();
    for table in [
        "weft_item",
        "weft_item_edge",
        "weft_item_type",
        "weft_item_property",
        "weft_item_shard",
        "weft_item_operation",
        "weft_item_fragment_chunk",
    ] {
        let query = Query::select()
            .expr_as(Expr::val(1).count(), Alias::new("n"))
            .from(Alias::new(table))
            .and_where(Expr::col(Alias::new("app_id")).eq(space().app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(space().workspace_id))
            .to_owned();
        let count: i64 = store
            .connection()
            .query_one(&query)
            .await?
            .ok_or("missing projection count")?
            .try_get("", "n")?;
        require(count >= 0, "negative projection count")?;
        counts.insert(table, count as u64);
    }
    require(
        counts["weft_item"] == fixture.manifest.count + fixture.manifest.schema_ids.len() as u64
            && counts["weft_item_edge"] == fixture.edge_count(),
        "SQL projection counts differ",
    )?;
    let expected_types = fixture.manifest.count
        + fixture.manifest.schema_ids.len() as u64
        + 2 * (FOLDERS + 1)
        + AUTHORS
        + TAGS
        + fixture.work_count() * 5;
    require(
        counts["weft_item_type"] == expected_types,
        "type index membership count differs",
    )?;
    let seed_properties =
        WORK_START * 2 + fixture.work_count() * 22 + fixture.work_count().div_ceil(100);
    let schema_query = Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("n"))
        .from(Alias::new("weft_item_property"))
        .and_where(Expr::col(Alias::new("app_id")).eq(space().app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(space().workspace_id))
        .and_where(Expr::col(Alias::new("owner_kind")).eq("item"))
        .and_where(
            Expr::col(Alias::new("owner_id")).is_in(fixture.manifest.schema_ids.values().cloned()),
        )
        .to_owned();
    let schema_properties: i64 = store
        .connection()
        .query_one(&schema_query)
        .await?
        .ok_or("missing schema property count")?
        .try_get("", "n")?;
    require(
        schema_properties >= 0 && schema_properties as u64 <= counts["weft_item_property"],
        "invalid schema projection count",
    )?;
    let business_properties = counts["weft_item_property"] - schema_properties as u64;
    require(
        (seed_properties..=seed_properties + 2).contains(&business_properties),
        "property projection count differs from seed and two bounded list edits",
    )?;
    Ok(
        json!({"tables": counts, "schema_property_index_rows": schema_properties, "business_property_index_rows": business_properties, "seed_business_property_index_rows": seed_properties,
        "property_row_definition": "distinct (owner,path,kind,value), including container markers and array scalar members; not top-level property count"}),
    )
}

async fn plans(store: &Store, fixture: &mut Fixture, page_size: u32) -> Result<Value> {
    let mut plans = Vec::new();
    for case in probe::cases(fixture)? {
        if !matches!(case.name, "unique_property" | "tag_reverse") {
            continue;
        }
        let first = store
            .item_query(&space(), &case.query, "", page_size)
            .await?;
        case.validate(&first, page_size, fixture.manifest.count)?;
        let mut positions = vec![("first", String::new())];
        if first.has_more {
            positions.push(("continuation", first.through));
        }
        for (position, after) in positions {
            // Store uses the production query builder, validation and cursor decoding.
            let details = store
                .item_query_explain(&space(), &case.query, &after, page_size)
                .await?;
            require(!details.is_empty(), "production query returned no plan")?;
            plans.push(json!({"query": case.name, "position": position,
                "item_query": case.query, "after": after, "limit": page_size,
                "details": details}));
        }
    }
    require(plans.len() >= 2, "representative production plans missing")?;
    Ok(
        json!({"source": "Store::item_query_explain", "shared_production_builder": true,
        "backend": "sqlite", "analyze": false, "synthetic_fixture_only": true,
        "scope": "Production SQL EXPLAIN QUERY PLAN; plan rows are evidence for review, not an automatic bounded-access or latency assertion",
        "plans": plans}),
    )
}

async fn catch_up(
    source: &Store,
    target: &Store,
    state: &ItemSpaceState,
    mut through: u64,
    progress: &Path,
) -> Result<Value> {
    let initial = through;
    let mut bytes = 0u64;
    let mut pages = 0;
    let started = Instant::now();
    while through < state.head {
        let page = source
            .item_page(&space(), Some(&state.epoch), through, 4)
            .await?;
        require(
            page.state == *state && !page.entries.is_empty(),
            "source raw history changed during transfer",
        )?;
        let mut expected = through;
        for batch in page.entries {
            expected += 1;
            require(batch.sequence == expected, "raw source sequence gap")?;
            let manifest = batch.manifest;
            let accepted = target.item_receive_manifest(&space(), &manifest).await?;
            require(
                accepted.receipts.len() == 1 && accepted.receipts[0].batch_id == batch.batch_id,
                "manifest receipt mismatch",
            )?;
            let mut receipt = accepted.receipts[0].clone();
            for part in &manifest.parts {
                for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
                    let chunk = source
                        .item_fragment(&space(), &batch.batch_id, &part.doc_id, offset)
                        .await?
                        .ok_or("raw source fragment missing")?;
                    require(
                        chunk.offset == offset
                            && chunk.hash == part.hash
                            && chunk.total_bytes == part.bytes,
                        "raw fragment identity differs",
                    )?;
                    bytes += chunk.bytes.len() as u64;
                    let ack = target.item_receive_fragment(&space(), &chunk).await?;
                    require(
                        ack.durable
                            && ack.batch_id == batch.batch_id
                            && ack.doc_id == part.doc_id
                            && ack.offset == offset,
                        "fragment was not durably acknowledged",
                    )?;
                    receipt = ack.operation.ok_or("raw operation receipt missing")?;
                }
            }
            require(
                receipt.applied && receipt.durable,
                "raw update remained pending",
            )?;
        }
        require(
            page.through == expected && expected > through,
            "raw cursor skipped a batch",
        )?;
        through = page.through;
        pages += 1;
        let file = File::create(progress.with_extension("next.json"))?;
        serde_json::to_writer(
            &file,
            &json!({"source_epoch": state.epoch, "through": through}),
        )?;
        file.sync_all()?;
        std::fs::rename(progress.with_extension("next.json"), progress)?;
    }
    let actual = target.item_state(&space()).await?;
    require(
        actual.applied_version == state.applied_version
            && actual.item_count == state.item_count
            && actual.edge_count == state.edge_count
            && actual.pending == 0,
        "raw replicas did not converge",
    )?;
    Ok(
        json!({"from": initial, "through": through, "batches": through - initial, "pages": pages,
        "raw_fragment_bytes": bytes, "duration_ms": millis(started),
        "transport": "production Store manifest/chunk APIs, same process; no HTTP/automatic peer sync claim"}),
    )
}

async fn synchronize(
    source: &Store,
    fixture: &mut Fixture,
    root: &Path,
    page_size: u32,
) -> Result<Value> {
    require(root.is_absolute(), "sync-target must be absolute")?;
    let before = fixture.state(source).await?;
    let marker = root.join("raw-sync.json");
    let through = if root.exists() {
        let saved: Value = serde_json::from_reader(File::open(&marker)?)?;
        require(
            saved.get("source_epoch").and_then(Value::as_str) == Some(&before.epoch),
            "sync target belongs to another source",
        )?;
        saved
            .get("through")
            .and_then(Value::as_u64)
            .ok_or("invalid raw sync progress")?
    } else {
        std::fs::create_dir(root)?;
        let file = File::create(&marker)?;
        serde_json::to_writer(&file, &json!({"source_epoch": before.epoch, "through": 0}))?;
        file.sync_all()?;
        0
    };
    require(
        through <= before.head,
        "raw sync cursor exceeds source head",
    )?;
    let target = Store::open(&database_url(root)).await?;
    let outcome: Result<Value> = async {
        let full = catch_up(source, &target, &before, through, &marker).await?;
        let full_check = traversal(&target, fixture, page_size).await?;
        let edit = probe::local_edit(source, fixture, true).await?;
        let after = fixture.state(source).await?;
        let incremental = catch_up(source, &target, &after, before.head, &marker).await?;
        let id = fixture.id(WORK_START)?;
        require(source.item_get(&space(), &id).await? == target.item_get(&space(), &id).await?, "incremental nested update differs")?;
        Ok(json!({"full": full, "full_projection_audit": full_check, "source_edit": edit, "incremental": incremental, "nested_converged": true}))
    }.await;
    let close = target.close().await;
    let passed = outcome.is_ok() && close.is_ok();
    let result = json!({"status": if passed { "passed" } else { "failed" }, "result": outcome.as_ref().ok(), "error": outcome.err().map(|e| e.to_string()), "target_closed": close.is_ok(), "close_error": close.err().map(|e| e.to_string())});
    if !passed {
        return Err(format!("raw synchronization failed: {result}").into());
    }
    let target = Store::open_existing(&database_url(root)).await?;
    let recovered = probe::reopen(&target, fixture, page_size).await;
    let close = target.close().await;
    let passed = recovered.is_ok() && close.is_ok();
    let reopened = json!({"result": recovered.as_ref().ok(),
        "error": recovered.err().map(|e| e.to_string()),
        "closed": close.is_ok(), "close_error": close.err().map(|e| e.to_string())});
    if !passed {
        return Err(format!("replica reopen failed: {reopened}").into());
    }
    Ok(json!({"transfer": result, "replica_reopen": reopened}))
}

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    let before = fixture.state(store).await?;
    let traversal_before = traversal(store, fixture, options.page_size).await?;
    let counts = projection_counts(store, fixture).await?;
    let query_plans = plans(store, fixture, options.page_size).await?;
    let rebuild = if options.rebuild {
        let started = Instant::now();
        let rebuilt = store.item_rebuild(&space()).await?;
        let duration = millis(started);
        require(
            rebuilt.item_count == before.item_count
                && rebuilt.edge_count == before.edge_count
                && rebuilt.applied_version == before.applied_version
                && rebuilt.pending == 0,
            "raw rebuild changed logical state",
        )?;
        let checked = traversal(store, fixture, options.page_size).await?;
        let after_counts = projection_counts(store, fixture).await?;
        require(counts == after_counts, "raw rebuild changed index counts")?;
        json!({"status": "passed", "duration_ms": duration, "complete_query_audit": checked, "index_counts_equal": true})
    } else {
        json!({"status": "not_run"})
    };
    let sync = match &options.sync_target {
        Some(root) => synchronize(store, fixture, root, options.page_size).await?,
        None => json!({"status": "not_run"}),
    };
    Ok(
        json!({"traversals": traversal_before, "projection_counts": counts,
        "query_plans": query_plans, "raw_rebuild": rebuild, "raw_sync": sync,
        "expected": fixture.expected(), "state": fixture.state(store).await?,
        "coverage": {"sqlite": true, "postgres": false, "nas": false, "http_sync": false,
            "full_library_identity_audit": true, "bounded_identity_memory": true}}),
    )
}
