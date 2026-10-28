use super::{Options, Result, database_url, fixture::*, millis, probe, require};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs::File, path::Path, time::Instant};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, SelectStatement},
    },
};

pub(super) async fn traversal(
    store: &Store,
    fixture: &mut Fixture,
    page_size: u32,
) -> Result<Value> {
    probe::traversal(store, fixture, page_size, false).await
}

const PROJECTION_TABLES: [&str; 9] = [
    "weft_item",
    "weft_item_edge",
    "weft_item_type",
    "weft_item_property",
    "weft_item_presence",
    "weft_item_reference",
    "weft_item_time",
    "weft_item_definition",
    "weft_item_schema_issue",
];

fn count_query(table: &str) -> SelectStatement {
    Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("n"))
        .from(Alias::new(table))
        .and_where(Expr::col(Alias::new("app_id")).eq(space().app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(space().workspace_id))
        .to_owned()
}

async fn count_rows(store: &Store, query: &SelectStatement) -> Result<u64> {
    let count: i64 = store
        .connection()
        .query_one(query)
        .await?
        .ok_or("missing projection count")?
        .try_get("", "n")?;
    require(count >= 0, "negative projection count")?;
    Ok(count as u64)
}

async fn selective_properties(store: &Store, fixture: &Fixture) -> Result<Value> {
    let mut checks = BTreeMap::new();
    for name in ["fixture_seed", "author_ordinal"] {
        let definition_query = Query::select()
            .column(Alias::new("definition"))
            .from(Alias::new("weft_item_definition"))
            .and_where(Expr::col(Alias::new("app_id")).eq(space().app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(space().workspace_id))
            .and_where(Expr::col(Alias::new("kind")).eq("property"))
            .and_where(Expr::col(Alias::new("name")).eq(name))
            .and_where(Expr::col(Alias::new("active")).eq(true))
            .limit(2)
            .to_owned();
        let definitions = store.connection().query_all(&definition_query).await?;
        require(
            definitions.len() == 1,
            "fixture unindexed property definition is missing or duplicated",
        )?;
        let definition: String = definitions[0].try_get("", "definition")?;
        let definition: ItemPropertyDefinition = serde_json::from_str(&definition)?;
        require(
            definition.name == name && !definition.value_index,
            "fixture audit expected an explicit disabled value index",
        )?;
        let mut presence = count_query("weft_item_presence");
        presence.and_where(Expr::col(Alias::new("property_name")).eq(name));
        let presence_rows = count_rows(store, &presence).await?;
        let expected_presence = if name == "fixture_seed" {
            fixture.manifest.count
        } else {
            fixture.work_count()
        };
        require(
            presence_rows == expected_presence,
            "unindexed property lost source presence rows",
        )?;
        // These fixture fields are top-level scalars. Match both the actual JSON
        // path and its lookup digest; no JSON scan or assumed per-item row count.
        let path = serde_json::to_string(&[name])?;
        let path_key = blake3::hash(path.as_bytes()).as_bytes().to_vec();
        let mut value_counts = BTreeMap::new();
        for table in ["weft_item_property", "weft_item_time"] {
            let mut query = count_query(table);
            query
                .and_where(Expr::col(Alias::new("path_key")).eq(path_key.clone()))
                .and_where(Expr::col(Alias::new("path")).eq(path.clone()));
            let rows = count_rows(store, &query).await?;
            require(
                rows == 0,
                "unindexed fixture property has value projection rows",
            )?;
            value_counts.insert(table, rows);
        }
        checks.insert(name, json!({
            "status": "passed", "policy": "value_index_false", "path": [name], "presence_rows": presence_rows,
            "value_projection_rows": value_counts,
        }));
    }
    Ok(json!(checks))
}

async fn projection_counts(store: &Store, fixture: &Fixture) -> Result<Value> {
    let mut counts = BTreeMap::new();
    for table in PROJECTION_TABLES.into_iter().chain([
        "weft_item_shard",
        "weft_item_operation",
        "weft_item_fragment_chunk",
    ]) {
        counts.insert(table, count_rows(store, &count_query(table)).await?);
    }
    let schema_items = fixture.manifest.schema_ids.len() as u64;
    require(
        counts["weft_item"] == fixture.manifest.count + schema_items + 1
            && counts["weft_item_edge"] == fixture.edge_count() + 1,
        "SQL projection counts differ",
    )?;
    require(
        counts["weft_item_type"] == fixture.type_memberships(),
        "type index membership count differs",
    )?;
    require(
        schema_items > 0 && counts["weft_item_definition"] == schema_items,
        "schema projection count differs from registered manifest",
    )?;
    let mut schema_query = count_query("weft_item_property");
    schema_query
        .and_where(Expr::col(Alias::new("owner_kind")).eq("item"))
        .and_where(
            Expr::col(Alias::new("owner_id")).is_in(fixture.manifest.schema_ids.values().cloned()),
        );
    let schema_properties = count_rows(store, &schema_query).await?;
    require(
        schema_properties <= counts["weft_item_property"],
        "invalid schema projection count",
    )?;
    let business_properties = counts["weft_item_property"] - schema_properties;
    Ok(json!({"tables": counts, "schema_items": schema_items,
        "schema_property_index_rows": schema_properties,
        "business_property_index_rows": business_properties,
        "selective_properties": selective_properties(store, fixture).await?,
        "property_row_definition": "distinct (owner,path,kind,value) scalar/null rows under effective value_index=true definitions; array members share their path; containers have no value row",
        "ordering_projection": "title_sort is stored on weft_item; exact earliest integer keys are counted in weft_item_time"}))
}

fn equal_projection_counts(expected: &Value, actual: &Value) -> Result<()> {
    for table in PROJECTION_TABLES {
        let expected = expected["tables"][table]
            .as_u64()
            .ok_or_else(|| format!("missing source projection count for {table}"))?;
        let actual = actual["tables"][table]
            .as_u64()
            .ok_or_else(|| format!("missing replica projection count for {table}"))?;
        if expected != actual {
            return Err(format!(
                "SQL projection count differs for {table}: source={expected}, replica={actual}"
            )
            .into());
        }
    }
    Ok(())
}

async fn plans(store: &Store, fixture: &mut Fixture, page_size: u32) -> Result<Value> {
    let mut plans = Vec::new();
    let mut coverage = BTreeMap::new();
    for case in probe::cases(fixture)? {
        if !matches!(&case.query.scope, ItemQueryScope::Reachable { .. })
            || case.query.relations.is_empty()
        {
            continue;
        }
        let order = match &case.query.order {
            ItemQueryOrder::Title { .. } => "title",
            ItemQueryOrder::Time { .. } => "time",
            ItemQueryOrder::Shuffle { .. } => "shuffle",
            ItemQueryOrder::ScopeDefault => continue,
        };
        if coverage.get(order) == Some(&true) {
            continue;
        }
        let first = probe::validate_first(store, fixture, &case, page_size).await?;
        let first_rows = first.entries.len();
        let (anchor, anchor_limit) = if !first.has_more && first_rows > 1 {
            // Page size is not part of cursor identity. A short first page supplies
            // a real continuation even when the configured page contains all rows.
            (probe::validate_first(store, fixture, &case, 1).await?, 1)
        } else {
            (first, page_size)
        };
        let mut positions = vec![("first", String::new())];
        if anchor.has_more {
            require(
                !anchor.through.is_empty(),
                "continuation plan has no real cursor",
            )?;
            positions.push(("continuation", anchor.through));
        }
        let continuation = coverage.entry(order).or_insert(false);
        *continuation |= anchor.has_more;
        for (position, after) in positions {
            // Store uses the production query builder, validation and cursor decoding.
            let details = store
                .item_query_explain(&space(), &case.query, &after, page_size)
                .await?;
            require(!details.is_empty(), "production query returned no plan")?;
            plans.push(json!({"query": case.name, "position": position,
                "item_query": case.query, "after": after, "limit": page_size,
                "features": [order, "subtree_and_relations"], "validated_first_rows": first_rows,
                "continuation_anchor_limit": if position == "continuation" { Some(anchor_limit) } else { None },
                "details": details}));
        }
    }
    require(
        ["title", "time", "shuffle"]
            .iter()
            .all(|feature| coverage.contains_key(feature)),
        "representative Title/Time/Shuffle/subtree+relations production plans missing",
    )?;
    Ok(
        json!({"source": "Store::item_query_explain", "shared_production_builder": true,
        "backend": "sqlite", "analyze": false, "synthetic_fixture_only": true,
        "scope": "Production SQL EXPLAIN QUERY PLAN for subtree + relation predicates under each order; plan rows are evidence for review, not an automatic bounded-access or latency assertion",
        "continuation_coverage": coverage,
        "continuation_contract": "false means available representative queries returned at most one row; no cursor is fabricated",
        "plans": plans}),
    )
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SyncProgress {
    source_epoch: String,
    input_fingerprint: String,
    through: u64,
}

fn save_progress(
    path: &Path,
    source_epoch: &str,
    input_fingerprint: &str,
    through: u64,
) -> Result<()> {
    let parent = path
        .parent()
        .ok_or("raw sync progress has no parent directory")?;
    let temporary = path.with_extension("next.json");
    let file = File::create(&temporary)?;
    serde_json::to_writer(
        &file,
        &SyncProgress {
            source_epoch: source_epoch.into(),
            input_fingerprint: input_fingerprint.into(),
            through,
        },
    )?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(temporary, path)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

async fn catch_up(
    source: &Store,
    target: &Store,
    state: &ItemSpaceState,
    mut through: u64,
    progress: &Path,
    input_fingerprint: &str,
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
        save_progress(progress, &state.epoch, input_fingerprint, through)?;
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
        "source_epoch": state.epoch, "input_fingerprint": input_fingerprint,
        "raw_fragment_bytes": bytes, "duration_ms": millis(started),
        "progress_durability": "durable target receipts, file fsync, atomic replacement, parent directory fsync",
        "transport": "production Store manifest/chunk APIs, same process; no HTTP/automatic peer sync claim"}),
    )
}

async fn synchronize(
    source: &Store,
    fixture: &mut Fixture,
    root: &Path,
    page_size: u32,
    all_cases: bool,
) -> Result<Value> {
    require(root.is_absolute(), "sync-target must be absolute")?;
    let before = fixture.state(source).await?;
    let input_fingerprint = fixture.manifest.input_fingerprint.clone();
    require(
        !input_fingerprint.is_empty(),
        "fixture input fingerprint is empty",
    )?;
    let marker = root.join("raw-sync.json");
    let through = if root.exists() {
        let saved: SyncProgress = serde_json::from_reader(File::open(&marker)?)?;
        require(
            saved.source_epoch == before.epoch && saved.input_fingerprint == input_fingerprint,
            "sync target belongs to another source epoch or fixture input",
        )?;
        saved.through
    } else {
        std::fs::create_dir(root)?;
        let parent = root.parent().ok_or("sync target has no parent directory")?;
        File::open(parent)?.sync_all()?;
        save_progress(&marker, &before.epoch, &input_fingerprint, 0)?;
        0
    };
    require(
        through <= before.head,
        "raw sync cursor exceeds source head",
    )?;
    let target = if through == 0 {
        Store::open(&database_url(root)).await?
    } else {
        Store::open_existing(&database_url(root)).await?
    };
    let mut checks = BTreeMap::new();
    let outcome: Result<()> = async {
        checks.insert(
            "full",
            catch_up(
                source,
                &target,
                &before,
                through,
                &marker,
                &input_fingerprint,
            )
            .await?,
        );
        checks.insert(
            "full_indexed_edits",
            probe::verify_indexed_edits(&target, fixture).await?,
        );
        checks.insert(
            "full_projection_audit",
            probe::traversal(&target, fixture, page_size, all_cases).await?,
        );
        let full_counts = projection_counts(&target, fixture).await?;
        let source_counts = projection_counts(source, fixture).await?;
        checks.insert("full_projection_counts", full_counts);
        checks.insert("source_before_projection_counts", source_counts);
        equal_projection_counts(
            &checks["source_before_projection_counts"],
            &checks["full_projection_counts"],
        )?;
        checks.insert("full_index_counts_equal", json!(true));
        checks.insert(
            "source_edit",
            probe::local_edit(source, fixture, true).await?,
        );
        let after = fixture.state(source).await?;
        require(
            after.epoch == before.epoch && after.head >= before.head,
            "source raw history reset before incremental transfer",
        )?;
        checks.insert(
            "incremental",
            catch_up(
                source,
                &target,
                &after,
                before.head,
                &marker,
                &input_fingerprint,
            )
            .await?,
        );
        let id = fixture.id(WORK_START)?;
        let source_item = source.item_get(&space(), &id).await?;
        require(
            source_item.is_some() && source_item == target.item_get(&space(), &id).await?,
            "incremental nested update differs",
        )?;
        checks.insert("nested_converged", json!(true));
        checks.insert(
            "incremental_indexed_edits",
            probe::verify_indexed_edits(&target, fixture).await?,
        );
        checks.insert(
            "incremental_projection_audit",
            traversal(&target, fixture, page_size).await?,
        );
        checks.insert(
            "incremental_projection_counts",
            projection_counts(&target, fixture).await?,
        );
        checks.insert(
            "source_after_projection_counts",
            projection_counts(source, fixture).await?,
        );
        equal_projection_counts(
            &checks["source_after_projection_counts"],
            &checks["incremental_projection_counts"],
        )?;
        checks.insert("incremental_index_counts_equal", json!(true));
        Ok(())
    }
    .await;
    let close = target.close().await;
    let passed = outcome.is_ok() && close.is_ok();
    let result = json!({"status": if passed { "passed" } else { "failed" }, "result": checks,
        "error": outcome.err().map(|e| e.to_string()), "target_closed": close.is_ok(),
        "close_error": close.err().map(|e| e.to_string())});
    if !passed {
        return Err(format!("raw synchronization failed: {result}").into());
    }
    let reopened = match Store::open_existing(&database_url(root)).await {
        Ok(target) => {
            let mut checks = BTreeMap::new();
            let recovered: Result<()> = async {
                checks.insert("reads", probe::reopen(&target, fixture, page_size).await?);
                let counts = projection_counts(&target, fixture).await?;
                equal_projection_counts(
                    &result["result"]["incremental_projection_counts"],
                    &counts,
                )?;
                checks.insert("projection_counts", counts);
                checks.insert("index_counts_equal", json!(true));
                Ok(())
            }
            .await;
            let close = target.close().await;
            json!({"status": if recovered.is_ok() && close.is_ok() { "passed" } else { "failed" },
                "result": checks, "error": recovered.err().map(|e| e.to_string()),
                "closed": close.is_ok(), "close_error": close.err().map(|e| e.to_string())})
        }
        Err(error) => json!({"status": "failed", "open_error": error.to_string(),
            "closed": null, "close_error": null}),
    };
    let passed = reopened["status"] == "passed";
    let report = json!({"transfer": result, "replica_reopen": reopened,
        "reopen_scope": "target Store closed and opened again in this process; operating-system caches retained"});
    if !passed {
        return Err(format!("replica reopen failed: {report}").into());
    }
    Ok(report)
}

pub(super) async fn run(store: &Store, fixture: &mut Fixture, options: &Options) -> Result<Value> {
    // Settle an interrupted original edit before any complete-witness check or
    // source snapshot. Read-only reopen deliberately never performs this replay.
    let pending_edit_recovery = super::edit::recover_pending_edits(store, fixture).await?;
    // Rebuild must carry an actual indexed edit even when audit follows seed
    // directly. The fixed command is idempotent after a prior probe invocation.
    let preparation_edit = if options.rebuild {
        Some(probe::local_edit(store, fixture, false).await?)
    } else {
        None
    };
    let before = fixture.state(store).await?;
    let indexed_before = probe::verify_indexed_edits(store, fixture).await?;
    let traversal_before =
        probe::traversal(store, fixture, options.page_size, options.full_traversal).await?;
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
        let indexed_after = probe::verify_indexed_edits(store, fixture).await?;
        require(
            indexed_before == indexed_after,
            "raw rebuild changed indexed edit query results",
        )?;
        let checked =
            probe::traversal(store, fixture, options.page_size, options.full_traversal).await?;
        let after_counts = projection_counts(store, fixture).await?;
        require(counts == after_counts, "raw rebuild changed index counts")?;
        json!({"status": "passed", "duration_ms": duration, "complete_query_audit": checked,
            "projection_counts": after_counts, "index_counts_equal": true,
            "preparation_edit": preparation_edit, "indexed_edits_before": indexed_before,
            "indexed_edits_after": indexed_after})
    } else {
        json!({"status": "not_run"})
    };
    let sync = match &options.sync_target {
        Some(root) => {
            synchronize(
                store,
                fixture,
                root,
                options.page_size,
                options.full_traversal,
            )
            .await?
        }
        None => json!({"status": "not_run"}),
    };
    Ok(
        json!({"traversals": traversal_before, "projection_counts": counts,
        "pending_edit_recovery": pending_edit_recovery,
        "indexed_edits": indexed_before,
        "query_plans": query_plans, "raw_rebuild": rebuild, "raw_sync": sync,
        "expected": fixture.expected(), "state": fixture.state(store).await?,
        "coverage": {"sqlite": true, "postgres": false, "nas": false, "http_sync": false,
            "full_library_identity_audit": true, "bounded_identity_memory": false,
            "query_identity_and_order_oracle": true,
            "traversal_cases": if options.full_traversal { "all" } else { "representative" },
            "incremental_traversal_cases": "representative"}}),
    )
}
