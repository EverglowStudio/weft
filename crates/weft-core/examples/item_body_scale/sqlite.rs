use super::{
    Report, Result, backend, protocol, require,
    resources::{Resources, close_direct},
    workload::{self, Fixture, Prepared},
};
use serde_json::{Value, json};
use std::{fs, path::Path};

pub async fn prepare(
    directory: &Path,
    case: protocol::Case,
    report: &mut Report,
    resources: &mut Resources,
) -> Result<Value> {
    if directory.exists() {
        require(
            directory.is_dir() && fs::read_dir(directory)?.next().is_none(),
            "prepare directory must be empty",
        )?;
    } else {
        fs::create_dir_all(directory)?;
    }
    let owner = report
        .time(
            "prepare_source_open",
            resources.open(&workload::sqlite_url(directory, "source.db")),
        )
        .await?;
    let client = resources.direct(owner.clone());
    let mut fixture = report
        .time(
            "prepare_organization",
            workload::seed_organization(&client, case),
        )
        .await?;
    report
        .time(
            "prepare_bodies_history",
            workload::seed_bodies(&client, &fixture),
        )
        .await?;
    let directory_state = report
        .time(
            "prepare_directory_verify",
            workload::directory(&client, &fixture, 0),
        )
        .await?;
    fixture.initial_directory_digest = directory_state["blake3"]
        .as_str()
        .ok_or("missing directory digest")?
        .into();
    let footprint = report
        .time(
            "prepare_logical_footprint",
            backend::footprint(&owner, &fixture.space, &fixture.body_ids[0]),
        )
        .await?;
    report
        .time("prepare_source_close", close_direct(&client, &owner))
        .await?;
    let manifest = report
        .time("prepare_closed_fingerprint", async {
            if let Ok(metadata) = fs::metadata(directory.join("source.db-wal")) {
                require(
                    metadata.len() == 0,
                    "closed source has a nonempty WAL; cannot publish a main-file fixture",
                )?;
            }
            let manifest = Prepared {
                protocol: protocol::ID.into(),
                adapter: backend::ADAPTER_ID.into(),
                fixture,
                source_db_bytes: fs::metadata(directory.join("source.db"))?.len(),
                source_db_blake3: workload::hash_file(&directory.join("source.db"))?,
            };
            let file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(directory.join("manifest.json"))?;
            serde_json::to_writer_pretty(file, &manifest)?;
            Ok(manifest)
        })
        .await?;
    Ok(
        json!({"status": "passed", "mode": "prepare", "case": case, "manifest": manifest,
        "logical_footprint": footprint, "closed_files": workload::files(directory)?,
        "measurement_scope": "preparation only, excluded from SQLite run CPU/RSS; copy source.db and manifest.json to a fresh directory"}),
    )
}

async fn one_edit(
    report: &mut Report,
    client: &backend::Client,
    fixture: &Fixture,
    edits: &mut [usize],
    body: usize,
    phase: &str,
) -> Result<()> {
    let request = workload::request(fixture, body, edits[body] + 1, phase, 0)?;
    report.time(phase, backend::edit(client, request)).await?;
    edits[body] += 1;
    Ok(())
}

async fn checkpoint(
    report: &mut Report,
    owner: &backend::Owner,
    client: &backend::Client,
    fixture: &Fixture,
    edits: &mut [usize],
) -> Result<Value> {
    let mut before = backend::journal(owner, &fixture.space, &fixture.body_ids[0]).await?;
    let initial = before.clone();
    let mut snapshots = 0;
    let mut advances = 0;
    let mut observations = Vec::with_capacity(protocol::CHECKPOINT_EDITS);
    for ordinal in 0..protocol::CHECKPOINT_EDITS {
        let request = workload::request(fixture, 0, edits[0] + 1, "checkpoint", ordinal)?;
        report
            .time(
                format!("checkpoint_write_{ordinal:02}"),
                backend::edit(client, request),
            )
            .await?;
        edits[0] += 1;
        // Exact SQL BLOB lengths, outside the individual write timer.
        let after = backend::journal(owner, &fixture.space, &fixture.body_ids[0]).await?;
        require(
            after.head == before.head + 1 && after.raw_blob_bytes > before.raw_blob_bytes,
            "checkpoint write did not append one batch",
        )?;
        if after.head - before.checkpoint_head >= 32 {
            require(
                after.checkpoint_head == after.head && after.checkpoint_blob_bytes > 0,
                "32-batch checkpoint boundary was not persisted",
            )?;
            advances += 1;
            snapshots += after.checkpoint_blob_bytes;
        } else {
            require(
                after.checkpoint_head == before.checkpoint_head
                    && after.checkpoint_blob_bytes == before.checkpoint_blob_bytes,
                "checkpoint changed before the 32-batch boundary",
            )?;
        }
        observations.push(json!({"ordinal": ordinal, "after": after}));
        before = after;
    }
    require(advances > 0, "checkpoint phase missed the boundary")?;
    Ok(
        json!({"before": initial, "after": before, "observations": observations,
        "checkpoint_advances": advances, "persisted_checkpoint_payload_bytes_at_advances": snapshots,
        "scope": "33 timed writes; inter-write SQL inspection excluded from each write but included in process resource usage"}),
    )
}

pub async fn measure(
    directory: &Path,
    report: &mut Report,
    resources: &mut Resources,
) -> Result<Value> {
    let prepared = report
        .time("fixture_load", async { workload::read_prepared(directory) })
        .await?;
    let fixture = &prepared.fixture;
    let case = fixture.case()?;
    let mut edits = vec![case.history; case.bodies];
    let url = workload::sqlite_url(directory, "source.db");
    let owner = report.time("source_open", resources.open(&url)).await?;
    let client = resources.direct(owner.clone());
    let sql_item = report
        .time(
            "sql_get",
            backend::sql_get(&client, &fixture.space, &fixture.body_ids[0]),
        )
        .await?;
    backend::verify_summary(&sql_item.summary, "node-00000", true)?;
    require(sql_item.properties.is_empty(), "unexpected item properties")?;
    let first = report
        .time(
            "sql_children_first",
            backend::children(&client, &fixture.space, &fixture.root, String::new()),
        )
        .await?;
    require(
        first.entries.len() == protocol::DIRECTORY_PAGE as usize,
        "wrong first SQL page size",
    )?;
    drop(first);
    one_edit(report, &client, fixture, &mut edits, 0, "cold_first_edit").await?;
    one_edit(
        report,
        &client,
        fixture,
        &mut edits,
        1,
        "second_active_first_edit",
    )
    .await?;
    report
        .time(
            "cold_active_verify",
            workload::verify_active(&client, fixture, &edits),
        )
        .await?;
    let initial_directory = report
        .time("sql_children_all", workload::directory(&client, fixture, 0))
        .await?;
    require(
        initial_directory["blake3"] == fixture.initial_directory_digest,
        "prepared directory digest changed",
    )?;
    report
        .time("hot_edits", async {
            for ordinal in 0..protocol::HOT_EDITS {
                for (body, edit) in edits[..protocol::ACTIVE].iter_mut().enumerate() {
                    backend::edit(
                        &client,
                        workload::request(fixture, body, *edit + 1, "hot", ordinal)?,
                    )
                    .await?;
                    *edit += 1;
                }
            }
            Ok(())
        })
        .await?;
    one_edit(report, &client, fixture, &mut edits, 0, "hot_revisit").await?;
    report
        .time("visit_9_bodies", async {
            for (body, edit) in edits[..protocol::REVISIT].iter_mut().enumerate() {
                backend::edit(
                    &client,
                    workload::request(fixture, body, *edit + 1, "visit", 0)?,
                )
                .await?;
                *edit += 1;
            }
            Ok(())
        })
        .await?;
    one_edit(
        report,
        &client,
        fixture,
        &mut edits,
        0,
        "after_visiting_9_bodies",
    )
    .await?;
    let second_client = resources.direct(owner.clone());
    let (left, right) = report
        .time("concurrent_hot_edits", async {
            let (left, right) = tokio::join!(
                workload::series(
                    &client,
                    fixture,
                    0,
                    edits[0],
                    protocol::CONCURRENT_EDITS,
                    "concurrent"
                ),
                workload::series(
                    &second_client,
                    fixture,
                    1,
                    edits[1],
                    protocol::CONCURRENT_EDITS,
                    "concurrent"
                ),
            );
            Ok((left?, right?))
        })
        .await?;
    edits[0] = left;
    edits[1] = right;
    let checkpoints = checkpoint(report, &owner, &client, fixture, &mut edits).await?;
    report
        .time(
            "sql_reorder",
            backend::reorder_first(
                &client,
                &fixture.space,
                &fixture.last_edge,
                "reorder-last-first",
            ),
        )
        .await?;
    let reordered = report
        .time(
            "sql_children_after_reorder",
            backend::children(&client, &fixture.space, &fixture.root, String::new()),
        )
        .await?;
    require(
        reordered
            .entries
            .first()
            .and_then(|e| e.edge.as_ref())
            .is_some_and(|e| e.id == fixture.last_edge),
        "SQL first page did not reflect reorder",
    )?;
    drop(reordered);
    report
        .time("source_close", async {
            require(
                second_client.close().await,
                "second direct client close failed",
            )?;
            close_direct(&client, &owner).await
        })
        .await?;
    let reopened = report.time("source_reopen", resources.open(&url)).await?;
    let direct = resources.direct(reopened.clone());
    let reopened_item = report
        .time(
            "reopen_sql_get",
            backend::sql_get(&direct, &fixture.space, &fixture.body_ids[0]),
        )
        .await?;
    require(
        reopened_item.summary == sql_item.summary
            && reopened_item.properties == sql_item.properties,
        "item metadata did not persist",
    )?;
    one_edit(report, &direct, fixture, &mut edits, 0, "reopen_first_edit").await?;
    report
        .time(
            "reopen_active_verify",
            workload::verify_active(&direct, fixture, &edits),
        )
        .await?;

    let target_url = workload::sqlite_url(directory, "target.db");
    let target = report
        .time("target_open", resources.open(&target_url))
        .await?;
    let (source_http, target_http) = report
        .time("http_ready", async {
            let source_http = resources.http(reopened.clone()).await?;
            let target_http = resources.http(target.clone()).await?;
            backend::verify_counts(&source_http, &fixture.space, case.nodes).await?;
            backend::verify_empty(&target_http, &fixture.space).await?;
            Ok((source_http, target_http))
        })
        .await?;
    let before_sync = report
        .time(
            "initial_logical_footprint",
            backend::footprint(&reopened, &fixture.space, &fixture.body_ids[0]),
        )
        .await?;
    let mut cursor = backend::Cursor::default();
    let initial_org = report
        .time(
            "initial_organization_sync",
            backend::sync_organization(&source_http, &target_http, &fixture.space, &mut cursor),
        )
        .await?;
    let initial_body = report
        .time(
            "initial_active_body_ready",
            backend::sync_active(
                &source_http,
                &target_http,
                &fixture.space,
                &mut cursor,
                fixture.active(),
            ),
        )
        .await?;
    let old_directory = report
        .time("initial_convergence_verify", async {
            backend::verify_versions(&source_http, &target_http, &fixture.space, fixture.active())
                .await?;
            workload::verify_active(&target_http, fixture, &edits).await?;
            let left = workload::directory(&source_http, fixture, 1).await?;
            let right = workload::directory(&target_http, fixture, 1).await?;
            require(left == right, "initial directory did not converge")?;
            Ok(right)
        })
        .await?;
    let before_offline = edits.clone();
    report
        .time("offline_edits", async {
            for (body, edit) in edits[..protocol::ACTIVE].iter_mut().enumerate() {
                *edit = workload::series(
                    &direct,
                    fixture,
                    body,
                    *edit,
                    protocol::OFFLINE_EDITS,
                    "offline",
                )
                .await?;
            }
            backend::reorder_first(
                &direct,
                &fixture.space,
                &fixture.penultimate_edge,
                "offline-reorder",
            )
            .await?;
            Ok(())
        })
        .await?;
    report
        .time("offline_target_unchanged", async {
            workload::verify_active(&target_http, fixture, &before_offline).await?;
            require(
                workload::directory(&target_http, fixture, 1).await? == old_directory,
                "target changed while synchronization was disabled",
            )
        })
        .await?;
    let catchup_org = report
        .time(
            "offline_organization_catchup",
            backend::sync_organization(&source_http, &target_http, &fixture.space, &mut cursor),
        )
        .await?;
    let catchup_body = report
        .time(
            "offline_active_body_ready",
            backend::sync_active(
                &source_http,
                &target_http,
                &fixture.space,
                &mut cursor,
                fixture.active(),
            ),
        )
        .await?;
    let final_directory = report
        .time("final_convergence_verify", async {
            backend::verify_versions(&source_http, &target_http, &fixture.space, fixture.active())
                .await?;
            workload::verify_active(&source_http, fixture, &edits).await?;
            workload::verify_active(&target_http, fixture, &edits).await?;
            let left = workload::directory(&source_http, fixture, 2).await?;
            let right = workload::directory(&target_http, fixture, 2).await?;
            require(left == right, "final directory did not converge")?;
            Ok(left)
        })
        .await?;
    let final_storage = report.time("final_logical_footprint", async {
        Ok(json!({"source": backend::footprint(&reopened, &fixture.space, &fixture.body_ids[0]).await?,
            "target": backend::footprint(&target, &fixture.space, &fixture.body_ids[0]).await?,
            "live_files": workload::files(directory)?}))
    }).await?;
    report
        .time("sync_resources_close", resources.close())
        .await?;
    let sync_close = resources.evidence()?;
    let closed_files = workload::files(directory)?;
    report
        .time("final_reopen_verify", async {
            for url in [&url, &target_url] {
                let owner = resources.open(url).await?;
                let client = resources.direct(owner.clone());
                workload::verify_active(&client, fixture, &edits).await?;
                require(
                    workload::directory(&client, fixture, 2).await? == final_directory,
                    "directory did not persist after full close",
                )?;
                close_direct(&client, &owner).await?;
            }
            Ok(())
        })
        .await?;
    Ok(json!({"status": "passed", "mode": "run", "case": case,
        "prepared_source_blake3": prepared.source_db_blake3, "prepared_source_db_bytes": prepared.source_db_bytes,
        "sql_get_returned_body_bytes": sql_item.returned_body_bytes,
        "reopen_sql_get_returned_body_bytes": reopened_item.returned_body_bytes,
        "checkpoint": checkpoints, "before_initial_sync": before_sync,
        "initial_organization": initial_org, "initial_active_bodies": initial_body,
        "offline_organization": catchup_org, "offline_active_bodies": catchup_body,
        "final_storage": final_storage, "files_after_sync_close": closed_files,
        "final_directory": final_directory, "final_body_edit_counts": &edits[..protocol::ACTIVE],
        "sync_resource_close": sync_close,
        "assertions": {"directory_and_two_active_bodies_converged": true, "persisted_after_full_close": true,
            "offline_destination_unchanged": true, "checkpoint_crossed_32_batch_boundary": true,
            "non_active_bodies_not_loaded_for_final_validation": true},
        "resource_scope": "fresh SQLite run process; prepare excluded; whole-process peak still includes later cache visits, sync and verification"}))
}
