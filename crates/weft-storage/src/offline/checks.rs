use super::{col, *};
use sea_orm::sea_query::IntoCondition;

const SPACE: &str = "weft_item_space";
const ITEM: &str = "weft_item";
const EDGE: &str = "weft_item_edge";
const SHARD: &str = "weft_item_shard";
const SHARD_CHECKPOINT: &str = "weft_item_shard_checkpoint";
const SHARD_TAIL: &str = "weft_item_shard_tail";
const OPERATION: &str = "weft_item_operation";
const BODY: &str = "weft_item_body_state";
const LOCAL: &str = "weft_item_local_file";
const JOB: &str = "weft_ingest_job";
const TARGET: &str = "weft_ingest_target";
const PLACEMENT: &str = "weft_ingest_placement";
const SPACE_KEY: &[(&str, &str)] = &[("app_id", "app_id"), ("workspace_id", "workspace_id")];
const JOB_KEY: &[(&str, &str)] = &[("namespace", "namespace"), ("command_id", "command_id")];

pub(super) async fn check(
    connection: &impl ConnectionTrait,
    recovery_node: Option<&str>,
) -> Result<(), StoreError> {
    // Normal route open checks the receipt count; offline format admission also checks
    // every receipt column even when that table has no rows.
    db!(connection.query_all(
        Query::select()
            .columns([
                Alias::new("plugin_id"),
                Alias::new("request_id"),
                Alias::new("attempt")
            ])
            .from(Alias::new("weft_route_attempt"))
            .limit(0)
    ))
    .map_err(|_| StoreError::Schema)?;
    for table in [
        "weft_metadata",
        "weft_ingest_quota",
        "weft_pairing_guard",
        "weft_route_catalog",
        "weft_relay_metadata",
    ] {
        reject(connection, table, col("r", "id").ne(1)).await?;
    }
    references(connection).await?;
    states(connection).await?;
    job_references(connection).await?;
    crate::jobs::offline::check(connection, recovery_node).await?;
    // No expiry inference: a stale claim still needs explicit recovery under the old writer.
    // A historical worker_id survives pause/complete and is not an active lease.
    for (table, condition) in [
        (SPACE, col("r", "pending").ne(0)),
        (SPACE, col("r", "rebuild_required").eq(true)),
        (BODY, col("r", "pending").ne(0)),
        (
            OPERATION,
            col("r", "applied")
                .eq(false)
                .or(col("r", "durable").eq(false)),
        ),
        ("weft_item_body_update", col("r", "applied").eq(false)),
        (LOCAL, col("r", "status").eq("downloading")),
        (
            "weft_relay_command",
            col("r", "acknowledged_revision").lt(col("r", "revision")),
        ),
    ] {
        reject(connection, table, condition).await?;
    }
    Ok(())
}

async fn references(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    compact_references(connection).await?;
    for table in [SHARD, OPERATION] {
        reject(connection, table, missing(SPACE, SPACE_KEY, &[])).await?;
    }
    reject(
        connection,
        SHARD_CHECKPOINT,
        missing(SHARD, SPACE_KEY, &[("doc_id", "doc_id")]),
    )
    .await?;
    reject(
        connection,
        SHARD,
        col("r", "checkpoint_sequence")
            .gt(0)
            .and(missing(SHARD_CHECKPOINT, SPACE_KEY, &[("doc_id", "doc_id")])),
    )
    .await?;
    reject(
        connection,
        SHARD_TAIL,
        missing(SHARD, SPACE_KEY, &[("doc_id", "doc_id")]),
    )
    .await?;
    reject(
        connection,
        SHARD_TAIL,
        Expr::exists(
            exists(OPERATION, SPACE_KEY, &[("batch_id", "batch_id")])
                .and_where(col("p", "applied").eq(true))
                .to_owned(),
        )
        .not(),
    )
    .await?;
    reject(
        connection,
        SHARD,
        col("r", "tail_batches").eq(0).and(Expr::exists(exists(
            SHARD_TAIL,
            SPACE_KEY,
            &[("doc_id", "doc_id")],
        ))),
    )
    .await?;
    for table in [ITEM, EDGE] {
        reject(
            connection,
            table,
            Expr::exists(raw_parent(SPACE, &[])).not(),
        )
        .await?;
    }
    for (table, kind) in [(ITEM, "items"), (EDGE, "entries")] {
        reject(
            connection,
            table,
            Expr::exists(
                raw_parent(SHARD, &[("doc_id", "doc_id")])
                    .and_where(col("p", "kind").eq(kind))
                    .to_owned(),
            )
            .not(),
        )
        .await?;
        reject(
            connection,
            table,
            Expr::exists(raw_parent(OPERATION, &[("created_by", "batch_id")])).not(),
        )
        .await?;
    }
    for endpoint in ["parent_id", "child_id"] {
        // Tombstoned endpoints still exist; visibility is not a foreign-key constraint.
        reject(
            connection,
            EDGE,
            missing(ITEM, &[("space_id", "space_id")], &[(endpoint, "item_id")]),
        )
        .await?;
    }
    reject(
        connection,
        LOCAL,
        Expr::exists(
            projected_item(connection.get_database_backend())
                .and_where(col("p", "kind").eq("file"))
                .and_where(col("p", "file_hash").eq(col("r", "hash")))
                .and_where(col("p", "file_size").gte(col("r", "verified_bytes")))
                .and_where(col("p", "file_size").is_not_null())
                .and_where(
                    col("r", "status")
                        .ne("ready")
                        .or(col("p", "file_size").eq(col("r", "verified_bytes"))),
                )
                .to_owned(),
        )
        .not(),
    )
    .await?;
    reject(
        connection,
        "weft_item_fragment_chunk",
        missing(OPERATION, SPACE_KEY, &[("batch_id", "batch_id")]),
    )
    .await?;
    reject(
        connection,
        "weft_item_fragment_chunk",
        Expr::exists(
            exists(OPERATION, SPACE_KEY, &[("batch_id", "batch_id")])
                .and_where(col("p", "applied").eq(true))
                .to_owned(),
        )
        .and(missing(SHARD, SPACE_KEY, &[("doc_id", "doc_id")])),
    )
    .await?;
    reject(
        connection,
        "weft_item_body_update",
        missing(BODY, SPACE_KEY, &[("item_id", "item_id")]),
    )
    .await?;
    // Bodies may arrive before organization. A published header must have its own clock,
    // but neither body state nor the clock requires an organization space or Item yet.
    reject(
        connection,
        BODY,
        col("r", "change_position").gt(0).and(
            Expr::exists(
                exists("weft_item_body_clock", SPACE_KEY, &[])
                    .and_where(col("p", "position").gte(col("r", "change_position")))
                    .to_owned(),
            )
            .not(),
        ),
    )
    .await?;
    for table in [TARGET, PLACEMENT] {
        reject(connection, table, missing(JOB, JOB_KEY, &[])).await?;
    }
    reject(
        connection,
        PLACEMENT,
        missing(TARGET, JOB_KEY, &[("target_key", "target_key")]),
    )
    .await?;
    reject(
        connection,
        JOB,
        col("r", "details")
            .eq("full")
            .and(col("r", "root_target").is_not_null())
            .and(missing(TARGET, JOB_KEY, &[("root_target", "target_key")])),
    )
    .await?;
    Ok(())
}

/// Local dictionary identities must resolve in the same space for current and
/// retained rows. Missing mappings cannot turn an existing fact into an empty read.
async fn compact_references(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let space_id = &[("space_id", "space_id")][..];
    for (table, dictionary, column) in [
        (ITEM, None, ""),
        (EDGE, Some("weft_item_name"), "relation_id"),
        ("weft_item_type", Some("weft_item_name"), "type_id"),
        ("weft_item_property", Some("weft_item_path"), "path_id"),
        ("weft_item_presence", Some("weft_item_name"), "property_id"),
        ("weft_item_reference", Some("weft_item_name"), "property_id"),
        ("weft_item_time", Some("weft_item_path"), "path_id"),
        ("weft_item_definition", Some("weft_item_name"), "name_id"),
    ] {
        for relation in [table.to_owned(), format!("{table}_history")] {
            reject(
                connection,
                &relation,
                missing("weft_item_space_key", space_id, &[]),
            )
            .await?;
            if let Some(dictionary) = dictionary {
                let id = if dictionary == "weft_item_name" {
                    "name_id"
                } else {
                    "path_id"
                };
                reject(
                    connection,
                    &relation,
                    missing(dictionary, space_id, &[(column, id)]),
                )
                .await?;
            }
        }
    }
    for table in ["weft_item_name", "weft_item_path", "weft_item_schema_issue"] {
        reject(
            connection,
            table,
            missing("weft_item_space_key", space_id, &[]),
        )
        .await?;
    }
    reject(
        connection,
        "weft_item_path",
        missing("weft_item_name", space_id, &[("root_name_id", "name_id")]),
    )
    .await?;
    Ok(())
}

async fn states(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let unknown_kind = col("r", "kind").is_not_in(["metadata", "text", "structured", "file"]);
    let invalid_file = col("r", "kind").eq("file").and(
        col("r", "file_hash")
            .is_null()
            .or(col("r", "file_size").is_null())
            .or(col("r", "file_size").lt(0))
            .or(col("r", "media_type").is_null()),
    );
    let unexpected_file = col("r", "kind").ne("file").and(
        col("r", "file_hash")
            .is_not_null()
            .or(col("r", "file_size").is_not_null())
            .or(col("r", "media_type").is_not_null()),
    );
    let invalid_body =
        col("r", "kind")
            .is_in(["text", "structured"])
            .and(col("r", "body_ref").is_null().or(col("r", "body_ref").ne(
                physical_keys::uuid_text(connection.get_database_backend(), col("r", "item_id")),
            )));
    let unexpected_body = col("r", "kind")
        .is_in(["metadata", "file"])
        .and(col("r", "body_ref").is_not_null());
    reject(
        connection,
        ITEM,
        unknown_kind
            .or(invalid_file)
            .or(unexpected_file)
            .or(invalid_body)
            .or(unexpected_body),
    )
    .await?;
    reject(
        connection,
        SHARD,
        col("r", "kind")
            .is_not_in(["items", "entries"])
            .or(col("r", "records").lt(0))
            .or(col("r", "records").gt(crate::items::MAX_ITEM_SHARD_RECORDS as i32))
            .or(col("r", "revision").lt(0)),
    )
    .await?;
    reject(
        connection,
        LOCAL,
        col("r", "status")
            .is_not_in(["missing", "downloading", "ready", "failed"])
            .or(col("r", "verified_bytes").lt(0))
            .or(col("r", "status")
                .eq("missing")
                .and(col("r", "verified_bytes").ne(0))),
    )
    .await?;
    reject(
        connection,
        JOB,
        col("r", "state")
            .is_not_in([
                "pending",
                "running",
                "paused",
                "completed",
                "cancelled",
                "failed",
            ])
            .or(col("r", "attempt").lt(0))
            .or(col("r", "revision").lt(1))
            .or(col("r", "targets").lt(0))
            .or(col("r", "placements").lt(0))
            .or(col("r", "published_files").lt(0))
            .or(col("r", "published_bytes").lt(0)),
    )
    .await?;
    reject(
        connection,
        "weft_pairing",
        col("r", "route").is_not_in(["https", "ssh_loopback"]),
    )
    .await?;
    for table in [SPACE, BODY] {
        reject(
            connection,
            table,
            col("r", "pending")
                .lt(0)
                .or(col("r", "head").lt(0))
                .or(col("r", "raw_bytes").lt(0)),
        )
        .await?;
    }
    reject(connection, "weft_route_attempt", col("r", "attempt").lt(1)).await?;
    reject(
        connection,
        "weft_relay_command",
        col("r", "sequence")
            .lt(1)
            .or(col("r", "revision").lt(col("r", "sequence")))
            .or(col("r", "acknowledged_revision").lt(0))
            .or(col("r", "acknowledged_revision").gt(col("r", "revision")))
            .or(col("r", "withdrawn")
                .eq(false)
                .and(col("r", "sequence").ne(col("r", "revision"))))
            .or(col("r", "retained_bytes").lt(0)),
    )
    .await?;
    Ok(())
}

/// The retained header binds the Item namespace even after detail compaction.
/// Check one header at a time and use SQL anti-joins for target/placement references.
async fn job_references(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let mut after: Option<(String, String)> = None;
    loop {
        let mut query = Query::select();
        query.from(Alias::new(JOB)).limit(1);
        for name in ["namespace", "command_id", "app_id", "workspace_id"] {
            query.column(Alias::new(name));
        }
        query
            .order_by(Alias::new("namespace"), Order::Asc)
            .order_by(Alias::new("command_id"), Order::Asc);
        if let Some((namespace, command)) = &after {
            query.and_where(
                Expr::col(Alias::new("namespace"))
                    .gt(namespace)
                    .or(Expr::col(Alias::new("namespace"))
                        .eq(namespace)
                        .and(Expr::col(Alias::new("command_id")).gt(command))),
            );
        }
        let Some(row) = db!(connection.query_one(&query))? else {
            return Ok(());
        };
        let namespace: String = row.try_get("", "namespace")?;
        let command: String = row.try_get("", "command_id")?;
        let app_id: String = row.try_get("", "app_id")?;
        let workspace_id: String = row.try_get("", "workspace_id")?;
        for (table, column, target, target_column) in [
            (TARGET, "item_id", ITEM, "item_id"),
            (TARGET, "edge_id", EDGE, "edge_id"),
            (PLACEMENT, "parent_item_id", ITEM, "item_id"),
            (PLACEMENT, "edge_id", EDGE, "edge_id"),
        ] {
            let present = Query::select()
                .expr(Expr::val(1))
                .from_as(Alias::new(target), Alias::new("p"))
                .cond_where(physical_keys::scope(
                    &crate::items::ItemSpaceKey {
                        app_id: app_id.clone(),
                        workspace_id: workspace_id.clone(),
                    },
                    "p",
                ))
                .and_where(
                    physical_keys::uuid_text(
                        connection.get_database_backend(),
                        col("p", target_column),
                    )
                    .eq(col("r", column)),
                )
                .to_owned();
            reject(
                connection,
                table,
                col("r", "namespace")
                    .eq(&namespace)
                    .and(col("r", "command_id").eq(&command))
                    .and(col("r", column).is_not_null())
                    .and(Expr::exists(present).not()),
            )
            .await?;
        }
        after = Some((namespace, command));
    }
}

/// Projection rows carry a local space ID; raw facts retain the natural namespace.
fn raw_parent(table: &str, extra: &[(&str, &str)]) -> sea_orm::sea_query::SelectStatement {
    let mut query = Query::select();
    query
        .expr(Expr::val(1))
        .from_as(Alias::new(table), Alias::new("p"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_space_key"),
            Alias::new("k"),
            Cond::all()
                .add(col("p", "app_id").eq(col("k", "app_id")))
                .add(col("p", "workspace_id").eq(col("k", "workspace_id"))),
        )
        .and_where(col("k", "space_id").eq(col("r", "space_id")));
    for (child, parent) in extra {
        query.and_where(col("p", parent).eq(col("r", child)));
    }
    query
}

fn projected_item(backend: sea_orm::DbBackend) -> sea_orm::sea_query::SelectStatement {
    Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(ITEM), Alias::new("p"))
        .join_as(
            JoinType::InnerJoin,
            Alias::new("weft_item_space_key"),
            Alias::new("k"),
            col("p", "space_id").eq(col("k", "space_id")),
        )
        .and_where(col("k", "app_id").eq(col("r", "app_id")))
        .and_where(col("k", "workspace_id").eq(col("r", "workspace_id")))
        .and_where(physical_keys::uuid_text(backend, col("p", "item_id")).eq(col("r", "item_id")))
        .to_owned()
}

fn exists(
    table: &str,
    keys: &[(&str, &str)],
    extra: &[(&str, &str)],
) -> sea_orm::sea_query::SelectStatement {
    let mut query = Query::select();
    query
        .expr(Expr::val(1))
        .from_as(Alias::new(table), Alias::new("p"));
    for (child, parent) in keys.iter().chain(extra) {
        query.and_where(col("p", parent).eq(col("r", child)));
    }
    query
}

fn missing(table: &str, keys: &[(&str, &str)], extra: &[(&str, &str)]) -> Expr {
    Expr::exists(exists(table, keys, extra)).not()
}

async fn reject(
    connection: &impl ConnectionTrait,
    table: &str,
    condition: impl IntoCondition,
) -> Result<(), StoreError> {
    let query = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(table), Alias::new("r"))
        .cond_where(condition)
        .limit(1)
        .to_owned();
    if db!(connection.query_one(&query))?.is_some() {
        Err(StoreError::Schema)
    } else {
        Ok(())
    }
}
