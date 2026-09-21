use super::{col, *};
use sea_orm::sea_query::IntoCondition;

const SPACE: &str = "weft_item_space";
const ITEM: &str = "weft_item";
const EDGE: &str = "weft_item_edge";
const SHARD: &str = "weft_item_shard";
const OPERATION: &str = "weft_item_operation";
const BODY: &str = "weft_item_body_state";
const LOCAL: &str = "weft_item_local_file";
const JOB: &str = "weft_ingest_job";
const TARGET: &str = "weft_ingest_target";
const PLACEMENT: &str = "weft_ingest_placement";
const SPACE_KEY: &[(&str, &str)] = &[("app_id", "app_id"), ("workspace_id", "workspace_id")];
const JOB_KEY: &[(&str, &str)] = &[("namespace", "namespace"), ("command_id", "command_id")];

pub(super) async fn check(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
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
    // No expiry inference: a stale claim still needs explicit recovery under the old writer.
    // A historical worker_id survives pause/complete and is not an active lease.
    for (table, condition) in [
        (SPACE, col("r", "pending").ne(0)),
        (BODY, col("r", "pending").ne(0)),
        (
            OPERATION,
            col("r", "applied")
                .eq(false)
                .or(col("r", "durable").eq(false)),
        ),
        ("weft_item_body_update", col("r", "applied").eq(false)),
        (
            JOB,
            col("r", "state")
                .eq("running")
                .or(col("r", "claim_token").is_not_null())
                .or(col("r", "lease_until_ms").is_not_null()),
        ),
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
    for table in [SHARD, OPERATION, ITEM, EDGE] {
        reject(connection, table, missing(SPACE, SPACE_KEY, &[])).await?;
    }
    for (table, kind) in [(ITEM, "items"), (EDGE, "entries")] {
        reject(
            connection,
            table,
            Expr::exists(
                exists(SHARD, SPACE_KEY, &[("doc_id", "doc_id")])
                    .and_where(col("p", "kind").eq(kind))
                    .to_owned(),
            )
            .not(),
        )
        .await?;
        reject(
            connection,
            table,
            missing(OPERATION, SPACE_KEY, &[("created_by", "batch_id")]),
        )
        .await?;
    }
    for endpoint in ["parent_id", "child_id"] {
        // Tombstoned endpoints still exist; visibility is not a foreign-key constraint.
        reject(
            connection,
            EDGE,
            missing(ITEM, SPACE_KEY, &[(endpoint, "item_id")]),
        )
        .await?;
    }
    reject(
        connection,
        LOCAL,
        Expr::exists(
            exists(ITEM, SPACE_KEY, &[("item_id", "item_id")])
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
        col("r", "root_target").is_not_null().and(missing(
            TARGET,
            JOB_KEY,
            &[("root_target", "target_key")],
        )),
    )
    .await?;
    Ok(())
}

async fn states(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let unknown_kind = col("r", "kind").is_not_in(["folder", "document", "message", "file"]);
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
    let invalid_body = col("r", "kind").is_in(["document", "message"]).and(
        col("r", "body_ref")
            .is_null()
            .or(col("r", "body_ref").ne(col("r", "item_id"))),
    );
    let unexpected_body = col("r", "kind")
        .is_in(["folder", "file"])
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

/// The job's immutable request contains its Item namespace. Decode one bounded request
/// at a time, then check published target/placement references with SQL anti-joins.
async fn job_references(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let mut after: Option<(String, String)> = None;
    loop {
        let mut query = Query::select();
        query.from(Alias::new(JOB)).limit(1);
        for name in [
            "namespace",
            "command_id",
            "request",
            "request_digest",
            "target_node",
        ] {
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
        let bytes: Vec<u8> = row.try_get("", "request")?;
        if bytes.len() > crate::jobs::MAX_CONTROL_BYTES {
            return Err(StoreError::Schema);
        }
        let request: crate::jobs::SubmitJob =
            serde_json::from_slice(&bytes).map_err(|_| StoreError::Schema)?;
        if request.key.namespace != namespace
            || request.key.command_id != command
            || request.target_node != row.try_get::<String>("", "target_node")?
            || request.digest().map_err(|_| StoreError::Schema)?
                != row.try_get::<String>("", "request_digest")?
        {
            return Err(StoreError::Schema);
        }
        for (table, column, target, target_column) in [
            (TARGET, "item_id", ITEM, "item_id"),
            (TARGET, "edge_id", EDGE, "edge_id"),
            (PLACEMENT, "parent_item_id", ITEM, "item_id"),
            (PLACEMENT, "edge_id", EDGE, "edge_id"),
        ] {
            let present = Query::select()
                .expr(Expr::val(1))
                .from_as(Alias::new(target), Alias::new("p"))
                .and_where(col("p", "app_id").eq(&request.space.app_id))
                .and_where(col("p", "workspace_id").eq(&request.space.workspace_id))
                .and_where(col("p", target_column).eq(col("r", column)))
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
