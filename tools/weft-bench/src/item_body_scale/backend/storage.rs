use super::{Owner, Space};
use crate::native::{Result, require};
use sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, Func, Query},
};
use serde::Serialize;
use serde_json::{Value, json};
use weft_core::ConnectError;
use weft_storage::items::{ItemBodyKey, MAX_ITEM_BODY_HISTORY_BYTES, MAX_ITEM_BODY_OPERATIONS};

#[derive(Clone, Serialize)]
pub struct Journal {
    pub key: ItemBodyKey,
    pub head: u64,
    pub checkpoint_head: u64,
    pub checkpoint_blob_bytes: u64,
    pub raw_blob_bytes: u64,
    pub tail_raw_blob_bytes: u64,
    pub raw_batches: u64,
    pub receipt_count: u64,
    pub cache_budget_charge_bytes: u64,
    pub cache_operations: u64,
    pub cache_eligible: bool,
    pub body_projection_bytes: u64,
}

pub async fn journal(owner: &Owner, space: &Space, body_id: &str) -> Result<Journal> {
    let key = ItemBodyKey {
        space: space.clone(),
        item_id: body_id.into(),
    };
    Ok(owner
        .storage(move |store| {
            Box::pin(async move {
                inspect_body(store.connection(), &key)
                    .await
                    .map_err(|_| ConnectError::internal("fixture body storage measurement failed"))
            })
        })
        .await?)
}

// LENGTH observes persisted payloads without decoding a CRDT or retaining text.
// These are logical sizes, not physical SQL reads or process memory.
async fn inspect_body(connection: &impl ConnectionTrait, key: &ItemBodyKey) -> Result<Journal> {
    let header = connection
        .query_one(
            Query::select()
                .columns(
                    [
                        "head",
                        "checkpoint_head",
                        "raw_bytes",
                        "operations",
                        "receipt_count",
                    ]
                    .map(Alias::new),
                )
                .expr_as(
                    Func::cust(Alias::new("length")).arg(Expr::col(Alias::new("checkpoint"))),
                    Alias::new("checkpoint_size"),
                )
                .expr_as(
                    Func::cust(Alias::new("length")).arg(Expr::col(Alias::new("text"))),
                    Alias::new("text_size"),
                )
                .from(Alias::new("weft_item_body_state"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.space.workspace_id))
                .and_where(Expr::col(Alias::new("item_id")).eq(&key.item_id)),
        )
        .await?
        .ok_or("missing body header")?;
    let unsigned =
        |name: &str| -> Result<u64> { Ok(u64::try_from(header.try_get::<i64>("", name)?)?) };
    let head = unsigned("head")?;
    let raw = unsigned("raw_bytes")?;
    let operations = unsigned("operations")?;
    let receipts = unsigned("receipt_count")?;
    let rows = connection
        .query_all(
            Query::select()
                .columns(["checkpointed", "command_id"].map(Alias::new))
                .expr_as(
                    Func::cust(Alias::new("length")).arg(Expr::col(Alias::new("raw"))),
                    Alias::new("raw_size"),
                )
                .from(Alias::new("weft_item_body_update"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.space.workspace_id))
                .and_where(Expr::col(Alias::new("item_id")).eq(&key.item_id)),
        )
        .await?;
    let mut total = 0;
    let mut tail = 0;
    let mut counted_receipts = 0;
    for row in &rows {
        let size = u64::try_from(row.try_get::<i64>("", "raw_size")?)?;
        total += size;
        if !row.try_get::<bool>("", "checkpointed")? {
            tail += size;
        }
        counted_receipts += u64::from(row.try_get::<Option<String>>("", "command_id")?.is_some());
    }
    require(
        total == raw && rows.len() as u64 == head && counted_receipts == receipts,
        "body journal byte/count accounting differs",
    )?;
    Ok(Journal {
        key: key.clone(),
        head,
        checkpoint_head: unsigned("checkpoint_head")?,
        checkpoint_blob_bytes: unsigned("checkpoint_size")?,
        raw_blob_bytes: raw,
        tail_raw_blob_bytes: tail,
        raw_batches: rows.len() as u64,
        receipt_count: receipts,
        cache_budget_charge_bytes: raw,
        cache_operations: operations,
        cache_eligible: raw <= (4 * MAX_ITEM_BODY_HISTORY_BYTES) as u64
            && operations <= 2 * MAX_ITEM_BODY_OPERATIONS,
        body_projection_bytes: unsigned("text_size")?,
    })
}

pub async fn footprint(owner: &Owner, space: &Space, body: &str) -> Result<Value> {
    let selected = journal(owner, space, body).await?;
    let space = space.clone();
    let totals = owner
        .storage(move |store| {
            Box::pin(async move {
                inspect_totals(store.connection(), &space)
                    .await
                    .map_err(|_| ConnectError::internal("fixture storage totals failed"))
            })
        })
        .await?;
    Ok(
        json!({"organization": totals["organization"], "separate_bodies": totals["bodies"],
        "selected_body_journal": selected, "logical_payload_only": true,
        "cache_scope": "per-BodyKey encoded raw bytes and independent operation count; aggregate retention also has eight-entry/four-MiB/524288-operation limits; not RSS",
        "embedded_non_active_body_update_bytes": 0,
        "inactive_body_transfer": "organization contains no body text/history; only the two active body journals are transferred"}),
    )
}

async fn inspect_totals(connection: &impl ConnectionTrait, space: &Space) -> Result<Value> {
    let org = connection
        .query_one(
            Query::select()
                .columns(["head", "raw_bytes", "projection_bytes"].map(Alias::new))
                .from(Alias::new("weft_item_space"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id)),
        )
        .await?
        .ok_or("missing organization header")?;
    let shards = connection
        .query_one(
            Query::select()
                .expr_as(
                    Func::max(Expr::col(Alias::new("checkpoint_sequence"))),
                    Alias::new("latest"),
                )
                .expr_as(
                    Func::sum(Expr::col(Alias::new("snapshot_bytes"))),
                    Alias::new("bytes"),
                )
                .from(Alias::new("weft_item_shard"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id)),
        )
        .await?
        .ok_or("missing shard aggregate")?;
    let checkpoints = connection
        .query_one(
            Query::select()
                .expr_as(
                    Func::sum(
                        Func::cust(Alias::new("length")).arg(Expr::col(Alias::new("snapshot"))),
                    ),
                    Alias::new("bytes"),
                )
                .expr_as(
                    Func::count(Expr::col(Alias::new("doc_id"))),
                    Alias::new("shards"),
                )
                .from(Alias::new("weft_item_shard_checkpoint"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id)),
        )
        .await?
        .ok_or("missing checkpoint aggregate")?;
    let checkpoint_bytes = checkpoints
        .try_get::<Option<i64>>("", "bytes")?
        .unwrap_or(0);
    require(
        checkpoint_bytes == shards.try_get::<Option<i64>>("", "bytes")?.unwrap_or(0),
        "organization shard headers differ from stored checkpoint bytes",
    )?;
    let mut query = Query::select();
    query.expr_as(
        Func::count(Expr::col(Alias::new("item_id"))),
        Alias::new("body_count"),
    );
    for column in ["head", "raw_bytes", "operations", "receipt_count"] {
        query.expr_as(Func::sum(Expr::col(Alias::new(column))), Alias::new(column));
    }
    for (column, alias) in [("text", "text_size"), ("checkpoint", "checkpoint_size")] {
        query.expr_as(
            Func::sum(Func::cust(Alias::new("length")).arg(Expr::col(Alias::new(column)))),
            Alias::new(alias),
        );
    }
    query
        .from(Alias::new("weft_item_body_state"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id));
    let bodies = connection
        .query_one(&query)
        .await?
        .ok_or("missing body aggregate")?;
    let get = |name: &str| -> Result<u64> {
        Ok(u64::try_from(
            bodies.try_get::<Option<i64>>("", name)?.unwrap_or(0),
        )?)
    };
    let raw = connection
        .query_one(
            Query::select()
                .expr_as(
                    Func::sum(Func::cust(Alias::new("length")).arg(Expr::col(Alias::new("raw")))),
                    Alias::new("bytes"),
                )
                .expr_as(
                    Func::count(Expr::col(Alias::new("sequence"))),
                    Alias::new("batches"),
                )
                .from(Alias::new("weft_item_body_update"))
                .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id)),
        )
        .await?
        .ok_or("missing body raw aggregate")?;
    require(
        get("raw_bytes")? == u64::try_from(raw.try_get::<Option<i64>>("", "bytes")?.unwrap_or(0))?
            && get("head")? == u64::try_from(raw.try_get::<i64>("", "batches")?)?,
        "body aggregate differs from persisted raw rows",
    )?;
    Ok(
        json!({"organization": {"head": org.try_get::<i64>("", "head")?,
        "raw_blob_bytes": org.try_get::<i64>("", "raw_bytes")?,
        "projection_accounted_bytes": org.try_get::<i64>("", "projection_bytes")?,
        "max_shard_checkpoint_sequence": shards.try_get::<Option<i64>>("", "latest")?.unwrap_or(0),
        "checkpoint_shards": checkpoints.try_get::<i64>("", "shards")?,
        "checkpoint_blob_bytes": checkpoint_bytes},
        "bodies": {"count": get("body_count")?, "raw_batches": get("head")?,
        "raw_blob_bytes": get("raw_bytes")?, "receipt_count": get("receipt_count")?,
        "operations": get("operations")?, "body_projection_bytes": get("text_size")?,
        "checkpoint_blob_bytes": get("checkpoint_size")?}}),
    )
}

#[cfg(feature = "postgres")]
pub async fn initialize_empty_pg(url: &str) -> Result<()> {
    use sea_orm::{ConnectOptions, Database};
    let mut options = ConnectOptions::new(url.to_owned());
    options.sqlx_logging(false).max_connections(1);
    let connection = Database::connect(options)
        .await
        .map_err(|_| "isolated PostgreSQL connection failed")?;
    let empty = connection
        .query_all(
            Query::select()
                .column(Alias::new("table_name"))
                .from((Alias::new("information_schema"), Alias::new("tables")))
                .and_where(Expr::col(Alias::new("table_schema")).eq("public")),
        )
        .await
        .map_err(|_| "isolated PostgreSQL empty check failed");
    let closed = connection
        .close()
        .await
        .map_err(|_| "PostgreSQL inspection connection close failed");
    let rows = empty?;
    closed?;
    require(
        rows.is_empty(),
        "PG scenario requires an empty isolated database",
    )?;
    weft_storage::Store::migrate(url)
        .await
        .map_err(|_| "isolated PostgreSQL initialization failed")?;
    Ok(())
}
