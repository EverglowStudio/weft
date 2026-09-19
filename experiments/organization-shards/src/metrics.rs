use crate::{
    Error, Footprint, Result, Store,
    entities::{doc, entry, item, operation},
    projection,
    types::*,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DbBackend, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect,
    sea_query::{Alias, Expr, ExprTrait, Func, Query, SimpleExpr},
};
use std::collections::BTreeMap;

async fn payload_bytes(db: &impl ConnectionTrait, table: &str, columns: &[&str]) -> Result<u64> {
    let length = if db.get_database_backend() == DbBackend::Postgres {
        "octet_length"
    } else {
        "length"
    };
    let mut value: Option<SimpleExpr> = None;
    for column in columns {
        let term: SimpleExpr = Func::cust(Alias::new(length))
            .arg(Expr::col(Alias::new(*column)))
            .into();
        value = Some(match value {
            None => term,
            Some(old) => old.add(term),
        });
    }
    let mut query = Query::select();
    query
        .expr_as(
            Func::sum(value.ok_or_else(|| Error::Invalid("empty byte metric".into()))?),
            Alias::new("bytes"),
        )
        .from(Alias::new(table));
    let row = db
        .query_one(&query)
        .await?
        .ok_or_else(|| Error::Invalid("aggregate row".into()))?;
    Ok(row.try_get::<Option<i64>>("", "bytes")?.unwrap_or(0) as u64)
}

impl Store {
    /// Payload accounting excludes SQL page/index overhead; the runner measures closed files.
    pub async fn footprint(&self) -> Result<Footprint> {
        let items = item::Entity::find().count(&self.db).await?;
        let entries = entry::Entity::find().count(&self.db).await?;
        let maximum = doc::Entity::find()
            .select_only()
            .column(doc::Column::Records)
            .order_by_desc(doc::Column::Records)
            .into_tuple::<i32>()
            .one(&self.db)
            .await?
            .unwrap_or(0);
        Ok(Footprint {
            items,
            entries,
            canonical_nodes: items,
            reference_nodes: entries,
            anchor_nodes: entries,
            native_edges: entries,
            shards: doc::Entity::find().count(&self.db).await?,
            max_shard_records: maximum as u64,
            snapshot_bytes: payload_bytes(&self.db, "p03_doc", &["snapshot"]).await?,
            history_update_bytes: payload_bytes(&self.db, "p03_fragment", &["bytes"]).await?,
            projection_payload_bytes: payload_bytes(
                &self.db,
                "p03_item",
                &[
                    "id",
                    "input_key",
                    "doc_id",
                    "native_id",
                    "created_by",
                    "kind",
                    "title",
                    "properties",
                ],
            )
            .await?
                + payload_bytes(
                    &self.db,
                    "p03_entry",
                    &[
                        "id",
                        "input_key",
                        "doc_id",
                        "native_id",
                        "anchor_id",
                        "reference_id",
                        "created_by",
                        "parent_id",
                        "child_id",
                        "name",
                        "position",
                    ],
                )
                .await?,
            reference_payload_bytes: payload_bytes(&self.db, "p03_entry", &["id", "child_id"])
                .await?,
            operations: operation::Entity::find().count(&self.db).await?,
            pending_operations: operation::Entity::find()
                .filter(operation::Column::Applied.eq(false))
                .count(&self.db)
                .await?,
        })
    }

    /// Decode every real shard and compare every record, including tombstones, with SQL.
    /// This is a separate audit pass, not part of first-screen timing.
    pub async fn audit(&mut self) -> Result<Footprint> {
        let mut after = String::new();
        let mut canonical = 0;
        let mut references = 0;
        loop {
            let Some(model) = doc::Entity::find()
                .filter(doc::Column::Id.gt(&after))
                .order_by_asc(doc::Column::Id)
                .one(&self.db)
                .await?
            else {
                break;
            };
            after = model.id.clone();
            let candidate = self.cache.candidate(&model, &self.replica)?;
            let raw = projection::read(&candidate)?;
            if raw.items.len() + raw.entries.len() != model.records as usize
                || model.records as usize > SHARD_RECORDS
            {
                return Err(Error::Invalid("stored shard cardinality".into()));
            }
            canonical += raw.items.len() as u64;
            references += raw.entries.len() as u64;
            let sql_items: BTreeMap<_, _> = item::Entity::find()
                .filter(item::Column::DocId.eq(&model.id))
                .all(&self.db)
                .await?
                .into_iter()
                .map(|r| (r.id.clone(), r))
                .collect();
            let sql_entries: BTreeMap<_, _> = entry::Entity::find()
                .filter(entry::Column::DocId.eq(&model.id))
                .all(&self.db)
                .await?
                .into_iter()
                .map(|r| (r.id.clone(), r))
                .collect();
            if sql_items != raw.items.into_iter().map(|r| (r.id.clone(), r)).collect()
                || sql_entries != raw.entries.into_iter().map(|r| (r.id.clone(), r)).collect()
            {
                return Err(Error::Invalid("raw/projection mismatch".into()));
            }
        }
        let result = self.footprint().await?;
        if result.items != canonical || result.entries != references {
            return Err(Error::Invalid("global raw cardinality".into()));
        }
        // Read every history blob in bounded pages; no pending/unacknowledged history is pruned.
        let mut after_operation = String::new();
        loop {
            let ids: Vec<String> = operation::Entity::find()
                .select_only()
                .column(operation::Column::Id)
                .filter(operation::Column::Id.gt(&after_operation))
                .order_by_asc(operation::Column::Id)
                .limit(PAGE_SIZE as u64)
                .into_tuple()
                .all(&self.db)
                .await?;
            if ids.is_empty() {
                break;
            }
            after_operation = ids.last().expect("page").clone();
            for id in ids {
                if self.receipt(&id).await?.is_some_and(|r| r.applied) {
                    self.export_operation(&id).await?;
                }
            }
        }
        Ok(result)
    }
}
