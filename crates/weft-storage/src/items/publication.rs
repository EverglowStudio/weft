use super::{crdt, *};
#[cfg(not(target_arch = "wasm32"))]
use super::{
    entities::{edge, item},
    persistence, queries,
};

/// Read one already applied native batch in a publication transaction or read snapshot.
#[cfg(not(target_arch = "wasm32"))]
pub async fn applied_publication_manifest(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    batch_id: &str,
) -> ItemResult<Option<ItemManifest>> {
    use super::entities::operation::Column;
    crdt::node_id(batch_id)?;
    db!(persistence::operations(key)
        .filter(Column::BatchId.eq(batch_id))
        .filter(Column::Durable.eq(true))
        .filter(Column::Applied.eq(true))
        .filter(Column::Manifest.is_not_null())
        .one(tx))?
    .as_ref()
    .map(persistence::manifest)
    .transpose()
}
#[cfg(not(target_arch = "wasm32"))]
use crate::repository::db;
#[cfg(not(target_arch = "wasm32"))]
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QuerySelect,
    sea_query::{Alias, CommonTableExpression, Expr, ExprTrait, Order, Query, SelectStatement, WithClause},
};

pub fn validate_publication_file(file: &ItemFile) -> ItemResult<()> {
    crdt::validate_file(file)
}
#[cfg(not(target_arch = "wasm32"))]
pub fn publication_name(name: &str) -> ItemResult<String> {
    crdt::name(name)
}
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_state(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<ItemSpaceState> {
    crdt::validate_key(key)?;
    persistence::state(&persistence::lock_space(tx, key).await?)
}

/// Lock and validate an existing Item space in the caller's transaction without
/// creating an absent space row. Returns `Err(ItemError::RebuildRequired)` when
/// the space is fenced for projection rebuild.
#[cfg(not(target_arch = "wasm32"))]
pub async fn lock_existing_publication_space(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<Option<ItemSpaceState>> {
    crdt::validate_key(key)?;
    persistence::lock_existing_space(tx, key)
        .await?
        .as_ref()
        .map(persistence::state)
        .transpose()
}
/// Only called after publication_state, on that same transaction.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_item(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<Item>> {
    crdt::node_id(id)?;
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(None);
    };
    db!(item::Entity::find()
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(id)?))
        .one(tx))?
    .map(queries::item_value)
    .transpose()
}
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edge(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<ItemEdge>> {
    crdt::node_id(id)?;
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(None);
    };
    let Some(row) = db!(edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .filter(edge::Column::EdgeId.eq(physical_keys::uuid_bytes(id)?))
        .one(tx))?
    else {
        return Ok(None);
    };
    projected_edge(tx, space_id, row).await.map(Some)
}

/// Read retained outgoing assertions under the space lock. Hidden edges and
/// their actual endpoint visibility are included. Continue after the last ID.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_from(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    retained_edges(tx, key, Some(parent), relation, None, after, limit).await
}

/// Read retained incoming assertions for a relation, in edge ID order.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_to(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    child: &str,
    relation: &str,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    retained_edges(tx, key, None, relation, Some(child), after, limit).await
}

/// Retained assertions between two exact endpoints, including hidden bindings.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_between(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: &str,
    relation: &str,
    child: &str,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    retained_edges(tx, key, Some(parent), relation, Some(child), after, limit).await
}

#[cfg(not(target_arch = "wasm32"))]
async fn find_item_local_id(
    tx: &DatabaseTransaction,
    space_id: i64,
    bytes: Vec<u8>,
) -> ItemResult<Option<i64>> {
    Ok(db!(item::Entity::find()
        .select_only()
        .column(item::Column::LocalId)
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(bytes))
        .into_tuple::<i64>()
        .one(tx))?)
}

#[cfg(not(target_arch = "wasm32"))]
fn retained_edge_ids_query(
    space_id: i64,
    relation: i64,
    alive: bool,
    parent_key: Option<i64>,
    child_key: Option<i64>,
    after_bytes: Option<&[u8]>,
    limit: u32,
) -> SelectStatement {
    let mut inner = Query::select();
    inner
        .columns([edge::Column::LocalId, edge::Column::EdgeId])
        .from(edge::Entity)
        .and_where(Expr::col(edge::Column::SpaceId).eq(space_id))
        .and_where(Expr::col(edge::Column::RelationId).eq(relation))
        .and_where(Expr::col(edge::Column::Alive).eq(alive));
    if let Some(parent_key) = parent_key {
        inner.and_where(Expr::col(edge::Column::ParentKey).eq(parent_key));
    }
    if let Some(child_key) = child_key {
        inner.and_where(Expr::col(edge::Column::ChildKey).eq(child_key));
    }

    // `to` (`child_key`) and `between` (`parent_key + child_key`) match the
    // exact leading prefix of `weft_item_parents` and
    // `weft_item_relation_children` right up to `edge_id`, so a direct query
    // streams in `edge_id` order with early-stop `LIMIT` and zero sort or
    // materialization on both SQLite and PostgreSQL.
    if child_key.is_some() {
        if let Some(after_bytes) = after_bytes {
            inner.and_where(Expr::col(edge::Column::EdgeId).gt(after_bytes.to_vec()));
        }
        inner
            .order_by(edge::Column::EdgeId, Order::Asc)
            .limit(u64::from(limit));
        return inner;
    }

    // For `from`-only (`parent_key`, no `child_key`), core `weft-storage`
    // indexes place `position` or `child_key` before `edge_id`. Materialize the
    // parent's covering `(local_id, edge_id)` slice before applying `edge_id >`
    // and `ORDER BY edge_id ASC LIMIT` so SQLite (with or without `ANALYZE`)
    // never attaches `edge_id` to `weft_item_edge_natural (space_id, edge_id)`
    // and full-scans the space.
    let mut cte = CommonTableExpression::new();
    cte.query(inner)
        .table_name(Alias::new("retained"))
        .materialized(true);
    let mut with = WithClause::new();
    with.cte(cte);
    let mut select = Query::select();
    select
        .columns([Alias::new("local_id"), Alias::new("edge_id")])
        .from(Alias::new("retained"));
    if let Some(after_bytes) = after_bytes {
        select.and_where(Expr::col(Alias::new("edge_id")).gt(after_bytes.to_vec()));
    }
    select
        .order_by(Alias::new("edge_id"), Order::Asc)
        .limit(u64::from(limit))
        .with_cte(with);
    select
}

#[cfg(not(target_arch = "wasm32"))]
async fn retained_edges(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    parent: Option<&str>,
    relation: &str,
    child: Option<&str>,
    after: Option<&str>,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    crdt::validate_key(key)?;
    let parent_bytes = parent.map(physical_keys::uuid_bytes).transpose()?;
    let child_bytes = child.map(physical_keys::uuid_bytes).transpose()?;
    let after_bytes = after.map(physical_keys::uuid_bytes).transpose()?;
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(Vec::new());
    };
    let Some(relation) = physical_keys::find_name(tx, space_id, relation).await? else {
        return Ok(Vec::new());
    };
    let parent_key = match parent_bytes {
        Some(bytes) => match find_item_local_id(tx, space_id, bytes).await? {
            Some(local_id) => Some(local_id),
            None => return Ok(Vec::new()),
        },
        None => None,
    };
    let child_key = match child_bytes {
        Some(bytes) => match find_item_local_id(tx, space_id, bytes).await? {
            Some(local_id) => Some(local_id),
            None => return Ok(Vec::new()),
        },
        None => None,
    };
    // Query each exact `alive` partition (`false` and `true`) with integer
    // endpoint keys (`parent_key`/`child_key`) and merge the two bounded pages
    // in memory before fetching at most `limit` full edge rows by primary key.
    let mut candidates = Vec::new();
    for alive in [false, true] {
        let query = retained_edge_ids_query(
            space_id,
            relation,
            alive,
            parent_key,
            child_key,
            after_bytes.as_deref(),
            limit,
        );
        for row in db!(tx.query_all(&query))? {
            let local_id: i64 = row.try_get("", "local_id")?;
            let edge_id: Vec<u8> = row.try_get("", "edge_id")?;
            candidates.push((edge_id, local_id));
        }
    }
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    candidates.sort_by(|left, right| left.0.cmp(&right.0));
    candidates.truncate(limit as usize);
    let local_ids: Vec<i64> = candidates.iter().map(|(_, local_id)| *local_id).collect();
    let mut rows = db!(edge::Entity::find()
        .filter(edge::Column::LocalId.is_in(local_ids))
        .all(tx))?;
    rows.sort_by(|left, right| left.edge_id.cmp(&right.edge_id));
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(projected_edge(tx, space_id, row).await?);
    }
    Ok(result)
}

/// Complete incident assertions, including hidden and tombstoned ones. The
/// caller holds the lifecycle fence. Capacity is a refusal, never a partial list.
#[cfg(not(target_arch = "wasm32"))]
pub async fn publication_edges_touching(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
    limit: u32,
) -> ItemResult<Vec<ItemEdge>> {
    crdt::validate_key(key)?;
    let id = physical_keys::uuid_bytes(id)?;
    if !(1..=MAX_ITEM_MUTATIONS as u32).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    let Some(space_id) = physical_keys::find_space(tx, key).await? else {
        return Ok(Vec::new());
    };
    let Some(local_id) = db!(item::Entity::find()
        .select_only()
        .column(item::Column::LocalId)
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::ItemId.eq(id))
        .into_tuple::<i64>()
        .one(tx))?
    else {
        return Ok(Vec::new());
    };
    let rows = db!(edge::Entity::find()
        .filter(edge::Column::SpaceId.eq(space_id))
        .filter(
            Condition::any()
                .add(edge::Column::ParentKey.eq(local_id))
                .add(edge::Column::ChildKey.eq(local_id))
        )
        .limit(u64::from(limit) + 1)
        .all(tx))?;
    if rows.len() > limit as usize {
        return Err(ItemError::Capacity);
    }
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        result.push(projected_edge(tx, space_id, row).await?);
    }
    Ok(result)
}

#[cfg(not(target_arch = "wasm32"))]
async fn projected_edge(
    tx: &DatabaseTransaction,
    space_id: i64,
    row: edge::Model,
) -> ItemResult<ItemEdge> {
    let parent_id = physical_keys::uuid_string(&row.parent_id)?;
    let child_id = physical_keys::uuid_string(&row.child_id)?;
    let live_endpoints = db!(item::Entity::find()
        .select_only()
        .column(item::Column::LocalId)
        .filter(item::Column::SpaceId.eq(space_id))
        .filter(item::Column::LocalId.is_in([row.parent_key, row.child_key]))
        .filter(item::Column::Alive.eq(true))
        .into_tuple::<i64>()
        .all(tx))?;
    let relation = db!(tx.query_one(Query::select().expr_as(
        physical_keys::name_value(Expr::val(row.relation_id)),
        Alias::new("relation")
    )))?
    .ok_or(ItemError::Schema)?
    .try_get("", "relation")?;
    let properties: ItemProperties =
        serde_json::from_str(&row.properties).map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties, MAX_ITEM_SHARD_BYTES)?;
    Ok(ItemEdge {
        id: physical_keys::uuid_string(&row.edge_id)?,
        parent: parent_id,
        child: child_id,
        relation,
        types: serde_json::from_str(&row.types).map_err(|_| ItemError::Schema)?,
        name: row.name,
        position: crdt::position_bytes(row.position)
            .map_err(|_| ItemError::Schema)?
            .to_string(),
        alive: row.alive,
        visible: row.alive
            && live_endpoints.contains(&row.parent_key)
            && live_endpoints.contains(&row.child_key),
        properties,
    })
}

/// Cache updates produced by a caller-owned publication transaction.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Default)]
pub struct CommittedItems(Vec<persistence::Committed>);

#[cfg(not(target_arch = "wasm32"))]
impl crate::Store {
    pub async fn item_mutate_for_publish(
        &self,
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        command_id: &str,
        version: &[ItemPeerVersion],
        mutations: &[ItemMutation],
    ) -> ItemResult<(ItemMutationResult, CommittedItems)> {
        let (result, committed) = self
            .mutate_items(tx, space, command_id, Some(version), mutations, true)
            .await?;
        Ok((result, CommittedItems(committed)))
    }

    /// Publish cache entries only after the database commit has succeeded.
    pub fn publish_committed_items(&self, space: &ItemSpaceKey, committed: CommittedItems) {
        if !committed.0.is_empty() {
            self.publish_items(space, committed.0);
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use sea_orm::{DbBackend, Statement, sea_query::SqliteQueryBuilder};

    async fn explain(store: &crate::Store, query: &SelectStatement) -> String {
        let (sql, values) = query.build(SqliteQueryBuilder);
        let stmt = Statement::from_sql_and_values(
            DbBackend::Sqlite,
            format!("EXPLAIN QUERY PLAN {sql}"),
            values,
        );
        let rows = store.connection().query_all_raw(stmt).await.unwrap();
        rows.into_iter()
            .map(|row| row.try_get::<String>("", "detail").unwrap())
            .collect::<Vec<_>>()
            .join(" | ")
    }

    #[tokio::test]
    async fn retained_edge_ids_query_uses_covering_endpoint_key_indexes_without_analyze() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("plan.db").display());
        let store = crate::Store::open(&url).await.unwrap();
        let after = [0x01u8; 16];

        for after_arg in [None, Some(after.as_slice())] {
            let from_plan = explain(
                &store,
                &retained_edge_ids_query(1, 1, true, Some(1), None, after_arg, 1),
            )
            .await;
            assert!(
                from_plan.contains("COVERING INDEX weft_item_relation_children")
                    || from_plan.contains("COVERING INDEX weft_item_children")
                    || from_plan.contains("COVERING INDEX weft_mount_graph_id"),
                "expected covering parent_key index without ANALYZE (after={:?}), got: {from_plan}",
                after_arg.is_some()
            );
            assert!(
                !from_plan.contains("weft_item_edge_natural"),
                "must never fall back to weft_item_edge_natural (after={:?}): {from_plan}",
                after_arg.is_some()
            );

            let to_plan = explain(
                &store,
                &retained_edge_ids_query(1, 1, false, None, Some(1), after_arg, 1),
            )
            .await;
            assert!(
                to_plan.contains("COVERING INDEX weft_item_parents"),
                "expected direct covering weft_item_parents index without ANALYZE (after={:?}), got: {to_plan}",
                after_arg.is_some()
            );
            assert!(
                !to_plan.contains("weft_item_edge_natural")
                    && !to_plan.contains("MATERIALIZE")
                    && !to_plan.contains("TEMP B-TREE"),
                "to-query must stream directly from weft_item_parents without materialization/sort (after={:?}): {to_plan}",
                after_arg.is_some()
            );

            let between_plan = explain(
                &store,
                &retained_edge_ids_query(1, 1, true, Some(1), Some(2), after_arg, 1),
            )
            .await;
            assert!(
                between_plan.contains("COVERING INDEX weft_item_relation_children"),
                "expected direct covering weft_item_relation_children index for between query (after={:?}), got: {between_plan}",
                after_arg.is_some()
            );
            assert!(
                !between_plan.contains("weft_item_edge_natural")
                    && !between_plan.contains("MATERIALIZE")
                    && !between_plan.contains("TEMP B-TREE"),
                "between-query must stream directly from weft_item_relation_children without materialization/sort (after={:?}): {between_plan}",
                after_arg.is_some()
            );
        }
    }
}
