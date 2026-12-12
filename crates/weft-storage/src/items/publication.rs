use super::{crdt, *};
#[cfg(not(target_arch = "wasm32"))]
use super::{
    entities::{edge, item},
    persistence, queries,
    query_dsl::{EDGE_SUMMARY, col},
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
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryResult,
    QuerySelect,
    sea_query::{
        Alias, CommonTableExpression, Expr, ExprTrait, JoinType, Order, Query, SelectStatement,
        WithClause,
    },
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
    let mut query = projected_edges_query(col("e", "space_id").eq(space_id));
    query.and_where(col("e", "edge_id").eq(physical_keys::uuid_bytes(id)?));
    db!(tx.query_one(&query))?.map(projected_edge).transpose()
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
    // The candidates are already space-scoped in this transaction. Repeating
    // space_id here can make SQLite scan the whole natural index for a full page.
    let query =
        projected_edges_query(col("e", "local_id").is_in(candidates.into_iter().map(|(_, id)| id)));
    let mut edges = db!(tx.query_all(&query))?
        .into_iter()
        .map(projected_edge)
        .collect::<ItemResult<Vec<_>>>()?;
    edges.sort_unstable_by(|left, right| left.id.cmp(&right.id));
    Ok(edges)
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
    let Some(local_id) = find_item_local_id(tx, space_id, id).await? else {
        return Ok(Vec::new());
    };
    let mut query = projected_edges_query(col("e", "space_id").eq(space_id));
    query
        .and_where(
            col("e", "parent_key")
                .eq(local_id)
                .or(col("e", "child_key").eq(local_id)),
        )
        .limit(u64::from(limit) + 1);
    let rows = db!(tx.query_all(&query))?;
    if rows.len() > limit as usize {
        return Err(ItemError::Capacity);
    }
    rows.into_iter().map(projected_edge).collect()
}

// Each join uses a unique local key. Keep missing or dead endpoints as hidden
// edges, and leave a missing relation to fail decoding instead of dropping it.
// Only retained pages bind an ID list (at most MAX_ITEM_PAGE). Incident reads
// bind two endpoint keys regardless of the number of edges.
#[cfg(not(target_arch = "wasm32"))]
fn projected_edges_query(scope: Expr) -> SelectStatement {
    let mut query = Query::select();
    query
        .from_as(edge::Entity, Alias::new("e"))
        .columns(EDGE_SUMMARY.map(|name| (Alias::new("e"), Alias::new(name))))
        .column((Alias::new("e"), edge::Column::Alive))
        .and_where(scope);
    for (alias, key) in [("p", "parent_key"), ("c", "child_key")] {
        query.join_as(
            JoinType::LeftJoin,
            item::Entity,
            Alias::new(alias),
            physical_keys::same_space(alias, "e")
                .and(col(alias, "local_id").eq(col("e", key)))
                .and(col(alias, "alive").eq(true)),
        );
    }
    query
        .join_as(
            JoinType::LeftJoin,
            Alias::new("weft_item_name"),
            Alias::new("r"),
            physical_keys::same_space("r", "e")
                .and(col("r", "name_id").eq(col("e", "relation_id"))),
        )
        .expr_as(col("r", "name"), "relation")
        .expr_as(
            col("p", "local_id")
                .is_not_null()
                .and(col("c", "local_id").is_not_null()),
            "live_endpoints",
        );
    query
}

#[cfg(not(target_arch = "wasm32"))]
fn projected_edge(row: QueryResult) -> ItemResult<ItemEdge> {
    let parent = physical_keys::uuid_result(&row, "", "parent_id")?;
    let child = physical_keys::uuid_result(&row, "", "child_id")?;
    let relation = row.try_get("", "relation")?;
    let properties: ItemProperties =
        serde_json::from_str(&row.try_get::<String>("", "properties")?)
            .map_err(|_| ItemError::Schema)?;
    crdt::properties_json(&properties, MAX_ITEM_SHARD_BYTES)?;
    let alive: bool = row.try_get("", "alive")?;
    Ok(ItemEdge {
        id: physical_keys::uuid_result(&row, "", "edge_id")?,
        parent,
        child,
        relation,
        types: serde_json::from_str(&row.try_get::<String>("", "types")?)
            .map_err(|_| ItemError::Schema)?,
        name: row.try_get("", "name")?,
        position: crdt::position_bytes(row.try_get("", "position")?)
            .map_err(|_| ItemError::Schema)?
            .to_string(),
        alive,
        visible: alive && row.try_get("", "live_endpoints")?,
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
    async fn publication_pages_keep_visibility_and_bound_queries_across_rebuild() {
        use std::sync::{Arc, Mutex};

        let mut store = crate::Store::open("sqlite::memory:").await.unwrap();
        let key = ItemSpaceKey {
            app_id: "test-app".into(),
            workspace_id: "publication-pages".into(),
        };
        let file = ItemFile {
            hash: "a".repeat(64),
            size: 42,
            media_type: "text/plain".into(),
        };
        let mut seed = vec![
            ItemMutation::Create {
                temp_id: "hub".into(),
                kind: ItemContentKind::Text,
                types: vec![],
                title: "Hub".into(),
                properties: ItemProperties::new(),
                file: None,
            },
            ItemMutation::Create {
                temp_id: "leaf".into(),
                kind: ItemContentKind::File,
                types: vec!["test:leaf".into()],
                title: "Leaf".into(),
                properties: ItemProperties::new(),
                file: Some(file.clone()),
            },
        ];
        let link = |name: String, parent: &str, child: &str, relation: &str| ItemMutation::Link {
            temp_id: name.clone(),
            name,
            parent: ItemRef::Temp(parent.into()),
            child: ItemRef::Temp(child.into()),
            relation: relation.into(),
            types: vec!["test:binding".into()],
            properties: ItemProperties::from([("rank".into(), 42.into())]),
            order: ItemOrderTarget::End,
        };
        seed.extend((0..MAX_ITEM_PAGE).map(|i| link(format!("e{i}"), "hub", "leaf", "test:out")));
        seed.push(link("loop".into(), "hub", "hub", "test:loop"));
        seed.push(link("reverse".into(), "leaf", "hub", "test:in"));
        let made = store.item_mutate(&key, "seed", None, &seed).await.unwrap();
        let hub = &made.created_items["hub"];
        let leaf = &made.created_items["leaf"];
        let removed = &made.created_edges["e0"];
        store
            .item_mutate(
                &key,
                "hide",
                None,
                &[
                    ItemMutation::Unlink {
                        edge_id: removed.clone(),
                    },
                    ItemMutation::Delete {
                        item: ItemRef::Id(leaf.clone()),
                    },
                ],
            )
            .await
            .unwrap();

        let binds = Arc::new(Mutex::new(Vec::new()));
        let stats = Arc::clone(&binds);
        store.connection.set_metric_callback(move |info| {
            let n = info
                .statement
                .values
                .as_ref()
                .map_or(0, |values| values.0.len());
            stats.lock().unwrap().push(n);
        });
        let take = || std::mem::take(&mut *binds.lock().unwrap());
        let mut before = None;
        for rebuild in [false, true] {
            if rebuild {
                store.item_rebuild(&key).await.unwrap();
            }
            let tx = persistence::begin(&store).await.unwrap();
            publication_state(&tx, &key).await.unwrap();
            binds.lock().unwrap().clear();
            let page = publication_edges_from(&tx, &key, hub, "test:out", None, MAX_ITEM_PAGE)
                .await
                .unwrap();
            let counts = take();
            // Space, relation, parent, two alive partitions and one joined page.
            assert_eq!(counts.len(), 6);
            assert!(counts.iter().all(|&n| n <= MAX_ITEM_PAGE as usize + 2));
            assert_eq!(page.len(), MAX_ITEM_PAGE as usize);
            assert!(page.windows(2).all(|w| w[0].id < w[1].id));
            for edge in &page {
                assert_eq!(edge.id, made.created_edges[&edge.name]);
                assert_eq!(edge.alive, &edge.id != removed);
                assert!(!edge.visible);
                assert_eq!(edge.relation, "test:out");
                assert_eq!(edge.types, ["test:binding"]);
                assert_eq!(edge.properties["rank"], 42);
            }

            let mut incident =
                publication_edges_touching(&tx, &key, hub, MAX_ITEM_MUTATIONS as u32)
                    .await
                    .unwrap();
            let counts = take();
            assert_eq!(counts.len(), 3);
            assert!(counts.iter().all(|&n| n <= 6));
            assert_eq!(incident.len(), page.len() + 2);
            incident.sort_unstable_by(|a, b| a.id.cmp(&b.id));
            let visible: Vec<_> = incident.iter().filter(|edge| edge.visible).collect();
            assert_eq!(visible.len(), 1);
            assert_eq!(visible[0].id, made.created_edges["loop"]);
            assert_eq!(visible[0].relation, "test:loop");
            assert!(
                incident
                    .iter()
                    .any(|e| e.relation == "test:in" && e.alive && !e.visible)
            );
            assert_eq!(
                publication_edges_touching(&tx, &key, hub, MAX_ITEM_PAGE).await,
                Err(ItemError::Capacity)
            );
            let single = publication_edge(&tx, &key, removed).await.unwrap().unwrap();
            assert!(page.contains(&single));
            assert!(incident.contains(&single));
            let item = publication_item(&tx, &key, leaf).await.unwrap().unwrap();
            assert_eq!(item.summary.file.as_ref(), Some(&file));
            let root = publication_item(&tx, &key, hub).await.unwrap().unwrap();
            assert_eq!(root.body_ref.as_ref(), Some(hub));
            let snapshot = (page, incident, item, root);
            if let Some(expected) = &before {
                assert_eq!(&snapshot, expected);
            }
            before = Some(snapshot);

            // The caller's uncommitted restore must affect both endpoint directions.
            store
                .item_mutate_in_transaction(
                    &tx,
                    &key,
                    "restore",
                    None,
                    &[ItemMutation::Restore {
                        item: ItemRef::Id(leaf.clone()),
                    }],
                )
                .await
                .unwrap();
            let restored = publication_edges_touching(&tx, &key, hub, MAX_ITEM_MUTATIONS as u32)
                .await
                .unwrap();
            assert!(restored.iter().all(|e| e.visible == (&e.id != removed)));
            tx.rollback().await.unwrap();
            assert!(
                !store
                    .item_get(&key, leaf)
                    .await
                    .unwrap()
                    .unwrap()
                    .summary
                    .alive
            );
        }
    }

    #[tokio::test]
    async fn retained_edge_ids_query_uses_covering_endpoint_key_indexes_without_analyze() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("plan.db").display());
        let store = crate::Store::open(&url).await.unwrap();
        let page = projected_edges_query(col("e", "local_id").is_in(1..=i64::from(MAX_ITEM_PAGE)));
        let plan = explain(&store, &page).await;
        assert!(
            plan.contains("SEARCH e USING INTEGER PRIMARY KEY")
                && !plan.contains("weft_item_edge_natural"),
            "expected primary key lookup for a retained page: {plan}"
        );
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
