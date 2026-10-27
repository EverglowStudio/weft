//! SQL metadata queries. Every predicate is applied before the keyset limit.
use super::{crdt, graph_index, queries, *};
use crate::{Store, repository::db};
use sea_orm::{
    ConnectionTrait, DbBackend, Statement,
    sea_query::{
        Alias, Cond, ExplainStatement, Expr, ExprTrait, IntoTableRef, Order, PostgresQueryBuilder,
        Query, SelectStatement, SqliteQueryBuilder,
    },
};
use serde::{Deserialize, Serialize};

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

fn owner_query(table: &str, alias: &str, owner_kind: &str, owner_alias: &str) -> SelectStatement {
    let id = if owner_kind == "item" {
        "item_id"
    } else {
        "edge_id"
    };
    Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(table), Alias::new(alias))
        .and_where(col(alias, "app_id").eq(col(owner_alias, "app_id")))
        .and_where(col(alias, "workspace_id").eq(col(owner_alias, "workspace_id")))
        .and_where(col(alias, "owner_kind").eq(owner_kind))
        .and_where(col(alias, "owner_id").eq(col(owner_alias, id)))
        .to_owned()
}

fn property_condition(
    alias: &str,
    property: &ItemPropertyFilter,
    global_lookup: bool,
) -> ItemResult<Cond> {
    if property.path.is_empty() {
        return Err(ItemError::InvalidPage);
    }
    let (kind, data) = graph_index::scalar_key(&property.value)?;
    if matches!(property.value, ItemScalar::Null | ItemScalar::Bool(_))
        && property.operator != ItemPropertyOperator::Eq
    {
        return Err(ItemError::InvalidPage);
    }
    let path = serde_json::to_string(&property.path).map_err(|_| ItemError::InvalidPage)?;
    let mut condition = Cond::all()
        .add(col(alias, "path").eq(path))
        .add(col(alias, "value_kind").eq(kind));
    // Only the driving lookup uses the global path/value index. A correlated probe
    // already knows its owner, so use the owner PK prefix and compare the full path.
    // A global range scan for every owner would multiply work by the candidate count.
    if global_lookup {
        condition =
            condition.add(col(alias, "path_key").eq(graph_index::path_key(&property.path)?));
    }
    // Hash/prefix matches only narrow candidates. Full values remain predicates
    // before LIMIT, including prefix ties and hypothetical hash collisions.
    condition = condition.add(match property.operator {
        ItemPropertyOperator::Eq => col(alias, "value_hash").eq(graph_index::value_hash(&data)),
        ItemPropertyOperator::Lt | ItemPropertyOperator::Lte => {
            col(alias, "value_key").lte(graph_index::key_prefix(&data))
        }
        ItemPropertyOperator::Gt | ItemPropertyOperator::Gte => {
            col(alias, "value_key").gte(graph_index::key_prefix(&data))
        }
    });
    let value = col(alias, "value_data");
    let data = data.into_bytes();
    Ok(condition.add(match property.operator {
        ItemPropertyOperator::Eq => value.eq(data),
        ItemPropertyOperator::Lt => value.lt(data),
        ItemPropertyOperator::Lte => value.lte(data),
        ItemPropertyOperator::Gt => value.gt(data),
        ItemPropertyOperator::Gte => value.gte(data),
    }))
}

fn apply_filter(
    query: &mut SelectStatement,
    filter: &ItemFilter,
    owner_kind: &str,
    owner_alias: &str,
    candidate_space: Option<&ItemSpaceKey>,
) -> ItemResult<bool> {
    let types = crdt::normalize_types(&filter.types).map_err(|_| ItemError::InvalidPage)?;
    let property_candidate = candidate_space.and_then(|_| {
        filter
            .properties
            .iter()
            .position(|property| property.operator == ItemPropertyOperator::Eq)
    });
    let type_candidate = if candidate_space.is_some() && property_candidate.is_none() {
        types.first()
    } else {
        None
    };
    let has_candidate = property_candidate.is_some() || type_candidate.is_some();
    if let Some(key) = candidate_space.filter(|_| has_candidate) {
        let table = if property_candidate.is_some() {
            "weft_item_property"
        } else {
            "weft_item_type"
        };
        // Equality rows are deduplicated by (owner, path, kind, value) during
        // projection; type membership is unique per owner. Neither needs DISTINCT
        // or an IN list. The index streams owner IDs, including the resume seek.
        // CROSS JOIN keeps this driver first on SQLite; PostgreSQL can cost the join.
        query
            .from_clear()
            .from_as(Alias::new(table), Alias::new("candidate"))
            .cross_join(
                Alias::new("weft_item")
                    .into_table_ref()
                    .alias(Alias::new("i")),
            )
            .and_where(col("candidate", "app_id").eq(&key.app_id))
            .and_where(col("candidate", "workspace_id").eq(&key.workspace_id))
            .and_where(col("candidate", "owner_kind").eq("item"))
            // Keep the resume range on the driving index. A bare column equality
            // lets SQLite propagate it to i.item_id and choose an inner range scan.
            // UUIDs are stored as text on both backends; this value-preserving cast
            // makes the Item equality depend on the current candidate expression.
            .and_where(
                col("i", "item_id").eq(col("candidate", "owner_id").cast_as(Alias::new("text"))),
            )
            .clear_order_by()
            .order_by(
                (Alias::new("candidate"), Alias::new("owner_id")),
                Order::Asc,
            );
        if let Some(index) = property_candidate {
            query.cond_where(property_condition(
                "candidate",
                &filter.properties[index],
                true,
            )?);
        }
        if let Some(type_id) = type_candidate {
            query.and_where(col("candidate", "type_id").eq(type_id));
        }
    }
    for type_id in &types {
        if Some(type_id) == type_candidate {
            continue;
        }
        let mut exists = owner_query("weft_item_type", "ft", owner_kind, owner_alias);
        exists.and_where(col("ft", "type_id").eq(type_id));
        query.and_where(Expr::exists(exists));
    }
    for (index, property) in filter.properties.iter().enumerate() {
        if Some(index) == property_candidate {
            continue;
        }
        let mut exists = owner_query("weft_item_property", "fp", owner_kind, owner_alias);
        exists.cond_where(property_condition("fp", property, false)?);
        query.and_where(Expr::exists(exists));
    }
    Ok(has_candidate)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    fingerprint: String,
    id: String,
    position: Option<String>,
}

fn fingerprint(key: &ItemSpaceKey, query: &ItemQuery) -> ItemResult<String> {
    let mut predicates = 0_usize;
    for filter in [&query.filter, &query.edge_filter] {
        predicates = predicates
            .saturating_add(filter.types.len())
            .saturating_add(filter.properties.len());
        if filter.properties.len() > 64
            || filter
                .properties
                .iter()
                .any(|property| property.path.is_empty() || property.path.len() > 32)
        {
            return Err(ItemError::InvalidPage);
        }
    }
    if predicates > 128 {
        return Err(ItemError::InvalidPage);
    }
    // Bound serialization before building any SQL expression or encoding a large scalar.
    let query_json = transport::bounded_json(query, MAX_ITEM_COMMAND_BYTES)
        .map_err(|_| ItemError::InvalidPage)?;
    let key_json = serde_json::to_vec(key).map_err(|_| ItemError::InvalidPage)?;
    let mut binding = blake3::Hasher::new();
    binding.update(&key_json).update(&[0]).update(&query_json);
    Ok(binding.finalize().to_hex().to_string())
}

fn resume(
    query: &mut SelectStatement,
    scope: &ItemQueryScope,
    binding: &str,
    after: &str,
    has_candidate: bool,
) -> ItemResult<()> {
    if after.is_empty() {
        return Ok(());
    }
    if after.len() > 4096 {
        return Err(ItemError::InvalidPage);
    }
    let cursor: Cursor = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
    if cursor.fingerprint != binding {
        return Err(ItemError::InvalidPage);
    }
    let id = crdt::node_id(&cursor.id).map_err(|_| ItemError::InvalidPage)?;
    match scope {
        ItemQueryScope::Children { .. } => {
            let position =
                crdt::position(cursor.position.as_deref().ok_or(ItemError::InvalidPage)?)?
                    .as_bytes()
                    .to_vec();
            query
                .and_where(col("e", "position").gte(position.clone()))
                .cond_where(
                    Cond::any()
                        .add(col("e", "position").gt(position.clone()))
                        .add(
                            Cond::all()
                                .add(col("e", "position").eq(position))
                                .add(col("e", "edge_sort").gt(crdt::edge_sort(id))),
                        ),
                );
        }
        ItemQueryScope::All | ItemQueryScope::Roots { .. } | ItemQueryScope::Parents { .. } => {
            if cursor.position.is_some() {
                return Err(ItemError::InvalidPage);
            }
            let (alias, column) = if matches!(scope, ItemQueryScope::Parents { .. }) {
                ("e", "edge_id")
            } else if has_candidate {
                ("candidate", "owner_id")
            } else {
                ("i", "item_id")
            };
            query.and_where(col(alias, column).gt(cursor.id));
        }
    }
    Ok(())
}

fn prepare_query(
    key: &ItemSpaceKey,
    query: &ItemQuery,
    after: &str,
    limit: u32,
) -> ItemResult<(SelectStatement, String, bool)> {
    crdt::validate_key(key)?;
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    let binding = fingerprint(key, query)?;
    let relation = match &query.scope {
        ItemQueryScope::All => None,
        ItemQueryScope::Roots { relation } => Some(relation),
        ItemQueryScope::Children { parent, relation } => {
            crdt::node_id(parent)?;
            Some(relation)
        }
        ItemQueryScope::Parents { child, relation } => {
            crdt::node_id(child)?;
            Some(relation)
        }
    };
    if let Some(relation) = relation {
        if crdt::identifier(relation).map_err(|_| ItemError::InvalidPage)? != *relation {
            return Err(ItemError::InvalidPage);
        }
    }
    let has_edge = matches!(
        &query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    );
    if !has_edge
        && (!query.edge_filter.types.is_empty() || !query.edge_filter.properties.is_empty())
    {
        return Err(ItemError::InvalidPage);
    }
    let mut select = queries::select_query(key, &query.scope, limit);
    let has_candidate = apply_filter(
        &mut select,
        &query.filter,
        "item",
        "i",
        (!has_edge).then_some(key),
    )?;
    if has_edge {
        apply_filter(&mut select, &query.edge_filter, "edge", "e", None)?;
    }
    resume(&mut select, &query.scope, &binding, after, has_candidate)?;
    Ok((select, binding, has_edge))
}

impl Store {
    /// Query live metadata with type/property conjunctions and relation-specific visibility.
    /// This reads only SQL DTO columns; it never loads bodies, checkpoints or a whole graph.
    pub async fn item_query(
        &self,
        key: &ItemSpaceKey,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        let (select, binding, has_edge) = prepare_query(key, query, after, limit)?;
        let mut rows = db!(self.connection.query_all(&select))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let mut through = after.to_owned();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let item = queries::summary(&row)?;
            let edge = if has_edge {
                Some(queries::edge_value(&row)?)
            } else {
                None
            };
            let id = edge.as_ref().map_or(&item.id, |edge| &edge.id).clone();
            let position = if matches!(&query.scope, ItemQueryScope::Children { .. }) {
                Some(edge.as_ref().ok_or(ItemError::Schema)?.position.clone())
            } else {
                None
            };
            through = serde_json::to_string(&Cursor {
                fingerprint: binding.clone(),
                id,
                position,
            })
            .map_err(|_| ItemError::InvalidPage)?;
            entries.push(ItemEntry { item, edge });
        }
        Ok(ItemList {
            entries,
            through,
            has_more,
        })
    }
    /// Explain the exact metadata query, including its filters and keyset cursor.
    /// SQLite returns EXPLAIN QUERY PLAN details; PostgreSQL returns EXPLAIN plan lines.
    /// This only plans the query (never ANALYZE) and logs neither SQL nor parameters.
    pub async fn item_query_explain(
        &self,
        key: &ItemSpaceKey,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<Vec<String>> {
        let (select, _, _) = prepare_query(key, query, after, limit)?;
        let explain = ExplainStatement::new().statement(select);
        let backend = self.connection.get_database_backend();
        let ((sql, values), column) = match backend {
            DbBackend::Sqlite => (explain.query_plan().build(SqliteQueryBuilder), "detail"),
            DbBackend::Postgres => (explain.build(PostgresQueryBuilder), "QUERY PLAN"),
            _ => return Err(ItemError::Schema),
        };
        let statement = Statement::from_sql_and_values(backend, sql, values.0);
        let rows = db!(self.connection.query_all_raw(statement))?;
        rows.into_iter()
            .map(|row| row.try_get("", column).map_err(ItemError::from))
            .collect()
    }
}
