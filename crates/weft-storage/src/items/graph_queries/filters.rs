//! Exact owner-scoped type/property predicates and indexed equality candidates.
use super::*;

fn owner_query(
    input: &QuerySource,
    table: QueryTable,
    alias: &str,
    owner_kind: &str,
    owner_alias: &str,
) -> SelectStatement {
    let id = if owner_kind == "item" {
        "item_id"
    } else {
        "edge_id"
    };
    Query::select()
        .expr(Expr::val(1))
        .from(input.table_as(table, alias))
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

/// Every leaf returns a two-valued EXISTS condition, so NOT includes missing
/// fields rather than inheriting SQL NULL's three-valued comparison semantics.
pub(super) fn condition(
    input: &QuerySource,
    filter: &ItemFilter,
    owner_kind: &str,
    owner_alias: &str,
) -> ItemResult<Cond> {
    if filter.types.is_empty() && filter.properties.is_empty() {
        return Ok(Cond::all().add(Expr::val(true)));
    }
    let mut condition = Cond::all();
    for type_id in &filter.types {
        let mut exists = owner_query(input, QueryTable::Type, "ft", owner_kind, owner_alias);
        exists.and_where(col("ft", "type_id").eq(type_id));
        condition = condition.add(Expr::exists(exists));
    }
    for property in &filter.properties {
        let mut exists = owner_query(input, QueryTable::Property, "fp", owner_kind, owner_alias);
        exists.cond_where(property_condition("fp", property, false)?);
        condition = condition.add(Expr::exists(exists));
    }
    Ok(condition)
}

pub(super) fn presence(
    input: &QuerySource,
    property: &str,
    state: ItemPropertyState,
    owner_kind: &str,
    owner_alias: &str,
) -> Expr {
    let mut exists = owner_query(
        input,
        QueryTable::Presence,
        "presence",
        owner_kind,
        owner_alias,
    );
    exists.and_where(col("presence", "property_name").eq(property));
    match state {
        ItemPropertyState::Present => Expr::exists(exists),
        ItemPropertyState::Missing => Expr::exists(exists).not(),
    }
}

/// Keep the selected equality's exact index with its owning filter so the
/// bounded probe and the SQL driver cannot choose different Eq properties.
#[derive(Clone, Copy)]
pub(super) struct Candidate<'a> {
    pub filter: &'a ItemFilter,
    property_index: Option<usize>,
}

/// Only a positive conjunct can drive the query. Never descend into Or, Not,
/// Exists targets or selected-edge predicates.
pub(super) fn equality_candidate(predicate: &ItemPredicate) -> Option<Candidate<'_>> {
    match predicate {
        ItemPredicate::Filter { filter } => filter
            .properties
            .iter()
            .position(|p| p.operator == ItemPropertyOperator::Eq)
            .map(|index| Candidate {
                filter,
                property_index: Some(index),
            }),
        ItemPredicate::And { predicates } => predicates.iter().find_map(equality_candidate),
        _ => None,
    }
}

pub(super) fn candidate<'a>(
    predicate: &'a ItemPredicate,
    order: &[ItemQueryOrder],
) -> Option<Candidate<'a>> {
    if matches!(order.first(), Some(ItemQueryOrder::Title { .. })) {
        return None;
    }
    fn typed(predicate: &ItemPredicate) -> Option<Candidate<'_>> {
        match predicate {
            ItemPredicate::Filter { filter } if !filter.types.is_empty() => Some(Candidate {
                filter,
                property_index: None,
            }),
            ItemPredicate::And { predicates } => predicates.iter().find_map(typed),
            _ => None,
        }
    }
    // Wide Title equality retains its order index. A separately probed small
    // equality may override this policy with the exact selected Candidate.
    equality_candidate(predicate).or_else(|| {
        if order.is_empty() {
            typed(predicate)
        } else {
            None
        }
    })
}

/// Return one scalar count from at most 4097 exact property index matches.
/// No candidate IDs are loaded into Rust; count only this selected equality,
/// independently of other filters, liveness, or a later page boundary.
pub(super) async fn small_equality(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    candidate: Candidate<'_>,
) -> ItemResult<bool> {
    let Some(index) = candidate.property_index else {
        return Ok(false);
    };
    let property = &candidate.filter.properties[index];
    let mut limited = Query::select();
    limited
        .expr(Expr::val(1))
        .from(input.table_as(QueryTable::Property, "bounded_property"))
        .and_where(col("bounded_property", "app_id").eq(&key.app_id))
        .and_where(col("bounded_property", "workspace_id").eq(&key.workspace_id))
        .and_where(col("bounded_property", "owner_kind").eq("item"))
        .cond_where(property_condition("bounded_property", property, true)?)
        .limit(4097);
    let count = Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("matches"))
        .from_subquery(limited, Alias::new("bounded_candidates"))
        .to_owned();
    require_bindings(tx.get_database_backend(), &count)?;
    let row = db!(tx.query_one(&count))?.ok_or(ItemError::Schema)?;
    Ok(row.try_get::<i64>("", "matches")? <= 4096)
}

pub(super) fn apply_candidate(
    input: &QuerySource,
    query: &mut SelectStatement,
    candidate: Candidate<'_>,
    key: &ItemSpaceKey,
) -> ItemResult<()> {
    let filter = candidate.filter;
    let types = &filter.types;
    let property_candidate = candidate.property_index;
    let type_candidate = if property_candidate.is_none() {
        types.first()
    } else {
        None
    };
    let table = if property_candidate.is_some() {
        QueryTable::Property
    } else if type_candidate.is_some() {
        QueryTable::Type
    } else {
        return Err(ItemError::InvalidPage);
    };
    // Equality rows are deduplicated by (owner, path, kind, value) during
    // projection; type membership is unique per owner. Neither needs DISTINCT
    // or an IN list. Default order seeks this owner-ID stream; explicit orders
    // still sort all matching candidates and seek their complete sort keys.
    // CROSS JOIN keeps this driver first on SQLite; PostgreSQL can cost the join.
    query
        .from_clear()
        .from(input.table_as(table, "candidate"))
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .and_where(col("candidate", "app_id").eq(&key.app_id))
        .and_where(col("candidate", "workspace_id").eq(&key.workspace_id))
        .and_where(col("candidate", "owner_kind").eq("item"))
        // Keep the resume range on the driving index. A bare column equality
        // lets SQLite propagate it to i.item_id and choose an inner range scan.
        // UUIDs are stored as text on both backends; this value-preserving cast
        // makes the Item equality depend on the current candidate expression.
        .and_where(col("i", "item_id").eq(col("candidate", "owner_id").cast_as(Alias::new("text"))))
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
    for type_id in types {
        if Some(type_id) == type_candidate {
            continue;
        }
        let mut exists = owner_query(input, QueryTable::Type, "ft", "item", "i");
        exists.and_where(col("ft", "type_id").eq(type_id));
        query.and_where(Expr::exists(exists));
    }
    for (index, property) in filter.properties.iter().enumerate() {
        if Some(index) == property_candidate {
            continue;
        }
        let mut exists = owner_query(input, QueryTable::Property, "fp", "item", "i");
        exists.cond_where(property_condition("fp", property, false)?);
        query.and_where(Expr::exists(exists));
    }
    Ok(())
}
