//! Exact owner-scoped type/property predicates and indexed equality candidates.
use super::*;
use sea_orm::sea_query::IntoTableRef;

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

pub(super) fn apply_filter(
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
