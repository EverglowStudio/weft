//! Exact group keys and same-source witnesses; grouping stays inside SQL.
use super::*;

use query_dsl::{BoundPath, Graph, Witness};
fn source(selector: &ItemGroupSelector) -> ItemResult<(&[DateRelationStep], DateSourceOwner)> {
    selector.traversal().ok_or(ItemError::InvalidPage)
}

fn owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    source: (&[DateRelationStep], DateSourceOwner),
    unit_alias: &str,
    enumerate: bool,
    unit_key: &date_queries::UnitKey,
    units_first: bool,
) -> ItemResult<(SelectStatement, Witness)> {
    let mut query = Query::select();
    if enumerate {
        query.from_as("selection_units", Alias::new(unit_alias));
        if units_first {
            // Enumerate admitted units before probing each live owner on SQLite.
            query
                .cross_join(input.table_as(QueryTable::Item, "w_start"))
                .cond_where(
                    Cond::all()
                        .add(input.scope(key, "w_start"))
                        .add(col("w_start", "alive").eq(true))
                        .add(col("w_start", "item_id").eq(col(unit_alias, "unit_id"))),
                );
        } else {
            plan::join_item(
                input,
                &mut query,
                key,
                "w_start",
                col(unit_alias, "unit_id"),
            );
        }
    } else {
        query
            .from(input.table_as(QueryTable::Item, "w_start"))
            .cond_where(input.scope(key, "w_start"))
            .and_where(col("w_start", "alive").eq(true))
            .and_where(col("w_start", "item_id").eq(col(unit_alias, "unit_id")));
    }
    let (steps, owner) = source;
    Graph::new(input, key, false).follow(&mut query, "w_start", steps, "w")?;
    unit_key.pin(&mut query, steps, unit_alias, "w");
    Ok((
        query,
        BoundPath::new("w_start", "w", steps.len()).owner(steps.len(), owner)?,
    ))
}

pub(super) fn constraints(
    input: &QuerySource,
    key: &ItemSpaceKey,
    groups: &[ItemGroupConstraint],
    unit: &str,
) -> ItemResult<Cond> {
    constraints_in(input, key, groups, unit, &date_queries::UnitKey::Item)
}

pub(super) fn constraints_in(
    input: &QuerySource,
    key: &ItemSpaceKey,
    groups: &[ItemGroupConstraint],
    unit: &str,
    unit_key: &date_queries::UnitKey,
) -> ItemResult<Cond> {
    let mut result = Cond::all();
    let mut positive_paths = Vec::new();
    for group in groups
        .iter()
        .filter(|g| !matches!(g.key, ItemGroupKey::Missing))
    {
        let selected = source(&group.selector)?;
        if positive_paths.contains(&selected.0) {
            continue;
        }
        positive_paths.push(selected.0);
        let (mut q, _) = owners(input, key, selected, unit, false, unit_key, false)?;
        q.expr(Expr::val(1));
        qualify(input, &mut q, groups, selected.0, "w", false)?;
        result = result.add(Expr::exists(q));
    }
    for group in groups
        .iter()
        .filter(|g| matches!(g.key, ItemGroupKey::Missing))
    {
        let selected = source(&group.selector)?;
        let (mut q, owner) = owners(input, key, selected, unit, false, unit_key, false)?;
        q.expr(Expr::val(1));
        qualify(input, &mut q, groups, selected.0, "w", true)?;
        q.and_where(owner.group(input, group)?.not());
        result = result.add(Expr::not_exists(q));
    }
    Ok(result)
}

fn qualify(
    input: &QuerySource,
    q: &mut SelectStatement,
    groups: &[ItemGroupConstraint],
    selected: &[DateRelationStep],
    prefix: &str,
    positive_only: bool,
) -> ItemResult<()> {
    let path = BoundPath::new("w_start", prefix, selected.len());
    for group in groups {
        let (steps, owner) = source(&group.selector)?;
        if steps.is_empty() == selected.is_empty()
            && selected.starts_with(steps)
            && !(positive_only && matches!(group.key, ItemGroupKey::Missing))
        {
            q.and_where(path.owner(steps.len(), owner)?.group(input, group)?);
        }
    }
    Ok(())
}
pub(super) fn path_constraints(
    input: &QuerySource,
    q: &mut SelectStatement,
    groups: &[ItemGroupConstraint],
    steps: &[DateRelationStep],
    prefix: &str,
) -> ItemResult<()> {
    qualify(input, q, groups, steps, prefix, false)
}

fn values(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemSelectionScope,
    selector: &ItemGroupSelector,
    backend: DbBackend,
    unit_key: &date_queries::UnitKey,
    units_first: bool,
) -> ItemResult<SelectStatement> {
    // Correlated witnesses become an ordinary join by making u visible in the
    // same SELECT. No lateral join or backend-specific JSON operation is needed.
    // A kind/hash lookup must remain free to start from its selective index.
    // Target enumeration and PostgreSQL retain their existing join plans.
    let units_first = units_first
        && backend == DbBackend::Sqlite
        && matches!(selector, ItemGroupSelector::Property { .. });
    let selected_source = source(selector)?;
    let (mut query, witness) = owners(
        input,
        key,
        selected_source,
        "u",
        true,
        unit_key,
        units_first,
    )?;
    qualify(
        input,
        &mut query,
        &scope.groups,
        selected_source.0,
        "w",
        false,
    )?;
    unit_key.project(&mut query, "u", false);
    query.distinct();
    let owner_ref = witness.owner();
    match selector {
        ItemGroupSelector::Property { path, .. } => {
            let matching = input
                .owner_match("gp", &owner_ref)
                .add(col("gp", "path_id").eq(physical_keys::path_expr(input.space(key), path)?));
            if units_first {
                // Keep the property owner/path probe behind its admitted witness.
                query
                    .cross_join(query_dsl::scalars(input, "gp"))
                    .cond_where(matching);
            } else {
                query.join(
                    JoinType::InnerJoin,
                    query_dsl::scalars(input, "gp"),
                    matching,
                );
            }
            query
                .expr_as(col("gp", "value_kind"), "group_kind")
                .expr_as(col("gp", "value_data"), "group_data")
                .expr_as(Expr::val(witness.name()), "anchor_kind")
                .expr_as(owner_ref.uuid(), "anchor_owner")
                .expr_as(col("gp", "entry_key"), "anchor_entry");
        }
        ItemGroupSelector::Target { .. } => {
            query
                .expr_as(Expr::val("target"), "group_kind")
                .expr_as(owner_ref.uuid(), "group_data")
                .expr_as(Expr::val("target"), "anchor_kind")
                .expr_as(owner_ref.uuid(), "anchor_owner")
                .expr_as(Expr::val(Vec::<u8>::new()), "anchor_entry");
        }
    }
    Ok(query)
}

/// A constant-size projection witness avoids embedding arbitrary scalar bytes
/// in the cursor. The snapshot stamp protects the witness; resume comparisons
/// still use its full value from the same selected relation, never a hash order.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    kind: String,
    owner_kind: Option<String>,
    owner_id: Option<String>,
    entry_id: Option<String>,
}
impl Position {
    pub fn row(row: &QueryResult) -> ItemResult<Self> {
        Ok(Self {
            kind: row.try_get("", "group_kind")?,
            owner_kind: row.try_get("", "anchor_kind")?,
            owner_id: row
                .try_get::<Option<Vec<u8>>>("", "anchor_owner")?
                .map(|bytes| physical_keys::uuid_string(&bytes))
                .transpose()?,
            entry_id: row
                .try_get::<Option<Vec<u8>>>("", "anchor_entry")?
                .map(|bytes| hex(&bytes)),
        })
    }
    fn value(&self) -> ItemResult<Expr> {
        if self.kind == "missing" {
            if self.owner_kind.is_some() || self.owner_id.is_some() || self.entry_id.is_some() {
                return Err(ItemError::InvalidPage);
            }
            return Ok(Expr::val(Vec::<u8>::new()));
        }
        let owner_kind = self.owner_kind.as_deref().ok_or(ItemError::InvalidPage)?;
        let owner_id = self.owner_id.as_deref().ok_or(ItemError::InvalidPage)?;
        let entry = unhex(self.entry_id.as_deref().ok_or(ItemError::InvalidPage)?)?;
        crdt::node_id(owner_id).map_err(|_| ItemError::InvalidPage)?;
        if self.kind == "target" {
            if owner_kind != "target" || !entry.is_empty() {
                return Err(ItemError::InvalidPage);
            }
        } else if !matches!(owner_kind, "item" | "edge")
            || !query_dsl::valid_group_anchor(&self.kind, &entry)
        {
            return Err(ItemError::InvalidPage);
        }
        Ok(Expr::from(
            Query::select()
                .expr(col("anchor", "group_data"))
                .from_as("selection_group_values", "anchor")
                .and_where(col("anchor", "group_kind").eq(&self.kind))
                .and_where(col("anchor", "anchor_kind").eq(owner_kind))
                .and_where(col("anchor", "anchor_owner").eq(physical_keys::uuid_bytes(owner_id)?))
                .and_where(col("anchor", "anchor_entry").eq(entry))
                .limit(1)
                .to_owned(),
        ))
    }
}
pub(super) fn group_key(row: &QueryResult) -> ItemResult<ItemGroupKey> {
    let kind: String = row.try_get("", "group_kind")?;
    let data: Vec<u8> = row.try_get("", "group_data")?;
    Ok(match kind.as_str() {
        "missing" if data.is_empty() => ItemGroupKey::Missing,
        "target" => ItemGroupKey::Target {
            id: physical_keys::uuid_string(&data)?,
        },
        _ => ItemGroupKey::Scalar {
            value: query_dsl::scalar_from_group(&kind, &data)?,
        },
    })
}

pub(in crate::items) fn scalar(kind: &str, data: &[u8]) -> ItemResult<ItemScalar> {
    let value = std::str::from_utf8(data).map_err(|_| ItemError::InvalidPage)?;
    let scalar = match kind {
        "null" if value.is_empty() => ItemScalar::Null,
        "bool" if value == "0" || value == "1" => ItemScalar::Bool(value == "1"),
        "integer" if value.len() == 17 => {
            let value = i128::from_str_radix(value, 16).map_err(|_| ItemError::InvalidPage)?
                - (1_i128 << 63);
            if let Ok(value) = i64::try_from(value) {
                ItemScalar::Integer(value)
            } else {
                ItemScalar::Unsigned(u64::try_from(value).map_err(|_| ItemError::InvalidPage)?)
            }
        }
        "float" if value.len() == 16 => {
            let ordered = u64::from_str_radix(value, 16).map_err(|_| ItemError::InvalidPage)?;
            let bits = if ordered >> 63 == 0 {
                !ordered
            } else {
                ordered ^ (1_u64 << 63)
            };
            ItemScalar::Float(f64::from_bits(bits))
        }
        "string" => ItemScalar::String(value.to_owned()),
        _ => return Err(ItemError::InvalidPage),
    };
    let (canonical_kind, canonical_data) = graph_index::scalar_key(&scalar)?;
    if canonical_kind != kind || canonical_data.as_bytes() != data {
        return Err(ItemError::InvalidPage);
    }
    Ok(scalar)
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the independent query inputs explicit at this private SQL builder."
)]
pub(super) fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    direction: ItemSortDirection,
    after: Option<&Position>,
    backend: DbBackend,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let mut with = plan.with.clone();
    with.cte(plan::cte(
        "selection_group_candidates",
        values(
            input,
            key,
            &plan.scope,
            selector,
            backend,
            &plan.unit_key,
            true,
        )?,
    ));
    with.cte(plan::cte(
        "selection_group_values",
        dated_values(plan, selector)?,
    ));
    let absent = Query::select()
        .expr(Expr::val(1))
        .from_as("selection_group_candidates", "known")
        .cond_where(plan.unit_key.equal("known", "missing_unit"))
        .to_owned();
    let mut missing = Query::select()
        .expr_as(Expr::val("missing"), "group_kind")
        .expr_as(Expr::val(Vec::<u8>::new()), "group_data")
        .from_as("selection_units", "missing_unit")
        .and_where(Expr::exists(absent).not())
        .distinct()
        .to_owned();
    if plan.dynamic_groups {
        let date = plan.date.as_ref().ok_or(ItemError::InvalidPage)?;
        missing.and_where(Expr::exists(date.correlated_at(
            "missing_unit",
            &date_queries::GroupCorrelation {
                selector: selector.clone(),
                value: date_queries::GroupValue::Missing,
            },
        )?));
    }
    let all = Query::select()
        .columns(["group_kind", "group_data"])
        .from("selection_group_values")
        .distinct()
        .union(UnionType::Distinct, missing)
        .to_owned();
    with.cte(plan::cte("selection_groups", all));
    let rank: Expr = Expr::case(col("g", "group_kind").eq("missing"), 1_i32)
        .finally(0_i32)
        .into();
    let mut select = Query::select();
    select
        .columns(["group_kind", "group_data"].map(|column| ("g", column)))
        .from_as("selection_groups", "g")
        .order_by_expr(rank.clone(), Order::Asc)
        .order_by(("g", "group_kind"), direction_sql(direction))
        .order_by_expr(
            query_dsl::float_order(backend, col("g", "group_kind"), col("g", "group_data")),
            direction_sql(direction),
        )
        .order_by(("g", "group_data"), direction_sql(direction))
        .limit(u64::from(limit) + 1);
    // All three scalar subqueries pick the same deterministic witness. They
    // read projection keys only and do not hydrate product labels or count groups.
    for column in ["anchor_kind", "anchor_owner", "anchor_entry"] {
        let witness = Query::select()
            .expr(col("witness", column))
            .from_as("selection_group_values", "witness")
            .and_where(col("witness", "group_kind").eq(col("g", "group_kind")))
            .and_where(col("witness", "group_data").eq(col("g", "group_data")))
            .order_by(("witness", "anchor_kind"), Order::Asc)
            .order_by(("witness", "anchor_owner"), Order::Asc)
            .order_by(("witness", "anchor_entry"), Order::Asc)
            .limit(1)
            .to_owned();
        select.expr_as(Expr::from(witness), Alias::new(column));
    }
    if let Some(after) = after {
        let (value, saved) = if after.kind == "float" {
            (
                query_dsl::float_order(backend, col("g", "group_kind"), col("g", "group_data")),
                query_dsl::float_order(backend, Expr::val("float"), after.value()?),
            )
        } else {
            (col("g", "group_data"), after.value()?)
        };
        let missing = i32::from(after.kind == "missing");
        select.cond_where(
            Cond::any().add(rank.clone().gt(missing)).add(
                Cond::all().add(rank.eq(missing)).add(
                    Cond::any()
                        .add(compare(
                            col("g", "group_kind"),
                            Expr::val(&after.kind),
                            direction,
                        ))
                        .add(
                            Cond::all()
                                .add(col("g", "group_kind").eq(&after.kind))
                                .add(compare(value, saved, direction)),
                        ),
                ),
            ),
        );
    }
    Ok(select.with_cte(with).to_owned())
}

pub(super) async fn lookup(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    kind: &str,
    hash: &str,
) -> ItemResult<ItemGroupLookupResult> {
    let backend = tx.get_database_backend();
    let ItemGroupSelector::Property { path, .. } = selector else {
        return Err(ItemError::InvalidPage);
    };
    let exact = query_dsl::hash_values(tx, input, key, path, kind, &unhex(hash)?).await?;
    let mut values = values(
        input,
        key,
        &plan.scope,
        selector,
        backend,
        &plan.unit_key,
        false,
    )?;
    values
        .and_where(col("gp", "value_kind").eq(kind))
        .and_where(col("gp", "value_data").is_in(exact));
    let mut with = plan.with.clone();
    with.cte(plan::cte("selection_group_candidates", values));
    with.cte(plan::cte(
        "selection_group_values",
        dated_values(plan, selector)?,
    ));
    let result = Query::select()
        .columns(["group_kind", "group_data"])
        .from("selection_group_values")
        .distinct()
        .order_by("group_data", Order::Asc)
        .limit(u64::from(MAX_ITEM_PAGE) + 1)
        .with_cte(with)
        .to_owned();
    graph_queries::require_bindings(backend, &result)?;
    let rows = db!(tx.query_all(&result))?;
    if rows.len() > MAX_ITEM_PAGE as usize {
        return Err(ItemError::Capacity);
    }
    let entries = rows.iter().map(group_key).collect::<ItemResult<_>>()?;
    bounded(ItemGroupLookupResult {
        entries,
        version: input.version().clone(),
    })
}

fn dated_values(plan: &plan::Plan, selector: &ItemGroupSelector) -> ItemResult<SelectStatement> {
    let mut values = Query::select();
    plan.unit_key.project(&mut values, "gc", false);
    values
        .columns(
            [
                "group_kind",
                "group_data",
                "anchor_kind",
                "anchor_owner",
                "anchor_entry",
            ]
            .map(|column| ("gc", column)),
        )
        .from_as("selection_group_candidates", "gc");
    if plan.dynamic_groups {
        let value = match selector {
            ItemGroupSelector::Property { .. } => date_queries::GroupValue::Scalar {
                kind: col("gc", "group_kind"),
                data: col("gc", "group_data"),
            },
            ItemGroupSelector::Target { .. } => date_queries::GroupValue::Target {
                id: col("gc", "anchor_owner"),
            },
        };
        let correlation = date_queries::GroupCorrelation {
            selector: selector.clone(),
            value,
        };
        values.and_where(Expr::exists(
            plan.date
                .as_ref()
                .ok_or(ItemError::InvalidPage)?
                .correlated_at("gc", &correlation)?,
        ));
    }
    Ok(values)
}
