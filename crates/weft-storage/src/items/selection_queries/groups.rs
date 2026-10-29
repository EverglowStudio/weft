//! Exact group keys and same-source witnesses; grouping stays inside SQL.
use super::*;
use sea_orm::sea_query::Func;

fn source(selector: &ItemGroupSelector) -> DateSourceSelector {
    match selector {
        ItemGroupSelector::Property { source, .. } => source.clone(),
        ItemGroupSelector::Target { steps } => DateSourceSelector::Related {
            steps: steps.clone(),
            owner: DateSourceOwner::Target,
        },
    }
}

fn same_path(a: &DateSourceSelector, b: &DateSourceSelector) -> bool {
    match (a, b) {
        (DateSourceSelector::Unit, DateSourceSelector::Unit) => true,
        (
            DateSourceSelector::Related { steps: a, .. },
            DateSourceSelector::Related { steps: b, .. },
        ) => a == b,
        _ => false,
    }
}

fn witness_owner(source: &DateSourceSelector) -> ItemResult<(&'static str, String)> {
    Ok(match source {
        DateSourceSelector::Unit => ("item", "w_start".into()),
        DateSourceSelector::Related { steps, owner } => {
            let index = steps.len() - 1;
            match owner {
                DateSourceOwner::Edge => ("edge", format!("w_e{index}")),
                DateSourceOwner::Target => ("item", format!("w_t{index}")),
            }
        }
        _ => return Err(ItemError::InvalidPage),
    })
}

fn owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    source: &DateSourceSelector,
    unit_alias: &str,
    enumerate: bool,
    unit_key: &date_queries::UnitKey,
    units_first: bool,
) -> ItemResult<(SelectStatement, &'static str, String)> {
    let mut query = Query::select();
    if enumerate {
        query.from_as(Alias::new("selection_units"), Alias::new(unit_alias));
        if units_first {
            // Enumerate admitted units before probing each live owner on SQLite.
            // The text cast keeps UUID equality from propagating back into units.
            query
                .cross_join(input.table_as(QueryTable::Item, "w_start"))
                .cond_where(
                    Cond::all()
                        .add(col("w_start", "app_id").eq(&key.app_id))
                        .add(col("w_start", "workspace_id").eq(&key.workspace_id))
                        .add(col("w_start", "alive").eq(true))
                        .add(
                            col("w_start", "item_id")
                                .eq(col(unit_alias, "unit_id").cast_as(Alias::new("text"))),
                        ),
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
            .and_where(col("w_start", "app_id").eq(&key.app_id))
            .and_where(col("w_start", "workspace_id").eq(&key.workspace_id))
            .and_where(col("w_start", "alive").eq(true))
            .and_where(col("w_start", "item_id").eq(col(unit_alias, "unit_id")));
    }
    let (kind, owner) = match source {
        DateSourceSelector::Unit => ("item", "w_start".to_string()),
        DateSourceSelector::Related { steps, owner } => {
            let (target, edge) = plan::follow(input, &mut query, key, "w_start", steps, "w")?;
            unit_key.pin(&mut query, steps, unit_alias, "w");
            match owner {
                DateSourceOwner::Edge => ("edge", edge),
                DateSourceOwner::Target => ("item", target),
            }
        }
        _ => return Err(ItemError::InvalidPage),
    };
    Ok((query, kind, owner))
}

fn property(
    input: &QuerySource,
    kind: &str,
    owner: &str,
    path: &[String],
) -> ItemResult<SelectStatement> {
    let id = if kind == "item" { "item_id" } else { "edge_id" };
    Ok(Query::select()
        .from(input.table_as(QueryTable::Property, "p"))
        .and_where(col("p", "app_id").eq(col(owner, "app_id")))
        .and_where(col("p", "workspace_id").eq(col(owner, "workspace_id")))
        .and_where(col("p", "owner_kind").eq(kind))
        .and_where(col("p", "owner_id").eq(col(owner, id)))
        .and_where(col("p", "path_key").eq(graph_index::path_key(path)?))
        .and_where(
            col("p", "path").eq(serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?),
        )
        .to_owned())
}

fn condition(
    input: &QuerySource,
    group: &ItemGroupConstraint,
    kind: &str,
    owner: &str,
) -> ItemResult<Expr> {
    match (&group.selector, &group.key) {
        (ItemGroupSelector::Property { path, .. }, key) => {
            let mut query = property(input, kind, owner, path)?;
            query.expr(Expr::val(1));
            match key {
                ItemGroupKey::Scalar { value } => {
                    let (value_kind, data) = graph_index::scalar_key(value)?;
                    query
                        .and_where(col("p", "value_kind").eq(value_kind))
                        .and_where(col("p", "value_hash").eq(graph_index::value_hash(&data)))
                        .and_where(col("p", "value_data").eq(data.into_bytes()));
                    Ok(Expr::exists(query))
                }
                ItemGroupKey::Missing => Ok(Expr::exists(query).not()),
                _ => Err(ItemError::InvalidPage),
            }
        }
        (ItemGroupSelector::Target { .. }, ItemGroupKey::Target { id }) => {
            Ok(col(owner, "item_id").eq(id))
        }
        (ItemGroupSelector::Target { .. }, ItemGroupKey::Missing) => Ok(Expr::val(false)),
        _ => Err(ItemError::InvalidPage),
    }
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
    for (index, group) in groups.iter().enumerate() {
        let source = source(&group.selector);
        if groups[..index]
            .iter()
            .any(|g| same_path(&self::source(&g.selector), &source))
        {
            continue;
        }
        if groups.iter().any(|g| {
            same_path(&self::source(&g.selector), &source)
                && !matches!(g.key, ItemGroupKey::Missing)
        }) {
            let (mut query, _, _) = owners(input, key, &source, unit, false, unit_key, false)?;
            query.expr(Expr::val(1));
            // A longer witness also owns every selected prefix. Otherwise a
            // unit could satisfy its parent group on one branch and its child
            // group on another, unlike enumeration and terminal assertions.
            source_constraints(input, &mut query, groups, &source)?;
            result = result.add(Expr::exists(query));
        }
    }
    let positive: Vec<_> = groups
        .iter()
        .filter(|g| !matches!(g.key, ItemGroupKey::Missing))
        .cloned()
        .collect();
    for group in groups
        .iter()
        .filter(|g| matches!(g.key, ItemGroupKey::Missing))
    {
        let source = source(&group.selector);
        let (mut known, kind, owner) = owners(input, key, &source, unit, false, unit_key, false)?;
        known.expr(Expr::val(1));
        // Missing is absence of any known value among sources selected by the
        // positive path/prefix conditions. A second missing owner cannot hide
        // a known value, including explicit null, from that same source set.
        source_constraints(input, &mut known, &positive, &source)?;
        known.and_where(condition(input, group, kind, &owner)?.not());
        result = result.add(Expr::exists(known).not());
    }
    Ok(result)
}

fn source_constraints(
    input: &QuerySource,
    query: &mut SelectStatement,
    groups: &[ItemGroupConstraint],
    selected: &DateSourceSelector,
) -> ItemResult<()> {
    match selected {
        DateSourceSelector::Related { steps, .. } => {
            path_constraints(input, query, groups, steps, "w")
        }
        DateSourceSelector::Unit => {
            for group in groups {
                if same_path(&source(&group.selector), selected) {
                    let (kind, owner) = witness_owner(selected)?;
                    query.and_where(condition(input, group, kind, &owner)?);
                }
            }
            Ok(())
        }
        _ => Err(ItemError::InvalidPage),
    }
}

/// A selected owner on this traversal must be witnessed by this same path.
pub(super) fn path_constraints(
    input: &QuerySource,
    query: &mut SelectStatement,
    groups: &[ItemGroupConstraint],
    steps: &[DateRelationStep],
    prefix: &str,
) -> ItemResult<()> {
    for group in groups {
        let DateSourceSelector::Related {
            steps: source_steps,
            owner,
        } = source(&group.selector)
        else {
            continue;
        };
        if steps.starts_with(&source_steps) {
            let index = source_steps.len() - 1;
            let (kind, alias) = match owner {
                DateSourceOwner::Edge => ("edge", format!("{prefix}_e{index}")),
                DateSourceOwner::Target => ("item", format!("{prefix}_t{index}")),
            };
            query.and_where(condition(input, group, kind, &alias)?);
        }
    }
    Ok(())
}

fn text_bytes(value: Expr, backend: DbBackend) -> ItemResult<Expr> {
    Ok(match backend {
        DbBackend::Sqlite => value.cast_as(Alias::new("blob")),
        DbBackend::Postgres => Func::cust(Alias::new("convert_to"))
            .args([value, Expr::val("UTF8")])
            .into(),
        _ => return Err(ItemError::Schema),
    })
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
    let selected_source = source(selector);
    let (mut query, kind, owner) = owners(
        input,
        key,
        &selected_source,
        "u",
        true,
        unit_key,
        units_first,
    )?;
    if let DateSourceSelector::Related { steps, .. } = &selected_source {
        path_constraints(input, &mut query, &scope.groups, steps, "w")?;
    }
    unit_key.project(&mut query, "u", false);
    query.distinct();
    for group in &scope.groups {
        if matches!(selected_source, DateSourceSelector::Unit)
            && same_path(&source(&group.selector), &selected_source)
        {
            let (kind, owner) = witness_owner(&source(&group.selector))?;
            query.and_where(condition(input, group, kind, &owner)?);
        }
    }
    match selector {
        ItemGroupSelector::Property { path, .. } => {
            let id = if kind == "item" { "item_id" } else { "edge_id" };
            let owner_id = if units_first {
                col(&owner, id).cast_as(Alias::new("text"))
            } else {
                col(&owner, id)
            };
            let matching = Cond::all()
                .add(col("gp", "app_id").eq(col(&owner, "app_id")))
                .add(col("gp", "workspace_id").eq(col(&owner, "workspace_id")))
                .add(col("gp", "owner_kind").eq(kind))
                .add(col("gp", "owner_id").eq(owner_id))
                .add(col("gp", "path_key").eq(graph_index::path_key(path)?))
                .add(
                    col("gp", "path")
                        .eq(serde_json::to_string(path).map_err(|_| ItemError::InvalidPage)?),
                );
            if units_first {
                // Keep the property owner/path probe behind its admitted witness.
                query
                    .cross_join(input.table_as(QueryTable::Property, "gp"))
                    .cond_where(matching);
            } else {
                query.join(
                    JoinType::InnerJoin,
                    input.table_as(QueryTable::Property, "gp"),
                    matching,
                );
            }
            query
                .expr_as(col("gp", "value_kind"), Alias::new("group_kind"))
                .expr_as(col("gp", "value_data"), Alias::new("group_data"))
                .expr_as(col("gp", "value_hash"), Alias::new("group_hash"))
                .expr_as(col("gp", "owner_kind"), Alias::new("anchor_kind"))
                .expr_as(col("gp", "owner_id"), Alias::new("anchor_owner"))
                .expr_as(col("gp", "entry_id"), Alias::new("anchor_entry"));
        }
        ItemGroupSelector::Target { .. } => {
            query
                .expr_as(Expr::val("target"), Alias::new("group_kind"))
                .expr_as(
                    text_bytes(col(&owner, "item_id"), backend)?,
                    Alias::new("group_data"),
                )
                .expr_as(Expr::val("target"), Alias::new("anchor_kind"))
                .expr_as(Expr::val(Vec::<u8>::new()), Alias::new("group_hash"))
                .expr_as(col(&owner, "item_id"), Alias::new("anchor_owner"))
                .expr_as(Expr::val(Vec::<u8>::new()), Alias::new("anchor_entry"));
        }
    }
    Ok(query)
}

pub(super) struct Key {
    kind: String,
    data: String,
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
            owner_id: row.try_get("", "anchor_owner")?,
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
        } else if !matches!(
            self.kind.as_str(),
            "null" | "bool" | "integer" | "float" | "string"
        ) || !matches!(owner_kind, "item" | "edge")
            || entry.len() != 32
        {
            return Err(ItemError::InvalidPage);
        }
        Ok(Expr::from(
            Query::select()
                .expr(col("anchor", "group_data"))
                .from_as(Alias::new("selection_group_values"), Alias::new("anchor"))
                .and_where(col("anchor", "group_kind").eq(&self.kind))
                .and_where(col("anchor", "anchor_kind").eq(owner_kind))
                .and_where(col("anchor", "anchor_owner").eq(owner_id))
                .and_where(col("anchor", "anchor_entry").eq(entry))
                .limit(1)
                .to_owned(),
        ))
    }
}
impl Key {
    pub fn row(row: &QueryResult) -> ItemResult<Self> {
        Ok(Self {
            kind: row.try_get("", "group_kind")?,
            data: hex(&row.try_get::<Vec<u8>>("", "group_data")?),
        })
    }
    pub fn value(&self) -> ItemResult<ItemGroupKey> {
        let data = unhex(&self.data)?;
        match self.kind.as_str() {
            "missing" if data.is_empty() => Ok(ItemGroupKey::Missing),
            "target" => {
                let id = String::from_utf8(data).map_err(|_| ItemError::InvalidPage)?;
                crdt::node_id(&id).map_err(|_| ItemError::InvalidPage)?;
                Ok(ItemGroupKey::Target { id })
            }
            kind => Ok(ItemGroupKey::Scalar {
                value: scalar(kind, &data)?,
            }),
        }
    }
}

pub(super) fn scalar(kind: &str, data: &[u8]) -> ItemResult<ItemScalar> {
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
        .from_as(
            Alias::new("selection_group_candidates"),
            Alias::new("known"),
        )
        .cond_where(plan.unit_key.equal("known", "missing_unit"))
        .to_owned();
    let mut missing = Query::select()
        .expr_as(Expr::val("missing"), Alias::new("group_kind"))
        .expr_as(Expr::val(Vec::<u8>::new()), Alias::new("group_data"))
        .from_as(Alias::new("selection_units"), Alias::new("missing_unit"))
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
        .columns([Alias::new("group_kind"), Alias::new("group_data")])
        .from(Alias::new("selection_group_values"))
        .distinct()
        .union(UnionType::Distinct, missing)
        .to_owned();
    with.cte(plan::cte("selection_groups", all));
    let rank: Expr = Expr::case(col("g", "group_kind").eq("missing"), 1_i32)
        .finally(0_i32)
        .into();
    let mut select = Query::select();
    select
        .columns(["group_kind", "group_data"].map(|c| (Alias::new("g"), Alias::new(c))))
        .from_as(Alias::new("selection_groups"), Alias::new("g"))
        .order_by_expr(rank.clone(), Order::Asc)
        .order_by(
            (Alias::new("g"), Alias::new("group_kind")),
            direction_sql(direction),
        )
        .order_by(
            (Alias::new("g"), Alias::new("group_data")),
            direction_sql(direction),
        )
        .limit(u64::from(limit) + 1);
    // All three scalar subqueries pick the same deterministic witness. They
    // read projection keys only and do not hydrate product labels or count groups.
    for column in ["anchor_kind", "anchor_owner", "anchor_entry"] {
        let witness = Query::select()
            .expr(col("witness", column))
            .from_as(Alias::new("selection_group_values"), Alias::new("witness"))
            .and_where(col("witness", "group_kind").eq(col("g", "group_kind")))
            .and_where(col("witness", "group_data").eq(col("g", "group_data")))
            .order_by(
                (Alias::new("witness"), Alias::new("anchor_kind")),
                Order::Asc,
            )
            .order_by(
                (Alias::new("witness"), Alias::new("anchor_owner")),
                Order::Asc,
            )
            .order_by(
                (Alias::new("witness"), Alias::new("anchor_entry")),
                Order::Asc,
            )
            .limit(1)
            .to_owned();
        select.expr_as(Expr::from(witness), Alias::new(column));
    }
    if let Some(after) = after {
        let saved = after.value()?;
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
                                .add(compare(col("g", "group_data"), saved, direction)),
                        ),
                ),
            ),
        );
    }
    Ok(select.with_cte(with).to_owned())
}

pub(super) fn lookup(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    kind: &str,
    hash: Vec<u8>,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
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
        .and_where(col("gp", "value_hash").eq(hash));
    let mut with = plan.with.clone();
    with.cte(plan::cte("selection_group_candidates", values));
    with.cte(plan::cte(
        "selection_group_values",
        dated_values(plan, selector)?,
    ));
    let result = Query::select()
        .columns([Alias::new("group_kind"), Alias::new("group_data")])
        .from(Alias::new("selection_group_values"))
        .distinct()
        .order_by(Alias::new("group_data"), Order::Asc)
        .limit(u64::from(MAX_ITEM_PAGE) + 1)
        .with_cte(with)
        .to_owned();
    Ok(result)
}

fn dated_values(plan: &plan::Plan, selector: &ItemGroupSelector) -> ItemResult<SelectStatement> {
    let mut values = Query::select();
    plan.unit_key.project(&mut values, "gc", false);
    values
        .columns(
            [
                "group_kind",
                "group_data",
                "group_hash",
                "anchor_kind",
                "anchor_owner",
                "anchor_entry",
            ]
            .map(|c| (Alias::new("gc"), Alias::new(c))),
        )
        .from_as(Alias::new("selection_group_candidates"), Alias::new("gc"));
    if plan.dynamic_groups {
        let value = match selector {
            ItemGroupSelector::Property { .. } => date_queries::GroupValue::Scalar {
                kind: col("gc", "group_kind"),
                hash: col("gc", "group_hash"),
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
