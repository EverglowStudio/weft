//! Exact group keys and same-source witnesses; grouping stays inside SQL.
use super::*;
use sea_orm::sea_query::{OverStatement, WindowStatement};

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
    let graph = Graph::new(input, key, units_first);
    let id = col(unit_alias, "unit_id");
    let mut query = if enumerate {
        let mut q = rows("selection_units", unit_alias);
        graph.item(&mut q, "w_start", "item_id", id);
        q
    } else {
        graph
            .rows(QueryTable::Item, "w_start")
            .and_where(col("w_start", "item_id").eq(id))
            .take()
    };
    let (steps, owner) = source;
    // Keep `w_start` ahead of `weft_item_edge` on SQLite for both correlated
    // unit constraints (`!enumerate`) and `units_first` group enumeration so
    // the planner seeks each selected unit's adjacency index instead of
    // scanning all edges for the relation.
    Graph::new(
        input,
        key,
        (units_first || !enumerate) && input.backend() == DbBackend::Sqlite,
    )
    .follow(&mut query, "w_start", steps, "w")?;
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
    group_conditions(input, groups, |_, (steps, owner)| {
        let (mut query, _) = owners(input, key, (steps, owner), unit, false, unit_key, false)?;
        query.expr(Expr::val(1));
        Ok((query, BoundPath::new("w_start", "w", steps.len()), None))
    })
}

/// An independent constraint uses its complete normalized selector. A Source
/// witness can pin a common physical prefix; its predicates are re-applied on
/// those actual edges. Missing is absence among the same positive witnesses.
pub(in crate::items) fn group_conditions<'a>(
    input: &QuerySource,
    groups: &'a [ItemGroupConstraint],
    bind: impl Fn(
        usize,
        (&'a [DateRelationStep], DateSourceOwner),
    ) -> ItemResult<(SelectStatement, BoundPath, Option<Graph<'a>>)>,
) -> ItemResult<Cond> {
    let mut result = Cond::all();
    let mut seen = Vec::new();
    for (index, group) in groups.iter().enumerate() {
        let (steps, owner) = source(&group.selector)?;
        let missing = matches!(group.key, ItemGroupKey::Missing);
        if !missing && seen.contains(&steps) {
            continue;
        }
        let (mut q, path, shared) = bind(index, (steps, owner))?;
        apply_prefixes(input, &mut q, groups, steps, &path, shared, missing)?;
        if missing {
            q.and_where(path.owner(steps.len(), owner)?.group(input, group)?.not());
            result = result.add(Expr::not_exists(q));
        } else {
            seen.push(steps);
            result = result.add(Expr::exists(q));
        }
    }
    Ok(result)
}

fn apply_prefixes(
    input: &QuerySource,
    q: &mut SelectStatement,
    groups: &[ItemGroupConstraint],
    steps: &[DateRelationStep],
    path: &BoundPath,
    shared: Option<Graph<'_>>,
    positive_only: bool,
) -> ItemResult<()> {
    for group in groups {
        let (prefix, owner) = source(&group.selector)?;
        let matches = if shared.is_some() {
            query_dsl::common_prefix(steps, prefix) == prefix.len()
        } else {
            steps.starts_with(prefix)
        };
        if !matches
            || steps.is_empty() != prefix.is_empty()
            || (positive_only && matches!(group.key, ItemGroupKey::Missing))
        {
            continue;
        }
        if let Some(graph) = shared {
            path.qualify(graph, q, prefix)?;
        }
        q.and_where(path.owner(prefix.len(), owner)?.group(input, group)?);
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
    let path = BoundPath::new("w_start", prefix, steps.len());
    apply_prefixes(input, q, groups, steps, &path, None, false)
}

fn reverse_property_candidates(
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    first_page: Option<(ItemSortDirection, u32)>,
) -> ItemResult<Option<(SelectStatement, SelectStatement)>> {
    let (input, key, unit_key) = (&plan.input, &plan.key, &plan.unit_key);
    let Some(target_driver) = &plan.reverse_group_driver else {
        return Ok(None);
    };
    if !matches!(unit_key, date_queries::UnitKey::Item)
        || !plan.scope.groups.is_empty()
        || graph_queries::predicates::has_ids(&plan.scope.unit_predicate)
    {
        return Ok(None);
    }
    let ItemSelection::Query { query: matching } = &plan.scope.selection else {
        return Ok(None);
    };
    if !matches!(matching.scope, ItemQueryScope::All)
        || graph_queries::predicates::has_ids(&matching.predicate)
    {
        return Ok(None);
    }
    let ItemGroupSelector::Property {
        source:
            DateSourceSelector::Related {
                steps,
                owner: DateSourceOwner::Target,
            },
        path,
    } = selector
    else {
        return Ok(None);
    };
    if steps.is_empty() {
        return Ok(None);
    }
    let mut owners = Query::select();
    let (targets, window) = match target_driver {
        plan::GroupDriver::Targets(query) => (query, None),
        plan::GroupDriver::StringRange(query) => (query, first_page),
    };
    owners.from_subquery(targets.clone(), "step_target");
    let graph = Graph::new(input, key, input.backend() == DbBackend::Sqlite);
    let unit_key_expr = graph.reverse_key(
        &mut owners,
        steps,
        "w",
        query_dsl::ReverseFrom::Owner(DateSourceOwner::Target, col("step_target", "local_id")),
    )?;
    graph.item(&mut owners, "w_start", "local_id", unit_key_expr);
    owners.cond_where(query_dsl::item_matches(input, key, matching, "w_start")?);
    if !plan::is_trivial_predicate(&plan.scope.unit_predicate) {
        owners.cond_where(graph.predicate("w_start", &plan.scope.unit_predicate)?);
    }
    let witness =
        BoundPath::new("w_start", "w", steps.len()).owner(steps.len(), DateSourceOwner::Target)?;
    let owner_ref = witness.owner();
    if let Some((direction, limit)) = window {
        // Each qualifying prefix proves at least one distinct group. Keep
        // whole prefixes (including all suffixes and competing witnesses).
        // If truncated, the extra group also puts Missing beyond this page.
        // A cursor needs its previous witness, so only bound a fresh range.
        let mut prefixes = owners.clone();
        prefixes
            .column(("step_target", "value_key"))
            .distinct()
            .order_by(("step_target", "value_key"), direction.sql_order())
            .limit(u64::from(limit) + 1);
        // The range is on the single-valued group property itself. Use its
        // row directly, without re-reading every EAV table for these owners.
        let (kind, data, anchor) =
            query_dsl::tuple_data(input.backend(), QueryTable::String, "step_target");
        owners
            .and_where(
                col("step_target", "value_key").in_subquery(
                    Query::select()
                        .column("value_key")
                        .from("selection_group_owners")
                        .take(),
                ),
            )
            .expr_as(col("w_start", "item_id"), "unit_id")
            .expr_as(kind, "group_kind")
            .expr_as(data, "group_data")
            .expr_as(Expr::Constant(witness.name().into()), "anchor_kind")
            .expr_as(owner_ref.uuid(), "anchor_owner")
            .expr_as(anchor, "anchor_entry");
        return Ok(Some((prefixes, owners)));
    }
    owners
        .expr_as(col("w_start", "item_id"), "unit_id")
        .expr_as(owner_ref.space(), "owner_space")
        .expr_as(owner_ref.key(), "owner_key")
        .expr_as(owner_ref.uuid(), "owner_uuid")
        .distinct();
    Ok(Some((owners, property_candidates(input, key, path)?)))
}

fn unit_property_candidates(
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
) -> ItemResult<Option<(SelectStatement, SelectStatement)>> {
    let ItemGroupSelector::Property {
        source: DateSourceSelector::Unit,
        path,
    } = selector
    else {
        return Ok(None);
    };
    if plan.input.backend() != DbBackend::Sqlite
        || !matches!(plan.unit_key, date_queries::UnitKey::Item)
        || !matches!(plan.scope.selection, ItemSelection::Query { .. })
        || !plan.scope.groups.is_empty()
    {
        return Ok(None);
    }
    // constrain_units already resolved each live item's local key and UUID.
    let owners = rows("selection_units", "u")
        .column(("u", "unit_id"))
        .expr_as(plan.input.dictionary_space(&plan.key), "owner_space")
        .expr_as(col("u", "unit_key"), "owner_key")
        .expr_as(col("u", "unit_id"), "owner_uuid")
        .take();
    Ok(Some((
        owners,
        property_candidates(&plan.input, &plan.key, path)?,
    )))
}

fn property_candidates(
    input: &QuerySource,
    key: &ItemSpaceKey,
    path: &[String],
) -> ItemResult<SelectStatement> {
    // Drive the three physical EAV tables by owner index from the
    // materialized owner set so SQLite never materializes the entire path slice.
    let path_id = physical_keys::path_expr(input.dictionary_space(key), path)?;
    let owner = query_source::OwnerRef::projected(
        physical_keys::OwnerKind::Item,
        col("o", "owner_space"),
        col("o", "owner_key"),
        col("o", "owner_uuid"),
    );
    let mut union: Option<SelectStatement> = None;
    for table in eav::TABLES {
        let (kind, data, anchor) = query_dsl::tuple_data(input.backend(), table, "v");
        let mut arm = Query::select();
        arm.from_as("selection_group_owners", "o")
            .cross_join(input.table_as(table, "v"))
            .cond_where(input.scalar_owner_match("v", &owner))
            .and_where(col("v", "path_id").eq(path_id.clone()))
            .column(("o", "unit_id"))
            .expr_as(kind, "group_kind")
            .expr_as(data, "group_data")
            .expr_as(Expr::Constant("item".into()), "anchor_kind")
            .expr_as(owner.uuid(), "anchor_owner")
            .expr_as(anchor, "anchor_entry");
        match &mut union {
            Some(first) => {
                first.union(UnionType::All, arm);
            }
            None => union = Some(arm),
        }
    }
    union.ok_or(ItemError::Schema)
}

fn values(
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    units_first: bool,
) -> ItemResult<SelectStatement> {
    // Correlated witnesses become an ordinary join by making u visible in the
    // same SELECT. No lateral join or backend-specific JSON operation is needed.
    // A kind/hash lookup (`units_first == false`) remains free to start from
    // its selective index, while group enumeration drives from materialized
    // `selection_units` on SQLite for both Property and Target selectors.
    let (input, key, unit_key) = (&plan.input, &plan.key, &plan.unit_key);
    let units_first = units_first && input.backend() == DbBackend::Sqlite;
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
    path_constraints(
        input,
        &mut query,
        &plan.scope.groups,
        selected_source.0,
        "w",
    )?;
    unit_key.project(&mut query, "u", false);
    query.distinct();
    let owner_ref = witness.owner();
    match selector {
        ItemGroupSelector::Property { path, .. } => {
            let matching = input
                .owner_match("gp", &owner_ref)
                .add(col("gp", "path_id").eq(physical_keys::path_expr(input.space(key), path)?));
            plan.graph(units_first).join_relation(
                &mut query,
                query_dsl::scalars(input, "gp"),
                matching,
            );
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
            value: scalar(&kind, &data)?,
        },
    })
}

pub(in crate::items) fn scalar(kind: &str, data: &[u8]) -> ItemResult<ItemScalar> {
    let invalid = if kind == "float" {
        ItemError::Schema
    } else {
        ItemError::InvalidPage
    };
    let value = std::str::from_utf8(data).map_err(|_| invalid)?;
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
        "float" => {
            return value
                .parse::<f64>()
                .ok()
                .filter(|n| n.is_finite())
                .map(ItemScalar::Float)
                .ok_or(ItemError::Schema);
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
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    direction: ItemSortDirection,
    after: Option<&Position>,
    limit: u32,
) -> ItemResult<SelectStatement> {
    if let Some(candidates) = reverse_property_candidates(
        plan,
        selector,
        after.is_none().then_some((direction, limit)),
    )?
    .or(unit_property_candidates(plan, selector)?)
    {
        let statement = build_select(plan, selector, direction, after, limit, Some(candidates))?;
        // Budget the complete composed query (including `selection_units` read by
        // the missing-group probe and any cursor witness) before selecting an owner driver.
        if graph_queries::require_bindings(plan.input.backend(), &statement).is_ok() {
            return Ok(statement);
        }
        if plan.reverse_group_driver.is_none() {
            return build_select(plan, selector, direction, after, limit, None);
        }
        // Reverse plans left selection_units unmaterialized for the missing probe.
        let forward =
            plan::Plan::for_groups_materialized(&plan.input, &plan.key, &plan.scope, selector)?;
        return build_select(&forward, selector, direction, after, limit, None);
    }
    build_select(plan, selector, direction, after, limit, None)
}

fn build_select(
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    direction: ItemSortDirection,
    after: Option<&Position>,
    limit: u32,
    owner_candidates: Option<(SelectStatement, SelectStatement)>,
) -> ItemResult<SelectStatement> {
    let backend = plan.input.backend();
    let mut with = plan.with.clone();
    if let Some((owners_cte, candidates)) = owner_candidates {
        with.materialize("selection_group_owners", owners_cte);
        with.materialize("selection_group_candidates", candidates);
    } else {
        with.materialize("selection_group_candidates", values(plan, selector, true)?);
    }
    with.define("selection_group_values", dated_values(plan, selector)?);
    let absent = Query::select()
        .expr(Expr::val(1))
        .from_as("selection_group_candidates", "known")
        .cond_where(plan.unit_key.equal("known", "missing_unit"))
        .to_owned();
    let mut missing_unit = Query::select();
    missing_unit
        .expr(Expr::val(1))
        .from_as("selection_units", "missing_unit")
        .and_where(Expr::exists(absent).not())
        .limit(1);
    if plan.dynamic_groups {
        let date = plan.date.as_ref().ok_or(ItemError::InvalidPage)?;
        missing_unit.and_where(Expr::exists(date.correlated_at(
            "missing_unit",
            &date_queries::GroupCorrelation {
                selector: selector.clone(),
                value: date_queries::GroupValue::Missing,
            },
        )?));
    }
    let columns = [
        "group_kind",
        "group_data",
        "anchor_kind",
        "anchor_owner",
        "anchor_entry",
    ];
    let missing = Query::select()
        .expr_as(Expr::val("missing"), "group_kind")
        .expr_as(Expr::val(Vec::<u8>::new()), "group_data")
        .expr_as(Expr::val(Option::<String>::None), "anchor_kind")
        .expr_as(Expr::val(Option::<Vec<u8>>::None), "anchor_owner")
        .expr_as(Expr::val(Option::<Vec<u8>>::None), "anchor_entry")
        .and_where(Expr::exists(missing_unit))
        .to_owned();
    let mut all = Query::select();
    all.columns(columns);
    match selector {
        ItemGroupSelector::Target { .. } => {
            // The target determines all three anchor columns.
            all.from("selection_group_values").distinct();
        }
        ItemGroupSelector::Property { .. } => {
            // Pick the complete witness once. Separate scalar lookups per column
            // expand the dated CTE repeatedly and can exhaust SQLite's cursor limit.
            let mut window = WindowStatement::new();
            window
                .partition_by_columns(["group_kind", "group_data"])
                .order_by("anchor_kind", Order::Asc)
                .order_by("anchor_owner", Order::Asc)
                .order_by("anchor_entry", Order::Asc);
            let ranked = Query::select()
                .columns(columns)
                .expr_window_as(Func::cust("ROW_NUMBER"), window, "witness_rank")
                .from("selection_group_values")
                .take();
            all.from_subquery(ranked, "witness")
                .and_where(col("witness", "witness_rank").eq(1));
        }
    }
    all.union(UnionType::All, missing);
    with.define("selection_groups", all);
    let rank: Expr = Expr::case(col("g", "group_kind").eq("missing"), 1_i32)
        .finally(0_i32)
        .into();
    let mut select = Query::select();
    select
        .columns(columns.map(|column| ("g", column)))
        .from_as("selection_groups", "g")
        .order_by_expr(rank.clone(), Order::Asc)
        .order_by(("g", "group_kind"), direction.sql_order())
        .order_by_expr(
            query_dsl::float_order(backend, col("g", "group_kind"), col("g", "group_data")),
            direction.sql_order(),
        )
        .order_by(("g", "group_data"), direction.sql_order())
        .limit(u64::from(limit) + 1);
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
        let kind = col("g", "group_kind");
        let tail = direction.after(value, saved);
        let later = direction
            .after(kind.clone(), Expr::val(&after.kind))
            .or(kind.eq(&after.kind).and(tail));
        select.and_where(rank.clone().gt(missing).or(rank.eq(missing).and(later)));
    }
    Ok(select.with_cte(with).to_owned())
}

pub(super) async fn lookup_exact(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    selector: &ItemGroupSelector,
    kind: &str,
    hash: &str,
) -> ItemResult<Vec<Vec<u8>>> {
    let ItemGroupSelector::Property { path, .. } = selector else {
        return Err(ItemError::InvalidPage);
    };
    let (_, exact) =
        query_dsl::lookup_hash(tx, input, key, path, kind, &query_dsl::hash_bytes(hash)?).await?;
    Ok(exact)
}

pub(super) fn lookup_select(
    plan: &plan::Plan,
    selector: &ItemGroupSelector,
    kind: &str,
    exact: Vec<Vec<u8>>,
) -> ItemResult<SelectStatement> {
    let mut values = values(plan, selector, false)?;
    values
        .and_where(col("gp", "value_kind").eq(kind))
        .and_where(col("gp", "value_data").is_in(exact));
    let mut with = plan.with.clone();
    with.define("selection_group_candidates", values);
    with.define("selection_group_values", dated_values(plan, selector)?);
    Ok(Query::select()
        .columns(["group_kind", "group_data"])
        .from("selection_group_values")
        .distinct()
        .order_by("group_data", Order::Asc)
        .limit(u64::from(MAX_ITEM_PAGE) + 1)
        .with_cte(with)
        .to_owned())
}

pub(super) async fn lookup_execute(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    result: &SelectStatement,
) -> ItemResult<ItemGroupLookupResult> {
    graph_queries::require_bindings(input.backend(), result)?;
    let rows = db!(tx.query_all(result))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::sea_query::{PostgresQueryBuilder, SqliteQueryBuilder};

    fn work_scope() -> (ItemSpaceKey, ItemSelectionScope) {
        let key = ItemSpaceKey {
            app_id: "test-app".into(),
            workspace_id: "test-ws".into(),
        };
        let scope = ItemSelectionScope {
            selection: ItemSelection::Query {
                query: ItemQuery::matching(
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![],
                    }
                    .into(),
                ),
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "pg-shape".into(),
        };
        (key, scope)
    }

    #[test]
    fn unit_property_driver_respects_the_complete_group_binding_limit() {
        let (key, scope) = work_scope();
        let backend = DbBackend::Sqlite;
        let input = QuerySource::current_for_backend(backend);
        let selector = ItemGroupSelector::Property {
            source: DateSourceSelector::Unit,
            path: vec!["category".into()],
        };
        let mut plan =
            plan::Plan::for_groups_materialized(&input, &key, &scope, &selector).unwrap();
        let direction = ItemSortDirection::Asc;
        let forward =
            |plan: &plan::Plan| build_select(plan, &selector, direction, None, 1, None).unwrap();
        let count = |query: &SelectStatement| graph_queries::binding_count(backend, query).unwrap();
        let ordinary = count(&forward(&plan));
        assert!(count(&select(&plan, &selector, direction, None, 1).unwrap()) > ordinary);

        // Leave exactly enough bindings for the original single-path statement.
        let mut padding = Query::select();
        for _ in ordinary..graph_queries::MAX_BINDINGS {
            padding.expr(Expr::val(1));
        }
        plan.with.define("padding", padding);
        let chosen = select(&plan, &selector, direction, None, 1).unwrap();
        assert_eq!(count(&chosen), graph_queries::MAX_BINDINGS);
        assert_eq!(
            chosen.to_string(SqliteQueryBuilder),
            forward(&plan).to_string(SqliteQueryBuilder)
        );
    }

    #[test]
    fn reverse_property_candidates_builds_valid_sql_and_constant_anchor_on_sqlite_and_postgres() {
        let (key, scope) = work_scope();
        let selector = ItemGroupSelector::Property {
            source: DateSourceSelector::Related {
                steps: vec![DateRelationStep {
                    relation: "located".into(),
                    direction: ItemRelationDirection::Outgoing,
                    edge_predicate: ItemEdgePredicate::default(),
                    target_predicate: ItemFilter {
                        types: vec!["location".into()],
                        properties: vec![ItemPropertyFilter {
                            path: vec!["nullable_key".into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::Null,
                        }],
                    }
                    .into(),
                }],
                owner: DateSourceOwner::Target,
            },
            path: vec!["group_val".into()],
        };
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let input = QuerySource::current_for_backend(backend);
            let driver = Query::select()
                .expr_as(col("dt", "owner_key"), "local_id")
                .from(input.table_as(QueryTable::Integer, "dt"))
                .and_where(col("dt", "space_id").eq(input.dictionary_space(&key)))
                .to_owned();
            let plan = plan::Plan::for_groups_with_driver(
                &input,
                &key,
                &scope,
                &selector,
                plan::GroupDriver::Targets(driver),
            )
            .unwrap();
            let query = select(&plan, &selector, ItemSortDirection::Asc, None, 16).unwrap();
            graph_queries::require_bindings(backend, &query).unwrap();
            let sql = match backend {
                DbBackend::Sqlite => query.to_string(SqliteQueryBuilder),
                DbBackend::Postgres => query.to_string(PostgresQueryBuilder),
                _ => unreachable!(),
            };
            let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                sql.contains("\"selection_group_owners\" AS MATERIALIZED"),
                "{backend:?}: {sql}"
            );
            assert_eq!(
                sql.matches("'item' AS \"anchor_kind\"").count(),
                3,
                "each EAV UNION ALL branch should project constant 'item' anchor_kind on {backend:?}: {sql}"
            );
        }
    }
}
