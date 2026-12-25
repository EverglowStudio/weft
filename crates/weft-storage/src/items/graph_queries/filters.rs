//! Exact owner-scoped predicates and unique indexed owner candidates.
use super::*;
use sea_orm::sea_query::{CommonTableExpression, IntoIden, TableRef, UnionType, WithClause};

fn owner_query(
    input: &QuerySource,
    table: QueryTable,
    alias: &str,
    owner: &OwnerRef,
) -> SelectStatement {
    Query::select()
        .expr(Expr::Constant(1.into()))
        .from(input.table_as(table, alias))
        .cond_where(input.owner_match(alias, owner))
        .to_owned()
}

pub(super) fn property_condition(
    input: &QuerySource,
    alias: &str,
    property: &ItemPropertyFilter,
    space: Expr,
) -> ItemResult<Cond> {
    if property.path.is_empty() {
        return Err(ItemError::InvalidPage);
    }
    let value = super::super::eav::Value::from_scalar(&property.value)?;
    Ok(value
        .condition(alias, property.operator)?
        .add(col(alias, "path_id").eq(input.path_expr_in(space, &property.path)?)))
}

pub(super) fn property_table(property: &ItemPropertyFilter) -> ItemResult<QueryTable> {
    Ok(super::super::eav::Value::from_scalar(&property.value)?.table())
}

/// Both the canonical filter and the selected candidate's remaining checks
/// probe values of one known owner. Only the global driver uses a value-range
/// seek; a correlated range must not enumerate every matching owner's values.
fn owner_property_witness(
    input: &QuerySource,
    key: &ItemSpaceKey,
    owner: &OwnerRef,
    property: &ItemPropertyFilter,
) -> ItemResult<Expr> {
    let value = super::super::eav::Value::from_scalar(&property.value)?;
    let mut condition = value.condition("fp", property.operator)?;
    if property.operator != ItemPropertyOperator::Eq {
        let matched: Expr = Expr::case(condition, Expr::Constant(true.into()))
            .finally(Expr::Constant(false.into()))
            .into();
        condition = Cond::all().add(matched);
    }
    owner_value_witness(input, key, owner, &property.path, value.table(), condition)
}

fn owner_value_witness(
    input: &QuerySource,
    key: &ItemSpaceKey,
    owner: &OwnerRef,
    path: &[String],
    table: QueryTable,
    condition: Cond,
) -> ItemResult<Expr> {
    let mut exists = Query::select();
    exists
        .expr(Expr::Constant(1.into()))
        .cond_where(input.scalar_owner_match("fp", owner))
        .and_where(col("fp", "path_id").eq(input.path_expr(key, path)?))
        .cond_where(condition);
    // Put the complete witness in both native arms before temporal validity.
    let exists = input.indexed_select(table, "fp", exists);
    // Preserve scalar multi-value witnesses on SQLite, where a bare EXISTS can
    // be hoisted into a join and miss its early exit behind a later unique Type
    // lookup. On PostgreSQL, emit bare EXISTS for normal queries so the planner
    // can pull up Semi Joins, and fence only high-fanout queries to avoid
    // combinatorial join planning past geqo_threshold.
    if input.fence_value_witness() {
        Ok(Expr::exists(exists).eq(Expr::Constant(true.into())))
    } else {
        Ok(Expr::exists(exists))
    }
}

/// Keep the set inside EXISTS so NOT rejects an owner with any matching
/// value, while owners without a string at this path still pass NOT.
pub(super) fn string_disjunction(
    input: &QuerySource,
    key: &ItemSpaceKey,
    owner: &OwnerRef,
    predicates: &[ItemPredicate],
    candidate: Option<&ItemFilter>,
) -> ItemResult<Option<Expr>> {
    let [ItemPredicate::Filter { filter }, _, ..] = predicates else {
        return Ok(None);
    };
    let [first] = filter.properties.as_slice() else {
        return Ok(None);
    };
    let mut values = Vec::with_capacity(predicates.len());
    for predicate in predicates {
        let ItemPredicate::Filter { filter } = predicate else {
            return Ok(None);
        };
        let [
            ItemPropertyFilter {
                path,
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String(value),
            },
        ] = filter.properties.as_slice()
        else {
            return Ok(None);
        };
        if !filter.types.is_empty() || candidate == Some(filter) || path != &first.path {
            return Ok(None);
        }
        values.push(value.as_bytes().to_vec());
    }
    let bytes = super::super::eav::text_bytes(input.backend(), "fp");
    let condition = Cond::all().add(bytes.is_in(values));
    owner_value_witness(
        input,
        key,
        owner,
        &first.path,
        QueryTable::String,
        condition,
    )
    .map(Some)
}

fn balanced_all(exprs: &[Expr]) -> Cond {
    if exprs.len() <= 8 {
        return exprs
            .iter()
            .cloned()
            .fold(Cond::all(), |cond, expr| cond.add(expr));
    }
    let mid = exprs.len() / 2;
    Cond::all()
        .add(balanced_all(&exprs[..mid]))
        .add(balanced_all(&exprs[mid..]))
}

/// Every leaf returns a two-valued EXISTS condition, so NOT includes missing
/// fields rather than inheriting SQL NULL's three-valued comparison semantics.
pub(super) fn condition(
    input: &QuerySource,
    filter: &ItemFilter,
    key: &ItemSpaceKey,
    owner: &OwnerRef,
) -> ItemResult<Cond> {
    if filter.types.is_empty() && filter.properties.is_empty() {
        return Ok(Cond::all().add(Expr::val(true)));
    }
    // Nested owners share the request space; dictionary scalars need not
    // correlate with each owner row. Keep owner-table space checks unchanged.
    let mut exprs = Vec::with_capacity(filter.types.len() + filter.properties.len());
    for type_id in &filter.types {
        let mut exists = owner_query(input, QueryTable::Type, "ft", owner);
        exists.and_where(col("ft", "type_id").eq(input.name_expr(key, type_id)));
        let expr = if input.fence_sublink() {
            Expr::exists(exists).eq(Expr::Constant(true.into()))
        } else {
            Expr::exists(exists)
        };
        exprs.push(expr);
    }
    for property in &filter.properties {
        exprs.push(owner_property_witness(input, key, owner, property)?);
    }
    Ok(balanced_all(&exprs))
}

pub(super) fn presence(
    input: &QuerySource,
    property: &str,
    state: ItemPropertyState,
    owner: &OwnerRef,
) -> Expr {
    let mut exists = owner_query(input, QueryTable::Presence, "presence", owner);
    exists
        .and_where(col("presence", "property_id").eq(input.name_expr_in(owner.space(), property)));
    let expr = if input.fence_sublink() {
        Expr::exists(exists).eq(Expr::Constant(true.into()))
    } else {
        Expr::exists(exists)
    };
    match state {
        ItemPropertyState::Present => expr,
        ItemPropertyState::Missing => expr.not(),
    }
}

/// Keep the complete fallback driver and its owning filter. A bounded integer
/// lower range may replace its owners, but never changes the filter witnesses.
#[derive(Clone, Copy)]
pub(super) struct Candidate<'a> {
    pub filter: &'a ItemFilter,
    property_index: Option<usize>,
    type_driver: Option<&'a str>,
    lower_property: Option<&'a ItemPropertyFilter>,
}

impl Candidate<'_> {
    pub fn has_property_driver(self) -> bool {
        self.property_index.is_some() || self.lower_property.is_some()
    }
}

/// Only a positive conjunct can drive the query. Never descend into Or, Not,
/// Exists targets or selected-edge predicates.
fn first_property<'a>(
    predicate: &'a ItemPredicate,
    matches: impl Fn(&ItemPropertyFilter) -> bool + Copy,
) -> Option<Candidate<'a>> {
    match predicate {
        ItemPredicate::Filter { filter } => {
            filter
                .properties
                .iter()
                .position(matches)
                .map(|index| Candidate {
                    filter,
                    property_index: Some(index),
                    type_driver: None,
                    lower_property: None,
                })
        }
        ItemPredicate::And { predicates } => {
            predicates.iter().find_map(|p| first_property(p, matches))
        }
        _ => None,
    }
}

pub(super) fn equality_candidate(predicate: &ItemPredicate) -> Option<Candidate<'_>> {
    first_property(predicate, |p| p.operator == ItemPropertyOperator::Eq)
}

fn integer_upper_bound(property: &ItemPropertyFilter) -> Option<i64> {
    if !matches!(
        property.operator,
        ItemPropertyOperator::Lt | ItemPropertyOperator::Lte
    ) {
        return None;
    }
    match &property.value {
        ItemScalar::Integer(value) => Some(*value),
        ItemScalar::Unsigned(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

fn is_integer_lower_bound(property: &ItemPropertyFilter) -> bool {
    matches!(
        property.operator,
        ItemPropertyOperator::Gt | ItemPropertyOperator::Gte
    ) && matches!(
        property.value,
        ItemScalar::Integer(_) | ItemScalar::Unsigned(_)
    )
}

fn integer_lower_candidate(predicate: &ItemPredicate) -> Option<&ItemPropertyFilter> {
    match predicate {
        ItemPredicate::Filter { filter } => {
            filter.properties.iter().find(|p| is_integer_lower_bound(p))
        }
        ItemPredicate::And { predicates } => predicates.iter().find_map(integer_lower_candidate),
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
                type_driver: None,
                lower_property: None,
            }),
            ItemPredicate::And { predicates } => predicates.iter().find_map(typed),
            _ => None,
        }
    }
    // Wide Title equality retains its order index. A separately probed small
    // equality may override this policy with the exact selected Candidate.
    let selected = equality_candidate(predicate).or_else(|| {
        if order.is_empty() || matches!(order, [ItemQueryOrder::Shuffle { .. }]) {
            // A single Shuffle sorts the complete matching stream anyway, so
            // it can use the same complete Type/range driver as membership.
            // Replace only the existing Type driver. An upper bound in a
            // positive conjunct can use the same path's minimum signed value;
            // lower bounds cannot, and wider unsigned/float domains stay out.
            typed(predicate).map(|typed| {
                first_property(predicate, |p| integer_upper_bound(p).is_some())
                    .map(|upper| Candidate {
                        type_driver: typed.filter.types.first().map(String::as_str),
                        ..upper
                    })
                    .unwrap_or(typed)
            })
        } else {
            None
        }
    });
    if selected.is_none() && (order.is_empty() || matches!(order, [ItemQueryOrder::Shuffle { .. }]))
    {
        // A positive untyped range can drive its native covering key directly.
        // Multiple satisfying values of one owner count as one Item.
        // Mixed untyped conditions can have different witnesses. Keep the
        // existing streaming UUID page for that shape.
        return first_property(predicate, |p| p.operator != ItemPropertyOperator::Eq)
            .filter(|driver| driver.filter.properties.len() == 1);
    }
    let mut selected = selected?;
    if order.is_empty() || matches!(order, [ItemQueryOrder::Shuffle { .. }]) {
        // Property contains every integer witness, unlike Time's minimum i64.
        // Probe its sparse path/kind slice before a potentially wide equality;
        // the old complete driver remains available on raw-row overflow.
        selected.lower_property = integer_lower_candidate(predicate);
    }
    Some(selected)
}

/// Probe at most 4097 raw matches per driver, without loading owner keys into
/// Rust. A wide lower range can still use its independently small fallback;
/// if neither proves small, UUID pages keep the complete Item stream.
pub(super) async fn small_candidate(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    candidate: Candidate<'_>,
) -> ItemResult<bool> {
    let properties = candidate.lower_property.into_iter().chain(
        candidate
            .property_index
            .map(|index| &candidate.filter.properties[index]),
    );
    for property in properties {
        let mut limited = Query::select();
        limited.expr(Expr::val(1));
        if candidate.type_driver.is_none() || integer_upper_bound(property).is_none() {
            limited
                .from(input.table_as(property_table(property)?, "bounded_property"))
                .cond_where(input.scope(key, "bounded_property"))
                .and_where(col("bounded_property", "owner_kind").eq(OwnerKind::Item.as_i64()))
                .cond_where(property_condition(
                    input,
                    "bounded_property",
                    property,
                    input.space(key),
                )?);
        } else if let Some(bound) = integer_upper_bound(property) {
            limited
                .from(input.table_as(QueryTable::Time, "bounded_property"))
                .cond_where(input.scope(key, "bounded_property"))
                .and_where(col("bounded_property", "owner_kind").eq(OwnerKind::Item.as_i64()))
                .and_where(
                    col("bounded_property", "path_id")
                        .eq(input.path_expr_in(input.space(key), &property.path)?),
                )
                .and_where(match property.operator {
                    ItemPropertyOperator::Lt => col("bounded_property", "time_key").lt(bound),
                    ItemPropertyOperator::Lte => col("bounded_property", "time_key").lte(bound),
                    _ => return Err(ItemError::InvalidPage),
                });
        } else {
            continue;
        }
        limited.limit(4097);
        let count = Query::select()
            .expr_as(Expr::val(1).count(), Alias::new("matches"))
            .from_subquery(limited, Alias::new("bounded_candidates"))
            .to_owned();
        require_bindings(tx.get_database_backend(), &count)?;
        let row = db!(tx.query_one(&count))?.ok_or(ItemError::Schema)?;
        if row.try_get::<i64>("", "matches")? <= 4096 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// A bounded range is useful only when it really is small. Materialize at most
/// 4097 unique Time owners, using the existing small-candidate budget. If that
/// sentinel exists, use the complete Type stream instead. The two UNION arms
/// are exclusive; neither the final membership nor its cursor is truncated.
fn bounded_integer_owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    property: &ItemPropertyFilter,
    bound: i64,
    type_id: &str,
) -> ItemResult<SelectStatement> {
    let columns = ["space_id", "owner_kind", "owner_key"];
    let mut limited = Query::select();
    limited
        .columns(columns)
        .from(input.table_as(QueryTable::Time, "candidate"))
        .cond_where(input.scope(key, "candidate"))
        .and_where(col("candidate", "owner_kind").eq(OwnerKind::Item.as_i64()))
        .and_where(
            col("candidate", "path_id").eq(input.path_expr_in(input.space(key), &property.path)?),
        )
        .and_where(match property.operator {
            ItemPropertyOperator::Lt => col("candidate", "time_key").lt(bound),
            ItemPropertyOperator::Lte => col("candidate", "time_key").lte(bound),
            _ => return Err(ItemError::InvalidPage),
        });
    let name = "integer_upper_candidates";
    let chosen = Query::select()
        .columns(columns)
        .from(Alias::new(name))
        .take();
    let mut typed = Query::select();
    typed
        .columns(columns)
        .from(input.table_as(QueryTable::Type, "range_type"))
        .cond_where(input.scope(key, "range_type"))
        .and_where(col("range_type", "owner_kind").eq(OwnerKind::Item.as_i64()))
        .and_where(col("range_type", "type_id").eq(input.name_expr_in(input.space(key), type_id)));
    Ok(query_dsl::bounded_driver(name, limited, chosen, typed))
}

/// Bound raw Property rows before deduplicating owners. Several array values
/// can satisfy the same lower bound; counting unique owners first would hide
/// overflow. Both admission and fallback live in the caller's SQL snapshot.
fn bounded_integer_lower_owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    property: &ItemPropertyFilter,
    fallback: Candidate<'_>,
) -> ItemResult<SelectStatement> {
    let columns = || {
        [
            Alias::new("space_id"),
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
        ]
    };
    let mut limited = Query::select();
    limited
        .columns(columns())
        .from(input.table_as(QueryTable::Integer, "range_property"))
        .cond_where(input.scope(key, "range_property"))
        .and_where(col("range_property", "owner_kind").eq(OwnerKind::Item.as_i64()))
        .cond_where(property_condition(
            input,
            "range_property",
            property,
            input.space(key),
        )?)
        .limit(4097);
    let name = "integer_lower_candidates";
    let overflow = Query::select()
        .expr(Expr::Constant(1.into()))
        .from(Alias::new(name))
        .offset(4096)
        .limit(1)
        .to_owned();
    let mut chosen = Query::select();
    chosen
        .distinct()
        .columns(columns())
        .from(Alias::new(name))
        .and_where(Expr::exists(overflow.clone()).eq(Expr::Constant(false.into())));
    // A WHERE overflow predicate on the fallback can still visit every index
    // match on SQLite. LIMIT prevents flattening this zero-or-one-row gate;
    // CROSS JOIN keeps it outside the complete fallback's scan loop.
    let gate = Query::select()
        .expr(Expr::Constant(1.into()))
        .and_where(Expr::exists(overflow).eq(Expr::Constant(true.into())))
        .limit(1)
        .to_owned();
    let mut complete = Query::select();
    complete
        .columns(columns())
        .from_subquery(gate, Alias::new("range_gate"));
    if let Some(index) = fallback.property_index {
        let property = &fallback.filter.properties[index];
        if let Some(bound) = integer_upper_bound(property) {
            complete.cross_join(TableRef::SubQuery(
                Box::new(bounded_integer_owners(
                    input,
                    key,
                    property,
                    bound,
                    fallback.type_driver.ok_or(ItemError::InvalidPage)?,
                )?),
                Alias::new("range_fallback").into_iden(),
            ));
        } else {
            complete
                .cross_join(input.table_as(property_table(property)?, "range_fallback"))
                .cond_where(property_condition(
                    input,
                    "range_fallback",
                    property,
                    input.space(key),
                )?);
        }
    } else {
        complete
            .cross_join(input.table_as(QueryTable::Type, "range_fallback"))
            .and_where(
                col("range_fallback", "type_id").eq(input.name_expr_in(
                    input.space(key),
                    fallback
                        .filter
                        .types
                        .first()
                        .ok_or(ItemError::InvalidPage)?,
                )),
            );
    }
    complete
        .cond_where(input.scope(key, "range_fallback"))
        .and_where(col("range_fallback", "owner_kind").eq(OwnerKind::Item.as_i64()));
    let cte = CommonTableExpression::new()
        .table_name(Alias::new(name))
        .materialized(true)
        .query(limited)
        .to_owned();
    Ok(chosen
        .union(UnionType::All, complete)
        .with_cte(WithClause::new().cte(cte).to_owned())
        .to_owned())
}

pub(super) fn apply_candidate(
    input: &QuerySource,
    query: &mut SelectStatement,
    candidate: Candidate<'_>,
    key: &ItemSpaceKey,
) -> ItemResult<Option<Cond>> {
    let filter = candidate.filter;
    let types = &filter.types;
    let property_candidate = candidate.property_index;
    let driving = property_candidate.map(|index| &filter.properties[index]);
    let time_bound = candidate
        .type_driver
        .and_then(|_| driving.and_then(integer_upper_bound));
    let native_range =
        driving.filter(|p| p.operator != ItemPropertyOperator::Eq && time_bound.is_none());
    let gated = time_bound.is_some() || candidate.lower_property.is_some();
    let type_candidate = if property_candidate.is_none() {
        types.first()
    } else {
        None
    };
    let table = if time_bound.is_some() {
        QueryTable::Time
    } else if let Some(index) = property_candidate {
        property_table(&filter.properties[index])?
    } else if type_candidate.is_some() {
        QueryTable::Type
    } else {
        return Err(ItemError::InvalidPage);
    };
    // Equality rows are deduplicated by (owner, path, kind, value) during
    // projection; Type/Time are unique per owner and lower ranges deduplicate
    // in SQL after admission. Resolve local keys before ordering by the public
    // UUID; local allocation order never defines a page.
    // CROSS JOIN keeps this driver first on SQLite; PostgreSQL can cost the join.
    query.from_clear();
    if let Some(property) = candidate.lower_property {
        query.from_subquery(
            bounded_integer_lower_owners(input, key, property, candidate)?,
            Alias::new("candidate"),
        );
    } else if let (Some(bound), Some(index)) = (time_bound, property_candidate) {
        query.from_subquery(
            bounded_integer_owners(
                input,
                key,
                &filter.properties[index],
                bound,
                candidate.type_driver.ok_or(ItemError::InvalidPage)?,
            )?,
            Alias::new("candidate"),
        );
    } else if let Some(property) = native_range {
        let owners = Query::select()
            .columns(["space_id", "owner_kind", "owner_key"])
            .from(input.table_as(table, "range_value"))
            .cond_where(input.scope(key, "range_value"))
            .and_where(col("range_value", "owner_kind").eq(OwnerKind::Item.as_i64()))
            .cond_where(property_condition(
                input,
                "range_value",
                property,
                input.dictionary_space(key),
            )?)
            .distinct()
            .to_owned();
        query.from_subquery(owners, Alias::new("candidate"));
    } else {
        query.from(input.table_as(table, "candidate"));
    }
    query
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.scope(key, "candidate"))
        .cond_where(input.owner_match("candidate", &OwnerRef::item("i")))
        .clear_order_by()
        .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
    if let Some(index) = property_candidate {
        let property = &filter.properties[index];
        if !gated && native_range.is_none() {
            query.cond_where(property_condition(
                input,
                "candidate",
                property,
                input.space(key),
            )?);
        }
    }
    if let Some(type_id) = type_candidate.filter(|_| !gated) {
        query.and_where(
            col("candidate", "type_id").eq(input.name_expr_in(input.space(key), type_id)),
        );
    }
    let mut gate_exprs = Vec::new();
    for type_id in types {
        if !gated && Some(type_id) == type_candidate {
            continue;
        }
        let mut exists = owner_query(input, QueryTable::Type, "ft", &OwnerRef::item("i"));
        exists.and_where(col("ft", "type_id").eq(input.name_expr_in(input.space(key), type_id)));
        let condition = if input.fence_sublink() {
            Expr::exists(exists).eq(Expr::Constant(true.into()))
        } else {
            Expr::exists(exists)
        };
        if gated {
            gate_exprs.push(condition);
        } else {
            query.and_where(condition);
        }
    }
    for (index, property) in filter.properties.iter().enumerate() {
        // Bounded ranges can fall back to another driver. Keep every exact
        // Property EXISTS; separate bounds may match different array values.
        if !gated && Some(index) == property_candidate {
            continue;
        }
        let condition = owner_property_witness(input, key, &OwnerRef::item("i"), property)?;
        if gated {
            gate_exprs.push(condition);
        } else {
            query.and_where(condition);
        }
    }
    Ok(gated.then(|| balanced_all(&gate_exprs)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "integer-upper".into(),
            workspace_id: "builder".into(),
        }
    }

    fn property(operator: ItemPropertyOperator, value: ItemScalar) -> ItemPredicate {
        ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec!["ordinal".into()],
                operator,
                value,
            }],
        }
        .into()
    }

    fn query(predicate: ItemPredicate) -> ItemQuery {
        ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![],
                    }
                    .into(),
                    predicate,
                ],
            },
            order: vec![],
        }
    }

    fn sql(query: &ItemQuery, backend: DbBackend) -> String {
        let query = query.normalized().unwrap();
        let plan = super::super::candidate_plan(&query);
        let prepared = super::super::prepare_query(
            &QuerySource::current(),
            backend,
            &key(),
            &query,
            "",
            2,
            &plan,
        )
        .unwrap();
        match backend {
            DbBackend::Sqlite => prepared.select.build(SqliteQueryBuilder).0,
            DbBackend::Postgres => prepared.select.build(PostgresQueryBuilder).0,
            _ => unreachable!(),
        }
    }

    #[test]
    fn uuid_pages_require_small_driver_admission_and_keep_full_predicates() {
        for predicate in [
            ItemPredicate::default(),
            property(ItemPropertyOperator::Eq, ItemScalar::Integer(42)),
            property(ItemPropertyOperator::Lte, ItemScalar::Integer(1505)),
        ] {
            let query = query(predicate).normalized().unwrap();
            let plan = super::super::page_candidate_plan(&query);
            assert!(plan.filter.is_none());
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                let prepared = super::super::prepare_query(
                    &QuerySource::current(),
                    backend,
                    &key(),
                    &query,
                    "",
                    2,
                    &plan,
                )
                .unwrap();
                let sql = match backend {
                    DbBackend::Sqlite => prepared.select.to_string(SqliteQueryBuilder),
                    DbBackend::Postgres => prepared.select.to_string(PostgresQueryBuilder),
                    _ => unreachable!(),
                };
                assert!(sql.contains("FROM \"weft_item\" AS \"i\""), "{sql}");
                assert!(!sql.contains("AS \"candidate\""), "{sql}");
                assert!(sql.contains("ORDER BY \"i\".\"item_id\" ASC"), "{sql}");
                assert!(
                    sql.contains("\"ft\".\"owner_key\" = \"i\".\"local_id\""),
                    "{sql}"
                );
                assert!(!sql.contains("\"owner_id\""), "{sql}");
                if equality_candidate(&query.predicate).is_some()
                    || first_property(&query.predicate, |p| integer_upper_bound(p).is_some())
                        .is_some()
                {
                    assert!(
                        sql.contains("\"fp\".\"owner_key\" = \"i\".\"local_id\""),
                        "{sql}"
                    );
                    assert!(sql.contains("\"fp\".\"value_int\""), "{sql}");
                }
            }
        }
    }

    #[test]
    fn admitted_local_keys_never_become_uuid_order_or_cursor_keys() {
        let query = query(property(ItemPropertyOperator::Eq, ItemScalar::Integer(42)))
            .normalized()
            .unwrap();
        let plan = super::super::CandidatePlan {
            filter: equality_candidate(&query.predicate),
            ..Default::default()
        };
        let binding = normalize::fingerprint(&key(), &query).unwrap();
        let cursor = serde_json::json!({
            "version": 6,
            "fingerprint": binding,
            "id": "00000000-0000-4000-8000-000000000042",
            "keys": [{"kind": "id"}],
        })
        .to_string();
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let prepared = super::super::prepare_query(
                &QuerySource::current(),
                backend,
                &key(),
                &query,
                &cursor,
                2,
                &plan,
            )
            .unwrap();
            let sql = match backend {
                DbBackend::Sqlite => prepared.select.build(SqliteQueryBuilder).0,
                DbBackend::Postgres => prepared.select.build(PostgresQueryBuilder).0,
                _ => unreachable!(),
            };
            assert!(
                sql.contains("\"candidate\".\"owner_key\" = \"i\".\"local_id\""),
                "{sql}"
            );
            assert!(sql.contains("\"i\".\"item_id\" >"), "{sql}");
            assert!(sql.contains("ORDER BY \"i\".\"item_id\" ASC"), "{sql}");
            assert!(!sql.contains("\"candidate\".\"owner_key\" >"), "{sql}");
            assert!(!sql.contains("ORDER BY \"candidate\""), "{sql}");
        }
    }

    #[test]
    fn integer_ranges_keep_independent_property_witnesses() {
        let mut query = query(ItemPredicate::And {
            predicates: vec![
                property(ItemPropertyOperator::Gte, ItemScalar::Integer(705)),
                property(ItemPropertyOperator::Lte, ItemScalar::Unsigned(1505)),
            ],
        });
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let sql = sql(&query, backend);
            assert!(
                sql.contains("FROM \"weft_item_eav_date\" AS \"candidate\""),
                "{sql}"
            );
            assert!(sql.contains("\"candidate\".\"time_key\" <="), "{sql}");
            assert!(
                sql.split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .contains("AS MATERIALIZED"),
                "{sql}"
            );
            assert!(sql.contains("UNION ALL"), "{sql}");
            assert!(
                sql.contains("FROM \"weft_item_type\" AS \"range_type\""),
                "{sql}"
            );
            assert_eq!(
                sql.matches("FROM \"weft_item_eav_int\" AS \"fp\"").count(),
                2,
                "{sql}"
            );
            assert!(sql.contains("\"fp\".\"value_int\") >="), "{sql}");
            assert!(sql.contains("\"fp\".\"value_int\") <="), "{sql}");
            // Neither multi-value witness may become an outer join loop when
            // normalization places the unique Type EXISTS after both bounds.
            assert_eq!(sql.matches(") = TRUE").count(), 4, "{sql}");
        }
        // Date/selection matching discards presentation order before planning.
        query.order = vec![ItemQueryOrder::Time {
            path: vec!["unused-order".into()],
            direction: ItemSortDirection::Desc,
        }];
        let eligible =
            super::super::eligible_item_select(&QuerySource::current(), &key(), &query).unwrap();
        for sql in [
            eligible.build(SqliteQueryBuilder).0,
            eligible.build(PostgresQueryBuilder).0,
        ] {
            assert!(
                sql.contains("FROM \"weft_item_eav_date\" AS \"candidate\""),
                "{sql}"
            );
            // LIMIT/OFFSET occur only inside the bounded driver admission.
            // The real Store fixture verifies complete membership beyond 4096.
            for forbidden in ["ORDER BY", "time_order"] {
                assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
            }
            // Each range has a bounded input and two overflow witnesses, plus
            // the one-row lower fallback gate. Membership has no final cap.
            assert_eq!(sql.matches("LIMIT").count(), 7, "{sql}");
            assert_eq!(sql.matches(") = TRUE").count(), 4, "{sql}");
        }
    }

    #[test]
    fn integer_range_gate_keeps_one_complete_filter_before_relations() {
        let selected: ItemPredicate = ItemFilter {
            types: vec!["work".into()],
            properties: [
                (ItemPropertyOperator::Gte, 20),
                (ItemPropertyOperator::Lt, 90),
            ]
            .into_iter()
            .map(|(operator, value)| ItemPropertyFilter {
                path: vec!["rating".into()],
                operator,
                value: ItemScalar::Integer(value),
            })
            .collect(),
        }
        .into();
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    selected.clone(),
                    ItemPredicate::Or {
                        predicates: vec![
                            selected.clone(),
                            ItemPredicate::Not {
                                predicate: Box::new(selected),
                            },
                        ],
                    },
                    ItemPredicate::Relation {
                        filter: ItemRelationFilter {
                            relation: "tagged".into(),
                            direction: ItemRelationDirection::Outgoing,
                            targets: vec!["00000000-0000-4000-8000-000000000001".into()],
                            mode: ItemRelationMatch::Any,
                            edge_predicate: ItemEdgePredicate::default(),
                        },
                    },
                ],
            },
            order: vec![],
        };
        let select =
            super::super::eligible_item_select(&QuerySource::current(), &key(), &query).unwrap();
        for (sql, bindings) in [
            select.build(SqliteQueryBuilder),
            select.build(PostgresQueryBuilder),
        ] {
            let gate = sql.find("CASE WHEN").unwrap();
            // Each owner witness now contains its own CASE. The outer gate's
            // THEN is the one that starts the lazy residual predicate.
            let then = gate + sql[gate..].find(" THEN (CASE WHEN").unwrap();
            let evidence = sql.find("FROM \"weft_item_edge\" AS \"re\"").unwrap();
            assert!(
                then < evidence,
                "relation evidence must follow the filter gate"
            );
            for (table, count) in [
                ("FROM \"weft_item_type\" AS \"ft\"", 1),
                ("FROM \"weft_item_eav_int\" AS \"fp\"", 2),
            ] {
                assert_eq!(sql.matches(table).count(), count);
                assert_eq!(sql[gate..then].matches(table).count(), count);
            }
            assert!(sql[gate..then].contains("\"fp\".\"value_int\") >="));
            assert!(sql[gate..then].contains("\"fp\".\"value_int\") <"));
            assert_eq!(sql.matches(") = TRUE").count(), 4);
            assert_eq!(
                sql[gate..then].matches("THEN TRUE ELSE FALSE END").count(),
                2
            );
            assert_eq!(sql[then..].matches("THEN TRUE").count(), 2);
            assert_eq!(sql.matches("ELSE FALSE").count(), 6);
            // Native integer bounds and literal alive/CASE booleans keep both
            // dialects within the same fixed parameter budget.
            assert_eq!(bindings.0.len(), 62);
            assert!(bindings.0.len() <= MAX_BINDINGS);
        }
    }

    #[test]
    fn integer_lower_driver_bounds_raw_rows_before_owner_deduplication() {
        for operator in [ItemPropertyOperator::Gt, ItemPropertyOperator::Gte] {
            for value in [
                ItemScalar::Integer(i64::MIN),
                ItemScalar::Unsigned(u64::MAX),
            ] {
                for equality in [false, true] {
                    let mut predicates = vec![property(operator, value.clone())];
                    if equality {
                        predicates.push(
                            ItemFilter {
                                types: vec![],
                                properties: vec![ItemPropertyFilter {
                                    path: vec!["kind".into()],
                                    operator: ItemPropertyOperator::Eq,
                                    value: ItemScalar::String("video".into()),
                                }],
                            }
                            .into(),
                        );
                    }
                    let mut query = query(ItemPredicate::And { predicates });
                    query.order = vec![ItemQueryOrder::Shuffle { seed: 42 }];
                    let eligible =
                        super::super::eligible_item_select(&QuerySource::current(), &key(), &query)
                            .unwrap();
                    for sql in [
                        sql(&query, DbBackend::Sqlite),
                        sql(&query, DbBackend::Postgres),
                        eligible.build(SqliteQueryBuilder).0,
                        eligible.build(PostgresQueryBuilder).0,
                    ] {
                        assert!(sql.contains("\"integer_lower_candidates\""), "{sql}");
                        assert!(
                            sql.contains("FROM \"weft_item_eav_int\" AS \"range_property\""),
                            "{sql}"
                        );
                        // LIMIT applies to raw multi-value witnesses. DISTINCT
                        // is outside that input, not inside its admission cap.
                        let materialized = sql.find("MATERIALIZED").unwrap();
                        let cap = sql[materialized..].find("LIMIT").unwrap() + materialized;
                        let distinct = sql.find("SELECT DISTINCT").unwrap();
                        assert!(cap < distinct, "{sql}");
                        let fallback_table = if equality {
                            "weft_item_eav_str"
                        } else {
                            "weft_item_type"
                        };
                        assert!(
                            sql.contains(&format!(
                                "AS \"range_gate\" CROSS JOIN \"{fallback_table}\" AS \"range_fallback\""
                            )),
                            "{sql}"
                        );
                        assert!(sql.contains("UNION ALL"), "{sql}");
                        assert!(sql.contains("\"range_property\".\"value_int\") >"), "{sql}");
                        assert!(sql.contains("\"fp\".\"value_int\") >"), "{sql}");
                        assert!(!sql.contains("\"weft_item_eav_date\""), "{sql}");
                    }
                }
            }
        }
    }

    #[test]
    fn integer_lower_driver_uses_only_positive_integer_conjuncts() {
        let lower = property(ItemPropertyOperator::Gte, ItemScalar::Integer(60));
        for predicate in [
            property(ItemPropertyOperator::Gte, ItemScalar::Float(60.0)),
            ItemPredicate::Or {
                predicates: vec![lower.clone(), ItemPredicate::default()],
            },
            ItemPredicate::Not {
                predicate: Box::new(lower.clone()),
            },
            ItemPredicate::Exists {
                relation: "contains".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemEdgePredicate::default(),
                target_predicate: Box::new(lower.clone()),
            },
        ] {
            let mut query = query(predicate);
            query.order = vec![ItemQueryOrder::Shuffle { seed: 42 }];
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                let sql = sql(&query, backend);
                assert!(!sql.contains("\"integer_lower_candidates\""), "{sql}");
                assert!(
                    sql.contains("FROM \"weft_item_type\" AS \"candidate\""),
                    "{sql}"
                );
            }
        }
        for order in [
            vec![ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            }],
            vec![ItemQueryOrder::Time {
                path: vec!["ordinal".into()],
                direction: ItemSortDirection::Asc,
            }],
            vec![
                ItemQueryOrder::Shuffle { seed: 42 },
                ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                },
            ],
        ] {
            let mut query = query(lower.clone());
            query.order = order;
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                assert!(!sql(&query, backend).contains("\"integer_lower_candidates\""));
            }
        }
    }

    #[test]
    fn single_shuffle_uses_only_positive_complete_filter_candidates() {
        let upper = property(ItemPropertyOperator::Lte, ItemScalar::Integer(1505));
        let equal = property(ItemPropertyOperator::Eq, ItemScalar::Integer(42));
        for (predicate, table) in [
            (ItemPredicate::default(), "weft_item_type"),
            (upper.clone(), "weft_item_eav_date"),
            (
                ItemPredicate::And {
                    predicates: vec![upper.clone(), equal.clone()],
                },
                "weft_item_eav_int",
            ),
            (
                ItemPredicate::Or {
                    predicates: vec![upper.clone(), equal.clone()],
                },
                "weft_item_type",
            ),
            (
                ItemPredicate::Not {
                    predicate: Box::new(upper.clone()),
                },
                "weft_item_type",
            ),
        ] {
            let mut query = query(predicate);
            query.order = vec![ItemQueryOrder::Shuffle { seed: u64::MAX }];
            let normalized = query.normalized().unwrap();
            assert!(
                super::super::page_candidate_plan(&normalized)
                    .filter
                    .is_some()
            );
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                let sql = sql(&query, backend);
                assert!(
                    sql.contains(&format!("FROM \"{table}\" AS \"candidate\"")),
                    "{sql}"
                );
                assert!(sql.contains("AS \"query_sort_key_0\""), "{sql}");
                assert!(sql.contains("\"i\".\"item_id\" ASC"), "{sql}");
                if table == "weft_item_eav_date" {
                    assert!(sql.contains("UNION ALL"), "{sql}");
                    assert!(
                        sql.contains("FROM \"weft_item_type\" AS \"range_type\""),
                        "{sql}"
                    );
                    assert!(sql.contains("\"fp\".\"value_int\") <="), "{sql}");
                }
            }
        }
        let untyped = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: upper.clone(),
            order: vec![ItemQueryOrder::Shuffle { seed: 0 }],
        };
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            assert!(sql(&untyped, backend).contains("weft_item_eav_int\" AS \"range_value"));
        }
        for predicate in [
            ItemPredicate::Or {
                predicates: vec![query(upper.clone()).predicate, ItemPredicate::default()],
            },
            ItemPredicate::Not {
                predicate: Box::new(query(upper).predicate),
            },
        ] {
            let query = ItemQuery {
                scope: ItemQueryScope::All,
                predicate,
                order: vec![ItemQueryOrder::Shuffle { seed: 0 }],
            };
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                assert!(!sql(&query, backend).contains("AS \"candidate\""));
            }
        }
    }

    #[test]
    fn integer_upper_driver_respects_candidate_boundaries() {
        let upper = property(ItemPropertyOperator::Lt, ItemScalar::Integer(1505));
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let positive = sql(&query(upper.clone()), backend);
            assert!(
                positive.contains("FROM \"weft_item_eav_date\" AS \"candidate\""),
                "{positive}"
            );
            assert!(
                positive.contains("\"candidate\".\"time_key\" <"),
                "{positive}"
            );
            for predicate in [
                property(
                    ItemPropertyOperator::Lte,
                    ItemScalar::Unsigned(i64::MAX as u64 + 1),
                ),
                property(ItemPropertyOperator::Lte, ItemScalar::Float(1505.0)),
                ItemPredicate::Or {
                    predicates: vec![
                        upper.clone(),
                        ItemPredicate::Ids {
                            ids: vec!["00000000-0000-4000-8000-000000000001".into()],
                        },
                    ],
                },
                ItemPredicate::Not {
                    predicate: Box::new(upper.clone()),
                },
                ItemPredicate::Exists {
                    relation: "contains".into(),
                    direction: ItemRelationDirection::Outgoing,
                    edge_predicate: ItemEdgePredicate::default(),
                    target_predicate: Box::new(upper.clone()),
                },
            ] {
                let sql = sql(&query(predicate), backend);
                assert!(
                    sql.contains("FROM \"weft_item_type\" AS \"candidate\""),
                    "{sql}"
                );
            }
            let mut untyped = query(upper.clone());
            untyped.predicate = upper.clone();
            assert!(sql(&untyped, backend).contains("weft_item_eav_int\" AS \"range_value"));
            for order in [
                vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
                vec![ItemQueryOrder::Time {
                    path: vec!["ordinal".into()],
                    direction: ItemSortDirection::Asc,
                }],
                vec![
                    ItemQueryOrder::Shuffle { seed: 7 },
                    ItemQueryOrder::Title {
                        direction: ItemSortDirection::Asc,
                    },
                ],
                vec![
                    ItemQueryOrder::Time {
                        path: vec!["ordinal".into()],
                        direction: ItemSortDirection::Asc,
                    },
                    ItemQueryOrder::Shuffle { seed: 7 },
                ],
            ] {
                let mut ordered = query(upper.clone());
                ordered.order = order;
                assert!(!sql(&ordered, backend).contains("AS \"candidate\""));
            }
            let equality = query(ItemPredicate::And {
                predicates: vec![
                    upper.clone(),
                    property(ItemPropertyOperator::Eq, ItemScalar::Integer(42)),
                ],
            });
            let sql = sql(&equality, backend);
            assert!(
                sql.contains("FROM \"weft_item_eav_int\" AS \"candidate\""),
                "{sql}"
            );
            assert!(sql.contains("\"fp\".\"value_int\") <"), "{sql}");
        }
    }
}
