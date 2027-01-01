//! Native Time seeks with a complete, single-unit date-selection proof.
//!
//! The small path relation shares a proof across fields with identical source
//! selectors. Known candidates either prove admission on their own live Item
//! or use the shared, fully constrained unit relation.
use super::*;
use sea_orm::sea_query::IntoTableRef;

const PATHS: &str = "date_seek_paths";
const UNITS: &str = "date_seek_units";
const SELECTED: &str = "date_seek_local_selected";
const GROUP_KEYS: &str = "date_seek_group_keys";
const GROUP_KEY_LIMIT: u64 = 4096;

struct Seek<'a> {
    plan: &'a selection::Selection,
    sources: Vec<&'a DateSourceSelector>,
    with: WithClause,
    paths: SelectStatement,
    unit_predicate: Option<Cond>,
}

fn constant(value: i32) -> Expr {
    Expr::Constant(value.into())
}

use sql::union;

impl<'a> Seek<'a> {
    fn calendar_select(
        plan: &'a selection::Selection,
        year_root: bool,
        build: impl Fn(&Self) -> ItemResult<SelectStatement>,
    ) -> ItemResult<Option<SelectStatement>> {
        let Some(mut seek) = Self::paths(plan)? else {
            return Ok(None);
        };
        if year_root && plan.can_probe_year_unit() {
            seek.unit_predicate = Some(seek.item_matching("seek_unit")?);
            if let Some(select) = bounded(build(&seek)?) {
                return Ok(Some(select));
            }
            // Repeating a large matching predicate per source may exceed the
            // bind budget even when the shared admission below fits.
            seek.unit_predicate = None;
        }
        let mut with = plan.admitted.clone();
        with.materialize(
            UNITS,
            Query::select()
                .columns(["unit_id", "unit_key"])
                .from("date_units")
                .to_owned(),
        );
        with.materialize(PATHS, seek.paths.clone());
        seek.with = with;
        Ok(bounded(build(&seek)?))
    }

    fn paths(plan: &'a selection::Selection) -> ItemResult<Option<Self>> {
        if !matches!(plan.unit_key, UnitKey::Item)
            || plan.correlated
            || (plan.calendar_filter.is_some() && plan.calendar_member_filter.is_none())
            || plan
                .value
                .fields
                .iter()
                .any(|f| f.source.traversal().is_none())
        {
            return Ok(None);
        }
        let mut sources = Vec::new();
        let mut paths = None;
        for (index, source) in
            selection::source_paths(&plan.value.fields, plan.input.dictionary_space(&plan.key))?
                .into_iter()
                .enumerate()
        {
            sources.push(source.source);
            for entry in source.paths {
                union(
                    &mut paths,
                    Query::select()
                        .expr_as(constant(index as i32), "source")
                        .expr_as(constant(entry.priority), "priority")
                        .expr_as(constant(entry.family), "family")
                        .expr_as(entry.id, "path_id")
                        .to_owned(),
                );
            }
        }
        let paths = paths.ok_or(ItemError::InvalidPage)?;
        let mut with = WithClause::new();
        with.materialize(PATHS, paths.clone());
        Ok(Some(Self {
            plan,
            sources,
            with,
            paths,
            unit_predicate: None,
        }))
    }

    fn item_matching(&self, unit: &str) -> ItemResult<Cond> {
        let plan = self.plan;
        query_dsl::item_matches(&plan.input, &plan.key, &plan.value.query, unit)
    }

    fn raw_candidate(
        &self,
        source: &DateSourceSelector,
        range: bool,
        mut query: SelectStatement,
    ) -> ItemResult<(SelectStatement, Expr)> {
        let (steps, owner) = source.traversal().ok_or(ItemError::InvalidPage)?;
        let owner_kind = match owner {
            DateSourceOwner::Target => OwnerKind::Item,
            DateSourceOwner::Edge => OwnerKind::Edge,
        };
        query
            .and_where(
                col("seek_time", "space_id").eq(self.plan.input.dictionary_space(&self.plan.key)),
            )
            .and_where(
                col("seek_time", "owner_kind").eq(Expr::Constant(owner_kind.as_i64().into())),
            )
            .and_where(col("seek_time", "path_id").eq(col("p", "path_id")));
        if range {
            query
                .and_where(col("seek_time", "time_key").gte(col("r", "lo")))
                .and_where(col("seek_time", "time_key").lt(col("r", "hi")));
        }
        // A higher-priority path on this SAME raw owner and exact selector is
        // a necessary exclusion. Other owners/selectors cannot justify pruning.
        // This is intentionally followed by the full unit proof below.
        let earlier = Query::select()
            .expr(constant(1))
            .from_as(Alias::new(PATHS), "pp")
            .cross_join(self.plan.input.table_as(QueryTable::Time, "seek_prior"))
            .and_where(col("pp", "source").eq(col("p", "source")))
            .and_where(col("pp", "priority").lt(col("p", "priority")))
            .and_where(
                col("seek_prior", "space_id").eq(self.plan.input.dictionary_space(&self.plan.key)),
            )
            .and_where(col("seek_prior", "owner_kind").eq(col("seek_time", "owner_kind")))
            .and_where(col("seek_prior", "owner_key").eq(col("seek_time", "owner_key")))
            .and_where(col("seek_prior", "path_id").eq(col("pp", "path_id")))
            .to_owned();
        query.and_where(Expr::exists(earlier).not());
        let key = col("seek_time", "owner_key");
        let unit = if steps.is_empty() {
            key
        } else {
            self.plan.graph().reverse_key(
                &mut query,
                steps,
                "seek",
                query_dsl::ReverseFrom::Owner(owner, key),
            )?
        };
        Ok((query, unit))
    }

    fn candidate(
        &self,
        source: &DateSourceSelector,
        range: bool,
        order: Option<Order>,
    ) -> ItemResult<SelectStatement> {
        let query = Query::select()
            .expr(col("seek_time", "time_key"))
            .from(self.plan.input.table_as(QueryTable::Time, "seek_time"))
            .to_owned();
        let (mut query, key) = self.raw_candidate(source, range, query)?;
        let unit = "seek_unit";
        query_dsl::Graph::new(&self.plan.input, &self.plan.key, true)
            .item(&mut query, unit, "local_id", key);
        if let Some(predicate) = &self.unit_predicate {
            query.cond_where(predicate.clone());
        } else {
            let admitted = Query::select()
                .expr(constant(1))
                .from_as(Alias::new(UNITS), "admitted")
                .and_where(col("admitted", "unit_key").eq(col(unit, "local_id")))
                .and_where(col("admitted", "unit_id").eq(col(unit, "item_id")))
                .to_owned();
            query.and_where(Expr::exists(admitted));
        }
        let local_unit = Query::select()
            .expr_as(col(unit, "item_id"), "unit_id")
            .expr_as(col(unit, "local_id"), "unit_key")
            .to_owned();
        let with = self.plan.local_dates(local_unit)?;
        let mut proof = Query::select();
        proof
            .expr(constant(1))
            .from_as(Alias::new(SELECTED), "d")
            .and_where(col("d", "priority").eq(col("p", "priority")))
            .and_where(col("d", "time_key").eq(col("seek_time", "time_key")));
        if let Some(filter) = &self.plan.calendar_member_filter {
            proof.and_where(sql::filter_dates(
                &self.plan.calendar,
                filter,
                Query::select()
                    .expr(constant(1))
                    .from_as(Alias::new(SELECTED), "d")
                    .to_owned(),
            )?);
        }
        query.and_where(Expr::exists(proof.with_cte(with).to_owned()));
        if let Some(order) = order {
            query.order_by(("seek_time", "time_key"), order);
        }
        Ok(query.limit(1).to_owned())
    }

    fn unknown(&self) -> ItemResult<SelectStatement> {
        let mut unknown = Query::select();
        if self.unit_predicate.is_some() {
            // Time cannot witness an undated Item. Stream the original admitted
            // units for this one EXISTS; the known-date probes never reference it.
            unknown
                .from_as("date_units", "u")
                .with_cte(self.plan.admitted.clone());
        } else {
            unknown.from_as(Alias::new(UNITS), "u");
        }
        unknown
            .expr(constant(1))
            .and_where(self.plan.no_raw_dates(col("u", "unit_key"))?)
            .limit(1);
        // No known-date filter admits an unknown unit. All and Unknown do.
        if matches!(&self.plan.calendar_member_filter, Some(filter)
            if !matches!(filter, DateMemberFilter::All | DateMemberFilter::Group { key: DateGroupKey::Unknown }))
        {
            unknown.and_where(Expr::Constant(false.into()));
        }
        Ok(unknown)
    }
}

/// Budget failure chooses the established general strategy; it is not a query
/// validation failure. Group callers may then shrink their normal bucket batch.
fn bounded(select: SelectStatement) -> Option<SelectStatement> {
    [DbBackend::Sqlite, DbBackend::Postgres]
        .into_iter()
        .all(|backend| graph_queries::require_bindings(backend, &select).is_ok())
        .then_some(select)
}

/// A range-bounded candidate relation, not completed date membership. No
/// admitted-unit materialization or global ranking is needed: strict fields and
/// the complete local date proof still run before the consumer's page limit.
pub(super) fn member_candidates(
    plan: &selection::Selection,
    filter: &DateMemberFilter,
    groups: &[ItemGroupConstraint],
) -> ItemResult<Option<SelectStatement>> {
    if !matches!(plan.value.unit, DateUnitSelector::Identity)
        || plan.calendar_filter.is_some()
        || !plan.source_groups.is_empty()
        || !filter.bounded_range()
    {
        return Ok(None);
    }
    let Some(mut seek) = Seek::paths(plan)? else {
        return Ok(None);
    };
    let bounds = sql::calendar_bounds(&plan.calendar, filter)?;
    let mut ranges = None;
    for (family, lo, hi) in bounds.intervals() {
        union(
            &mut ranges,
            Query::select()
                .expr_as(constant(family), "family")
                .expr_as(Expr::Constant(lo.into()), "lo")
                .expr_as(Expr::Constant(hi.into()), "hi")
                .take(),
        );
    }
    let mut candidates = None;
    if let Some(group) = group_owners(&plan.input, &plan.key, groups)? {
        let (with, owners) = scoped_paths(group, seek.paths.clone());
        seek.with = with;
        candidates = Some(owners);
    }
    for (index, source) in seek.sources.iter().enumerate() {
        let query = Query::select()
            .from_as(Alias::new(PATHS), "p")
            .cross_join("date_member_ranges".into_table_ref().alias("r"))
            .cross_join(plan.input.table_as(QueryTable::Time, "seek_time"))
            .and_where(col("p", "source").eq(constant(index as i32)))
            .and_where(col("p", "family").eq(col("r", "family")))
            .to_owned();
        let (mut query, key) = seek.raw_candidate(source, true, query)?;
        query.expr_as(key, "unit_key");
        union(&mut candidates, query);
    }
    seek.with
        .define("date_member_ranges", ranges.ok_or(ItemError::InvalidPage)?);
    let mut units = Query::select();
    units
        .expr_as(col("i", "item_id"), "unit_id")
        .column(("candidate", "unit_key"))
        .from_subquery(candidates.ok_or(ItemError::InvalidPage)?, "candidate")
        .cross_join(plan.input.table_as(QueryTable::Item, "i"))
        .and_where(col("i", "space_id").eq(plan.input.dictionary_space(&plan.key)))
        .and_where(col("i", "local_id").eq(col("candidate", "unit_key")))
        .and_where(col("i", "alive").eq(Expr::Constant(true.into())))
        .cond_where(seek.item_matching("i")?)
        .distinct();
    Ok(bounded(units.with_cte(seek.with).to_owned()))
}

/// A positive relation target group on the Identity Item is a necessary
/// condition already checked by the consumer. Prefer the shortest positive
/// traversal because a single work or creator target is far narrower than a
/// whole-provider scan.
pub(in crate::items) fn target_group_owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<Option<SelectStatement>> {
    let Some((steps, id)) = groups
        .iter()
        .filter_map(|group| match (&group.selector, &group.key) {
            (ItemGroupSelector::Target { steps }, ItemGroupKey::Target { id })
                if !steps.is_empty() =>
            {
                Some((steps.as_slice(), id.as_str()))
            }
            _ => None,
        })
        .min_by_key(|(steps, _)| steps.len())
    else {
        return Ok(None);
    };
    let space = input.dictionary_space(key);
    let mut query = Query::select();
    query
        .from(input.table_as(QueryTable::Item, "group_target"))
        .and_where(col("group_target", "space_id").eq(space.clone()))
        .and_where(col("group_target", "alive").eq(Expr::Constant(true.into())))
        .and_where(col("group_target", "item_id").eq(physical_keys::uuid_bytes(id)?));
    let mut current = "group_target".to_owned();
    let mut unit_key = None;
    for (i, step) in steps.iter().enumerate().rev() {
        let edge = format!("group_rel_e{i}");
        let (from, to) = step.endpoints();
        query
            .cross_join(input.table_as(QueryTable::Edge, &edge))
            .and_where(col(&edge, "space_id").eq(space.clone()))
            .and_where(col(&edge, "alive").eq(Expr::Constant(true.into())))
            .and_where(
                col(&edge, "relation_id")
                    .eq(physical_keys::name_expr(space.clone(), &step.relation)),
            )
            .and_where(col(&edge, to).eq(col(&current, "local_id")));
        let previous = col(&edge, from);
        if i == 0 {
            unit_key = Some(previous);
        } else {
            let mid = format!("group_rel_t{}", i - 1);
            query
                .cross_join(input.table_as(QueryTable::Item, &mid))
                .and_where(col(&mid, "space_id").eq(space.clone()))
                .and_where(col(&mid, "alive").eq(Expr::Constant(true.into())))
                .and_where(col(&mid, "local_id").eq(previous));
            current = mid;
        }
    }
    query
        .expr_as(unit_key.ok_or(ItemError::InvalidPage)?, "unit_key")
        .distinct();
    Ok(Some(query))
}

/// A positive relation target or unit property group on the Identity Item is a
/// necessary condition already checked by the consumer. Missing groups cannot
/// use it. Prefer the shortest positive relation traversal because a single
/// work or creator target is narrower than a broad property bucket.
pub(in crate::items) fn group_owners(
    input: &QuerySource,
    key: &ItemSpaceKey,
    groups: &[ItemGroupConstraint],
) -> ItemResult<Option<SelectStatement>> {
    if let Some(query) = target_group_owners(input, key, groups)? {
        return Ok(Some(query));
    }
    let Some((path, value)) = groups
        .iter()
        .find_map(|group| match (&group.selector, &group.key) {
            (
                ItemGroupSelector::Property {
                    source: DateSourceSelector::Unit,
                    path,
                },
                ItemGroupKey::Scalar { value },
            ) => Some((path, value)),
            _ => None,
        })
    else {
        return Ok(None);
    };
    let value = eav::Value::from_scalar(value)?;
    let alias = "group_prop";
    Ok(Some(
        Query::select()
            .expr_as(col(alias, "owner_key"), "unit_key")
            .from(input.table_as(value.table(), alias))
            .cond_where(input.scope(key, alias))
            .and_where(col(alias, "owner_kind").eq(Expr::Constant(OwnerKind::Item.as_i64().into())))
            .and_where(
                col(alias, "path_id")
                    .eq(physical_keys::path_expr(input.dictionary_space(key), path)?),
            )
            .cond_where(value.condition(alias, ItemPropertyOperator::Eq)?)
            .take(),
    ))
}

fn scoped_paths(
    mut group: SelectStatement,
    paths: SelectStatement,
) -> (WithClause, SelectStatement) {
    let overflow = Expr::exists(
        rows(GROUP_KEYS, "g")
            .expr(constant(1))
            .offset(GROUP_KEY_LIMIT)
            .limit(1)
            .take(),
    );
    let mut with = WithClause::new();
    with.materialize(GROUP_KEYS, group.limit(GROUP_KEY_LIMIT + 1).take());
    // Gate the path relation itself. A narrow group must neither enumerate
    // the date range nor start the reverse traversal of related date owners.
    with.materialize(
        PATHS,
        Query::select()
            .columns(["source", "priority", "family", "path_id"].map(|name| ("p", name)))
            .from_subquery(paths, "p")
            .and_where(overflow.clone())
            .take(),
    );
    let owners = rows(GROUP_KEYS, "g")
        .column(("g", "unit_key"))
        .and_where(overflow.not())
        .take();
    (with, owners)
}

pub(super) fn extent(plan: &selection::Selection) -> ItemResult<Option<SelectStatement>> {
    // Only the unparented Year root reads extent; children use parent bounds.
    Seek::calendar_select(plan, true, extent_select)
}

fn extent_select(seek: &Seek<'_>) -> ItemResult<SelectStatement> {
    let mut endpoints = None;
    for (index, source) in seek.sources.iter().enumerate() {
        union(
            &mut endpoints,
            Query::select()
                .expr(col("p", "family"))
                .expr_as(
                    Expr::from(seek.candidate(source, false, Some(Order::Asc))?),
                    "lo",
                )
                .expr_as(
                    Expr::from(seek.candidate(source, false, Some(Order::Desc))?),
                    "hi",
                )
                .from_as(Alias::new(PATHS), "p")
                .and_where(col("p", "source").eq(constant(index as i32)))
                .to_owned(),
        );
    }
    // At most sixteen paths, each with two LIMIT 1 endpoints. There is no
    // ordering/ranking/materialization of the complete selected-date relation.
    let unknown = seek.unknown()?;
    let mut with = seek.with.clone();
    with.materialize(
        "date_seek_extrema",
        endpoints.ok_or(ItemError::InvalidPage)?,
    );
    let mut query = Query::select();
    query.from_as("date_seek_extrema", "e");
    for (family, label) in [(0, "instant"), (1, "civil")] {
        let lo: Expr = Expr::case(col("e", "family").eq(constant(family)), col("e", "lo")).into();
        let hi: Expr = Expr::case(col("e", "family").eq(constant(family)), col("e", "hi")).into();
        query
            .expr_as(lo.min(), Alias::new(format!("lo_{label}")))
            .expr_as(hi.max(), Alias::new(format!("hi_{label}")));
    }
    query.expr_as(Expr::exists(unknown), "has_unknown");
    Ok(query.with_cte(with).to_owned())
}

pub(super) fn groups(
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<Option<SelectStatement>> {
    let year_root = matches!(
        buckets.first().map(|bucket| bucket.key),
        Some(DateGroupKey::Year { .. })
    );
    Seek::calendar_select(plan, year_root, |seek| {
        group_select(seek, buckets, direction, limit)
    })
}

fn group_select(
    seek: &Seek<'_>,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<SelectStatement> {
    let mut condition = Cond::any();
    for (index, source) in seek.sources.iter().enumerate() {
        condition = condition.add(
            Cond::all()
                .add(col("p", "source").eq(constant(index as i32)))
                .add(Expr::exists(seek.candidate(source, true, None)?)),
        );
    }
    let dates = Query::select()
        .expr(constant(1))
        .from_as(Alias::new(PATHS), "p")
        .and_where(col("p", "family").eq(col("r", "family")))
        .cond_where(condition)
        .to_owned();
    sql::group_page(seek.with.clone(), buckets, direction, limit, dates)
}
