//! Shared production SELECT builders used by execution and EXPLAIN.
use super::*;

fn range(family: i32, lo: i64, hi: i64) -> Cond {
    Cond::all()
        .add(col("d", "family").eq(family))
        .add(col("d", "time_key").gte(lo))
        .add(col("d", "time_key").lt(hi))
}

pub(super) fn dates_for_unit(unit: &UnitKey) -> SelectStatement {
    selected_dates_for_unit(unit, "date_selected")
}

pub(super) fn selected_dates_for_unit(unit: &UnitKey, selected: &str) -> SelectStatement {
    let mut dates = Query::select();
    dates
        .expr(Expr::val(1))
        .from_as(Alias::new(selected), "d")
        .cond_where(unit.equal("d", "u"));
    if matches!(unit, UnitKey::Item) {
        // Preserve UUID identity while carrying the outer key through inlined
        // date relations to their Type/Property candidate owner lookups.
        dates.and_where(col("d", "unit_key").eq(col("u", "unit_key")));
    }
    dates
}

/// The same range semantics apply to strict fields and browse membership.
/// The caller's `u` alias carries all keys of the admitted unit context.
pub(super) fn date_filter(
    calendar: &calendar::Calendar,
    unit: &UnitKey,
    filter: &DateMemberFilter,
    selected: &str,
) -> ItemResult<Expr> {
    filter_dates(calendar, filter, selected_dates_for_unit(unit, selected))
}

/// Share the calendar's supported civil bounds and exact UTC offset intervals
/// between final membership and the bounded Time-owner driver.
pub(super) fn calendar_bounds(
    calendar: &calendar::Calendar,
    filter: &DateMemberFilter,
) -> ItemResult<calendar::CalendarRange> {
    match filter {
        DateMemberFilter::Group { key } => calendar.bucket_range(*key),
        DateMemberFilter::CalendarRange { start_day, end_day } => {
            calendar.range(*start_day, *end_day)
        }
        _ => Err(ItemError::InvalidPage),
    }
}

/// Apply the same date semantics to a global or correlated selected-date query.
pub(super) fn filter_dates(
    calendar: &calendar::Calendar,
    filter: &DateMemberFilter,
    mut dates: SelectStatement,
) -> ItemResult<Expr> {
    match filter {
        DateMemberFilter::All => return Ok(Expr::val(true)),
        DateMemberFilter::Group {
            key: DateGroupKey::Unknown,
        } => return Ok(Expr::exists(dates).not()),
        DateMemberFilter::Group { .. } | DateMemberFilter::CalendarRange { .. } => {
            let selected = calendar_bounds(calendar, filter)?;
            let condition = selected
                .intervals()
                .fold(Cond::any(), |condition, (family, lo, hi)| {
                    condition.add(range(family, lo, hi))
                });
            dates.cond_where(condition);
        }
        DateMemberFilter::InstantRange { start_ms, end_ms } => {
            if start_ms >= end_ms {
                return Err(ItemError::InvalidPage);
            }
            for value in [*start_ms, *end_ms] {
                jiff::Timestamp::from_millisecond(value).map_err(|_| ItemError::InvalidPage)?;
            }
            dates.cond_where(range(0, *start_ms, *end_ms));
        }
        DateMemberFilter::CivilRange { start_day, end_day } => {
            if start_day >= end_day {
                return Err(ItemError::InvalidPage);
            }
            calendar::from_day(*start_day)?;
            calendar::from_day(*end_day)?;
            dates.cond_where(range(1, *start_day, *end_day));
        }
    }
    Ok(Expr::exists(dates))
}

pub(super) fn member_ids(
    plan: &selection::Selection,
    filter: &DateMemberFilter,
) -> ItemResult<SelectStatement> {
    let mut select = Query::select();
    plan.unit_key.project(&mut select, "u", true);
    Ok(select
        .from_as("date_units", "u")
        .and_where(date_filter(
            &plan.calendar,
            &plan.unit_key,
            filter,
            "date_selected",
        )?)
        .to_owned())
}

/// All consumers filter the same unique units. The small range driver only
/// narrows admission; every candidate still needs the complete local date
/// proof. Consumers supply their final projection and its binding budget.
enum Budget {
    Direct(DbBackend),
    Count,
    Embedded,
}
impl Budget {
    fn accepts(&self, query: &SelectStatement, general: Option<&SelectStatement>) -> bool {
        if let Self::Direct(backend) = self {
            return graph_queries::require_bindings(*backend, query).is_ok();
        }
        [DbBackend::Sqlite, DbBackend::Postgres]
            .into_iter()
            .all(|backend| {
                let used = graph_queries::binding_count(backend, query);
                used.is_ok_and(|used| {
                    used <= graph_queries::MAX_BINDINGS
                        && general.is_none_or(|q| {
                            graph_queries::binding_count(backend, q)
                                .is_ok_and(|other| used <= other)
                        })
                })
            })
    }
}
fn choose_members(
    plan: &selection::Selection,
    filter: &DateMemberFilter,
    groups: &[ItemGroupConstraint],
    finish: impl Fn(SelectStatement, WithClause) -> ItemResult<SelectStatement>,
    budget: Budget,
) -> ItemResult<SelectStatement> {
    let units = |filter: &DateMemberFilter| member_ids(plan, filter);
    let broad = || {
        let with = if !matches!(budget, Budget::Count) && matches!(filter, DateMemberFilter::All) {
            plan.admitted.clone()
        } else {
            plan.with()
        };
        finish(units(filter)?, with)
    };
    let local = if matches!(budget, Budget::Count) && !plan.has_required_ids() {
        plan.unit_membership(filter)?
    } else {
        plan.member_membership(filter)?
    };
    let Some(proof) = local else { return broad() };
    // Embedded membership must leave room for its consumer's own parameters.
    // Standalone pages only pay to build the global query if both drivers overflow.
    let general = matches!(budget, Budget::Embedded).then(broad).transpose()?;
    let mut narrowed = units(&DateMemberFilter::All)?;
    narrowed.and_where(proof);
    let drivers = (!groups.is_empty())
        .then_some(groups)
        .into_iter()
        .chain([&[][..]]);
    for groups in drivers {
        if let Some(source) = plan.member_candidates(filter, groups)? {
            let candidate = finish(narrowed.clone(), plan.admitted_units(Some(source))?)?;
            if budget.accepts(&candidate, general.as_ref()) {
                return Ok(candidate);
            }
        }
    }
    let local = finish(narrowed, plan.admitted.clone())?;
    if budget.accepts(&local, general.as_ref()) {
        Ok(local)
    } else {
        general.map(Ok).unwrap_or_else(broad)
    }
}

pub(super) fn members(
    plan: &selection::Selection,
    filter: &DateMemberFilter,
    ordering: &graph_queries::DateOrdering,
    backend: DbBackend,
    limit: u32,
) -> ItemResult<SelectStatement> {
    choose_members(
        plan,
        filter,
        &[],
        |page, with| member_page(plan, ordering, backend, limit, with, page),
        Budget::Direct(backend),
    )
}

fn member_page(
    plan: &selection::Selection,
    ordering: &graph_queries::DateOrdering,
    backend: DbBackend,
    limit: u32,
    with: WithClause,
    mut page: SelectStatement,
) -> ItemResult<SelectStatement> {
    let (input, key) = (&plan.input, &plan.key);
    // Keep the admitted units ahead of this summary lookup in SQLite. Flattening
    // must not move a resumed Item range ahead of the selective candidate driver.
    page.clear_selects();
    Graph::new(input, key, true).item(&mut page, "i", "item_id", col("u", "unit_id"));
    if matches!(plan.unit_key, UnitKey::Item) {
        // Local and global Item units carry the same snapshot's private key.
        // Keep summary lookup a point query even with a resumed UUID range.
        page.and_where(col("i", "local_id").eq(col("u", "unit_key")));
    }
    query_dsl::item_summary(&mut page, "i");
    page.columns(["space_id", "local_id", "title_sort", "shuffle_key"].map(|c| ("i", c)));
    plan.unit_key.project(&mut page, "u", true);
    page.expr_as(col("i", "local_id"), "unit_key");
    page.order_by(("u", "unit_id"), Order::Asc)
        .limit(u64::from(limit) + 1);
    ordering.apply(input, &mut page, key, backend)?;
    let mut with = plan.annotate_page(with, page)?;

    // AnyInRange may select several dates, but all have the same priority for
    // a complete unit key. Collapse them before joining the bounded Item page.
    let mut priorities = Query::select();
    plan.unit_key.project(&mut priorities, "d", false);
    priorities
        .expr(col("d", "priority"))
        .from_as("date_member_selected", "d")
        .distinct();
    with.materialize("date_member_priorities", priorities);

    let mut select = Query::select();
    select.from_as("date_member_page", "i").join_as(
        JoinType::LeftJoin,
        "date_member_priorities",
        "d",
        plan.unit_key.equal("d", "i"),
    );
    query_dsl::item_summary(&mut select, "i");
    select
        .expr_as(col("d", "priority"), "date_priority")
        .order_by(("i", "item_id"), Order::Asc);
    // Restore explicit output order after the join using the existing ordering
    // and cursor engine. Its inputs now contain at most limit+1 admitted units.
    ordering.apply(input, &mut select, key, backend)?;
    Ok(select.with_cte(with).to_owned())
}

/// The generic selection consumer must also avoid the global browse relation.
/// It adds its own group/predicate/page bindings after this call, so an optional
/// strategy may not increase this relation's parameter count on either backend.
pub(super) fn selection_members(
    plan: &selection::Selection,
    filter: &DateMemberFilter,
    groups: &[ItemGroupConstraint],
) -> ItemResult<SelectStatement> {
    choose_members(
        plan,
        filter,
        groups,
        |mut query, with| Ok(query.with_cte(with).take()),
        Budget::Embedded,
    )
}

pub(super) fn count(
    plan: &selection::Selection,
    request: &DateCountRequest,
) -> ItemResult<SelectStatement> {
    let filter = &request.filter;
    choose_members(
        plan,
        filter,
        &[],
        |units, with| {
            Ok(count_rows(units, request.mode, "count_units")
                .with_cte(with)
                .take())
        },
        Budget::Count,
    )
}

pub(super) fn extent(plan: &selection::Selection) -> SelectStatement {
    let mut select = Query::select();
    select.from_as("date_selected", "u");
    // Scan admitted dates once for all four native-i64 boundaries. A missing
    // family (including an empty relation) still yields NULL, as before.
    for (family, label) in [(0, "instant"), (1, "civil")] {
        let time: Expr = Expr::case(col("u", "family").eq(family), col("u", "time_key")).into();
        select
            .expr_as(time.clone().min(), Alias::new(format!("lo_{label}")))
            .expr_as(time.max(), Alias::new(format!("hi_{label}")));
    }
    select.expr_as(Expr::exists(unknown_units(plan)), "has_unknown");
    calendar_membership(plan, &mut select);
    plan.finish_extent(select)
}

pub(super) fn has_more_units(plan: &selection::Selection, limit: u64) -> SelectStatement {
    Query::select()
        .expr(Expr::Constant(1.into()))
        .from("date_units")
        .limit(1)
        .offset(limit)
        .with_cte(plan.probe_admitted().clone())
        .take()
}

pub(super) fn groups(
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<SelectStatement> {
    let mut exists = Query::select()
        .expr(Expr::val(1))
        .from_as("date_selected", "u")
        .and_where(col("u", "family").eq(col("r", "family")))
        .and_where(col("u", "time_key").gte(col("r", "lo")))
        .and_where(col("u", "time_key").lt(col("r", "hi")))
        .to_owned();
    calendar_membership(plan, &mut exists);
    group_page(plan.with(), buckets, direction, limit, exists)
}

pub(super) fn groups_materialized(
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<SelectStatement> {
    let mut exists = Query::select()
        .expr(Expr::val(1))
        .from_as("date_selected", "u")
        .and_where(col("u", "family").eq(col("r", "family")))
        .and_where(col("u", "time_key").gte(col("r", "lo")))
        .and_where(col("u", "time_key").lt(col("r", "hi")))
        .to_owned();
    calendar_membership(plan, &mut exists);
    group_page(
        plan.with_materialized_selected(),
        buckets,
        direction,
        limit,
        exists,
    )
}

pub(super) fn group_page(
    mut with: WithClause,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
    matches: SelectStatement,
) -> ItemResult<SelectStatement> {
    with.define("date_ranges", ranges(buckets)?);
    let column = ("r", "bucket_day");
    Ok(rows("date_ranges", "r")
        .column(column)
        .and_where(Expr::exists(matches))
        .group_by_col(column)
        .order_by(column, direction.sql_order())
        .limit(limit as u64 + 1)
        .with_cte(with)
        .take())
}

pub(super) fn interval_row(family: Expr, lo: i64, hi: i64) -> SelectStatement {
    Query::select()
        .expr_as(family, "family")
        .expr_as(Expr::val(lo), "lo")
        .expr_as(Expr::val(hi), "hi")
        .take()
}

pub(super) fn ranges(buckets: &[calendar::Bucket]) -> ItemResult<SelectStatement> {
    let mut ranges: Option<SelectStatement> = None;
    for bucket in buckets {
        for (family, lo, hi) in bucket.range.intervals() {
            let mut row = interval_row(Expr::val(family), lo, hi);
            row.expr_as(Expr::val(bucket.range.start_day), "bucket_day");
            union(&mut ranges, row);
        }
    }
    ranges.ok_or(ItemError::InvalidPage)
}

fn unknown_units(plan: &selection::Selection) -> SelectStatement {
    let mut units = Query::select()
        .expr(Expr::val(1))
        .from_as("date_units", "u")
        .and_where(Expr::exists(dates_for_unit(&plan.unit_key)).not())
        .limit(1)
        .to_owned();
    calendar_membership(plan, &mut units);
    units
}

fn calendar_membership(plan: &selection::Selection, query: &mut SelectStatement) {
    if let Some(filter) = &plan.calendar_filter {
        query.and_where(filter.clone());
    }
}

pub(super) fn union(target: &mut Option<SelectStatement>, query: SelectStatement) {
    match target {
        Some(first) => {
            first.union(UnionType::All, query);
        }
        None => *target = Some(query),
    }
}
