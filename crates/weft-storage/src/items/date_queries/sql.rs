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
        .from_as(Alias::new(selected), Alias::new("d"))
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
        DateMemberFilter::Group { key } => {
            let bucket = calendar.bucket(*key)?;
            Ok(calendar::CalendarRange {
                start_day: bucket.start_day,
                end_day: bucket.end_day,
                instants: bucket.instants,
            })
        }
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
            let mut condition = Cond::any().add(range(1, selected.start_day, selected.end_day));
            for (lo, hi) in selected.instants {
                condition = condition.add(range(0, lo, hi));
            }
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
        .from_as(Alias::new("date_units"), Alias::new("u"))
        .and_where(date_filter(
            &plan.calendar,
            &plan.unit_key,
            filter,
            "date_selected",
        )?)
        .to_owned())
}

pub(super) fn members(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    filter: &DateMemberFilter,
    ordering: &graph_queries::DateOrdering,
    backend: DbBackend,
    limit: u32,
) -> ItemResult<SelectStatement> {
    let selected = plan.member_candidates(input, key, filter)?;
    let bounded = selected.is_some();
    let select = members_with_units(
        input, key, plan, filter, ordering, backend, limit, selected, true,
    )?;
    // Check the completed page, including annotations and keyset predicates.
    // Drop the optional driver first, then the local proof if either exceeds
    // the budget of a query still supported by the general strategy.
    if graph_queries::require_bindings(backend, &select).is_ok() {
        return Ok(select);
    }
    if bounded {
        let select = members_with_units(
            input, key, plan, filter, ordering, backend, limit, None, true,
        )?;
        if graph_queries::require_bindings(backend, &select).is_ok() {
            return Ok(select);
        }
    }
    members_with_units(
        input, key, plan, filter, ordering, backend, limit, None, false,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the independent query inputs explicit at this private SQL builder."
)]
fn members_with_units(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    filter: &DateMemberFilter,
    ordering: &graph_queries::DateOrdering,
    backend: DbBackend,
    limit: u32,
    selected_units: Option<SelectStatement>,
    local: bool,
) -> ItemResult<SelectStatement> {
    let membership = if local {
        plan.member_membership(input, key, filter)?
    } else {
        None
    };
    let global_filter = if membership.is_some() {
        // The correlated predicate replaces only global browse membership.
        // Reuse the admitted units and completed-page annotation path from All.
        &DateMemberFilter::All
    } else {
        filter
    };
    let mut page = member_ids(plan, global_filter)?;
    if let Some(membership) = membership {
        page.and_where(membership);
    }
    // Keep the admitted units ahead of this summary lookup in SQLite. Flattening
    // must not move a resumed Item range ahead of the selective candidate driver.
    page.clear_selects()
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .cond_where(
            Cond::all()
                .add(input.scope(key, "i"))
                .add(col("i", "item_id").eq(col("u", "unit_id")))
                .add(col("i", "alive").eq(true)),
        );
    if matches!(plan.unit_key, UnitKey::Item) {
        // Local and global Item units carry the same snapshot's private key.
        // Keep summary lookup a point query even with a resumed UUID range.
        page.and_where(col("i", "local_id").eq(col("u", "unit_key")));
    }
    let summary_columns = [
        "item_id",
        "kind",
        "types",
        "title",
        "file_hash",
        "file_size",
        "media_type",
        "alive",
    ];
    for column in summary_columns
        .into_iter()
        .chain(["space_id", "local_id", "title_sort"])
    {
        page.expr_as(col("i", column), Alias::new(column));
    }
    plan.unit_key.project(&mut page, "u", true);
    page.expr_as(col("i", "local_id"), Alias::new("unit_key"));
    page.order_by((Alias::new("u"), Alias::new("unit_id")), Order::Asc)
        .limit(u64::from(limit) + 1);
    ordering.apply(input, &mut page, key, backend)?;
    let mut with = plan.with_member_page(input, key, global_filter, page, selected_units)?;

    // AnyInRange may select several dates, but all have the same priority for
    // a complete unit key. Collapse them before joining the bounded Item page.
    let mut priorities = Query::select();
    plan.unit_key.project(&mut priorities, "d", false);
    priorities
        .expr(col("d", "priority"))
        .from_as(Alias::new("date_member_selected"), Alias::new("d"))
        .distinct();
    with.cte(
        selection::cte("date_member_priorities", priorities)
            .materialized(true)
            .to_owned(),
    );

    let mut select = Query::select();
    select
        .from_as(Alias::new("date_member_page"), Alias::new("i"))
        .join_as(
            JoinType::LeftJoin,
            Alias::new("date_member_priorities"),
            Alias::new("d"),
            plan.unit_key.equal("d", "i"),
        );
    for column in summary_columns {
        select.expr_as(col("i", column), Alias::new(column));
    }
    select
        .expr_as(col("d", "priority"), Alias::new("date_priority"))
        .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc);
    // Restore explicit output order after the join using the existing ordering
    // and cursor engine. Its inputs now contain at most limit+1 admitted units.
    ordering.apply(input, &mut select, key, backend)?;
    Ok(select.with_cte(with).to_owned())
}

/// The generic selection consumer must also avoid the global browse relation.
/// It adds its own group/predicate/page bindings after this call, so an optional
/// strategy may not increase this relation's parameter count on either backend.
pub(super) fn selection_members(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    filter: &DateMemberFilter,
) -> ItemResult<SelectStatement> {
    let general = plan.finish(member_ids(plan, filter)?);
    let mut members = Query::select();
    plan.unit_key.project(&mut members, "u", true);
    members.from_as(Alias::new("date_units"), Alias::new("u"));
    if matches!(filter, DateMemberFilter::All) {
        return Ok(members.with_cte(plan.admitted.clone()).to_owned());
    }
    let Some(membership) = plan.member_membership(input, key, filter)? else {
        return Ok(general);
    };
    members.and_where(membership);
    if let Some(units) = plan.member_candidates(input, key, filter)? {
        let with = selection::admitted_relations(
            input,
            key,
            &plan.value,
            &plan.calendar,
            Some(units),
            None,
            &plan.unit_key,
            &plan.source_groups,
        )?;
        let candidate = members.clone().with_cte(with).to_owned();
        if nonexpanding_bindings(&candidate, &general) {
            return Ok(candidate);
        }
    }
    let candidate = members.with_cte(plan.admitted.clone()).to_owned();
    if nonexpanding_bindings(&candidate, &general) {
        return Ok(candidate);
    }
    Ok(general)
}

fn nonexpanding_bindings(candidate: &SelectStatement, general: &SelectStatement) -> bool {
    [DbBackend::Sqlite, DbBackend::Postgres]
        .into_iter()
        .all(|backend| {
            let count = |select: &SelectStatement| match backend {
                DbBackend::Sqlite => select.build(SqliteQueryBuilder).1.0.len(),
                DbBackend::Postgres => select.build(PostgresQueryBuilder).1.0.len(),
                _ => unreachable!(),
            };
            count(candidate) <= count(general)
                && graph_queries::require_bindings(backend, candidate).is_ok()
        })
}

pub(super) fn count(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    request: &DateCountRequest,
) -> ItemResult<SelectStatement> {
    let selected = plan.bounded_unit_candidates(input, key, &request.filter)?;
    let bounded = selected.is_some();
    let select = count_with_units(input, key, plan, request, selected)?;
    if bounded
        && [DbBackend::Sqlite, DbBackend::Postgres]
            .into_iter()
            .any(|backend| graph_queries::require_bindings(backend, &select).is_err())
    {
        return count_with_units(input, key, plan, request, None);
    }
    Ok(select)
}

fn count_with_units(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    request: &DateCountRequest,
    selected_units: Option<SelectStatement>,
) -> ItemResult<SelectStatement> {
    let (mut units, with) =
        if let Some(membership) = plan.unit_membership(input, key, &request.filter)? {
            let mut units = member_ids(plan, &DateMemberFilter::All)?;
            units.and_where(membership);
            // Count needs admitted units and the same local date predicate as
            // members, without global browse dates or completed-page annotations.
            let with = selection::admitted_relations(
                input,
                key,
                &plan.value,
                &plan.calendar,
                selected_units,
                None,
                &plan.unit_key,
                &plan.source_groups,
            )?;
            (units, with)
        } else {
            (member_ids(plan, &request.filter)?, plan.with())
        };
    if let DateCountMode::Threshold { threshold } = request.mode {
        units.limit(u64::from(threshold) + 1);
    }
    Ok(Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("n"))
        .from_subquery(units, Alias::new("count_units"))
        .with_cte(with)
        .to_owned())
}

pub(super) fn extent(plan: &selection::Selection) -> SelectStatement {
    let mut select = Query::select();
    select.from_as(Alias::new("date_selected"), Alias::new("u"));
    // Scan admitted dates once for all four native-i64 boundaries. A missing
    // family (including an empty relation) still yields NULL, as before.
    for (family, label) in [(0, "instant"), (1, "civil")] {
        let time: Expr = Expr::case(col("u", "family").eq(family), col("u", "time_key")).into();
        select
            .expr_as(time.clone().min(), Alias::new(format!("lo_{label}")))
            .expr_as(time.max(), Alias::new(format!("hi_{label}")));
    }
    select.expr_as(Expr::exists(unknown_units(plan)), Alias::new("has_unknown"));
    calendar_membership(plan, &mut select);
    plan.finish_extent(select)
}

pub(super) fn groups(
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<SelectStatement> {
    let mut with = plan.with();
    with.cte(selection::cte("date_ranges", ranges(buckets)?));
    let mut exists = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("date_selected"), Alias::new("u"))
        .and_where(col("u", "family").eq(col("r", "family")))
        .and_where(col("u", "time_key").gte(col("r", "lo")))
        .and_where(col("u", "time_key").lt(col("r", "hi")))
        .to_owned();
    calendar_membership(plan, &mut exists);
    Ok(Query::select()
        .column((Alias::new("r"), Alias::new("bucket_day")))
        .from_as(Alias::new("date_ranges"), Alias::new("r"))
        .and_where(Expr::exists(exists))
        .group_by_col((Alias::new("r"), Alias::new("bucket_day")))
        .order_by(
            (Alias::new("r"), Alias::new("bucket_day")),
            if direction == ItemSortDirection::Asc {
                Order::Asc
            } else {
                Order::Desc
            },
        )
        .limit(limit as u64 + 1)
        .with_cte(with)
        .to_owned())
}

pub(super) fn ranges(buckets: &[calendar::Bucket]) -> ItemResult<SelectStatement> {
    let mut ranges: Option<SelectStatement> = None;
    for bucket in buckets {
        let values = std::iter::once((1, bucket.start_day, bucket.end_day))
            .chain(bucket.instants.iter().map(|(lo, hi)| (0, *lo, *hi)));
        for (family, lo, hi) in values {
            let row = Query::select()
                .expr_as(Expr::val(bucket.start_day), Alias::new("bucket_day"))
                .expr_as(Expr::val(family), Alias::new("family"))
                .expr_as(Expr::val(lo), Alias::new("lo"))
                .expr_as(Expr::val(hi), Alias::new("hi"))
                .to_owned();
            if let Some(ranges) = &mut ranges {
                ranges.union(UnionType::All, row);
            } else {
                ranges = Some(row);
            }
        }
    }
    ranges.ok_or(ItemError::InvalidPage)
}

fn unknown_units(plan: &selection::Selection) -> SelectStatement {
    let mut units = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("date_units"), Alias::new("u"))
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
