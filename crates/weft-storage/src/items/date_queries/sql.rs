//! Shared production SELECT builders used by execution and EXPLAIN.
use super::*;

pub(super) fn integer(value: i64) -> Vec<u8> {
    // The existing projection's exact ordered signed-integer encoding.
    format!("{:017x}", i128::from(value) + (1_i128 << 63)).into_bytes()
}

pub(super) fn decode_integer(value: &[u8]) -> ItemResult<i64> {
    if value.len() != 17 || value[0] != b'0' {
        return Err(ItemError::Schema);
    }
    let text = std::str::from_utf8(value).map_err(|_| ItemError::Schema)?;
    let encoded = i128::from_str_radix(text, 16).map_err(|_| ItemError::Schema)?;
    i64::try_from(encoded - (1_i128 << 63)).map_err(|_| ItemError::Schema)
}

fn range(family: i32, lo: i64, hi: i64) -> Cond {
    Cond::all()
        .add(col("d", "family").eq(family))
        .add(col("d", "time_key").gte(integer(lo)))
        .add(col("d", "time_key").lt(integer(hi)))
}

pub(super) fn dates_for_unit(unit: &UnitKey) -> SelectStatement {
    selected_dates_for_unit(unit, "date_selected")
}

fn selected_dates_for_unit(unit: &UnitKey, selected: &str) -> SelectStatement {
    Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new(selected), Alias::new("d"))
        .cond_where(unit.equal("d", "u"))
        .to_owned()
}

/// The same range semantics apply to strict fields and browse membership.
/// The caller's `u` alias carries all keys of the admitted unit context.
pub(super) fn date_filter(
    calendar: &calendar::Calendar,
    unit: &UnitKey,
    filter: &DateMemberFilter,
    selected: &str,
) -> ItemResult<Expr> {
    let mut dates = selected_dates_for_unit(unit, selected);
    match filter {
        DateMemberFilter::All => return Ok(Expr::val(true)),
        DateMemberFilter::Group {
            key: DateGroupKey::Unknown,
        } => return Ok(Expr::exists(dates).not()),
        DateMemberFilter::Group { key } => {
            let bucket = calendar.bucket(*key)?;
            let mut condition = Cond::any().add(range(1, bucket.start_day, bucket.end_day));
            for (lo, hi) in bucket.instants {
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
        DateMemberFilter::CalendarRange { start_day, end_day } => {
            let selected = calendar.range(*start_day, *end_day)?;
            let mut condition = Cond::any().add(range(1, selected.start_day, selected.end_day));
            for (lo, hi) in selected.instants {
                condition = condition.add(range(0, lo, hi));
            }
            dates.cond_where(condition);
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
    let mut page = member_ids(plan, filter)?;
    // Keep the admitted units ahead of this summary lookup in SQLite. Flattening
    // must not move a resumed Item range ahead of the selective candidate driver.
    page.clear_selects()
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .cond_where(
            Cond::all()
                .add(col("i", "app_id").eq(&key.app_id))
                .add(col("i", "workspace_id").eq(&key.workspace_id))
                .add(col("i", "item_id").eq(col("u", "unit_id")))
                .add(col("i", "alive").eq(true)),
        );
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
        .chain(["app_id", "workspace_id", "title_sort"])
    {
        page.expr_as(col("i", column), Alias::new(column));
    }
    plan.unit_key.project(&mut page, "u", true);
    page.order_by((Alias::new("u"), Alias::new("unit_id")), Order::Asc)
        .limit(u64::from(limit) + 1);
    ordering.apply(input, &mut page, backend)?;
    let mut with = plan.with_member_page(input, key, filter, page)?;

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
    ordering.apply(input, &mut select, backend)?;
    Ok(select.with_cte(with).to_owned())
}

pub(super) fn count(
    plan: &selection::Selection,
    request: &DateCountRequest,
) -> ItemResult<SelectStatement> {
    let mut units = member_ids(plan, &request.filter)?;
    if let DateCountMode::Threshold { threshold } = request.mode {
        units.limit(u64::from(threshold) + 1);
    }
    Ok(plan.finish(
        Query::select()
            .expr_as(Expr::val(1).count(), Alias::new("n"))
            .from_subquery(units, Alias::new("count_units"))
            .to_owned(),
    ))
}

pub(super) fn extent(plan: &selection::Selection) -> SelectStatement {
    let mut select = Query::select();
    // ORDER BY ... LIMIT 1 computes SQL extrema on BLOB/BYTEA identically.
    // PostgreSQL has no MIN(bytea), so do not coerce exact integers to floats
    // or install a backend-specific aggregate. Only four boundary keys return.
    for (family, label) in [(0, "instant"), (1, "civil")] {
        for (order, bound) in [(Order::Asc, "lo"), (Order::Desc, "hi")] {
            let mut endpoint = Query::select()
                .column((Alias::new("u"), Alias::new("time_key")))
                .from_as(Alias::new("date_selected"), Alias::new("u"))
                .and_where(col("u", "family").eq(family))
                .order_by((Alias::new("u"), Alias::new("time_key")), order)
                .limit(1)
                .to_owned();
            calendar_membership(plan, &mut endpoint);
            select.expr_as(Expr::from(endpoint), Alias::new(format!("{bound}_{label}")));
        }
    }
    plan.finish(select)
}

pub(super) fn groups(
    plan: &selection::Selection,
    buckets: &[calendar::Bucket],
    direction: ItemSortDirection,
    limit: usize,
) -> ItemResult<SelectStatement> {
    let mut ranges: Option<SelectStatement> = None;
    for bucket in buckets {
        let values = std::iter::once((1, bucket.start_day, bucket.end_day))
            .chain(bucket.instants.iter().map(|(lo, hi)| (0, *lo, *hi)));
        for (family, lo, hi) in values {
            let row = Query::select()
                .expr_as(Expr::val(bucket.start_day), Alias::new("bucket_day"))
                .expr_as(Expr::val(family), Alias::new("family"))
                .expr_as(Expr::val(integer(lo)), Alias::new("lo"))
                .expr_as(Expr::val(integer(hi)), Alias::new("hi"))
                .to_owned();
            if let Some(ranges) = &mut ranges {
                ranges.union(UnionType::All, row);
            } else {
                ranges = Some(row);
            }
        }
    }
    let mut with = plan.with.clone();
    with.cte(selection::cte(
        "date_ranges",
        ranges.ok_or(ItemError::InvalidPage)?,
    ));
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

pub(super) fn unknown(plan: &selection::Selection) -> SelectStatement {
    let mut units = Query::select()
        .expr(Expr::val(1))
        .from_as(Alias::new("date_units"), Alias::new("u"))
        .and_where(Expr::exists(dates_for_unit(&plan.unit_key)).not())
        .limit(1)
        .to_owned();
    calendar_membership(plan, &mut units);
    plan.finish(units)
}

fn calendar_membership(plan: &selection::Selection, query: &mut SelectStatement) {
    if let Some(filter) = &plan.calendar_filter {
        query.and_where(filter.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_projection_encoding_has_no_float_or_rounding_step() {
        let values = [i64::MIN, -1, 0, 1, 9_007_199_254_740_993, i64::MAX];
        let keys = values.map(integer);
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        for (value, key) in values.into_iter().zip(keys) {
            assert_eq!(decode_integer(&key).unwrap(), value);
        }
    }
}
