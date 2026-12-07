//! Calendar scan cursors advance only through consumed buckets, including gaps.
use super::*;

// Unknown pending now means confirmed presence, not an outstanding SQL probe.
// Member cursors keep their independent shared version.
const GROUP_CURSOR_VERSION: u8 = 3;
// Narrow supplied unit sets (such as a single creator or channel group) are far
// faster to evaluate forward from `date_units` than by reverse-scanning the
// global `weft_item_eav_date` time index across every fallback field.
const FORWARD_UNIT_LIMIT: u64 = 16_384;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u8,
    binding: String,
    stamp: Stamp,
    extent: Option<(i64, i64)>,
    next: Option<DateGroupKey>,
    unknown_pending: bool,
    done: bool,
}

async fn extent(
    reads: &mut Reads<'_>,
    plan: &selection::Selection,
    prefer_forward: bool,
) -> ItemResult<(Option<(i64, i64)>, bool)> {
    let select = if prefer_forward {
        let forward = sql::extent(plan);
        if graph_queries::require_bindings(reads.tx.get_database_backend(), &forward).is_ok() {
            forward
        } else {
            seek::extent(plan)?.unwrap_or(forward)
        }
    } else {
        seek::extent(plan)?.unwrap_or_else(|| sql::extent(plan))
    };
    let rows = reads.all("date extent", &select).await?;
    let row = rows.first().ok_or(ItemError::Schema)?;
    let mut days = Vec::with_capacity(4);
    for name in ["lo_instant", "hi_instant", "lo_civil", "hi_civil"] {
        let value: Option<i64> = row.try_get("", name)?;
        if let Some(value) = value {
            if name.ends_with("instant") {
                let (lo, hi) = plan.calendar.instant_extent(value)?;
                days.extend([lo, hi]);
            } else {
                calendar::from_day(value)?;
                days.push(value);
            }
        }
    }
    Ok((
        days.iter().min().copied().zip(days.iter().max().copied()),
        row.try_get("", "has_unknown")?,
    ))
}

fn in_extent(key: DateGroupKey, extent: Option<(i64, i64)>) -> ItemResult<bool> {
    let Some((lo, hi)) = extent else {
        return Ok(false);
    };
    let (start, end) = calendar::day_bounds(key)?;
    Ok(start <= hi && end > lo)
}

fn advance(
    key: DateGroupKey,
    extent: Option<(i64, i64)>,
    direction: ItemSortDirection,
) -> ItemResult<Option<DateGroupKey>> {
    let Some((lo, hi)) = extent else {
        return Ok(None);
    };
    let (start, end) = calendar::day_bounds(key)?;
    let finished = match direction {
        ItemSortDirection::Asc => end > hi,
        ItemSortDirection::Desc => start <= lo,
    };
    if finished {
        return Ok(None);
    }
    Ok(Some(calendar::next(key, direction)?))
}

pub(super) async fn page(
    reads: &mut Reads<'_>,
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    request: &DateGroupRequest,
    stamp: Stamp,
) -> ItemResult<DateGroupPage> {
    let binding = fingerprint(
        key,
        plan,
        &(
            "groups",
            request.granularity,
            request.parent,
            request.direction,
        ),
    )?;
    let binding = query_dsl::fingerprint(&binding)?;
    page_bound(reads, plan, request, stamp, binding).await
}

async fn resolve_prefer_forward(
    cached: &mut Option<bool>,
    tx: &DatabaseTransaction,
    plan: &selection::Selection,
) -> ItemResult<bool> {
    if let Some(value) = *cached {
        return Ok(value);
    }
    let prefer = if plan.is_supplied_units() {
        let probe = sql::has_more_units(plan, FORWARD_UNIT_LIMIT);
        graph_queries::require_bindings(tx.get_database_backend(), &probe).is_ok()
            && db!(tx.query_all(&probe))?.is_empty()
    } else {
        false
    };
    *cached = Some(prefer);
    Ok(prefer)
}

pub(super) async fn page_bound(
    reads: &mut Reads<'_>,
    plan: &selection::Selection,
    request: &DateGroupRequest,
    stamp: Stamp,
    binding: String,
) -> ItemResult<DateGroupPage> {
    let parent = calendar::parent_bounds(request)?;
    let mut prefer_forward: Option<bool> = None;
    let mut cursor = if request.after.is_empty() {
        let (extent, unknown_pending) = match parent {
            Some(value) => (Some(value), false),
            None => {
                let forward = resolve_prefer_forward(&mut prefer_forward, reads.tx, plan).await?;
                extent(reads, plan, forward).await?
            }
        };
        let first = extent.map(|(lo, hi)| {
            if request.direction == ItemSortDirection::Asc {
                lo
            } else {
                hi
            }
        });
        let next = first
            .map(|day| calendar::key_at(day, request.granularity))
            .transpose()?;
        Cursor {
            version: GROUP_CURSOR_VERSION,
            binding,
            stamp,
            extent,
            next,
            unknown_pending,
            done: false,
        }
    } else {
        let cursor: Cursor = decode(&request.after)?;
        if cursor.version != GROUP_CURSOR_VERSION
            || cursor.binding != binding
            || cursor.stamp != stamp
        {
            return Err(ItemError::StaleVersion);
        }
        if let Some(next) = cursor.next {
            let day = calendar::day_bounds(next)?.0;
            if calendar::key_at(day, request.granularity)? != next
                || !in_extent(next, cursor.extent)?
            {
                return Err(ItemError::InvalidPage);
            }
        }
        if parent.is_some() && (cursor.extent != parent || cursor.unknown_pending) {
            return Err(ItemError::InvalidPage);
        }
        cursor
    };
    if cursor.done {
        return Ok(DateGroupPage {
            entries: vec![],
            through: encode(&cursor)?,
            has_more: false,
        });
    }
    let mut entries = Vec::new();
    for _ in 0..calendar::MAX_BATCHES {
        if entries.len() == request.limit as usize {
            break;
        }
        let Some(mut current) = cursor.next else {
            break;
        };
        let forward = resolve_prefer_forward(&mut prefer_forward, reads.tx, plan).await?;
        let mut buckets = Vec::new();
        for _ in 0..calendar::MAX_BUCKETS {
            buckets.push(plan.calendar.bucket(current)?);
            let Some(next) = advance(current, cursor.extent, request.direction)? else {
                break;
            };
            current = next;
        }
        let remaining = request.limit as usize - entries.len();
        // The final backend's exact bind count includes canonical predicates,
        // dates, source/units, and every repeated interval constant.
        let select = loop {
            let select = if forward {
                sql::groups_materialized(plan, &buckets, request.direction, remaining)?
            } else {
                match seek::groups(plan, &buckets, request.direction, remaining)? {
                    Some(select) => select,
                    None => sql::groups(plan, &buckets, request.direction, remaining)?,
                }
            };
            match graph_queries::require_bindings(reads.tx.get_database_backend(), &select) {
                Ok(()) => break select,
                Err(ItemError::InvalidPage) if buckets.len() > 1 => {
                    buckets.pop();
                }
                Err(ItemError::InvalidPage) if forward => {
                    // Forward windows bind space/ordinal parameters that calendar
                    // seek emits as SQL literals; try the seek path before failing.
                    prefer_forward = Some(false);
                    if let Some(seek_select) =
                        seek::groups(plan, &buckets, request.direction, remaining)?
                        && graph_queries::require_bindings(
                            reads.tx.get_database_backend(),
                            &seek_select,
                        )
                        .is_ok()
                    {
                        break seek_select;
                    }
                    return Err(ItemError::InvalidPage);
                }
                Err(error) => return Err(error),
            }
        };
        let rows = reads.all("date calendar window", &select).await?;
        let lookahead = rows.len() > remaining;
        for row in rows.iter().take(remaining) {
            let day: i64 = row.try_get("", "bucket_day")?;
            entries.push(calendar::key_at(day, request.granularity)?);
        }
        // A lookahead is not consumed. Resume immediately after the last
        // returned group, which remains within this same calendar batch.
        let consumed = if lookahead {
            *entries.last().ok_or(ItemError::Schema)?
        } else {
            buckets.last().ok_or(ItemError::Schema)?.key
        };
        cursor.next = advance(consumed, cursor.extent, request.direction)?;
        if lookahead {
            break;
        }
    }
    if cursor.next.is_none() && cursor.unknown_pending && entries.len() < request.limit as usize {
        entries.push(DateGroupKey::Unknown);
        cursor.unknown_pending = false;
    }
    cursor.done = cursor.next.is_none() && !cursor.unknown_pending;
    Ok(DateGroupPage {
        entries,
        through: encode(&cursor)?,
        has_more: !cursor.done,
    })
}
