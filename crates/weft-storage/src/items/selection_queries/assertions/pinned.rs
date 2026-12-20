//! Only an immutable SQLite pin can reuse ordered assertion keys or unit dates.
use super::*;
use crate::repository::PinnedItemReads;
use std::collections::VecDeque;

pub(super) mod day_scan;

// Eight pages and one lookahead, each holding three UUIDs and a date priority.
// Keep potentially large edge properties out of the window.
pub(super) const WINDOW_ROWS: usize = MAX_ITEM_PAGE as usize * 8 + 1;
const WINDOW_BYTES: usize = WINDOW_ROWS * size_of::<AssertionKey>();
const _: () = assert!(PinnedDays::LIMIT * size_of::<UnitDate>() <= WINDOW_BYTES);

impl PinnedAssertions {
    async fn day_select(
        &mut self,
        read: Snapshot<'_>,
        request: &ItemAssertionRequest,
    ) -> ItemResult<Option<SelectStatement>> {
        let scope = &request.selection.scope;
        let ItemSelection::Dated {
            selection,
            filter:
                DateMemberFilter::Group {
                    key: day @ DateGroupKey::Day { .. },
                },
        } = &scope.selection
        else {
            return Ok(None);
        };
        if request.selection.dates.is_some()
            || !request.after.is_empty()
            || !matches!(selection.unit, DateUnitSelector::Identity)
            || !matches!(selection.query.scope, ItemQueryScope::All)
            || graph_queries::predicates::has_ids(&selection.query.predicate)
            || graph_queries::predicates::has_ids(&scope.unit_predicate)
            || !scope
                .groups
                .iter()
                .any(|g| matches!(g.key, ItemGroupKey::Target { .. }))
        {
            return Ok(None);
        }
        // Keep the complete raw selection, including generations, paths,
        // groups and snapshot. Only the requested day varies between siblings.
        let mut shared = request.selection.clone();
        if let ItemSelection::Dated { filter, .. } = &mut shared.scope.selection {
            *filter = DateMemberFilter::All;
        }
        let fingerprint = query_dsl::fingerprint(&(read.key, shared, &request.order))?;
        let Some((_, days)) = self.days.as_mut().filter(|(id, _)| *id == fingerprint) else {
            self.days = Some((fingerprint, PinnedDays::First(*day)));
            return Ok(None);
        };
        if matches!(days, PinnedDays::First(first) if first != day) {
            *days = Self::collect_days(read, scope).await?;
        }
        let Some(source) = days.candidates(read, &selection.group_tz, *day)? else {
            return Ok(None);
        };
        // The original statement has already been admitted, including its
        // bindings. The narrower statement has its own complete bind budget.
        let plan = plan::Plan::day_assertions(read, &request.selection, source)?;
        let select = select(&plan, request, None)?;
        Ok(
            graph_queries::require_bindings(read.input.backend(), &select)
                .is_ok()
                .then_some(select),
        )
    }

    async fn collect_days(
        read: Snapshot<'_>,
        scope: &ItemSelectionScope,
    ) -> ItemResult<PinnedDays> {
        let mut anchor = plan::Plan::new(read.input, read.key, scope)?;
        let Some(mut owners) =
            date_queries::target_group_owners(read.input, read.key, &anchor.scope.groups)?
        else {
            return Ok(PinnedDays::Skipped);
        };
        // Bound the group before the calendar's window functions, even if
        // most units have no dates. Never rank a truncated group.
        owners.offset(PinnedDays::LIMIT as u64).limit(1);
        if graph_queries::require_bindings(read.input.backend(), &owners).is_err()
            || !read.all(&owners).await?.is_empty()
        {
            return Ok(PinnedDays::Skipped);
        }
        let date = anchor.date.take().ok_or(ItemError::Schema)?;
        let Some(units) = anchor.date_units(&date, true)? else {
            return Ok(PinnedDays::Skipped);
        };
        PinnedDays::collect(read, date, units).await
    }
}

impl AssertionKey {
    fn from_row(row: QueryResult) -> Option<Self> {
        let id = |column| row.try_get::<Vec<u8>>("", column).ok()?.try_into().ok();
        Some(Self {
            unit: id("unit_id")?,
            edge: id("edge_id")?,
            item: id("item_id")?,
            priority: row.try_get("", "date_priority").ok()?,
        })
    }
}

impl PinnedItemReads {
    pub(in crate::items::selection_queries) async fn assertion_page(
        &self,
        read: Snapshot<'_>,
        request: &ItemAssertionRequest,
        prepared: Prepared,
    ) -> ItemResult<(ItemAssertionPage, PinnedAssertions)> {
        // Preparation already checked the normalized binding and snapshot stamp.
        // Match the raw inputs too, allowing only the page length to change.
        let fingerprint = query_dsl::fingerprint(&(read.key, &request.selection, &request.order))?;
        let limit = request.limit as usize;
        let mut state =
            std::mem::take(&mut *self.assertions.lock().unwrap_or_else(|e| e.into_inner()));
        let cached = match state.window.take() {
            Some(window) => {
                window
                    .resume(read, &fingerprint, &request.after, limit)
                    .await?
            }
            None => None,
        };
        let mut window = match cached {
            Some(window) => window,
            None => {
                let mut keys = state
                    .day_select(read, request)
                    .await?
                    .unwrap_or_else(|| prepared.select.clone());
                keys.clear_selects()
                    .columns([
                        ("a", "unit_id"),
                        ("a", "edge_id"),
                        ("a", "item_id"),
                        ("a", "date_priority"),
                    ])
                    .limit(WINDOW_ROWS as u64);
                #[cfg(test)]
                self.assertion_scans
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                #[cfg(test)]
                let start = std::time::Instant::now();
                let (rows, scan) = if PinnedDayScan::applies(&request.selection) {
                    let scan = PinnedDayScan::capture(read, keys).await?;
                    (scan.window(read).await?, Some(scan))
                } else {
                    (read.all(&keys).await?, None)
                };
                #[cfg(test)]
                self.assertion_scan_ns.fetch_add(
                    start.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                // A malformed future key must not fail an earlier page. Leave
                // error ordering to the normal page reader in that case.
                let Some(window) = PinnedAssertionWindow::new(fingerprint, rows, scan) else {
                    if PinnedDayScan::applies(&request.selection) {
                        PinnedDayScan::clear(read).await?;
                    }
                    let rows = read.all(&prepared.select).await?;
                    return Ok((request.page(prepared, rows)?, state));
                };
                window
            }
        };
        let rows = window.hydrate(read, request).await?;
        let page = request.page(prepared, rows)?;
        if window.complete && window.scan.take().is_some() {
            PinnedDayScan::clear(read).await?;
        }
        if page.has_more {
            // The byte budget can split a page before the requested row count.
            window.rows.drain(..page.entries.len());
            if let Some(scan) = &mut window.scan {
                scan.through += page.entries.len() as i64;
            }
            window.through.clone_from(&page.through);
            // A continuation always takes precedence within this pin's budget.
            if let Some((_, days)) = &mut state.days
                && let PinnedDays::Complete(dates) = &*days
                && window.rows.capacity() * size_of::<AssertionKey>() + size_of_val(&**dates)
                    > WINDOW_BYTES
            {
                *days = PinnedDays::Skipped;
            }
            state.window = Some(window);
        }
        Ok((page, state))
    }
}

impl PinnedAssertionWindow {
    async fn resume(
        mut self,
        read: Snapshot<'_>,
        fingerprint: &str,
        after: &str,
        limit: usize,
    ) -> ItemResult<Option<Self>> {
        if self.fingerprint != fingerprint || self.through != after {
            if self.scan.is_some() {
                PinnedDayScan::clear(read).await?;
            }
            return Ok(None);
        }
        if self.complete || self.rows.len() > limit {
            return Ok(Some(self));
        }
        let Some(scan) = self.scan.take() else {
            return Ok(None);
        };
        // Without a lookahead, a capped prefix cannot prove the final page.
        if scan.capped && scan.remaining() <= limit {
            return Ok(None);
        }
        drop(self);
        let rows = scan.window(read).await?;
        Ok(Self::new(fingerprint.to_owned(), rows, Some(scan)))
    }

    fn new(
        fingerprint: String,
        keys: Vec<QueryResult>,
        scan: Option<PinnedDayScan>,
    ) -> Option<Self> {
        let mut rows = VecDeque::with_capacity(keys.len());
        for key in keys {
            rows.push_back(AssertionKey::from_row(key)?);
        }
        Some(Self {
            fingerprint,
            through: String::new(),
            complete: scan.as_ref().map_or(rows.len() < WINDOW_ROWS, |scan| {
                !scan.capped && scan.remaining() == rows.len()
            }),
            scan,
            rows,
        })
    }

    async fn hydrate(
        &self,
        read: Snapshot<'_>,
        request: &ItemAssertionRequest,
    ) -> ItemResult<Vec<QueryResult>> {
        if self.rows.is_empty() {
            return Ok(Vec::new());
        }
        let count = self.rows.len().min(request.limit as usize + 1);
        let values = self.rows.iter().take(count).map(|key| {
            (
                key.unit.to_vec(),
                key.edge.to_vec(),
                key.item.to_vec(),
                key.priority,
            )
        });
        let ids = Query::select()
            .from_values(values, "keys")
            .expr_as(col("keys", "column1"), "unit_id")
            .expr_as(col("keys", "column2"), "edge_id")
            .expr_as(col("keys", "column3"), "item_id")
            .expr_as(col("keys", "column4"), "date_priority")
            .take();
        let mut with = WithClause::new();
        with.define("selection_assertions", ids);
        let select = ordered(read.input, read.key, with, request, None)?;
        let rows = read.all(&select).await?;
        if rows.len() != count {
            return Err(ItemError::Schema);
        }
        Ok(rows)
    }
}
