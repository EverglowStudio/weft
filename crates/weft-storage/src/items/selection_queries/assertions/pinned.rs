//! Only the immutable SQLite pin can reuse the ordered keys of its next pages.
use super::*;
use crate::repository::PinnedItemReads;
use std::collections::VecDeque;

// Eight pages and one lookahead, each holding three UUIDs and a date priority.
// Keep potentially large edge properties out of the window.
pub(super) const WINDOW_ROWS: usize = MAX_ITEM_PAGE as usize * 8 + 1;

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
    ) -> ItemResult<ItemAssertionPage> {
        // Preparation already checked the normalized binding and snapshot stamp.
        // Match the raw inputs too, allowing only the page length to change.
        let fingerprint = query_dsl::fingerprint(&(read.key, &request.selection, &request.order))?;
        let limit = request.limit as usize;
        let cached = self
            .assertions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .filter(|window| {
                window.fingerprint == fingerprint
                    && window.through == request.after
                    && (window.complete || window.rows.len() > limit)
            });
        let mut window = match cached {
            Some(window) => window,
            None => {
                let mut keys = prepared.select.clone();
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
                let rows = read.all(&keys).await?;
                // A malformed future key must not fail an earlier page. Leave
                // error ordering to the normal page reader in that case.
                let Some(window) = PinnedAssertionWindow::new(fingerprint, rows) else {
                    let rows = read.all(&prepared.select).await?;
                    return request.page(prepared, rows);
                };
                window
            }
        };
        let rows = window.hydrate(read, request).await?;
        let page = request.page(prepared, rows)?;
        if page.has_more {
            // The byte budget can split a page before the requested row count.
            window.rows.drain(..page.entries.len());
            window.through.clone_from(&page.through);
            *self.assertions.lock().unwrap_or_else(|e| e.into_inner()) = Some(window);
        }
        Ok(page)
    }
}

impl PinnedAssertionWindow {
    fn new(fingerprint: String, keys: Vec<QueryResult>) -> Option<Self> {
        let mut rows = VecDeque::with_capacity(keys.len());
        for key in keys {
            rows.push_back(AssertionKey::from_row(key)?);
        }
        Some(Self {
            fingerprint,
            through: String::new(),
            complete: rows.len() < WINDOW_ROWS,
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
