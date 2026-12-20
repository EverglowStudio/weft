//! A pin has one private SQLite connection. Its TEMP database lives for at
//! most that pin, even if a read is cancelled between windows. No projection,
//! cursor, property payload or file content is persisted here.
use super::*;
use sea_orm::sea_query::{ColumnDef, Table};

pub(in crate::items::selection_queries::assertions) const TABLE: &str = "pinned_day_keys";
const COLUMNS: [&str; 4] = ["unit_id", "edge_id", "item_id", "date_priority"];
// At most 3.5 MiB of typed keys, plus SQLite record, B-tree and journal
// overhead. Rust still reads only WINDOW_ROWS keys at a time. At the cap
// resume the admitted keyset query from the last *emitted* public cursor.
pub(in crate::items::selection_queries::assertions) const SCAN_ROWS: usize = 65_536;
const _: () = assert!(SCAN_ROWS * size_of::<AssertionKey>() <= 7 * 512 * 1024);

impl PinnedDayScan {
    pub(super) fn applies(selection: &ItemAssertionSelection) -> bool {
        let day = |filter: &DateMemberFilter| {
            matches!(
                filter,
                DateMemberFilter::Group {
                    key: DateGroupKey::Day { .. }
                }
            )
        };
        matches!(&selection.scope.selection, ItemSelection::Dated { filter, .. } if day(filter))
            || selection
                .dates
                .as_ref()
                .is_some_and(|dates| day(&dates.filter))
    }

    pub(super) async fn clear(read: Snapshot<'_>) -> ItemResult<()> {
        read.tx
            .execute(Query::delete().from_table(("temp", TABLE)))
            .await?;
        Ok(())
    }

    pub(super) async fn capture(read: Snapshot<'_>, mut keys: SelectStatement) -> ItemResult<Self> {
        keys.limit(SCAN_ROWS as u64);
        graph_queries::require_bindings(read.input.backend(), &keys)?;
        // INSERT ... SELECT assigns consecutive sequence numbers in the
        // complete SQL order, including null placement and UUID tie breaks.
        // Do not reuse numbers across completed scans on this connection.
        read.tx
            .execute(
                Table::create()
                    .table(TABLE)
                    .temporary()
                    .if_not_exists()
                    .col(
                        ColumnDef::new("seq")
                            .integer()
                            .primary_key()
                            .auto_increment(),
                    )
                    .col(ColumnDef::new("unit_id").blob())
                    .col(ColumnDef::new("edge_id").blob())
                    .col(ColumnDef::new("item_id").blob())
                    .col(ColumnDef::new("date_priority").integer()),
            )
            .await?;
        Self::clear(read).await?;
        let mut insert = Query::insert();
        insert
            .into_table(("temp", TABLE))
            .columns(COLUMNS)
            .select_from(keys)
            .map_err(|_| ItemError::Schema)?;
        let result = read.tx.execute(&insert).await?;
        let count = result.rows_affected() as i64;
        let end = result.last_insert_id() as i64;
        Ok(Self {
            through: end - count,
            end,
            capped: count == SCAN_ROWS as i64,
        })
    }

    pub(super) fn remaining(&self) -> usize {
        (self.end - self.through) as usize
    }

    pub(super) async fn window(&self, read: Snapshot<'_>) -> ItemResult<Vec<QueryResult>> {
        let count = self.remaining().min(WINDOW_ROWS);
        let keys = Query::select()
            .columns(COLUMNS)
            .from(("temp", TABLE))
            .and_where(Expr::col("seq").gt(self.through))
            .and_where(Expr::col("seq").lte(self.end))
            .order_by("seq", Order::Asc)
            .limit(count as u64)
            .take();
        let rows = read.all(&keys).await?;
        if rows.len() != count {
            return Err(ItemError::Schema);
        }
        Ok(rows)
    }
}
