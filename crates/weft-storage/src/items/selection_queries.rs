//! Generic selected-unit grouping and terminal assertion paging in one snapshot.
mod assertions;
mod composite;
pub(in crate::items) mod groups;
pub(in crate::items) mod plan;
mod related;
pub(in crate::items) mod validate;

use super::{
    crdt, date_queries, graph_index, graph_queries, graph_schema, queries,
    query_source::{QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, Func, JoinType, Order, Query, SelectStatement, UnionType,
        WithClause,
    },
};
use serde::{Deserialize, Serialize};

const CURSOR_VERSION: u8 = 4;

use query_dsl::{BindRelations, Graph, Snapshot, col, count_rows, field, rows};
use query_dsl::{hex, unhex};

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Position {
    #[default]
    Start,
    Group {
        key: groups::Position,
    },
    Member {
        cursor: String,
    },
    Assertion {
        position: assertions::Position,
    },
}
type Cursor = query_dsl::PageCursor<Position, CURSOR_VERSION>;

use composite::Scope;
#[derive(Clone, Copy)]
enum Operation<'a> {
    Groups(&'a ItemGroupSelector, ItemSortDirection),
    Members(&'a ItemSelectionMemberRequest),
    Count(DateCountMode),
    Assertions(&'a ItemAssertionRequest),
}

/// The SQL operation and its anchored input are independent. Groups and counts
/// use the same compiler for selected Items and selected terminal assertions.
#[derive(Clone, Copy)]
struct Request<'a> {
    scope: Scope<'a>,
    op: Operation<'a>,
    after: &'a str,
    limit: u32,
}

impl Request<'_> {
    fn validate(self) -> ItemResult<()> {
        query_dsl::validate_page(self.after, self.limit)?;
        let mut budget = self.scope.budget()?;
        match self.op {
            Operation::Groups(selector, _) => budget.selector(selector),
            Operation::Members(r) if r.order.len() > 4 => Err(ItemError::InvalidPage),
            Operation::Assertions(r) => assertions::validate_order(&r.order),
            _ => Ok(()),
        }
    }

    fn build_statement(
        self,
        read: Snapshot<'_>,
        plan: &mut plan::Plan,
        selector: Option<ItemGroupSelector>,
    ) -> ItemResult<(SelectStatement, Cursor, Option<graph_queries::DateOrdering>)> {
        let cursor = |plan: &plan::Plan, binding: String| {
            Cursor::new(
                self.after,
                query_dsl::fingerprint(&binding)?,
                plan.input.version().clone(),
            )
        };
        let mut ordering = None;
        let (mut select, cursor) = match self.op {
            Operation::Groups(_, direction) => {
                let selector = selector.ok_or(ItemError::InvalidPage)?;
                let tag = self.scope.tag("groups", "assertion_groups");
                let cursor = cursor(plan, plan.binding(read.key, &(tag, &selector, direction))?)?;
                let select = cursor.group_select(plan, &selector, direction, self.limit)?;
                (select, cursor)
            }
            Operation::Members(request) => {
                let order = graph_queries::date_order_query(&request.order)?;
                let cursor = cursor(plan, plan.binding(read.key, &("members", &order))?)?;
                let after = match &cursor.position {
                    Position::Start => "",
                    Position::Member { cursor } => cursor,
                    _ => return Err(ItemError::InvalidPage),
                };
                plan.add_order(order.clone());
                let sorted =
                    graph_queries::DateOrdering::new(order, cursor.binding.clone(), after)?;
                let page = request.member_page(plan, &sorted)?;
                ordering = Some(sorted);
                (page, cursor)
            }
            Operation::Count(mode) => {
                let select = match self.scope {
                    Scope::Units(_) => plan.finish(count_rows(plan::units(), mode, "count_units")),
                    Scope::Assertions(_) => assertions::count(plan, mode),
                };
                (
                    select,
                    cursor(plan, plan.binding(read.key, &("count", mode))?)?,
                )
            }
            Operation::Assertions(request) => {
                for key in &request.order {
                    if let ItemAssertionOrder::EdgeInteger { path, .. } = key {
                        plan.add_index(path);
                    }
                }
                let binding =
                    plan.binding(read.key, &("assertions", &request.order, &request.identity))?;
                let cursor = cursor(plan, binding)?;
                let after = match &cursor.position {
                    Position::Start => None,
                    Position::Assertion { position } => Some(position),
                    _ => return Err(ItemError::InvalidPage),
                };
                (assertions::select(plan, request, after)?, cursor)
            }
        };
        if cursor.done {
            select.and_where(Expr::Constant(false.into()));
        }
        Ok((select, cursor, ordering))
    }

    async fn prepare(self, read: Snapshot<'_>) -> ItemResult<Prepared> {
        let group = match self.op {
            Operation::Groups(selector, _) => Some(selector),
            _ => None,
        };
        let (mut plan, selector) = self.scope.plan(read, group).await?;
        let (mut select, mut cursor, mut ordering) =
            self.build_statement(read, &mut plan, selector)?;
        // Budget the COMPLETE composed statement (including both reverse and forward
        // assertion traversals, hydration, ordering, and cursor witnesses) before
        // committing to a reverse step driver; fall back to forward-only if it fits.
        if (plan.used_step_driver || plan.reverse_group_driver.is_some())
            && graph_queries::require_bindings(read.input.backend(), &select).is_err()
        {
            let (mut fallback_plan, fallback_selector) =
                self.scope.plan_without_reverse_driver(read, group).await?;
            let (fallback_select, fallback_cursor, fallback_ordering) =
                self.build_statement(read, &mut fallback_plan, fallback_selector)?;
            plan = fallback_plan;
            select = fallback_select;
            cursor = fallback_cursor;
            ordering = fallback_ordering;
        }
        plan.admit(read.tx).await?;
        graph_queries::require_bindings(read.input.backend(), &select)?;
        Ok(Prepared {
            select,
            cursor,
            ordering,
            date: plan.date,
        })
    }
}

// The public structs retain their distinct wire shapes. These projections
// borrow their common inputs without cloning possibly recursive predicates.
macro_rules! query_requests {
    (@op Groups, $r:ident) => { Operation::Groups(&$r.selector, $r.direction) };
    (@op Count, $r:ident) => { Operation::Count($r.mode) };
    (@op $page:ident, $r:ident) => { Operation::$page($r) };
    (@window Count, $r:ident) => { ("", 1) };
    (@window $page:ident, $r:ident) => { ($r.after.as_str(), $r.limit) };
    ($($ty:ty => $scope:ident($field:ident) $op:ident, $bound:ident;)+) => {$(
        impl $ty {
            fn query(&self) -> Request<'_> {
                let (after, limit) = query_requests!(@window $op, self);
                Request {
                    scope: Scope::$scope(&self.$field),
                    op: query_requests!(@op $op, self),
                    after,
                    limit,
                }
            }
            pub fn validate(&self) -> ItemResult<()> {
                self.query().validate()?;
                $bound(self)
            }
        }
    )+};
}
fn command(request: &impl Serialize) -> ItemResult<()> {
    transport::bounded_json(request, MAX_ITEM_COMMAND_BYTES).map(drop)
}
fn page_command(request: &impl Serialize) -> ItemResult<()> {
    command(request).map_err(|_| ItemError::InvalidPage)
}
query_requests! {
    ItemGroupRequest => Units(scope) Groups, page_command;
    ItemAssertionGroupRequest => Assertions(selection) Groups, command;
    ItemSelectionCountRequest => Units(scope) Count, page_command;
    ItemAssertionCountRequest => Assertions(selection) Count, command;
    ItemSelectionMemberRequest => Units(scope) Members, page_command;
    ItemAssertionRequest => Assertions(selection) Assertions, page_command;
}

impl ItemSelectionExplainRequest {
    fn query(&self) -> Request<'_> {
        match self {
            Self::Groups { request } => request.query(),
            Self::Members { request } => request.query(),
            Self::Count { request } => request.query(),
            Self::Assertions { request } => request.query(),
        }
    }
    pub fn validate(&self) -> ItemResult<()> {
        // Size bounds apply to the request payload on both real reads and EXPLAIN.
        match self {
            Self::Groups { request } => request.validate(),
            Self::Members { request } => request.validate(),
            Self::Count { request } => request.validate(),
            Self::Assertions { request } => request.validate(),
        }
    }
}

struct Prepared {
    select: SelectStatement,
    cursor: Cursor,
    ordering: Option<graph_queries::DateOrdering>,
    date: Option<date_queries::DateUnitPlan>,
}

fn bounded<T: Serialize>(value: T) -> ItemResult<T> {
    transport::bounded_json(&value, MAX_ITEM_PAGE_BYTES)?;
    Ok(value)
}

impl Cursor {
    fn group_select(
        &self,
        plan: &plan::Plan,
        selector: &ItemGroupSelector,
        direction: ItemSortDirection,
        limit: u32,
    ) -> ItemResult<SelectStatement> {
        let after = match &self.position {
            Position::Start => None,
            Position::Group { key } => Some(key),
            _ => return Err(ItemError::InvalidPage),
        };
        groups::select(plan, selector, direction, after, limit)
    }
    fn groups(&mut self, rows: Vec<QueryResult>, limit: u32) -> ItemResult<ItemGroupPage> {
        let entries = self.page(rows, limit, groups::group_key, |row, _| {
            Ok(Position::Group {
                key: groups::Position::row(row)?,
            })
        })?;
        bounded(ItemGroupPage {
            entries,
            through: self.encode()?,
            has_more: !self.done,
            version: self.stamp.clone(),
        })
    }
}

impl Store {
    query_dsl::snapshot_reads! {
        item_selection_groups / item_selection_groups_checked(ItemGroupRequest) -> ItemGroupPage: read;
        item_selection_members / item_selection_members_checked(ItemSelectionMemberRequest) -> ItemSelectionMemberPage: read;
        item_selection_count / item_selection_count_checked(ItemSelectionCountRequest) -> DateCount: read;
    }

    pub async fn item_selection_assertions(
        &self,
        key: &ItemSpaceKey,
        request: &ItemAssertionRequest,
    ) -> ItemResult<ItemAssertionPage> {
        request.validate()?;
        #[cfg(not(target_arch = "wasm32"))]
        let mut pending = None;
        let page = self
            .read_item_query(key, Some(&request.selection.expected), async |read| {
                let prepared = request.query().prepare(read).await?;
                #[cfg(not(target_arch = "wasm32"))]
                if let Some(pin) = &self.item_read_snapshot
                    && request.identity.is_none()
                    && request.limit >= MAX_ITEM_PAGE - 1
                    && !prepared.cursor.done
                {
                    let (page, state) = pin.assertion_page(read, request, prepared).await?;
                    pending = Some((pin, state));
                    return Ok(page);
                }
                let rows = read.all(&prepared.select).await?;
                request.page(prepared, rows)
            })
            .await?;
        // A failed or cancelled savepoint cannot publish a continuation
        // referencing TEMP keys that SQLite may have rolled back.
        #[cfg(not(target_arch = "wasm32"))]
        if let Some((pin, state)) = pending {
            *pin.assertions.lock().unwrap_or_else(|e| e.into_inner()) = state;
        }
        Ok(page)
    }

    /// Use the same snapshot, expected version, cursor and production statement as the corresponding read.
    pub async fn item_selection_explain(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSelectionExplainRequest,
    ) -> ItemResult<Vec<String>> {
        request.validate()?;
        let query = request.query();
        self.read_item_query(key, query.scope.expected(), async |read| {
            let plan = query.prepare(read).await?;
            bounded(query_dsl::explain(read.tx, plan.select).await?)
        })
        .await
    }
}

impl Request<'_> {
    async fn groups(self, read: Snapshot<'_>) -> ItemResult<ItemGroupPage> {
        let mut plan = self.prepare(read).await?;
        plan.cursor
            .groups(read.all(&plan.select).await?, self.limit)
    }
    async fn count(self, read: Snapshot<'_>, mode: DateCountMode) -> ItemResult<DateCount> {
        let plan = self.prepare(read).await?;
        query_dsl::count(read.tx, &plan.select, mode).await
    }
}
impl ItemGroupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemGroupPage> {
        self.query().groups(read).await
    }
}
impl ItemSelectionMemberRequest {
    fn member_page(
        &self,
        plan: &plan::Plan,
        order: &graph_queries::DateOrdering,
    ) -> ItemResult<SelectStatement> {
        let graph = plan.graph(true);
        let backend = plan.input.backend();
        if let Some(date) = &plan.date
            && let Some(page) = date.ordered_unknown_page(self, order, backend)?
        {
            return Ok(page);
        }
        let unit = col("u", "unit_id");
        let mut page = rows("selection_units", "u");
        if plan.undriven_item_stream && self.order.is_empty() {
            // `selection_base` drives directly from the full live `weft_item`
            // stream without a narrower index driver. Joining, ordering, and
            // keyset-seeking directly on `u.unit_id` lets SQLite/PostgreSQL
            // push `item_id > ?` into `weft_item_visible` and satisfy
            // `ORDER BY item_id ASC LIMIT N` without a full scan + temp sort
            // per page.
            graph.item(&mut page, "i", "item_id", unit);
            query_dsl::item_summary(&mut page, "i");
            page.order_by(("u", "unit_id"), Order::Asc)
                .limit(u64::from(self.limit) + 1);
            order.apply_unit_id_stream(&mut page)?;
        } else {
            // Preserve the admitted driver when a continuation also bounds Item UUID.
            graph.item(
                &mut page,
                "i",
                "item_id",
                Func::coalesce([unit.clone(), unit]).into(),
            );
            query_dsl::item_summary(&mut page, "i");
            page.order_by(("i", "item_id"), Order::Asc)
                .limit(u64::from(self.limit) + 1);
            order.apply(&plan.input, &mut page, &plan.key, backend)?;
        }
        Ok(plan.finish(page))
    }

    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemSelectionMemberPage> {
        let Prepared {
            select,
            mut cursor,
            ordering,
            ..
        } = self.query().prepare(read).await?;
        let ordering = ordering.ok_or(ItemError::InvalidPage)?;
        let entries = cursor.page(
            read.all(&select).await?,
            self.limit,
            queries::summary,
            |row, item| {
                Ok(Position::Member {
                    cursor: ordering.encode(row, item)?,
                })
            },
        )?;
        bounded(ItemSelectionMemberPage {
            entries,
            through: cursor.encode()?,
            has_more: !cursor.done,
            version: cursor.stamp,
        })
    }
}

impl ItemSelectionCountRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<DateCount> {
        self.query().count(read, self.mode).await
    }
}

impl ItemAssertionRequest {
    fn page(&self, prepared: Prepared, rows: Vec<QueryResult>) -> ItemResult<ItemAssertionPage> {
        let Prepared {
            mut cursor, date, ..
        } = prepared;
        let entries = cursor.page(
            rows,
            self.limit,
            |row| {
                let (field_used, family) = match &date {
                    Some(date) => date.field_metadata(row.try_get("", "date_priority")?)?,
                    None => (None, None),
                };
                Ok(ItemAssertion {
                    field_used,
                    family,
                    unit_id: physical_keys::uuid_result(row, "", "unit_id")?,
                    item: queries::summary(row)?,
                    edge: queries::edge_value(row)?,
                })
            },
            |row, _| {
                Ok(Position::Assertion {
                    position: assertions::Position::row(row, &self.order)?,
                })
            },
        )?;
        bounded(ItemAssertionPage {
            entries,
            through: cursor.encode()?,
            has_more: !cursor.done,
            version: cursor.stamp,
        })
    }
}
