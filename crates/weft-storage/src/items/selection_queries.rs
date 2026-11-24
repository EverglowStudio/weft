//! Generic selected-unit grouping and terminal assertion paging in one snapshot.
mod assertions;
mod composite;
pub(in crate::items) mod groups;
pub(in crate::items) mod plan;
mod related;
pub(in crate::items) mod validate;

use super::{
    crdt, date_queries, graph_index, graph_queries, graph_schema, queries,
    query_source::{OwnerRef, QuerySource, QueryTable},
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
use query_dsl::MAX_CURSOR;

use query_dsl::{BindRelations, Graph, Snapshot, col, count_rows, field, rows};
pub(in crate::items) fn direction_sql(value: ItemSortDirection) -> Order {
    match value {
        ItemSortDirection::Asc => Order::Asc,
        ItemSortDirection::Desc => Order::Desc,
    }
}
fn compare(key: Expr, saved: Expr, direction: ItemSortDirection) -> Expr {
    match direction {
        ItemSortDirection::Asc => key.gt(saved),
        ItemSortDirection::Desc => key.lt(saved),
    }
}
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

#[derive(Clone, Copy)]
enum Request<'a> {
    Groups(&'a ItemGroupRequest),
    Members(&'a ItemSelectionMemberRequest),
    Count(&'a ItemSelectionCountRequest),
    Assertions(&'a ItemAssertionRequest),
}
impl<'a> Request<'a> {
    fn scope(self) -> composite::Scope<'a> {
        use composite::Scope::*;
        match self {
            Self::Groups(r) => Units(&r.scope),
            Self::Members(r) => Units(&r.scope),
            Self::Count(r) => Units(&r.scope),
            Self::Assertions(r) => Assertions(&r.selection),
        }
    }
    fn page(&self) -> (&str, Option<u32>) {
        match self {
            Self::Groups(r) => (&r.after, Some(r.limit)),
            Self::Members(r) => (&r.after, Some(r.limit)),
            Self::Assertions(r) => (&r.after, Some(r.limit)),
            Self::Count(_) => ("", None),
        }
    }
    fn raw(&self) -> ItemResult<()> {
        let (after, limit) = self.page();
        if after.len() > MAX_CURSOR || limit.is_some_and(|n| !(1..=MAX_ITEM_PAGE).contains(&n)) {
            return Err(ItemError::InvalidPage);
        }
        let mut budget = self.scope().budget()?;
        match self {
            Self::Groups(r) => budget.selector(&r.selector)?,
            Self::Members(r) if r.order.len() > 4 => return Err(ItemError::InvalidPage),
            Self::Assertions(r) => {
                assertions::validate_order(&r.order)?;
            }
            _ => {}
        }
        Ok(())
    }
}

macro_rules! request_validation {
    ($ty:ty, $kind:ident) => {
        impl $ty {
            /// Bound raw input before serialization at a transport boundary.
            pub fn validate(&self) -> ItemResult<()> {
                let request = Request::$kind(self);
                request.raw()?;
                transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)
                    .map(drop)
                    .map_err(|_| ItemError::InvalidPage)
            }
        }
    };
}
request_validation!(ItemGroupRequest, Groups);
request_validation!(ItemSelectionMemberRequest, Members);
request_validation!(ItemSelectionCountRequest, Count);
request_validation!(ItemAssertionRequest, Assertions);
impl ItemSelectionExplainRequest {
    pub fn validate(&self) -> ItemResult<()> {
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

impl Request<'_> {
    async fn prepare(self, read: Snapshot<'_>) -> ItemResult<Prepared> {
        let Snapshot { tx, input, key, .. } = read;
        let request = self;
        let group = if let Request::Groups(r) = request {
            Some(&r.selector)
        } else {
            None
        };
        let (mut plan, selector) = self.scope().plan(read, group)?;
        let order = if let Request::Members(r) = request {
            let order = graph_queries::date_order_query(&r.order)?;
            plan.add_order(order.clone());
            Some(order)
        } else {
            None
        };
        if let Request::Assertions(r) = request {
            for order in &r.order {
                if let ItemAssertionOrder::EdgeInteger { path, .. } = order {
                    plan.add_index(path);
                }
            }
        }
        let binding = match request {
            Request::Groups(r) => plan.binding(key, &("groups", &selector, r.direction))?,
            Request::Members(_) => plan.binding(key, &("members", &order))?,
            Request::Count(r) => plan.binding(key, &("count", r.mode))?,
            Request::Assertions(r) => {
                composite::binding(key, &plan, &("assertions", &r.order, &r.identity))?
            }
        };
        let binding = read.binding(&binding)?;
        let cursor = Cursor::new(request.page().0, binding, input.version().clone())?;
        plan.admit(tx).await?;
        let mut ordering = None;
        let mut select = match request {
            Request::Groups(r) => cursor.group_select(
                &plan,
                selector.as_ref().ok_or(ItemError::InvalidPage)?,
                r.direction,
                r.limit,
            )?,
            Request::Members(r) => {
                let after = match &cursor.position {
                    Position::Start => "",
                    Position::Member { cursor } => cursor,
                    _ => return Err(ItemError::InvalidPage),
                };
                let sorted = graph_queries::DateOrdering::new(
                    order.ok_or(ItemError::InvalidPage)?,
                    cursor.binding.clone(),
                    after,
                )?;
                let page = r.member_page(&plan, &sorted)?;
                ordering = Some(sorted);
                page
            }
            Request::Count(r) => plan.finish(count_rows(plan::units(), r.mode, "count_units")),
            Request::Assertions(r) => {
                let after = match &cursor.position {
                    Position::Start => None,
                    Position::Assertion { position } => Some(position),
                    _ => return Err(ItemError::InvalidPage),
                };
                assertions::select(&plan, r, after)?
            }
        };
        if cursor.done && !matches!(request, Request::Groups(_)) {
            select.and_where(Expr::val(false));
        }
        graph_queries::require_bindings(tx.get_database_backend(), &select)?;
        Ok(Prepared {
            select,
            cursor,
            ordering,
            date: plan.date,
        })
    }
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
        let mut select = groups::select(plan, selector, direction, after, limit)?;
        if self.done {
            select.and_where(Expr::val(false));
        }
        Ok(select)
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
        item_selection_groups => item_selection_groups_at(ItemGroupRequest) -> ItemGroupPage: read;
        item_selection_members => item_selection_members_at(ItemSelectionMemberRequest) -> ItemSelectionMemberPage: read;
        item_selection_count => item_selection_count_at(ItemSelectionCountRequest) -> DateCount: read;
        item_selection_assertions => item_selection_assertions_at(ItemAssertionRequest) -> ItemAssertionPage: read, selection.expected;
    }
    query_dsl::current_item_reads! {
        item_selection_explain => item_selection_explain_at(ItemSelectionExplainRequest) -> Vec<String>;
    }

    /// Use the same snapshot, expected version, cursor and production statement as the corresponding read.
    pub async fn item_selection_explain_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionExplainRequest,
    ) -> ItemResult<Vec<String>> {
        request.validate()?;
        let query = match request {
            ItemSelectionExplainRequest::Groups { request } => Request::Groups(request),
            ItemSelectionExplainRequest::Members { request } => Request::Members(request),
            ItemSelectionExplainRequest::Count { request } => Request::Count(request),
            ItemSelectionExplainRequest::Assertions { request } => Request::Assertions(request),
        };
        let expected = match query {
            Request::Assertions(r) => Some(&r.selection.expected),
            _ => None,
        };
        self.read_item_query(key, point, expected, async |tx, input| {
            let plan = query
                .prepare(Snapshot {
                    tx,
                    input,
                    key,
                    point,
                })
                .await?;
            bounded(query_dsl::explain(tx, &plan.select).await?)
        })
        .await
    }
}

impl ItemGroupRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemGroupPage> {
        let mut plan = Request::Groups(self).prepare(read).await?;
        plan.cursor
            .groups(read.all(&plan.select).await?, self.limit)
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
        // Preserve the admitted driver when a continuation also bounds Item UUID.
        let unit = col("u", "unit_id");
        let mut page = rows("selection_units", "u");
        graph.item(
            &mut page,
            "i",
            "item_id",
            Func::coalesce([unit.clone(), unit]).into(),
        );
        plan::summaries(&mut page, "i");
        page.order_by(("i", "item_id"), Order::Asc)
            .limit(u64::from(self.limit) + 1);
        order.apply(&plan.input, &mut page, &plan.key, backend)?;
        Ok(plan.finish(page))
    }

    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemSelectionMemberPage> {
        let Prepared {
            select,
            mut cursor,
            ordering,
            ..
        } = Request::Members(self).prepare(read).await?;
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
        let plan = Request::Count(self).prepare(read).await?;
        query_dsl::count(read.tx, &plan.select, self.mode).await
    }
}

impl ItemAssertionRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<ItemAssertionPage> {
        let Prepared {
            select,
            mut cursor,
            date,
            ..
        } = Request::Assertions(self).prepare(read).await?;
        let entries = cursor.page(
            read.all(&select).await?,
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
