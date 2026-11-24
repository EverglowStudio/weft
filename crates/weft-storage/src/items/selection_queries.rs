//! Generic selected-unit grouping and terminal assertion paging in one snapshot.
mod assertions;
mod composite;
pub(in crate::items) mod groups;
pub(in crate::items) mod plan;
mod related;
mod support;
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
        Alias, CommonTableExpression, Cond, Expr, ExprTrait, Func, JoinType, Order, Query,
        SelectStatement, UnionType, WithClause,
    },
};
use serde::{Deserialize, Serialize};

const CURSOR_VERSION: u8 = 4;
use query_dsl::MAX_CURSOR;

use query_dsl::col;
fn direction_sql(value: ItemSortDirection) -> Order {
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
impl Request<'_> {
    fn scope(&self) -> &ItemSelectionScope {
        match self {
            Self::Groups(r) => &r.scope,
            Self::Members(r) => &r.scope,
            Self::Count(r) => &r.scope,
            Self::Assertions(r) => &r.selection.scope,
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
        let mut budget = validate::Budget::default();
        if !matches!(self, Self::Assertions(_)) {
            budget.scope(self.scope())?;
        }
        match self {
            Self::Groups(r) => budget.selector(&r.selector)?,
            Self::Members(r) if r.order.len() > 4 => return Err(ItemError::InvalidPage),
            Self::Assertions(r) => {
                budget.assertions(&r.selection)?;
                assertions::validate_order(&r.order)?;
            }
            _ => {}
        }
        Ok(())
    }
    fn bytes(&self) -> ItemResult<()> {
        let bound = MAX_ITEM_COMMAND_BYTES;
        match self {
            Self::Groups(r) => transport::bounded_json(r, bound),
            Self::Members(r) => transport::bounded_json(r, bound),
            Self::Assertions(r) => transport::bounded_json(r, bound),
            Self::Count(r) => transport::bounded_json(r, bound),
        }
        .map(|_| ())
        .map_err(|_| ItemError::InvalidPage)
    }
}

macro_rules! request_validation {
    ($ty:ty, $kind:ident) => {
        impl $ty {
            /// Bound raw input before serialization at a transport boundary.
            pub fn validate(&self) -> ItemResult<()> {
                let request = Request::$kind(self);
                request.raw()?;
                request.bytes()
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

async fn read_selection<T>(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: Request<'_>,
    execute: impl AsyncFnOnce(&DatabaseTransaction, Prepared) -> ItemResult<T>,
) -> ItemResult<T> {
    request.raw()?;
    request.bytes()?;
    let expected = match request {
        Request::Assertions(r) => Some(&r.selection.expected),
        _ => None,
    };
    store
        .read_item_query(key, point, expected, async |tx, input| {
            let selector = if let Request::Groups(r) = request {
                Some(validate::selector(&r.selector)?)
            } else {
                None
            };
            let mut plan = if let Request::Assertions(r) = request {
                plan::Plan::assertions(input, key, &r.selection, None)?
            } else if let Some(selector) = &selector {
                plan::Plan::for_groups(input, key, request.scope(), selector)?
            } else {
                plan::Plan::new(input, key, request.scope())?
            };
            if let Some(selector) = &selector {
                plan.add_selector(selector)?;
            }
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
            let binding = queries::read_point_binding(point, &binding)?;
            let cursor = Cursor::new(request.page().0, binding, input.version().clone())?;
            plan.admit(tx, key, input).await?;
            let mut ordering = None;
            let mut select =
                match request {
                    Request::Groups(r) => {
                        let after = match &cursor.position {
                            Position::Start => None,
                            Position::Group { key } => Some(key),
                            _ => return Err(ItemError::InvalidPage),
                        };
                        groups::select(
                            input,
                            key,
                            &plan,
                            selector.as_ref().ok_or(ItemError::InvalidPage)?,
                            r.direction,
                            after,
                            tx.get_database_backend(),
                            r.limit,
                        )?
                    }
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
                        let mut select = plan::units();
                        // Keep admitted units ahead of summary hydration on SQLite.
                        // COALESCE prevents the member cursor range from propagating
                        // into the admitted Item lookup, preserving the binary unit ID.
                        select
                            .clear_selects()
                            .cross_join(input.table_as(QueryTable::Item, "i"))
                            .cond_where(
                                Cond::all()
                                    .add(input.scope(key, "i"))
                                    .add(col("i", "item_id").eq(Func::coalesce([
                                        col("u", "unit_id"),
                                        col("u", "unit_id"),
                                    ])))
                                    .add(col("i", "alive").eq(true)),
                            );
                        plan::summaries(&mut select, "i");
                        select
                            .order_by(("i", "item_id"), Order::Asc)
                            .limit(u64::from(r.limit) + 1);
                        sorted.apply(input, &mut select, key, tx.get_database_backend())?;
                        let page = if let Some(date) = &plan.date {
                            date.ordered_unknown_page(r, &sorted, tx.get_database_backend())?
                        } else {
                            None
                        };
                        ordering = Some(sorted);
                        page.unwrap_or_else(|| plan.finish(select))
                    }
                    Request::Count(r) => {
                        let mut units = plan::units();
                        if let DateCountMode::Threshold { threshold } = r.mode {
                            units.limit(u64::from(threshold) + 1);
                        }
                        plan.finish(
                            Query::select()
                                .expr_as(Expr::val(1).count(), "n")
                                .from_subquery(units, "count_units")
                                .to_owned(),
                        )
                    }
                    Request::Assertions(r) => {
                        let after = match &cursor.position {
                            Position::Start => None,
                            Position::Assertion { position } => Some(position),
                            _ => return Err(ItemError::InvalidPage),
                        };
                        assertions::select(input, key, &plan, r, after, tx.get_database_backend())?
                    }
                };
            if cursor.done {
                select.and_where(Expr::val(false));
            }
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            execute(
                tx,
                Prepared {
                    select,
                    cursor,
                    ordering,
                    date: plan.date,
                },
            )
            .await
        })
        .await
}

fn bounded<T: Serialize>(value: T) -> ItemResult<T> {
    transport::bounded_json(&value, MAX_ITEM_PAGE_BYTES)?;
    Ok(value)
}

impl Cursor {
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
    query_dsl::current_item_reads! {
    /// Distinct exact group keys; no implicit per-group counts or title hydration.
    item_selection_groups => item_selection_groups_at(ItemGroupRequest) -> ItemGroupPage;
    /// Unique selected Item units ordered by the canonical multi-key engine.
    item_selection_members => item_selection_members_at(ItemSelectionMemberRequest) -> ItemSelectionMemberPage;
    /// Threshold probes return at most threshold+1 units; exact counts are explicit.
    item_selection_count => item_selection_count_at(ItemSelectionCountRequest) -> DateCount;
    /// Page every final assertion without collapsing repeated File targets or Works.
    item_selection_assertions => item_selection_assertions_at(ItemAssertionRequest) -> ItemAssertionPage;
    /// Explain the identical production builder, after the same snapshot admission.
    item_selection_explain => item_selection_explain_at(ItemSelectionExplainRequest) -> Vec<String>;
    }

    pub async fn item_selection_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemGroupRequest,
    ) -> ItemResult<ItemGroupPage> {
        read_selection(
            self,
            key,
            point,
            Request::Groups(request),
            async |tx, mut prepared| {
                let rows = db!(tx.query_all(&prepared.select))?;
                prepared.cursor.groups(rows, request.limit)
            },
        )
        .await
    }

    pub async fn item_selection_members_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionMemberRequest,
    ) -> ItemResult<ItemSelectionMemberPage> {
        read_selection(
            self,
            key,
            point,
            Request::Members(request),
            async |tx, mut prepared| {
                let rows = db!(tx.query_all(&prepared.select))?;
                let ordering = prepared.ordering.ok_or(ItemError::InvalidPage)?;
                let entries =
                    prepared
                        .cursor
                        .page(rows, request.limit, queries::summary, |row, item| {
                            Ok(Position::Member {
                                cursor: ordering.encode(row, item)?,
                            })
                        })?;
                bounded(ItemSelectionMemberPage {
                    entries,
                    through: prepared.cursor.encode()?,
                    has_more: !prepared.cursor.done,
                    version: prepared.cursor.stamp,
                })
            },
        )
        .await
    }

    pub async fn item_selection_count_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionCountRequest,
    ) -> ItemResult<DateCount> {
        read_selection(
            self,
            key,
            point,
            Request::Count(request),
            async |tx, prepared| query_dsl::count(tx, &prepared.select, request.mode).await,
        )
        .await
    }

    pub async fn item_selection_assertions_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionRequest,
    ) -> ItemResult<ItemAssertionPage> {
        read_selection(
            self,
            key,
            point,
            Request::Assertions(request),
            async |tx, mut prepared| {
                let rows = db!(tx.query_all(&prepared.select))?;
                let entries = prepared.cursor.page(
                    rows,
                    request.limit,
                    |row| {
                        let (field_used, family) = match &prepared.date {
                            Some(date) => date.field_metadata(row.try_get("", "date_priority")?)?,
                            None => (None, None),
                        };
                        Ok(ItemAssertion {
                            field_used,
                            family,
                            unit_id: physical_keys::uuid_result(&row, "", "unit_id")?,
                            item: queries::summary(&row)?,
                            edge: queries::edge_value(&row)?,
                        })
                    },
                    |row, _| {
                        Ok(Position::Assertion {
                            position: assertions::Position::row(row, &request.order)?,
                        })
                    },
                )?;
                bounded(ItemAssertionPage {
                    entries,
                    through: prepared.cursor.encode()?,
                    has_more: !prepared.cursor.done,
                    version: prepared.cursor.stamp,
                })
            },
        )
        .await
    }

    pub async fn item_selection_explain_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionExplainRequest,
    ) -> ItemResult<Vec<String>> {
        let request = match request {
            ItemSelectionExplainRequest::Groups { request } => Request::Groups(request),
            ItemSelectionExplainRequest::Members { request } => Request::Members(request),
            ItemSelectionExplainRequest::Count { request } => Request::Count(request),
            ItemSelectionExplainRequest::Assertions { request } => Request::Assertions(request),
        };
        read_selection(self, key, point, request, async |tx, prepared| {
            let result = query_dsl::explain(tx, &prepared.select).await?;
            bounded(result)
        })
        .await
    }
}
