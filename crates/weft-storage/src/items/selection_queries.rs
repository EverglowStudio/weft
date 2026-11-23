//! Generic selected-unit grouping and terminal assertion paging in one snapshot.
mod assertions;
mod composite;
mod groups;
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
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult, Statement,
    sea_query::{
        Alias, CommonTableExpression, Cond, ExplainStatement, Expr, ExprTrait, Func, JoinType,
        Order, PostgresQueryBuilder, Query, SelectStatement, SqliteQueryBuilder, UnionType,
        WithClause,
    },
};
use serde::{Deserialize, Serialize};

const CURSOR_VERSION: u8 = 3;
const MAX_CURSOR: usize = 4096;

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}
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
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| {
            [
                DIGITS[(b >> 4) as usize] as char,
                DIGITS[(b & 15) as usize] as char,
            ]
        })
        .collect()
}
fn unhex(value: &str) -> ItemResult<Vec<u8>> {
    if !value.len().is_multiple_of(2)
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ItemError::InvalidPage);
    }
    Ok(value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let digit = |b: u8| if b <= b'9' { b - b'0' } else { b - b'a' + 10 };
            (digit(pair[0]) << 4) | digit(pair[1])
        })
        .collect())
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Position {
    Start,
    Group { key: groups::Position },
    Member { cursor: String },
    Assertion { position: assertions::Position },
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u8,
    binding: String,
    stamp: ItemReadVersion,
    position: Position,
    done: bool,
}
impl Cursor {
    fn new(after: &str, binding: String, stamp: ItemReadVersion) -> ItemResult<Self> {
        if after.is_empty() {
            return Ok(Self {
                version: CURSOR_VERSION,
                binding,
                stamp,
                position: Position::Start,
                done: false,
            });
        }
        if after.len() > MAX_CURSOR {
            return Err(ItemError::InvalidPage);
        }
        let cursor: Self = serde_json::from_str(after).map_err(|_| ItemError::InvalidPage)?;
        if cursor.version != CURSOR_VERSION || cursor.binding != binding || cursor.stamp != stamp {
            return Err(ItemError::StaleVersion);
        }
        Ok(cursor)
    }
    fn encode(&self) -> ItemResult<String> {
        let value = serde_json::to_string(self).map_err(|_| ItemError::InvalidPage)?;
        if value.len() > MAX_CURSOR {
            return Err(ItemError::Capacity);
        }
        Ok(value)
    }
}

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

async fn prepare(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: Request<'_>,
) -> ItemResult<(DatabaseTransaction, Prepared)> {
    request.raw()?;
    request.bytes()?;
    let tx = store.item_query_snapshot().await?;
    let prepared = async {
        let input = QuerySource::resolve(&tx, key, point).await?;
        let selector = if let Request::Groups(r) = request {
            Some(validate::selector(&r.selector)?)
        } else {
            None
        };
        if let Request::Assertions(r) = request
            && input.version() != &r.selection.expected
        {
            return Err(ItemError::StaleVersion);
        }
        let mut plan = if let Request::Assertions(r) = request {
            plan::Plan::assertions(&input, key, &r.selection, None)?
        } else if let Some(selector) = &selector {
            plan::Plan::for_groups(&input, key, request.scope(), selector)?
        } else {
            plan::Plan::new(&input, key, request.scope())?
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
        plan.admit(&tx, key, &input).await?;
        let mut ordering = None;
        let mut select = match request {
            Request::Groups(r) => {
                let after = match &cursor.position {
                    Position::Start => None,
                    Position::Group { key } => Some(key),
                    _ => return Err(ItemError::InvalidPage),
                };
                groups::select(
                    &input,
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
                            .add(
                                col("i", "item_id")
                                    .eq(Func::coalesce([col("u", "unit_id"), col("u", "unit_id")])),
                            )
                            .add(col("i", "alive").eq(true)),
                    );
                plan::summaries(&mut select, "i");
                select
                    .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc)
                    .limit(u64::from(r.limit) + 1);
                sorted.apply(&input, &mut select, key, tx.get_database_backend())?;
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
                        .expr_as(Expr::val(1).count(), Alias::new("n"))
                        .from_subquery(units, Alias::new("count_units"))
                        .to_owned(),
                )
            }
            Request::Assertions(r) => {
                let after = match &cursor.position {
                    Position::Start => None,
                    Position::Assertion { position } => Some(position),
                    _ => return Err(ItemError::InvalidPage),
                };
                assertions::select(&input, key, &plan, r, after, tx.get_database_backend())?
            }
        };
        if cursor.done {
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
    .await;
    match prepared {
        Ok(prepared) => Ok((tx, prepared)),
        Err(error) => {
            db!(tx.rollback())?;
            Err(error)
        }
    }
}

// Leave space for the escaped cursor, version and fixed JSON framing. Cut only
// before an entry and resume from the last emitted identity, never a prefetched one.
fn fits(value: &impl Serialize, bytes: &mut usize, empty: bool) -> ItemResult<bool> {
    let size = transport::bounded_json(value, MAX_ITEM_PAGE_BYTES)?.len() + 1;
    if bytes.saturating_add(size) > MAX_ITEM_PAGE_BYTES - 16 * 1024 {
        if empty {
            return Err(ItemError::Capacity);
        }
        return Ok(false);
    }
    *bytes += size;
    Ok(true)
}
fn bounded<T: Serialize>(value: T) -> ItemResult<T> {
    transport::bounded_json(&value, MAX_ITEM_PAGE_BYTES)?;
    Ok(value)
}

impl Store {
    /// Distinct exact group keys; no implicit per-group counts or title hydration.
    pub async fn item_selection_groups(
        &self,
        key: &ItemSpaceKey,
        request: &ItemGroupRequest,
    ) -> ItemResult<ItemGroupPage> {
        self.item_selection_groups_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_selection_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemGroupRequest,
    ) -> ItemResult<ItemGroupPage> {
        let (tx, mut prepared) = prepare(self, key, point, Request::Groups(request)).await?;
        let result = async {
            let rows = db!(tx.query_all(&prepared.select))?;
            let mut has_more = rows.len() > request.limit as usize;
            let (mut entries, mut bytes) = (Vec::new(), 0);
            for row in rows.into_iter().take(request.limit as usize) {
                let key = groups::Key::row(&row)?;
                let value = key.value()?;
                if !fits(&value, &mut bytes, entries.is_empty())? {
                    has_more = true;
                    break;
                }
                prepared.cursor.position = Position::Group {
                    key: groups::Position::row(&row)?,
                };
                entries.push(value);
            }
            prepared.cursor.done = !has_more;
            bounded(ItemGroupPage {
                entries,
                through: prepared.cursor.encode()?,
                has_more,
                version: prepared.cursor.stamp,
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Unique selected Item units ordered by the canonical multi-key engine.
    pub async fn item_selection_members(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSelectionMemberRequest,
    ) -> ItemResult<ItemSelectionMemberPage> {
        self.item_selection_members_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_selection_members_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionMemberRequest,
    ) -> ItemResult<ItemSelectionMemberPage> {
        let (tx, mut prepared) = prepare(self, key, point, Request::Members(request)).await?;
        let result = async {
            let rows = db!(tx.query_all(&prepared.select))?;
            let ordering = prepared.ordering.ok_or(ItemError::InvalidPage)?;
            let mut has_more = rows.len() > request.limit as usize;
            let (mut entries, mut bytes) = (Vec::new(), 0);
            for row in rows.into_iter().take(request.limit as usize) {
                let item = queries::summary(&row)?;
                if !fits(&item, &mut bytes, entries.is_empty())? {
                    has_more = true;
                    break;
                }
                prepared.cursor.position = Position::Member {
                    cursor: ordering.encode(&row, &item)?,
                };
                entries.push(item);
            }
            prepared.cursor.done = !has_more;
            bounded(ItemSelectionMemberPage {
                entries,
                through: prepared.cursor.encode()?,
                has_more,
                version: prepared.cursor.stamp,
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Threshold probes return at most threshold+1 units; exact counts are explicit.
    pub async fn item_selection_count(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSelectionCountRequest,
    ) -> ItemResult<DateCount> {
        self.item_selection_count_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_selection_count_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSelectionCountRequest,
    ) -> ItemResult<DateCount> {
        let (tx, prepared) = prepare(self, key, point, Request::Count(request)).await?;
        let result = async {
            let row = db!(tx.query_one(&prepared.select))?.ok_or(ItemError::Schema)?;
            let value =
                u64::try_from(row.try_get::<i64>("", "n")?).map_err(|_| ItemError::Schema)?;
            let exact = match request.mode {
                DateCountMode::Exact => true,
                DateCountMode::Threshold { threshold } => value <= u64::from(threshold),
            };
            Ok(DateCount { value, exact })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Page every final assertion without collapsing repeated File targets or Works.
    pub async fn item_selection_assertions(
        &self,
        key: &ItemSpaceKey,
        request: &ItemAssertionRequest,
    ) -> ItemResult<ItemAssertionPage> {
        self.item_selection_assertions_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_selection_assertions_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemAssertionRequest,
    ) -> ItemResult<ItemAssertionPage> {
        let (tx, mut prepared) = prepare(self, key, point, Request::Assertions(request)).await?;
        let result = async {
            let rows = db!(tx.query_all(&prepared.select))?;
            let mut has_more = rows.len() > request.limit as usize;
            let (mut entries, mut bytes) = (Vec::new(), 0);
            for row in rows.into_iter().take(request.limit as usize) {
                let (field_used, family) = match &prepared.date {
                    Some(date) => date.field_metadata(row.try_get("", "date_priority")?)?,
                    None => (None, None),
                };
                let entry = ItemAssertion {
                    field_used,
                    family,
                    unit_id: physical_keys::uuid_result(&row, "", "unit_id")?,
                    item: queries::summary(&row)?,
                    edge: queries::edge_value(&row)?,
                };
                if !fits(&entry, &mut bytes, entries.is_empty())? {
                    has_more = true;
                    break;
                }
                prepared.cursor.position = Position::Assertion {
                    position: assertions::Position::row(&row, &request.order)?,
                };
                entries.push(entry);
            }
            prepared.cursor.done = !has_more;
            bounded(ItemAssertionPage {
                entries,
                through: prepared.cursor.encode()?,
                has_more,
                version: prepared.cursor.stamp,
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Explain the identical production builder, after the same snapshot admission.
    pub async fn item_selection_explain(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSelectionExplainRequest,
    ) -> ItemResult<Vec<String>> {
        self.item_selection_explain_at(key, &ItemReadPoint::Current, request)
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
        let (tx, prepared) = prepare(self, key, point, request).await?;
        let result = async {
            let backend = tx.get_database_backend();
            let explain = ExplainStatement::new().statement(prepared.select);
            let ((sql, values), column) = match backend {
                DbBackend::Sqlite => (explain.query_plan().build(SqliteQueryBuilder), "detail"),
                DbBackend::Postgres => (explain.build(PostgresQueryBuilder), "QUERY PLAN"),
                _ => return Err(ItemError::Schema),
            };
            let rows =
                db!(tx.query_all_raw(Statement::from_sql_and_values(backend, sql, values.0)))?;
            let result = rows
                .into_iter()
                .map(|row| row.try_get("", column).map_err(ItemError::from))
                .collect::<ItemResult<Vec<String>>>()?;
            bounded(result)
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
