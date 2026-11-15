//! SQL date grouping and unit paging over the canonical metadata query.
mod calendar;
#[cfg(test)]
mod calendar_plan_tests;
mod group_source;
mod units;
pub(in crate::items) use units::UnitKey;
mod groups;
pub(in crate::items) use group_source::{GroupCorrelation, GroupValue};
#[cfg(test)]
mod plan_tests;
mod seek;
mod selection;
mod sql;

use super::{
    crdt, graph_index, graph_queries, graph_schema,
    physical_keys::OwnerKind,
    queries,
    query_source::{OwnerRef, QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult, Statement,
    sea_query::{
        Alias, CommonTableExpression, Cond, ExplainStatement, Expr, ExprTrait, JoinType, Order,
        PostgresQueryBuilder, Query, SelectStatement, SqliteQueryBuilder, UnionType, WithClause,
    },
};
use serde::{Deserialize, Serialize};

const CURSOR_VERSION: u8 = 2;
const MAX_CURSOR: usize = 4096;

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stamp {
    epoch: String,
    change_head: i64,
}

fn stamp(input: &QuerySource) -> ItemResult<Stamp> {
    Ok(Stamp {
        epoch: input.version().epoch.clone(),
        change_head: i64::try_from(input.version().change_head).map_err(|_| ItemError::Schema)?,
    })
}

fn fingerprint<T: Serialize>(
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    context: &T,
) -> ItemResult<String> {
    let bytes = serde_json::to_vec(&(
        CURSOR_VERSION,
        key,
        &plan.value,
        &plan.calendar.identity,
        context,
    ))
    .map_err(|_| ItemError::InvalidPage)?;
    Ok(blake3::hash(&bytes).to_hex().to_string())
}

/// Opaque input to other Item selection queries. The caller supplies one read
/// snapshot for admission, cursor stamp checks and execution of its full SQL.
pub(in crate::items) struct DateUnitPlan {
    input: QuerySource,
    key: ItemSpaceKey,
    plan: selection::Selection,
    select: SelectStatement,
    fingerprint: String,
    filter: DateMemberFilter,
    candidates: Option<SelectStatement>,
}

impl DateUnitPlan {
    pub(in crate::items) fn new(
        input: &QuerySource,
        key: &ItemSpaceKey,
        selection: &DateQuery,
        filter: &DateMemberFilter,
    ) -> ItemResult<Self> {
        let plan = selection::Selection::new(input, key, selection)?;
        let select = sql::selection_members(input, key, &plan, filter)?;
        let fingerprint = fingerprint(key, &plan, filter)?;
        Ok(Self {
            input: input.clone(),
            key: key.clone(),
            plan,
            select,
            fingerprint,
            filter: filter.clone(),
            candidates: None,
        })
    }

    pub(in crate::items) fn assertions(
        input: &QuerySource,
        key: &ItemSpaceKey,
        request: &ItemAssertionDates,
        candidates: SelectStatement,
        unit_key: UnitKey,
        groups: Vec<ItemGroupConstraint>,
    ) -> ItemResult<Self> {
        let plan = selection::Selection::assertions(
            input,
            key,
            request,
            candidates.clone(),
            unit_key,
            groups,
        )?;
        let mut members = sql::member_ids(&plan, &request.filter)?;
        let mut priority = sql::dates_for_unit(&plan.unit_key);
        priority.clear_selects().expr(col("d", "priority")).limit(1);
        members.expr_as(Expr::from(priority), Alias::new("date_priority"));
        let select = plan.finish(members);
        let fingerprint = fingerprint(key, &plan, &request.filter)?;
        Ok(Self {
            input: input.clone(),
            key: key.clone(),
            plan,
            select,
            fingerprint,
            filter: request.filter.clone(),
            candidates: Some(candidates),
        })
    }
    pub(in crate::items) fn field_metadata(
        &self,
        priority: Option<i32>,
    ) -> ItemResult<(Option<String>, Option<DateFamily>)> {
        let Some(priority) = priority else {
            return Ok((None, None));
        };
        let index = usize::try_from(priority / 2).map_err(|_| ItemError::Schema)?;
        let field = self.plan.value.fields.get(index).ok_or(ItemError::Schema)?;
        Ok((
            Some(field.name.clone()),
            Some(if priority % 2 == 0 {
                DateFamily::Instant
            } else {
                DateFamily::Civil
            }),
        ))
    }
    /// Admit date/source paths against the exact snapshot used by the consumer.
    pub(in crate::items) async fn admit(
        &self,
        tx: &DatabaseTransaction,
        input: &QuerySource,
    ) -> ItemResult<()> {
        self.plan.admit(tx, &self.key, input).await
    }

    /// Complete CTE-backed SELECT with the keys of the selected unit context.
    /// It has no order/limit/offset. Apply the 900-bind guard after composition.
    pub(in crate::items) fn select(&self) -> SelectStatement {
        self.select.clone()
    }

    /// One identity Item is the unit and all of its context for this shape.
    /// Read the native Item order directly: a broad property set may narrow it
    /// by SQL membership, but cannot force all matching units through a sort.
    pub(in crate::items) fn ordered_unknown_page(
        &self,
        request: &ItemSelectionMemberRequest,
        ordering: &graph_queries::DateOrdering,
        backend: DbBackend,
    ) -> ItemResult<Option<SelectStatement>> {
        let query = &self.plan.value;
        if self.input.uses_history()
            || !matches!(
                self.filter,
                DateMemberFilter::Group {
                    key: DateGroupKey::Unknown
                }
            )
            || !matches!(self.plan.unit_key, UnitKey::Item)
            || !matches!(query.unit, DateUnitSelector::Identity)
            || !matches!(query.query.scope, ItemQueryScope::All)
            || !query.constraints.is_empty()
            || !request.scope.groups.is_empty()
            || !matches!(
                request.order.as_slice(),
                [] | [ItemQueryOrder::Title { .. }]
            )
        {
            return Ok(None);
        }
        let value = &query.query.predicate;
        let unit = &request.scope.unit_predicate;
        let mut page =
            queries::select_query(&self.input, &self.key, &query.query.scope, request.limit)?;
        if !graph_queries::apply_ordered_member_keys(
            &self.input,
            &self.key,
            value,
            unit,
            &mut page,
        )? {
            return Ok(None);
        }
        page.cond_where(graph_queries::date_item_predicate(
            &self.input,
            value,
            &self.key,
            "i",
        )?)
        .cond_where(graph_queries::date_item_predicate(
            &self.input,
            unit,
            &self.key,
            "i",
        )?)
        .and_where(
            self.plan
                .no_raw_dates(col("i", "item_id"), col("i", "local_id"))?,
        );
        ordering.apply(&self.input, &mut page, &self.key, backend)?;
        Ok(graph_queries::require_bindings(backend, &page)
            .is_ok()
            .then_some(page))
    }

    /// Includes normalized selectors, strict constraints, browse fallback,
    /// member filter, timezone/database identity and generation. The consumer
    /// additionally binds its own grouping/order and the snapshot stamp.
    pub(in crate::items) fn normalized_fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub(in crate::items) fn correlates(&self, selector: &ItemGroupSelector) -> bool {
        if matches!(
            selector,
            ItemGroupSelector::Property {
                source: DateSourceSelector::Unit,
                ..
            }
        ) {
            return false;
        }
        self.plan
            .value
            .fields
            .iter()
            .chain(self.plan.value.constraints.iter().map(|c| &c.field))
            .any(|field| group_source::matches(selector, &field.source))
    }

    /// Projection precedes candidate-specific source reduction. Applying the
    /// uncorrelated date filter here could discard a valid candidate group.
    pub(in crate::items) fn candidate_units(&self) -> ItemResult<SelectStatement> {
        if let Some(units) = &self.candidates {
            return Ok(units.clone());
        }
        self.plan.projected_units(&self.input, &self.key)
    }

    pub(in crate::items) fn can_probe_year_unit(&self) -> bool {
        matches!(self.filter, DateMemberFilter::All) && self.plan.can_probe_year_unit()
    }

    /// The normalized query and projection that qualify a known candidate.
    /// Consumers can probe its origin without enumerating every eligible Item.
    pub(in crate::items) fn candidate_selection(&self) -> (&ItemQuery, &DateUnitSelector) {
        (&self.plan.value.query, &self.plan.value.unit)
    }

    /// Correlate an Item unit expression with its selected source witness.
    pub(in crate::items) fn correlated(
        &self,
        unit: Expr,
        correlation: &GroupCorrelation,
    ) -> ItemResult<SelectStatement> {
        if !matches!(self.plan.unit_key, UnitKey::Item) {
            return Err(ItemError::InvalidPage);
        }
        let units = Query::select()
            .expr_as(unit, Alias::new("unit_id"))
            .to_owned();
        self.correlated_units(units, correlation)
    }

    /// Assertion aliases carry every key of the selected path witness.
    pub(in crate::items) fn correlated_at(
        &self,
        alias: &str,
        correlation: &GroupCorrelation,
    ) -> ItemResult<SelectStatement> {
        let units = if let Some(candidates) = &self.candidates {
            let mut units = Query::select();
            self.plan.unit_key.project(&mut units, "candidate", true);
            units
                .from_subquery(candidates.clone(), Alias::new("candidate"))
                .cond_where(self.plan.unit_key.equal("candidate", alias))
                .to_owned()
        } else {
            return self.correlated(col(alias, "unit_id"), correlation);
        };
        self.correlated_units(units, correlation)
    }

    fn correlated_units(
        &self,
        units: SelectStatement,
        correlation: &GroupCorrelation,
    ) -> ItemResult<SelectStatement> {
        let mut plan = self.plan.clone();
        plan.use_units(&self.input, &self.key, units, Some(correlation))?;
        Ok(plan.finish(sql::member_ids(&plan, &self.filter)?))
    }

    pub(in crate::items) async fn calendar_groups(
        &self,
        tx: &DatabaseTransaction,
        units: Option<SelectStatement>,
        scope_binding: &str,
        request: &ItemSelectionDateGroupRequest,
        version: ItemReadVersion,
    ) -> ItemResult<ItemSelectionDateGroupPage> {
        let mut plan = self.plan.clone();
        if let Some(units) = units {
            plan.use_units(&self.input, &self.key, units, None)?;
        }
        // Item units are constrained before dates; Assertion candidates already
        // include every final group/path constraint.
        // Browse membership must not change fallback or known/unknown status.
        plan.set_calendar_filter(&self.filter)?;
        let request = DateGroupRequest {
            selection: plan.value.clone(),
            granularity: request.granularity,
            parent: request.parent,
            direction: request.direction,
            after: request.after.clone(),
            limit: request.limit,
        };
        let binding = fingerprint(
            &self.key,
            &plan,
            &(
                "selection_calendar",
                scope_binding,
                request.granularity,
                request.parent,
                request.direction,
            ),
        )?;
        let stamp = Stamp {
            epoch: version.epoch.clone(),
            change_head: i64::try_from(version.change_head)
                .map_err(|_| ItemError::InvalidVersion)?,
        };
        let mut reads = Reads { tx, plans: None };
        let page = groups::page_bound(&mut reads, &plan, &request, stamp, binding).await?;
        Ok(ItemSelectionDateGroupPage {
            entries: page.entries,
            through: page.through,
            has_more: page.has_more,
            version,
        })
    }
}

fn page_limit(limit: u32) -> ItemResult<()> {
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

fn decode<T: for<'de> Deserialize<'de>>(cursor: &str) -> ItemResult<T> {
    if cursor.len() > MAX_CURSOR {
        return Err(ItemError::InvalidPage);
    }
    serde_json::from_str(cursor).map_err(|_| ItemError::InvalidPage)
}

fn encode(value: &impl Serialize) -> ItemResult<String> {
    let value = serde_json::to_string(value).map_err(|_| ItemError::InvalidPage)?;
    if value.len() > MAX_CURSOR {
        return Err(ItemError::InvalidPage);
    }
    Ok(value)
}

async fn explain(tx: &DatabaseTransaction, select: &SelectStatement) -> ItemResult<Vec<String>> {
    let backend = tx.get_database_backend();
    graph_queries::require_bindings(backend, select)?;
    let explain = ExplainStatement::new().statement(select.clone());
    let ((sql, values), column) = match backend {
        DbBackend::Sqlite => (explain.query_plan().build(SqliteQueryBuilder), "detail"),
        DbBackend::Postgres => (explain.build(PostgresQueryBuilder), "QUERY PLAN"),
        _ => return Err(ItemError::Schema),
    };
    let rows = db!(tx.query_all_raw(Statement::from_sql_and_values(backend, sql, values.0)))?;
    rows.into_iter()
        .map(|row| row.try_get("", column).map_err(ItemError::from))
        .collect()
}

struct Reads<'a> {
    tx: &'a DatabaseTransaction,
    plans: Option<Vec<String>>,
}
impl Reads<'_> {
    async fn all(&mut self, label: &str, select: &SelectStatement) -> ItemResult<Vec<QueryResult>> {
        graph_queries::require_bindings(self.tx.get_database_backend(), select)?;
        if let Some(plans) = &mut self.plans {
            plans.push(label.into());
            plans.extend(explain(self.tx, select).await?);
        }
        Ok(db!(self.tx.query_all(select))?)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberCursor {
    version: u8,
    binding: String,
    stamp: Stamp,
    order_cursor: String,
    done: bool,
}

fn member_cursor(after: &str, binding: String, stamp: Stamp) -> ItemResult<MemberCursor> {
    if after.is_empty() {
        return Ok(MemberCursor {
            version: CURSOR_VERSION,
            binding,
            stamp,
            order_cursor: String::new(),
            done: false,
        });
    }
    let cursor: MemberCursor = decode(after)?;
    if cursor.version != CURSOR_VERSION || cursor.binding != binding || cursor.stamp != stamp {
        return Err(ItemError::StaleVersion);
    }
    Ok(cursor)
}

impl Store {
    /// Enumerate non-empty date buckets without automatically counting them.
    /// The database projection stamp and caller's view generation are bound to
    /// every cursor. Unknown is a root tail group, never a child of every year.
    pub async fn item_date_groups(
        &self,
        key: &ItemSpaceKey,
        request: &DateGroupRequest,
    ) -> ItemResult<DateGroupPage> {
        self.item_date_groups_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_date_groups_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateGroupRequest,
    ) -> ItemResult<DateGroupPage> {
        page_limit(request.limit)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let plan = selection::Selection::new(&input, key, &request.selection)?;
            plan.admit(&tx, key, &input).await?;
            let stamp = stamp(&input)?;
            let mut reads = Reads {
                tx: &tx,
                plans: None,
            };
            let result = groups::page(&mut reads, point, key, &plan, request, stamp).await?;
            Ok(result)
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Page unique selected Item units in their explicit order, with the actual
    /// chosen fallback field and family. Filtering never changes source reduction.
    pub async fn item_date_members(
        &self,
        key: &ItemSpaceKey,
        request: &DateMemberRequest,
    ) -> ItemResult<DateMemberPage> {
        self.item_date_members_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_date_members_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateMemberRequest,
    ) -> ItemResult<DateMemberPage> {
        page_limit(request.limit)?;
        let order_query = graph_queries::date_order_query(&request.order)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let plan = selection::Selection::new(&input, key, &request.selection)?;
            plan.admit(&tx, key, &input).await?;
            graph_schema::require_value_indexes_at(&tx, key, &order_query, &input).await?;
            let binding = fingerprint(
                key,
                &plan,
                &("members", &request.filter, &order_query.order),
            )?;
            let binding = queries::read_point_binding(point, &binding)?;
            let mut cursor = member_cursor(&request.after, binding, stamp(&input)?)?;
            let ordering = graph_queries::DateOrdering::new(
                order_query,
                cursor.binding.clone(),
                &cursor.order_cursor,
            )?;
            let select = sql::members(
                &input,
                key,
                &plan,
                &request.filter,
                &ordering,
                tx.get_database_backend(),
                request.limit,
            )?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let mut rows = if cursor.done {
                vec![]
            } else {
                db!(tx.query_all(&select))?
            };
            let has_more = rows.len() > request.limit as usize;
            rows.truncate(request.limit as usize);
            let mut entries = Vec::with_capacity(rows.len());
            for row in rows {
                let item = queries::summary(&row)?;
                cursor.order_cursor = ordering.encode(&row, &item)?;
                let priority: Option<i32> = row.try_get("", "date_priority")?;
                let (field_used, family) = if let Some(priority) = priority {
                    let index = usize::try_from(priority).map_err(|_| ItemError::Schema)?;
                    let field = plan.value.fields.get(index / 2).ok_or(ItemError::Schema)?;
                    (
                        Some(field.name.clone()),
                        Some(if index % 2 == 0 {
                            DateFamily::Instant
                        } else {
                            DateFamily::Civil
                        }),
                    )
                } else {
                    (None, None)
                };
                entries.push(DateMember {
                    item,
                    field_used,
                    family,
                });
            }
            cursor.done = !has_more;
            Ok(DateMemberPage {
                entries,
                through: encode(&cursor)?,
                has_more,
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Exact count is explicit. Threshold probes count at most T+1 unique units
    /// inside SQL, so representation/edge multiplicity cannot inflate a Work.
    pub async fn item_date_count(
        &self,
        key: &ItemSpaceKey,
        request: &DateCountRequest,
    ) -> ItemResult<DateCount> {
        self.item_date_count_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_date_count_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateCountRequest,
    ) -> ItemResult<DateCount> {
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let plan = selection::Selection::new(&input, key, &request.selection)?;
            let select = sql::count(&input, key, &plan, request)?;
            plan.admit(&tx, key, &input).await?;
            graph_queries::require_bindings(tx.get_database_backend(), &select)?;
            let row = db!(tx.query_one(&select))?.ok_or(ItemError::Schema)?;
            let value: i64 = row.try_get("", "n")?;
            let value = u64::try_from(value).map_err(|_| ItemError::Schema)?;
            Ok(DateCount {
                value,
                exact: match request.mode {
                    DateCountMode::Exact => true,
                    DateCountMode::Threshold { threshold } => value <= u64::from(threshold),
                },
            })
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Explain the production builders without ANALYZE. Group planning also
    /// reads the SQL extrema and bounded group windows needed to plan the same
    /// continuation; count/member EXPLAIN does not execute their data SELECT.
    pub async fn item_date_explain(
        &self,
        key: &ItemSpaceKey,
        request: &DateExplainRequest,
    ) -> ItemResult<Vec<String>> {
        self.item_date_explain_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_date_explain_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &DateExplainRequest,
    ) -> ItemResult<Vec<String>> {
        let selection = match request {
            DateExplainRequest::Groups { request } => &request.selection,
            DateExplainRequest::Members { request } => &request.selection,
            DateExplainRequest::Count { request } => &request.selection,
        };
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let input = QuerySource::resolve(&tx, key, point).await?;
            let plan = selection::Selection::new(&input, key, selection)?;
            plan.admit(&tx, key, &input).await?;
            let result = match request {
                DateExplainRequest::Groups { request } => {
                    page_limit(request.limit)?;
                    let stamp = stamp(&input)?;
                    let mut reads = Reads {
                        tx: &tx,
                        plans: Some(Vec::new()),
                    };
                    groups::page(&mut reads, point, key, &plan, request, stamp).await?;
                    reads.plans.unwrap_or_default()
                }
                DateExplainRequest::Members { request } => {
                    page_limit(request.limit)?;
                    let order_query = graph_queries::date_order_query(&request.order)?;
                    graph_schema::require_value_indexes_at(&tx, key, &order_query, &input).await?;
                    let binding = fingerprint(
                        key,
                        &plan,
                        &("members", &request.filter, &order_query.order),
                    )?;
                    let binding = queries::read_point_binding(point, &binding)?;
                    let cursor = member_cursor(&request.after, binding, stamp(&input)?)?;
                    let ordering = graph_queries::DateOrdering::new(
                        order_query,
                        cursor.binding,
                        &cursor.order_cursor,
                    )?;
                    explain(
                        &tx,
                        &sql::members(
                            &input,
                            key,
                            &plan,
                            &request.filter,
                            &ordering,
                            tx.get_database_backend(),
                            request.limit,
                        )?,
                    )
                    .await?
                }
                DateExplainRequest::Count { request } => {
                    explain(&tx, &sql::count(&input, key, &plan, request)?).await?
                }
            };
            Ok(result)
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
