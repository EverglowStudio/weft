//! SQL date grouping and unit paging over the canonical metadata query.
mod calendar;
#[cfg(test)]
mod calendar_plan_tests;
mod group_source;
mod units;
pub(in crate::items) use units::UnitKey;
mod groups;
#[cfg(not(target_arch = "wasm32"))]
mod pinned;
pub(in crate::items) use group_source::{GroupCorrelation, GroupValue};
#[cfg(test)]
mod plan_tests;
mod seek;
pub(in crate::items) use seek::{group_owners, target_group_owners};
mod selection;
mod sql;

use super::{
    crdt, graph_queries, graph_schema,
    physical_keys::OwnerKind,
    queries,
    query_source::{OwnerRef, QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
#[cfg(test)]
use sea_orm::sea_query::{PostgresQueryBuilder, SqliteQueryBuilder};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult,
    sea_query::{
        Alias, CommonTableExpression, Cond, Expr, ExprTrait, JoinType, Order, Query,
        SelectStatement, UnionType, WithClause,
    },
};
use serde::{Deserialize, Serialize};

const CURSOR_VERSION: u8 = 3;

use query_dsl::{BindRelations, Graph, Snapshot, col, count_rows, rows};

type Stamp = ItemReadVersion;
fn stamp(input: &QuerySource) -> ItemResult<Stamp> {
    let version = input.version();
    version.validate().map_err(|_| ItemError::Schema)?;
    Ok(version.clone())
}

fn fingerprint<T: Serialize>(
    key: &ItemSpaceKey,
    plan: &selection::Selection,
    context: &T,
) -> ItemResult<String> {
    query_dsl::fingerprint(&(
        CURSOR_VERSION,
        key,
        &plan.value,
        &plan.calendar.identity,
        context,
    ))
}

/// Opaque input to other Item selection queries. The caller supplies one read
/// snapshot for admission, cursor stamp checks and execution of its full SQL.
pub(in crate::items) struct DateUnitPlan {
    plan: selection::Selection,
    select: Option<SelectStatement>,
    fingerprint: String,
    filter: DateMemberFilter,
    candidates: Option<SelectStatement>,
}

impl DateUnitPlan {
    pub(in crate::items) fn prepare(
        input: &QuerySource,
        key: &ItemSpaceKey,
        selection: &DateQuery,
        filter: &DateMemberFilter,
    ) -> ItemResult<Self> {
        let plan = selection::Selection::new(input, key, selection)?;
        let fingerprint = fingerprint(key, &plan, filter)?;
        Ok(Self {
            plan,
            select: None,
            fingerprint,
            filter: filter.clone(),
            candidates: None,
        })
    }

    #[cfg(test)]
    pub(in crate::items) fn new(
        input: &QuerySource,
        key: &ItemSpaceKey,
        selection: &DateQuery,
        filter: &DateMemberFilter,
    ) -> ItemResult<Self> {
        let mut prepared = Self::prepare(input, key, selection, filter)?;
        prepared.select = Some(sql::selection_members(&prepared.plan, filter, &[])?);
        Ok(prepared)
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
        members.expr_as(Expr::from(priority), "date_priority");
        let select = plan.finish(members);
        let fingerprint = fingerprint(key, &plan, &request.filter)?;
        Ok(Self {
            plan,
            select: Some(select),
            fingerprint,
            filter: request.filter.clone(),
            candidates: Some(candidates),
        })
    }
    pub(in crate::items) fn field_metadata(
        &self,
        priority: Option<i32>,
    ) -> ItemResult<(Option<String>, Option<DateFamily>)> {
        field_metadata(&self.plan.value.fields, priority)
    }
    /// Admit date/source paths against the exact snapshot used by the consumer.
    pub(in crate::items) async fn admit(&self, tx: &DatabaseTransaction) -> ItemResult<()> {
        self.plan.admit(tx).await
    }

    /// Complete CTE-backed SELECT with the keys of the selected unit context.
    /// It has no order/limit/offset. Apply the 900-bind guard after composition.
    pub(in crate::items) fn select(&self) -> SelectStatement {
        self.select
            .clone()
            .expect("DateUnitPlan::select requires a prebuilt statement")
    }

    pub(in crate::items) fn fits_calendar_bindings(&self, backend: DbBackend) -> bool {
        let extent_fits = graph_queries::require_bindings(backend, &sql::extent(&self.plan))
            .is_ok()
            || seek::extent(&self.plan)
                .ok()
                .flatten()
                .is_some_and(|select| graph_queries::require_bindings(backend, &select).is_ok());
        if !extent_fits {
            return false;
        }
        let Ok(bucket) = self.plan.calendar.bucket(DateGroupKey::Year { year: 2000 }) else {
            return true;
        };
        let buckets = [bucket];
        sql::groups_materialized(&self.plan, &buckets, ItemSortDirection::Asc, 1)
            .is_ok_and(|select| graph_queries::require_bindings(backend, &select).is_ok())
            || seek::groups(&self.plan, &buckets, ItemSortDirection::Asc, 1)
                .ok()
                .flatten()
                .is_some_and(|select| graph_queries::require_bindings(backend, &select).is_ok())
    }

    /// An enclosing selection checks these exact unit groups after date
    /// membership. Use them to select a cheaper candidate source as well.
    pub(in crate::items) fn select_with_groups(
        &self,
        groups: &[ItemGroupConstraint],
    ) -> ItemResult<SelectStatement> {
        if groups.is_empty()
            && let Some(select) = &self.select
        {
            return Ok(select.clone());
        }
        sql::selection_members(&self.plan, &self.filter, groups)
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
        if !self.filter.unknown()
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
        let plan = &self.plan;
        let graph = Graph::new(&plan.input, &plan.key, false);
        let matching = &query.query.predicate;
        let unit = &request.scope.unit_predicate;
        let mut page =
            queries::select_query(&plan.input, &plan.key, &query.query.scope, request.limit)?;
        if !graph_queries::apply_ordered_member_keys(
            &plan.input,
            &plan.key,
            matching,
            unit,
            &mut page,
        )? {
            return Ok(None);
        }
        for predicate in [matching, unit] {
            page.cond_where(graph.predicate("i", predicate)?);
        }
        page.and_where(plan.no_raw_dates(col("i", "local_id"))?);
        ordering.apply(&self.plan.input, &mut page, &self.plan.key, backend)?;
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
            .all_fields()
            .any(|field| group_source::matches(selector, &field.source))
    }

    /// Projection precedes candidate-specific source reduction. Applying the
    /// uncorrelated date filter here could discard a valid candidate group.
    pub(in crate::items) fn candidate_units(&self) -> ItemResult<SelectStatement> {
        if let Some(units) = &self.candidates {
            return Ok(units.clone());
        }
        self.plan.projected_units()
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
        let units = Query::select().expr_as(unit, "unit_id").to_owned();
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
                .from_subquery(candidates.clone(), "candidate")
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
        plan.use_units(units, Some(correlation))?;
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
            plan.use_units(units, None)?;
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
            &self.plan.key,
            &plan,
            &(
                "selection_calendar",
                scope_binding,
                request.granularity,
                request.parent,
                request.direction,
            ),
        )?;
        version.validate()?;
        let stamp = version.clone();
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

fn field_metadata(
    fields: &[DateField],
    priority: Option<i32>,
) -> ItemResult<(Option<String>, Option<DateFamily>)> {
    let Some(priority) = priority else {
        return Ok((None, None));
    };
    let index = usize::try_from(priority).map_err(|_| ItemError::Schema)?;
    let field = fields.get(index / 2).ok_or(ItemError::Schema)?;
    Ok((
        Some(field.name.clone()),
        Some(if priority % 2 == 0 {
            DateFamily::Instant
        } else {
            DateFamily::Civil
        }),
    ))
}

fn page_limit(limit: u32) -> ItemResult<()> {
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

use query_dsl::decode;
fn encode(value: &impl Serialize) -> ItemResult<String> {
    query_dsl::encode(value, ItemError::InvalidPage)
}

use query_dsl::explain;

struct Reads<'a> {
    tx: &'a DatabaseTransaction,
    plans: Option<Vec<String>>,
}
impl Reads<'_> {
    async fn all(&mut self, label: &str, select: &SelectStatement) -> ItemResult<Vec<QueryResult>> {
        graph_queries::require_bindings(self.tx.get_database_backend(), select)?;
        if let Some(plans) = &mut self.plans {
            plans.push(label.into());
            plans.extend(explain(self.tx, select.clone()).await?);
        }
        Ok(db!(self.tx.query_all(select))?)
    }
}

type MemberCursor = query_dsl::PageCursor<String, CURSOR_VERSION>;

impl DateMemberRequest {
    async fn prepare(
        &self,
        read: Snapshot<'_>,
        plan: &selection::Selection,
    ) -> ItemResult<(SelectStatement, graph_queries::DateOrdering, MemberCursor)> {
        let Snapshot { tx, input, key, .. } = read;
        let request = self;
        let order = graph_queries::date_order_query(&request.order)?;
        graph_schema::require_value_indexes(tx, key, &order, input).await?;
        let binding = fingerprint(key, plan, &("members", &request.filter, &order.order))?;
        let binding = query_dsl::fingerprint(&binding)?;
        let cursor = MemberCursor::new(&request.after, binding, stamp(input)?)?;
        let ordering =
            graph_queries::DateOrdering::new(order, cursor.binding.clone(), &cursor.position)?;
        let select = sql::members(
            plan,
            &request.filter,
            &ordering,
            input.backend(),
            request.limit,
        )?;
        graph_queries::require_bindings(input.backend(), &select)?;
        Ok((select, ordering, cursor))
    }

    async fn read(&self, read: Snapshot<'_>) -> ItemResult<DateMemberPage> {
        let plan = self.selection.admitted(read).await?;
        let (query, ordering, mut cursor) = self.prepare(read, &plan).await?;
        let mut rows = if cursor.done {
            vec![]
        } else {
            db!(read.tx.query_all(&query))?
        };
        let has_more = rows.len() > self.limit as usize;
        rows.truncate(self.limit as usize);
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let item = queries::summary(&row)?;
            cursor.position = ordering.encode(&row, &item)?;
            let (field_used, family) =
                field_metadata(&plan.value.fields, row.try_get("", "date_priority")?)?;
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
}
impl DateQuery {
    async fn admitted(&self, read: Snapshot<'_>) -> ItemResult<selection::Selection> {
        let plan = selection::Selection::new(read.input, read.key, self)?;
        plan.admit(read.tx).await?;
        Ok(plan)
    }
}
impl DateCountRequest {
    async fn read(&self, read: Snapshot<'_>) -> ItemResult<DateCount> {
        let plan = self.selection.admitted(read).await?;
        query_dsl::count(read.tx, &sql::count(&plan, self)?, self.mode).await
    }
}
impl DateGroupRequest {
    async fn page(
        &self,
        read: Snapshot<'_>,
        plan: &selection::Selection,
        reads: &mut Reads<'_>,
    ) -> ItemResult<DateGroupPage> {
        groups::page(reads, read.key, plan, self, stamp(read.input)?).await
    }

    async fn read(&self, read: Snapshot<'_>) -> ItemResult<DateGroupPage> {
        let plan = self.selection.admitted(read).await?;
        self.page(
            read,
            &plan,
            &mut Reads {
                tx: read.tx,
                plans: None,
            },
        )
        .await
    }
}
impl DateExplainRequest {
    async fn explain(&self, read: Snapshot<'_>) -> ItemResult<Vec<String>> {
        let selection = match self {
            Self::Groups { request } => &request.selection,
            Self::Members { request } => &request.selection,
            Self::Count { request } => &request.selection,
        };
        let plan = selection.admitted(read).await?;
        match self {
            Self::Groups { request } => {
                page_limit(request.limit)?;
                let mut reads = Reads {
                    tx: read.tx,
                    plans: Some(vec![]),
                };
                request.page(read, &plan, &mut reads).await?;
                Ok(reads.plans.unwrap_or_default())
            }
            Self::Members { request } => {
                page_limit(request.limit)?;
                let (select, _, _) = request.prepare(read, &plan).await?;
                explain(read.tx, select).await
            }
            Self::Count { request } => explain(read.tx, sql::count(&plan, request)?).await,
        }
    }
}
impl Store {
    query_dsl::snapshot_reads! {
        /// Enumerate nonempty buckets. Unknown is a root tail group.
        item_date_groups(DateGroupRequest) -> DateGroupPage: read => page_limit(limit);
        /// Page unique selected units with their actual fallback field and family.
        item_date_members / item_date_members_checked(DateMemberRequest) -> DateMemberPage: read => page_limit(limit);
        /// Threshold mode counts at most T+1 unique units inside SQL.
        item_date_count(DateCountRequest) -> DateCount: read => in_snapshot;
        /// Explain the production builders in the same read snapshot.
        item_date_explain(DateExplainRequest) -> Vec<String>: explain => in_snapshot;
    }
}
