//! SQL metadata queries. Every predicate is applied before the keyset limit.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod eligible_tests;
mod filename_candidates;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod filename_tests;
mod filters;
mod normalize;
pub(in crate::items) mod ordering;
mod page;
#[cfg(all(test, feature = "postgres", not(target_arch = "wasm32")))]
mod pg_plan_tests;
pub(super) mod predicates;
mod relations;
mod simple_owners;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod small_scope_tests;

use super::{
    crdt, graph_schema,
    physical_keys::OwnerKind,
    queries,
    query_dsl::col,
    query_source::{OwnerRef, QuerySource, QueryTable},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    AccessMode, ConnectionTrait, DatabaseTransaction, DbBackend, IsolationLevel, TransactionTrait,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, Order, PostgresQueryBuilder, Query, SelectStatement,
        SqliteQueryBuilder,
    },
};
use serde::{Deserialize, Serialize};

// Date paths reuse the canonical predicate compiler. Keep these small adapters
// here so the compiler's implementation remains private to graph queries.
pub(super) fn date_item_predicate(
    input: &QuerySource,
    value: &ItemPredicate,
    key: &ItemSpaceKey,
    owner: &str,
) -> ItemResult<Cond> {
    predicates::item(input, value, key, owner, None, 0, None)
}

pub(super) fn date_edge_predicate(
    input: &QuerySource,
    value: &ItemEdgePredicate,
    key: &ItemSpaceKey,
    owner: &str,
) -> ItemResult<Cond> {
    predicates::edge(input, value, key, owner)
}

/// Date members order their final Item relation with this same keyset engine.
pub(super) fn date_order_query(order: &[ItemQueryOrder]) -> ItemResult<ItemQuery> {
    if order.len() > 4 {
        return Err(ItemError::InvalidPage);
    }
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::default(),
        order: order.to_vec(),
    }
    .normalized()
}

pub(super) struct DateOrdering {
    query: ItemQuery,
    binding: String,
    cursor: Option<ordering::Cursor>,
}

impl DateOrdering {
    pub fn new(query: ItemQuery, binding: String, after: &str) -> ItemResult<Self> {
        let cursor = ordering::decode(after, &binding, &query)?;
        Ok(Self {
            query,
            binding,
            cursor,
        })
    }

    pub fn apply(
        &self,
        input: &QuerySource,
        select: &mut SelectStatement,
        key: &ItemSpaceKey,
        backend: DbBackend,
    ) -> ItemResult<()> {
        ordering::apply(
            input,
            select,
            key,
            &self.query,
            backend,
            self.cursor.as_ref(),
            false,
        )
    }

    pub fn apply_unit_id_stream(&self, select: &mut SelectStatement) -> ItemResult<()> {
        debug_assert!(self.query.order.is_empty());
        ordering::apply_unit_id_cursor(select, self.cursor.as_ref())
    }

    pub fn encode(&self, row: &sea_orm::QueryResult, item: &ItemSummary) -> ItemResult<String> {
        ordering::encode(
            &self.binding,
            &self.query,
            row,
            &ItemEntry {
                item: item.clone(),
                edge: None,
            },
        )
    }
}

struct Prepared {
    select: SelectStatement,
    query: ItemQuery,
    binding: String,
    has_edge: bool,
    prefix_proof: Option<bool>,
    forward_time_proof: Option<bool>,
    ordered_rows: Option<Vec<sea_orm::QueryResult>>,
}

enum QueryMode {
    Page,
    Explain,
}

/// Admit an auxiliary ordered SELECT only when it proves a complete page.
/// None means its extra bindings exceed the already admitted canonical budget.
async fn select_if_sufficient(
    tx: &DatabaseTransaction,
    prepared: &mut Prepared,
    select: SelectStatement,
    mode: &QueryMode,
    limit: u32,
) -> ItemResult<Option<bool>> {
    let mut matched = select.clone();
    matched
        .clear_selects()
        .clear_order_by()
        .expr(Expr::Constant(1_i32.into()));
    // Keep the SELECT's limit+1 cap. Explain needs only a scalar proof; Page
    // executes the complete ordered SELECT once and can reuse its listing rows.
    let proof = Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("matches"))
        .from_subquery(matched, Alias::new("ordered_matches"))
        .to_owned();
    let backend = tx.get_database_backend();
    match require_bindings(backend, &select).and_then(|()| require_bindings(backend, &proof)) {
        Ok(()) => {}
        Err(ItemError::InvalidPage) => return Ok(None),
        Err(error) => return Err(error),
    }
    let sufficient = match mode {
        QueryMode::Page => {
            let rows = db!(tx.query_all(&select))?;
            let sufficient = rows.len() == limit as usize + 1;
            if sufficient {
                prepared.ordered_rows = Some(rows);
            }
            sufficient
        }
        QueryMode::Explain => {
            let row = db!(tx.query_one(&proof))?.ok_or(ItemError::Schema)?;
            row.try_get::<i64>("", "matches")? == i64::from(limit) + 1
        }
    };
    if sufficient {
        prepared.select = select;
    }
    Ok(Some(sufficient))
}

#[derive(Default)]
struct CandidatePlan<'a> {
    filename: Option<&'a ItemPredicate>,
    filter: Option<filters::Candidate<'a>>,
    relation: Option<&'a ItemRelationFilter>,
    reverse_reachable: bool,
    small_descendants: bool,
}

fn candidate_plan(query: &ItemQuery) -> CandidatePlan<'_> {
    if predicates::has_ids(&query.predicate) {
        // Mandatory IDs already bound the complete candidate set. Validate
        // reachability backwards from those Items without probing the subtree.
        return CandidatePlan {
            reverse_reachable: matches!(query.scope, ItemQueryScope::Reachable { .. }),
            ..CandidatePlan::default()
        };
    }
    if matches!(
        query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    ) {
        return CandidatePlan::default();
    }
    if let Some(filename) = filename_candidates::candidate(&query.predicate) {
        return CandidatePlan {
            filename: Some(filename),
            reverse_reachable: matches!(query.scope, ItemQueryScope::Reachable { .. }),
            ..CandidatePlan::default()
        };
    }
    if predicates::has_title(&query.predicate) {
        return CandidatePlan::default();
    }
    let mut filter = filters::candidate(&query.predicate, &query.order);
    // Preserve the small-relation path before a wide Shuffle Type/range stream.
    // A mandatory equality keeps its existing precedence over relation probing.
    let probe_relation = filter.is_none()
        || (matches!(query.order.as_slice(), [ItemQueryOrder::Shuffle { .. }])
            && filters::equality_candidate(&query.predicate).is_none());
    let relation = if probe_relation
        && matches!(
            query.order.first(),
            Some(ItemQueryOrder::Time { .. } | ItemQueryOrder::Shuffle { .. })
        ) {
        relations::candidate(&query.predicate)
    } else {
        None
    };
    if relation.is_some() {
        filter = None;
    }
    CandidatePlan {
        filename: None,
        filter,
        relation,
        reverse_reachable: false,
        small_descendants: false,
    }
}

/// Restrict an Item-ordered date page without letting a broad property OR
/// drive the output order. The caller still checks the complete predicate.
pub(super) fn apply_ordered_member_keys(
    input: &QuerySource,
    key: &ItemSpaceKey,
    predicate: &ItemPredicate,
    unit_predicate: &ItemPredicate,
    page: &mut SelectStatement,
) -> ItemResult<bool> {
    use sea_orm::sea_query::{CommonTableExpression, WithClause};
    if [predicate, unit_predicate]
        .into_iter()
        .any(predicates::has_ids)
    {
        return Ok(false);
    }
    fn exact_title(p: &ItemPredicate) -> bool {
        match p {
            ItemPredicate::Title { prefix: false, .. } => true,
            ItemPredicate::And { predicates } => predicates.iter().any(exact_title),
            ItemPredicate::Or { predicates } => {
                !predicates.is_empty()
                    && predicates
                        .iter()
                        .all(|p| matches!(p, ItemPredicate::Title { prefix: false, .. }))
            }
            _ => false,
        }
    }
    if [predicate, unit_predicate].into_iter().any(exact_title) {
        // An ORDER BY UUID LIMIT can otherwise persuade SQLite to walk every
        // live UUID looking for a small name bucket. Physically seek the title
        // set first; a live Item has one unique local key in this space.
        let mut titles = Query::select();
        titles
            .column((Alias::new("t"), Alias::new("local_id")))
            .from(input.table_as(QueryTable::Item, "t"))
            .cond_where(input.scope(key, "t"))
            .and_where(col("t", "alive").eq(Expr::Constant(true.into())));
        for value in [predicate, unit_predicate] {
            titles.cond_where(predicates::required_titles(value, "t"));
        }
        let mut with = WithClause::new();
        with.cte(
            CommonTableExpression::new()
                .table_name(Alias::new("member_title_keys"))
                .query(titles)
                .materialized(true)
                .to_owned(),
        );
        page.from_clear()
            .from(Alias::new("member_title_keys"))
            .cross_join(input.table_as(QueryTable::Item, "i"))
            .and_where(col("i", "local_id").eq(col("member_title_keys", "local_id")))
            .with_cte(with);
        return Ok(true);
    }
    let Some(driver) = [predicate, unit_predicate]
        .into_iter()
        .find_map(filename_candidates::candidate)
    else {
        return Ok(false);
    };
    page.and_where(
        col("i", "local_id").in_subquery(filename_candidates::owner_keys(input, key, driver)?),
    );
    Ok(true)
}

/// UUID pages start from the UUID-ordered Item stream. A local-key driver is
/// admitted only after its complete equality/range set proves small.
fn page_candidate_plan(query: &ItemQuery) -> CandidatePlan<'_> {
    let mut plan = candidate_plan(query);
    if query.order.is_empty() {
        plan.filter = None;
    }
    plan
}

/// In a narrow shuffle, SQLite otherwise prices a primary-rowid probe below
/// the covering owner lookup. Its large Item payload is needed only after LIMIT.
fn prefer_shuffle_cover(input: &QuerySource, matching: &mut SelectStatement, alias: &str) {
    if input.backend() == DbBackend::Sqlite {
        matching.and_where(
            sea_orm::sea_query::Func::cust("likelihood")
                .arg(col(alias, "alive").eq(Expr::Constant(true.into())))
                .arg(Expr::Constant(0.01_f64.into()))
                .into(),
        );
    }
}

fn prepare_query(
    input: &QuerySource,
    backend: DbBackend,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    after: &str,
    limit: u32,
    plan: &CandidatePlan<'_>,
) -> ItemResult<Prepared> {
    crdt::validate_key(key)?;
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    // The shared async planner normalizes once before selecting any candidate.
    let binding = normalize::fingerprint(key, query)?;
    let cursor = ordering::decode(after, &binding, query)?;
    let has_edge = matches!(
        &query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    );
    let narrow_shuffle =
        !has_edge && matches!(query.order.as_slice(), [ItemQueryOrder::Shuffle { .. }]);
    let input = &input.for_rank(narrow_shuffle);
    let mut select = queries::select_query(input, key, &query.scope, limit)?;
    if narrow_shuffle {
        prefer_shuffle_cover(input, &mut select, "i");
        select
            .clear_selects()
            .columns(["local_id", "item_id"].map(|name| (Alias::new("i"), Alias::new(name))));
    }
    let has_candidate = apply_matching(input, &mut select, key, query, has_edge, plan)?;
    ordering::apply(
        input,
        &mut select,
        key,
        query,
        backend,
        cursor.as_ref(),
        has_candidate,
    )?;
    if narrow_shuffle {
        // Keep titles, serialized types and file metadata out of the complete
        // candidate sort. Only the selected limit+1 identities need hydration.
        let mut page = Query::select();
        page.from_subquery(select, Alias::new("ranked"))
            .cross_join(input.table_as(QueryTable::Item, "hydrated_item"))
            .cond_where(input.scope(key, "hydrated_item"))
            .and_where(col("hydrated_item", "local_id").eq(col("ranked", "local_id")))
            .columns(query_dsl::ITEM_SUMMARY.map(|name| ("hydrated_item", name)))
            .expr(col("ranked", "query_sort_key_0"))
            .order_by_expr(col("ranked", "query_sort_key_0"), Order::Asc)
            .order_by_expr(col("ranked", "item_id"), Order::Asc);
        select = page;
    }
    require_bindings(backend, &select)?;
    Ok(Prepared {
        select,
        query: query.clone(),
        binding,
        has_edge,
        prefix_proof: None,
        forward_time_proof: None,
        ordered_rows: None,
    })
}

fn apply_matching(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    has_edge: bool,
    plan: &CandidatePlan<'_>,
) -> ItemResult<bool> {
    // Expose mandatory Item keys outside the lazy residual CASE so both
    // SQLite and PostgreSQL can seek the existing binary ID/title indexes.
    select.cond_where(predicates::required_ids(&query.predicate, "i")?);
    select.cond_where(predicates::required_titles(&query.predicate, "i"));
    select.cond_where(predicates::required_file_hashes(&query.predicate, "i"));
    if let Some(filename) = plan.filename {
        filename_candidates::apply(input, select, key, filename)?;
    }
    let candidate = plan.filter;
    let filter_gate = if let Some(filter) = candidate {
        filters::apply_candidate(input, select, filter, key)?
    } else {
        None
    };
    let has_candidate = candidate.is_some() || plan.filename.is_some();
    if let Some(relation) = plan.relation {
        relations::apply_candidate(input, select, key, relation)?;
    }
    if plan.small_descendants {
        relations::apply_small_descendants(input, select, key, &query.scope)?;
    } else {
        relations::apply_reachable(input, select, key, &query.scope, plan.reverse_reachable)?;
    }
    let predicate = predicates::item(
        input,
        &query.predicate,
        key,
        "i",
        has_edge.then_some("e"),
        0,
        candidate.map(|candidate| candidate.filter),
    )?;
    if let Some(gate) = filter_gate {
        if input.backend() == DbBackend::Sqlite {
            // The complete selected range filter must pass before graph evidence.
            // It is compiled once; the canonical residual keeps its satisfied marker.
            let matched: Expr = Expr::case(predicate, Expr::Constant(true.into()))
                .finally(Expr::Constant(false.into()))
                .into();
            let guarded: Expr = Expr::case(gate, matched)
                .finally(Expr::Constant(false.into()))
                .into();
            select.cond_where(Cond::all().add(guarded));
        } else {
            select.cond_where(Cond::all().add(gate).add(predicate));
        }
    } else {
        select.cond_where(predicate);
    }
    Ok(has_candidate)
}

fn has_item_index_seek(value: &ItemPredicate) -> bool {
    match value {
        ItemPredicate::Ids { .. }
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. } => true,
        ItemPredicate::And { predicates } => predicates.iter().any(has_item_index_seek),
        ItemPredicate::Or { predicates } => {
            !predicates.is_empty() && predicates.iter().all(has_item_index_seek)
        }
        _ => false,
    }
}

/// Return `true` when `eligible_item_select` drives directly from the live
/// `weft_item` stream without a narrower scope, ID/title/file-hash seek (or
/// multi-index `OR` across them), filename, property/type filter, or relation
/// candidate driver.
///
/// In that case the natural keyset order is `(space_id, alive, item_id)` via
/// `weft_item_visible`, so an enclosing `ORDER BY item_id ASC LIMIT N` member
/// page must bind and order directly on `u.unit_id` instead of fencing the join
/// with `COALESCE(u.unit_id, u.unit_id)` (which blocks keyset pushdown and
/// forces a full-table scan + temp B-tree sort on every page).
pub(super) fn is_undriven_item_scan(query: &ItemQuery) -> bool {
    if !matches!(query.scope, ItemQueryScope::All) {
        return false;
    }
    if has_item_index_seek(&query.predicate) {
        return false;
    }
    let plan = candidate_plan(query);
    plan.filename.is_none()
        && plan.filter.is_none()
        && plan.relation.is_none()
        && !plan.reverse_reachable
        && !plan.small_descendants
}

/// Build a unique Item-ID relation for SQL CTEs/subqueries. Validate the public
/// query, then ignore its order: no order, cursor, limit, offset or time join is
/// emitted. Children/Parents are assertion units and are explicitly rejected;
/// use their Scope predicate membership in a node scope when that is intended.
///
/// Uniqueness follows from one live Item row, unique equality/type candidates,
/// SQL-deduplicated ranges and EXISTS/IN predicates. No IDs are materialized in
/// Rust. The caller must admit value indexes and execute its enclosing SELECT in the same snapshot:
/// normalize the query, clear its order, and pass that matching-only query to
/// graph_schema::require_value_indexes_at. Also admit the enclosing query's own
/// indexed paths and call require_bindings after adding its expressions.
pub(super) fn eligible_item_select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
) -> ItemResult<SelectStatement> {
    crdt::validate_key(key)?;
    let mut query = normalize::query(query)?;
    if matches!(
        query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    ) {
        return Err(ItemError::InvalidPage);
    }
    query.order.clear();
    let mut select = queries::scope_query(input, key, &query.scope)?;
    apply_matching(
        input,
        &mut select,
        key,
        &query,
        false,
        &candidate_plan(&query),
    )?;
    select
        .clear_order_by()
        .column((Alias::new("i"), Alias::new("item_id")));
    Ok(select)
}

/// Combined pages carry both the public identity and the local rejoin key.
/// Keep this matcher separate from the eligible-ID API used by counts and
/// other consumers. The caller admits value indexes in the same snapshot and
/// checks the final composed statement with `require_bindings`.
fn combined_matching(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
) -> ItemResult<SelectStatement> {
    crdt::validate_key(key)?;
    let query = normalize::query(query)?;
    let input = &input.for_rank(true);
    if let Some(mut select) = simple_owners::matching(input, key, &query)? {
        prefer_shuffle_cover(input, &mut select, "i");
        select.column((Alias::new("i"), Alias::new("shuffle_key")));
        return Ok(select);
    }
    let mut select = eligible_item_select(input, key, &query)?;
    prefer_shuffle_cover(input, &mut select, "i");
    select.columns(["local_id", "shuffle_key"].map(|name| (Alias::new("i"), Alias::new(name))));
    Ok(select)
}

pub(super) const MAX_BINDINGS: usize = 900;

/// Check the final composed SQL, including enclosing group/order/page clauses.
pub(super) fn require_bindings(backend: DbBackend, select: &SelectStatement) -> ItemResult<()> {
    // Count the actual backend parameters after every recursive/filter/order/
    // resume expression is present, including repeated expression parameters.
    if binding_count(backend, select)? > MAX_BINDINGS {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

pub(super) fn binding_count(backend: DbBackend, select: &SelectStatement) -> ItemResult<usize> {
    let (_, values) = match backend {
        DbBackend::Sqlite => select.build(SqliteQueryBuilder),
        DbBackend::Postgres => select.build(PostgresQueryBuilder),
        _ => return Err(ItemError::Schema),
    };
    Ok(values.0.len())
}

impl ItemQuery {
    pub(super) fn matching(predicate: ItemPredicate) -> Self {
        Self {
            scope: ItemQueryScope::All,
            predicate,
            order: Vec::new(),
        }
    }
    /// Validate raw budgets and return canonical matching/order serialization.
    /// Storage still admits indexed paths in the same transaction as execution.
    pub fn normalized(&self) -> ItemResult<Self> {
        normalize::query(self)
    }
}

pub(crate) async fn begin_item_read_snapshot(
    connection: &sea_orm::DatabaseConnection,
) -> ItemResult<DatabaseTransaction> {
    // PostgreSQL needs repeatable-read to bind declaration admission to the
    // query snapshot. SQLite's deferred read transaction already does this,
    // including the synchronous OPFS driver; it never acquires a write lock.
    let (isolation, access) = if connection.get_database_backend() == DbBackend::Postgres {
        (
            Some(IsolationLevel::RepeatableRead),
            Some(AccessMode::ReadOnly),
        )
    } else {
        (None, None)
    };
    Ok(db!(connection.begin_with_config(isolation, access))?)
}

pub(super) async fn enable_postgres_custom_plan(tx: &DatabaseTransaction) -> ItemResult<()> {
    // Graph/EAV dictionary columns (type_id, relation_id, path_id) are heavily
    // skewed across types in the same table. Enforce custom plans strictly for
    // the current read-only Item query transaction so dense executions never
    // trap sparse queries in a generic plan without leaking session-wide.
    if tx.get_database_backend() == DbBackend::Postgres {
        db!(tx.execute_raw(sea_orm::Statement::from_string(
            DbBackend::Postgres,
            "SET LOCAL plan_cache_mode = force_custom_plan",
        )))?;
    }
    Ok(())
}

async fn item_query_prepared_tx(
    tx: DatabaseTransaction,
    key: &ItemSpaceKey,
    expected: Option<&ItemReadVersion>,
    query: &ItemQuery,
    after: &str,
    limit: u32,
    mode: QueryMode,
) -> ItemResult<(DatabaseTransaction, Prepared)> {
    let backend = tx.get_database_backend();
    let prepared = async {
        enable_postgres_custom_plan(&tx).await?;
        let input = QuerySource::resolve_for_query(&tx, key, query).await?;
        if expected.is_some_and(|expected| input.version() != expected) {
            return Err(ItemError::StaleVersion);
        }
        let mut plan = page_candidate_plan(query);
        let mut prepared = prepare_query(&input, backend, key, query, after, limit, &plan)?;
        graph_schema::require_value_indexes(&tx, key, query, &input).await?;
        let mut replan = false;
        let probe = if prepared.has_edge
            || plan.filename.is_some()
            || predicates::has_ids(&query.predicate)
            || predicates::has_title(&query.predicate)
        {
            None
        } else if query.order.is_empty() {
            filters::candidate(&query.predicate, &query.order)
        } else if matches!(query.order.first(), Some(ItemQueryOrder::Title { .. }))
            || matches!(query.scope, ItemQueryScope::Reachable { .. })
        {
            filters::equality_candidate(&query.predicate)
        } else {
            None
        };
        if let Some(candidate) = probe
            && filters::small_candidate(&input, &tx, key, candidate).await?
        {
            plan.filter = Some(candidate);
            plan.relation = None;
            plan.reverse_reachable = true;
            replan = true;
        }
        // A wide default driver was never installed. Its complete
        // predicate therefore remains active on the Item UUID stream.
        if let Some(candidate) = plan.relation {
            if relations::small_candidate(&input, &tx, key, candidate).await? {
                plan.reverse_reachable = matches!(query.scope, ItemQueryScope::Reachable { .. });
                replan = plan.reverse_reachable;
            } else {
                let single_shuffle =
                    matches!(query.order.as_slice(), [ItemQueryOrder::Shuffle { .. }]);
                let fallback = if single_shuffle {
                    filters::candidate(&query.predicate, &query.order)
                        .filter(|candidate| candidate.has_property_driver())
                } else {
                    None
                };
                // Raw overflow may be parallel evidence for few Items. A
                // bare Type does not justify replacing a Shuffle relation.
                // Keep the existing complete property/range fallback and
                // non-Shuffle policy; overflow never proves reverse scope.
                if !single_shuffle || fallback.is_some() {
                    plan.relation = None;
                    plan.filter = fallback;
                    replan = true;
                }
            }
        }
        if plan.filter.is_none()
            && plan.filename.is_none()
            && plan.relation.is_none()
            && !plan.reverse_reachable
            && matches!(
                query.order.as_slice(),
                [ItemQueryOrder::Title { .. } | ItemQueryOrder::Time { .. }]
            )
            && relations::small_descendants(&input, &tx, key, &query.scope).await?
        {
            plan.small_descendants = true;
            replan = true;
        }
        if replan {
            prepared = prepare_query(&input, backend, key, query, after, limit, &plan)?;
        }
        if plan.filter.is_none()
            && plan.filename.is_none()
            && plan.relation.is_none()
            && !plan.small_descendants
            && !plan.reverse_reachable
            && matches!(query.scope, ItemQueryScope::Reachable { .. })
        {
            let cursor = ordering::decode(after, &prepared.binding, query)?;
            if let Some(mut select) =
                ordering::prefix_select(&input, key, query, cursor.as_ref(), limit)?
            {
                apply_matching(
                    &input,
                    &mut select,
                    key,
                    query,
                    false,
                    &CandidatePlan {
                        reverse_reachable: true,
                        ..CandidatePlan::default()
                    },
                )?;
                prepared.prefix_proof =
                    select_if_sufficient(&tx, &mut prepared, select, &mode, limit).await?;
            }
            // Keep the cheap bounded prefix first. Only its same-snapshot
            // insufficiency permits the unbounded present-time stream.
            if prepared.prefix_proof == Some(false)
                && let Some(select) =
                    ordering::forward_time_select(&input, key, query, cursor.as_ref(), limit)?
            {
                prepared.forward_time_proof =
                    select_if_sufficient(&tx, &mut prepared, select, &mode, limit).await?;
            }
        }
        Ok(prepared)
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

pub(super) async fn query_live_tx(
    tx: DatabaseTransaction,
    key: &ItemSpaceKey,
    expected: Option<&ItemReadVersion>,
    query: &ItemQuery,
    after: &str,
    limit: u32,
) -> ItemResult<ItemList> {
    let (tx, prepared) =
        item_query_prepared_tx(tx, key, expected, query, after, limit, QueryMode::Page).await?;
    let result = async {
        let mut rows = match prepared.ordered_rows {
            Some(rows) => rows,
            None => db!(tx.query_all(&prepared.select))?,
        };
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let mut through = after.to_owned();
        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let entry = ItemEntry {
                item: queries::summary(&row)?,
                edge: if prepared.has_edge {
                    Some(queries::edge_value(&row)?)
                } else {
                    None
                },
            };
            through = ordering::encode(&prepared.binding, &prepared.query, &row, &entry)?;
            entries.push(entry);
        }
        Ok(ItemList {
            entries,
            through,
            has_more,
        })
    }
    .await;
    queries::finish_read(tx, result).await
}

impl crate::ItemReadHandle {
    pub async fn item_query(
        &self,
        key: &ItemSpaceKey,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        let query = normalize::query(query)?;
        let tx = self.item_query_snapshot().await?;
        query_live_tx(tx, key, None, &query, after, limit).await
    }
}

impl Store {
    async fn item_query_prepared(
        &self,
        key: &ItemSpaceKey,
        expected: Option<&ItemReadVersion>,
        query: &ItemQuery,
        after: &str,
        limit: u32,
        mode: QueryMode,
    ) -> ItemResult<(DatabaseTransaction, Prepared)> {
        let query = normalize::query(query)?;
        let tx = self.item_query_snapshot().await?;
        item_query_prepared_tx(tx, key, expected, &query, after, limit, mode).await
    }

    /// Begin an Item read transaction, nesting inside a pinned snapshot
    /// when this Store belongs to one.
    pub async fn item_query_snapshot(&self) -> ItemResult<DatabaseTransaction> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(snapshot) = &self.item_read_snapshot {
            return Ok(snapshot.tx.begin().await?);
        }
        begin_item_read_snapshot(&self.connection).await
    }

    /// Query live metadata without loading bodies, checkpoints or a whole graph.
    /// A cursor is a live keyset boundary, not a cross-page snapshot. Restart
    /// after watch changes; unchanged data pages exactly once in the full order.
    pub async fn item_query(
        &self,
        key: &ItemSpaceKey,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.query_live(key, None, query, after, limit).await
    }

    /// Resolve the expected version and execute the query inside the same read snapshot.
    pub async fn item_query_checked(
        &self,
        key: &ItemSpaceKey,
        expected: &ItemReadVersion,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        self.query_live(key, Some(expected), query, after, limit)
            .await
    }

    async fn query_live(
        &self,
        key: &ItemSpaceKey,
        expected: Option<&ItemReadVersion>,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<ItemList> {
        let query = normalize::query(query)?;
        let tx = self.item_query_snapshot().await?;
        query_live_tx(tx, key, expected, &query, after, limit).await
    }

    /// Explain the same admitted query and snapshot contract as item_query.
    /// Uses scalar COUNT proofs instead of fetching listing rows, then explains
    /// the same selected SELECT (never ANALYZE). Ordered-prefix and forward-time
    /// decisions are labelled separately from backend plan rows. Logs neither
    /// SQL nor parameters.
    pub async fn item_query_explain(
        &self,
        key: &ItemSpaceKey,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<Vec<String>> {
        let (tx, prepared) = self
            .item_query_prepared(key, None, query, after, limit, QueryMode::Explain)
            .await?;
        let result = async {
            let mut plan = query_dsl::explain(&tx, prepared.select).await?;
            if let Some(sufficient) = prepared.prefix_proof {
                plan.insert(0, if sufficient {
                    "WEFT PLAN: ordered prefix selected by same-snapshot SQL proof; prefix row cap 4096 is not a scan bound"
                } else if prepared.forward_time_proof == Some(true) {
                    "WEFT PLAN: ordered prefix insufficient; forward Time stream selected by same-snapshot SQL proof"
                } else if prepared.forward_time_proof == Some(false) {
                    "WEFT PLAN: ordered prefix insufficient; forward Time stream insufficient; complete canonical plan retained"
                } else {
                    "WEFT PLAN: ordered prefix insufficient; complete canonical plan retained"
                }.to_owned());
            }
            Ok(plan)
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
