//! One SQL witness owns namespace, path and File; reduction precedes paging.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod adjacency_tests;
mod bytes;
mod cursor;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod files_tests;
#[cfg(test)]
mod plan_tests;
mod selection;
mod sql;
mod validate;
mod witnesses;

use super::{
    crdt, date_queries, graph_index, graph_queries, queries,
    query_source::{OwnerRef, QuerySource, QueryTable},
    selection_queries::{plan, validate as selection_validate},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult, Statement,
    sea_query::{
        Alias, Cond, ExplainStatement, Expr, ExprTrait, Func, JoinType, Order,
        PostgresQueryBuilder, Query, SelectStatement, SqliteQueryBuilder, WithClause,
    },
};
use serde::{Deserialize, Serialize};

const MAX_CURSOR: usize = 4096;

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

struct Prepared {
    select: SelectStatement,
    cursor: cursor::Cursor,
}

// PostgreSQL needs the actual dictionary key to estimate a rare relation
// against its per-column statistics. Resolve it inside the same read snapshot.
async fn namespace_relation(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    relation: &str,
) -> ItemResult<Option<i64>> {
    let lookup = Query::select()
        .column(Alias::new("name_id"))
        .from(Alias::new("weft_item_name"))
        .and_where(Expr::col(Alias::new("space_id")).eq(input.dictionary_space(key)))
        .and_where(Expr::col(Alias::new("name")).eq(relation))
        .to_owned();
    db!(tx.query_one(&lookup))?
        .map(|row| row.try_get("", "name_id"))
        .transpose()
        .map_err(Into::into)
}

async fn prepare(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: &ItemSourceChildrenRequest,
) -> ItemResult<Prepared> {
    let request = validate::request(request)?;
    let input = QuerySource::resolve(tx, key, point).await?;
    if input.version() != &request.expected {
        return Err(ItemError::StaleVersion);
    }
    let mut plan = selection::plan(&input, key, &request)?;
    plan.add_steps(&request.source_steps)?;
    plan.add_index(&request.path);
    if let Some(
        ItemSourceChildIdentity::DirectoryHash { component_path, .. }
        | ItemSourceChildIdentity::DirectoryPrefix { component_path, .. },
    ) = &request.identity
    {
        plan.add_index(component_path);
    }
    if let Some(ItemSourceChildIdentity::Files {
        source_predicate,
        file_predicate,
    }) = &request.identity
    {
        // Include both exact-owner predicates in the same snapshot's index
        // admission, including any paths nested in their relation predicates.
        plan.add_order(validate::predicate_query(source_predicate));
        plan.add_order(validate::predicate_query(file_predicate));
    }
    plan.admit(tx, key, &input).await?;
    // Page size is deliberately not an identity; a caller may change it on resume.
    let context = queries::read_point_binding(
        point,
        &(
            "source_children_v2",
            &request.scope,
            &request.source_steps,
            &request.namespace_relation,
            &request.path_relation,
            &request.file_relation,
            &request.path,
            &request.position,
            &request.identity,
            &request.expected,
        ),
    )?;
    let binding = plan.binding(key, &context)?;
    let cursor = cursor::Cursor::new(&request.after, binding, input.version().clone())?;
    let namespace_relation = if request.position.is_none() {
        namespace_relation(tx, &input, key, &request.namespace_relation).await?
    } else {
        None
    };
    let select = sql::select(
        &input,
        key,
        &plan,
        &request,
        &cursor,
        namespace_relation,
        tx.get_database_backend(),
    )?;
    graph_queries::require_bindings(tx.get_database_backend(), &select)?;
    Ok(Prepared { select, cursor })
}

impl Store {
    pub async fn item_source_children(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSourceChildrenRequest,
    ) -> ItemResult<ItemSourceChildrenPage> {
        self.item_source_children_at(key, &ItemReadPoint::Current, request)
            .await
    }

    /// Admission, source witnesses, resume anchors and hydration all use point.
    pub async fn item_source_children_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSourceChildrenRequest,
    ) -> ItemResult<ItemSourceChildrenPage> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let mut prepared = prepare(&tx, key, point, request).await?;
            let rows = db!(tx.query_all(&prepared.select))?;
            if matches!(
                request.identity,
                Some(
                    ItemSourceChildIdentity::DirectoryHash { .. }
                        | ItemSourceChildIdentity::DirectoryPrefix { .. }
                        | ItemSourceChildIdentity::Files { .. }
                )
            ) {
                // SQL has already qualified and deduplicated complete
                // components/occurrences. Never return a partial bucket.
                if rows.len() > MAX_ITEM_PAGE as usize {
                    return Err(ItemError::Capacity);
                }
                let result = ItemSourceChildrenPage {
                    entries: rows
                        .iter()
                        .map(|row| sql::entry(row, request))
                        .collect::<ItemResult<_>>()?,
                    through: String::new(),
                    has_more: false,
                    version: prepared.cursor.stamp,
                };
                result.validate()?;
                return Ok(result);
            }
            let mut has_more = rows.len() > request.limit as usize;
            let mut entries = Vec::new();
            // Reserve cursor/envelope overhead; never split a path component.
            let mut bytes = 16 * 1024;
            for row in rows.into_iter().take(request.limit as usize) {
                let entry = sql::entry(&row, request)?;
                let size = transport::bounded_json(&entry, MAX_ITEM_PAGE_BYTES)?.len() + 1;
                if bytes + size > MAX_ITEM_PAGE_BYTES {
                    if entries.is_empty() {
                        return Err(ItemError::Capacity);
                    }
                    has_more = true;
                    break;
                }
                bytes += size;
                prepared.cursor.position = Some(cursor::Position::row(&row)?);
                entries.push(entry);
            }
            prepared.cursor.done = !has_more;
            let result = ItemSourceChildrenPage {
                entries,
                through: prepared.cursor.encode()?,
                has_more,
                version: prepared.cursor.stamp,
            };
            result.validate()?;
            Ok(result)
        }
        .await;
        queries::finish_read(tx, result).await
    }

    /// Explain exactly the production page/lookup plan, including its anchor.
    pub async fn item_source_children_explain(
        &self,
        key: &ItemSpaceKey,
        request: &ItemSourceChildrenRequest,
    ) -> ItemResult<Vec<String>> {
        self.item_source_children_explain_at(key, &ItemReadPoint::Current, request)
            .await
    }

    pub async fn item_source_children_explain_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSourceChildrenRequest,
    ) -> ItemResult<Vec<String>> {
        request.validate()?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let prepared = prepare(&tx, key, point, request).await?;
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
            transport::bounded_json(&result, MAX_ITEM_PAGE_BYTES)?;
            Ok(result)
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
