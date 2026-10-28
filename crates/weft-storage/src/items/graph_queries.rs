//! SQL metadata queries. Every predicate is applied before the keyset limit.
mod filters;
mod normalize;
mod ordering;
mod relations;

use super::{crdt, graph_index, graph_schema, queries, *};
use crate::{Store, repository::db};
use sea_orm::{
    AccessMode, ConnectionTrait, DatabaseTransaction, DbBackend, IsolationLevel, Statement,
    TransactionTrait,
    sea_query::{
        Alias, Cond, ExplainStatement, Expr, ExprTrait, Order, PostgresQueryBuilder, Query,
        SelectStatement, SqliteQueryBuilder,
    },
};
use serde::{Deserialize, Serialize};

fn col(table: &str, column: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(column)))
}

struct Prepared {
    select: SelectStatement,
    query: ItemQuery,
    binding: String,
    has_edge: bool,
}

fn prepare_query(
    backend: DbBackend,
    key: &ItemSpaceKey,
    query: &ItemQuery,
    after: &str,
    limit: u32,
) -> ItemResult<Prepared> {
    crdt::validate_key(key)?;
    if !(1..=MAX_ITEM_PAGE).contains(&limit) {
        return Err(ItemError::InvalidPage);
    }
    let query = normalize::query(query)?;
    let binding = normalize::fingerprint(key, &query)?;
    let cursor = ordering::decode(after, &binding, &query)?;
    let has_edge = matches!(
        &query.scope,
        ItemQueryScope::Children { .. } | ItemQueryScope::Parents { .. }
    );
    let mut select = queries::select_query(key, &query.scope, limit);
    // Ordered queries retain their own driving projection. ID-order queries
    // may stream an exact, deduplicated equality/type index candidate instead.
    let candidate = (!has_edge && query.order == ItemQueryOrder::ScopeDefault).then_some(key);
    let has_candidate = filters::apply_filter(&mut select, &query.filter, "item", "i", candidate)?;
    if has_edge {
        filters::apply_filter(&mut select, &query.edge_filter, "edge", "e", None)?;
    }
    relations::reachable(&mut select, key, &query.scope);
    relations::filters(&mut select, &query.relations)?;
    ordering::apply(&mut select, &query, backend, cursor.as_ref(), has_candidate)?;
    // Count the actual backend parameters after every recursive/filter/order/
    // resume expression is present, including repeated expression parameters.
    let (_, values) = match backend {
        DbBackend::Sqlite => select.build(SqliteQueryBuilder),
        DbBackend::Postgres => select.build(PostgresQueryBuilder),
        _ => return Err(ItemError::Schema),
    };
    if values.0.len() > normalize::MAX_BINDINGS {
        return Err(ItemError::InvalidPage);
    }
    Ok(Prepared {
        select,
        query,
        binding,
        has_edge,
    })
}

impl Store {
    async fn item_query_snapshot(&self) -> ItemResult<DatabaseTransaction> {
        // PostgreSQL needs repeatable-read to bind declaration admission to the
        // query snapshot. SQLite's deferred read transaction already does this,
        // including the synchronous OPFS driver; it never acquires a write lock.
        let (isolation, access) = if self.connection.get_database_backend() == DbBackend::Postgres {
            (
                Some(IsolationLevel::RepeatableRead),
                Some(AccessMode::ReadOnly),
            )
        } else {
            (None, None)
        };
        Ok(db!(self.connection.begin_with_config(isolation, access))?)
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
        let prepared = prepare_query(
            self.connection.get_database_backend(),
            key,
            query,
            after,
            limit,
        )?;
        let tx = self.item_query_snapshot().await?;
        graph_schema::require_value_indexes(&tx, key, &prepared.query).await?;
        let mut rows = db!(tx.query_all(&prepared.select))?;
        db!(tx.commit())?;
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

    /// Explain the same admitted query and snapshot contract as item_query.
    /// This only plans (never ANALYZE) and logs neither SQL nor parameters.
    pub async fn item_query_explain(
        &self,
        key: &ItemSpaceKey,
        query: &ItemQuery,
        after: &str,
        limit: u32,
    ) -> ItemResult<Vec<String>> {
        let backend = self.connection.get_database_backend();
        let prepared = prepare_query(backend, key, query, after, limit)?;
        let explain = ExplainStatement::new().statement(prepared.select);
        let ((sql, values), column) = match backend {
            DbBackend::Sqlite => (explain.query_plan().build(SqliteQueryBuilder), "detail"),
            DbBackend::Postgres => (explain.build(PostgresQueryBuilder), "QUERY PLAN"),
            _ => return Err(ItemError::Schema),
        };
        let tx = self.item_query_snapshot().await?;
        graph_schema::require_value_indexes(&tx, key, &prepared.query).await?;
        let statement = Statement::from_sql_and_values(backend, sql, values.0);
        let rows = db!(tx.query_all_raw(statement))?;
        db!(tx.commit())?;
        rows.into_iter()
            .map(|row| row.try_get("", column).map_err(ItemError::from))
            .collect()
    }
}
