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
    crdt, date_queries, graph_queries, queries,
    query_source::{OwnerRef, QuerySource, QueryTable},
    selection_queries::{plan, validate as selection_validate},
    *,
};
use crate::{Store, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, QueryResult,
    sea_query::{
        Alias, Cond, Expr, ExprTrait, Func, JoinType, Order, Query, SelectStatement, WithClause,
    },
};
use serde::{Deserialize, Serialize};

use query_dsl::MAX_CURSOR;

use ItemSourceChildIdentity as Identity;
use query_dsl::{BindRelations, Graph, Snapshot, col, field, rows};

struct Prepared {
    select: SelectStatement,
    hash_probe: Option<SelectStatement>,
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
        .column("name_id")
        .from("weft_item_name")
        .and_where(Expr::col("space_id").eq(input.dictionary_space(key)))
        .and_where(Expr::col("name").eq(relation))
        .to_owned();
    db!(tx.query_one(&lookup))?
        .map(|row| row.try_get("", "name_id"))
        .transpose()
        .map_err(Into::into)
}

impl ItemSourceChildrenRequest {
    async fn prepared(&self, read: Snapshot<'_>) -> ItemResult<Prepared> {
        let Snapshot {
            tx,
            input,
            key,
            point,
        } = read;
        let request = self;
        let mut plan = selection::plan(input, key, request)?;
        plan.add_steps(&request.source_steps)?;
        plan.add_index(&request.path);
        if let Some(path) = request.component_path() {
            plan.add_index(path);
        }
        if let Some(Identity::Files {
            source_predicate,
            file_predicate,
        }) = &request.identity
        {
            // Include both exact-owner predicates in the same snapshot's index
            // admission, including any paths nested in their relation predicates.
            plan.add_order(ItemQuery::matching(source_predicate.clone()));
            plan.add_order(ItemQuery::matching(file_predicate.clone()));
        }
        plan.admit(tx).await?;
        // Page size is deliberately not an identity; a caller may change it on resume.
        let context = queries::read_point_binding(
            point,
            &(
                "source_children_v3",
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
        if let Some(position) = &cursor.position {
            position.validate()?;
        }
        let namespace_relation = if request.position.is_none() {
            namespace_relation(tx, input, key, &request.namespace_relation).await?
        } else {
            None
        };
        let mut hash_probe = None;
        let components = if let Some(Identity::DirectoryHash {
            value_hash,
            component_path,
        }) = &request.identity
        {
            let hash = validate::component_hash(value_hash)?;
            hash_probe = Some(value_lookup::probe(
                input,
                key,
                component_path,
                "string",
                &hash,
            )?);
            query_dsl::hash_values(tx, input, key, component_path, "string", &hash).await?
        } else {
            Vec::new()
        };
        let select = sql::select(&plan, request, &cursor, namespace_relation, &components)?;
        graph_queries::require_bindings(tx.get_database_backend(), &select)?;
        Ok(Prepared {
            select,
            hash_probe,
            cursor,
        })
    }
}

impl Store {
    query_dsl::snapshot_reads! {
        item_source_children => item_source_children_at(ItemSourceChildrenRequest) -> ItemSourceChildrenPage: read_page, expected => normalized;
        item_source_children_explain => item_source_children_explain_at(ItemSourceChildrenRequest) -> Vec<String>: explain_page, expected => normalized;
    }
}

impl ItemSourceChildrenRequest {
    async fn read_page(&self, read: Snapshot<'_>) -> ItemResult<ItemSourceChildrenPage> {
        let mut plan = self.prepared(read).await?;
        let rows = read.all(&plan.select).await?;
        let entry = |row: &QueryResult| sql::entry(row, self);
        let (entries, through, has_more) = if self.full_lookup() {
            if rows.len() > MAX_ITEM_PAGE as usize {
                return Err(ItemError::Capacity);
            }
            (
                rows.iter().map(entry).collect::<ItemResult<_>>()?,
                String::new(),
                false,
            )
        } else {
            let entries = plan.cursor.page(rows, self.limit, entry, |row, _| {
                Ok(Some(cursor::Position::row(row)?))
            })?;
            (entries, plan.cursor.encode()?, !plan.cursor.done)
        };
        let page = ItemSourceChildrenPage {
            entries,
            through,
            has_more,
            version: plan.cursor.stamp,
        };
        page.validate()?;
        Ok(page)
    }

    async fn explain_page(&self, read: Snapshot<'_>) -> ItemResult<Vec<String>> {
        let plan = self.prepared(read).await?;
        let mut details = vec![];
        for q in plan.hash_probe.iter().chain([&plan.select]) {
            details.extend(query_dsl::explain(read.tx, q).await?);
        }
        transport::bounded_json(&details, MAX_ITEM_PAGE_BYTES)?;
        Ok(details)
    }
}
