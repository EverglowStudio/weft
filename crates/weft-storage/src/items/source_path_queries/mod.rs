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

use query_dsl::col;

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

async fn prepare(
    tx: &DatabaseTransaction,
    input: &QuerySource,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    request: &ItemSourceChildrenRequest,
) -> ItemResult<Prepared> {
    let mut plan = selection::plan(input, key, request)?;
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
    plan.admit(tx, key, input).await?;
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
    let components = if let Some(ItemSourceChildIdentity::DirectoryHash {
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
    let select = sql::select(
        input,
        key,
        &plan,
        request,
        &cursor,
        namespace_relation,
        tx.get_database_backend(),
        &components,
    )?;
    graph_queries::require_bindings(tx.get_database_backend(), &select)?;
    Ok(Prepared {
        select,
        hash_probe,
        cursor,
    })
}

impl Store {
    query_dsl::current_item_reads! {
    item_source_children => item_source_children_at(ItemSourceChildrenRequest) -> ItemSourceChildrenPage;
    /// Explain exactly the production page/lookup plan, including its anchor.
    item_source_children_explain => item_source_children_explain_at(ItemSourceChildrenRequest) -> Vec<String>;
    }

    /// Admission, source witnesses, resume anchors and hydration all use point.
    pub async fn item_source_children_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSourceChildrenRequest,
    ) -> ItemResult<ItemSourceChildrenPage> {
        let request = validate::request(request)?;
        self.read_item_query(key, point, Some(&request.expected), async |tx, input| {
            let mut prepared = prepare(tx, input, key, point, &request).await?;
            let rows = db!(tx.query_all(&prepared.select))?;
            let (entries, through, has_more) = if matches!(
                request.identity,
                Some(
                    ItemSourceChildIdentity::DirectoryHash { .. }
                        | ItemSourceChildIdentity::DirectoryPrefix { .. }
                        | ItemSourceChildIdentity::Files { .. }
                )
            ) {
                // Exact identity reads must return all matching occurrences.
                if rows.len() > MAX_ITEM_PAGE as usize {
                    return Err(ItemError::Capacity);
                }
                (
                    rows.iter()
                        .map(|row| sql::entry(row, &request))
                        .collect::<ItemResult<_>>()?,
                    String::new(),
                    false,
                )
            } else {
                let entries = prepared.cursor.page(
                    rows,
                    request.limit,
                    |row| sql::entry(row, &request),
                    |row, _| Ok(Some(cursor::Position::row(row)?)),
                )?;
                (entries, prepared.cursor.encode()?, !prepared.cursor.done)
            };
            let result = ItemSourceChildrenPage {
                entries,
                through,
                has_more,
                version: prepared.cursor.stamp,
            };
            result.validate()?;
            Ok(result)
        })
        .await
    }

    pub async fn item_source_children_explain_at(
        &self,
        key: &ItemSpaceKey,
        point: &ItemReadPoint,
        request: &ItemSourceChildrenRequest,
    ) -> ItemResult<Vec<String>> {
        let request = validate::request(request)?;
        self.read_item_query(key, point, Some(&request.expected), async |tx, input| {
            let prepared = prepare(tx, input, key, point, &request).await?;
            let mut result = Vec::new();
            if let Some(probe) = prepared.hash_probe {
                result.extend(query_dsl::explain(tx, &probe).await?);
            }
            result.extend(query_dsl::explain(tx, &prepared.select).await?);
            transport::bounded_json(&result, MAX_ITEM_PAGE_BYTES)?;
            Ok(result)
        })
        .await
    }
}
