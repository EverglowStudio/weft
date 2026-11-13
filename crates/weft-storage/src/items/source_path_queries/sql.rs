//! Candidate Source identities are reduced completely before keyset paging.
use super::*;
use sea_orm::sea_query::UnionType;

const KEYS: [&str; 6] = [
    "component",
    "child_kind",
    "namespace_id",
    "source_id",
    "path_id",
    "edge_id",
];

fn candidates(backend: DbBackend) -> ItemResult<SelectStatement> {
    let mut query = Query::select();
    query
        .from_as(Alias::new("source_path_candidates"), Alias::new("w"))
        .columns(["namespace_id", "witness_source"].map(|c| (Alias::new("w"), Alias::new(c))));
    let (component, separator) = bytes::component(col("w", "tail"), backend)?;
    let kind: Expr = Expr::case(separator.gt(0_i32), 1_i32).finally(2_i32).into();
    query
        .expr_as(kind, Alias::new("child_kind"))
        .expr_as(component, Alias::new("component"));
    Ok(query)
}

fn identities() -> SelectStatement {
    let mut query = Query::select();
    query
        .from_as(Alias::new("source_child_candidates"), Alias::new("c"))
        .columns(
            ["namespace_id", "child_kind", "component"].map(|c| (Alias::new("c"), Alias::new(c))),
        )
        .expr_as(col("c", "witness_source"), Alias::new("anchor_source"));
    for (witness, identity) in [
        ("witness_source", "source_id"),
        ("witness_path", "path_id"),
        ("witness_edge", "edge_id"),
    ] {
        let value: Expr = Expr::case(col("c", "child_kind").eq(2_i32), col("c", witness))
            .finally(Vec::<u8>::new())
            .into();
        query.expr_as(value, Alias::new(identity));
    }
    query
}

fn directory_candidates(backend: DbBackend) -> ItemResult<SelectStatement> {
    // Namespace + complete component is the entire directory identity. The
    // minimum is a candidate only; it must still prove this Source's full graph.
    Ok(Query::select()
        .from_as(Alias::new("source_child_candidates"), Alias::new("c"))
        .columns(["namespace_id", "component"].map(|c| (Alias::new("c"), Alias::new(c))))
        .expr_as(
            bytes::minimum_uuid(col("c", "witness_source"), backend)?,
            Alias::new("first_source"),
        )
        .and_where(col("c", "child_kind").eq(1_i32))
        .group_by_columns(["namespace_id", "component"].map(|c| (Alias::new("c"), Alias::new(c))))
        .to_owned())
}

fn directories(backend: DbBackend) -> SelectStatement {
    let first = Query::select()
        .column((Alias::new("source_live"), Alias::new("item_id")))
        .from(Alias::new("source_live"))
        .and_where(col("source_live", "item_id").eq(col("d", "first_source")))
        .to_owned();
    let mut remaining = Query::select();
    remaining
        .from_as(Alias::new("source_child_candidates"), Alias::new("c"))
        .expr(col("c", "witness_source"))
        .and_where(col("c", "child_kind").eq(1_i32))
        .and_where(col("c", "namespace_id").eq(col("d", "namespace_id")))
        .and_where(col("c", "component").eq(col("d", "component")))
        // The complete group's minimum is already known. Exclude it by
        // inequality: a redundant > bound can make SQLite choose an Item UUID
        // range scan instead of the equality probe supplied by this candidate.
        .and_where(col("c", "witness_source").ne(col("d", "first_source")));
    let known = col("source_live", "item_id").eq(col("c", "witness_source"));
    if backend == DbBackend::Sqlite {
        remaining
            .cross_join(Alias::new("source_live"))
            .and_where(known);
    } else {
        remaining.join(JoinType::InnerJoin, Alias::new("source_live"), known);
    }
    // Only an invalid minimum needs the remaining complete candidate set.
    // COALESCE is lazy on both backends. There is no witness scan cap: LIMIT 1
    // chooses the minimum after all same-Source qualification conditions.
    remaining
        .order_by_expr(col("c", "witness_source"), Order::Asc)
        .limit(1);
    let anchor: Expr = Func::coalesce([Expr::from(first), Expr::from(remaining)]).into();
    let mut result = Query::select();
    result
        .from_as(Alias::new("source_directory_candidates"), Alias::new("d"))
        .expr_as(col("d", "component"), Alias::new("component"))
        .expr_as(Expr::val(1_i32), Alias::new("child_kind"))
        .expr_as(col("d", "namespace_id"), Alias::new("namespace_id"));
    for key in ["source_id", "path_id", "edge_id"] {
        result.expr_as(Expr::val(Vec::<u8>::new()), Alias::new(key));
    }
    result.expr_as(anchor, Alias::new("anchor_source"));
    result
}

fn directory_children() -> SelectStatement {
    Query::select()
        .from_as(Alias::new("source_directory_matches"), Alias::new("c"))
        .columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
        .column((Alias::new("c"), Alias::new("anchor_source")))
        .and_where(col("c", "anchor_source").is_not_null())
        .to_owned()
}

fn exact(request: &ItemSourceChildrenRequest) -> ItemResult<Cond> {
    let mut result = Cond::all();
    match &request.identity {
        None => {}
        Some(ItemSourceChildIdentity::Namespace { namespace_id }) => {
            result = result
                .add(col("c", "child_kind").eq(0_i32))
                .add(col("c", "namespace_id").eq(physical_keys::uuid_bytes(namespace_id)?));
        }
        Some(ItemSourceChildIdentity::Directory { position }) => {
            let parent = request.position.as_ref().ok_or(ItemError::InvalidPage)?;
            if position.namespace_id != parent.namespace_id
                || position.components.len() != parent.components.len() + 1
                || !position.components.starts_with(&parent.components)
            {
                return Ok(result.add(Expr::val(false)));
            }
            result = result
                .add(col("c", "child_kind").eq(1_i32))
                .add(
                    col("c", "namespace_id").eq(physical_keys::uuid_bytes(&position.namespace_id)?),
                )
                .add(
                    col("c", "component").eq(position
                        .components
                        .last()
                        .ok_or(ItemError::InvalidPage)?
                        .as_bytes()
                        .to_vec()),
                );
        }
        Some(
            ItemSourceChildIdentity::DirectoryHash { .. }
            | ItemSourceChildIdentity::DirectoryPrefix { .. },
        ) => {
            result = result.add(col("c", "child_kind").eq(1_i32));
        }
        Some(ItemSourceChildIdentity::File { identity }) => {
            result = result
                .add(col("c", "child_kind").eq(2_i32))
                .add(
                    col("c", "namespace_id").eq(physical_keys::uuid_bytes(&identity.namespace_id)?),
                )
                .add(col("c", "source_id").eq(physical_keys::uuid_bytes(&identity.source_id)?))
                .add(col("c", "path_id").eq(physical_keys::uuid_bytes(&identity.path_id)?))
                .add(col("c", "edge_id").eq(physical_keys::uuid_bytes(&identity.edge_id)?));
        }
    }
    Ok(result)
}

fn order(query: &mut SelectStatement, alias: &str) {
    for key in KEYS {
        query.order_by_expr(col(alias, key), Order::Asc);
    }
}

pub(super) fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    cursor: &cursor::Cursor,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    // No global eligible/selection_units relation may precede the indexed
    // Source candidate. The plan still supplies normalization and admission.
    let mut with = WithClause::new();
    if let Some(position) = &request.position {
        with.cte(plan::cte(
            "source_path_candidates",
            witnesses::sources(
                input,
                key,
                request,
                Expr::val(physical_keys::uuid_bytes(&position.namespace_id)?),
                backend,
            )?,
        ))
        .cte(
            plan::cte("source_child_candidates", candidates(backend)?)
                .materialized(true)
                .to_owned(),
        )
        // Each consumer supplies one candidate UUID. Never materialize this
        // reusable qualification as a scan of every Item in the space.
        .cte(
            plan::cte(
                "source_qualified",
                witnesses::qualified_sources(input, key, plan, request, backend)?,
            )
            .materialized(false)
            .to_owned(),
        );
        let mut children = if matches!(request.identity, Some(ItemSourceChildIdentity::File { .. }))
        {
            witnesses::files(input, key, request, backend)?
        } else {
            with.cte(
                plan::cte(
                    "source_live",
                    witnesses::live_sources(input, key, request, backend)?,
                )
                .materialized(false)
                .to_owned(),
            )
            .cte(plan::cte(
                "source_directory_candidates",
                directory_candidates(backend)?,
            ))
            .cte(
                plan::cte("source_directory_matches", directories(backend))
                    .materialized(true)
                    .to_owned(),
            );
            directory_children()
        };
        if request.identity.is_none() {
            children.union(
                UnionType::All,
                witnesses::files(input, key, request, backend)?,
            );
        }
        with.cte(plan::cte("source_children", children));
    } else {
        with.cte(plan::cte(
            "source_namespace_ids",
            witnesses::namespace_ids(input, key, request)?,
        ))
        .cte(
            plan::cte(
                "source_child_candidates",
                witnesses::namespaces(input, key, plan, request, backend)?,
            )
            .materialized(true)
            .to_owned(),
        )
        .cte(plan::cte("source_child_identities", identities()))
        .cte(plan::cte(
            "source_children",
            Query::select()
                .from_as(Alias::new("source_child_identities"), Alias::new("c"))
                .columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
                .column((Alias::new("c"), Alias::new("anchor_source")))
                .and_where(col("c", "anchor_source").is_not_null())
                .to_owned(),
        ));
    }
    let mut page = Query::select();
    page.from_as(Alias::new("source_children"), Alias::new("c"))
        .columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
        .column((Alias::new("c"), Alias::new("anchor_source")))
        .cond_where(exact(request)?)
        .limit(u64::from(request.limit) + 1);
    if cursor.done {
        page.and_where(Expr::val(false));
    } else if let Some(position) = &cursor.position {
        page.cond_where(position.resume("c")?);
    }
    order(&mut page, "c");
    with.cte(plan::cte("source_child_page", page));
    let mut result = Query::select();
    result
        .from_as(Alias::new("source_child_page"), Alias::new("c"))
        .columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
        .column((Alias::new("c"), Alias::new("anchor_source")))
        .join(
            JoinType::LeftJoin,
            input.table_as(QueryTable::Edge, "e"),
            Cond::all()
                .add(col("c", "child_kind").eq(2_i32))
                .add(input.scope(key, "e"))
                .add(col("e", "edge_id").eq(col("c", "edge_id")))
                .add(col("e", "alive").eq(true)),
        );
    let summary_id: Expr = Expr::case(col("c", "child_kind").eq(0_i32), col("c", "namespace_id"))
        .finally(col("e", "child_id"))
        .into();
    result.join(
        JoinType::LeftJoin,
        input.table_as(QueryTable::Item, "i"),
        Cond::all()
            .add(input.scope(key, "i"))
            .add(col("i", "item_id").eq(summary_id))
            .add(col("i", "alive").eq(true)),
    );
    plan::summaries(&mut result, "i");
    for column in [
        "edge_id",
        "parent_id",
        "child_id",
        "types",
        "name",
        "position",
        "properties",
    ] {
        result.expr_as(col("e", column), Alias::new(format!("edge_{column}")));
    }
    result.expr_as(
        physical_keys::name_value(col("e", "relation_id")),
        Alias::new("edge_relation"),
    );
    order(&mut result, "c");
    Ok(result.with_cte(with).to_owned())
}

pub(super) fn entry(
    row: &QueryResult,
    request: &ItemSourceChildrenRequest,
) -> ItemResult<ItemSourceChild> {
    let kind: i32 = row.try_get("", "child_kind")?;
    let namespace_id: String = physical_keys::uuid_result(row, "", "namespace_id")?;
    match kind {
        0 => Ok(ItemSourceChild::Namespace {
            item: queries::summary(row)?,
        }),
        1 | 2 => {
            let component =
                String::from_utf8(row.try_get("", "component")?).map_err(|_| ItemError::Schema)?;
            validate::component(&component).map_err(|_| ItemError::Schema)?;
            if kind == 1 {
                let mut components = request
                    .position
                    .as_ref()
                    .ok_or(ItemError::Schema)?
                    .components
                    .clone();
                components.push(component);
                Ok(ItemSourceChild::Directory {
                    position: ItemSourcePathPosition {
                        namespace_id,
                        components,
                    },
                })
            } else {
                Ok(ItemSourceChild::File {
                    identity: ItemSourceFileIdentity {
                        namespace_id,
                        source_id: physical_keys::uuid_result(row, "", "source_id")?,
                        path_id: physical_keys::uuid_result(row, "", "path_id")?,
                        edge_id: physical_keys::uuid_result(row, "", "edge_id")?,
                    },
                    component,
                    item: queries::summary(row)?,
                    edge: queries::edge_value(row)?,
                })
            }
        }
        _ => Err(ItemError::Schema),
    }
}
