//! Indexed component/namespace candidates precede known-unit qualification.
use super::*;

fn source(request: &ItemSourceChildrenRequest) -> String {
    format!("source_path_t{}", request.source_steps.len() - 1)
}

fn namespace_edge(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    namespace: Expr,
) -> Cond {
    input
        .scope(key, "namespace_e0")
        .add(col("namespace_e0", "child_key").eq(namespace))
        .add(
            col("namespace_e0", "relation_id").eq(physical_keys::name_expr(
                input.space(key),
                &request.namespace_relation,
            )),
        )
        .add(col("namespace_e0", "alive").eq(true))
}

/// A hash-only name has no selective Source fact. Its exact File candidates
/// narrow Source IDs through the two reverse adjacencies before namespace and
/// selection qualification. This never replaces the bound File predicate.
fn file_hash_sources(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    file_predicate: &ItemPredicate,
    ordered: bool,
) -> ItemResult<SelectStatement> {
    let mut files = graph_queries::eligible_item_select(
        input,
        key,
        &validate::predicate_query(file_predicate),
    )?;
    files.clear_selects().expr(col("i", "local_id"));
    let mut owners = Query::select();
    owners
        .column((Alias::new("filename_source_edge"), Alias::new("parent_key")))
        .from_subquery(files, Alias::new("filename_files"));
    plan::join(
        &mut owners,
        input.table_as(QueryTable::Edge, "filename_file_edge"),
        input
            .scope(key, "filename_file_edge")
            .add(col("filename_file_edge", "child_key").eq(col("filename_files", "local_id")))
            .add(
                col("filename_file_edge", "relation_id").eq(physical_keys::name_expr(
                    input.space(key),
                    &request.file_relation,
                )),
            )
            .add(col("filename_file_edge", "alive").eq(true)),
        ordered,
    );
    plan::join_item_ordered(
        input,
        &mut owners,
        key,
        "filename_path",
        "local_id",
        col("filename_file_edge", "parent_key"),
        ordered,
    );
    plan::join(
        &mut owners,
        input.table_as(QueryTable::Edge, "filename_source_edge"),
        input
            .scope(key, "filename_source_edge")
            .add(col("filename_source_edge", "child_key").eq(col("filename_path", "local_id")))
            .add(
                col("filename_source_edge", "relation_id").eq(physical_keys::name_expr(
                    input.space(key),
                    &request.path_relation,
                )),
            )
            .add(col("filename_source_edge", "alive").eq(true)),
        ordered,
    );
    Ok(owners)
}

/// A hash miss performs no selected-unit work. Otherwise the parents index
/// starts with one namespace, then each Source is qualified in a correlated
/// EXISTS. Every table still comes from the same current/retained QuerySource.
pub(super) fn sources(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    namespace: Expr,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let ordered = backend == DbBackend::Sqlite;
    let source = source(request);
    let mut query = Query::select();
    if let Some(ItemSourceChildIdentity::DirectoryHash {
        value_hash,
        component_path,
    }) = &request.identity
    {
        query
            .from(input.table_as(QueryTable::Property, "component_value"))
            .cond_where(input.scope(key, "component_value"))
            .and_where(
                col("component_value", "path_id")
                    .eq(physical_keys::path_expr(input.space(key), component_path)?),
            )
            .and_where(col("component_value", "value_kind").eq("string"))
            .and_where(
                col("component_value", "value_hash").eq(validate::component_hash(value_hash)?),
            )
            .and_where(col("component_value", "owner_kind").eq(Expr::Constant(
                physical_keys::OwnerKind::Item.as_i64().into(),
            )));
        plan::join(
            &mut query,
            input.table_as(QueryTable::Item, &source),
            input
                .scope(key, &source)
                .add(col(&source, "local_id").eq(col("component_value", "owner_key")))
                .add(col(&source, "alive").eq(true)),
            ordered,
        );
        plan::join(
            &mut query,
            input.table_as(QueryTable::Edge, "namespace_e0"),
            namespace_edge(input, key, request, namespace)
                .add(col("namespace_e0", "parent_key").eq(col(&source, "local_id"))),
            ordered,
        );
    } else if let Some(ItemSourceChildIdentity::Files {
        source_predicate,
        file_predicate,
    }) = &request.identity
    {
        let mut eligible = graph_queries::eligible_item_select(
            input,
            key,
            &validate::predicate_query(source_predicate),
        )?;
        if graph_queries::predicates::has_file_hash(file_predicate) {
            eligible.and_where(col("i", "local_id").in_subquery(file_hash_sources(
                input,
                key,
                request,
                file_predicate,
                ordered,
            )?));
        }
        query.from_subquery(eligible, Alias::new("source_matches"));
        plan::join_item_ordered(
            input,
            &mut query,
            key,
            &source,
            "item_id",
            col("source_matches", "item_id"),
            ordered,
        );
        // Source candidates seek this namespace's adjacency before the
        // complete selection/Path/File witness is qualified downstream.
        plan::join(
            &mut query,
            input.table_as(QueryTable::Edge, "namespace_e0"),
            namespace_edge(input, key, request, namespace)
                .add(col("namespace_e0", "parent_key").eq(col(&source, "local_id"))),
            ordered,
        );
    } else if let Some(ItemSourceChildIdentity::File { identity }) = &request.identity {
        query
            .from(input.table_as(QueryTable::Item, &source))
            .cond_where(input.scope(key, &source))
            .and_where(col(&source, "alive").eq(true))
            .and_where(col(&source, "item_id").eq(physical_keys::uuid_bytes(&identity.source_id)?));
        plan::join(
            &mut query,
            input.table_as(QueryTable::Edge, "namespace_e0"),
            namespace_edge(input, key, request, namespace)
                .add(col("namespace_e0", "parent_key").eq(col(&source, "local_id"))),
            ordered,
        );
    } else {
        query
            .from(input.table_as(QueryTable::Edge, "namespace_e0"))
            .cond_where(namespace_edge(input, key, request, namespace));
        plan::join_item_ordered(
            input,
            &mut query,
            key,
            &source,
            "local_id",
            col("namespace_e0", "parent_key"),
            ordered,
        );
    }

    // Prefix lookup is a residual on Source-owned members, not a global EAV
    // prefix scan. Do not truncate either the member or the actual component.
    if let Some(ItemSourceChildIdentity::DirectoryPrefix { component_path, .. }) = &request.identity
    {
        plan::join(
            &mut query,
            input.table_as(QueryTable::Property, "component_value"),
            input
                .owner_match("component_value", &OwnerRef::item(&source))
                .add(
                    col("component_value", "path_id")
                        .eq(physical_keys::path_expr(input.space(key), component_path)?),
                )
                .add(col("component_value", "value_kind").eq("string")),
            ordered,
        );
    }
    let namespace_id = col("namespace_e0", "child_id");
    let namespace_item = Query::select()
        .expr(Expr::val(1_i32))
        .from(input.table_as(QueryTable::Item, "namespace_t0"))
        .cond_where(input.scope(key, "namespace_t0"))
        .and_where(col("namespace_t0", "local_id").eq(col("namespace_e0", "child_key")))
        .and_where(col("namespace_t0", "alive").eq(true))
        .to_owned();
    query.and_where(Expr::exists(namespace_item));

    plan::join(
        &mut query,
        input.table_as(QueryTable::Property, "path_value"),
        input
            .owner_match("path_value", &OwnerRef::item(&source))
            .add(
                col("path_value", "path_id")
                    .eq(physical_keys::path_expr(input.space(key), &request.path)?),
            )
            .add(col("path_value", "value_kind").eq("string")),
        ordered,
    );
    // Conflicting scalar entries cannot describe one exact path.
    let other = Query::select()
        .expr(Expr::val(1_i32))
        .from(input.table_as(QueryTable::Property, "other_path"))
        .cond_where(input.owner_match("other_path", &OwnerRef::item(&source)))
        .and_where(col("other_path", "path_id").eq(col("path_value", "path_id")))
        .and_where(col("other_path", "entry_id").ne(col("path_value", "entry_id")))
        .to_owned();
    query
        .and_where(Expr::exists(other).not())
        .cond_where(bytes::valid(col("path_value", "value_data"), backend)?);
    let prefix = request
        .position
        .as_ref()
        .filter(|p| !p.components.is_empty())
        .map(|p| format!("{}/", p.components.join("/")))
        .unwrap_or_default();
    bytes::prefix(&mut query, &prefix)?;
    let start = i32::try_from(prefix.len() + 1).map_err(|_| ItemError::Capacity)?;
    let tail = bytes::slice(col("path_value", "value_data"), Expr::val(start), None);
    if matches!(
        request.identity,
        Some(ItemSourceChildIdentity::Files { .. })
    ) {
        let (_, separator) = bytes::component(tail.clone(), backend)?;
        query.and_where(separator.eq(0_i32));
    }
    if matches!(
        request.identity,
        Some(
            ItemSourceChildIdentity::DirectoryHash { .. }
                | ItemSourceChildIdentity::DirectoryPrefix { .. }
        )
    ) {
        let (component, separator) = bytes::component(tail.clone(), backend)?;
        query
            .and_where(separator.gt(0_i32))
            .and_where(component.clone().eq(col("component_value", "value_data")));
        if let Some(ItemSourceChildIdentity::DirectoryPrefix { value_prefix, .. }) =
            &request.identity
        {
            let length = i32::try_from(value_prefix.len()).map_err(|_| ItemError::Capacity)?;
            query.and_where(
                bytes::slice(component, Expr::val(1_i32), Some(Expr::val(length)))
                    .eq(value_prefix.as_bytes().to_vec()),
            );
        }
    }

    query
        .expr_as(namespace_id, Alias::new("namespace_id"))
        .expr_as(col(&source, "item_id"), Alias::new("witness_source"))
        .expr_as(tail, Alias::new("tail"));
    Ok(query)
}

/// This relation is always inlined behind a known candidate Source UUID.
/// Reusing its definition keeps date/group predicates and their bindings once.
pub(super) fn qualified_sources(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let source = source(request);
    Ok(Query::select()
        .expr_as(col(&source, "item_id"), Alias::new("item_id"))
        .expr_as(col(&source, "local_id"), Alias::new("local_id"))
        .from(input.table_as(QueryTable::Item, &source))
        .cond_where(input.scope(key, &source))
        .and_where(col(&source, "alive").eq(true))
        .and_where(Expr::exists(selection::qualifies(
            input,
            key,
            plan,
            request,
            &source,
            backend == DbBackend::Sqlite,
        )?))
        .to_owned())
}

fn has_file(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    id: Expr,
    ordered: bool,
) -> ItemResult<Expr> {
    let mut file = Query::select();
    file.expr(Expr::val(1_i32))
        .from(input.table_as(QueryTable::Item, "namespace_source"))
        .cond_where(input.scope(key, "namespace_source"))
        .and_where(col("namespace_source", "item_id").eq(id))
        .and_where(col("namespace_source", "alive").eq(true));
    follow_file(input, key, &mut file, request, "namespace_source", ordered)?;
    Ok(Expr::exists(file))
}

pub(super) fn live_sources(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    Ok(Query::select()
        .column((Alias::new("source_qualified"), Alias::new("item_id")))
        .from(Alias::new("source_qualified"))
        .and_where(has_file(
            input,
            key,
            request,
            col("source_qualified", "item_id"),
            backend == DbBackend::Sqlite,
        )?)
        .to_owned())
}

pub(super) fn files(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let ordered = backend == DbBackend::Sqlite;
    let mut query = Query::select();
    query
        .from_as(Alias::new("source_child_candidates"), Alias::new("c"))
        .and_where(col("c", "child_kind").eq(2_i32));
    let known = col("source_qualified", "item_id").eq(col("c", "witness_source"));
    if ordered {
        query
            .cross_join(Alias::new("source_qualified"))
            .and_where(known);
    } else {
        query.join(JoinType::InnerJoin, Alias::new("source_qualified"), known);
    }
    let (path, edge) = follow_file(input, key, &mut query, request, "source_qualified", ordered)?;
    query
        .distinct()
        .columns(
            ["component", "child_kind", "namespace_id"].map(|c| (Alias::new("c"), Alias::new(c))),
        )
        .expr_as(col("c", "witness_source"), Alias::new("source_id"))
        .expr_as(col(&path, "item_id"), Alias::new("path_id"))
        .expr_as(col(&edge, "edge_id"), Alias::new("edge_id"))
        .expr_as(col("c", "witness_source"), Alias::new("anchor_source"));
    Ok(query)
}

fn namespace_sources(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    namespace: Expr,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let mut query = sources(input, key, request, namespace, backend)?;
    let source = source(request);
    query
        .and_where(Expr::exists(selection::qualifies(
            input,
            key,
            plan,
            request,
            &source,
            backend == DbBackend::Sqlite,
        )?))
        .and_where(has_file(
            input,
            key,
            request,
            col(&source, "item_id"),
            backend == DbBackend::Sqlite,
        )?);
    Ok(query)
}

fn follow_file(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &mut SelectStatement,
    request: &ItemSourceChildrenRequest,
    source: &str,
    ordered: bool,
) -> ItemResult<(String, String)> {
    let (path, _) = plan::follow_ordered(
        input,
        query,
        key,
        source,
        &[validate::step(&request.path_relation)],
        "path",
        ordered,
    )?;
    let (file, edge) = plan::follow_ordered(
        input,
        query,
        key,
        &path,
        &[validate::step(&request.file_relation)],
        "file",
        ordered,
    )?;
    query.and_where(col(&file, "kind").eq("file"));
    if let Some(ItemSourceChildIdentity::Files { file_predicate, .. }) = &request.identity {
        query.cond_where(graph_queries::date_item_predicate(
            input,
            file_predicate,
            key,
            &file,
        )?);
    }
    if let Some(ItemSourceChildIdentity::File { identity }) = &request.identity {
        query
            .and_where(col(&path, "item_id").eq(physical_keys::uuid_bytes(&identity.path_id)?))
            .and_where(col(&edge, "edge_id").eq(physical_keys::uuid_bytes(&identity.edge_id)?));
    }
    Ok((path, edge))
}

pub(super) fn namespace_ids(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemSourceChildrenRequest,
    relation: Option<i64>,
) -> ItemResult<SelectStatement> {
    // Deduplicate only the matching relation. Keeping DISTINCT outside this
    // materialized range prevents SQLite from walking the reverse index in child
    // order over every unrelated relation to avoid a temporary DISTINCT B-tree.
    let mut matches = Query::select();
    matches
        .expr_as(
            col("namespace_endpoint", "child_key"),
            Alias::new("namespace_key"),
        )
        .cond_where(input.scope(key, "namespace_endpoint"))
        .and_where(col("namespace_endpoint", "relation_id").eq(Expr::Constant(relation.into())))
        .and_where(col("namespace_endpoint", "alive").eq(true));
    if let Some(ItemSourceChildIdentity::Namespace { namespace_id }) = &request.identity {
        matches.and_where(
            col("namespace_endpoint", "child_key").eq(physical_keys::item_key(
                input.space(key),
                physical_keys::uuid_bytes(namespace_id)?,
            )),
        );
    }
    let matches = input.indexed_select(QueryTable::Edge, "namespace_endpoint", matches);
    let relation = plan::cte("namespace_matches", matches)
        .materialized(true)
        .to_owned();
    Ok(Query::select()
        .distinct()
        .column(Alias::new("namespace_key"))
        .from(Alias::new("namespace_matches"))
        .with_cte(WithClause::new().cte(relation).to_owned())
        .to_owned())
}

pub(super) fn namespaces(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let mut anchor = namespace_sources(
        input,
        key,
        plan,
        request,
        col("namespace_item", "local_id"),
        backend,
    )?;
    // Only Source UUID is reduced. Paths/Files establish existence and cannot
    // multiply namespace rows or feed a global witness ROW_NUMBER partition.
    anchor
        .clear_selects()
        .expr(col(&source(request), "item_id"))
        .order_by_expr(col(&source(request), "item_id"), Order::Asc)
        .limit(1);
    let mut query = Query::select();
    query.from_as(Alias::new("source_namespace_ids"), Alias::new("n"));
    plan::join_item_ordered(
        input,
        &mut query,
        key,
        "namespace_item",
        "local_id",
        col("n", "namespace_key"),
        backend == DbBackend::Sqlite,
    );
    query
        .expr_as(col("namespace_item", "item_id"), Alias::new("namespace_id"))
        .expr_as(Expr::val(0_i32), Alias::new("child_kind"))
        .expr_as(
            bytes::text(col("namespace_item", "title"), backend)?,
            Alias::new("component"),
        )
        .expr_as(Expr::from(anchor), Alias::new("witness_source"))
        .expr_as(Expr::val(Vec::<u8>::new()), Alias::new("witness_path"))
        .expr_as(Expr::val(Vec::<u8>::new()), Alias::new("witness_edge"));
    Ok(query)
}
