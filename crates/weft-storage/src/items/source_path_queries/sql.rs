//! Selected unit -> Source -> namespace and the same Source -> Path -> File.
use super::*;

const KEYS: [&str; 6] = [
    "component",
    "child_kind",
    "namespace_id",
    "source_id",
    "path_id",
    "edge_id",
];

fn witnesses(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let mut query = Query::select();
    query
        .from_as(Alias::new("selection_units"), Alias::new("sp_units"))
        .expr_as(col("sp_units", "unit_id"), Alias::new("unit_id"));
    plan::join_item(
        input,
        &mut query,
        key,
        "path_unit",
        col("sp_units", "unit_id"),
    );
    let (source, _) = plan::follow(
        input,
        &mut query,
        key,
        "path_unit",
        &request.source_steps,
        "source_path",
    )?;
    if let Some(ItemSourceChildIdentity::DirectoryHash {
        value_hash,
        component_path,
    }) = &request.identity
    {
        // The existing EAV lookup index supplies hash candidates. Keep the
        // complete member bytes for verification against the actual path,
        // rather than trusting an extra or stale array member as a directory.
        query
            .join(
                JoinType::InnerJoin,
                input.table_as(QueryTable::Property, "component_value"),
                Cond::all()
                    .add(col("component_value", "app_id").eq(&key.app_id))
                    .add(col("component_value", "workspace_id").eq(&key.workspace_id))
                    .add(
                        col("component_value", "path_key")
                            .eq(graph_index::path_key(component_path)?),
                    )
                    .add(
                        col("component_value", "path").eq(serde_json::to_string(component_path)
                            .map_err(|_| ItemError::InvalidPage)?),
                    )
                    .add(col("component_value", "value_kind").eq("string"))
                    .add(
                        col("component_value", "value_hash")
                            .eq(validate::component_hash(value_hash)?),
                    )
                    .add(col("component_value", "owner_kind").eq("item"))
                    .add(col("component_value", "owner_id").eq(col(&source, "item_id"))),
            )
            .expr_as(
                col("component_value", "value_data"),
                Alias::new("lookup_component"),
            );
    }
    selection::constrain(
        input,
        key,
        &mut query,
        &plan.scope.groups,
        &request.source_steps,
    )?;
    if let Some(date) = &plan.date {
        query.and_where(Expr::exists(date.correlated(
            col("sp_units", "unit_id"),
            &date_queries::GroupCorrelation {
                selector: ItemGroupSelector::Target {
                    steps: request.source_steps.clone(),
                },
                value: date_queries::GroupValue::Target {
                    id: col(&source, "item_id"),
                },
            },
        )?));
    }
    // Namespace metadata is a keyed lookup on the actual Source edge. Keep
    // that lookup correlated so a space-wide namespace scan cannot drive
    // the Source/Path/File witness relation.
    query.join(
        JoinType::InnerJoin,
        input.table_as(QueryTable::Edge, "namespace_e0"),
        Cond::all()
            .add(col("namespace_e0", "app_id").eq(&key.app_id))
            .add(col("namespace_e0", "workspace_id").eq(&key.workspace_id))
            .add(col("namespace_e0", "parent_id").eq(col(&source, "item_id")))
            .add(col("namespace_e0", "relation").eq(&request.namespace_relation))
            .add(col("namespace_e0", "alive").eq(true)),
    );
    let namespace_id = col("namespace_e0", "child_id");
    let namespace = Query::select()
        .column((Alias::new("namespace_t0"), Alias::new("title")))
        .from(input.table_as(QueryTable::Item, "namespace_t0"))
        .and_where(col("namespace_t0", "app_id").eq(&key.app_id))
        .and_where(col("namespace_t0", "workspace_id").eq(&key.workspace_id))
        .and_where(col("namespace_t0", "item_id").eq(namespace_id.clone()))
        .and_where(col("namespace_t0", "alive").eq(true))
        .to_owned();
    query.and_where(Expr::exists(
        namespace
            .clone()
            .clear_selects()
            .expr(Expr::val(1_i32))
            .to_owned(),
    ));
    let (path, _) = plan::follow(
        input,
        &mut query,
        key,
        &source,
        &[validate::step(&request.path_relation)],
        "path",
    )?;
    let (file, edge) = plan::follow(
        input,
        &mut query,
        key,
        &path,
        &[validate::step(&request.file_relation)],
        "file",
    )?;
    query.and_where(col(&file, "kind").eq("file"));
    query.join(
        JoinType::InnerJoin,
        input.table_as(QueryTable::Property, "path_value"),
        Cond::all()
            .add(col("path_value", "app_id").eq(&key.app_id))
            .add(col("path_value", "workspace_id").eq(&key.workspace_id))
            .add(col("path_value", "owner_kind").eq("item"))
            .add(col("path_value", "owner_id").eq(col(&source, "item_id")))
            .add(col("path_value", "path_key").eq(graph_index::path_key(&request.path)?))
            .add(
                col("path_value", "path")
                    .eq(serde_json::to_string(&request.path).map_err(|_| ItemError::InvalidPage)?),
            )
            .add(col("path_value", "value_kind").eq("string")),
    );
    // A Source with conflicting scalar values cannot own one exact path. Keep
    // it out of the witness rather than arbitrarily selecting a path value.
    let other = Query::select()
        .expr(Expr::val(1_i32))
        .from(input.table_as(QueryTable::Property, "other_path"))
        .and_where(col("other_path", "app_id").eq(col("path_value", "app_id")))
        .and_where(col("other_path", "workspace_id").eq(col("path_value", "workspace_id")))
        .and_where(col("other_path", "owner_kind").eq("item"))
        .and_where(col("other_path", "owner_id").eq(col(&source, "item_id")))
        .and_where(col("other_path", "path_key").eq(col("path_value", "path_key")))
        .and_where(col("other_path", "path").eq(col("path_value", "path")))
        .and_where(col("other_path", "entry_id").ne(col("path_value", "entry_id")))
        .to_owned();
    query.and_where(Expr::exists(other).not());
    query.cond_where(bytes::valid(col("path_value", "value_data"), backend)?);
    let prefix = match &request.position {
        Some(position) => {
            query.and_where(namespace_id.clone().eq(&position.namespace_id));
            if position.components.is_empty() {
                String::new()
            } else {
                format!("{}/", position.components.join("/"))
            }
        }
        None => String::new(),
    };
    bytes::prefix(&mut query, &prefix)?;
    let start = i32::try_from(prefix.len() + 1).map_err(|_| ItemError::Capacity)?;
    query
        .expr_as(namespace_id, Alias::new("namespace_id"))
        .expr_as(
            bytes::text(Expr::SubQuery(None, Box::new(namespace.into())), backend)?,
            Alias::new("namespace_title"),
        )
        .expr_as(col(&source, "item_id"), Alias::new("witness_source"))
        .expr_as(col(&path, "item_id"), Alias::new("witness_path"))
        .expr_as(col(&edge, "edge_id"), Alias::new("witness_edge"))
        .expr_as(
            bytes::slice(col("path_value", "value_data"), Expr::val(start), None),
            Alias::new("tail"),
        );
    Ok(query)
}

fn candidates(
    request: &ItemSourceChildrenRequest,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let mut query = Query::select();
    query
        .from_as(Alias::new("source_path_witnesses"), Alias::new("w"))
        .columns(
            [
                "namespace_id",
                "witness_source",
                "witness_path",
                "witness_edge",
            ]
            .map(|c| (Alias::new("w"), Alias::new(c))),
        );
    if request.position.is_none() {
        query
            .expr_as(Expr::val(0_i32), Alias::new("child_kind"))
            .expr_as(col("w", "namespace_title"), Alias::new("component"));
    } else {
        let separator = bytes::find(col("w", "tail"), b"/", backend)?;
        let component: Expr = Expr::case(
            separator.clone().gt(0_i32),
            bytes::slice(
                col("w", "tail"),
                Expr::val(1_i32),
                Some(separator.clone().sub(1_i32)),
            ),
        )
        .finally(col("w", "tail"))
        .into();
        if matches!(
            request.identity,
            Some(ItemSourceChildIdentity::DirectoryHash { .. })
        ) {
            // Match the full raw next component at this exact parent, before
            // directory deduplication and the 129-row overflow probe.
            query
                .and_where(separator.clone().gt(0_i32))
                .and_where(component.clone().eq(col("w", "lookup_component")));
        }
        let kind: Expr = Expr::case(separator.gt(0_i32), 1_i32).finally(2_i32).into();
        query
            .expr_as(kind, Alias::new("child_kind"))
            .expr_as(component, Alias::new("component"));
    }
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
            .finally("")
            .into();
        query.expr_as(value, Alias::new(identity));
    }
    query
}

fn children() -> SelectStatement {
    Query::select()
        .from_as(Alias::new("source_child_identities"), Alias::new("c"))
        .columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
        .expr_as(
            Func::min(col("c", "anchor_source")),
            Alias::new("anchor_source"),
        )
        .group_by_columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
        .to_owned()
}

fn exact(request: &ItemSourceChildrenRequest) -> ItemResult<Cond> {
    let mut result = Cond::all();
    match &request.identity {
        None => {}
        Some(ItemSourceChildIdentity::Namespace { namespace_id }) => {
            result = result
                .add(col("c", "child_kind").eq(0_i32))
                .add(col("c", "namespace_id").eq(namespace_id));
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
                .add(col("c", "namespace_id").eq(&position.namespace_id))
                .add(
                    col("c", "component").eq(position
                        .components
                        .last()
                        .ok_or(ItemError::InvalidPage)?
                        .as_bytes()
                        .to_vec()),
                );
        }
        Some(ItemSourceChildIdentity::DirectoryHash { .. }) => {
            result = result.add(col("c", "child_kind").eq(1_i32));
        }
        Some(ItemSourceChildIdentity::File { identity }) => {
            result = result
                .add(col("c", "child_kind").eq(2_i32))
                .add(col("c", "namespace_id").eq(&identity.namespace_id))
                .add(col("c", "source_id").eq(&identity.source_id))
                .add(col("c", "path_id").eq(&identity.path_id))
                .add(col("c", "edge_id").eq(&identity.edge_id));
        }
    }
    Ok(result)
}

fn order(query: &mut SelectStatement, alias: &str, backend: DbBackend) -> ItemResult<()> {
    for key in KEYS {
        let value = if matches!(key, "component" | "child_kind") {
            col(alias, key)
        } else {
            bytes::text(col(alias, key), backend)?
        };
        query.order_by_expr(value, Order::Asc);
    }
    Ok(())
}

pub(super) fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    cursor: &cursor::Cursor,
    backend: DbBackend,
) -> ItemResult<SelectStatement> {
    let mut with = plan.with.clone();
    with.cte(plan::cte(
        "source_path_witnesses",
        witnesses(input, key, plan, request, backend)?,
    ))
    .cte(plan::cte(
        "source_child_candidates",
        candidates(request, backend)?,
    ))
    .cte(plan::cte("source_child_identities", identities()))
    .cte(plan::cte("source_children", children()));
    let mut page = Query::select();
    page.from_as(Alias::new("source_children"), Alias::new("c"))
        .columns(KEYS.map(|c| (Alias::new("c"), Alias::new(c))))
        .column((Alias::new("c"), Alias::new("anchor_source")))
        .cond_where(exact(request)?)
        .limit(u64::from(request.limit) + 1);
    if cursor.done {
        page.and_where(Expr::val(false));
    } else if let Some(position) = &cursor.position {
        page.cond_where(position.resume("c", backend)?);
    }
    order(&mut page, "c", backend)?;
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
                .add(col("e", "app_id").eq(&key.app_id))
                .add(col("e", "workspace_id").eq(&key.workspace_id))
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
            .add(col("i", "app_id").eq(&key.app_id))
            .add(col("i", "workspace_id").eq(&key.workspace_id))
            .add(col("i", "item_id").eq(summary_id))
            .add(col("i", "alive").eq(true)),
    );
    plan::summaries(&mut result, "i");
    for column in [
        "edge_id",
        "parent_id",
        "child_id",
        "relation",
        "types",
        "name",
        "position",
        "properties",
    ] {
        result.expr_as(col("e", column), Alias::new(format!("edge_{column}")));
    }
    order(&mut result, "c", backend)?;
    Ok(result.with_cte(with).to_owned())
}

pub(super) fn entry(
    row: &QueryResult,
    request: &ItemSourceChildrenRequest,
) -> ItemResult<ItemSourceChild> {
    let kind: i32 = row.try_get("", "child_kind")?;
    let namespace_id: String = row.try_get("", "namespace_id")?;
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
                        source_id: row.try_get("", "source_id")?,
                        path_id: row.try_get("", "path_id")?,
                        edge_id: row.try_get("", "edge_id")?,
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
