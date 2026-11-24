//! Candidate Source identities are reduced completely before keyset paging.
use super::*;
use sea_orm::sea_query::UnionType;

pub(super) const KEYS: [&str; 6] = [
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
        .from_as("source_path_candidates", "w")
        .columns(["namespace_id", "witness_source"].map(|column| ("w", column)));
    let (component, separator) = bytes::component(col("w", "tail"), backend)?;
    let kind: Expr = Expr::case(separator.gt(0_i32), 1_i32).finally(2_i32).into();
    query
        .expr_as(kind, "child_kind")
        .expr_as(component, "component");
    Ok(query)
}

fn directory_candidates(backend: DbBackend) -> ItemResult<SelectStatement> {
    // Namespace + complete component is the entire directory identity. The
    // minimum is a candidate only; it must still prove this Source's full graph.
    Ok(rows("source_child_candidates", "c")
        .columns(["namespace_id", "component"].map(|column| ("c", column)))
        .expr_as(
            bytes::minimum_uuid(col("c", "witness_source"), backend)?,
            "first_source",
        )
        .and_where(col("c", "child_kind").eq(1_i32))
        .group_by_columns(["namespace_id", "component"].map(|column| ("c", column)))
        .to_owned())
}

fn directories(backend: DbBackend) -> SelectStatement {
    let first = Query::select()
        .column(("source_live", "item_id"))
        .from("source_live")
        .and_where(col("source_live", "item_id").eq(col("d", "first_source")))
        .to_owned();
    let mut remaining = Query::select();
    remaining
        .from_as("source_child_candidates", "c")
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
        remaining.cross_join("source_live").and_where(known);
    } else {
        remaining.join(JoinType::InnerJoin, "source_live", known);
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
        .from_as("source_directory_candidates", "d")
        .column(("d", "component"))
        .expr_as(Expr::val(1_i32), "child_kind")
        .column(("d", "namespace_id"));
    empty_file_keys(&mut result);
    result.expr_as(anchor, "anchor_source");
    result
}

fn empty_file_keys(query: &mut SelectStatement) {
    for column in ["source_id", "path_id", "edge_id"] {
        query.expr_as(Expr::val(Vec::<u8>::new()), Alias::new(column));
    }
}

fn directory_children() -> SelectStatement {
    rows("source_directory_matches", "c")
        .columns(KEYS.map(|column| ("c", column)))
        .column(("c", "anchor_source"))
        .and_where(col("c", "anchor_source").is_not_null())
        .to_owned()
}

fn exact(request: &ItemSourceChildrenRequest) -> ItemResult<Cond> {
    let Some(identity) = &request.identity else {
        return Ok(Cond::all());
    };
    let id = |column, value: &str| -> ItemResult<Expr> {
        Ok(col("c", column).eq(physical_keys::uuid_bytes(value)?))
    };
    let (kind, mut matched) = match identity {
        Identity::Namespace { namespace_id } => {
            (0, Cond::all().add(id("namespace_id", namespace_id)?))
        }
        Identity::Directory { position } => {
            let parent = request.position.as_ref().ok_or(ItemError::InvalidPage)?;
            let Some((name, ancestors)) = position.components.split_last() else {
                return Err(ItemError::InvalidPage);
            };
            if position.namespace_id != parent.namespace_id || ancestors != parent.components {
                return Ok(Cond::all().add(Expr::val(false)));
            }
            (
                1,
                Cond::all()
                    .add(id("namespace_id", &position.namespace_id)?)
                    .add(col("c", "component").eq(name.as_bytes().to_vec())),
            )
        }
        Identity::DirectoryHash { .. } | Identity::DirectoryPrefix { .. } => (1, Cond::all()),
        Identity::File { identity } => {
            let mut exact = Cond::all();
            for (column, value) in identity.ids() {
                exact = exact.add(id(column, value)?);
            }
            (2, exact)
        }
        Identity::Files { .. } => (2, Cond::all()),
    };
    matched = matched.add(col("c", "child_kind").eq(kind));
    Ok(matched)
}

fn order(query: &mut SelectStatement, alias: &str) {
    for key in KEYS {
        query.order_by_expr(col(alias, key), Order::Asc);
    }
}

/// Hydrate only the already-qualified page. These UUID constraints belong
/// inside both native current/history arms: an outer LEFT JOIN cannot prevent
/// SQLite from materializing an unconstrained retained view first.
fn hydration(input: &QuerySource, key: &ItemSpaceKey, with: &mut WithClause) {
    let edge_ids = field("source_child_page", "edge_id")
        .and_where(Expr::col("child_kind").eq(2_i32))
        .to_owned();
    let mut edges = Query::select();
    edges
        .columns(
            [
                "space_id",
                "edge_id",
                "parent_id",
                "child_id",
                "child_key",
                "relation_id",
                "types",
                "name",
                "position",
                "properties",
                "alive",
            ]
            .map(|column| ("hydration_edge", column)),
        )
        .cond_where(Graph::new(input, key, true).live("hydration_edge"))
        .and_where(col("hydration_edge", "edge_id").in_subquery(edge_ids));
    with.materialize(
        "source_page_edges",
        input.indexed_select(QueryTable::Edge, "hydration_edge", edges),
    );

    let mut item_keys = Query::select();
    item_keys
        .expr_as(
            physical_keys::item_key(input.space(key), col("source_child_page", "namespace_id")),
            "local_id",
        )
        .from("source_child_page")
        .and_where(Expr::col("child_kind").eq(0_i32))
        .union(UnionType::Distinct, field("source_page_edges", "child_key"));
    let mut items = Query::select();
    plan::summaries(&mut items, "hydration_item");
    items
        .column(("hydration_item", "space_id"))
        .column(("hydration_item", "local_id"))
        .from_subquery(item_keys, "page_keys");
    Graph::new(input, key, true).item(
        &mut items,
        "hydration_item",
        "local_id",
        col("page_keys", "local_id"),
    );
    with.materialize("source_page_items", items);
}

pub(super) fn select(
    input: &QuerySource,
    key: &ItemSpaceKey,
    plan: &plan::Plan,
    request: &ItemSourceChildrenRequest,
    cursor: &cursor::Cursor,
    namespace_relation: Option<i64>,
    backend: DbBackend,
    components: &[Vec<u8>],
) -> ItemResult<SelectStatement> {
    let witnesses = witnesses::Witnesses {
        input,
        key,
        request,
    };
    // No global eligible/selection_units relation may precede the indexed
    // Source candidate. The plan still supplies normalization and admission.
    let mut with = WithClause::new();
    if let Some(position) = &request.position {
        with.define(
            "source_path_candidates",
            witnesses.sources(
                physical_keys::item_key(
                    input.space(key),
                    physical_keys::uuid_bytes(&position.namespace_id)?,
                ),
                components,
            )?,
        )
        .materialize("source_child_candidates", candidates(backend)?)
        // Each consumer supplies one candidate UUID. Never materialize this
        // reusable qualification as a scan of every Item in the space.
        .inline("source_qualified", witnesses.qualified_sources(plan)?);
        let mut children = if matches!(
            request.identity,
            Some(Identity::File { .. } | Identity::Files { .. })
        ) {
            witnesses.files()?
        } else {
            with.inline("source_live", witnesses.live_sources()?)
                .define(
                    "source_directory_candidates",
                    directory_candidates(backend)?,
                )
                .materialize("source_directory_matches", directories(backend));
            directory_children()
        };
        if request.identity.is_none() {
            children.union(UnionType::All, witnesses.files()?);
        }
        with.define("source_children", children);
    } else {
        with.define(
            "source_namespace_ids",
            witnesses.namespace_ids(namespace_relation)?,
        )
        .materialize("source_child_candidates", witnesses.namespaces(plan)?)
        .define(
            "source_children",
            rows("source_child_candidates", "c")
                .columns(["namespace_id", "child_kind", "component"].map(|name| ("c", name)))
                .expr_as(col("c", "witness_source"), "anchor_source")
                .expr_as(Expr::val(Vec::<u8>::new()), "source_id")
                .expr_as(Expr::val(Vec::<u8>::new()), "path_id")
                .expr_as(Expr::val(Vec::<u8>::new()), "edge_id")
                .and_where(col("c", "witness_source").is_not_null())
                .to_owned(),
        );
    }
    let mut page = Query::select();
    page.from_as("source_children", "c")
        .columns(KEYS.map(|column| ("c", column)))
        .column(("c", "anchor_source"))
        .cond_where(exact(request)?)
        .limit(u64::from(request.limit) + 1);
    if cursor.done {
        page.and_where(Expr::val(false));
    } else if let Some(position) = &cursor.position {
        page.cond_where(position.resume("c")?);
    }
    order(&mut page, "c");
    with.materialize("source_child_page", page);
    hydration(input, key, &mut with);
    let mut result = Query::select();
    result
        .from_as("source_child_page", "c")
        .columns(KEYS.map(|column| ("c", column)))
        .column(("c", "anchor_source"))
        .join_as(
            JoinType::LeftJoin,
            "source_page_edges",
            "page_edge",
            Cond::all()
                .add(col("c", "child_kind").eq(2_i32))
                .add(input.scope(key, "page_edge"))
                .add(col("page_edge", "edge_id").eq(col("c", "edge_id")))
                .add(col("page_edge", "alive").eq(true)),
        );
    let summary_key: Expr = Expr::case(
        col("c", "child_kind").eq(0_i32),
        physical_keys::item_key(input.space(key), col("c", "namespace_id")),
    )
    .finally(col("page_edge", "child_key"))
    .into();
    result.join_as(
        JoinType::LeftJoin,
        "source_page_items",
        "page_item",
        Cond::all()
            .add(input.scope(key, "page_item"))
            .add(col("page_item", "local_id").eq(summary_key))
            .add(col("page_item", "alive").eq(true)),
    );
    plan::summaries(&mut result, "page_item");
    query_dsl::edge_summary(&mut result, "page_edge");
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
