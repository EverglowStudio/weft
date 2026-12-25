//! Reachability and same-edge relation evidence remain inside the final SQL query.
use super::*;
use sea_orm::sea_query::{CommonTableExpression, Func, UnionType, WithClause};
use std::collections::{HashSet, VecDeque};

pub(super) fn endpoints(direction: ItemRelationDirection) -> (&'static str, &'static str) {
    match direction {
        ItemRelationDirection::Outgoing => ("parent_key", "child_key"),
        ItemRelationDirection::Incoming => ("child_key", "parent_key"),
    }
}

/// Only positive conjuncts can supply a candidate. Keep this exact clause for
/// both the bounded probe and the driver; never cross Or, Not or Exists.
pub(super) fn candidate(predicate: &ItemPredicate) -> Option<&ItemRelationFilter> {
    match predicate {
        ItemPredicate::Relation { filter }
            if !filter.targets.is_empty()
                && matches!(filter.mode, ItemRelationMatch::Any | ItemRelationMatch::All) =>
        {
            Some(filter)
        }
        ItemPredicate::And { predicates } => predicates.iter().find_map(candidate),
        _ => None,
    }
}

fn candidate_edges(
    input: &QuerySource,
    key: &ItemSpaceKey,
    clause: &ItemRelationFilter,
) -> ItemResult<SelectStatement> {
    let (_, target) = endpoints(clause.direction);
    let target_keys = Query::select()
        .column(Alias::new("local_id"))
        .from_as(Alias::new("weft_item"), Alias::new("candidate_endpoint"))
        .and_where(col("candidate_endpoint", "space_id").eq(input.dictionary_space(key)))
        .and_where(
            col("candidate_endpoint", "item_id").is_in(
                clause
                    .targets
                    .iter()
                    .map(|id| physical_keys::uuid_bytes(id))
                    .collect::<ItemResult<Vec<_>>>()?,
            ),
        )
        .to_owned();
    Ok(Query::select()
        .from(input.table_as(QueryTable::Edge, "rc"))
        .cond_where(input.scope(key, "rc"))
        .and_where(col("rc", target).in_subquery(target_keys))
        .and_where(
            col("rc", "relation_id").eq(input.name_expr_in(input.space(key), &clause.relation)),
        )
        .and_where(col("rc", "alive").eq(true))
        .to_owned())
}

/// Count at most 4097 adjacency rows, not distinct owners or fully filtered
/// evidence. Parallel edges and inactive endpoints only overestimate the set.
/// This bounds probe work before target/property probes; a small upper bound is
/// sufficient, while a wide bound conservatively keeps the forward scope.
fn bounded_candidate_count(
    input: &QuerySource,
    key: &ItemSpaceKey,
    clause: &ItemRelationFilter,
) -> ItemResult<SelectStatement> {
    let mut limited = candidate_edges(input, key, clause)?;
    limited.expr(Expr::val(1)).limit(4097);
    Ok(Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("matches"))
        .from_subquery(limited, Alias::new("bounded_relation"))
        .to_owned())
}

pub(super) async fn small_candidate(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    clause: &ItemRelationFilter,
) -> ItemResult<bool> {
    let count = bounded_candidate_count(input, key, clause)?;
    require_bindings(tx.get_database_backend(), &count)?;
    let row = db!(tx.query_one(&count))?.ok_or(ItemError::Schema)?;
    Ok(row.try_get::<i64>("", "matches")? <= 4096)
}

/// Reverse the selected required relation's targets into an Item candidate set.
/// IN deduplicates parallel evidence; All still needs the full residual predicate
/// because this set is only a safe superset. Keep all same-edge and live checks.
pub(super) fn apply_candidate(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    clause: &ItemRelationFilter,
) -> ItemResult<()> {
    let (source, target) = endpoints(clause.direction);
    let mut candidates = candidate_edges(input, key, clause)?;
    candidates
        .expr(col("rc", source))
        .cross_join(input.table_as(QueryTable::Item, "rct"))
        .cond_where(
            Cond::all()
                .add(physical_keys::same_space("rct", "rc"))
                .add(col("rct", "local_id").eq(col("rc", target)))
                .add(col("rct", "alive").eq(true)),
        )
        .cond_where(predicates::edge(input, &clause.edge_predicate, key, "rc")?);
    select.and_where(col("i", "local_id").in_subquery(candidates));
    Ok(())
}

pub(super) fn reachable(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
) -> ItemResult<Option<SelectStatement>> {
    reachable_query(input, key, scope, false)
}

const DESCENDANT_PROOF_EDGES: usize = 4096;
const DESCENDANT_PROOF_BATCH: usize = 128;

/// Limit raw live adjacency before endpoint checks or deduplication. This bounds
/// returned rows rather than backend scans.
fn descendant_adjacency(
    input: &QuerySource,
    key: &ItemSpaceKey,
    relation: &str,
    frontier: &[i64],
    limit: u64,
) -> SelectStatement {
    Query::select()
        .expr(col("sd", "child_key"))
        .from(input.table_as(QueryTable::Edge, "sd"))
        .cond_where(input.scope(key, "sd"))
        .and_where(col("sd", "parent_key").is_in(frontier.iter().cloned()))
        .and_where(col("sd", "relation_id").eq(input.name_expr_in(input.space(key), relation)))
        .and_where(col("sd", "alive").eq(true))
        .limit(limit)
        .to_owned()
}

fn live_descendant_items(input: &QuerySource, key: &ItemSpaceKey, ids: &[i64]) -> SelectStatement {
    Query::select()
        .expr(col("sn", "local_id"))
        .from(input.table_as(QueryTable::Item, "sn"))
        .cond_where(input.scope(key, "sn"))
        .and_where(col("sn", "local_id").is_in(ids.iter().cloned()))
        .and_where(col("sn", "alive").eq(true))
        .limit(ids.len() as u64)
        .to_owned()
}

/// Prove the complete scope in this snapshot using at most 4097 raw live edges.
/// Parallel edges and dead targets count toward the conservative upper bound;
/// only exhaustion admits the unchanged complete reachable SQL.
pub(super) async fn small_descendants(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
) -> ItemResult<bool> {
    let ItemQueryScope::Reachable {
        root,
        relation,
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: false,
    } = scope
    else {
        return Ok(false);
    };
    let live_root = Query::select()
        .expr(col("sn", "local_id"))
        .from(input.table_as(QueryTable::Item, "sn"))
        .cond_where(input.scope(key, "sn"))
        .and_where(col("sn", "item_id").eq(physical_keys::uuid_bytes(root)?))
        .and_where(col("sn", "alive").eq(true))
        .to_owned();
    require_bindings(tx.get_database_backend(), &live_root)?;
    let Some(row) = db!(tx.query_one(&live_root))? else {
        return Ok(true);
    };
    let root_key: i64 = row.try_get("", "local_id")?;
    let mut frontier = VecDeque::from([root_key]);
    let mut visited = HashSet::from([root_key]);
    let mut remaining = DESCENDANT_PROOF_EDGES;
    while !frontier.is_empty() {
        let batch: Vec<_> = frontier
            .drain(..std::cmp::min(frontier.len(), DESCENDANT_PROOF_BATCH))
            .collect();
        let adjacency = descendant_adjacency(input, key, relation, &batch, (remaining + 1) as u64);
        require_bindings(tx.get_database_backend(), &adjacency)?;
        let rows = db!(tx.query_all(&adjacency))?;
        if rows.len() > remaining {
            return Ok(false);
        }
        remaining -= rows.len();

        // Charge every edge before deduplicating or probing the endpoint. A UUID
        // needs only one live check in this snapshot, including dead endpoints.
        let mut targets = Vec::new();
        for row in rows {
            let target = row.try_get::<i64>("", "child_key")?;
            if visited.insert(target) {
                targets.push(target);
            }
        }
        for batch in targets.chunks(DESCENDANT_PROOF_BATCH) {
            let live = live_descendant_items(input, key, batch);
            require_bindings(tx.get_database_backend(), &live)?;
            for row in db!(tx.query_all(&live))? {
                frontier.push_back(row.try_get::<i64>("", "local_id")?);
            }
        }
    }
    Ok(true)
}

/// Drive Item point lookups from a proven complete scope in the same snapshot.
/// Keep the traversal and the final point lookup in the same local-key domain.
pub(super) fn apply_small_descendants(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
) -> ItemResult<()> {
    let members = reachable(input, key, scope)?.ok_or(ItemError::Schema)?;
    let mut cte = CommonTableExpression::new();
    cte.table_name(Alias::new("small_descendants"))
        .column(Alias::new("id"))
        .materialized(true)
        .query(members);
    // No cap here: admission proved the whole set, and the read transaction
    // prevents membership changing between proof and execution. CROSS keeps
    // SQLite from choosing the space-wide Title index as the outer stream.
    select
        .from_clear()
        .from(Alias::new("small_descendants"))
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .and_where(col("i", "local_id").eq(col("small_descendants", "id")))
        .with_cte(WithClause::new().cte(cte).to_owned());
    Ok(())
}

/// Only a top-level plan with bounded candidates reverses the traversal. Scope
/// predicates and date eligible SELECTs keep their ordinary forward membership.
pub(super) fn apply_reachable(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
    reverse_candidate: bool,
) -> ItemResult<()> {
    let Some(members) = reachable_query(input, key, scope, reverse_candidate)? else {
        return Ok(());
    };
    if reverse_candidate {
        select.and_where(Expr::exists(members));
        if let ItemQueryScope::Reachable {
            root,
            include_self: false,
            ..
        } = scope
        {
            select.and_where(col("i", "item_id").ne(physical_keys::uuid_bytes(root)?));
        }
    } else {
        select.and_where(col("i", "local_id").in_subquery(members));
    }
    Ok(())
}

fn reachable_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
    reverse_candidate: bool,
) -> ItemResult<Option<SelectStatement>> {
    let ItemQueryScope::Reachable {
        root,
        relation,
        direction,
        depth,
        include_self,
    } = scope
    else {
        return Ok(None);
    };
    let direction = if reverse_candidate {
        match direction {
            ItemRelationDirection::Outgoing => ItemRelationDirection::Incoming,
            ItemRelationDirection::Incoming => ItemRelationDirection::Outgoing,
        }
    } else {
        *direction
    };
    let (source, target) = endpoints(direction);
    let mut seed = Query::select();
    let root_id = if reverse_candidate {
        col("i", "item_id")
    } else {
        Expr::val(physical_keys::uuid_bytes(root)?)
    };
    let root_id = if input.covering_points && !reverse_candidate {
        // Bind the root ID once for both bounds of the covering UUID seek.
        seed.from_subquery(Query::select().expr_as(root_id, "id").to_owned(), "root_id");
        seed.cross_join(input.table_as(QueryTable::Item, "rn"));
        col("root_id", "id")
    } else {
        seed.from(input.table_as(QueryTable::Item, "rn"));
        root_id
    };
    seed.expr(col("rn", "local_id"))
        .cond_where(input.scope(key, "rn"))
        .and_where(input.item_point(col("rn", "item_id"), root_id))
        .and_where(col("rn", "alive").eq(true));
    let mut step = Query::select();
    // SQLite preserves CROSS JOIN order. Expand the current recursive node
    // through its adjacency index before checking the target, instead of
    // rescanning every edge of this relation for each recursive node.
    step.expr(col("rn", "local_id"))
        .from_as(Alias::new("reachable"), Alias::new("r"))
        .cross_join(input.table_as(QueryTable::Edge, "re"))
        .cond_where(
            Cond::all()
                .add(input.scope(key, "re"))
                .add(col("re", source).eq(col("r", "id")))
                .add(col("re", "relation_id").eq(input.name_expr_in(input.space(key), relation)))
                .add(col("re", "alive").eq(true)),
        )
        .cross_join(input.table_as(QueryTable::Item, "rn"))
        .cond_where(
            Cond::all()
                .add(physical_keys::same_space("rn", "re"))
                .add(input.item_point(col("rn", "local_id"), col("re", target)))
                .add(col("rn", "alive").eq(true)),
        );
    let mut cte = CommonTableExpression::new();
    cte.table_name(Alias::new("reachable"))
        .column(Alias::new("id"));
    if let ItemQueryDepth::UpTo { hops } = depth {
        seed.expr(Expr::val(0_i32));
        step.expr(col("r", "depth").add(1_i32))
            .and_where(col("r", "depth").lt(*hops as i32));
        cte.column(Alias::new("depth"));
    }
    // All has exactly one UNION key: Item ID. A finite walk can retain depth.
    // Both IN and EXISTS preserve set identity and terminate through cycles.
    seed.union(UnionType::Distinct, step);
    cte.query(seed);
    let mut members = Query::select();
    members
        .from(Alias::new("reachable"))
        .with_cte(WithClause::new().recursive(true).cte(cte).to_owned());
    if reverse_candidate {
        // Root-to-candidate reachability equals candidate-to-root in the
        // reversed relation. EXISTS can stop as soon as it sees the root.
        members
            .expr(Expr::val(1))
            .and_where(Expr::col(Alias::new("id")).eq(physical_keys::item_key(
                input.dictionary_space(key),
                physical_keys::uuid_bytes(root)?,
            )));
    } else {
        members.column(Alias::new("id"));
        if !include_self {
            members.and_where(Expr::col(Alias::new("id")).ne(physical_keys::item_key(
                input.dictionary_space(key),
                physical_keys::uuid_bytes(root)?,
            )));
        }
    }
    Ok(Some(members))
}

/// A candidate's adjacency is probed before the active target. Numbered aliases
/// distinguish nested steps, while sibling subqueries can safely reuse names.
pub(super) fn evidence(
    input: &QuerySource,
    key: &ItemSpaceKey,
    owner: &str,
    depth: usize,
    relation: &str,
    direction: ItemRelationDirection,
    fence_target: bool,
) -> (SelectStatement, String, String, Expr) {
    let edge = if depth == 0 {
        "re".into()
    } else {
        format!("re{depth}")
    };
    let node = if depth == 0 {
        "rt".into()
    } else {
        format!("rt{depth}")
    };
    let (source, target) = endpoints(direction);
    // Keep a constant target from driving its full fanout for every owner.
    // The expression barrier preserves the integer key while the owner adjacency
    // remains the searchable endpoint. On PostgreSQL, arbitrary Exists target
    // predicates omit the COALESCE wrapper so the planner retains column stats
    // on the edge endpoint column.
    let target_key: Expr = if fence_target || input.backend() == DbBackend::Sqlite {
        Func::coalesce([col(&edge, target), col(&edge, target)]).into()
    } else {
        col(&edge, target)
    };
    let mut evidence = Query::select();
    evidence
        .from(input.table_as(QueryTable::Edge, &edge))
        .and_where(physical_keys::same_space(&edge, owner))
        .and_where(col(&edge, source).eq(col(owner, "local_id")))
        .and_where(col(&edge, "relation_id").eq(input.name_expr(key, relation)))
        .and_where(col(&edge, "alive").eq(Expr::Constant(true.into())))
        .cross_join(input.table_as(QueryTable::Item, &node))
        .cond_where(
            Cond::all()
                .add(physical_keys::same_space(&node, &edge))
                .add(input.item_point(col(&node, "local_id"), target_key))
                .add(col(&node, "alive").eq(Expr::Constant(true.into()))),
        );
    let target_id = col(&node, "item_id");
    if input.covering_points {
        prefer_shuffle_cover(input, &mut evidence, &node);
    }
    (evidence, edge, node, target_id)
}

pub(super) fn membership(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
    owner: &str,
    depth: usize,
) -> ItemResult<Expr> {
    Ok(match scope {
        ItemQueryScope::All => Expr::val(true),
        ItemQueryScope::Reachable { .. } => col(owner, "local_id")
            .in_subquery(reachable(input, key, scope)?.ok_or(ItemError::Schema)?),
        ItemQueryScope::Roots { relation } => {
            let (mut query, _, _, _) = evidence(
                input,
                key,
                owner,
                depth,
                relation,
                ItemRelationDirection::Incoming,
                true,
            );
            query.expr(Expr::val(1));
            let exists = if input.fence_sublink() {
                Expr::exists(query).eq(Expr::Constant(true.into()))
            } else {
                Expr::exists(query)
            };
            exists.not()
        }
        ItemQueryScope::Children { parent, relation }
        | ItemQueryScope::Parents {
            child: parent,
            relation,
        } => {
            let direction = if matches!(scope, ItemQueryScope::Children { .. }) {
                ItemRelationDirection::Incoming
            } else {
                ItemRelationDirection::Outgoing
            };
            let (mut query, _, _, target) =
                evidence(input, key, owner, depth, relation, direction, true);
            query
                .expr(Expr::val(1))
                .and_where(target.eq(physical_keys::uuid_bytes(parent)?));
            if input.fence_sublink() {
                Expr::exists(query).eq(Expr::Constant(true.into()))
            } else {
                Expr::exists(query)
            }
        }
    })
}

#[cfg(test)]
mod probe_tests {
    use super::*;

    #[test]
    fn descendant_probe_limits_raw_adjacency_and_batches_bindings() {
        let key = ItemSpaceKey {
            app_id: "app".into(),
            workspace_id: "space".into(),
        };
        let input = QuerySource::current();
        let frontier: Vec<i64> = (1..=DESCENDANT_PROOF_BATCH as i64).collect();
        for limit in [1, (DESCENDANT_PROOF_EDGES + 1) as u64] {
            let adjacency = descendant_adjacency(&input, &key, "contains", &frontier, limit);
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                require_bindings(backend, &adjacency).unwrap();
            }
            for values in [
                adjacency.build(SqliteQueryBuilder).1,
                adjacency.build(PostgresQueryBuilder).1,
            ] {
                for id in &frontier {
                    assert!(values.0.contains(&sea_orm::sea_query::Value::from(*id)));
                }
            }
            for sql in [
                adjacency.to_string(SqliteQueryBuilder),
                adjacency.to_string(PostgresQueryBuilder),
            ] {
                assert!(sql.starts_with("SELECT \"sd\".\"child_key\" FROM"), "{sql}");
                assert!(sql.contains("\"sd\".\"parent_key\" IN ("), "{sql}");
                assert!(sql.contains("\"sd\".\"space_id\" = (SELECT"), "{sql}");
                assert!(sql.contains("\"sd\".\"relation_id\" = (SELECT"), "{sql}");
                assert!(sql.contains("\"sd\".\"alive\" = "), "{sql}");
                assert!(sql.ends_with(&format!("LIMIT {limit}")), "{sql}");
                for forbidden in [
                    "RECURSIVE",
                    "DISTINCT",
                    "GROUP BY",
                    "ORDER BY",
                    "JOIN",
                    "EXISTS",
                    "\"weft_item\"",
                    "weft_item_eav_int",
                ] {
                    assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
                }
            }
        }
        let live = live_descendant_items(&input, &key, &frontier);
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            require_bindings(backend, &live).unwrap();
        }
        for sql in [
            live.to_string(SqliteQueryBuilder),
            live.to_string(PostgresQueryBuilder),
        ] {
            assert!(sql.contains("\"sn\".\"local_id\" IN ("), "{sql}");
            assert!(sql.contains("\"sn\".\"alive\" = "), "{sql}");
            assert!(
                sql.ends_with(&format!("LIMIT {DESCENDANT_PROOF_BATCH}")),
                "{sql}"
            );
        }
    }

    #[test]
    fn cardinality_probe_bounds_adjacency_before_joins_or_deduplication() {
        let key = ItemSpaceKey {
            app_id: "app".into(),
            workspace_id: "space".into(),
        };
        for direction in [
            ItemRelationDirection::Incoming,
            ItemRelationDirection::Outgoing,
        ] {
            let clause = ItemRelationFilter {
                relation: "tagged".into(),
                direction,
                targets: vec!["00000000-0000-4000-8000-000000000001".into()],
                mode: ItemRelationMatch::All,
                edge_predicate: ItemFilter {
                    types: vec!["proof".into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec!["source".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String("primary".into()),
                    }],
                }
                .into(),
            };
            let count = bounded_candidate_count(&QuerySource::current(), &key, &clause).unwrap();
            for values in [
                count.build(SqliteQueryBuilder).1,
                count.build(PostgresQueryBuilder).1,
            ] {
                let expected = physical_keys::uuid_bytes(&clause.targets[0]).unwrap();
                assert!(
                    values
                        .0
                        .contains(&sea_orm::sea_query::Value::from(expected))
                );
            }
            for sql in [
                count.to_string(SqliteQueryBuilder),
                count.to_string(PostgresQueryBuilder),
            ] {
                assert!(sql.starts_with("SELECT COUNT(1)"), "{sql}");
                assert!(sql.contains("LIMIT 4097)"), "{sql}");
                assert!(sql.contains("\"rc\".\"space_id\" = (SELECT"), "{sql}");
                assert!(sql.contains("weft_item_space_key"), "{sql}");
                assert!(sql.contains("\"app_id\" = 'app'"), "{sql}");
                assert!(sql.contains("\"workspace_id\" = 'space'"), "{sql}");
                assert!(
                    sql.contains(&format!("\"rc\".\"{}\" IN (", endpoints(direction).1)),
                    "{sql}"
                );
                assert!(sql.contains("\"rc\".\"relation_id\" = (SELECT"), "{sql}");
                assert!(sql.contains("\"name\" = 'tagged'"), "{sql}");
                assert!(sql.contains("\"rc\".\"alive\" = "), "{sql}");
                for forbidden in [
                    "DISTINCT",
                    "GROUP BY",
                    "ORDER BY",
                    "JOIN",
                    "EXISTS",
                    "weft_item_eav_int",
                ] {
                    assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
                }
            }
        }
    }
}
