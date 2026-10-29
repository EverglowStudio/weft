//! Reachability and same-edge relation evidence remain inside the final SQL query.
use super::*;
use sea_orm::sea_query::{CommonTableExpression, UnionType, WithClause};

pub(super) fn endpoints(direction: ItemRelationDirection) -> (&'static str, &'static str) {
    match direction {
        ItemRelationDirection::Outgoing => ("parent_id", "child_id"),
        ItemRelationDirection::Incoming => ("child_id", "parent_id"),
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
) -> SelectStatement {
    let (_, target) = endpoints(clause.direction);
    Query::select()
        .from(input.table_as(QueryTable::Edge, "rc"))
        .and_where(col("rc", "app_id").eq(&key.app_id))
        .and_where(col("rc", "workspace_id").eq(&key.workspace_id))
        .and_where(col("rc", target).is_in(clause.targets.clone()))
        .and_where(col("rc", "relation").eq(&clause.relation))
        .and_where(col("rc", "alive").eq(true))
        .to_owned()
}

/// Count at most 4097 adjacency rows, not distinct owners or fully filtered
/// evidence. Parallel edges and inactive endpoints only overestimate the set.
/// This bounds probe work before target/property probes; a small upper bound is
/// sufficient, while a wide bound conservatively keeps the forward scope.
fn bounded_candidate_count(
    input: &QuerySource,
    key: &ItemSpaceKey,
    clause: &ItemRelationFilter,
) -> SelectStatement {
    let mut limited = candidate_edges(input, key, clause);
    limited.expr(Expr::val(1)).limit(4097);
    Query::select()
        .expr_as(Expr::val(1).count(), Alias::new("matches"))
        .from_subquery(limited, Alias::new("bounded_relation"))
        .to_owned()
}

pub(super) async fn small_candidate(
    input: &QuerySource,
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    clause: &ItemRelationFilter,
) -> ItemResult<bool> {
    let count = bounded_candidate_count(input, key, clause);
    require_bindings(tx.get_database_backend(), &count)?;
    let row = db!(tx.query_one(&count))?.ok_or(ItemError::Schema)?;
    Ok(row.try_get::<i64>("", "matches")? <= 4096)
}

#[cfg(test)]
mod probe_tests {
    use super::*;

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
                targets: vec!["target".into()],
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
            let count = bounded_candidate_count(&QuerySource::current(), &key, &clause);
            for sql in [
                count.to_string(SqliteQueryBuilder),
                count.to_string(PostgresQueryBuilder),
            ] {
                assert!(sql.starts_with("SELECT COUNT(1)"), "{sql}");
                assert!(sql.contains("LIMIT 4097)"), "{sql}");
                assert!(sql.contains("\"rc\".\"app_id\" = 'app'"), "{sql}");
                assert!(sql.contains("\"rc\".\"workspace_id\" = 'space'"), "{sql}");
                assert!(
                    sql.contains(&format!(
                        "\"rc\".\"{}\" IN ('target')",
                        endpoints(direction).1
                    )),
                    "{sql}"
                );
                assert!(sql.contains("\"rc\".\"relation\" = 'tagged'"), "{sql}");
                assert!(sql.contains("\"rc\".\"alive\" = "), "{sql}");
                for forbidden in [
                    "DISTINCT",
                    "GROUP BY",
                    "ORDER BY",
                    "JOIN",
                    "EXISTS",
                    "weft_item_property",
                ] {
                    assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
                }
            }
        }
    }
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
    let mut candidates = candidate_edges(input, key, clause);
    candidates
        .expr(col("rc", source))
        .cross_join(input.table_as(QueryTable::Item, "rct"))
        .cond_where(
            Cond::all()
                .add(col("rct", "app_id").eq(col("rc", "app_id")))
                .add(col("rct", "workspace_id").eq(col("rc", "workspace_id")))
                .add(col("rct", "item_id").eq(col("rc", target)))
                .add(col("rct", "alive").eq(true)),
        )
        .cond_where(predicates::edge(input, &clause.edge_predicate, "rc")?);
    select.and_where(col("i", "item_id").in_subquery(candidates));
    Ok(())
}

pub(super) fn reachable(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
) -> Option<SelectStatement> {
    reachable_query(input, key, scope, false)
}

/// Only a top-level plan with bounded candidates reverses the traversal. Scope
/// predicates and date eligible SELECTs keep their ordinary forward membership.
pub(super) fn apply_reachable(
    input: &QuerySource,
    select: &mut SelectStatement,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
    reverse_candidate: bool,
) {
    let Some(members) = reachable_query(input, key, scope, reverse_candidate) else {
        return;
    };
    if reverse_candidate {
        select.and_where(Expr::exists(members));
        if let ItemQueryScope::Reachable {
            root,
            include_self: false,
            ..
        } = scope
        {
            select.and_where(col("i", "item_id").ne(root));
        }
    } else {
        select.and_where(col("i", "item_id").in_subquery(members));
    }
}

fn reachable_query(
    input: &QuerySource,
    key: &ItemSpaceKey,
    scope: &ItemQueryScope,
    reverse_candidate: bool,
) -> Option<SelectStatement> {
    let ItemQueryScope::Reachable {
        root,
        relation,
        direction,
        depth,
        include_self,
    } = scope
    else {
        return None;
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
    seed.expr(col("rn", "item_id"))
        .from(input.table_as(QueryTable::Item, "rn"))
        .and_where(col("rn", "app_id").eq(&key.app_id))
        .and_where(col("rn", "workspace_id").eq(&key.workspace_id))
        .and_where(col("rn", "item_id").eq(if reverse_candidate {
            col("i", "item_id")
        } else {
            Expr::val(root.clone())
        }))
        .and_where(col("rn", "alive").eq(true));
    let mut step = Query::select();
    // SQLite preserves CROSS JOIN order. Expand the current recursive node
    // through its adjacency index before checking the target, instead of
    // rescanning every edge of this relation for each recursive node.
    step.expr(col("rn", "item_id"))
        .from_as(Alias::new("reachable"), Alias::new("r"))
        .cross_join(input.table_as(QueryTable::Edge, "re"))
        .cond_where(
            Cond::all()
                .add(col("re", "app_id").eq(&key.app_id))
                .add(col("re", "workspace_id").eq(&key.workspace_id))
                .add(col("re", source).eq(col("r", "id")))
                .add(col("re", "relation").eq(relation))
                .add(col("re", "alive").eq(true)),
        )
        .cross_join(input.table_as(QueryTable::Item, "rn"))
        .cond_where(
            Cond::all()
                .add(col("rn", "app_id").eq(col("re", "app_id")))
                .add(col("rn", "workspace_id").eq(col("re", "workspace_id")))
                .add(col("rn", "item_id").eq(col("re", target)))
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
            .and_where(Expr::col(Alias::new("id")).eq(root));
    } else {
        members.column(Alias::new("id"));
        if !include_self {
            members.and_where(Expr::col(Alias::new("id")).ne(root));
        }
    }
    Some(members)
}

/// A candidate's adjacency is probed before the active target. Numbered aliases
/// distinguish nested steps, while sibling subqueries can safely reuse names.
pub(super) fn evidence(
    input: &QuerySource,
    owner: &str,
    depth: usize,
    relation: &str,
    direction: ItemRelationDirection,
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
    // Keep a hot constant target from driving a repeated full target fanout.
    let target_id = col(&edge, target).cast_as(Alias::new("text"));
    let mut evidence = Query::select();
    evidence
        .from(input.table_as(QueryTable::Edge, &edge))
        .and_where(col(&edge, "app_id").eq(col(owner, "app_id")))
        .and_where(col(&edge, "workspace_id").eq(col(owner, "workspace_id")))
        .and_where(col(&edge, source).eq(col(owner, "item_id")))
        .and_where(col(&edge, "relation").eq(relation))
        .and_where(col(&edge, "alive").eq(true))
        .cross_join(input.table_as(QueryTable::Item, &node))
        .cond_where(
            Cond::all()
                .add(col(&node, "app_id").eq(col(&edge, "app_id")))
                .add(col(&node, "workspace_id").eq(col(&edge, "workspace_id")))
                .add(col(&node, "item_id").eq(target_id.clone()))
                .add(col(&node, "alive").eq(true)),
        );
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
        ItemQueryScope::Reachable { .. } => col(owner, "item_id")
            .in_subquery(reachable(input, key, scope).ok_or(ItemError::Schema)?),
        ItemQueryScope::Roots { relation } => {
            let (mut query, _, _, _) = evidence(
                input,
                owner,
                depth,
                relation,
                ItemRelationDirection::Incoming,
            );
            query.expr(Expr::val(1));
            Expr::exists(query).not()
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
            let (mut query, _, _, target) = evidence(input, owner, depth, relation, direction);
            query.expr(Expr::val(1)).and_where(target.eq(parent));
            Expr::exists(query)
        }
    })
}
