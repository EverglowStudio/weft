//! Compile the bounded typed tree into SeaQuery conditions; no runtime evaluator.
use super::*;
use std::collections::BTreeSet;

fn group(all: bool, values: impl IntoIterator<Item = Cond>) -> Cond {
    // Spell out empty groups. This remains correct when embedded in NOT and
    // avoids relying on a builder's omission of an empty WHERE condition.
    let values: Vec<_> = values.into_iter().collect();
    if values.is_empty() {
        return Cond::all().add(Expr::val(all));
    }
    values.into_iter().fold(
        if all { Cond::all() } else { Cond::any() },
        |condition, value| condition.add(value),
    )
}

fn conjuncts<'a>(
    value: &'a ItemPredicate,
    local: &mut Vec<&'a ItemPredicate>,
    residual: &mut Vec<&'a ItemPredicate>,
) {
    match value {
        ItemPredicate::And { predicates } => {
            for predicate in predicates {
                conjuncts(predicate, local, residual);
            }
        }
        ItemPredicate::Filter { .. }
        | ItemPredicate::Ids { .. }
        | ItemPredicate::PropertyState { .. } => local.push(value),
        // Do not lift conditions out of Or, Not, Exists targets or edge scopes.
        _ => residual.push(value),
    }
}

/// Necessary owner conditions may narrow an ordered prefix. Graph evidence and
/// conditions below Or/Not/Exists stay in the complete predicate after the cap.
pub(super) fn required_local(
    input: &QuerySource,
    value: &ItemPredicate,
    key: &ItemSpaceKey,
    owner: &str,
) -> ItemResult<Cond> {
    let (mut local, mut residual) = (Vec::new(), Vec::new());
    conjuncts(value, &mut local, &mut residual);
    Ok(group(
        true,
        local
            .into_iter()
            .map(|value| item(input, value, key, owner, None, 0, None))
            .collect::<ItemResult<Vec<_>>>()?,
    ))
}

pub(super) fn edge(
    input: &QuerySource,
    value: &ItemEdgePredicate,
    owner: &str,
) -> ItemResult<Cond> {
    Ok(match value {
        ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => group(
            matches!(value, ItemEdgePredicate::And { .. }),
            predicates
                .iter()
                .map(|p| edge(input, p, owner))
                .collect::<ItemResult<Vec<_>>>()?,
        ),
        ItemEdgePredicate::Not { predicate } => edge(input, predicate, owner)?.not(),
        ItemEdgePredicate::Filter { filter } => filters::condition(input, filter, "edge", owner)?,
        ItemEdgePredicate::PropertyState { property, state } => {
            Cond::all().add(filters::presence(input, property, *state, "edge", owner))
        }
    })
}

pub(super) fn item(
    input: &QuerySource,
    value: &ItemPredicate,
    key: &ItemSpaceKey,
    owner: &str,
    selected_edge: Option<&str>,
    depth: usize,
    candidate: Option<&ItemFilter>,
) -> ItemResult<Cond> {
    Ok(match value {
        ItemPredicate::And { .. } => {
            let (mut local, mut residual) = (Vec::new(), Vec::new());
            conjuncts(value, &mut local, &mut residual);
            let guard = !local.is_empty() && !residual.is_empty();
            let compile = |values: Vec<&ItemPredicate>| {
                values
                    .into_iter()
                    .map(|p| item(input, p, key, owner, selected_edge, depth, candidate))
                    .collect::<ItemResult<Vec<_>>>()
            };
            let local = compile(local)?;
            let residual = compile(residual)?;
            if guard {
                // An ordinary AND lets the planner visit graph evidence before
                // selective owner predicates. CASE makes the residual lazy and
                // prevents SQLite from hoisting those owner EXISTS into later
                // joins. Compile each conjunct once; every leaf is two-valued.
                // Keep the residual in a condition, not a boolean-valued AND:
                // SQLite can still short-circuit its remaining graph clauses.
                let matched: Expr = Expr::case(group(true, residual), Expr::Constant(true.into()))
                    .finally(Expr::Constant(false.into()))
                    .into();
                let guarded: Expr = Expr::case(group(true, local), matched)
                    .finally(Expr::Constant(false.into()))
                    .into();
                Cond::all().add(guarded)
            } else {
                group(true, local.into_iter().chain(residual))
            }
        }
        ItemPredicate::Or { predicates } => group(
            false,
            predicates
                .iter()
                .map(|p| item(input, p, key, owner, selected_edge, depth, candidate))
                .collect::<ItemResult<Vec<_>>>()?,
        ),
        ItemPredicate::Not { predicate } => item(
            input,
            predicate,
            key,
            owner,
            selected_edge,
            depth,
            candidate,
        )?
        .not(),
        ItemPredicate::Filter { filter } => {
            if candidate == Some(filter) {
                Cond::all().add(Expr::val(true))
            } else {
                filters::condition(input, filter, "item", owner)?
            }
        }
        ItemPredicate::Ids { ids } => Cond::all().add(if ids.is_empty() {
            Expr::val(false)
        } else {
            col(owner, "item_id").is_in(ids.clone())
        }),
        ItemPredicate::PropertyState { property, state } => {
            Cond::all().add(filters::presence(input, property, *state, "item", owner))
        }
        ItemPredicate::Scope { scope } => {
            Cond::all().add(relations::membership(input, key, scope, owner, depth)?)
        }
        ItemPredicate::ScopeEdge { predicate } => edge(
            input,
            predicate,
            selected_edge.ok_or(ItemError::InvalidPage)?,
        )?,
        ItemPredicate::Relation { filter } => {
            if filter.targets.is_empty() {
                Cond::all().add(Expr::val(filter.mode != ItemRelationMatch::Any))
            } else {
                let (mut query, alias, _, target) =
                    relations::evidence(input, owner, depth, &filter.relation, filter.direction);
                query
                    .and_where(target.clone().is_in(filter.targets.clone()))
                    .cond_where(edge(input, &filter.edge_predicate, &alias)?);
                if filter.mode == ItemRelationMatch::All {
                    query.expr(target.count_distinct());
                } else {
                    query.expr(Expr::val(1));
                }
                Cond::all().add(match filter.mode {
                    ItemRelationMatch::Any => Expr::exists(query),
                    ItemRelationMatch::None => Expr::exists(query).not(),
                    ItemRelationMatch::All => Expr::from(query).eq(filter.targets.len() as i64),
                })
            }
        }
        ItemPredicate::Exists {
            relation,
            direction,
            edge_predicate,
            target_predicate,
        } => {
            let (mut query, alias, node, _) =
                relations::evidence(input, owner, depth, relation, *direction);
            query
                .expr(Expr::val(1))
                .cond_where(edge(input, edge_predicate, &alias)?)
                .cond_where(item(
                    input,
                    target_predicate,
                    key,
                    &node,
                    None,
                    depth + 1,
                    None,
                )?);
            Cond::all().add(Expr::exists(query))
        }
    })
}

pub(in crate::items) fn indexes<'a>(
    predicate: &'a ItemPredicate,
    requested: &mut BTreeSet<&'a str>,
) {
    fn filter<'a>(value: &'a ItemFilter, requested: &mut BTreeSet<&'a str>) {
        requested.extend(
            value
                .properties
                .iter()
                .filter_map(|p| p.path.first().map(String::as_str)),
        );
    }
    fn edge<'a>(value: &'a ItemEdgePredicate, requested: &mut BTreeSet<&'a str>) {
        match value {
            ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => {
                for p in predicates {
                    edge(p, requested);
                }
            }
            ItemEdgePredicate::Not { predicate } => edge(predicate, requested),
            ItemEdgePredicate::Filter { filter: value } => filter(value, requested),
            ItemEdgePredicate::PropertyState { .. } => {}
        }
    }
    match predicate {
        ItemPredicate::And { predicates } | ItemPredicate::Or { predicates } => {
            for p in predicates {
                indexes(p, requested);
            }
        }
        ItemPredicate::Not { predicate } => indexes(predicate, requested),
        ItemPredicate::Filter { filter: value } => filter(value, requested),
        ItemPredicate::ScopeEdge { predicate } => edge(predicate, requested),
        ItemPredicate::Relation { filter } => edge(&filter.edge_predicate, requested),
        ItemPredicate::Exists {
            edge_predicate,
            target_predicate,
            ..
        } => {
            edge(edge_predicate, requested);
            indexes(target_predicate, requested);
        }
        ItemPredicate::Ids { .. }
        | ItemPredicate::Scope { .. }
        | ItemPredicate::PropertyState { .. } => {}
    }
}

#[cfg(test)]
mod guard_tests {
    use super::*;

    #[test]
    fn required_owner_filters_guard_residual_once_without_extra_bindings() {
        let key = ItemSpaceKey {
            app_id: "app".into(),
            workspace_id: "space".into(),
        };
        let input = QuerySource::current();
        let local: ItemPredicate = ItemFilter {
            types: vec!["local-type".into()],
            properties: vec![ItemPropertyFilter {
                path: vec!["local-value".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(20),
            }],
        }
        .into();
        let residual: ItemPredicate = ItemRelationFilter {
            relation: "residual-relation".into(),
            direction: ItemRelationDirection::Outgoing,
            targets: vec!["target".into()],
            mode: ItemRelationMatch::None,
            edge_predicate: ItemEdgePredicate::default(),
        }
        .into();
        let tree = ItemPredicate::And {
            predicates: vec![
                residual.clone(),
                ItemPredicate::And {
                    predicates: vec![local.clone()],
                },
            ],
        };
        let guarded = item(&input, &tree, &key, "i", None, 0, None).unwrap();
        let ordinary = group(
            true,
            [
                item(&input, &local, &key, "i", None, 0, None).unwrap(),
                item(&input, &residual, &key, "i", None, 0, None).unwrap(),
            ],
        );
        let select = |condition| {
            Query::select()
                .expr(Expr::val(1))
                .from(input.table_as(QueryTable::Item, "i"))
                .cond_where(condition)
                .to_owned()
        };
        let guarded = select(guarded);
        let ordinary = select(ordinary);
        for (sql, plain, bindings, plain_bindings) in [
            (
                guarded.to_string(SqliteQueryBuilder),
                ordinary.to_string(SqliteQueryBuilder),
                guarded.build(SqliteQueryBuilder).1,
                ordinary.build(SqliteQueryBuilder).1,
            ),
            (
                guarded.to_string(PostgresQueryBuilder),
                ordinary.to_string(PostgresQueryBuilder),
                guarded.build(PostgresQueryBuilder).1,
                ordinary.build(PostgresQueryBuilder).1,
            ),
        ] {
            let when = sql.find("CASE WHEN").unwrap();
            let then = sql.find(" THEN ").unwrap();
            assert!(
                when < sql.find("local-type").unwrap() && sql.find("local-value").unwrap() < then,
                "{sql}"
            );
            assert!(then < sql.find("residual-relation").unwrap(), "{sql}");
            let residual_when = then + sql[then..].find("CASE WHEN").unwrap();
            let residual_then = residual_when + sql[residual_when..].find(" THEN ").unwrap();
            assert!(
                residual_when < sql.find("residual-relation").unwrap()
                    && sql.find("residual-relation").unwrap() < residual_then,
                "residual must remain a lazy condition: {sql}"
            );
            for marker in [
                "local-type",
                "local-value",
                "residual-relation",
                "weft_item_edge",
            ] {
                assert_eq!(
                    sql.matches(marker).count(),
                    plain.matches(marker).count(),
                    "{marker}: {sql}"
                );
            }
            assert_eq!(bindings.0.len(), plain_bindings.0.len());
        }
    }
}
