//! Compile the bounded typed tree into SeaQuery conditions; no runtime evaluator.
use super::*;
use sea_orm::sea_query::UnionType;
use std::collections::BTreeSet;

fn group_slice(all: bool, values: &[Cond]) -> Cond {
    // SeaQuery folds a flat Condition linearly into left-associated Binary
    // Exprs, whose unoptimized prepare_expr recursion overflows a 2 MiB stack
    // on 128+ conjuncts. Keep small groups flat and balance large ones to
    // O(log N) depth.
    if values.len() <= 8 {
        return values.iter().cloned().fold(
            if all { Cond::all() } else { Cond::any() },
            |condition, value| condition.add(value),
        );
    }
    let mid = values.len() / 2;
    let base = if all { Cond::all() } else { Cond::any() };
    base.add(group_slice(all, &values[..mid]))
        .add(group_slice(all, &values[mid..]))
}

fn group(all: bool, values: impl IntoIterator<Item = Cond>) -> Cond {
    // Spell out empty groups. This remains correct when embedded in NOT and
    // avoids relying on a builder's omission of an empty WHERE condition.
    let values: Vec<_> = values.into_iter().collect();
    if values.is_empty() {
        return Cond::all().add(Expr::val(all));
    }
    group_slice(all, &values)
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
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. }
        | ItemPredicate::PathLeaf { .. }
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
    key: &ItemSpaceKey,
    owner: &str,
) -> ItemResult<Cond> {
    Ok(match value {
        ItemEdgePredicate::And { predicates } | ItemEdgePredicate::Or { predicates } => group(
            matches!(value, ItemEdgePredicate::And { .. }),
            predicates
                .iter()
                .map(|p| edge(input, p, key, owner))
                .collect::<ItemResult<Vec<_>>>()?,
        ),
        ItemEdgePredicate::Not { predicate } => edge(input, predicate, key, owner)?.not(),
        ItemEdgePredicate::Filter { filter } => {
            filters::condition(input, filter, key, &OwnerRef::edge(owner))?
        }
        ItemEdgePredicate::PropertyState { property, state } => Cond::all().add(filters::presence(
            input,
            property,
            *state,
            &OwnerRef::edge(owner),
        )),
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
            if guard && input.backend() == DbBackend::Sqlite {
                // On SQLite, an ordinary AND lets the planner visit graph
                // evidence before selective owner predicates. CASE makes the
                // residual lazy and prevents SQLite from hoisting those owner
                // EXISTS into later joins. Compile each conjunct once; every
                // leaf is two-valued. Keep the residual in a condition, not a
                // boolean-valued AND: SQLite can still short-circuit its
                // remaining graph clauses.
                // On PostgreSQL, CASE WHEN is an optimization barrier that
                // prevents pulling up EXISTS/NOT EXISTS into Semi/Anti Joins,
                // so emit standard AND instead.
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
        ItemPredicate::Or { predicates } => {
            if let Some(witness) = filters::string_disjunction(
                input,
                key,
                &OwnerRef::item(owner),
                predicates,
                candidate,
            )? {
                Cond::all().add(witness)
            } else {
                group(
                    false,
                    predicates
                        .iter()
                        .map(|p| item(input, p, key, owner, selected_edge, depth, candidate))
                        .collect::<ItemResult<Vec<_>>>()?,
                )
            }
        }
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
                Cond::all().add(Expr::Constant(true.into()))
            } else {
                filters::condition(input, filter, key, &OwnerRef::item(owner))?
            }
        }
        ItemPredicate::Ids { ids: values } => ids(owner, values)?,
        ItemPredicate::Title { value, prefix } => title(owner, value, *prefix),
        ItemPredicate::FileHash { value, prefix } => file_hash(owner, value, *prefix),
        ItemPredicate::PathLeaf {
            path,
            value,
            prefix,
        } => {
            let exists = Query::select()
                .expr(Expr::Constant(1.into()))
                .from(input.table_as(QueryTable::String, "path_leaf"))
                .cond_where(input.scalar_owner_match("path_leaf", &OwnerRef::item(owner)))
                .cond_where(super::super::path_leaf::condition(
                    input,
                    "path_leaf",
                    path,
                    value,
                    *prefix,
                    input.dictionary_space(key),
                )?)
                .to_owned();
            if input.fence_value_witness() {
                Cond::all().add(Expr::exists(exists).eq(Expr::Constant(true.into())))
            } else {
                Cond::all().add(Expr::exists(exists))
            }
        }
        ItemPredicate::PropertyState { property, state } => Cond::all().add(filters::presence(
            input,
            property,
            *state,
            &OwnerRef::item(owner),
        )),
        ItemPredicate::Scope { scope } => {
            Cond::all().add(relations::membership(input, key, scope, owner, depth)?)
        }
        ItemPredicate::ScopeEdge { predicate } => edge(
            input,
            predicate,
            key,
            selected_edge.ok_or(ItemError::InvalidPage)?,
        )?,
        ItemPredicate::Relation { filter } => {
            if filter.targets.is_empty() {
                Cond::all().add(Expr::val(filter.mode != ItemRelationMatch::Any))
            } else {
                let (mut query, alias, _, target) = relations::evidence(
                    input,
                    key,
                    owner,
                    depth,
                    &filter.relation,
                    filter.direction,
                    true,
                );
                let targets = filter
                    .targets
                    .iter()
                    .map(|id| physical_keys::uuid_bytes(id))
                    .collect::<ItemResult<Vec<_>>>()?;
                if filter.mode == ItemRelationMatch::All {
                    // Each normalized target needs one complete live witness.
                    // Bind targets once and compile the edge predicate once;
                    // parallel qualifying edges do not need to be counted.
                    let requested_alias = format!("requested_targets{depth}");
                    let mut requested = Query::select();
                    for (index, target) in targets.into_iter().enumerate() {
                        let row = Query::select()
                            .expr_as(Expr::val(target), Alias::new("target_id"))
                            .to_owned();
                        if index == 0 {
                            requested = row;
                        } else {
                            requested.union(UnionType::All, row);
                        }
                    }
                    let (_, target_column) = relations::endpoints(filter.direction);
                    query
                        .expr(Expr::Constant(1.into()))
                        // Fix both raw endpoints for the adjacency index while
                        // retaining evidence's coalesce fence and live Item join.
                        .and_where(col(&alias, target_column).eq(physical_keys::item_key(
                            col(&alias, "space_id"),
                            col(&requested_alias, "target_id"),
                        )))
                        .cond_where(edge(input, &filter.edge_predicate, key, &alias)?);
                    let inner = if input.fence_sublink() {
                        Expr::exists(query).eq(Expr::Constant(true.into()))
                    } else {
                        Expr::exists(query)
                    };
                    let missing = Query::select()
                        .expr(Expr::Constant(1.into()))
                        .from_subquery(requested, Alias::new(&requested_alias))
                        .and_where(inner.not())
                        .to_owned();
                    let outer = if input.fence_sublink() {
                        Expr::exists(missing).eq(Expr::Constant(true.into()))
                    } else {
                        Expr::exists(missing)
                    };
                    Cond::all().add(outer.not())
                } else {
                    query
                        .and_where(target.is_in(targets))
                        .cond_where(edge(input, &filter.edge_predicate, key, &alias)?)
                        .expr(Expr::val(1));
                    let exists = if input.fence_sublink() {
                        Expr::exists(query).eq(Expr::Constant(true.into()))
                    } else {
                        Expr::exists(query)
                    };
                    Cond::all().add(if filter.mode == ItemRelationMatch::Any {
                        exists
                    } else {
                        exists.not()
                    })
                }
            }
        }
        ItemPredicate::Exists {
            relation,
            direction,
            edge_predicate,
            target_predicate,
        } => {
            let (mut query, alias, node, _) =
                relations::evidence(input, key, owner, depth, relation, *direction, false);
            query
                .expr(Expr::val(1))
                .cond_where(edge(input, edge_predicate, key, &alias)?)
                .cond_where(item(
                    input,
                    target_predicate,
                    key,
                    &node,
                    None,
                    depth + 1,
                    None,
                )?);
            let exists = if input.fence_sublink() {
                Expr::exists(query).eq(Expr::Constant(true.into()))
            } else {
                Expr::exists(query)
            };
            Cond::all().add(exists)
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
        ItemPredicate::PathLeaf { path, .. } => {
            requested.extend(path.first().map(String::as_str));
        }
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
        | ItemPredicate::Title { .. }
        | ItemPredicate::FileHash { .. }
        | ItemPredicate::Scope { .. }
        | ItemPredicate::PropertyState { .. } => {}
    }
}

fn ids(owner: &str, values: &[String]) -> ItemResult<Cond> {
    Ok(Cond::all().add(if values.is_empty() {
        Expr::val(false)
    } else {
        col(owner, "item_id").is_in(
            values
                .iter()
                .map(|id| physical_keys::uuid_bytes(id))
                .collect::<ItemResult<Vec<_>>>()?,
        )
    }))
}

/// Only positive mandatory owner IDs can select the public-key Item driver.
/// IDs below Or/Not/Exists stay in their original predicate or witness scope.
pub(in crate::items) fn has_ids(value: &ItemPredicate) -> bool {
    match value {
        ItemPredicate::Ids { .. } => true,
        ItemPredicate::And { predicates } => predicates.iter().any(has_ids),
        _ => false,
    }
}

pub(super) fn required_ids(value: &ItemPredicate, owner: &str) -> ItemResult<Cond> {
    match value {
        ItemPredicate::Ids { ids: values } => ids(owner, values),
        ItemPredicate::And { predicates } => {
            predicates.iter().try_fold(Cond::all(), |condition, p| {
                Ok(condition.add(required_ids(p, owner)?))
            })
        }
        _ => Ok(Cond::all()),
    }
}

fn title(owner: &str, value: &str, prefix: bool) -> Cond {
    let bytes = value.as_bytes().to_vec();
    if !prefix {
        return Cond::all().add(col(owner, "title_sort").eq(bytes));
    }
    let mut upper = bytes.clone();
    // Admitted nonempty UTF-8 ends in a byte below 0xff. The upper bound
    // intentionally remains binary and need not itself be valid UTF-8.
    *upper.last_mut().expect("admitted title prefix") += 1;
    Cond::all()
        .add(col(owner, "title_sort").gte(bytes))
        .add(col(owner, "title_sort").lt(upper))
}

pub(super) fn file_hash(owner: &str, value: &str, prefix: bool) -> Cond {
    // The null guard makes this leaf two-valued even under NOT, without
    // wrapping the indexed native column in COALESCE or a SQL function.
    let condition = Cond::all().add(col(owner, "file_hash").is_not_null());
    if !prefix || value.len() == 64 {
        return condition.add(col(owner, "file_hash").eq(value));
    }
    let mut upper = value.as_bytes().to_vec();
    *upper.last_mut().expect("admitted file hash prefix") += 1;
    let upper = String::from_utf8(upper).expect("ASCII file hash bound");
    condition
        .add(col(owner, "file_hash").gte(value))
        .add(col(owner, "file_hash").lt(upper))
}

/// Keep positive hash constraints visible even when an ID/adjacency driver
/// owns the SELECT. A target's hash and a negated hash never constrain its owner.
pub(in crate::items) fn has_file_hash(value: &ItemPredicate) -> bool {
    match value {
        ItemPredicate::FileHash { .. } => true,
        ItemPredicate::And { predicates } => predicates.iter().any(has_file_hash),
        ItemPredicate::Or { predicates } => {
            !predicates.is_empty() && predicates.iter().all(has_file_hash)
        }
        _ => false,
    }
}

pub(super) fn required_file_hashes(value: &ItemPredicate, owner: &str) -> Cond {
    match value {
        ItemPredicate::FileHash { value, prefix } => file_hash(owner, value, *prefix),
        ItemPredicate::And { predicates } => predicates.iter().fold(Cond::all(), |condition, p| {
            condition.add(required_file_hashes(p, owner))
        }),
        ItemPredicate::Or { predicates }
            if !predicates.is_empty()
                && predicates
                    .iter()
                    .all(|p| matches!(p, ItemPredicate::FileHash { .. })) =>
        {
            predicates.iter().fold(Cond::any(), |condition, p| {
                condition.add(required_file_hashes(p, owner))
            })
        }
        _ => Cond::all(),
    }
}

/// Only mandatory local title predicates can select the indexed Item driver.
/// Keep conditions under Or/Not/Exists in their original witness scope.
pub(super) fn has_title(value: &ItemPredicate) -> bool {
    match value {
        ItemPredicate::Title { .. } => true,
        ItemPredicate::And { predicates } => predicates.iter().any(has_title),
        ItemPredicate::Or { predicates } => {
            !predicates.is_empty()
                && predicates
                    .iter()
                    .all(|p| matches!(p, ItemPredicate::Title { .. }))
        }
        _ => false,
    }
}

pub(super) fn required_titles(value: &ItemPredicate, owner: &str) -> Cond {
    match value {
        ItemPredicate::Title { value, prefix } => title(owner, value, *prefix),
        ItemPredicate::And { predicates } => predicates.iter().fold(Cond::all(), |condition, p| {
            condition.add(required_titles(p, owner))
        }),
        ItemPredicate::Or { predicates } if has_title(value) => {
            predicates.iter().fold(Cond::any(), |condition, p| {
                condition.add(required_titles(p, owner))
            })
        }
        _ => Cond::all(),
    }
}

#[cfg(test)]
mod relation_all_tests {
    use super::*;
    use sea_orm::sea_query::Value;

    fn key() -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "relation-all".into(),
            workspace_id: "builder".into(),
        }
    }

    fn normalized(filter: ItemRelationFilter) -> ItemQuery {
        ItemQuery {
            scope: ItemQueryScope::All,
            predicate: filter.into(),
            order: vec![],
        }
        .normalized()
        .unwrap()
    }

    fn select(query: &ItemQuery) -> SelectStatement {
        let input = QuerySource::current();
        Query::select()
            .expr(Expr::Constant(1.into()))
            .from(input.table_as(QueryTable::Item, "i"))
            .cond_where(item(&input, &query.predicate, &key(), "i", None, 0, None).unwrap())
            .to_owned()
    }

    #[test]
    fn all_witness_builder_preserves_bindings_and_endpoint_fences() {
        for direction in [
            ItemRelationDirection::Outgoing,
            ItemRelationDirection::Incoming,
        ] {
            let targets: Vec<_> = (1..=2)
                .map(|index| format!("00000000-0000-4000-8000-{index:012x}"))
                .collect();
            let filter = ItemRelationFilter {
                relation: "tagged".into(),
                direction,
                targets: vec![targets[1].clone(), targets[0].clone(), targets[1].clone()],
                mode: ItemRelationMatch::All,
                edge_predicate: ItemFilter {
                    types: vec!["assertion".into()],
                    properties: ["left", "right"]
                        .into_iter()
                        .map(|name| ItemPropertyFilter {
                            path: vec![name.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::Bool(true),
                        })
                        .collect(),
                }
                .into(),
            };
            let all = normalized(filter.clone());
            let ItemPredicate::Relation { filter: canonical } = &all.predicate else {
                unreachable!()
            };
            assert_eq!(canonical.targets, targets);
            let all = select(&all);
            let any = select(&normalized(ItemRelationFilter {
                mode: ItemRelationMatch::Any,
                ..filter
            }));
            let (source, target) = relations::endpoints(direction);
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                require_bindings(backend, &all).unwrap();
                let ((sql, values), (_, any_values)) = match backend {
                    DbBackend::Sqlite => {
                        (all.build(SqliteQueryBuilder), any.build(SqliteQueryBuilder))
                    }
                    DbBackend::Postgres => (
                        all.build(PostgresQueryBuilder),
                        any.build(PostgresQueryBuilder),
                    ),
                    _ => unreachable!(),
                };
                assert!(!sql.contains("COUNT("), "{sql}");
                assert!(!sql.contains("DISTINCT"), "{sql}");
                assert_eq!(sql.matches("NOT EXISTS(").count(), 2, "{sql}");
                assert_eq!(sql.matches("UNION ALL").count(), 1, "{sql}");
                assert_eq!(sql.matches(" AS \"re\"").count(), 1, "{sql}");
                assert!(
                    sql.contains(&format!("\"re\".\"{source}\" = \"i\".\"local_id\"")),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!("\"re\".\"{target}\" = (SELECT \"local_id\"")),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!(
                        "\"rt\".\"local_id\" = COALESCE(\"re\".\"{target}\", \"re\".\"{target}\")"
                    )),
                    "{sql}"
                );
                for alias in ["re", "rt"] {
                    assert!(sql.contains(&format!("\"{alias}\".\"alive\" = ")), "{sql}");
                }
                for target in &targets {
                    let bytes = Value::from(physical_keys::uuid_bytes(target).unwrap());
                    assert_eq!(values.0.iter().filter(|value| **value == bytes).count(), 1);
                }
                // Any uses the same evidence and property binds, plus its
                // SELECT 1 parameter. All's two projections are literals.
                let mut expected = any_values.0;
                assert_eq!(expected.remove(0), Value::from(1));
                assert_eq!(values.0.len(), expected.len());
                for value in values.0 {
                    let position = expected.iter().position(|other| *other == value).unwrap();
                    expected.remove(position);
                }
                assert!(expected.is_empty());
            }
        }
    }

    #[test]
    fn all_witness_empty_and_maximum_targets_keep_existing_budgets() {
        for count in [0, 128] {
            let targets: Vec<_> = (0..count)
                .map(|index| format!("00000000-0000-4000-8000-{index:012x}"))
                .collect();
            let query = select(&normalized(ItemRelationFilter {
                relation: "tagged".into(),
                direction: ItemRelationDirection::Outgoing,
                targets: targets.clone(),
                mode: ItemRelationMatch::All,
                edge_predicate: ItemEdgePredicate::default(),
            }));
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                require_bindings(backend, &query).unwrap();
                let (sql, values) = match backend {
                    DbBackend::Sqlite => query.build(SqliteQueryBuilder),
                    DbBackend::Postgres => query.build(PostgresQueryBuilder),
                    _ => unreachable!(),
                };
                if count == 0 {
                    assert_eq!(values.0, vec![Value::from(true)]);
                    assert!(!sql.contains("EXISTS"), "{sql}");
                } else {
                    assert_eq!(sql.matches("UNION ALL").count(), count - 1, "{sql}");
                    for target in &targets {
                        let bytes = Value::from(physical_keys::uuid_bytes(target).unwrap());
                        assert_eq!(values.0.iter().filter(|value| **value == bytes).count(), 1);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod guard_tests {
    use super::*;

    #[test]
    fn required_owner_filters_guard_residual_on_sqlite_and_emit_and_on_postgres() {
        let key = ItemSpaceKey {
            app_id: "app".into(),
            workspace_id: "space".into(),
        };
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
            targets: vec!["00000000-0000-4000-8000-000000000001".into()],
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
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let input = QuerySource::current_for_backend(backend);
            let compiled = item(&input, &tree, &key, "i", None, 0, None).unwrap();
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
            let compiled = select(compiled);
            let ordinary = select(ordinary);
            let (sql, plain, bindings, plain_bindings) = match backend {
                DbBackend::Sqlite => (
                    compiled.to_string(SqliteQueryBuilder),
                    ordinary.to_string(SqliteQueryBuilder),
                    compiled.build(SqliteQueryBuilder).1,
                    ordinary.build(SqliteQueryBuilder).1,
                ),
                DbBackend::Postgres => (
                    compiled.to_string(PostgresQueryBuilder),
                    ordinary.to_string(PostgresQueryBuilder),
                    compiled.build(PostgresQueryBuilder).1,
                    ordinary.build(PostgresQueryBuilder).1,
                ),
                _ => unreachable!(),
            };
            if backend == DbBackend::Sqlite {
                let when = sql.find("CASE WHEN").unwrap();
                let then = sql.find(" THEN ").unwrap();
                assert!(
                    when < sql.find("local-type").unwrap()
                        && sql.find("local-value").unwrap() < then,
                    "{sql}"
                );
                assert!(then < sql.find("residual-relation").unwrap(), "{sql}");
                let residual_when = then + sql[then..].find("CASE WHEN").unwrap();
                let residual_then = residual_when + sql[residual_when..].find(" THEN ").unwrap();
                assert!(
                    residual_when < sql.find("residual-relation").unwrap()
                        && sql.find("residual-relation").unwrap() < residual_then,
                    "residual must remain a lazy condition on SQLite: {sql}"
                );
            } else {
                assert_eq!(
                    sql, plain,
                    "PostgreSQL must emit standard AND without an outer CASE WHEN barrier: {sql}"
                );
                assert!(
                    !sql.contains(") = TRUE"),
                    "PostgreSQL must not block SubLink pullup with EXISTS(...) = TRUE: {sql}"
                );
            }
            for marker in [
                "local-type",
                "local-value",
                "residual-relation",
                "weft_item_edge",
            ] {
                assert_eq!(
                    sql.matches(marker).count(),
                    plain.matches(marker).count(),
                    "{backend:?} {marker}: {sql}"
                );
            }
            assert_eq!(bindings.0.len(), plain_bindings.0.len());
        }
    }

    #[test]
    fn postgres_high_fanout_fences_relations_and_candidate_types() {
        let key = ItemSpaceKey {
            app_id: "fence".into(),
            workspace_id: "pg".into(),
        };
        let target = "00000000-0000-4000-8000-000000000001".to_owned();
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: (0..10).map(|i| format!("t{i}")).collect(),
                        properties: vec![],
                    }
                    .into(),
                    ItemRelationFilter {
                        relation: "tagged".into(),
                        direction: ItemRelationDirection::Outgoing,
                        targets: vec![target.clone()],
                        mode: ItemRelationMatch::Any,
                        edge_predicate: ItemEdgePredicate::default(),
                    }
                    .into(),
                    ItemRelationFilter {
                        relation: "blocked".into(),
                        direction: ItemRelationDirection::Outgoing,
                        targets: vec![target],
                        mode: ItemRelationMatch::All,
                        edge_predicate: ItemEdgePredicate::default(),
                    }
                    .into(),
                ],
            },
            order: vec![],
        };
        let normalized = normalize::query(&query).unwrap();
        let input = QuerySource::current_for_query(DbBackend::Postgres, &normalized);
        let plan = candidate_plan(&normalized);
        let mut select = queries::select_query(&input, &key, &normalized.scope, 16).unwrap();
        apply_matching(&input, &mut select, &key, &normalized, false, &plan).unwrap();
        let sql = select.to_string(PostgresQueryBuilder);
        // 9 residual type witnesses + 1 Any relation + 2 All relation nested EXISTS = 12.
        let exists_count = sql.matches("EXISTS(").count();
        assert_eq!(exists_count, 12, "{sql}");
        assert_eq!(
            sql.matches(") = TRUE").count(),
            exists_count,
            "every high-fanout PG witness (candidate types + relations) must be fenced: {sql}"
        );
    }
}
