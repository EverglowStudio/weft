//! Complete owner matching for positive filters in a combined node page.
use super::*;
use sea_orm::sea_query::{CommonTableExpression, WithClause};
use std::collections::BTreeSet;

const RANGE_ROWS: &str = "simple_range_rows";

fn collect<'a>(
    predicate: &'a ItemPredicate,
    types: &mut BTreeSet<&'a str>,
    properties: &mut Vec<&'a ItemPropertyFilter>,
) -> bool {
    match predicate {
        ItemPredicate::And { predicates } => predicates
            .iter()
            .all(|predicate| collect(predicate, types, properties)),
        ItemPredicate::Filter { filter } => {
            types.extend(filter.types.iter().map(String::as_str));
            for property in &filter.properties {
                if !properties.contains(&property) {
                    properties.push(property);
                }
            }
            true
        }
        _ => false,
    }
}

/// A normalized All/And/Filter query can start at one complete integer lower
/// range. Every other scalar predicate still has its own existential witness.
/// None delegates the whole query to the canonical graph matcher.
pub(super) fn matching(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
) -> ItemResult<Option<SelectStatement>> {
    if !matches!(query.scope, ItemQueryScope::All) {
        return Ok(None);
    }
    let mut types = BTreeSet::new();
    let mut properties = Vec::new();
    if !collect(&query.predicate, &mut types, &mut properties) {
        return Ok(None);
    }
    let Some(lower) = properties.iter().position(|property| {
        matches!(
            property.operator,
            ItemPropertyOperator::Gt | ItemPropertyOperator::Gte
        ) && matches!(
            property.value,
            ItemScalar::Integer(_) | ItemScalar::Unsigned(_)
        )
    }) else {
        return Ok(None);
    };

    // DISTINCT inside the Property scan can favor its owner primary key over
    // the path/kind lookup on SQLite. Materialize raw witnesses first, then
    // deduplicate owners outside that scan. Neither step caps the matching set.
    let raw = Query::select()
        .columns(["space_id", "owner_kind", "owner_key"].map(Alias::new))
        .from(input.table_as(QueryTable::Integer, "range_property"))
        .cond_where(input.scope(key, "range_property"))
        .and_where(
            col("range_property", "owner_kind").eq(Expr::Constant(OwnerKind::Item.as_i64().into())),
        )
        .cond_where(filters::property_condition(
            input,
            "range_property",
            properties[lower],
            input.dictionary_space(key),
        )?)
        .to_owned();
    let mut range = CommonTableExpression::new();
    range
        .table_name(Alias::new(RANGE_ROWS))
        .materialized(true)
        .query(raw);
    let owners = Query::select()
        .distinct()
        .columns(["space_id", "owner_kind", "owner_key"].map(Alias::new))
        .from(Alias::new(RANGE_ROWS))
        .with_cte(WithClause::new().cte(range).to_owned())
        .to_owned();
    let mut select = Query::select();
    select.from_subquery(owners, Alias::new("simple_owner"));
    let owner = OwnerRef::projected(
        OwnerKind::Item,
        col("simple_owner", "space_id"),
        col("simple_owner", "owner_key"),
        col("i", "item_id"),
    );

    // Type is unique by (space, owner kind, owner key, type). Equal property
    // values are deduplicated by (owner, full path, kind, full value) during
    // projection. These joins preserve one row per owner.
    // Dictionary IDs, hash candidates and full values use the canonical
    // compilers; no dictionary allocation or shortened value defines identity.
    // Join the first Type/Eq witness; keep the rest scalar so the admitted
    // predicate budget cannot exceed SQLite's 64-table join limit.
    for (index, type_id) in types.into_iter().enumerate() {
        let alias = format!("simple_type_{index}");
        let condition = input
            .owner_match(&alias, &owner)
            .add(col(&alias, "type_id").eq(input.name_expr(key, type_id)));
        if index == 0 {
            select
                .cross_join(input.table_as(QueryTable::Type, &alias))
                .cond_where(condition);
        } else {
            let witness = Query::select()
                .expr(Expr::Constant(1_i32.into()))
                .from(input.table_as(QueryTable::Type, &alias))
                .cond_where(condition)
                .to_owned();
            if input.fence_value_witness() {
                select.and_where(Expr::exists(witness).eq(Expr::Constant(true.into())));
            } else {
                select.and_where(Expr::exists(witness));
            }
        }
    }
    let equality = properties
        .iter()
        .position(|property| property.operator == ItemPropertyOperator::Eq);
    for (index, property) in properties.into_iter().enumerate() {
        if index == lower {
            // The complete raw range already proves this exact predicate.
            continue;
        }
        let alias = format!("simple_property_{index}");
        let condition =
            filters::property_condition(input, &alias, property, input.dictionary_space(key))?;
        if Some(index) == equality {
            select
                .cross_join(input.table_as(filters::property_table(property)?, &alias))
                .cond_where(input.scalar_owner_match(&alias, &owner))
                .cond_where(condition);
        } else {
            let witness = Query::select()
                .expr(Expr::Constant(1_i32.into()))
                .from(input.table_as(filters::property_table(property)?, &alias))
                .cond_where(input.scalar_owner_match(&alias, &owner))
                .cond_where(condition)
                .to_owned();
            // Bounds on an array may be satisfied by different members. Keep
            // EXISTS scalar on SQLite so it cannot expand multi-value witnesses.
            if input.fence_value_witness() {
                select.and_where(Expr::exists(witness).eq(Expr::Constant(true.into())));
            } else {
                select.and_where(Expr::exists(witness));
            }
        }
    }
    select
        .cross_join(input.table_as(QueryTable::Item, "i"))
        .cond_where(input.owner_match("simple_owner", &OwnerRef::item("i")))
        .and_where(col("i", "alive").eq(true))
        .columns(["item_id", "local_id"].map(|column| (Alias::new("i"), Alias::new(column))));
    Ok(Some(select))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> ItemSpaceKey {
        ItemSpaceKey {
            app_id: "simple-owners".into(),
            workspace_id: "query".into(),
        }
    }

    fn query(value: ItemScalar) -> ItemQuery {
        let lower = ItemPropertyFilter {
            path: vec!["rank".into()],
            operator: ItemPropertyOperator::Gte,
            value,
        };
        ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemPredicate::And {
                predicates: vec![
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![lower.clone()],
                    }
                    .into(),
                    ItemFilter {
                        types: vec!["work".into()],
                        properties: vec![
                            lower,
                            ItemPropertyFilter {
                                path: vec!["rank".into()],
                                operator: ItemPropertyOperator::Lte,
                                value: ItemScalar::Integer(10),
                            },
                            ItemPropertyFilter {
                                path: vec!["kind".into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String("x".repeat(129)),
                            },
                        ],
                    }
                    .into(),
                ],
            },
            order: vec![ItemQueryOrder::Shuffle { seed: 7 }],
        }
    }

    #[test]
    fn full_integer_ranges_deduplicate_after_scanning_and_keep_independent_witnesses() {
        for lower in [
            ItemScalar::Integer(i64::MIN),
            ItemScalar::Integer(60),
            ItemScalar::Unsigned(u64::MAX),
        ] {
            let select = combined_matching(&QuerySource::current(), &key(), &query(lower)).unwrap();
            for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
                let (sql, values) = match backend {
                    DbBackend::Sqlite => select.build(SqliteQueryBuilder),
                    DbBackend::Postgres => select.build(PostgresQueryBuilder),
                    _ => unreachable!(),
                };
                assert!(
                    sql.starts_with(
                        "SELECT \"i\".\"item_id\", \"i\".\"local_id\", \"i\".\"shuffle_key\" FROM"
                    ),
                    "{sql}"
                );
                let raw = sql.split_once("MATERIALIZED (").unwrap().1;
                assert!(
                    raw.starts_with("SELECT \"space_id\", \"owner_kind\", \"owner_key\""),
                    "{sql}"
                );
                assert_eq!(sql.matches("SELECT DISTINCT").count(), 1, "{sql}");
                assert!(sql.contains("FROM \"simple_range_rows\""), "{sql}");
                assert_eq!(sql.matches("\"weft_item_type\" AS").count(), 1, "{sql}");
                assert_eq!(
                    sql.matches("\"range_property\".\"value_int\"").count(),
                    1,
                    "{sql}"
                );
                // The contradictory scalar bounds are separate witnesses: an
                // array such as [10, 100] may satisfy both. The Eq is one join.
                assert_eq!(sql.matches("EXISTS(").count(), 1, "{sql}");
                assert_eq!(sql.matches("\"weft_item_eav_").count(), 3, "{sql}");
                assert_eq!(sql.matches("\"value_int\"").count(), 2, "{sql}");
                assert!(values.0.iter().any(|value| matches!(
                    value,
                    sea_orm::Value::Bytes(Some(bytes)) if bytes.as_slice() == "x".repeat(65).as_bytes()
                )));
                for forbidden in ["LIMIT", "OFFSET", "ORDER BY", "UNION", "weft_item_eav_date"] {
                    assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
                }
                require_bindings(backend, &select).unwrap();
            }
        }
    }

    #[test]
    fn complex_predicates_and_noninteger_lowers_keep_the_canonical_matching_query() {
        let mut negated = query(ItemScalar::Integer(60));
        negated.predicate = ItemPredicate::Not {
            predicate: Box::new(negated.predicate),
        };
        let mut alternative = query(ItemScalar::Integer(60));
        alternative.predicate = ItemPredicate::Or {
            predicates: vec![alternative.predicate],
        };
        let mut scoped = query(ItemScalar::Integer(60));
        scoped.scope = ItemQueryScope::Roots {
            relation: "contains".into(),
        };
        for query in [negated, alternative, scoped, query(ItemScalar::Float(60.0))] {
            let input = QuerySource::current();
            let normalized = normalize::query(&query).unwrap();
            assert!(matching(&input, &key(), &normalized).unwrap().is_none());
            let mut canonical = eligible_item_select(&input, &key(), &query).unwrap();
            prefer_shuffle_cover(&input, &mut canonical, "i");
            canonical.columns(
                ["local_id", "shuffle_key"].map(|name| (Alias::new("i"), Alias::new(name))),
            );
            let combined = combined_matching(&input, &key(), &query).unwrap();
            assert_eq!(
                combined.build(SqliteQueryBuilder),
                canonical.build(SqliteQueryBuilder)
            );
            assert_eq!(
                combined.build(PostgresQueryBuilder),
                canonical.build(PostgresQueryBuilder)
            );
        }
    }

    #[test]
    fn postgres_high_fanout_simple_owner_fences_extra_witnesses_without_fencing_small_queries() {
        let small = query(ItemScalar::Integer(60));
        let small_pg = QuerySource::current_for_query(DbBackend::Postgres, &small);
        let small_sql = combined_matching(&small_pg, &key(), &small)
            .unwrap()
            .to_string(PostgresQueryBuilder);
        assert!(
            !small_sql.contains(") = TRUE"),
            "small simple-owner query must keep bare EXISTS on PostgreSQL: {small_sql}"
        );

        // >8 witnesses (2 types + 1 lower bound + 1 Eq + 8 upper bounds = 12 witnesses)
        // must fence every extra EXISTS in simple_owners::matching on PostgreSQL.
        let mut properties = vec![
            ItemPropertyFilter {
                path: vec!["rank".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(1),
            },
            ItemPropertyFilter {
                path: vec!["kind".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String("video".into()),
            },
        ];
        for bound in 10..18 {
            properties.push(ItemPropertyFilter {
                path: vec!["rank".into()],
                operator: ItemPropertyOperator::Lte,
                value: ItemScalar::Integer(bound),
            });
        }
        let high_fanout = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec!["work".into(), "featured".into()],
                properties,
            }
            .into(),
            order: vec![ItemQueryOrder::Shuffle { seed: 9 }],
        };
        let fenced_pg = QuerySource::current_for_query(DbBackend::Postgres, &high_fanout);
        let fenced_sql = combined_matching(&fenced_pg, &key(), &high_fanout)
            .unwrap()
            .to_string(PostgresQueryBuilder);
        // 1 extra type witness + 8 extra property witnesses = 9 fenced EXISTS.
        assert_eq!(
            fenced_sql.matches("EXISTS(").count(),
            9,
            "unexpected EXISTS count: {fenced_sql}"
        );
        assert_eq!(
            fenced_sql.matches(") = TRUE").count(),
            9,
            "every extra simple-owner witness must be fenced on high-fanout PG query: {fenced_sql}"
        );
    }
}
