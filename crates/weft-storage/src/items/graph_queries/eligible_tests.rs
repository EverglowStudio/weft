//! The composable SELECT is exercised directly, without a page-size surrogate.
use super::*;
use serde_json::json;

fn key() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "eligible".into(),
        workspace_id: "query".into(),
    }
}

fn query() -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec!["work".into()],
            properties: vec![],
        }
        .into(),
        // This presentation-only path deliberately has no index declaration.
        order: vec![ItemQueryOrder::Time {
            path: vec!["unused-order".into()],
            direction: ItemSortDirection::Desc,
        }],
    }
}

#[test]
fn eligible_sql_projects_only_ids_without_order_or_limit() {
    let key = key();
    let root = "00000000-0000-4000-8000-000000000001".to_owned();
    for scope in [
        ItemQueryScope::All,
        ItemQueryScope::Roots {
            relation: "contains".into(),
        },
        ItemQueryScope::Reachable {
            root: root.clone(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
    ] {
        let mut query = query();
        query.scope = scope;
        let eligible = eligible_item_select(&QuerySource::current(), &key, &query).unwrap();
        query.order.clear();
        let without_order = eligible_item_select(&QuerySource::current(), &key, &query).unwrap();
        for backend in [DbBackend::Sqlite, DbBackend::Postgres] {
            let (sql, values) = match backend {
                DbBackend::Sqlite => eligible.build(SqliteQueryBuilder),
                DbBackend::Postgres => eligible.build(PostgresQueryBuilder),
                _ => unreachable!(),
            };
            let comparison = match backend {
                DbBackend::Sqlite => without_order.build(SqliteQueryBuilder),
                DbBackend::Postgres => without_order.build(PostgresQueryBuilder),
                _ => unreachable!(),
            };
            assert_eq!((sql.clone(), values), comparison);
            assert!(sql.starts_with("SELECT \"i\".\"item_id\" FROM "), "{sql}");
            for forbidden in [
                "ORDER BY",
                "LIMIT",
                "OFFSET",
                "time_order",
                "title_sort",
                "SELECT *",
            ] {
                assert!(!sql.contains(forbidden), "unexpected {forbidden}: {sql}");
            }
            require_bindings(backend, &eligible).unwrap();
        }
    }
    for scope in [
        ItemQueryScope::Children {
            parent: root.clone(),
            relation: "contains".into(),
        },
        ItemQueryScope::Parents {
            child: root,
            relation: "contains".into(),
        },
    ] {
        let query = ItemQuery {
            scope,
            order: vec![],
            ..query()
        };
        assert!(matches!(
            eligible_item_select(&QuerySource::current(), &key, &query),
            Err(ItemError::InvalidPage)
        ));
    }
}

#[test]
fn eligible_reachability_stays_forward_without_a_selectivity_probe() {
    let query = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: "00000000-0000-4000-8000-000000000001".into(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        predicate: ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec!["ordinal".into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::Integer(70),
            }],
        }
        .into(),
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
    };
    let eligible = eligible_item_select(&QuerySource::current(), &key(), &query).unwrap();
    for sql in [
        eligible.build(SqliteQueryBuilder).0,
        eligible.build(PostgresQueryBuilder).0,
    ] {
        assert!(
            sql.contains("\"i\".\"local_id\" IN (WITH RECURSIVE"),
            "{sql}"
        );
        assert!(
            sql.contains("\"re\".\"parent_key\" = \"r\".\"id\""),
            "{sql}"
        );
        assert!(
            !sql.contains("\"rn\".\"item_id\" = \"i\".\"item_id\""),
            "{sql}"
        );
        for forbidden in [
            "bounded_property",
            "bounded_candidates",
            "LIMIT",
            "ORDER BY",
            "OFFSET",
        ] {
            assert!(!sql.contains(forbidden), "{forbidden}: {sql}");
        }
    }
}

#[tokio::test]
async fn eligible_membership_deduplicates_parallel_evidence_in_the_same_snapshot() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = key();
    let mut mutations: Vec<_> = ["anchor", "a", "b", "c"]
        .into_iter()
        .map(|id| ItemMutation::Create {
            temp_id: id.into(),
            kind: ItemContentKind::Metadata,
            types: vec![if id == "anchor" { "anchor" } else { "work" }.into()],
            title: id.into(),
            properties: serde_json::from_value(json!({})).unwrap(),
            file: None,
        })
        .collect();
    for (edge, child) in [("a1", "a"), ("a2", "a"), ("b1", "b")] {
        mutations.push(ItemMutation::Link {
            temp_id: edge.into(),
            parent: ItemRef::Temp("anchor".into()),
            child: ItemRef::Temp(child.into()),
            relation: "contains".into(),
            types: vec![],
            name: edge.into(),
            properties: serde_json::from_value(json!({})).unwrap(),
            order: ItemOrderTarget::End,
        });
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let mut matching = query().normalized().unwrap();
    matching.order.clear();
    matching.predicate = ItemPredicate::And {
        predicates: vec![
            matching.predicate,
            ItemPredicate::Scope {
                scope: ItemQueryScope::Children {
                    parent: made.created_items["anchor"].clone(),
                    relation: "contains".into(),
                },
            },
        ],
    };
    let eligible = eligible_item_select(&QuerySource::current(), &key, &matching).unwrap();
    let tx = store.item_query_snapshot().await.unwrap();
    graph_schema::require_value_indexes(&tx, &key, &matching, &QuerySource::current())
        .await
        .unwrap();
    let rows = tx.query_all(&eligible).await.unwrap();
    tx.commit().await.unwrap();
    let mut actual: Vec<String> = rows
        .iter()
        .map(|row| physical_keys::uuid_result(row, "", "item_id").unwrap())
        .collect();
    actual.sort();
    let mut expected = vec![
        made.created_items["a"].clone(),
        made.created_items["b"].clone(),
    ];
    expected.sort();
    assert_eq!(actual, expected);
}
