//! Native Time keys share the existing real-store graph fixture on SQLite/PG.
use super::*;
use item_support::physical;
use std::collections::BTreeMap;
use weft_storage::sea_orm::{
    ConnectionTrait, DbBackend,
    sea_query::{Alias, Expr, ExprTrait, Func, Query},
};

fn compare(a: Option<i64>, b: Option<i64>, direction: ItemSortDirection) -> std::cmp::Ordering {
    match (a, b) {
        (Some(a), Some(b)) => match direction {
            ItemSortDirection::Asc => a.cmp(&b),
            ItemSortDirection::Desc => b.cmp(&a),
        },
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
    }
}

async fn item_pages(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    base: &ItemQuery,
    values: &BTreeMap<String, Option<i64>>,
) {
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        let mut expected: Vec<_> = values.keys().cloned().collect();
        expected.sort_by(|a, b| compare(values[a], values[b], direction).then_with(|| a.cmp(b)));
        // A single Time key exercises the prefix seek; a second key forces the
        // canonical lookup. All titles tie, leaving the UUID tie-break visible.
        for secondary in [false, true] {
            let mut q = base.clone();
            q.order = vec![ItemQueryOrder::Time {
                path: vec!["when".into()],
                direction,
            }];
            if secondary {
                q.order.push(ItemQueryOrder::Title { direction });
            }
            let mut after = String::new();
            let mut actual = Vec::new();
            for limit in [1, 2, 3].into_iter().cycle().take(values.len() + 1) {
                let page = store
                    .item_query_at(key, point, &q, &after, limit)
                    .await
                    .unwrap();
                assert!(page.entries.len() <= limit as usize);
                if let Some(last) = page.entries.last() {
                    assert_ne!(after, page.through);
                    let cursor: Value = serde_json::from_str(&page.through).unwrap();
                    assert_eq!(cursor["version"], json!(6));
                    assert_eq!(
                        cursor["keys"][0],
                        json!({"kind": "time", "value": values[&last.item.id]})
                    );
                    let mut old = cursor;
                    old["version"] = json!(5);
                    assert_eq!(
                        store
                            .item_query_at(key, point, &q, &old.to_string(), 1)
                            .await,
                        Err(ItemError::InvalidPage)
                    );
                }
                actual.extend(page.entries.into_iter().map(|entry| entry.item.id));
                after = page.through;
                if !page.has_more {
                    let end = store
                        .item_query_at(key, point, &q, &after, 1)
                        .await
                        .unwrap();
                    assert!(end.entries.is_empty());
                    assert!(!end.has_more);
                    break;
                }
            }
            assert_eq!(actual, expected);
        }
    }
}

async fn assertion_pages(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    selection: &ItemAssertionSelection,
    values: &BTreeMap<(String, String), Option<i64>>,
) {
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        let mut expected: Vec<_> = values.keys().cloned().collect();
        expected.sort_by(|a, b| compare(values[a], values[b], direction).then_with(|| a.cmp(b)));
        let mut request = ItemAssertionRequest {
            selection: selection.clone(),
            order: vec![
                ItemAssertionOrder::EdgeInteger {
                    path: vec!["when".into()],
                    direction,
                },
                ItemAssertionOrder::Title { direction },
            ],
            identity: None,
            after: String::new(),
            limit: 1,
        };
        let mut actual = Vec::new();
        for _ in 0..=values.len() {
            let page = store
                .item_selection_assertions_at(key, point, &request)
                .await
                .unwrap();
            assert!(page.entries.len() <= 1);
            if let Some(entry) = page.entries.first() {
                assert_ne!(request.after, page.through);
                let cursor: Value = serde_json::from_str(&page.through).unwrap();
                assert_eq!(cursor["version"], json!(4));
                assert_eq!(
                    cursor["position"]["position"]["keys"][0],
                    json!({"kind": "integer", "value": values[&(entry.unit_id.clone(), entry.edge.id.clone())]})
                );
                let mut old = cursor;
                old["version"] = json!(3);
                let obsolete = ItemAssertionRequest {
                    after: old.to_string(),
                    ..request.clone()
                };
                assert_eq!(
                    store
                        .item_selection_assertions_at(key, point, &obsolete)
                        .await,
                    Err(ItemError::StaleVersion)
                );
            }
            actual.extend(
                page.entries
                    .into_iter()
                    .map(|entry| (entry.unit_id, entry.edge.id)),
            );
            request.after = page.through;
            if !page.has_more {
                let end = store
                    .item_selection_assertions_at(key, point, &request)
                    .await
                    .unwrap();
                assert!(end.entries.is_empty());
                assert!(!end.has_more);
                break;
            }
        }
        assert_eq!(actual, expected);
    }
}

async fn physical_times(
    store: &Store,
    key: &ItemSpaceKey,
    history: bool,
) -> BTreeMap<(String, String), i64> {
    let native_type = match store.connection().get_database_backend() {
        DbBackend::Sqlite => {
            Expr::from(Func::cust(Alias::new("typeof")).arg(Expr::col(Alias::new("time_key"))))
        }
        DbBackend::Postgres => {
            Expr::from(Func::cust(Alias::new("pg_typeof")).arg(Expr::col(Alias::new("time_key"))))
                .cast_as(Alias::new("text"))
        }
        other => panic!("unsupported fixture backend: {other:?}"),
    };
    let table = if history {
        "weft_item_eav_date_history"
    } else {
        "weft_item_eav_date"
    };
    let mut select = Query::select();
    select
        .columns(["owner_kind", "time_key"].map(Alias::new))
        .expr_as(physical::column(table, "owner_id"), Alias::new("owner_id"))
        .expr_as(native_type, Alias::new("storage_type"))
        .from(Alias::new(table))
        .and_where(physical::scope(key));
    if history {
        select.column(Alias::new("history_bytes"));
    }
    store
        .connection()
        .query_all(&select)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            let kind = match row.try_get::<i64>("", "owner_kind").unwrap() {
                0 => "item".to_owned(),
                1 => "edge".to_owned(),
                other => panic!("invalid EAV owner kind: {other}"),
            };
            let id = uuid::Uuid::from_slice(&row.try_get::<Vec<u8>>("", "owner_id").unwrap())
                .unwrap()
                .to_string();
            let value: i64 = row.try_get("", "time_key").unwrap();
            let expected_type = if store.connection().get_database_backend() == DbBackend::Sqlite {
                "integer"
            } else {
                "bigint"
            };
            assert_eq!(
                row.try_get::<String>("", "storage_type").unwrap(),
                expected_type
            );
            if history {
                // Row overhead + space + owner kind + UUID16 + path + Time + valid_from.
                let expected_charge = 128 + 8 + 4 * kind.len() as i64 + 16 + 8 + 8 + 8;
                assert_eq!(
                    row.try_get::<i64>("", "history_bytes").unwrap(),
                    expected_charge
                );
            }
            ((kind, id), value)
        })
        .collect()
}

pub(super) async fn native_signed_retained_contract(store: &Store) {
    let key = space("native-time");
    let samples = [
        ("min", Some(json!(i64::MIN)), Some(i64::MIN)),
        ("negative", Some(json!(-1)), Some(-1)),
        ("zero", Some(json!(0)), Some(0)),
        ("tie", Some(json!(0)), Some(0)),
        (
            "precise",
            Some(json!(9_007_199_254_740_993_i64)),
            Some(9_007_199_254_740_993_i64),
        ),
        ("max", Some(json!(i64::MAX)), Some(i64::MAX)),
        (
            "many",
            Some(json!([i64::MAX, i64::MIN, null])),
            Some(i64::MIN),
        ),
        ("missing", None, None),
        ("null", Some(Value::Null), None),
        ("string", Some(json!("0")), None),
        ("unsigned", Some(json!(u64::MAX)), None),
    ];
    let mut mutations = vec![
        definition("when", true),
        create("target", "same", &["target"], json!({})),
    ];
    for (name, value, _) in &samples {
        let mut properties = json!({});
        if let Some(value) = value {
            properties["when"] = value.clone();
        }
        mutations.push(create(name, "same", &["time-work"], properties.clone()));
        mutations.push(link(name, name, "target", "source", properties));
    }
    mutations.push(link(
        "parallel",
        "zero",
        "target",
        "source",
        json!({"when": 0}),
    ));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let mut items = BTreeMap::new();
    let mut assertions = BTreeMap::new();
    for (name, _, value) in &samples {
        items.insert(made.created_items[*name].clone(), *value);
        assertions.insert(
            (
                made.created_items[*name].clone(),
                made.created_edges[*name].clone(),
            ),
            *value,
        );
    }
    assertions.insert(
        (
            made.created_items["zero"].clone(),
            made.created_edges["parallel"].clone(),
        ),
        Some(0),
    );
    let expected_rows =
        |items: &BTreeMap<String, Option<i64>>,
         assertions: &BTreeMap<(String, String), Option<i64>>| {
            items
                .iter()
                .filter_map(|(id, value)| {
                    value.map(|value| (("item".to_owned(), id.clone()), value))
                })
                .chain(assertions.iter().filter_map(|((_, id), value)| {
                    value.map(|value| (("edge".to_owned(), id.clone()), value))
                }))
                .collect::<BTreeMap<_, _>>()
        };
    assert_eq!(
        physical_times(store, &key, false).await,
        expected_rows(&items, &assertions)
    );
    // Native integer keys preserve the full signed and unsigned domain.
    for (name, value) in [
        ("min", i128::from(i64::MIN)),
        ("unsigned", i128::from(u64::MAX)),
    ] {
        let property = Query::select()
            .columns(["value_hi", "value_int"].map(Alias::new))
            .from(Alias::new("weft_item_eav_int"))
            .and_where(physical::scope(&key))
            .and_where(physical::owner(&key, "item", &made.created_items[name]))
            .and_where(Expr::col(Alias::new("value_hi")).gte(0_i64))
            .to_owned();
        let row = store
            .connection()
            .query_one(&property)
            .await
            .unwrap()
            .unwrap();
        let hi = row.try_get::<i64>("", "value_hi").unwrap();
        let n = row.try_get::<i64>("", "value_int").unwrap();
        assert_eq!(i128::from(n) + i128::from(hi) * (1_i128 << 63), value);
    }
    let mut base = query(ItemQueryScope::All);
    query_filter(&mut base).types = vec!["time-work".into()];
    let selection = ItemAssertionSelection {
        scope: ItemSelectionScope {
            selection: ItemSelection::Query {
                query: base.clone(),
            },
            groups: vec![],
            unit_predicate: ItemPredicate::default(),
            generation: "native-time".into(),
        },
        steps: vec![DateRelationStep {
            relation: "source".into(),
            direction: ItemRelationDirection::Outgoing,
            edge_predicate: ItemEdgePredicate::default(),
            target_predicate: ItemPredicate::default(),
        }],
        groups: vec![],
        dates: None,
        expected: (&made.state).into(),
    };
    item_pages(store, &key, &ItemReadPoint::Current, &base, &items).await;
    assertion_pages(
        store,
        &key,
        &ItemReadPoint::Current,
        &selection,
        &assertions,
    )
    .await;
    let retained = store
        .item_retain_current(&key, "native-time-reader")
        .await
        .unwrap();
    let mut changes = Vec::new();
    let mut current_items = items.clone();
    let mut current_assertions = assertions.clone();
    for (name, value) in [
        ("min", Some(i64::MAX)),
        ("max", None),
        ("missing", Some(i64::MIN)),
    ] {
        let item_id = &made.created_items[name];
        let edge_id = &made.created_edges[name];
        changes.push(ItemMutation::SetProperty {
            item: ItemRef::Id(item_id.clone()),
            key: "when".into(),
            value: value.map(|value| json!(value)),
        });
        changes.push(ItemMutation::EditEdgeProperties {
            edge_id: edge_id.clone(),
            mutations: vec![match value {
                Some(value) => ItemPropertyMutation::MapSet {
                    path: vec![],
                    key: "when".into(),
                    value: ItemPropertyValue::Json(json!(value)),
                },
                None => ItemPropertyMutation::MapDelete {
                    path: vec![],
                    key: "when".into(),
                },
            }],
        });
        current_items.insert(item_id.clone(), value);
        current_assertions.insert((item_id.clone(), edge_id.clone()), value);
    }
    let changed = store
        .item_mutate(&key, "change", None, &changes)
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(retained.clone());
    item_pages(store, &key, &point, &base, &items).await;
    assertion_pages(store, &key, &point, &selection, &assertions).await;
    item_pages(store, &key, &ItemReadPoint::Current, &base, &current_items).await;
    let current_selection = ItemAssertionSelection {
        expected: (&changed.state).into(),
        ..selection.clone()
    };
    assertion_pages(
        store,
        &key,
        &ItemReadPoint::Current,
        &current_selection,
        &current_assertions,
    )
    .await;
    assert_eq!(
        physical_times(store, &key, false).await,
        expected_rows(&current_items, &current_assertions)
    );
    let history = physical_times(store, &key, true).await;
    assert_eq!(
        history,
        ["min", "max"]
            .into_iter()
            .flat_map(|name| [
                (
                    ("item".into(), made.created_items[name].clone()),
                    items[&made.created_items[name]].unwrap()
                ),
                (
                    ("edge".into(), made.created_edges[name].clone()),
                    assertions[&(
                        made.created_items[name].clone(),
                        made.created_edges[name].clone()
                    )]
                        .unwrap()
                ),
            ])
            .collect()
    );
    // Rebuild may allocate different local keys only after all readers drain.
    assert_eq!(store.item_rebuild(&key).await, Err(ItemError::Conflict));
    item_pages(store, &key, &point, &base, &items).await;
    assertion_pages(store, &key, &point, &selection, &assertions).await;
    store.item_release_retained(&retained).await.unwrap();
    store.item_rebuild(&key).await.unwrap();
    item_pages(store, &key, &ItemReadPoint::Current, &base, &current_items).await;
    assertion_pages(
        store,
        &key,
        &ItemReadPoint::Current,
        &current_selection,
        &current_assertions,
    )
    .await;
    assert_eq!(
        physical_times(store, &key, false).await,
        expected_rows(&current_items, &current_assertions)
    );
    assert_eq!(
        store.item_query_at(&key, &point, &base, "", 1).await,
        Err(ItemError::StaleVersion)
    );
}
