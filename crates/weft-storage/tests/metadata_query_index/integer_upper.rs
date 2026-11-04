//! Integer upper-bound membership through the same real SQLite/PostgreSQL Store fixture.
use super::*;

fn bound(operator: ItemPropertyOperator, value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec!["ordinal".into()],
        operator,
        value,
    }
}

fn matching(properties: Vec<ItemPropertyFilter>) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec!["upper-work".into()],
            properties,
        }
        .into(),
        order: vec![],
    }
}

fn shuffle_case(query: &ItemQuery, ids: &[String], seed: u64) -> (ItemQuery, Vec<String>) {
    let mut query = query.clone();
    query.order = vec![ItemQueryOrder::Shuffle { seed }];
    // Membership comes from named fixture facts, independently of the driver.
    let mut ids = ids.to_vec();
    ids.sort_by_cached_key(|id| {
        (
            Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{id}")),
            id.clone(),
        )
    });
    (query, ids)
}

async fn check_items(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    expected: &[String],
) {
    let mut actual = Vec::new();
    let mut after = String::new();
    for limit in [1, 3, 2].into_iter().cycle().take(32) {
        let page = store
            .item_query_at(key, point, query, &after, limit)
            .await
            .unwrap();
        assert!(page.entries.len() <= limit as usize);
        assert!(page.entries.iter().all(|entry| entry.edge.is_none()));
        if !page.entries.is_empty() {
            assert_ne!(after, page.through);
        }
        actual.extend(page.entries.into_iter().map(|entry| entry.item.id));
        after = page.through;
        if !page.has_more {
            assert_eq!(actual, expected, "{query:?} at {point:?}");
            let tail = store
                .item_query_at(key, point, query, &after, 1)
                .await
                .unwrap();
            assert!(tail.entries.is_empty());
            assert!(!tail.has_more);
            assert_eq!(tail.through, after);
            return;
        }
    }
    panic!("integer upper fixture did not finish pagination");
}

async fn check_views(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    expected: &[String],
) {
    let mut query = query.clone();
    // Matching-only callers discard this unindexed presentation path. Their
    // own member order stays UUID, independently of the Time candidate.
    query.order = vec![ItemQueryOrder::Time {
        path: vec!["unused-presentation".into()],
        direction: ItemSortDirection::Desc,
    }];
    let scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: query.clone(),
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "integer-upper".into(),
    };
    let date = DateQuery {
        query,
        unit: DateUnitSelector::Identity,
        fields: vec![DateField {
            name: "when".into(),
            source: DateSourceSelector::Unit,
            instant_path: Some(vec!["when".into()]),
            civil_path: None,
        }],
        reduce: DateSourceReduce::Earliest,
        constraints: vec![],
        group_tz: DateTimeZone::Fixed { seconds: 0 },
        generation: "integer-upper".into(),
    };
    for (mode, count) in [
        (
            DateCountMode::Exact,
            DateCount {
                value: expected.len() as u64,
                exact: true,
            },
        ),
        (
            DateCountMode::Threshold { threshold: 2 },
            DateCount {
                value: (expected.len() as u64).min(3),
                exact: expected.len() <= 2,
            },
        ),
    ] {
        assert_eq!(
            store
                .item_selection_count_at(
                    key,
                    point,
                    &ItemSelectionCountRequest {
                        scope: scope.clone(),
                        mode,
                    }
                )
                .await
                .unwrap(),
            count
        );
        assert_eq!(
            store
                .item_date_count_at(
                    key,
                    point,
                    &DateCountRequest {
                        selection: date.clone(),
                        filter: DateMemberFilter::All,
                        mode,
                    }
                )
                .await
                .unwrap(),
            count
        );
    }
    let mut request = ItemSelectionMemberRequest {
        scope,
        order: vec![],
        after: String::new(),
        limit: 2,
    };
    let mut actual = Vec::new();
    for _ in 0..32 {
        let page = store
            .item_selection_members_at(key, point, &request)
            .await
            .unwrap();
        assert!(page.entries.len() <= 2);
        actual.extend(page.entries.into_iter().map(|item| item.id));
        request.after = page.through;
        if !page.has_more {
            assert_eq!(actual, expected);
            return;
        }
    }
    panic!("integer upper selection did not finish pagination");
}

async fn contract(url: &str) {
    use ItemPropertyOperator::{Eq, Gt, Gte, Lt, Lte};
    use ItemScalar::{Float, Integer, Null, Unsigned};

    let store = Store::open(url).await.unwrap();
    let key = space("integer-upper");
    let over = i64::MAX as u64 + 1;
    let precise = 9_007_199_254_740_993_i64;
    let samples = [
        ("min", Some(json!(i64::MIN))),
        ("max", Some(json!(i64::MAX))),
        ("precise-low", Some(json!(precise - 1))),
        ("precise", Some(json!(precise))),
        ("split", Some(json!([0, 2000]))),
        ("extremes", Some(json!([i64::MIN, i64::MAX]))),
        ("within", Some(json!([705, 1000, 1505]))),
        ("boundary", Some(json!(1505))),
        ("repeated", Some(json!([[1505, 2000], 1505]))),
        ("low", Some(json!([0, 4]))),
        ("high", Some(json!([2000, 3000]))),
        ("mixed-unsigned", Some(json!([0, u64::MAX]))),
        ("unsigned-over", Some(json!(over))),
        ("unsigned", Some(json!(u64::MAX))),
        ("float", Some(json!(1000.5))),
        ("integral-float", Some(json!(0.0))),
        ("null", Some(Value::Null)),
        ("missing", None),
        ("nested", Some(json!({"inner": [0, 2000]}))),
    ];
    let mut mutations = vec![definition("ordinal", true), definition("when", true)];
    for (name, value) in &samples {
        let mut properties = json!({"when": 0});
        if let Some(value) = value {
            properties["ordinal"] = value.clone();
        }
        let types: &[&str] = if matches!(*name, "split" | "within" | "boundary" | "low" | "high") {
            &["upper-work", "upper-selected"]
        } else {
            &["upper-work"]
        };
        mutations.push(create(name, name, types, properties));
    }
    mutations.extend([
        create(
            "unrelated",
            "unrelated",
            &["other"],
            json!({"ordinal": [0, 2000]}),
        ),
        create(
            "dead",
            "dead",
            &["upper-work"],
            json!({"ordinal": [0, 2000]}),
        ),
        link(
            "edge",
            "missing",
            "unrelated",
            "contains",
            json!({"ordinal": [0, 2000]}),
        ),
        ItemMutation::Delete {
            item: ItemRef::Temp("dead".into()),
        },
    ]);
    for name in ["split", "within", "boundary", "low", "high"] {
        mutations.push(link(
            &format!("scope-{name}"),
            "missing",
            name,
            "contains",
            json!({}),
        ));
        mutations.push(link(
            &format!("selected-{name}"),
            name,
            "unrelated",
            "selected",
            json!({"ordinal": if name == "boundary" { 0 } else { 1 }}),
        ));
    }
    mutations.push(link(
        "scope-parallel",
        "missing",
        "split",
        "contains",
        json!({}),
    ));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let expected = |names: &[&str]| {
        let mut ids: Vec<_> = names
            .iter()
            .map(|name| made.created_items[*name].clone())
            .collect();
        ids.sort();
        ids
    };
    let cross = matching(vec![bound(Gte, Integer(705)), bound(Lte, Integer(1505))]);
    let old_members = expected(&[
        "split",
        "extremes",
        "within",
        "boundary",
        "repeated",
        "mixed-unsigned",
    ]);
    let signed = [
        "min",
        "max",
        "precise-low",
        "precise",
        "split",
        "extremes",
        "within",
        "boundary",
        "repeated",
        "low",
        "high",
        "mixed-unsigned",
    ];
    let mut cases = vec![
        // No single value of split/extremes/mixed-unsigned lies in this interval.
        (cross.clone(), old_members.clone()),
        (
            matching(vec![bound(Gte, Integer(705)), bound(Lt, Integer(1505))]),
            expected(&["split", "extremes", "within", "mixed-unsigned"]),
        ),
        (matching(vec![bound(Lt, Integer(i64::MIN))]), vec![]),
        (
            matching(vec![bound(Lte, Integer(i64::MIN))]),
            expected(&["min", "extremes"]),
        ),
        (
            matching(vec![bound(Lt, Unsigned(0))]),
            expected(&["min", "extremes"]),
        ),
        (
            matching(vec![bound(Lte, Unsigned(0))]),
            expected(&["min", "split", "extremes", "low", "mixed-unsigned"]),
        ),
        (
            matching(vec![bound(Lte, Integer(i64::MAX))]),
            expected(&signed),
        ),
        (
            matching(vec![bound(Lte, Unsigned(i64::MAX as u64))]),
            expected(&signed),
        ),
        (
            matching(vec![bound(Gte, Integer(i64::MAX))]),
            expected(&[
                "max",
                "extremes",
                "mixed-unsigned",
                "unsigned-over",
                "unsigned",
            ]),
        ),
        (
            matching(vec![bound(Gt, Integer(i64::MAX))]),
            expected(&["mixed-unsigned", "unsigned-over", "unsigned"]),
        ),
        (
            matching(vec![bound(Gte, Unsigned(over)), bound(Lte, Unsigned(over))]),
            expected(&["mixed-unsigned", "unsigned-over"]),
        ),
        (
            matching(vec![bound(Lte, Float(1000.5))]),
            expected(&["float", "integral-float"]),
        ),
        (matching(vec![bound(Eq, Null)]), expected(&["null"])),
        (
            matching(vec![
                bound(Gte, Integer(705)),
                bound(Lte, Integer(1505)),
                bound(Eq, Integer(1505)),
            ]),
            expected(&["within", "boundary", "repeated"]),
        ),
    ];
    // Bounds in separate positive leaves still have independent witnesses.
    let typed = matching(vec![]).predicate;
    let leaf = |properties: Vec<ItemPropertyFilter>| ItemPredicate::Filter {
        filter: ItemFilter {
            types: vec![],
            properties,
        },
    };
    let and = |predicate| ItemQuery {
        predicate: ItemPredicate::And {
            predicates: vec![typed.clone(), predicate],
        },
        ..matching(vec![])
    };
    cases.push((
        and(ItemPredicate::And {
            predicates: vec![
                leaf(vec![bound(Gte, Integer(705))]),
                leaf(vec![bound(Lte, Integer(1505))]),
            ],
        }),
        old_members.clone(),
    ));
    cases.push((
        and(ItemPredicate::Or {
            predicates: vec![
                leaf(vec![bound(Lte, Integer(0))]),
                leaf(vec![bound(Eq, Null)]),
            ],
        }),
        expected(&["min", "split", "extremes", "low", "mixed-unsigned", "null"]),
    ));
    cases.push((
        and(ItemPredicate::Not {
            predicate: Box::new(leaf(vec![bound(Lte, Integer(0))])),
        }),
        expected(&[
            "max",
            "precise-low",
            "precise",
            "within",
            "boundary",
            "repeated",
            "high",
            "unsigned-over",
            "unsigned",
            "float",
            "integral-float",
            "null",
            "missing",
            "nested",
        ]),
    ));
    let nested = [bound(Gte, Integer(705)), bound(Lte, Integer(1505))].map(|mut property| {
        property.path.push("inner".into());
        property
    });
    cases.push((matching(nested.to_vec()), expected(&["nested"])));
    cases.push((
        and(ItemPredicate::And {
            predicates: vec![
                ItemPredicate::Ids {
                    ids: expected(&["precise-low", "precise"]),
                },
                leaf(vec![bound(Lte, Integer(precise - 1))]),
            ],
        }),
        expected(&["precise-low"]),
    ));
    cases.push((
        matching(vec![]),
        expected(&samples.iter().map(|(name, _)| *name).collect::<Vec<_>>()),
    ));
    cases.push((
        ItemQuery {
            predicate: leaf(vec![bound(Lte, Integer(0))]),
            ..matching(vec![])
        },
        expected(&[
            "min",
            "split",
            "extremes",
            "low",
            "mixed-unsigned",
            "unrelated",
        ]),
    ));
    let mut scoped = cross.clone();
    scoped.scope = reachable(&made.created_items["missing"], ItemQueryDepth::All, false).scope;
    query_filter(&mut scoped)
        .types
        .push("upper-selected".into());
    cases.push((scoped.clone(), expected(&["split", "within", "boundary"])));
    scoped.predicate = ItemPredicate::And {
        predicates: vec![
            scoped.predicate,
            ItemPredicate::Exists {
                relation: "selected".into(),
                direction: ItemRelationDirection::Outgoing,
                edge_predicate: ItemFilter {
                    types: vec!["proof".into()],
                    properties: vec![bound(Eq, Integer(1))],
                }
                .into(),
                target_predicate: Box::new(
                    ItemFilter {
                        types: vec!["other".into()],
                        properties: vec![],
                    }
                    .into(),
                ),
            },
        ],
    };
    cases.push((scoped, expected(&["split", "within"])));
    // Reuse every existing boundary, independent-value witness and Or/Not case
    // through real Shuffle pages, including historical reads after reopen.
    let shuffled: Vec<_> = cases
        .iter()
        .map(|(query, ids)| shuffle_case(query, ids, u64::MAX))
        .collect();
    cases.extend(shuffled);
    for (query, ids) in &cases {
        check_items(&store, &key, &ItemReadPoint::Current, query, ids).await;
    }
    check_views(&store, &key, &ItemReadPoint::Current, &cross, &old_members).await;
    check_views(
        &store,
        &key,
        &ItemReadPoint::Current,
        &matching(vec![bound(Lte, Integer(i64::MIN))]),
        &expected(&["min", "extremes"]),
    )
    .await;
    check_views(
        &store,
        &key,
        &ItemReadPoint::Current,
        &matching(vec![bound(Lt, Integer(i64::MIN))]),
        &[],
    )
    .await;
    let input = store
        .item_retain_current(&key, "integer-upper")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(input.clone());
    let first = store
        .item_query_at(&key, &point, &cross, "", 1)
        .await
        .unwrap();
    assert!(first.has_more);
    assert_eq!(first.entries[0].item.id, old_members[0]);
    let (shuffled_cross, shuffled_old) = shuffle_case(&cross, &old_members, u64::MAX);
    let shuffled_first = store
        .item_query_at(&key, &point, &shuffled_cross, "", 1)
        .await
        .unwrap();
    assert!(shuffled_first.has_more);
    assert_eq!(shuffled_first.entries[0].item.id, shuffled_old[0]);
    let set = |name: &str, value| ItemMutation::SetProperty {
        item: ItemRef::Id(made.created_items[name].clone()),
        key: "ordinal".into(),
        value,
    };
    store
        .item_mutate(
            &key,
            "replace",
            None,
            &[
                set("split", Some(json!([3000]))),
                set("within", None),
                set("missing", Some(json!(1000))),
                set("nested", Some(json!({"inner": [3000]}))),
                ItemMutation::Delete {
                    item: ItemRef::Id(made.created_items["boundary"].clone()),
                },
            ],
        )
        .await
        .unwrap();
    assert!(store.item_state(&key).await.unwrap().change_head > input.version.change_head);
    let current_members = expected(&["extremes", "repeated", "mixed-unsigned", "missing"]);
    check_items(
        &store,
        &key,
        &ItemReadPoint::Current,
        &cross,
        &current_members,
    )
    .await;
    // Same durable-store reopen path as the retained lifecycle fixture. The
    // pinned version is genuinely historical: both values and liveness changed.
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    for (query, ids) in &cases {
        check_items(&store, &key, &point, query, ids).await;
    }
    let (shuffled_current_query, shuffled_current) =
        shuffle_case(&cross, &current_members, u64::MAX);
    check_items(
        &store,
        &key,
        &ItemReadPoint::Current,
        &shuffled_current_query,
        &shuffled_current,
    )
    .await;
    let rest = store
        .item_query_at(&key, &point, &shuffled_cross, &shuffled_first.through, 128)
        .await
        .unwrap();
    assert!(!rest.has_more);
    assert_eq!(
        rest.entries
            .into_iter()
            .map(|entry| entry.item.id)
            .collect::<Vec<_>>(),
        shuffled_old[1..]
    );
    let (other_seed, _) = shuffle_case(&cross, &old_members, 0);
    assert_eq!(
        store
            .item_query_at(&key, &point, &other_seed, &shuffled_first.through, 1)
            .await,
        Err(ItemError::InvalidPage)
    );
    assert_eq!(
        store
            .item_query_at(
                &key,
                &ItemReadPoint::Current,
                &shuffled_cross,
                &shuffled_first.through,
                1
            )
            .await,
        Err(ItemError::InvalidPage)
    );
    check_items(
        &store,
        &key,
        &ItemReadPoint::Current,
        &cross,
        &current_members,
    )
    .await;
    check_views(&store, &key, &point, &cross, &old_members).await;
    check_views(
        &store,
        &key,
        &ItemReadPoint::Current,
        &cross,
        &current_members,
    )
    .await;
    let rest = store
        .item_query_at(&key, &point, &cross, &first.through, 128)
        .await
        .unwrap();
    assert!(!rest.has_more);
    assert_eq!(
        rest.entries
            .into_iter()
            .map(|entry| entry.item.id)
            .collect::<Vec<_>>(),
        old_members[1..]
    );
    // Disabling the index clears current values, but retained admission and both
    // historical projections must still describe the original indexed input.
    store.item_mutate(&key, "disable-index", None, &[ItemMutation::SetProperty {
        item: ItemRef::Id(made.created_items["schema-ordinal"].clone()),
        key: SCHEMA_DEFINITION_PROPERTY.into(),
        value: Some(json!({"name": "ordinal", "value_index": false, "value_type": "any", "cardinality": "one", "ref_types": []})),
    }]).await.unwrap();
    assert_eq!(
        store.item_query(&key, &cross, "", 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "ordinal".into()
        })
    );
    check_items(&store, &key, &point, &cross, &old_members).await;
    check_items(&store, &key, &point, &shuffled_cross, &shuffled_old).await;
    check_views(&store, &key, &point, &cross, &old_members).await;
    store.item_release_retained(&input).await.unwrap();
    assert_eq!(
        store.item_query_at(&key, &point, &cross, "", 1).await,
        Err(ItemError::StaleVersion)
    );
    store.close().await.unwrap();
}

async fn check_complete_range(
    store: &Store,
    key: &ItemSpaceKey,
    point: &ItemReadPoint,
    query: &ItemQuery,
    expected: &[String],
) {
    let scope = ItemSelectionScope {
        selection: ItemSelection::Query {
            query: query.clone(),
        },
        groups: vec![],
        unit_predicate: ItemPredicate::default(),
        generation: "integer-upper-cardinality".into(),
    };
    for mode in [
        DateCountMode::Exact,
        DateCountMode::Threshold { threshold: 4096 },
    ] {
        let want = if mode == DateCountMode::Exact {
            DateCount {
                value: expected.len() as u64,
                exact: true,
            }
        } else {
            DateCount {
                value: (expected.len() as u64).min(4097),
                exact: expected.len() <= 4096,
            }
        };
        assert_eq!(
            store
                .item_selection_count_at(
                    key,
                    point,
                    &ItemSelectionCountRequest {
                        scope: scope.clone(),
                        mode
                    }
                )
                .await
                .unwrap(),
            want
        );
    }
    for (query, expected) in [
        (query.clone(), expected.to_vec()),
        shuffle_case(query, expected, u64::MAX),
    ] {
        let mut actual = Vec::new();
        let mut after = String::new();
        let mut complete = false;
        for _ in 0..=expected.len().div_ceil(128) {
            let page = store
                .item_query_at(key, point, &query, &after, 128)
                .await
                .unwrap();
            assert!(page.entries.len() <= 128);
            if !page.entries.is_empty() {
                assert_ne!(after, page.through);
            }
            actual.extend(page.entries.into_iter().map(|entry| entry.item.id));
            after = page.through;
            if !page.has_more {
                assert_eq!(actual, expected);
                complete = true;
                break;
            }
        }
        assert!(
            complete,
            "bounded range admission truncated or repeated a complete result"
        );
    }
}

async fn cardinality_contract(url: &str) {
    let store = Store::open(url).await.unwrap();
    let key = space("integer-upper-cardinality");
    store
        .item_mutate(&key, "schema", None, &[definition("ordinal", true)])
        .await
        .unwrap();
    let mut ids = Vec::new();
    for start in (0..4100).step_by(512) {
        let end = (start + 512).min(4100);
        let mutations: Vec<_> = (start..end)
            .map(|index| {
                let name = format!("cap-{index}");
                let types = if index % 1000 == 0 {
                    vec!["cap-work", "cap-sparse"]
                } else {
                    vec!["cap-work"]
                };
                create(&name, &name, &types, json!({"ordinal": index}))
            })
            .collect();
        let made = store
            .item_mutate(&key, &format!("create-{start}"), None, &mutations)
            .await
            .unwrap();
        ids.extend((start..end).map(|index| made.created_items[&format!("cap-{index}")].clone()));
    }
    let query = |kind: &str, upper| ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![
                ItemFilter {
                    types: vec![kind.into()],
                    properties: vec![],
                }
                .into(),
                ItemFilter {
                    types: vec![],
                    properties: vec![bound(ItemPropertyOperator::Lte, ItemScalar::Integer(upper))],
                }
                .into(),
            ],
        },
        order: vec![],
    };
    let sorted = |indexes: Vec<usize>| {
        let mut selected: Vec<_> = indexes
            .into_iter()
            .map(|index| ids[index].clone())
            .collect();
        selected.sort();
        selected
    };
    // Both sides of the 4097-row sentinel remain full query results. The final
    // sparse Type is far smaller than its broad range; it must also stay exact.
    for size in [4095, 4096, 4097, 4100] {
        check_complete_range(
            &store,
            &key,
            &ItemReadPoint::Current,
            &query("cap-work", size as i64 - 1),
            &sorted((0..size).collect()),
        )
        .await;
    }
    check_complete_range(
        &store,
        &key,
        &ItemReadPoint::Current,
        &query("cap-sparse", i64::MAX),
        &sorted((0..4100).step_by(1000).collect()),
    )
    .await;
    let retained = store
        .item_retain_current(&key, "upper-boundary")
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "remove-first",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(ids[0].clone()),
                    key: "ordinal".into(),
                    value: None,
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(ids[0].clone()),
                },
            ],
        )
        .await
        .unwrap();
    store.close().await.unwrap();
    let store = Store::open(url).await.unwrap();
    // Current now has 4096 range owners; Retained still has 4097 and uses the
    // other complete arm, including the deleted Item and its original Type.
    check_complete_range(
        &store,
        &key,
        &ItemReadPoint::Current,
        &query("cap-work", 4096),
        &sorted((1..4097).collect()),
    )
    .await;
    check_complete_range(
        &store,
        &key,
        &ItemReadPoint::Retained(retained.clone()),
        &query("cap-work", 4096),
        &sorted((0..4097).collect()),
    )
    .await;
    store.item_release_retained(&retained).await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_integer_upper_membership_and_retained_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("integer-upper.sqlite").display()
    );
    contract(&url).await;
    cardinality_contract(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_integer_upper_membership_and_retained_reopen() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    contract(&url).await;
    cardinality_contract(&url).await;
}
