//! VQ2a behavioral oracles, shared by the real SQLite and PostgreSQL runners.
use super::*;

fn and(predicates: Vec<ItemPredicate>) -> ItemPredicate {
    ItemPredicate::And { predicates }
}
fn or(predicates: Vec<ItemPredicate>) -> ItemPredicate {
    ItemPredicate::Or { predicates }
}
fn not(predicate: ItemPredicate) -> ItemPredicate {
    ItemPredicate::Not {
        predicate: Box::new(predicate),
    }
}
fn typed(name: &str) -> ItemPredicate {
    ItemFilter {
        types: vec![name.into()],
        properties: vec![],
    }
    .into()
}
fn ids(values: &[String]) -> ItemPredicate {
    ItemPredicate::Ids {
        ids: values.to_vec(),
    }
}
fn exists(
    relation: &str,
    direction: ItemRelationDirection,
    edge_predicate: ItemEdgePredicate,
    target: ItemPredicate,
) -> ItemPredicate {
    ItemPredicate::Exists {
        relation: relation.into(),
        direction,
        edge_predicate,
        target_predicate: Box::new(target),
    }
}
fn edge_filter(properties: Vec<ItemPropertyFilter>) -> ItemEdgePredicate {
    ItemFilter {
        types: vec![],
        properties,
    }
    .into()
}
fn assertion(
    name: &str,
    parent: &str,
    child: &str,
    relation: &str,
    properties: Value,
) -> ItemMutation {
    ItemMutation::Link {
        temp_id: name.into(),
        parent: ItemRef::Id(parent.into()),
        child: ItemRef::Id(child.into()),
        relation: relation.into(),
        types: vec!["proof".into()],
        name: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        order: ItemOrderTarget::End,
    }
}
fn scoped(predicate: ItemPredicate) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate,
        order: vec![],
    }
}

pub(super) async fn heterogeneous_contract(store: &Store) {
    use ItemRelationDirection::{Incoming, Outgoing};
    let key = space("composition");
    let works = [
        "good",
        "split",
        "unconfirmed",
        "dead-path",
        "untagged",
        "split-source",
        "alias",
        "child",
        "direct",
    ];
    let mut mutations: Vec<_> = [
        "trove:tag_scope_ref",
        "trove:source_provider",
        "trove:role",
        "trove:time:first_import_ms",
        "trove:confirmed",
    ]
    .into_iter()
    .map(|p| definition(p, true))
    .collect();
    mutations.extend(works.iter().map(|w| create(w, w, &["work"], json!({}))));
    mutations.extend(
        [
            "root",
            "folder",
            "team",
            "person",
            "account",
            "dead-team",
            "dead-account",
            "glasses",
            "child-tag",
            "longhair",
            "male",
            "female",
            "fixture-alias",
            "unconfirmed-alias",
        ]
        .into_iter()
        .map(|n| create(n, n, &["aux"], json!({}))),
    );
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let item = &made.created_items;
    let good_tag = json!({"trove:tag_scope_ref": item["male"], "trove:source_provider": "primary", "trove:role": "subject", "trove:time:first_import_ms": 100});
    let mut edges = vec![
        assertion(
            "member",
            &item["team"],
            &item["account"],
            "member",
            json!({}),
        ),
        assertion(
            "identity",
            &item["person"],
            &item["account"],
            "identity",
            json!({}),
        ),
        assertion(
            "dead-member",
            &item["dead-team"],
            &item["dead-account"],
            "member",
            json!({}),
        ),
        assertion(
            "folder",
            &item["root"],
            &item["folder"],
            "contains",
            json!({}),
        ),
        assertion(
            "contains-cycle",
            &item["good"],
            &item["folder"],
            "contains",
            json!({}),
        ),
        assertion(
            "hierarchy",
            &item["child-tag"],
            &item["glasses"],
            "tag_parent",
            json!({}),
        ),
        assertion(
            "hierarchy-cycle",
            &item["glasses"],
            &item["child-tag"],
            "tag_parent",
            json!({}),
        ),
        assertion(
            "confirmed-alias",
            &item["fixture-alias"],
            &item["glasses"],
            "tag_alias",
            json!({"trove:confirmed":true}),
        ),
        assertion(
            "unconfirmed-alias",
            &item["unconfirmed-alias"],
            &item["glasses"],
            "tag_alias",
            json!({"trove:confirmed":false}),
        ),
    ];
    for name in works {
        edges.push(assertion(
            &format!("contains-{name}"),
            &item["folder"],
            &item[name],
            "contains",
            json!({}),
        ));
        let author = match name {
            "dead-path" => "dead-account",
            "direct" => "person",
            _ => "account",
        };
        edges.push(assertion(
            &format!("author-{name}"),
            &item[author],
            &item[name],
            "authored",
            json!({"trove:role":"author"}),
        ));
        if name != "untagged" {
            let tag = match name {
                "alias" => "fixture-alias",
                "unconfirmed" => "unconfirmed-alias",
                "child" => "child-tag",
                _ => "glasses",
            };
            let mut properties = good_tag.clone();
            if name == "split" {
                properties["trove:tag_scope_ref"] = json!(item["female"]);
            }
            if name == "split-source" {
                properties["trove:source_provider"] = json!("backup");
            }
            edges.push(assertion(
                &format!("tag-{name}"),
                &item[name],
                &item[tag],
                "tagged",
                properties,
            ));
        }
    }
    edges.extend([
        assertion("parallel-good", &item["good"], &item["glasses"], "tagged", good_tag.clone()),
        assertion("multi-parent", &item["root"], &item["good"], "contains", json!({})),
        assertion("male-longhair", &item["split"], &item["longhair"], "tagged", good_tag.clone()),
        assertion("old-primary", &item["split-source"], &item["glasses"], "tagged", json!({"trove:tag_scope_ref":item["male"], "trove:source_provider":"primary", "trove:role":"subject", "trove:time:first_import_ms":1})),
        assertion("missing-scope", &item["untagged"], &item["glasses"], "tagged", json!({"trove:source_provider":"primary","trove:role":"subject","trove:time:first_import_ms":100})),
        assertion("null-scope", &item["untagged"], &item["glasses"], "tagged", json!({"trove:tag_scope_ref":null,"trove:source_provider":"primary","trove:role":"subject","trove:time:first_import_ms":100})),
        ItemMutation::Delete { item: ItemRef::Id(item["dead-team"].clone()) },
    ]);
    let linked = store
        .item_mutate(&key, "edges", None, &edges)
        .await
        .unwrap();
    let author = exists(
        "authored",
        Incoming,
        edge_filter(vec![eq(
            &["trove:role"],
            ItemScalar::String("author".into()),
        )]),
        or(vec![
            exists(
                "member",
                Incoming,
                ItemEdgePredicate::default(),
                ids(&[item["team"].clone(), item["dead-team"].clone()]),
            ),
            exists(
                "identity",
                Incoming,
                ItemEdgePredicate::default(),
                ids(&[item["person"].clone()]),
            ),
            ids(&[item["person"].clone()]),
        ]),
    );
    let target = or(vec![
        ItemPredicate::Scope {
            scope: ItemQueryScope::Reachable {
                root: item["glasses"].clone(),
                relation: "tag_parent".into(),
                direction: Incoming,
                depth: ItemQueryDepth::All,
                include_self: true,
            },
        },
        exists(
            "tag_alias",
            Outgoing,
            edge_filter(vec![eq(&["trove:confirmed"], ItemScalar::Bool(true))]),
            ids(&[item["glasses"].clone()]),
        ),
    ]);
    let tag_conditions = ItemEdgePredicate::And {
        predicates: vec![
            edge_filter(vec![
                eq(
                    &["trove:tag_scope_ref"],
                    ItemScalar::String(item["male"].clone()),
                ),
                eq(
                    &["trove:source_provider"],
                    ItemScalar::String("primary".into()),
                ),
            ]),
            ItemEdgePredicate::Or {
                predicates: vec![
                    edge_filter(vec![eq(
                        &["trove:role"],
                        ItemScalar::String("subject".into()),
                    )]),
                    ItemEdgePredicate::Or { predicates: vec![] },
                ],
            },
            edge_filter(vec![ItemPropertyFilter {
                path: vec!["trove:time:first_import_ms".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(100),
            }]),
            ItemEdgePredicate::Not {
                predicate: Box::new(ItemEdgePredicate::PropertyState {
                    property: "trove:tag_scope_ref".into(),
                    state: ItemPropertyState::Missing,
                }),
            },
        ],
    };
    let selected = and(vec![
        typed("work"),
        author,
        exists("tagged", Outgoing, tag_conditions.clone(), target.clone()),
    ]);
    let q = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: item["root"].clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        predicate: selected,
        order: vec![],
    };
    let expected: Vec<_> = ["good", "alias", "child", "direct"]
        .iter()
        .map(|n| item[*n].clone())
        .collect();
    assert_set(store, &key, &q, expected.clone()).await;
    // The same reachable scope composes as a leaf without inheriting its order.
    let nested_scope = scoped(and(vec![
        q.predicate.clone(),
        ItemPredicate::Scope {
            scope: q.scope.clone(),
        },
    ]));
    assert_set(store, &key, &nested_scope, expected).await;
    for after in [
        "".to_owned(),
        store.item_query(&key, &q, "", 1).await.unwrap().through,
    ] {
        assert!(
            !store
                .item_query_explain(&key, &q, &after, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }
    // Root/Children/Parents membership are sets, but selected scope assertions
    // preserve duplicates and apply every edge condition to that exact row.
    let selected_edges = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: item["good"].clone(),
            relation: "tagged".into(),
        },
        predicate: and(vec![
            ItemPredicate::ScopeEdge {
                predicate: tag_conditions.clone(),
            },
            target,
        ]),
        order: vec![],
    };
    let rows = pages(store, &key, &selected_edges, &[1]).await;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|e| e.item.id == item["glasses"]));
    assert_ne!(
        rows[0].edge.as_ref().unwrap().id,
        rows[1].edge.as_ref().unwrap().id
    );
    let members = scoped(and(vec![
        typed("work"),
        ItemPredicate::Scope {
            scope: ItemQueryScope::Parents {
                child: item["glasses"].clone(),
                relation: "tagged".into(),
            },
        },
    ]));
    assert_set(
        store,
        &key,
        &members,
        [
            "good",
            "split",
            "dead-path",
            "split-source",
            "direct",
            "untagged",
        ]
        .iter()
        .map(|n| item[*n].clone())
        .collect(),
    )
    .await;
    let missing_scope = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: item["untagged"].clone(),
            relation: "tagged".into(),
        },
        predicate: ItemPredicate::ScopeEdge {
            predicate: ItemEdgePredicate::PropertyState {
                property: "trove:tag_scope_ref".into(),
                state: ItemPropertyState::Missing,
            },
        },
        order: vec![],
    };
    let rows = pages(store, &key, &missing_scope, &[1]).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].edge.as_ref().unwrap().id,
        linked.created_edges["missing-scope"]
    );
    let mut null_scope = missing_scope.clone();
    null_scope.predicate = ItemPredicate::ScopeEdge {
        predicate: edge_filter(vec![eq(&["trove:tag_scope_ref"], ItemScalar::Null)]),
    };
    let rows = pages(store, &key, &null_scope, &[1]).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].edge.as_ref().unwrap().id,
        linked.created_edges["null-scope"]
    );
    // Removing a matching assertion changes membership only when its last proof disappears.
    store
        .item_mutate(
            &key,
            "unlink-one",
            None,
            &[ItemMutation::Unlink {
                edge_id: linked.created_edges["parallel-good"].clone(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(pages(store, &key, &selected_edges, &[1]).await.len(), 1);
    store
        .item_mutate(
            &key,
            "unlink-last",
            None,
            &[ItemMutation::Unlink {
                edge_id: linked.created_edges["tag-good"].clone(),
            }],
        )
        .await
        .unwrap();
    assert!(pages(store, &key, &selected_edges, &[1]).await.is_empty());

    store
        .item_mutate(
            &key,
            "delete-intermediate",
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(item["account"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_set(store, &key, &q, vec![item["direct"].clone()]).await;
}

pub(super) async fn boolean_missing_contract(store: &Store) {
    let key = space("boolean-missing");
    let made = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                definition("value", true),
                create("absent", "absent", &["state"], json!({})),
                create("null", "null", &["state"], json!({"value":null})),
                create("unknown", "unknown", &["state"], json!({"value":"unknown"})),
                create("known", "known", &["state"], json!({"value":7})),
                create("empty", "empty", &["state"], json!({"value":{}})),
            ],
        )
        .await
        .unwrap();
    let equal = |value| {
        ItemPredicate::from(ItemFilter {
            types: vec![],
            properties: vec![eq(&["value"], value)],
        })
    };
    for (predicate, names) in [
        (
            and(vec![]),
            vec!["absent", "null", "unknown", "known", "empty"],
        ),
        (or(vec![]), vec![]),
        (not(and(vec![])), vec![]),
        (
            not(or(vec![])),
            vec!["absent", "null", "unknown", "known", "empty"],
        ),
        (equal(ItemScalar::Null), vec!["null"]),
        (
            not(equal(ItemScalar::Null)),
            vec!["absent", "unknown", "known", "empty"],
        ),
        (equal(ItemScalar::String("unknown".into())), vec!["unknown"]),
        (
            ItemPredicate::PropertyState {
                property: "value".into(),
                state: ItemPropertyState::Missing,
            },
            vec!["absent"],
        ),
        (
            ItemPredicate::PropertyState {
                property: "value".into(),
                state: ItemPropertyState::Present,
            },
            vec!["null", "unknown", "known", "empty"],
        ),
        (
            or(vec![equal(ItemScalar::Null), equal(ItemScalar::Integer(7))]),
            vec!["null", "known"],
        ),
        (ids(&[]), vec![]),
    ] {
        let q = scoped(and(vec![typed("state"), predicate]));
        assert_set(
            store,
            &key,
            &q,
            names
                .iter()
                .map(|n| made.created_items[*n].clone())
                .collect(),
        )
        .await;
    }
    // Presence requires no scalar index. Even an unreachable boolean branch
    // must still fail admission for an unindexed scalar path.
    let missing = scoped(ItemPredicate::PropertyState {
        property: "unregistered".into(),
        state: ItemPropertyState::Missing,
    });
    assert!(!pages(store, &key, &missing, &[128]).await.is_empty());
    let unindexed = scoped(or(vec![
        and(vec![]),
        ItemFilter {
            types: vec![],
            properties: vec![eq(&["unregistered"], ItemScalar::Null)],
        }
        .into(),
    ]));
    assert_eq!(
        store.item_query(&key, &unindexed, "", 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "unregistered".into()
        })
    );
    guarded_conjunction_contract(store, &key, &made.created_items).await;
}

async fn guarded_conjunction_contract(
    store: &Store,
    key: &ItemSpaceKey,
    item: &std::collections::BTreeMap<String, String>,
) {
    use sea_orm::ConnectionTrait;
    let mut mutations = Vec::new();
    for name in ["known", "null", "unknown", "known"] {
        mutations.push(assertion(
            &format!("guard-{}", mutations.len()),
            &item[name],
            &item["known"],
            "guard",
            json!({}),
        ));
    }
    store
        .item_mutate(key, "guard-evidence", None, &mutations)
        .await
        .unwrap();
    let range: ItemPredicate = ItemFilter {
        types: vec![],
        properties: vec![ItemPropertyFilter {
            path: vec!["value".into()],
            operator: ItemPropertyOperator::Gte,
            value: ItemScalar::Integer(0),
        }],
    }
    .into();
    let has = |mode| {
        ItemPredicate::from(clause(
            "guard",
            ItemRelationDirection::Outgoing,
            vec![item["known"].clone(); 2],
            mode,
        ))
    };
    let any = has(ItemRelationMatch::Any);
    for (predicate, names) in [
        (
            and(vec![
                and(vec![range.clone()]),
                or(vec![any.clone(), ids(&[item["absent"].clone()])]),
            ]),
            vec!["known"],
        ),
        // A local condition inside an alternative is not required by the OR.
        (
            or(vec![
                and(vec![range.clone(), any.clone()]),
                ids(&[item["absent"].clone()]),
            ]),
            vec!["known", "absent"],
        ),
        (
            not(and(vec![range.clone(), any.clone()])),
            vec!["absent", "null", "unknown", "empty"],
        ),
        (
            and(vec![range.clone(), has(ItemRelationMatch::None)]),
            vec![],
        ),
        (
            and(vec![range.clone(), has(ItemRelationMatch::All)]),
            vec!["known"],
        ),
        (
            not(and(vec![
                ItemPredicate::PropertyState {
                    property: "value".into(),
                    state: ItemPropertyState::Missing,
                },
                any.clone(),
            ])),
            vec!["absent", "null", "unknown", "known", "empty"],
        ),
    ] {
        let q = scoped(and(vec![typed("state"), predicate]));
        assert_set(
            store,
            key,
            &q,
            names.iter().map(|name| item[*name].clone()).collect(),
        )
        .await;
    }
    // No required relation driver: the plan must check owner-local constraints
    // before entering the OR's adjacency, for both first and resumed pages.
    let mut q = scoped(and(vec![
        typed("state"),
        range,
        or(vec![any, ids(&[item["absent"].clone()])]),
    ]));
    q.order = vec![
        ItemQueryOrder::Time {
            path: vec!["value".into()],
            direction: ItemSortDirection::Desc,
        },
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        },
    ];
    assert_eq!(
        nodes(store, key, &q, &[1]).await,
        vec![item["known"].clone()]
    );
    let first = store.item_query(key, &q, "", 1).await.unwrap();
    for after in ["", first.through.as_str()] {
        let plan = store.item_query_explain(key, &q, after, 1).await.unwrap();
        assert!(!plan.is_empty());
        if store.connection().get_database_backend() == sea_orm::DbBackend::Sqlite {
            let owner_type = sqlite_plan_position(&plan, "SEARCH", "ft", "local guard");
            let owner_value = sqlite_plan_position(&plan, "SEARCH", "fp", "local guard");
            let adjacency = sqlite_plan_position(&plan, "SEARCH", "re", "guarded residual");
            assert!(
                owner_type < adjacency && owner_value < adjacency,
                "{plan:#?}"
            );
            for index in [owner_type, owner_value] {
                assert!(plan[index].contains("owner_id=?"), "{plan:#?}");
            }
        }
    }
}

pub(super) async fn multi_order_contract(store: &Store) {
    let key = space("multi-order");
    let source = [
        ("a", "same", Some(i64::MAX), Some(2)),
        ("b", "same", Some(i64::MAX), Some(1)),
        ("c", "same", None, Some(1)),
        ("d", "same", Some(i64::MIN), None),
        ("e", "other", Some(0), Some(1)),
        ("f", "same", None, None),
        ("g", "same", Some(i64::MAX), Some(1)),
    ];
    let mut mutations = vec![definition("at", true), definition("second", true)];
    mutations.extend(source.iter().map(|(name, title, at, second)| {
        create(name, title, &["ordered"], json!({"at":at,"second":second}))
    }));
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
        for seed in [0, u64::MAX] {
            let q = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: typed("ordered"),
                order: vec![
                    ItemQueryOrder::Title {
                        direction: ItemSortDirection::Asc,
                    },
                    ItemQueryOrder::Time {
                        path: vec!["at".into()],
                        direction,
                    },
                    ItemQueryOrder::Time {
                        path: vec!["second".into()],
                        direction: ItemSortDirection::Desc,
                    },
                    ItemQueryOrder::Shuffle { seed },
                ],
            };
            let compare = |a: Option<i64>, b: Option<i64>, direction| match (a, b) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) => {
                    if direction == ItemSortDirection::Asc {
                        a.cmp(&b)
                    } else {
                        b.cmp(&a)
                    }
                }
            };
            let mut expected = source.to_vec();
            expected.sort_by(|a, b| {
                a.1.as_bytes()
                    .cmp(b.1.as_bytes())
                    .then_with(|| compare(a.2, b.2, direction))
                    .then_with(|| compare(a.3, b.3, ItemSortDirection::Desc))
                    .then_with(|| {
                        Md5::digest(format!(
                            "weft-item-shuffle-v1:{seed:016x}:{}",
                            made.created_items[a.0]
                        ))
                        .cmp(&Md5::digest(format!(
                            "weft-item-shuffle-v1:{seed:016x}:{}",
                            made.created_items[b.0]
                        )))
                    })
                    .then_with(|| made.created_items[a.0].cmp(&made.created_items[b.0]))
            });
            let expected: Vec<_> = expected
                .iter()
                .map(|row| made.created_items[row.0].clone())
                .collect();
            assert_eq!(nodes(store, &key, &q, &[1, 2, 3]).await, expected);
            assert_eq!(nodes(store, &key, &q, &[128]).await, expected);
            let first = store.item_query(&key, &q, "", 1).await.unwrap();
            let cursor: Value = serde_json::from_str(&first.through).unwrap();
            assert_eq!(cursor["version"], 3);
            assert_eq!(cursor["keys"].as_array().unwrap().len(), 4);
            let mut changed = q.clone();
            changed.order.swap(0, 1);
            assert_eq!(
                store.item_query(&key, &changed, &first.through, 1).await,
                Err(ItemError::InvalidPage)
            );
            let mut old = cursor.clone();
            old["version"] = json!(2);
            assert_eq!(
                store.item_query(&key, &q, &old.to_string(), 1).await,
                Err(ItemError::InvalidPage)
            );
            let mut incomplete = cursor;
            incomplete["keys"].as_array_mut().unwrap().pop();
            assert_eq!(
                store.item_query(&key, &q, &incomplete.to_string(), 1).await,
                Err(ItemError::InvalidPage)
            );
            assert!(
                !store
                    .item_query_explain(&key, &q, &first.through, 1)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }
    // Equal final user keys use stable Item identity, never arrival order.
    let q = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: typed("ordered"),
        order: vec![
            ItemQueryOrder::Title {
                direction: ItemSortDirection::Asc,
            },
            ItemQueryOrder::Time {
                path: vec!["at".into()],
                direction: ItemSortDirection::Desc,
            },
        ],
    };
    let mut expected = source.to_vec();
    expected.sort_by(|a, b| {
        a.1.as_bytes()
            .cmp(b.1.as_bytes())
            .then_with(|| match (a.2, b.2) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) => b.cmp(&a),
            })
            .then_with(|| made.created_items[a.0].cmp(&made.created_items[b.0]))
    });
    assert_eq!(
        nodes(store, &key, &q, &[1]).await,
        expected
            .iter()
            .map(|row| made.created_items[row.0].clone())
            .collect::<Vec<_>>()
    );
    // Reordered conjunctions share cursor identity.
    let q = scoped(and(vec![typed("ordered"), not(or(vec![]))]));
    let first = store.item_query(&key, &q, "", 1).await.unwrap();
    let mut same = q.clone();
    if let ItemPredicate::And { predicates } = &mut same.predicate {
        predicates.reverse();
    }
    assert_eq!(
        store
            .item_query(&key, &same, &first.through, 128)
            .await
            .unwrap()
            .entries
            .len(),
        6
    );
}

#[test]
fn raw_composition_budgets_and_canonical_json() {
    let mut q = scoped(and(vec![]));
    for _ in 0..7 {
        q.predicate = not(q.predicate);
    }
    assert!(q.normalized().is_ok());
    q.predicate = not(q.predicate);
    assert_eq!(q.normalized(), Err(ItemError::InvalidPage));
    q = scoped(and(vec![or(vec![]); 255]));
    assert!(q.normalized().is_ok());
    q = scoped(and(vec![or(vec![]); 256]));
    assert_eq!(q.normalized(), Err(ItemError::InvalidPage));
    q = scoped(ids(&vec![uuid::Uuid::new_v4().to_string(); 129]));
    assert_eq!(q.normalized(), Err(ItemError::InvalidPage));
    q = scoped(typed("work"));
    q.order = vec![
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        },
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Desc,
        },
    ];
    assert_eq!(q.normalized(), Err(ItemError::InvalidPage));
    q.order = (0..5)
        .map(|i| ItemQueryOrder::Time {
            path: vec![format!("time-{i}")],
            direction: ItemSortDirection::Asc,
        })
        .collect();
    assert_eq!(q.normalized(), Err(ItemError::InvalidPage));
    q.order = vec![];
    for field in ["filter", "relations", "edge_filter"] {
        let mut value = json!(q);
        value[field] = json!([]);
        assert!(serde_json::from_value::<ItemQuery>(value).is_err());
    }
    let mut old = json!(q);
    old["order"] = json!({"kind":"scope_default"});
    assert!(serde_json::from_value::<ItemQuery>(old).is_err());
    let invalid = scoped(exists(
        "relation",
        ItemRelationDirection::Outgoing,
        ItemEdgePredicate::default(),
        ItemPredicate::ScopeEdge {
            predicate: ItemEdgePredicate::default(),
        },
    ));
    assert_eq!(invalid.normalized(), Err(ItemError::InvalidPage));
}

pub(super) async fn ordered_candidate_plans(store: &Store) {
    let key = space("ordered-candidate");
    let mut mutations = vec![definition("nested", true), definition("published", true)];
    for index in 0..24 {
        mutations.push(create(
            &format!("n{index}"),
            &format!("n{index:02}"),
            if index % 2 == 0 {
                &["WORK", "selected"]
            } else {
                &["WORK"]
            },
            json!({"nested":{"rank":if index<20 {3} else {4}},"published":index%5}),
        ));
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let equal = ItemPredicate::from(ItemFilter {
        types: vec![],
        properties: vec![eq(&["nested", "rank"], ItemScalar::Unsigned(3))],
    });
    let seed = u64::MAX;
    for order in [
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        },
        ItemQueryOrder::Time {
            path: vec!["published".into()],
            direction: ItemSortDirection::Asc,
        },
        ItemQueryOrder::Shuffle { seed },
    ] {
        // Equality is a separate mandatory nested conjunction, after type leaves.
        let q = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: and(vec![
                typed("WORK"),
                typed("selected"),
                and(vec![equal.clone()]),
            ]),
            order: vec![order.clone()],
        };
        let mut expected: Vec<usize> = (0..20).step_by(2).collect();
        expected.sort_by(|a, b| {
            let id = |i| &made.created_items[&format!("n{i}")];
            let cmp = match &order {
                ItemQueryOrder::Title { .. } => a.cmp(b),
                ItemQueryOrder::Time { .. } => (a % 5).cmp(&(b % 5)),
                ItemQueryOrder::Shuffle { seed } => {
                    Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{}", id(a))).cmp(
                        &Md5::digest(format!("weft-item-shuffle-v1:{seed:016x}:{}", id(b))),
                    )
                }
            };
            cmp.then_with(|| id(a).cmp(id(b)))
        });
        assert_eq!(
            nodes(store, &key, &q, &[1, 3, 2]).await,
            expected
                .iter()
                .map(|i| made.created_items[&format!("n{i}")].clone())
                .collect::<Vec<_>>()
        );
        let first = store.item_query(&key, &q, "", 1).await.unwrap();
        for after in ["", first.through.as_str()] {
            let plan = store.item_query_explain(&key, &q, after, 1).await.unwrap();
            // Twenty exact matches are below the bounded threshold, so Title
            // now deliberately uses the same equality driver as Time/Shuffle.
            let candidate = sqlite_plan_position(&plan, "SEARCH", "candidate", "ordered equality");
            for bound in [
                "app_id=?",
                "workspace_id=?",
                "path_key=?",
                "value_kind=?",
                "value_hash=?",
                "owner_kind=?",
            ] {
                assert!(
                    plan[candidate].contains(bound),
                    "candidate must bind {bound}: {plan:?}"
                );
            }
            assert!(
                plan[candidate].contains("weft_item_property_lookup"),
                "{plan:?}"
            );
            let item = sqlite_plan_position(&plan, "SEARCH", "i", "ordered equality");
            assert!(
                candidate < item && plan[item].contains("item_id=?"),
                "candidate -> exact Item lookup required: {plan:?}"
            );
            for line in plan.iter().filter(|line| line.contains("SEARCH ft ")) {
                for bound in [
                    "app_id=?",
                    "workspace_id=?",
                    "owner_kind=?",
                    "owner_id=?",
                    "type_id=?",
                ] {
                    assert!(
                        line.contains(bound),
                        "type probe must bind {bound}: {plan:?}"
                    );
                }
            }
            assert!(
                !plan.iter().any(|line| line.contains("SEARCH fp ")),
                "the driving equality must not be probed again: {plan:?}"
            );
        }
    }
    // A candidate chosen from below OR/NOT would discard valid rows. Exercise
    // Time/Shuffle, where a mandatory equality WOULD otherwise be a driver.
    for (predicate, expected_indexes) in [
        (
            or(vec![equal.clone(), not(equal.clone())]),
            (0..24).collect::<Vec<_>>(),
        ),
        (not(equal.clone()), (20..24).collect()),
        (not(not(typed("WORK"))), (0..24).collect()),
    ] {
        for order in [
            ItemQueryOrder::Time {
                path: vec!["published".into()],
                direction: ItemSortDirection::Asc,
            },
            ItemQueryOrder::Shuffle { seed },
        ] {
            let q = ItemQuery {
                scope: ItemQueryScope::All,
                predicate: and(vec![typed("WORK"), predicate.clone()]),
                order: vec![order],
            };
            assert_eq!(
                nodes(store, &key, &q, &[1, 2])
                    .await
                    .into_iter()
                    .collect::<BTreeSet<_>>(),
                expected_indexes
                    .iter()
                    .map(|i| made.created_items[&format!("n{i}")].clone())
                    .collect()
            );
            let plan = store.item_query_explain(&key, &q, "", 1).await.unwrap();
            assert!(
                !plan.iter().any(|line| line.contains("candidate")),
                "nonmandatory equality/type must not drive ordered query: {plan:?}"
            );
        }
    }
}

/// Shared real-Store coverage for the ordered-prefix proof, including its
/// complete-plan path. The oracle is fixture data, never query output.
pub(super) async fn ordered_prefix_contract(store: &Store) {
    use ItemRelationDirection::{Incoming, Outgoing};
    use ItemRelationMatch::{All, Any, None as NoTargets};
    use sea_orm::ConnectionTrait;

    let key = space("ordered-prefix");
    let good = [
        ("a", Some(i64::MAX)),
        ("b", Some(i64::MAX)),
        ("c", Some(-1)),
        ("d", Some(i64::MIN)),
        ("missing", None),
        ("invalid", None),
    ];
    let bad = [
        "split",
        "banned",
        "not-all",
        "dead-path",
        "dead-target",
        "deleted",
    ];
    let mut mutations: Vec<_> = ["at", "source", "role", "confirmed", "scope"]
        .into_iter()
        .map(|name| definition(name, true))
        .collect();
    for name in [
        "root",
        "folder",
        "dead",
        "author",
        "other-author",
        "dead-author",
        "tag-a",
        "tag-b",
        "excluded",
    ] {
        mutations.push(create(name, name, &["aux"], json!({})));
    }
    for (name, time) in good {
        let value = if name == "invalid" {
            json!({"at":[null,"invalid",u64::MAX]})
        } else if name == "missing" {
            json!({})
        } else {
            json!({"at":time})
        };
        mutations.push(create(name, "tied", &["prefix-work"], value));
    }
    for name in bad {
        mutations.push(create(name, "before", &["prefix-work"], json!({"at":0})));
    }
    let made = store
        .item_mutate(&key, "seed", None, &mutations)
        .await
        .unwrap();
    let item = &made.created_items;
    let evidence = json!({"source":"primary","role":"creator","confirmed":true,"scope":"chosen"});
    let mut edges = vec![
        assertion(
            "folder",
            &item["root"],
            &item["folder"],
            "contains",
            json!({}),
        ),
        assertion(
            "cycle",
            &item["folder"],
            &item["root"],
            "contains",
            json!({}),
        ),
        assertion("dead", &item["root"], &item["dead"], "contains", json!({})),
    ];
    for name in good.iter().map(|row| row.0).chain(bad) {
        edges.push(assertion(
            &format!("path-{name}"),
            &item[if name == "dead-path" {
                "dead"
            } else {
                "folder"
            }],
            &item[name],
            "contains",
            json!({}),
        ));
        let author = match name {
            "dead-target" => "dead-author",
            "b" => "other-author",
            _ => "author",
        };
        let value = if name == "split" {
            json!({"source":"primary","role":"wrong","confirmed":true,"scope":"chosen"})
        } else {
            evidence.clone()
        };
        edges.push(assertion(
            &format!("author-{name}"),
            &item[author],
            &item[name],
            "authored",
            value,
        ));
        for tag in ["tag-a", "tag-b"] {
            if name != "not-all" || tag != "tag-b" {
                edges.push(assertion(
                    &format!("{tag}-{name}"),
                    &item[name],
                    &item[tag],
                    "tagged",
                    evidence.clone(),
                ));
            }
        }
        // An unconfirmed parallel assertion must not satisfy None's evidence.
        let excluded = if name == "banned" {
            evidence.clone()
        } else {
            json!({"source":"primary","role":"creator","confirmed":false,"scope":"chosen"})
        };
        edges.push(assertion(
            &format!("exclude-{name}"),
            &item[name],
            &item["excluded"],
            "tagged",
            excluded,
        ));
    }
    edges.extend([
        assertion(
            "split-role",
            &item["author"],
            &item["split"],
            "authored",
            json!({"source":"backup","role":"creator","confirmed":true,"scope":"chosen"}),
        ),
        assertion(
            "duplicate-tag",
            &item["a"],
            &item["tag-a"],
            "tagged",
            evidence,
        ),
        assertion(
            "duplicate-path",
            &item["folder"],
            &item["a"],
            "contains",
            json!({}),
        ),
    ]);
    edges.extend(
        ["dead", "dead-author", "deleted"].map(|name| ItemMutation::Delete {
            item: ItemRef::Id(item[name].clone()),
        }),
    );
    store
        .item_mutate(&key, "edges", None, &edges)
        .await
        .unwrap();
    let edge = edge_filter(vec![
        eq(&["source"], ItemScalar::String("primary".into())),
        eq(&["role"], ItemScalar::String("creator".into())),
        eq(&["confirmed"], ItemScalar::Bool(true)),
        eq(&["scope"], ItemScalar::String("chosen".into())),
    ]);
    let relation = |name: &str, direction, names: &[&str], mode| {
        let mut value = clause(
            name,
            direction,
            names.iter().map(|name| item[*name].clone()).collect(),
            mode,
        );
        value.edge_predicate = edge.clone();
        ItemPredicate::from(value)
    };
    let mut q = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: item["root"].clone(),
            relation: "contains".into(),
            direction: Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        // The alternative deliberately prevents a relation candidate. It also
        // checks that prefix narrowing never lifts local leaves through OR/NOT.
        predicate: and(vec![
            typed("prefix-work"),
            or(vec![
                and(vec![
                    relation(
                        "authored",
                        Incoming,
                        &["author", "other-author", "dead-author", "author"],
                        Any,
                    ),
                    relation("tagged", Outgoing, &["tag-a", "tag-b", "tag-a"], All),
                    relation("tagged", Outgoing, &["excluded"], NoTargets),
                ]),
                and(vec![typed("never"), not(typed("prefix-work"))]),
            ]),
        ]),
        order: vec![],
    };
    for time_order in [false, true] {
        for direction in [ItemSortDirection::Asc, ItemSortDirection::Desc] {
            q.order = vec![if time_order {
                ItemQueryOrder::Time {
                    path: vec!["at".into()],
                    direction,
                }
            } else {
                ItemQueryOrder::Title { direction }
            }];
            let mut expected = good.to_vec();
            expected.sort_by(|a, b| {
                let order = if time_order {
                    match (a.1, b.1) {
                        (None, None) => std::cmp::Ordering::Equal,
                        (None, Some(_)) => std::cmp::Ordering::Greater,
                        (Some(_), None) => std::cmp::Ordering::Less,
                        (Some(a), Some(b)) => {
                            if direction == ItemSortDirection::Asc {
                                a.cmp(&b)
                            } else {
                                b.cmp(&a)
                            }
                        }
                    }
                } else {
                    std::cmp::Ordering::Equal
                };
                order.then_with(|| item[a.0].cmp(&item[b.0]))
            });
            let mut after = String::new();
            for (index, row) in expected.iter().enumerate() {
                let plan = store.item_query_explain(&key, &q, &after, 1).await.unwrap();
                let missing_cursor = time_order && index > 0 && expected[index - 1].1.is_none();
                let remaining = expected[index..]
                    .iter()
                    .filter(|row| !time_order || row.1.is_some())
                    .count();
                let selected = !missing_cursor && remaining >= 2;
                assert_eq!(
                    plan.iter()
                        .any(|line| line.starts_with("WEFT PLAN: ordered prefix selected")),
                    selected,
                    "{plan:#?}"
                );
                assert_eq!(
                    plan.iter()
                        .any(|line| line.starts_with("WEFT PLAN: ordered prefix insufficient")),
                    !missing_cursor && !selected,
                    "{plan:#?}"
                );
                if selected
                    && store.connection().get_database_backend() == sea_orm::DbBackend::Sqlite
                {
                    assert!(
                        plan.iter().any(|line| line == "MATERIALIZE ordered_prefix"),
                        "{plan:#?}"
                    );
                    assert!(
                        !plan.iter().any(|line| line == "MATERIALIZE reachable"),
                        "{plan:#?}"
                    );
                    assert!(
                        plan.iter()
                            .any(|line| line.contains("CO-ROUTINE reachable")),
                        "{plan:#?}"
                    );
                    let driver_index = plan
                        .iter()
                        .position(|line| {
                            line.contains(if time_order {
                                "weft_item_time_order"
                            } else {
                                "weft_item_title"
                            })
                        })
                        .unwrap_or_else(|| panic!("{plan:#?}"));
                    let driver = &plan[driver_index];
                    for bound in ["app_id=?", "workspace_id=?"] {
                        assert!(driver.contains(bound), "{plan:#?}");
                    }
                    if time_order {
                        for bound in ["owner_kind=?", "path_key=?"] {
                            assert!(driver.contains(bound), "{plan:#?}");
                        }
                        assert!(
                            !plan
                                .iter()
                                .any(|line| line.contains("time_order_0")
                                    || line.contains("LEFT-JOIN")),
                            "{plan:#?}"
                        );
                    } else {
                        assert!(driver.contains("alive=?"), "{plan:#?}");
                    }
                    let bounded_owner = plan
                        .iter()
                        .position(|line| line == "SCAN i")
                        .unwrap_or_else(|| panic!("{plan:#?}"));
                    assert!(driver_index < bounded_owner, "{plan:#?}");
                    if time_order {
                        let point = sqlite_plan_position(
                            &plan[driver_index + 1..bounded_owner],
                            "SEARCH",
                            "i",
                            "time prefix Item lookup before materialization",
                        ) + driver_index
                            + 1;
                        assert!(plan[point].contains("item_id=?"), "{plan:#?}");
                    }
                    // Full matching reads the bounded listing rows directly.
                    // No independent Item lookup may move ahead of the cap.
                    assert!(
                        !plan[bounded_owner + 1..]
                            .iter()
                            .any(|line| line.starts_with("SEARCH i ")),
                        "{plan:#?}"
                    );
                }
                if selected
                    && store.connection().get_database_backend() == sea_orm::DbBackend::Postgres
                {
                    assert!(
                        plan.iter()
                            .any(|line| line.contains("CTE Scan on ordered_prefix i")),
                        "{plan:#?}"
                    );
                }
                let page = store.item_query(&key, &q, &after, 1).await.unwrap();
                assert_eq!(
                    page.entries
                        .iter()
                        .map(|entry| entry.item.id.clone())
                        .collect::<Vec<_>>(),
                    vec![item[row.0].clone()]
                );
                assert_eq!(page.has_more, index + 1 < expected.len());
                let cursor: Value = serde_json::from_str(&page.through).unwrap();
                assert_eq!(cursor["version"], 3);
                assert_eq!(cursor["keys"].as_array().unwrap().len(), 1);
                after = page.through;
            }
            let tail = store.item_query(&key, &q, &after, 1).await.unwrap();
            assert!(tail.entries.is_empty() && !tail.has_more);
            assert_eq!(tail.through, after);
            assert_eq!(
                nodes(store, &key, &q, &[2, 128]).await,
                expected
                    .iter()
                    .map(|row| item[row.0].clone())
                    .collect::<Vec<_>>()
            );
        }
    }
    // An AND-local filter inside an alternative is not a mandatory condition.
    q.predicate = and(vec![
        typed("prefix-work"),
        or(vec![
            typed("never"),
            ids(&[item["a"].clone(), item["b"].clone()]),
        ]),
    ]);
    q.order = vec![ItemQueryOrder::Title {
        direction: ItemSortDirection::Asc,
    }];
    let mut expected = vec![item["a"].clone(), item["b"].clone()];
    expected.sort();
    assert_eq!(nodes(store, &key, &q, &[1]).await, expected);
    // Both directions, finite depth, include_self and an active cycle use the
    // same complete scope predicate in the proof and the selected page.
    q.predicate = ids(&[item["root"].clone(), item["folder"].clone()]);
    for direction in [Outgoing, Incoming] {
        for include_self in [false, true] {
            q.scope = ItemQueryScope::Reachable {
                root: item["root"].clone(),
                relation: "contains".into(),
                direction,
                depth: ItemQueryDepth::UpTo { hops: 1 },
                include_self,
            };
            let mut expected = vec![item["folder"].clone()];
            if include_self {
                expected.push(item["root"].clone());
            }
            expected.sort_by(|a, b| {
                if a == b {
                    std::cmp::Ordering::Equal
                } else if a == &item["folder"] {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            });
            assert_eq!(nodes(store, &key, &q, &[1]).await, expected);
        }
    }
    // Admission visits even an unused alternative's same-edge property before
    // executing a prefix proof, just as it does for the complete query.
    q.predicate = and(vec![
        typed("prefix-work"),
        or(vec![
            ids(&[item["a"].clone(), item["b"].clone()]),
            exists(
                "authored",
                Incoming,
                edge_filter(vec![eq(&["unindexed-prefix-edge"], ItemScalar::Bool(true))]),
                typed("aux"),
            ),
        ]),
    ]);
    let error = ItemError::PropertyNotIndexed {
        property: "unindexed-prefix-edge".into(),
    };
    assert_eq!(store.item_query(&key, &q, "", 1).await, Err(error.clone()));
    assert_eq!(store.item_query_explain(&key, &q, "", 1).await, Err(error));
    ordered_prefix_cap_contract(store).await;
}

async fn ordered_prefix_cap_contract(store: &Store) {
    let key = space("ordered-prefix-cap");
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                definition("at", true),
                create("root", "root", &["aux"], json!({})),
                create("tail-a", "tail-a", &["cap"], json!({"at":-1})),
                create("tail-b", "tail-b", &["cap"], json!({"at":-2})),
                create("tail-c", "tail-c", &["cap"], json!({"at":-3})),
                link("a", "root", "tail-a", "contains", json!({})),
                link("b", "root", "tail-b", "contains", json!({})),
                link("c", "root", "tail-c", "contains", json!({})),
            ],
        )
        .await
        .unwrap();
    // Every prefix candidate is outside scope. Qualifiers strictly after the
    // 4096 boundary must still appear; the candidate cap is not a page limit.
    for batch in 0..32 {
        let mutations: Vec<_> = (0..128)
            .map(|index| {
                create(
                    &format!("padding-{}", batch * 128 + index),
                    "before",
                    &["cap"],
                    json!({"at":100}),
                )
            })
            .collect();
        store
            .item_mutate(&key, &format!("padding-{batch}"), None, &mutations)
            .await
            .unwrap();
    }
    let mut q = ItemQuery {
        scope: ItemQueryScope::Reachable {
            root: seed.created_items["root"].clone(),
            relation: "contains".into(),
            direction: ItemRelationDirection::Outgoing,
            depth: ItemQueryDepth::All,
            include_self: false,
        },
        predicate: typed("cap"),
        order: vec![],
    };
    for order in [
        ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        },
        ItemQueryOrder::Time {
            path: vec!["at".into()],
            direction: ItemSortDirection::Desc,
        },
    ] {
        q.order = vec![order];
        let plan = store.item_query_explain(&key, &q, "", 1).await.unwrap();
        assert!(
            plan.iter()
                .any(|line| line.starts_with("WEFT PLAN: ordered prefix insufficient")),
            "{plan:#?}"
        );
        assert_eq!(
            nodes(store, &key, &q, &[1]).await,
            ["tail-a", "tail-b", "tail-c"].map(|name| seed.created_items[name].clone())
        );
    }

    // Restrict local candidates to three full summaries.
    // Exercise a full prefix page and the exact-limit canonical fallback with
    // complete summaries; the lookahead row must remain on the next page.
    let expected: Vec<_> = ["tail-a", "tail-b", "tail-c"]
        .map(|name| seed.created_items[name].clone())
        .into();
    q.predicate = ids(&expected);
    q.order = vec![ItemQueryOrder::Time {
        path: vec!["at".into()],
        direction: ItemSortDirection::Desc,
    }];
    let summaries: Vec<_> = ["tail-a", "tail-b", "tail-c"]
        .map(|name| ItemEntry {
            item: ItemSummary {
                id: seed.created_items[name].clone(),
                kind: ItemContentKind::Metadata,
                types: vec!["cap".into()],
                title: name.into(),
                file: None,
                alive: true,
            },
            edge: None,
        })
        .into();
    for limit in [2, 3] {
        let plan = store.item_query_explain(&key, &q, "", limit).await.unwrap();
        let decision = if limit == 2 {
            "WEFT PLAN: ordered prefix selected"
        } else {
            "WEFT PLAN: ordered prefix insufficient"
        };
        assert!(
            plan.iter().any(|line| line.starts_with(decision)),
            "{plan:#?}"
        );
        let page = store.item_query(&key, &q, "", limit).await.unwrap();
        assert_eq!(page.entries, summaries[..limit as usize]);
        assert_eq!(page.has_more, limit == 2);
        let next = store
            .item_query(&key, &q, &page.through, 128)
            .await
            .unwrap();
        assert_eq!(next.entries, summaries[limit as usize..]);
        assert!(!next.has_more);
        if next.entries.is_empty() {
            assert_eq!(next.through, page.through);
        }
    }
}
