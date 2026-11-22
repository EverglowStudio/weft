//! Combined query contracts use real storage; no source-specific fields or plans.
#![cfg(not(target_arch = "wasm32"))]
use serde_json::{Value, json};
use std::collections::BTreeSet;
use weft_storage::{Store, items::*};

fn create(name: &str, kinds: &[&str], value: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: kinds.iter().map(|kind| (*kind).into()).collect(),
        title: name.into(),
        properties: serde_json::from_value(value).unwrap(),
        file: None,
    }
}
fn index(name: &str) -> ItemMutation {
    create(
        &format!("index-{name}"),
        &[PROPERTY_SCHEMA_TYPE],
        json!({"definition":ItemPropertyDefinition {
            name:name.into(),value_index:true,value_type:ItemSchemaValueType::Any,cardinality:ItemSchemaCardinality::One,ref_types:vec![],
        }}),
    )
}
fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "combined-query-contract".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    }
}
fn request() -> ItemQueryPageRequest {
    ItemQueryPageRequest {
        query: ItemQuery {
            scope: ItemQueryScope::All,
            predicate: ItemFilter {
                types: vec!["work".into()],
                properties: vec![
                    ItemPropertyFilter {
                        path: vec!["kind".into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String("selected".into()),
                    },
                    ItemPropertyFilter {
                        path: vec!["rank".into()],
                        operator: ItemPropertyOperator::Gte,
                        value: ItemScalar::Integer(60),
                    },
                ],
            }
            .into(),
            order: vec![ItemQueryOrder::Shuffle { seed: 26819649 }],
        },
        after: String::new(),
        limit: 2,
        paths: vec![
            vec!["rank".into()],
            vec!["object".into(), "null".into()],
            vec!["missing".into()],
            vec!["rank".into()],
        ],
    }
}

async fn query_contract(store: &Store) {
    let key = space();
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                index("kind"),
                index("rank"),
                create("low", &["work"], json!({"kind":"selected","rank":59})),
                create(
                    "boundary",
                    &["work"],
                    json!({"kind":"selected","rank":60,"object":{"null":null}}),
                ),
                create("higher", &["work"], json!({"kind":"selected","rank":61})),
                create(
                    "multi",
                    &["work"],
                    json!({"kind":"selected","rank":[10,100]}),
                ),
                create("other", &["work"], json!({"kind":"other","rank":100})),
                create(
                    "other-type",
                    &["other"],
                    json!({"kind":"selected","rank":100}),
                ),
            ],
        )
        .await
        .unwrap();
    let mut req = request();
    let mut seen = BTreeSet::new();
    let mut legacy_after = String::new();
    loop {
        let result = store.item_query_page(&key, &req).await.unwrap();
        result.validate().unwrap();
        assert_eq!(result.total, 3);
        let original = store
            .item_query(&key, &req.query, &legacy_after, req.limit)
            .await
            .unwrap();
        assert_eq!(result.page.entries, original.entries);
        assert_eq!(result.page.has_more, original.has_more);
        let original_properties = store
            .item_properties(
                &key,
                &ItemPropertyReadRequest {
                    owners: result
                        .page
                        .entries
                        .iter()
                        .map(|entry| ItemPropertyOwner::Item {
                            id: entry.item.id.clone(),
                        })
                        .collect(),
                    paths: req.paths.clone(),
                    expected: result.version.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(result.properties, original_properties.entries);
        for entry in &result.page.entries {
            assert!(seen.insert(entry.item.id.clone()));
        }
        if result.page.entries.is_empty() {
            assert!(!result.page.has_more);
            break;
        }
        req.after = result.page.through;
        legacy_after = original.through;
    }
    assert_eq!(
        seen,
        ["boundary", "higher", "multi"]
            .into_iter()
            .map(|name| seed.created_items[name].clone())
            .collect()
    );

    let first = store.item_query_page(&key, &request()).await.unwrap();
    assert_eq!(
        store.item_query_page(&key, &request()).await.unwrap(),
        first
    );
    // A shared identity set must still hydrate the requested projection anew.
    let mut other_paths = request();
    other_paths.paths = vec![vec!["kind".into()]];
    let projected = store.item_query_page(&key, &other_paths).await.unwrap();
    assert_eq!(projected.page.entries, first.page.entries);
    assert_eq!(projected.total, first.total);
    for entry in &projected.properties {
        assert_eq!(entry.values.len(), 1);
        assert_eq!(entry.values[0].path, vec!["kind".to_owned()]);
        assert_eq!(entry.values[0].value, Some(json!("selected")));
    }
    other_paths.after = first.page.through.clone();
    assert_eq!(
        store.item_query_page(&key, &other_paths).await,
        Err(ItemError::InvalidPage)
    );
    let mut other_seed = request();
    other_seed.query.order = vec![ItemQueryOrder::Shuffle { seed: 56819649 }];
    let seeded = store.item_query_page(&key, &other_seed).await.unwrap();
    let original_seeded = store
        .item_query(&key, &other_seed.query, "", other_seed.limit)
        .await
        .unwrap();
    assert_eq!(seeded.page.entries, original_seeded.entries);
    assert_eq!(seeded.total, first.total);
    assert_eq!(
        serde_json::from_str::<Value>(&seeded.page.through).unwrap()["keys"],
        serde_json::from_str::<Value>(&original_seeded.through).unwrap()["keys"]
    );
    assert_eq!(
        store.item_query_page(&key, &other_seed).await.unwrap(),
        seeded
    );
    let other_space = space();
    let isolated = store
        .item_mutate(
            &other_space,
            "isolated",
            None,
            &[
                index("kind"),
                index("rank"),
                create("isolated", &["work"], json!({"kind":"selected","rank":90})),
            ],
        )
        .await
        .unwrap();
    let isolated_page = store
        .item_query_page(&other_space, &request())
        .await
        .unwrap();
    assert_eq!(isolated_page.total, 1);
    assert_eq!(
        isolated_page.page.entries[0].item.id,
        isolated.created_items["isolated"]
    );
    assert_eq!(isolated_page.properties[0].values[0].value, Some(json!(90)));
    let mut other_space_cursor = request();
    other_space_cursor.after = first.page.through.clone();
    assert_eq!(
        store
            .item_query_page(&other_space, &other_space_cursor)
            .await,
        Err(ItemError::InvalidPage)
    );
    other_space_cursor.after = isolated_page.page.through;
    assert_eq!(
        store.item_query_page(&key, &other_space_cursor).await,
        Err(ItemError::InvalidPage)
    );
    let mut invalid = request();
    invalid.after = first.page.through.clone();
    invalid.query.order = vec![ItemQueryOrder::Shuffle { seed: 56819649 }];
    assert_eq!(
        store.item_query_page(&key, &invalid).await,
        Err(ItemError::InvalidPage)
    );
    invalid = request();
    invalid.after = first.page.through;
    invalid.paths.reverse();
    assert_eq!(
        store.item_query_page(&key, &invalid).await,
        Err(ItemError::InvalidPage)
    );
    let mut independent = request();
    let ItemPredicate::Filter { filter } = &mut independent.query.predicate else {
        unreachable!()
    };
    filter.properties.push(ItemPropertyFilter {
        path: vec!["rank".into()],
        operator: ItemPropertyOperator::Lte,
        value: ItemScalar::Integer(20),
    });
    let selected = store.item_query_page(&key, &independent).await.unwrap();
    assert_eq!(selected.total, 1);
    assert_eq!(
        selected.page.entries[0].item.id,
        seed.created_items["multi"]
    );

    // Maintenance preserves ReadVersion while it may allocate new local IDs.
    let before_rebuild = store.item_query_page(&key, &request()).await.unwrap();
    let mut continuation = request();
    continuation.after = before_rebuild.page.through.clone();
    let before_next = store.item_query_page(&key, &continuation).await.unwrap();
    store.item_rebuild(&key).await.unwrap();
    assert_eq!(
        store.item_query_page(&key, &request()).await.unwrap(),
        before_rebuild
    );
    assert_eq!(
        store.item_query_page(&key, &continuation).await.unwrap(),
        before_next
    );

    let token = store
        .item_retain_current(&key, "combined-reader")
        .await
        .unwrap();
    let point = ItemReadPoint::Retained(token.clone());
    let retained = store
        .item_query_page_at(&key, &point, &request())
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "change",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(seed.created_items["boundary"].clone()),
                    key: "rank".into(),
                    value: Some(json!(0)),
                },
                ItemMutation::Delete {
                    item: ItemRef::Id(seed.created_items["higher"].clone()),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .item_query_page_at(&key, &point, &request())
            .await
            .unwrap(),
        retained
    );
    assert_eq!(
        store.item_query_page(&key, &request()).await.unwrap().total,
        1
    );
    // Repeat each read before changing one membership dimension. Assertions use
    // returned identities and values, independently of internal cache counters.
    let multi = ItemRef::Id(seed.created_items["multi"].clone());
    for (command, mutation, expected_rank) in [
        (
            "new-rank",
            ItemMutation::SetProperty {
                item: multi.clone(),
                key: "rank".into(),
                value: Some(json!(70)),
            },
            Some(70),
        ),
        (
            "exclude-kind",
            ItemMutation::SetProperty {
                item: multi.clone(),
                key: "kind".into(),
                value: Some(json!("other")),
            },
            None,
        ),
        (
            "restore-kind",
            ItemMutation::SetProperty {
                item: multi.clone(),
                key: "kind".into(),
                value: Some(json!("selected")),
            },
            Some(70),
        ),
        (
            "exclude-type",
            ItemMutation::RemoveType {
                item: multi.clone(),
                type_id: "work".into(),
            },
            None,
        ),
        (
            "restore-type",
            ItemMutation::AddType {
                item: multi.clone(),
                type_id: "work".into(),
            },
            Some(70),
        ),
        ("delete-last", ItemMutation::Delete { item: multi }, None),
    ] {
        store
            .item_mutate(&key, command, None, &[mutation])
            .await
            .unwrap();
        let current = store.item_query_page(&key, &request()).await.unwrap();
        assert_eq!(current.total, u64::from(expected_rank.is_some()));
        assert_eq!(
            current.page.entries.len(),
            usize::from(expected_rank.is_some())
        );
        assert_ne!(current.version, first.version);
        if let Some(rank) = expected_rank {
            assert_eq!(current.page.entries[0].item.id, seed.created_items["multi"]);
            assert_eq!(current.properties[0].values[0].value, Some(json!(rank)));
        } else {
            assert!(current.properties.is_empty());
        }
        assert_eq!(
            store.item_query_page(&key, &request()).await.unwrap(),
            current
        );
        assert_eq!(
            store
                .item_query_page_at(&key, &point, &request())
                .await
                .unwrap(),
            retained
        );
    }
    // Historical rows supply both summaries and properties after narrow paging.
    let mut retained_request = request();
    let mut retained_seen = BTreeSet::new();
    loop {
        let result = store
            .item_query_page_at(&key, &point, &retained_request)
            .await
            .unwrap();
        assert_eq!(result.total, 3);
        let original_properties = store
            .item_properties_at(
                &key,
                &point,
                &ItemPropertyReadRequest {
                    owners: result
                        .page
                        .entries
                        .iter()
                        .map(|entry| ItemPropertyOwner::Item {
                            id: entry.item.id.clone(),
                        })
                        .collect(),
                    paths: retained_request.paths.clone(),
                    expected: result.version.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(result.properties, original_properties.entries);
        for entry in &result.page.entries {
            assert!(retained_seen.insert(entry.item.id.clone()));
        }
        if result.page.entries.is_empty() {
            assert!(!result.page.has_more);
            assert_eq!(result.page.through, retained_request.after);
            break;
        }
        retained_request.after = result.page.through;
    }
    assert_eq!(retained_seen, seen);
    let mut wrong_point = request();
    wrong_point.after = retained.page.through;
    assert_eq!(
        store.item_query_page(&key, &wrong_point).await,
        Err(ItemError::InvalidPage)
    );
    store.item_release_retained(&token).await.unwrap();
    assert_eq!(
        store.item_query_page_at(&key, &point, &request()).await,
        Err(ItemError::StaleVersion)
    );
    store
        .item_mutate(
            &key,
            "disable-rank-index",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(seed.created_items["index-rank"].clone()),
                key: "definition".into(),
                value: Some(json!(ItemPropertyDefinition {
                    name: "rank".into(),
                    value_index: false,
                    value_type: ItemSchemaValueType::Any,
                    cardinality: ItemSchemaCardinality::One,
                    ref_types: vec![],
                })),
            }],
        )
        .await
        .unwrap();
    for _ in 0..2 {
        assert_eq!(
            store.item_query_page(&key, &request()).await,
            Err(ItemError::PropertyNotIndexed {
                property: "rank".into()
            })
        );
    }
}

async fn scope_contract(store: &Store) {
    let key = space();
    let seed = store
        .item_mutate(
            &key,
            "scope",
            None,
            &[
                index("kind"),
                index("rank"),
                create("root", &[DIRECTORY_TYPE], json!({})),
                create("child", &["work"], json!({"kind":"selected","rank":60})),
                create("outside", &["work"], json!({"kind":"selected","rank":60})),
                ItemMutation::Link {
                    temp_id: "first".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("child".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    name: "first".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
                ItemMutation::Link {
                    temp_id: "second".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("child".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    name: "second".into(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let mut req = request();
    req.query.scope = ItemQueryScope::Reachable {
        root: seed.created_items["root"].clone(),
        relation: DIRECTORY_RELATION.into(),
        direction: ItemRelationDirection::Outgoing,
        depth: ItemQueryDepth::All,
        include_self: false,
    };
    let result = store.item_query_page(&key, &req).await.unwrap();
    assert_eq!(result.total, 1);
    assert_eq!(result.page.entries[0].item.id, seed.created_items["child"]);
    let token = store
        .item_retain_current(&key, "scope-reader")
        .await
        .unwrap();
    store
        .item_mutate(
            &key,
            "change-child",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(seed.created_items["child"].clone()),
                key: "rank".into(),
                value: Some(json!(0)),
            }],
        )
        .await
        .unwrap();
    assert_eq!(store.item_query_page(&key, &req).await.unwrap().total, 0);
    let point = ItemReadPoint::Retained(token.clone());
    let historical = store.item_query_page_at(&key, &point, &req).await.unwrap();
    assert_eq!(historical.page.entries, result.page.entries);
    assert_eq!(historical.properties, result.properties);
    assert_eq!(historical.total, 1);
    let mut retained_next = req.clone();
    retained_next.after = historical.page.through;
    let retained_empty = store
        .item_query_page_at(&key, &point, &retained_next)
        .await
        .unwrap();
    assert_eq!(retained_empty.total, 1);
    assert!(retained_empty.page.entries.is_empty());
    store.item_release_retained(&token).await.unwrap();
    req.after = result.page.through;
    let empty = store.item_query_page(&key, &req).await.unwrap();
    assert_eq!(empty.total, 0);
    assert!(empty.page.entries.is_empty());
    for scope in [
        ItemQueryScope::Children {
            parent: seed.created_items["root"].clone(),
            relation: DIRECTORY_RELATION.into(),
        },
        ItemQueryScope::Parents {
            child: seed.created_items["child"].clone(),
            relation: DIRECTORY_RELATION.into(),
        },
        ItemQueryScope::Roots {
            relation: DIRECTORY_RELATION.into(),
        },
    ] {
        let mut invalid = request();
        invalid.query.scope = scope;
        assert_eq!(
            store.item_query_page(&key, &invalid).await,
            Err(ItemError::InvalidPage)
        );
    }
}

async fn retained_matching_budget_contract(url: &str) {
    // Both read points share a matching-cache identity while V is current.
    // Run them independently so either can be the only source of a warm entry.
    for warm_current in [true, false] {
        let store = Store::open(url).await.unwrap();
        let key = space();
        let seed = store
            .item_mutate(
                &key,
                "seed-budget",
                None,
                &[index("rank"), create("matched", &[], json!({"rank":1000}))],
            )
            .await
            .unwrap();
        let token = store
            .item_retain_current(&key, "matching-budget-reader")
            .await
            .unwrap();
        let point = ItemReadPoint::Retained(token.clone());
        // Distinct bounds survive normalization. Each Filter stays below 64
        // properties and the entire tree stays below 128 predicates. Current
        // SQL fits 900 bindings; historical witnesses alone need at least 1100.
        let high = ItemQueryPageRequest {
            query: ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemPredicate::And {
                    predicates: [0, 50]
                        .into_iter()
                        .map(|start| {
                            ItemFilter {
                                types: vec![],
                                properties: (start..start + 50)
                                    .map(|lower| ItemPropertyFilter {
                                        path: vec!["rank".into()],
                                        operator: ItemPropertyOperator::Gte,
                                        value: ItemScalar::Integer(lower),
                                    })
                                    .collect(),
                            }
                            .into()
                        })
                        .collect(),
                },
                order: vec![ItemQueryOrder::Shuffle { seed: 26819649 }],
            },
            after: String::new(),
            limit: 2,
            paths: vec![vec!["rank".into()]],
        };
        let warm_point = if warm_current {
            ItemReadPoint::Current
        } else {
            point.clone()
        };
        let warmed = store
            .item_query_page_at(&key, &warm_point, &high)
            .await
            .unwrap();
        assert_eq!(warmed.total, 1);
        assert_eq!(warmed.page.entries.len(), 1);
        assert_eq!(
            warmed.page.entries[0].item.id,
            seed.created_items["matched"]
        );
        assert_eq!(warmed.properties[0].values[0].value, Some(json!(1000)));
        assert_eq!(
            store.item_query_page_at(&key, &warm_point, &high).await,
            Ok(warmed.clone())
        );
        let mut low = high.clone();
        low.query.predicate = ItemFilter {
            types: vec![],
            properties: vec![ItemPropertyFilter {
                path: vec!["rank".into()],
                operator: ItemPropertyOperator::Gte,
                value: ItemScalar::Integer(99),
            }],
        }
        .into();
        let retained = store.item_query_page_at(&key, &point, &low).await.unwrap();
        assert_eq!(retained.version, warmed.version);
        assert_eq!(retained.total, 1);
        assert_eq!(retained.page.entries, warmed.page.entries);
        assert_eq!(retained.properties, warmed.properties);
        store
            .item_mutate(
                &key,
                "advance-budget",
                None,
                &[ItemMutation::SetProperty {
                    item: ItemRef::Id(seed.created_items["matched"].clone()),
                    key: "rank".into(),
                    value: Some(json!(0)),
                }],
            )
            .await
            .unwrap();
        let current = store.item_query_page(&key, &high).await.unwrap();
        assert_ne!(current.version, retained.version);
        assert_eq!(current.total, 0);
        assert!(current.page.entries.is_empty());

        // The unchanged retained token now resolves to historical SQL. Neither
        // a warm matching set nor a separate Store may change its admission.
        let cold = Store::open_existing(url).await.unwrap();
        for reader in [&store, &cold] {
            assert_eq!(
                reader.item_query_page_at(&key, &point, &high).await,
                Err(ItemError::InvalidPage),
                "historical SQL budget after warming {warm_point:?}"
            );
            assert_eq!(
                reader.item_query_page_at(&key, &point, &low).await,
                Ok(retained.clone())
            );
        }
        cold.close().await.unwrap();
        store.close().await.unwrap();
        let reopened = Store::open_existing(url).await.unwrap();
        assert_eq!(
            reopened.item_query_page_at(&key, &point, &high).await,
            Err(ItemError::InvalidPage)
        );
        assert_eq!(
            reopened.item_query_page_at(&key, &point, &low).await,
            Ok(retained)
        );
        reopened.item_release_retained(&token).await.unwrap();
        reopened.close().await.unwrap();
    }
}

async fn budgets(store: &Store) {
    let key = space();
    let mut empty = request();
    empty.query.predicate = Default::default();
    empty.query.order = vec![];
    let result = store.item_query_page(&key, &empty).await.unwrap();
    assert_eq!(result.total, 0);
    assert!(result.page.entries.is_empty());
    assert!(result.properties.is_empty());
    for limit in [0, 129] {
        let mut invalid = empty.clone();
        invalid.limit = limit;
        assert_eq!(
            store.item_query_page(&key, &invalid).await,
            Err(ItemError::InvalidPage)
        );
    }
    let mut invalid = empty.clone();
    invalid.paths = vec![vec!["x".into()]; 33];
    assert_eq!(
        store.item_query_page(&key, &invalid).await,
        Err(ItemError::InvalidPage)
    );
    invalid.paths = vec![vec![]];
    assert_eq!(
        store.item_query_page(&key, &invalid).await,
        Err(ItemError::InvalidPage)
    );
    let payload = "x".repeat(16_000);
    let mutations = (0..9)
        .map(|i| create(&format!("large-{i}"), &[], json!({"payload":payload})))
        .collect::<Vec<_>>();
    store
        .item_mutate(&key, "large", None, &mutations)
        .await
        .unwrap();
    empty.limit = 128;
    empty.paths = vec![vec!["payload".into()]; 32];
    for order in [vec![], vec![ItemQueryOrder::Shuffle { seed: u64::MAX }]] {
        empty.query.order = order;
        assert_eq!(
            store.item_query_page(&key, &empty).await,
            Err(ItemError::Capacity)
        );
    }
}

#[tokio::test]
async fn sqlite_page_count_properties_cursor_and_retained_share_the_query_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    query_contract(&store).await;
    scope_contract(&store).await;
    budgets(&store).await;
    store.close().await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    retained_matching_budget_contract(&format!(
        "sqlite://{}?mode=rwc",
        directory.path().join("retained-budget.sqlite").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_combined_query_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    query_contract(&store).await;
    scope_contract(&store).await;
    budgets(&store).await;
    store.close().await.unwrap();
    retained_matching_budget_contract(&url).await;
}
