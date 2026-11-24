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
    }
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
async fn sqlite_page_count_properties_and_cursor_share_the_query_contract() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    query_contract(&store).await;
    scope_contract(&store).await;
    budgets(&store).await;
    store.close().await.unwrap();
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
}
