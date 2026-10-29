//! Selective values, independent schema dependencies, and final-registry rebuilds.
#![cfg(not(target_arch = "wasm32"))]
mod item_support;

mod item_query_support;
use item_query_support::*;
use serde_json::{Value, json};
use weft_storage::{
    Store, StoreError,
    items::*,
    sea_orm::{
        ConnectionTrait, Database,
        sea_query::{Alias, Expr, ExprTrait, Order, Query, Table, Value as SqlValue},
    },
};

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "selective-index-contract".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    }
}
fn create(name: &str, types: &[&str], properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: types.iter().map(|s| (*s).into()).collect(),
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}
fn definition(
    name: &str,
    enabled: bool,
    value_type: ItemSchemaValueType,
    cardinality: ItemSchemaCardinality,
) -> ItemPropertyDefinition {
    ItemPropertyDefinition {
        name: name.into(),
        value_index: enabled,
        value_type,
        cardinality,
        ref_types: if value_type == ItemSchemaValueType::Ref {
            vec!["person".into()]
        } else {
            vec![]
        },
    }
}
fn declare(
    name: &str,
    enabled: bool,
    value_type: ItemSchemaValueType,
    cardinality: ItemSchemaCardinality,
) -> ItemMutation {
    create(
        &format!("schema-{name}"),
        &[PROPERTY_SCHEMA_TYPE],
        json!({"definition": definition(name, enabled, value_type, cardinality)}),
    )
}
fn query(path: &[&str], value: ItemScalar) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::And {
            predicates: vec![ItemPredicate::Filter {
                filter: ItemFilter {
                    types: vec![],
                    properties: vec![ItemPropertyFilter {
                        path: path.iter().map(|p| (*p).into()).collect(),
                        operator: ItemPropertyOperator::Eq,
                        value,
                    }],
                },
            }],
        },
        order: vec![],
    }
}
async fn apply(
    store: &Store,
    key: &ItemSpaceKey,
    name: &str,
    mutations: &[ItemMutation],
) -> ItemMutationResult {
    store.item_mutate(key, name, None, mutations).await.unwrap()
}

async fn projection(store: &Store, key: &ItemSpaceKey) -> Vec<Vec<SqlValue>> {
    let mut result = Vec::new();
    for (table, columns) in [
        (
            "weft_item_presence",
            vec!["owner_kind", "owner_id", "property_name"],
        ),
        (
            "weft_item_reference",
            vec!["owner_kind", "owner_id", "property_name", "target_id"],
        ),
        (
            "weft_item_property",
            vec![
                "owner_kind",
                "owner_id",
                "entry_id",
                "path_key",
                "path",
                "value_kind",
                "value_key",
                "value_hash",
                "value_data",
            ],
        ),
        (
            "weft_item_time",
            vec!["owner_kind", "owner_id", "path_key", "path", "time_key"],
        ),
    ] {
        let mut select = Query::select();
        select
            .from(Alias::new(table))
            .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id));
        for column in &columns {
            select
                .column(Alias::new(*column))
                .order_by(Alias::new(*column), Order::Asc);
        }
        for row in store.connection().query_all(&select).await.unwrap() {
            let mut values = vec![SqlValue::from(table)];
            values.extend(columns.iter().map(|column| {
                if matches!(
                    *column,
                    "entry_id"
                        | "path_key"
                        | "value_key"
                        | "value_hash"
                        | "value_data"
                        | "time_key"
                ) {
                    SqlValue::from(row.try_get::<Vec<u8>>("", column).unwrap())
                } else {
                    SqlValue::from(row.try_get::<String>("", column).unwrap())
                }
            }));
            result.push(values);
        }
    }
    result
}
async fn assert_unindexed(store: &Store, key: &ItemSpaceKey, q: &ItemQuery, property: &str) {
    let expected = ItemError::PropertyNotIndexed {
        property: property.into(),
    };
    assert_eq!(store.item_query(key, q, "", 1).await, Err(expected.clone()));
    assert_eq!(store.item_query_explain(key, q, "", 1).await, Err(expected));
}

async fn selective_contract(store: &Store) {
    let key = space();
    let q = query(
        &["data", "rank"],
        ItemScalar::Integer(9_007_199_254_740_993),
    );
    assert_unindexed(store, &key, &q, "data").await;
    let count = MAX_ITEM_PAGE + 1;
    let seed = (0..count).map(|i| create(&format!("row-{i}"), &["business"], json!({
        "data": {"rank": [9_007_199_254_740_994_i64, 9_007_199_254_740_993_i64], "empty": []},
        "unused": {"payload": ["x".repeat(1000), {"nested": "retained"}]}, "empty": [], "null": null
    }))).collect::<Vec<_>>();
    let made = apply(store, &key, "business-before-schema", &seed).await;
    let before = projection(store, &key).await;
    assert_eq!(before.len(), count as usize * 4); // Only top-level presence.
    assert_unindexed(store, &key, &q, "data").await;
    let registered = apply(
        store,
        &key,
        "register",
        &[declare(
            "data",
            true,
            ItemSchemaValueType::Any,
            ItemSchemaCardinality::One,
        )],
    )
    .await;
    let schema = &registered.created_items["schema-data"];
    let mut after = String::new();
    let mut found = Vec::new();
    loop {
        let page = store.item_query(&key, &q, &after, 17).await.unwrap();
        found.extend(page.entries.into_iter().map(|row| row.item.id));
        after = page.through;
        if !page.has_more {
            break;
        }
    }
    let mut expected: Vec<_> = made.created_items.values().cloned().collect();
    expected.sort();
    assert_eq!(found, expected);
    // Existing empty containers are found through presence when a definition is registered.
    assert_eq!(
        store
            .item_mutate(
                &key,
                "invalid-late-schema",
                None,
                &[declare(
                    "empty",
                    false,
                    ItemSchemaValueType::String,
                    ItemSchemaCardinality::One
                )]
            )
            .await,
        Err(ItemError::SchemaViolation)
    );
    let enabled = projection(store, &key).await;
    assert!(enabled.len() > before.len());
    let first = store.item_query(&key, &q, "", 1).await.unwrap();
    apply(
        store,
        &key,
        "disable",
        &[ItemMutation::SetProperty {
            item: ItemRef::Id(schema.clone()),
            key: SCHEMA_DEFINITION_PROPERTY.into(),
            value: Some(json!(definition(
                "data",
                false,
                ItemSchemaValueType::Any,
                ItemSchemaCardinality::One
            ))),
        }],
    )
    .await;
    assert_unindexed(store, &key, &q, "data").await;
    assert_eq!(
        store.item_query(&key, &q, &first.through, 1).await,
        Err(ItemError::PropertyNotIndexed {
            property: "data".into()
        })
    );
    let disabled = projection(store, &key).await;
    assert_eq!(disabled.len(), before.len() + 1); // The schema's definition presence remains.
    apply(
        store,
        &key,
        "enable",
        &[ItemMutation::SetProperty {
            item: ItemRef::Id(schema.clone()),
            key: SCHEMA_DEFINITION_PROPERTY.into(),
            value: Some(json!(definition(
                "data",
                true,
                ItemSchemaValueType::Any,
                ItemSchemaCardinality::One
            ))),
        }],
    )
    .await;
    assert_eq!(projection(store, &key).await, enabled);
    let mut time = q.clone();
    *query_filter(&mut time) = ItemFilter {
        types: vec!["business".into()],
        properties: vec![],
    };
    time.order = vec![ItemQueryOrder::Time {
        path: vec!["data".into(), "rank".into()],
        direction: ItemSortDirection::Asc,
    }];
    assert_eq!(
        store
            .item_query(&key, &time, "", 128)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        expected[0]
    );
    let remote = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &remote, &key).await;
    assert_eq!(projection(&remote, &key).await, enabled);
    for current in [store, &remote] {
        current.item_rebuild(&key).await.unwrap();
        assert_eq!(projection(current, &key).await, enabled);
    }
    remote.close().await.unwrap();
}

async fn references_contract(store: &Store) {
    let key = space();
    let targets = apply(
        store,
        &key,
        "targets",
        &[
            create("target", &["person"], json!({})),
            create("future", &["person"], json!({})),
        ],
    )
    .await;
    let target = &targets.created_items["target"];
    let future = &targets.created_items["future"];
    let values = json!({"one": target, "many": [target, target], "nested": {"ignored": target}});
    let made = apply(
        store,
        &key,
        "references-before-definitions",
        &[
            create("owner", &[], values.clone()),
            ItemMutation::Link {
                temp_id: "edge".into(),
                parent: ItemRef::Id(target.clone()),
                child: ItemRef::Id(future.clone()),
                relation: "source".into(),
                types: vec![],
                name: "source".into(),
                properties: serde_json::from_value(values).unwrap(),
                order: ItemOrderTarget::End,
            },
        ],
    )
    .await;
    let before = projection(store, &key).await;
    assert_eq!(
        before
            .iter()
            .filter(|row| row[0] == SqlValue::from("weft_item_reference"))
            .count(),
        4
    );
    apply(
        store,
        &key,
        "register-refs",
        &[
            declare(
                "one",
                false,
                ItemSchemaValueType::Ref,
                ItemSchemaCardinality::One,
            ),
            declare(
                "many",
                false,
                ItemSchemaValueType::Ref,
                ItemSchemaCardinality::Many,
            ),
        ],
    )
    .await;
    assert_unindexed(
        store,
        &key,
        &query(&["one"], ItemScalar::String(target.clone())),
        "one",
    )
    .await;
    assert_eq!(
        store
            .item_mutate(
                &key,
                "cannot-hide-target",
                None,
                &[ItemMutation::Delete {
                    item: ItemRef::Id(target.clone())
                }]
            )
            .await,
        Err(ItemError::SchemaViolation)
    );
    assert_eq!(
        store
            .item_mutate(
                &key,
                "cannot-remove-target-type",
                None,
                &[ItemMutation::RemoveType {
                    item: ItemRef::Id(target.clone()),
                    type_id: "person".into()
                }]
            )
            .await,
        Err(ItemError::SchemaViolation)
    );
    let remote = Store::open("sqlite::memory:").await.unwrap();
    item_support::forward(store, &remote, &key).await;
    apply(
        store,
        &key,
        "delete-future",
        &[ItemMutation::Delete {
            item: ItemRef::Id(future.clone()),
        }],
    )
    .await;
    let concurrent = apply(
        &remote,
        &key,
        "concurrent-reference",
        &[create(
            "concurrent",
            &[],
            json!({"one": future, "many": [future]}),
        )],
    )
    .await;
    item_support::forward(&remote, store, &key).await;
    item_support::forward(store, &remote, &key).await;
    let issues = store.item_schema_issues(&key, "", 128).await.unwrap();
    assert_eq!(issues.entries.len(), 2);
    assert!(
        issues
            .entries
            .iter()
            .all(|issue| issue.code == ItemSchemaIssueCode::MissingReference
                && issue.subject
                    == ItemGraphRef::Item(concurrent.created_items["concurrent"].clone()))
    );
    let expected = projection(store, &key).await;
    for current in [store, &remote] {
        assert_eq!(
            current.item_schema_issues(&key, "", 128).await.unwrap(),
            issues
        );
        assert_eq!(projection(current, &key).await, expected);
        current.item_rebuild(&key).await.unwrap();
        assert_eq!(projection(current, &key).await, expected);
        assert_eq!(
            current.item_schema_issues(&key, "", 128).await.unwrap(),
            issues
        );
        assert!(
            current
                .item_get(&key, &made.created_items["owner"])
                .await
                .unwrap()
                .unwrap()
                .summary
                .alive
        );
    }
    remote.close().await.unwrap();
}

async fn concurrent_definitions_contract(store: &Store) {
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    apply(store, &key, "origin", &[create("origin", &[], json!({}))]).await;
    item_support::forward(store, &remote, &key).await;
    let a = apply(
        store,
        &key,
        "enabled-definition",
        &[
            declare(
                "choice",
                true,
                ItemSchemaValueType::Any,
                ItemSchemaCardinality::One,
            ),
            create("left", &[], json!({"choice": 7})),
        ],
    )
    .await;
    let b = apply(
        &remote,
        &key,
        "disabled-definition",
        &[
            declare(
                "choice",
                false,
                ItemSchemaValueType::Any,
                ItemSchemaCardinality::One,
            ),
            create("right", &[], json!({"choice": 7})),
        ],
    )
    .await;
    item_support::forward(store, &remote, &key).await;
    item_support::forward(&remote, store, &key).await;
    let enabled = a.created_items["schema-choice"] < b.created_items["schema-choice"];
    let q = query(&["choice"], ItemScalar::Integer(7));
    let expected = projection(store, &key).await;
    for current in [store, &remote] {
        let issues = current.item_schema_issues(&key, "", 128).await.unwrap();
        assert_eq!(issues.entries.len(), 2);
        assert!(
            issues
                .entries
                .iter()
                .all(|issue| issue.code == ItemSchemaIssueCode::DuplicateDefinition)
        );
        for rebuild in [false, true] {
            if rebuild {
                current.item_rebuild(&key).await.unwrap();
            }
            assert_eq!(projection(current, &key).await, expected);
            if enabled {
                assert_eq!(
                    current
                        .item_query(&key, &q, "", 128)
                        .await
                        .unwrap()
                        .entries
                        .len(),
                    2
                );
            } else {
                assert_unindexed(current, &key, &q, "choice").await;
            }
        }
    }
    // A schema can be deleted locally while a disconnected peer first uses it.
    // Reconciliation must remove its values, while keeping the remote Item and issue.
    let declared = apply(
        store,
        &key,
        "register-late",
        &[declare(
            "late",
            true,
            ItemSchemaValueType::Any,
            ItemSchemaCardinality::One,
        )],
    )
    .await;
    item_support::forward(store, &remote, &key).await;
    apply(
        store,
        &key,
        "delete-late",
        &[ItemMutation::Delete {
            item: ItemRef::Id(declared.created_items["schema-late"].clone()),
        }],
    )
    .await;
    let made = apply(
        &remote,
        &key,
        "late-first-use",
        &[create("late-user", &[], json!({"late": 9}))],
    )
    .await;
    item_support::forward(&remote, store, &key).await;
    item_support::forward(store, &remote, &key).await;
    let q = query(&["late"], ItemScalar::Integer(9));
    let expected = projection(store, &key).await;
    for current in [store, &remote] {
        assert_unindexed(current, &key, &q, "late").await;
        assert!(
            current
                .item_get(&key, &made.created_items["late-user"])
                .await
                .unwrap()
                .unwrap()
                .summary
                .alive
        );
        assert!(
            current
                .item_schema_issues(&key, "", 128)
                .await
                .unwrap()
                .entries
                .iter()
                .any(|issue| issue.code == ItemSchemaIssueCode::MissingDefinition
                    && issue.subject
                        == ItemGraphRef::Item(made.created_items["late-user"].clone()))
        );
        current.item_rebuild(&key).await.unwrap();
        assert_eq!(projection(current, &key).await, expected);
    }
    remote.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_selective_values_late_definitions_and_rebuild() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    selective_contract(&store).await;
    store.close().await.unwrap();
}
#[tokio::test]
async fn sqlite_unindexed_reference_dependencies_keep_remote_facts() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    references_contract(&store).await;
    store.close().await.unwrap();
}
#[tokio::test]
async fn sqlite_effective_definition_selection_and_deletion_reproject_remote_facts() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    concurrent_definitions_contract(&store).await;
    store.close().await.unwrap();
}
#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_selective_index_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    selective_contract(&store).await;
    references_contract(&store).await;
    concurrent_definitions_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_old_empty_layout_and_old_raw_are_rejected_without_repair() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("old.db").display());
    let store = Store::open(&url).await.unwrap();
    for table in [
        "weft_item_presence",
        "weft_item_reference",
        "weft_item_time",
    ] {
        store
            .connection()
            .execute(&Table::drop().table(Alias::new(table)).to_owned())
            .await
            .unwrap();
    }
    store.close().await.unwrap();
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(
        Store::migrate(&url).await,
        Err(StoreError::Schema)
    ));
    let raw = Database::connect(&url).await.unwrap();
    let query = Query::select()
        .column(Alias::new("name"))
        .from(Alias::new("sqlite_schema"))
        .and_where(Expr::col(Alias::new("name")).is_in([
            "weft_item_presence",
            "weft_item_reference",
            "weft_item_time",
        ]))
        .to_owned();
    assert!(raw.query_all(&query).await.unwrap().is_empty());
    raw.close().await.unwrap();
    let source = Store::open("sqlite::memory:").await.unwrap();
    let target = Store::open("sqlite::memory:").await.unwrap();
    let key = space();
    let made = apply(&source, &key, "seed", &[create("item", &[], json!({}))]).await;
    let mut manifest = source
        .item_manifest(&key, &made.receipt.batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.schema_version, 3);
    manifest.schema_version = 2;
    assert_eq!(
        target.item_receive_manifest(&key, &manifest).await,
        Err(ItemError::InvalidBatch)
    );
    assert_eq!(target.item_state(&key).await.unwrap().item_count, 0);
    source.close().await.unwrap();
    target.close().await.unwrap();
}

#[test]
fn definitions_and_queries_require_the_new_fields() {
    let mut definition = json!(definition(
        "rank",
        true,
        ItemSchemaValueType::Integer,
        ItemSchemaCardinality::One
    ));
    definition.as_object_mut().unwrap().remove("value_index");
    assert!(serde_json::from_value::<ItemPropertyDefinition>(definition).is_err());
    let q = query(&["rank"], ItemScalar::Integer(1));
    for field in ["predicate", "order"] {
        let mut value = json!(q);
        value.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<ItemQuery>(value).is_err());
    }
}
