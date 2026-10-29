//! Real SQLite and reusable PostgreSQL contracts for bounded property hydration.
#![cfg(not(target_arch = "wasm32"))]

use serde_json::{Value, json};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

struct Fixture {
    space: ItemSpaceKey,
    item: String,
    parent: String,
    edge: String,
    version: ItemReadVersion,
}

fn create(name: &str, properties: Value) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types: vec![DIRECTORY_TYPE.into()],
        title: name.into(),
        properties: serde_json::from_value(properties).unwrap(),
        file: None,
    }
}

fn path(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).into()).collect()
}

fn edits() -> Vec<ItemPropertyMutation> {
    vec![
        ItemPropertyMutation::MapSet {
            path: vec![],
            key: "text".into(),
            value: ItemPropertyValue::Text("editable text".into()),
        },
        ItemPropertyMutation::MapSet {
            path: vec![],
            key: "raw".into(),
            value: ItemPropertyValue::Atomic(json!({"a/b": {"": [null, u64::MAX, {"n": 7}]}})),
        },
    ]
}

async fn seed(store: &Store) -> Fixture {
    let space = ItemSpaceKey {
        app_id: "property-reads".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let properties = json!({"profile": {"null": null, "0": "literal-key", "rows": [{"score": 1}], "label": "same owner"}});
    let made = store
        .item_mutate(
            &space,
            "seed",
            None,
            &[
                create("parent", json!({})),
                create("item", properties.clone()),
                ItemMutation::Link {
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("parent".into()),
                    child: ItemRef::Temp("item".into()),
                    relation: DIRECTORY_RELATION.into(),
                    types: vec![],
                    name: "item".into(),
                    order: ItemOrderTarget::End,
                    properties: serde_json::from_value(properties).unwrap(),
                },
            ],
        )
        .await
        .unwrap();
    let item = made.created_items["item"].clone();
    let edge = made.created_edges["edge"].clone();
    let edited = store
        .item_mutate(
            &space,
            "editable-and-atomic",
            None,
            &[
                ItemMutation::EditProperties {
                    item: ItemRef::Id(item.clone()),
                    mutations: edits(),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge.clone(),
                    mutations: edits(),
                },
            ],
        )
        .await
        .unwrap();
    Fixture {
        space,
        item,
        parent: made.created_items["parent"].clone(),
        edge,
        version: (&edited.state).into(),
    }
}

impl Fixture {
    fn request(&self) -> ItemPropertyReadRequest {
        ItemPropertyReadRequest {
            owners: vec![
                ItemPropertyOwner::Edge {
                    id: self.edge.clone(),
                },
                ItemPropertyOwner::Item {
                    id: self.item.clone(),
                },
            ],
            paths: vec![
                path(&["profile"]),
                path(&["profile", "null"]),
                path(&["profile", "absent"]),
                path(&["profile", "rows"]),
                path(&["profile", "rows", "0"]),
                path(&["profile", "0"]),
                path(&["text"]),
                path(&["raw"]),
                path(&["raw", "a/b", ""]),
            ],
            expected: self.version.clone(),
        }
    }
}

async fn mixed_contract(store: &Store) {
    let fixture = seed(store).await;
    let mut request = fixture.request();
    request.owners.push(request.owners[0].clone());
    let page = store
        .item_properties(&fixture.space, &request)
        .await
        .unwrap();
    assert_eq!(page.version, request.expected);
    assert_eq!(
        page.entries
            .iter()
            .map(|entry| entry.owner.clone())
            .collect::<Vec<_>>(),
        request.owners
    );
    assert_eq!(page.entries[0], page.entries[2]);
    for entry in &page.entries {
        assert_eq!(
            entry
                .values
                .iter()
                .map(|value| value.path.clone())
                .collect::<Vec<_>>(),
            request.paths
        );
        assert_eq!(
            entry.values[0].value,
            Some(
                json!({"null": null, "0": "literal-key", "rows": [{"score": 1}], "label": "same owner"})
            )
        );
        assert_eq!(entry.values[1].value, Some(Value::Null));
        assert_eq!(entry.values[2].value, None);
        assert_eq!(entry.values[3].value, Some(json!([{"score": 1}])));
        assert_eq!(entry.values[4].value, None); // Strings are keys, not array indexes.
        assert_eq!(entry.values[5].value, Some(json!("literal-key")));
        assert_eq!(entry.values[6].value, Some(json!("editable text")));
        assert_eq!(
            entry.values[7].value,
            Some(json!({"a/b": {"": [null, u64::MAX, {"n": 7}]}}))
        );
        assert_eq!(
            entry.values[8].value,
            Some(json!([null, u64::MAX, {"n": 7}]))
        );
    }
    // No property definition was registered. Reads do not require a value index.
    let json = serde_json::to_value(&page).unwrap();
    assert!(
        json["entries"][0]["values"][1]
            .as_object()
            .unwrap()
            .contains_key("value")
    );
    assert!(
        !json["entries"][0]["values"][2]
            .as_object()
            .unwrap()
            .contains_key("value")
    );
    assert_eq!(
        serde_json::from_value::<ItemPropertiesPage>(json).unwrap(),
        page
    );

    // Only the selected owner JSON is needed; unrelated JSON and checkpoints may be unreadable.
    for (table, column, value) in [
        ("weft_item", "types", Expr::val("not-json")),
        ("weft_item_shard", "snapshot", Expr::val(vec![0_u8])),
    ] {
        let update = Query::update()
            .table(Alias::new(table))
            .value(Alias::new(column), value)
            .and_where(Expr::col(Alias::new("app_id")).eq(&fixture.space.app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&fixture.space.workspace_id))
            .to_owned();
        store.connection().execute(&update).await.unwrap();
    }
    let update = Query::update()
        .table(Alias::new("weft_item"))
        .value(Alias::new("properties"), "not-json")
        .and_where(Expr::col(Alias::new("app_id")).eq(&fixture.space.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&fixture.space.workspace_id))
        .and_where(Expr::col(Alias::new("item_id")).eq(&fixture.parent))
        .to_owned();
    store.connection().execute(&update).await.unwrap();
    assert_eq!(
        store
            .item_properties(&fixture.space, &request)
            .await
            .unwrap(),
        page
    );
}

async fn visibility_and_version_contract(store: &Store) {
    let fixture = seed(store).await;
    let mut request = fixture.request();
    let selected = store
        .item_children(&fixture.space, Some(&fixture.parent), "", 128)
        .await
        .unwrap();
    assert_eq!(selected.entries[0].item.id, fixture.item);
    let changed = store
        .item_mutate(
            &fixture.space,
            "change-after-page",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(fixture.item.clone()),
                key: "new".into(),
                value: Some(json!(true)),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        store.item_properties(&fixture.space, &request).await,
        Err(ItemError::StaleVersion)
    );
    request.expected = (&changed.state).into();
    assert_eq!(
        store
            .item_properties(&fixture.space, &request)
            .await
            .unwrap()
            .version,
        request.expected
    );
    let mut wrong_epoch = request.clone();
    wrong_epoch.expected.epoch = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        store.item_properties(&fixture.space, &wrong_epoch).await,
        Err(ItemError::StaleVersion)
    );

    for owner in [
        ItemPropertyOwner::Item {
            id: uuid::Uuid::new_v4().to_string(),
        },
        ItemPropertyOwner::Edge {
            id: uuid::Uuid::new_v4().to_string(),
        },
    ] {
        let mut missing = request.clone();
        missing.owners.push(owner);
        assert_eq!(
            store.item_properties(&fixture.space, &missing).await,
            Err(ItemError::NotFound)
        );
    }
    let other = seed(store).await;
    let mut cross_space = request.clone();
    cross_space.expected = other.version;
    assert_eq!(
        store.item_properties(&other.space, &cross_space).await,
        Err(ItemError::NotFound)
    );

    for (index, id) in [&fixture.parent, &fixture.item].into_iter().enumerate() {
        let dead = store
            .item_mutate(
                &fixture.space,
                &format!("delete-{index}"),
                None,
                &[ItemMutation::Delete {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            store.item_properties(&fixture.space, &request).await,
            Err(ItemError::StaleVersion)
        );
        request.expected = (&dead.state).into();
        // Both a dead Item and an otherwise alive Edge with a dead endpoint fail atomically.
        let mut dead_item = request.clone();
        dead_item.owners = vec![ItemPropertyOwner::Item { id: id.clone() }];
        assert_eq!(
            store.item_properties(&fixture.space, &dead_item).await,
            Err(ItemError::NotFound)
        );
        let mut hidden_edge = request.clone();
        hidden_edge.owners.truncate(1);
        assert_eq!(
            store.item_properties(&fixture.space, &hidden_edge).await,
            Err(ItemError::NotFound)
        );
        let restored = store
            .item_mutate(
                &fixture.space,
                &format!("restore-{index}"),
                None,
                &[ItemMutation::Restore {
                    item: ItemRef::Id(id.clone()),
                }],
            )
            .await
            .unwrap();
        request.expected = (&restored.state).into();
        store
            .item_properties(&fixture.space, &request)
            .await
            .unwrap();
    }
    let unlinked = store
        .item_mutate(
            &fixture.space,
            "unlink",
            None,
            &[ItemMutation::Unlink {
                edge_id: fixture.edge.clone(),
            }],
        )
        .await
        .unwrap();
    request.expected = (&unlinked.state).into();
    assert_eq!(
        store.item_properties(&fixture.space, &request).await,
        Err(ItemError::NotFound)
    );
}

async fn budget_contract(store: &Store) {
    let untouched = ItemSpaceKey {
        app_id: "property-reads".into(),
        workspace_id: uuid::Uuid::new_v4().to_string(),
    };
    let empty = ItemPropertyReadRequest {
        owners: vec![],
        paths: vec![],
        expected: ItemReadVersion {
            epoch: String::new(),
            change_head: 0,
        },
    };
    assert_eq!(
        store.item_properties(&untouched, &empty).await.unwrap(),
        ItemPropertiesPage {
            version: empty.expected,
            entries: vec![],
        }
    );
    let space_row = Query::select()
        .column(Alias::new("app_id"))
        .from(Alias::new("weft_item_space"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&untouched.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&untouched.workspace_id))
        .to_owned();
    assert!(
        store
            .connection()
            .query_one(&space_row)
            .await
            .unwrap()
            .is_none()
    );

    let fixture = seed(store).await;
    let mut request = fixture.request();
    request.owners = vec![request.owners[0].clone(); MAX_ITEM_PROPERTY_OWNERS];
    request.paths = vec![path(&["absent"]); MAX_ITEM_PROPERTY_PATHS];
    let page = store
        .item_properties(&fixture.space, &request)
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 128);
    assert_eq!(page.entries[0].values.len(), 32);
    let mut excess = request.clone();
    excess.owners.push(excess.owners[0].clone());
    assert_eq!(
        store.item_properties(&fixture.space, &excess).await,
        Err(ItemError::InvalidPage)
    );
    excess = request.clone();
    excess.paths.push(excess.paths[0].clone());
    assert_eq!(
        store.item_properties(&fixture.space, &excess).await,
        Err(ItemError::InvalidPage)
    );
    request = fixture.request();
    for invalid_path in [vec![], vec!["key".into(); 33]] {
        excess = request.clone();
        excess.paths = vec![invalid_path];
        assert_eq!(
            store.item_properties(&fixture.space, &excess).await,
            Err(ItemError::InvalidPage)
        );
    }
    excess = request.clone();
    excess.paths = vec![vec!["key".into(); 32]];
    store
        .item_properties(&fixture.space, &excess)
        .await
        .unwrap();
    excess.paths = vec![vec!["x".repeat(MAX_ITEM_COMMAND_BYTES)]];
    assert_eq!(
        store.item_properties(&fixture.space, &excess).await,
        Err(ItemError::Capacity)
    );
    excess = request.clone();
    excess.owners = vec![ItemPropertyOwner::Item {
        id: fixture.item.replace('-', ""),
    }];
    assert_eq!(
        store.item_properties(&fixture.space, &excess).await,
        Err(ItemError::InvalidKey)
    );
    excess = request.clone();
    excess.expected.change_head = u64::MAX;
    assert_eq!(
        store.item_properties(&fixture.space, &excess).await,
        Err(ItemError::InvalidVersion)
    );
    excess.expected.epoch = "bad-epoch".into();
    excess.expected.change_head = 0;
    assert_eq!(
        store.item_properties(&fixture.space, &excess).await,
        Err(ItemError::InvalidVersion)
    );

    // The selected owner is below 16 KiB, but repeated paths/owners exceed the page budget.
    let padded = store
        .item_mutate(
            &fixture.space,
            "large-value",
            None,
            &[ItemMutation::SetProperty {
                item: ItemRef::Id(fixture.item.clone()),
                key: "padding".into(),
                value: Some(json!("x".repeat(12 * 1024))),
            }],
        )
        .await
        .unwrap();
    request.expected = (&padded.state).into();
    request.owners = vec![
        ItemPropertyOwner::Item {
            id: fixture.item.clone()
        };
        10
    ];
    request.paths = vec![path(&["padding"]); 32];
    let page = store
        .item_properties(&fixture.space, &request)
        .await
        .unwrap();
    assert!(serde_json::to_vec(&page).unwrap().len() <= MAX_ITEM_PROPERTY_READ_BYTES);
    request.owners.push(request.owners[0].clone());
    assert_eq!(
        store.item_properties(&fixture.space, &request).await,
        Err(ItemError::Capacity)
    );

    request.owners.clear();
    request.paths.clear();
    assert!(
        store
            .item_properties(&fixture.space, &request)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    request.expected = fixture.version;
    assert_eq!(
        store.item_properties(&fixture.space, &request).await,
        Err(ItemError::StaleVersion)
    );
}

#[test]
fn strict_request_objects_reject_unknown_fields() {
    let request = json!({"owners": [{"kind": "item", "id": uuid::Uuid::new_v4().to_string()}], "paths": [["raw"]], "expected": {"epoch": uuid::Uuid::new_v4().to_string(), "change_head": 0}});
    for pointer in ["", "/owners/0", "/expected"] {
        let mut invalid = request.clone();
        invalid
            .pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("unknown".into(), json!(true));
        assert!(serde_json::from_value::<ItemPropertyReadRequest>(invalid).is_err());
    }
}

#[tokio::test]
async fn sqlite_mixed_values_without_indexes_or_body_reads() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    mixed_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_version_scope_and_owner_visibility_are_atomic() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    visibility_and_version_contract(&store).await;
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_raw_input_and_expanded_response_budgets() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    budget_contract(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_property_reads_contract() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    Store::migrate(&url).await.unwrap();
    let store = Store::open(&url).await.unwrap();
    visibility_and_version_contract(&store).await;
    budget_contract(&store).await;
    mixed_contract(&store).await;
    store.close().await.unwrap();
}
