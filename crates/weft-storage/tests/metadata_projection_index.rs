#![cfg(not(target_arch = "wasm32"))]

mod item_support;

#[path = "metadata_projection_index/owner_keys.rs"]
mod owner_keys;

#[path = "metadata_projection_index/old_owners.rs"]
mod old_owners;

use serde_json::json;
use weft_storage::{
    Store, StoreError,
    items::*,
    sea_orm::{
        ConnectionTrait, Database, DbBackend,
        sea_query::{Alias, ColumnDef, Expr, ExprTrait, Func, Index, Order, Query, Table},
    },
};

async fn column_types(connection: &impl ConnectionTrait, table: &str) -> Vec<(String, String)> {
    let mut query = Query::select();
    if connection.get_database_backend() == DbBackend::Sqlite {
        query
            .column(Alias::new("name"))
            .expr_as(Expr::col(Alias::new("type")), Alias::new("data_type"))
            .from_function(
                Func::cust(Alias::new("pragma_table_info")).arg(table),
                Alias::new("columns"),
            );
    } else {
        query
            .expr_as(Expr::col(Alias::new("column_name")), Alias::new("name"))
            .column(Alias::new("data_type"))
            .from((Alias::new("information_schema"), Alias::new("columns")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).eq(table));
    }
    query.order_by(Alias::new("name"), Order::Asc);
    connection
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "name").unwrap(),
                row.try_get::<String>("", "data_type")
                    .unwrap()
                    .to_ascii_lowercase(),
            )
        })
        .collect()
}

async fn empty_text_layout_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    let spaces = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("weft_item_space"))
        .limit(1)
        .to_owned();
    assert!(
        store
            .connection()
            .query_all(&spaces)
            .await
            .unwrap()
            .is_empty()
    );
    let columns = column_types(store.connection(), "weft_item_property").await;
    assert_eq!(columns.len(), 10);
    for (column, data_type) in &columns {
        let expected = if matches!(
            column.as_str(),
            "space_id" | "owner_kind" | "owner_key" | "path_id" | "valid_from"
        ) {
            if store.connection().get_database_backend() == DbBackend::Sqlite {
                "integer"
            } else {
                "bigint"
            }
        } else if matches!(
            column.as_str(),
            "entry_id" | "value_key" | "value_hash" | "value_data"
        ) {
            if store.connection().get_database_backend() == DbBackend::Sqlite {
                "blob"
            } else {
                "bytea"
            }
        } else {
            "text"
        };
        assert_eq!(data_type, expected, "column {column}");
    }
    store
        .connection()
        .execute(
            &Table::drop()
                .table(Alias::new("weft_item_property"))
                .to_owned(),
        )
        .await
        .unwrap();
    // Reproduce the old TEXT layout with every column and its owner/entry PK,
    // but no space row whose version could otherwise reject the database.
    let mut old = Table::create();
    old.table(Alias::new("weft_item_property"));
    for column in [
        "app_id",
        "workspace_id",
        "owner_kind",
        "owner_id",
        "entry_id",
        "path_key",
        "path",
        "value_kind",
        "value_key",
        "value_hash",
        "value_data",
        "valid_from",
    ] {
        old.col(ColumnDef::new(Alias::new(column)).text().not_null());
    }
    let mut primary = Index::create();
    for column in [
        "app_id",
        "workspace_id",
        "owner_kind",
        "owner_id",
        "entry_id",
    ] {
        primary.col(Alias::new(column));
    }
    old.primary_key(&mut primary);
    store.connection().execute(&old).await.unwrap();
    let before = column_types(store.connection(), "weft_item_property").await;
    assert!(before.iter().all(|(_, data_type)| data_type == "text"));
    store.close().await.unwrap();
    assert!(matches!(Store::open(url).await, Err(StoreError::Schema)));
    assert!(matches!(
        Store::open_existing(url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(Store::migrate(url).await, Err(StoreError::Schema)));
    let connection = Database::connect(url).await.unwrap();
    assert_eq!(
        column_types(&connection, "weft_item_property").await,
        before
    );
    assert!(connection.query_all(&spaces).await.unwrap().is_empty());
    connection.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_empty_text_property_layout_is_rejected_without_migration() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("old.db").display());
    empty_text_layout_contract(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_empty_text_property_layout_is_rejected_without_migration() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    empty_text_layout_contract(&url).await;
}

async fn empty_binary_time_layout_contract(url: &str, old_table: &str) {
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    let spaces = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("weft_item_space"))
        .limit(1)
        .to_owned();
    assert!(
        store
            .connection()
            .query_all(&spaces)
            .await
            .unwrap()
            .is_empty()
    );
    for table in ["weft_item_time", "weft_item_time_history"] {
        let columns = column_types(store.connection(), table).await;
        let expected = if store.connection().get_database_backend() == DbBackend::Sqlite {
            "integer"
        } else {
            "bigint"
        };
        assert_eq!(
            columns
                .iter()
                .find(|(name, _)| name == "time_key")
                .unwrap()
                .1,
            expected
        );
    }
    let columns = column_types(store.connection(), old_table).await;
    store
        .connection()
        .execute(&Table::drop().table(Alias::new(old_table)).to_owned())
        .await
        .unwrap();
    // Reproduce SQL11's exact column types, including compact UUID/dictionary
    // keys; only Time is binary. No space row can mask the physical check.
    let mut old = Table::create();
    old.table(Alias::new(old_table));
    for (name, data_type) in &columns {
        let old_name = if name == "owner_key" {
            "owner_id"
        } else {
            name
        };
        let mut column = ColumnDef::new(Alias::new(old_name));
        if name == "owner_kind" {
            column.text();
        } else if name == "owner_key"
            || name == "time_key"
            || matches!(data_type.as_str(), "blob" | "bytea")
        {
            column.blob();
        } else if matches!(data_type.as_str(), "integer" | "bigint") {
            column.big_integer();
        } else {
            assert_eq!(data_type, "text");
            column.text();
        }
        old.col(column.not_null());
    }
    let mut primary = Index::create();
    for name in ["space_id", "owner_kind", "owner_id", "path_id"] {
        primary.col(Alias::new(name));
    }
    if old_table.ends_with("_history") {
        primary
            .col(Alias::new("input_epoch"))
            .col(Alias::new("valid_from"));
    }
    old.primary_key(&mut primary);
    store.connection().execute(&old).await.unwrap();
    let before = column_types(store.connection(), old_table).await;
    store.close().await.unwrap();
    assert!(matches!(Store::open(url).await, Err(StoreError::Schema)));
    assert!(matches!(
        Store::open_existing(url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(Store::migrate(url).await, Err(StoreError::Schema)));
    let connection = Database::connect(url).await.unwrap();
    assert_eq!(column_types(&connection, old_table).await, before);
    assert!(connection.query_all(&spaces).await.unwrap().is_empty());
    connection.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_empty_binary_time_layouts_are_rejected_without_migration() {
    for table in ["weft_item_time", "weft_item_time_history"] {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}?mode=rwc", dir.path().join("old.db").display());
        empty_binary_time_layout_contract(&url, table).await;
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_empty_binary_time_layout_is_rejected_without_migration() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    empty_binary_time_layout_contract(&url, "weft_item_time").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_empty_binary_time_history_layout_is_rejected_without_migration() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    empty_binary_time_layout_contract(&url, "weft_item_time_history").await;
}

async fn assert_index_rows(
    store: &Store,
    key: &ItemSpaceKey,
    owners: &[(&str, &str)],
    expected: [usize; 3],
) {
    for (table, expected) in ["weft_item_type", "weft_item_property", "weft_item_presence"]
        .into_iter()
        .zip(expected)
    {
        for &(kind, id) in owners {
            let query = Query::select()
                .column(Alias::new("owner_key"))
                .from(Alias::new(table))
                .and_where(item_support::physical::scope(key))
                .and_where(item_support::physical::owner(key, kind, id))
                .to_owned();
            let rows = store.connection().query_all(&query).await.unwrap();
            assert_eq!(rows.len(), expected, "{table} rows for {kind}");
        }
    }
}

#[tokio::test]
async fn clearing_last_metadata_values_removes_item_and_edge_indexes() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let remote = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "metadata-projection-test".into(),
        workspace_id: "clear-last-values".into(),
    };
    let created = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("flag"),
                ItemMutation::Create {
                    temp_id: "parent".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![],
                    title: "parent".into(),
                    properties: ItemProperties::new(),
                    file: None,
                },
                ItemMutation::Create {
                    temp_id: "item".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec!["test:indexed".into()],
                    title: "item".into(),
                    properties: ItemProperties::from([("flag".into(), json!(true))]),
                    file: None,
                },
                ItemMutation::Link {
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("parent".into()),
                    child: ItemRef::Temp("item".into()),
                    relation: "test:link".into(),
                    types: vec!["test:indexed".into()],
                    name: "edge".into(),
                    properties: ItemProperties::from([("flag".into(), json!(true))]),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await
        .unwrap();
    let item_id = &created.created_items["item"];
    let edge_id = &created.created_edges["edge"];
    let owners = [("item", item_id.as_str()), ("edge", edge_id.as_str())];
    item_support::forward(&store, &remote, &key).await;
    for current in [&store, &remote] {
        assert_index_rows(current, &key, &owners, [1, 1, 1]).await;
    }

    // Empty incoming metadata must still replace every existing index row.
    store
        .item_mutate(
            &key,
            "clear",
            None,
            &[
                ItemMutation::RemoveType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "test:indexed".into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(item_id.clone()),
                    key: "flag".into(),
                    value: None,
                },
                ItemMutation::RemoveEdgeType {
                    edge_id: edge_id.clone(),
                    type_id: "test:indexed".into(),
                },
                ItemMutation::EditEdgeProperties {
                    edge_id: edge_id.clone(),
                    mutations: vec![ItemPropertyMutation::MapDelete {
                        path: vec![],
                        key: "flag".into(),
                    }],
                },
            ],
        )
        .await
        .unwrap();
    item_support::forward(&store, &remote, &key).await;
    for current in [&store, &remote] {
        assert_index_rows(current, &key, &owners, [0, 0, 0]).await;
        current.item_rebuild(&key).await.unwrap();
        assert_index_rows(current, &key, &owners, [0, 0, 0]).await;
    }
    remote.close().await.unwrap();
    store.close().await.unwrap();
}

fn metadata_item(name: &str, types: Vec<String>, properties: ItemProperties) -> ItemMutation {
    ItemMutation::Create {
        temp_id: name.into(),
        kind: ItemContentKind::Metadata,
        types,
        title: name.into(),
        properties,
        file: None,
    }
}

fn projection_batch() -> Vec<ItemMutation> {
    let mut mutations = vec![
        item_support::indexed_property("nested"),
        metadata_item("parent", vec![], ItemProperties::new()),
    ];
    let mut links = Vec::new();
    // Each business kind has 96 distinct type rows. Duplicate scalar members
    // collapse to 28 rows per small owner and 96 for the wide owner (180 total).
    // The three top-level properties have presence rows, with no container values.
    for ordinal in 0..4 {
        let name = format!("owner-{ordinal}");
        let mut types: Vec<_> = (0..24).map(|i| format!("test:batch-{i}")).collect();
        types.push(types[0].clone());
        let members: Vec<_> = (0..if ordinal == 3 { 96 } else { 28 })
            .flat_map(|i| {
                let value = format!("member-{i}");
                [value.clone(), value]
            })
            .collect();
        let properties = |kind: &str| {
            ItemProperties::from([
                ("nested".into(), json!({"members/~": members})),
                ("empty_object".into(), json!({})),
                (format!("{kind}_empty"), json!([])),
            ])
        };
        mutations.push(metadata_item(&name, types.clone(), properties("item")));
        links.push(ItemMutation::Link {
            temp_id: name.clone(),
            parent: ItemRef::Temp("parent".into()),
            child: ItemRef::Temp(name.clone()),
            relation: "test:batch".into(),
            types,
            name,
            properties: properties("edge"),
            order: ItemOrderTarget::End,
        });
    }
    mutations.extend(links);
    mutations
}

#[tokio::test]
async fn batched_item_and_edge_indexes_are_complete_before_returning() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "metadata-projection-test".into(),
        workspace_id: "batch-boundaries".into(),
    };
    let made = store
        .item_mutate(&key, "seed", None, &projection_batch())
        .await
        .unwrap();
    for (kind, owners) in [("item", &made.created_items), ("edge", &made.created_edges)] {
        for ordinal in 0..4 {
            let id = &owners[&format!("owner-{ordinal}")];
            let properties = if ordinal == 3 { 96 } else { 28 };
            assert_index_rows(&store, &key, &[(kind, id)], [24, properties, 3]).await;
            let query = Query::select()
                .column(Alias::new("value_kind"))
                .expr_as(
                    item_support::physical::column("weft_item_property", "path"),
                    Alias::new("path"),
                )
                .from(Alias::new("weft_item_property"))
                .and_where(item_support::physical::scope(&key))
                .and_where(item_support::physical::owner(&key, kind, id))
                .and_where(Expr::col(Alias::new("value_kind")).is_in(["array", "object"]))
                .to_owned();
            assert!(
                store
                    .connection()
                    .query_all(&query)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let presence = Query::select()
                .expr_as(
                    item_support::physical::column("weft_item_presence", "property_name"),
                    Alias::new("property_name"),
                )
                .from(Alias::new("weft_item_presence"))
                .and_where(item_support::physical::scope(&key))
                .and_where(item_support::physical::owner(&key, kind, id))
                .to_owned();
            let mut actual: Vec<String> = store
                .connection()
                .query_all(&presence)
                .await
                .unwrap()
                .into_iter()
                .map(|row| row.try_get("", "property_name").unwrap())
                .collect();
            let mut expected = vec![
                format!("{kind}_empty"),
                "empty_object".into(),
                "nested".into(),
            ];
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected, "top-level presence for {kind} {ordinal}");
        }
        for (member, ordinals) in [
            (27, vec![0, 1, 2, 3]),
            (79, vec![3]),
            (80, vec![3]),
            (95, vec![3]),
            (96, vec![]),
        ] {
            let filter = ItemFilter {
                types: vec!["test:batch-23".into()],
                properties: vec![ItemPropertyFilter {
                    path: vec!["nested".into(), "members/~".into()],
                    operator: ItemPropertyOperator::Eq,
                    value: ItemScalar::String(format!("member-{member}")),
                }],
            };
            let query = if kind == "item" {
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::And {
                        predicates: vec![ItemPredicate::Filter { filter }],
                    },
                    order: vec![],
                }
            } else {
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: made.created_items["parent"].clone(),
                        relation: "test:batch".into(),
                    },
                    predicate: ItemPredicate::ScopeEdge {
                        predicate: filter.into(),
                    },
                    order: vec![],
                }
            };
            let mut after = String::new();
            let mut actual = Vec::new();
            for page_index in 0..4 {
                let page = store.item_query(&key, &query, &after, 2).await.unwrap();
                assert!(page.entries.len() <= 2);
                actual.extend(
                    page.entries
                        .into_iter()
                        .map(|entry| entry.edge.map_or(entry.item.id, |edge| edge.id)),
                );
                if !page.has_more {
                    break;
                }
                assert!(page_index < 3, "bounded fixture did not finish pagination");
                assert_ne!(after, page.through);
                after = page.through;
            }
            let mut expected: Vec<_> = ordinals
                .into_iter()
                .map(|i| owners[&format!("owner-{i}")].clone())
                .collect();
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected, "exact {kind} query for {member}");
        }

        // Only the new definition is dirty. Reconcile must discover these
        // existing Item/Edge users through their independently projected presence.
        let before = store.item_state(&key).await.unwrap();
        let incompatible = metadata_item(
            "incompatible",
            vec![PROPERTY_SCHEMA_TYPE.into()],
            ItemProperties::from([(
                "definition".into(),
                json!({"name": format!("{kind}_empty"), "value_index": false, "value_type": "string",
                    "cardinality": "one", "ref_types": []}),
            )]),
        );
        assert_eq!(
            store
                .item_mutate(&key, &format!("schema-{kind}"), None, &[incompatible])
                .await,
            Err(ItemError::SchemaViolation)
        );
        assert_eq!(store.item_state(&key).await.unwrap(), before);
    }
    store.close().await.unwrap();
}

#[tokio::test]
async fn later_mutation_failure_rolls_back_batched_projection() {
    let store = Store::open("sqlite::memory:").await.unwrap();
    let key = ItemSpaceKey {
        app_id: "metadata-projection-test".into(),
        workspace_id: "batch-rollback".into(),
    };
    let seed = store
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("flag"),
                metadata_item(
                    "existing",
                    vec!["test:existing".into()],
                    ItemProperties::from([("flag".into(), json!(true))]),
                ),
            ],
        )
        .await
        .unwrap();
    let id = &seed.created_items["existing"];
    let before = store.item_get(&key, id).await.unwrap();
    let mut mutations = vec![
        ItemMutation::RemoveType {
            item: ItemRef::Id(id.clone()),
            type_id: "test:existing".into(),
        },
        ItemMutation::SetProperty {
            item: ItemRef::Id(id.clone()),
            key: "flag".into(),
            value: None,
        },
    ];
    mutations.extend(projection_batch());
    // The missing owner is resolved only after the valid create/link prefix
    // has projected full batches and tails inside this same transaction.
    mutations.push(ItemMutation::Delete {
        item: ItemRef::Id(uuid::Uuid::new_v4().to_string()),
    });
    assert_eq!(
        store.item_mutate(&key, "attempt", None, &mutations).await,
        Err(ItemError::NotFound)
    );
    assert_eq!(store.item_state(&key).await.unwrap(), seed.state);
    assert_eq!(store.item_get(&key, id).await.unwrap(), before);
    assert_index_rows(&store, &key, &[("item", id)], [1, 1, 1]).await;
    assert_index_rows(
        &store,
        &key,
        &[("item", &seed.created_items["index-flag"])],
        [1, 0, 1],
    )
    .await;
    for table in ["weft_item_type", "weft_item_property", "weft_item_presence"] {
        let query = Query::select()
            .column(Alias::new("owner_key"))
            .from(Alias::new(table))
            .and_where(item_support::physical::scope(&key))
            .and_where(
                Expr::col(Alias::new("owner_kind"))
                    .ne(item_support::physical::owner_kind("item"))
                    .or(item_support::physical::column(table, "owner_id").is_null())
                    .or(item_support::physical::column(table, "owner_id").is_not_in(
                        seed.created_items
                            .values()
                            .map(|id| item_support::physical::uuid(id)),
                    )),
            )
            .to_owned();
        assert!(
            store
                .connection()
                .query_all(&query)
                .await
                .unwrap()
                .is_empty()
        );
    }
    mutations.pop();
    let created_items = mutations
        .iter()
        .filter(|mutation| matches!(mutation, ItemMutation::Create { .. }))
        .count();
    let retried = store
        .item_mutate(&key, "attempt", None, &mutations)
        .await
        .unwrap();
    assert_eq!(retried.created_items.len(), created_items);
    assert_eq!(retried.created_edges.len(), 4);
    assert_index_rows(&store, &key, &[("item", id)], [0, 0, 0]).await;
    store.close().await.unwrap();
}
