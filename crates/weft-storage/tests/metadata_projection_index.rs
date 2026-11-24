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

async fn strict_typed_layout(url: &str) {
    if url.starts_with("postgres") {
        Store::migrate(url).await.unwrap();
    }
    let store = Store::open(url).await.unwrap();
    store.close().await.unwrap();
    let conn = Database::connect(url).await.unwrap();
    for (break_layout, restore) in [
        (
            "DROP INDEX weft_item_edge_natural",
            "CREATE UNIQUE INDEX weft_item_edge_natural ON weft_item_edge(space_id,edge_id)",
        ),
        (
            "DROP INDEX weft_item_title",
            "CREATE INDEX weft_item_title ON weft_item(space_id,alive,title_sort,item_id)",
        ),
        (
            "DROP INDEX weft_item_hash_obligation",
            "CREATE INDEX weft_item_hash_obligation ON weft_item(file_hash,space_id,item_id)",
        ),
        (
            "CREATE INDEX weft_mount_graph_id ON weft_item_edge(space_id,parent_key,relation_id,alive,edge_id)",
            "DROP INDEX weft_mount_graph_id",
        ),
        (
            "CREATE UNIQUE INDEX narrowed_int ON weft_item_eav_int(space_id,path_id)",
            "DROP INDEX narrowed_int",
        ),
        (
            "ALTER TABLE weft_item_eav_int_history ADD COLUMN extra_required BIGINT NOT NULL",
            "ALTER TABLE weft_item_eav_int_history DROP COLUMN extra_required",
        ),
        (
            "ALTER TABLE weft_item_shard ADD COLUMN extra_required BIGINT NOT NULL",
            "ALTER TABLE weft_item_shard DROP COLUMN extra_required",
        ),
        (
            "ALTER TABLE weft_item RENAME COLUMN shuffle_key TO missing_shuffle",
            "ALTER TABLE weft_item RENAME COLUMN missing_shuffle TO shuffle_key",
        ),
        (
            "ALTER TABLE weft_item_eav_date RENAME TO missing_eav_date",
            "ALTER TABLE missing_eav_date RENAME TO weft_item_eav_date",
        ),
        (
            "ALTER TABLE weft_item_eav_real_history RENAME TO missing_real_history",
            "ALTER TABLE missing_real_history RENAME TO weft_item_eav_real_history",
        ),
        (
            "DROP INDEX weft_item_eav_int_owner",
            "CREATE INDEX weft_item_eav_int_owner ON weft_item_eav_int(space_id,owner_kind,owner_key,path_id)",
        ),
    ] {
        conn.execute_unprepared(break_layout).await.unwrap();
        assert!(
            matches!(Store::open(url).await, Err(StoreError::Schema)),
            "{break_layout}"
        );
        assert!(
            matches!(Store::open_existing(url).await, Err(StoreError::Schema)),
            "{break_layout}"
        );
        assert!(
            matches!(Store::check_offline(&conn).await, Err(StoreError::Schema)),
            "{break_layout}"
        );
        conn.execute_unprepared(restore).await.unwrap();
    }
    conn.close().await.unwrap();
    Store::open_existing(url)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn sqlite_typed_empty_layout_all_product_entry_points() {
    let dir = tempfile::tempdir().unwrap();
    strict_typed_layout(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("typed.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_typed_empty_layout_all_product_entry_points() {
    strict_typed_layout(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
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
    assert!(
        column_types(store.connection(), "weft_item_property")
            .await
            .is_empty()
    );
    let columns = column_types(store.connection(), "weft_item_eav_str").await;
    for name in ["value_key", "value_rest"] {
        assert!(
            columns
                .iter()
                .any(|(n, t)| n == name && matches!(t.as_str(), "blob" | "bytea"))
        );
    }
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
    assert!(matches!(
        Store::check_offline(&connection).await,
        Err(StoreError::Schema)
    ));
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
    for table in ["weft_item_eav_date", "weft_item_eav_date_history"] {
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
    for table in ["weft_item_eav_date", "weft_item_eav_date_history"] {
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
    empty_binary_time_layout_contract(&url, "weft_item_eav_date").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_empty_binary_time_history_layout_is_rejected_without_migration() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    empty_binary_time_layout_contract(&url, "weft_item_eav_date_history").await;
}

async fn assert_index_rows(
    store: &Store,
    key: &ItemSpaceKey,
    owners: &[(&str, &str)],
    expected: [usize; 3],
) {
    for &(kind, id) in owners {
        for (tables, count) in [
            (&["weft_item_type"][..], expected[0]),
            (
                &[
                    "weft_item_eav_int",
                    "weft_item_eav_real",
                    "weft_item_eav_str",
                ][..],
                expected[1],
            ),
            (&["weft_item_presence"][..], expected[2]),
        ] {
            let mut actual = 0;
            for &table in tables {
                let query = Query::select()
                    .column(Alias::new("owner_key"))
                    .from(Alias::new(table))
                    .and_where(item_support::physical::scope(key))
                    .and_where(item_support::physical::owner(key, kind, id))
                    .to_owned();
                actual += store.connection().query_all(&query).await.unwrap().len();
            }
            assert_eq!(actual, count, "{tables:?} rows for {kind}");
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
            // Each indexed witness is a member string at the nested path.
            let select = Query::select()
                .column(Alias::new("value_key"))
                .from(Alias::new("weft_item_eav_str"))
                .and_where(item_support::physical::scope(&key))
                .and_where(item_support::physical::owner(&key, kind, id))
                .and_where(
                    item_support::physical::column("weft_item_eav_str", "path")
                        .eq(r#"["nested","members/~"]"#),
                )
                .to_owned();
            assert_eq!(
                store.connection().query_all(&select).await.unwrap().len(),
                properties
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
        item: ItemRef::Id(uuid::Uuid::now_v7().to_string()),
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
    for table in [
        "weft_item_type",
        "weft_item_eav_int",
        "weft_item_eav_real",
        "weft_item_eav_str",
        "weft_item_presence",
    ] {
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

#[derive(Default)]
struct PhaseCounts {
    counts: std::sync::Mutex<std::collections::BTreeMap<String, usize>>,
}

struct PhaseVisitor<'a>(&'a std::sync::Mutex<std::collections::BTreeMap<String, usize>>);

impl tracing::field::Visit for PhaseVisitor<'_> {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "phase" {
            *self.0.lock().unwrap().entry(value.to_owned()).or_default() += 1;
        }
    }

    fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
}

impl tracing::Subscriber for PhaseCounts {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "weft_storage::items::apply_timing"
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut PhaseVisitor(&self.counts));
    }

    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

async fn table_count(store: &Store, table: &str) -> i64 {
    let query = Query::select()
        .expr_as(Func::count(Expr::val(1)), Alias::new("c"))
        .from(Alias::new(table))
        .to_owned();
    store
        .connection()
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get::<i64>("", "c")
        .unwrap()
}

async fn stage3_batch_projection_contract(source_url: &str) {
    use std::sync::Arc;
    use tracing::instrument::WithSubscriber;

    let key = ItemSpaceKey {
        app_id: "stage3-batch-projection".into(),
        workspace_id: format!("ws-{}", uuid::Uuid::now_v7()),
    };
    let source = if source_url == "sqlite::memory:" {
        Store::open(source_url).await.unwrap()
    } else {
        Store::migrate(source_url).await.unwrap();
        Store::open_existing(source_url).await.unwrap()
    };
    let peer = Store::open("sqlite::memory:").await.unwrap();

    let seed = source
        .item_mutate(
            &key,
            "seed",
            None,
            &[
                item_support::indexed_property("tag"),
                metadata_item("parent", vec!["test:folder".into()], ItemProperties::new()),
            ],
        )
        .await
        .unwrap();
    let parent_id = seed.created_items["parent"].clone();
    item_support::forward(&source, &peer, &key).await;

    // 512 new items (> 500 BULK_INSERT_ROWS) + 512 new edges to an existing parent.
    let mut batch = Vec::with_capacity(1024);
    for index in 0..512 {
        batch.push(metadata_item(
            &format!("item-{index}"),
            vec!["test:node".into()],
            ItemProperties::from([("tag".into(), json!(format!("v-{index}")))]),
        ));
    }
    for index in 0..512 {
        batch.push(ItemMutation::Link {
            temp_id: format!("edge-{index}"),
            parent: ItemRef::Id(parent_id.clone()),
            child: ItemRef::Temp(format!("item-{index}")),
            relation: "contains".into(),
            types: vec!["test:link".into()],
            name: format!("e-{index}"),
            properties: ItemProperties::from([("tag".into(), json!(format!("e-{index}")))]),
            order: ItemOrderTarget::End,
        });
    }

    let local_counts = Arc::new(PhaseCounts::default());
    let applied = source
        .item_mutate(&key, "batch-512", None, &batch)
        .with_subscriber(local_counts.clone())
        .await
        .unwrap();
    assert_eq!(applied.created_items.len(), 512);
    assert_eq!(applied.created_edges.len(), 512);
    {
        let counts = local_counts.counts.lock().unwrap();
        let endpoint_reads = counts.get("endpoint_read").copied().unwrap_or(0);
        let owner_reads = counts.get("owner_read").copied().unwrap_or(0);
        let owner_writes = counts.get("owner_write").copied().unwrap_or(0);
        assert!(
            endpoint_reads <= 1,
            "expected <= 1 EndpointRead SELECT for 520-edge local batch, got {endpoint_reads}"
        );
        assert_eq!(
            owner_reads, 0,
            "expected 0 OwnerRead SELECTs for newly created local items/edges, got {owner_reads}"
        );
        assert!(
            owner_writes <= 4,
            "expected <= 4 multi-value OwnerWrite INSERTs for 520 items + 520 edges, got {owner_writes}"
        );
    }

    let sync_counts = Arc::new(PhaseCounts::default());
    item_support::forward(&source, &peer, &key)
        .with_subscriber(sync_counts.clone())
        .await;
    {
        let counts = sync_counts.counts.lock().unwrap();
        let endpoint_reads = counts.get("endpoint_read").copied().unwrap_or(0);
        assert!(
            endpoint_reads <= 1,
            "expected <= 1 EndpointRead SELECT for 520-edge sync receive, got {endpoint_reads}"
        );
    }

    // active_retainers == 0 bypasses all *_history writes on update.
    let first_item = applied.created_items["item-0"].clone();
    let first_edge = applied.created_edges["edge-0"].clone();
    source
        .item_mutate(
            &key,
            "edit-unretained",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(first_item.clone()),
                    key: "tag".into(),
                    value: Some(json!("updated-unretained")),
                },
                ItemMutation::SetEdgeName {
                    edge_id: first_edge.clone(),
                    name: "updated-edge-unretained".into(),
                },
            ],
        )
        .await
        .unwrap();
    for history_table in [
        "weft_item_history",
        "weft_item_edge_history",
        "weft_item_type_history",
        "weft_item_eav_int_history",
        "weft_item_eav_real_history",
        "weft_item_eav_str_history",
        "weft_item_presence_history",
    ] {
        assert_eq!(
            table_count(&source, history_table).await,
            0,
            "expected zero before-image rows in {history_table} with no active retainer"
        );
    }

    // active_retainers > 0 still captures exact before-images on update.
    let retained = source
        .item_retain_current(&key, "retainer-1")
        .await
        .unwrap();
    source
        .item_mutate(
            &key,
            "edit-retained",
            None,
            &[
                ItemMutation::SetProperty {
                    item: ItemRef::Id(first_item.clone()),
                    key: "tag".into(),
                    value: Some(json!("updated-retained")),
                },
                ItemMutation::SetEdgeName {
                    edge_id: first_edge.clone(),
                    name: "updated-edge-retained".into(),
                },
            ],
        )
        .await
        .unwrap();
    assert!(table_count(&source, "weft_item_history").await > 0);
    assert!(table_count(&source, "weft_item_edge_history").await > 0);
    assert!(table_count(&source, "weft_item_eav_str_history").await > 0);
    source.item_release_retained(&retained).await.unwrap();
    source.item_prune_retained(&key, 128).await.unwrap();

    // Live batched projection matches from_genesis full rebuild on every table count and state.
    let live_state = source.item_state(&key).await.unwrap();
    let mut live_counts = Vec::new();
    for table in [
        "weft_item",
        "weft_item_edge",
        "weft_item_type",
        "weft_item_eav_int",
        "weft_item_eav_real",
        "weft_item_eav_str",
        "weft_item_presence",
    ] {
        live_counts.push((table, table_count(&source, table).await));
    }
    source.item_rebuild_from_genesis(&key).await.unwrap();
    assert_eq!(source.item_state(&key).await.unwrap(), live_state);
    for (table, expected) in live_counts {
        assert_eq!(
            table_count(&source, table).await,
            expected,
            "table {table} row count mismatch after item_rebuild_from_genesis"
        );
    }
    assert_eq!(
        source
            .item_get(&key, &first_item)
            .await
            .unwrap()
            .unwrap()
            .properties["tag"],
        json!("updated-retained")
    );

    source.close().await.unwrap();
    peer.close().await.unwrap();
}

#[tokio::test]
async fn stage3_batch_projection_endpoint_budget_retainer_bypass_and_genesis_parity() {
    stage3_batch_projection_contract("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_stage3_batch_projection_endpoint_budget_retainer_bypass_and_genesis_parity() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    stage3_batch_projection_contract(&url).await;
}

type SnapshotItem = (Vec<u8>, i64, String, String, String, bool, String, String);
type SnapshotEdge = (
    Vec<u8>,
    String,
    Vec<u8>,
    Vec<u8>,
    String,
    String,
    Vec<u8>,
    bool,
    String,
    String,
);
#[derive(Debug, PartialEq, Eq, Ord, PartialOrd, serde::Serialize)]
enum ScalarImage {
    Int(i64, i64, i64),
    Real(u64, i64),
    String(Vec<u8>, Vec<u8>, i64),
}
type SnapshotProperty = (i64, Vec<u8>, String, ScalarImage);

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
struct ProjectionSnapshot {
    items: Vec<SnapshotItem>,
    edges: Vec<SnapshotEdge>,
    types: Vec<(i64, Vec<u8>, String)>,
    properties: Vec<SnapshotProperty>,
    value_routes: Vec<(String, i64, Vec<u8>, i64)>,
    presence: Vec<(i64, Vec<u8>, String)>,
    references: Vec<(i64, Vec<u8>, String, Vec<u8>)>,
    times: Vec<(i64, Vec<u8>, String, i64)>,
    definitions: Vec<(Vec<u8>, String, String, bool, String)>,
    issues: Vec<(String, Vec<u8>, Vec<u8>, String)>,
}

async fn snapshot_projections(store: &Store, key: &ItemSpaceKey) -> ProjectionSnapshot {
    use std::collections::HashMap;

    let conn = store.connection();
    let space_query = Query::select()
        .column(Alias::new("space_id"))
        .from(Alias::new("weft_item_space_key"))
        .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
        .to_owned();
    let space_id: i64 = conn
        .query_one(&space_query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "space_id")
        .unwrap();

    let mut names = HashMap::<i64, String>::new();
    let name_query = Query::select()
        .columns([Alias::new("name_id"), Alias::new("name")])
        .from(Alias::new("weft_item_name"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&name_query).await.unwrap() {
        names.insert(
            row.try_get("", "name_id").unwrap(),
            row.try_get("", "name").unwrap(),
        );
    }

    let mut paths = HashMap::<i64, String>::new();
    let path_query = Query::select()
        .columns([Alias::new("path_id"), Alias::new("path")])
        .from(Alias::new("weft_item_path"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&path_query).await.unwrap() {
        paths.insert(
            row.try_get("", "path_id").unwrap(),
            row.try_get("", "path").unwrap(),
        );
    }

    let mut item_ids = HashMap::<i64, Vec<u8>>::new();
    let mut items = Vec::new();
    let item_query = Query::select()
        .columns([
            Alias::new("local_id"),
            Alias::new("item_id"),
            Alias::new("shuffle_key"),
            Alias::new("doc_id"),
            Alias::new("kind"),
            Alias::new("types"),
            Alias::new("alive"),
            Alias::new("title"),
            Alias::new("properties"),
        ])
        .from(Alias::new("weft_item"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&item_query).await.unwrap() {
        let local_id: i64 = row.try_get("", "local_id").unwrap();
        let item_id: Vec<u8> = row.try_get("", "item_id").unwrap();
        item_ids.insert(local_id, item_id.clone());
        items.push((
            item_id,
            row.try_get("", "shuffle_key").unwrap(),
            row.try_get("", "doc_id").unwrap(),
            row.try_get("", "kind").unwrap(),
            row.try_get("", "types").unwrap(),
            row.try_get("", "alive").unwrap(),
            row.try_get("", "title").unwrap(),
            row.try_get("", "properties").unwrap(),
        ));
    }
    items.sort();

    let mut edge_ids = HashMap::<i64, Vec<u8>>::new();
    let mut edges = Vec::new();
    let edge_query = Query::select()
        .columns([
            Alias::new("local_id"),
            Alias::new("edge_id"),
            Alias::new("doc_id"),
            Alias::new("parent_key"),
            Alias::new("child_key"),
            Alias::new("parent_id"),
            Alias::new("child_id"),
            Alias::new("relation_id"),
            Alias::new("types"),
            Alias::new("position"),
            Alias::new("alive"),
            Alias::new("name"),
            Alias::new("properties"),
        ])
        .from(Alias::new("weft_item_edge"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&edge_query).await.unwrap() {
        let local_id: i64 = row.try_get("", "local_id").unwrap();
        let edge_id: Vec<u8> = row.try_get("", "edge_id").unwrap();
        let relation_id: i64 = row.try_get("", "relation_id").unwrap();
        let parent = item_ids[&row.try_get::<i64>("", "parent_key").unwrap()].clone();
        let child = item_ids[&row.try_get::<i64>("", "child_key").unwrap()].clone();
        assert_eq!(parent, row.try_get::<Vec<u8>>("", "parent_id").unwrap());
        assert_eq!(child, row.try_get::<Vec<u8>>("", "child_id").unwrap());
        edge_ids.insert(local_id, edge_id.clone());
        edges.push((
            edge_id,
            row.try_get("", "doc_id").unwrap(),
            parent,
            child,
            names[&relation_id].clone(),
            row.try_get("", "types").unwrap(),
            row.try_get("", "position").unwrap(),
            row.try_get("", "alive").unwrap(),
            row.try_get("", "name").unwrap(),
            row.try_get("", "properties").unwrap(),
        ));
    }
    edges.sort();

    let query = Query::select()
        .columns(["path_id", "address", "hint", "occurrences"])
        .from("weft_item_value_route")
        .and_where(Expr::col("space_id").eq(space_id))
        .to_owned();
    let mut value_routes = Vec::new();
    for row in conn.query_all(&query).await.unwrap() {
        value_routes.push((
            paths[&row.try_get("", "path_id").unwrap()].clone(),
            row.try_get("", "address").unwrap(),
            row.try_get("", "hint").unwrap(),
            row.try_get("", "occurrences").unwrap(),
        ));
    }
    value_routes.sort();
    let resolve_owner = |owner_kind: i64, owner_key: i64| -> Vec<u8> {
        if owner_kind == 0 {
            item_ids[&owner_key].clone()
        } else {
            edge_ids[&owner_key].clone()
        }
    };

    let mut types = Vec::new();
    let type_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("type_id"),
        ])
        .from(Alias::new("weft_item_type"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&type_query).await.unwrap() {
        let owner_kind: i64 = row.try_get("", "owner_kind").unwrap();
        let owner_key: i64 = row.try_get("", "owner_key").unwrap();
        let type_id: i64 = row.try_get("", "type_id").unwrap();
        types.push((
            owner_kind,
            resolve_owner(owner_kind, owner_key),
            names[&type_id].clone(),
        ));
    }
    types.sort();

    let mut properties = Vec::new();
    for (table, columns) in [
        (
            "weft_item_eav_int",
            &["value_hi", "value_int", "address"][..],
        ),
        ("weft_item_eav_real", &["value_real", "address"][..]),
        (
            "weft_item_eav_str",
            &["value_key", "value_rest", "slot"][..],
        ),
    ] {
        let query = Query::select()
            .columns(
                ["owner_kind", "owner_key", "path_id"]
                    .into_iter()
                    .chain(columns.iter().copied())
                    .map(Alias::new),
            )
            .from(Alias::new(table))
            .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
            .to_owned();
        for row in conn.query_all(&query).await.unwrap() {
            let kind: i64 = row.try_get("", "owner_kind").unwrap();
            let value = match table {
                "weft_item_eav_int" => ScalarImage::Int(
                    row.try_get("", "value_hi").unwrap(),
                    row.try_get("", "value_int").unwrap(),
                    row.try_get("", "address").unwrap(),
                ),
                "weft_item_eav_real" => ScalarImage::Real(
                    row.try_get::<f64>("", "value_real").unwrap().to_bits(),
                    row.try_get("", "address").unwrap(),
                ),
                _ => ScalarImage::String(
                    row.try_get("", "value_key").unwrap(),
                    row.try_get("", "value_rest").unwrap(),
                    row.try_get("", "slot").unwrap(),
                ),
            };
            properties.push((
                kind,
                resolve_owner(kind, row.try_get("", "owner_key").unwrap()),
                paths[&row.try_get::<i64>("", "path_id").unwrap()].clone(),
                value,
            ));
        }
    }
    properties.sort();

    let mut presence = Vec::new();
    let presence_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("property_id"),
        ])
        .from(Alias::new("weft_item_presence"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&presence_query).await.unwrap() {
        let owner_kind: i64 = row.try_get("", "owner_kind").unwrap();
        let owner_key: i64 = row.try_get("", "owner_key").unwrap();
        let property_id: i64 = row.try_get("", "property_id").unwrap();
        presence.push((
            owner_kind,
            resolve_owner(owner_kind, owner_key),
            names[&property_id].clone(),
        ));
    }
    presence.sort();

    let mut references = Vec::new();
    let ref_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("property_id"),
            Alias::new("target_id"),
        ])
        .from(Alias::new("weft_item_eav_ref"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&ref_query).await.unwrap() {
        let owner_kind: i64 = row.try_get("", "owner_kind").unwrap();
        let owner_key: i64 = row.try_get("", "owner_key").unwrap();
        let property_id: i64 = row.try_get("", "property_id").unwrap();
        references.push((
            owner_kind,
            resolve_owner(owner_kind, owner_key),
            names[&property_id].clone(),
            row.try_get("", "target_id").unwrap(),
        ));
    }
    references.sort();

    let mut times = Vec::new();
    let time_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_key"),
            Alias::new("path_id"),
            Alias::new("time_key"),
        ])
        .from(Alias::new("weft_item_eav_date"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&time_query).await.unwrap() {
        let owner_kind: i64 = row.try_get("", "owner_kind").unwrap();
        let owner_key: i64 = row.try_get("", "owner_key").unwrap();
        let path_id: i64 = row.try_get("", "path_id").unwrap();
        times.push((
            owner_kind,
            resolve_owner(owner_kind, owner_key),
            paths[&path_id].clone(),
            row.try_get("", "time_key").unwrap(),
        ));
    }
    times.sort();

    let mut definitions = Vec::new();
    let def_query = Query::select()
        .columns([
            Alias::new("item_id"),
            Alias::new("kind"),
            Alias::new("name_id"),
            Alias::new("active"),
            Alias::new("definition"),
        ])
        .from(Alias::new("weft_item_definition"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&def_query).await.unwrap() {
        let name_id: i64 = row.try_get("", "name_id").unwrap();
        definitions.push((
            row.try_get("", "item_id").unwrap(),
            row.try_get("", "kind").unwrap(),
            names[&name_id].clone(),
            row.try_get("", "active").unwrap(),
            row.try_get("", "definition").unwrap(),
        ));
    }
    definitions.sort();

    let mut issues = Vec::new();
    let issue_query = Query::select()
        .columns([
            Alias::new("owner_kind"),
            Alias::new("owner_id"),
            Alias::new("schema_id"),
            Alias::new("code"),
        ])
        .from(Alias::new("weft_item_schema_issue"))
        .and_where(Expr::col(Alias::new("space_id")).eq(space_id))
        .to_owned();
    for row in conn.query_all(&issue_query).await.unwrap() {
        issues.push((
            row.try_get("", "owner_kind").unwrap(),
            row.try_get("", "owner_id").unwrap(),
            row.try_get("", "schema_id").unwrap(),
            row.try_get("", "code").unwrap(),
        ));
    }
    issues.sort();

    ProjectionSnapshot {
        items,
        edges,
        types,
        properties,
        value_routes,
        presence,
        references,
        times,
        definitions,
        issues,
    }
}

async fn stage3_partial_projection_contract(source_url: &str) {
    let key = ItemSpaceKey {
        app_id: "stage3-partial-projection".into(),
        workspace_id: format!("ws-{}", uuid::Uuid::now_v7()),
    };
    let source = if source_url == "sqlite::memory:" {
        Store::open(source_url).await.unwrap()
    } else {
        Store::migrate(source_url).await.unwrap();
        Store::open_existing(source_url).await.unwrap()
    };
    let peer = Store::open("sqlite::memory:").await.unwrap();

    let mut seed_ops = vec![
        item_support::indexed_property("ordinal"),
        item_support::indexed_property("profile"),
        item_support::indexed_property("notes"),
        item_support::indexed_property("when"),
        item_support::indexed_property("refs"),
    ];
    let item_count = 8usize;
    for idx in 0..item_count {
        seed_ops.push(metadata_item(
            &format!("item-{idx}"),
            vec!["test:alpha".into(), "test:beta".into()],
            ItemProperties::from([
                ("ordinal".into(), json!(idx as i64)),
                ("unindexed".into(), json!(format!("u-{idx}"))),
                (
                    "profile".into(),
                    json!({
                        "meta": {"score": idx as i64, "label": format!("lbl-{idx}")},
                        "tags": [format!("t0-{idx}"), format!("t1-{idx}")],
                    }),
                ),
                ("when".into(), json!("2026-01-01T00:00:00Z")),
            ]),
        ));
    }
    for idx in 1..item_count {
        seed_ops.push(ItemMutation::Link {
            temp_id: format!("edge-{idx}"),
            parent: ItemRef::Temp("item-0".into()),
            child: ItemRef::Temp(format!("item-{idx}")),
            relation: "contains".into(),
            types: vec!["test:edge_a".into()],
            name: format!("edge-{idx}"),
            properties: ItemProperties::from([
                ("ordinal".into(), json!(idx as i64)),
                (
                    "profile".into(),
                    json!({"meta": {"rank": idx as i64}, "tags": ["e0"]}),
                ),
            ]),
            order: ItemOrderTarget::End,
        });
    }
    let seed = source
        .item_mutate(&key, "seed-34", None, &seed_ops)
        .await
        .unwrap();
    let item_ids: Vec<String> = (0..item_count)
        .map(|idx| seed.created_items[&format!("item-{idx}")].clone())
        .collect();
    let edge_ids: Vec<String> = (1..item_count)
        .map(|idx| seed.created_edges[&format!("edge-{idx}")].clone())
        .collect();

    let mut init_text_ops = Vec::new();
    for item_id in &item_ids {
        init_text_ops.push(ItemMutation::EditProperties {
            item: ItemRef::Id(item_id.clone()),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: "notes".into(),
                value: ItemPropertyValue::Text("seed-text".into()),
            }],
        });
    }
    for edge_id in &edge_ids {
        init_text_ops.push(ItemMutation::EditEdgeProperties {
            edge_id: edge_id.clone(),
            mutations: vec![ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: "notes".into(),
                value: ItemPropertyValue::Text("edge-text".into()),
            }],
        });
    }
    source
        .item_mutate(&key, "init-text", None, &init_text_ops)
        .await
        .unwrap();

    let mut text_lens: Vec<u32> = vec![9; item_count + edge_ids.len()];
    let mut list_lens: Vec<u32> = vec![2; item_count];
    list_lens.extend(vec![1; edge_ids.len()]);
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_rand = || -> u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut retained_handle: Option<RetainedItemInput> = None;
    let mut retained_expected: Option<Vec<ItemEntry>> = None;
    let retained_query = ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: vec!["test:alpha".into()],
            properties: vec![],
        }
        .into(),
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
    };

    let total_edits = 1000usize;
    let batch_size = 20usize;
    for batch_idx in 0..(total_edits / batch_size) {
        if batch_idx == 20 {
            retained_expected = Some(
                source
                    .item_query(&key, &retained_query, "", 128)
                    .await
                    .unwrap()
                    .entries,
            );
            retained_handle = Some(
                source
                    .item_retain_current(&key, "s34-retainer")
                    .await
                    .unwrap(),
            );
        } else if batch_idx == 35
            && let Some(handle) = retained_handle.take()
        {
            let point = ItemReadPoint::Retained(handle.clone());
            let retained_actual = source
                .item_query_at(&key, &point, &retained_query, "", 128)
                .await
                .unwrap()
                .entries;
            assert_eq!(
                retained_actual,
                retained_expected.take().unwrap(),
                "retained snapshot diverged under partial projection updates"
            );
            source.item_release_retained(&handle).await.unwrap();
            source.item_prune_retained(&key, 128).await.unwrap();
        }
        let mut mutations = Vec::with_capacity(batch_size);
        for step in 0..batch_size {
            let op_index = batch_idx * batch_size + step;
            let is_edge = (next_rand() % 4) == 0;
            let kind_pick = next_rand() % 11;
            if !is_edge {
                let slot = (next_rand() as usize) % item_count;
                let target_id = item_ids[slot].clone();
                let mutation = match kind_pick {
                    0 => ItemMutation::EditProperties {
                        item: ItemRef::Id(target_id),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: "ordinal".into(),
                            value: ItemPropertyValue::Json(json!(op_index as i64)),
                        }],
                    },
                    1 => ItemMutation::EditProperties {
                        item: ItemRef::Id(target_id),
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: vec![
                                ItemPropertyPathSegment::Key("profile".into()),
                                ItemPropertyPathSegment::Key("meta".into()),
                            ],
                            key: format!("k{}", next_rand() % 5),
                            value: ItemPropertyValue::Json(json!(op_index as i64)),
                        }],
                    },
                    2 => ItemMutation::EditProperties {
                        item: ItemRef::Id(target_id),
                        mutations: vec![ItemPropertyMutation::MapDelete {
                            path: vec![
                                ItemPropertyPathSegment::Key("profile".into()),
                                ItemPropertyPathSegment::Key("meta".into()),
                            ],
                            key: format!("k{}", next_rand() % 5),
                        }],
                    },
                    3 => {
                        let pos = (next_rand() as u32) % (list_lens[slot] + 1);
                        list_lens[slot] += 1;
                        ItemMutation::EditProperties {
                            item: ItemRef::Id(target_id),
                            mutations: vec![ItemPropertyMutation::ListInsert {
                                path: vec![
                                    ItemPropertyPathSegment::Key("profile".into()),
                                    ItemPropertyPathSegment::Key("tags".into()),
                                ],
                                index: pos,
                                values: vec![ItemPropertyValue::Json(json!(format!(
                                    "v{op_index}"
                                )))],
                            }],
                        }
                    }
                    4 if list_lens[slot] > 0 => {
                        let pos = (next_rand() as u32) % list_lens[slot];
                        list_lens[slot] -= 1;
                        ItemMutation::EditProperties {
                            item: ItemRef::Id(target_id),
                            mutations: vec![ItemPropertyMutation::ListDelete {
                                path: vec![
                                    ItemPropertyPathSegment::Key("profile".into()),
                                    ItemPropertyPathSegment::Key("tags".into()),
                                ],
                                index: pos,
                                len: 1,
                            }],
                        }
                    }
                    5 => {
                        let pos = (next_rand() as u32) % (text_lens[slot] + 1);
                        text_lens[slot] += 2;
                        ItemMutation::EditProperties {
                            item: ItemRef::Id(target_id),
                            mutations: vec![ItemPropertyMutation::TextInsert {
                                path: vec![ItemPropertyPathSegment::Key("notes".into())],
                                index: pos,
                                text: "ab".into(),
                            }],
                        }
                    }
                    6 if text_lens[slot] > 1 => {
                        let pos = (next_rand() as u32) % (text_lens[slot] - 1);
                        text_lens[slot] -= 1;
                        ItemMutation::EditProperties {
                            item: ItemRef::Id(target_id),
                            mutations: vec![ItemPropertyMutation::TextDelete {
                                path: vec![ItemPropertyPathSegment::Key("notes".into())],
                                index: pos,
                                len: 1,
                            }],
                        }
                    }
                    7 => {
                        let ref_a = item_ids[(next_rand() as usize) % item_count].clone();
                        let ref_b = item_ids[(next_rand() as usize) % item_count].clone();
                        let val = if next_rand() % 3 == 0 {
                            None
                        } else {
                            Some(json!([ref_a, ref_b]))
                        };
                        ItemMutation::SetProperty {
                            item: ItemRef::Id(target_id),
                            key: "refs".into(),
                            value: val,
                        }
                    }
                    8 => {
                        let day = 1 + (next_rand() % 28);
                        let val = if next_rand() % 4 == 0 {
                            None
                        } else {
                            Some(json!(format!("2026-03-{day:02}T12:00:00Z")))
                        };
                        ItemMutation::SetProperty {
                            item: ItemRef::Id(target_id),
                            key: "when".into(),
                            value: val,
                        }
                    }
                    9 => {
                        let type_name = format!("test:dyn_{}", next_rand() % 4);
                        if next_rand() % 2 == 0 {
                            ItemMutation::AddType {
                                item: ItemRef::Id(target_id),
                                type_id: type_name,
                            }
                        } else {
                            ItemMutation::RemoveType {
                                item: ItemRef::Id(target_id),
                                type_id: type_name,
                            }
                        }
                    }
                    _ => ItemMutation::SetTitle {
                        item: ItemRef::Id(target_id),
                        title: format!("title-{op_index}"),
                    },
                };
                mutations.push(mutation);
            } else {
                let edge_idx = (next_rand() as usize) % edge_ids.len();
                let slot = item_count + edge_idx;
                let edge_id = edge_ids[edge_idx].clone();
                let mutation = match kind_pick % 6 {
                    0 => ItemMutation::EditEdgeProperties {
                        edge_id,
                        mutations: vec![ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: "ordinal".into(),
                            value: ItemPropertyValue::Json(json!(op_index as i64)),
                        }],
                    },
                    1 => {
                        let pos = (next_rand() as u32) % (list_lens[slot] + 1);
                        list_lens[slot] += 1;
                        ItemMutation::EditEdgeProperties {
                            edge_id,
                            mutations: vec![ItemPropertyMutation::ListInsert {
                                path: vec![
                                    ItemPropertyPathSegment::Key("profile".into()),
                                    ItemPropertyPathSegment::Key("tags".into()),
                                ],
                                index: pos,
                                values: vec![ItemPropertyValue::Json(json!(format!(
                                    "e{op_index}"
                                )))],
                            }],
                        }
                    }
                    2 => {
                        let pos = (next_rand() as u32) % (text_lens[slot] + 1);
                        text_lens[slot] += 1;
                        ItemMutation::EditEdgeProperties {
                            edge_id,
                            mutations: vec![ItemPropertyMutation::TextInsert {
                                path: vec![ItemPropertyPathSegment::Key("notes".into())],
                                index: pos,
                                text: "z".into(),
                            }],
                        }
                    }
                    3 => ItemMutation::EditEdgeProperties {
                        edge_id,
                        mutations: vec![if next_rand() % 3 == 0 {
                            ItemPropertyMutation::MapDelete {
                                path: Vec::new(),
                                key: "refs".into(),
                            }
                        } else {
                            ItemPropertyMutation::MapSet {
                                path: Vec::new(),
                                key: "refs".into(),
                                value: ItemPropertyValue::Json(json!(
                                    item_ids[(next_rand() as usize) % item_count]
                                )),
                            }
                        }],
                    },
                    4 => {
                        let type_name = format!("test:edge_dyn_{}", next_rand() % 3);
                        if next_rand() % 2 == 0 {
                            ItemMutation::AddEdgeType {
                                edge_id,
                                type_id: type_name,
                            }
                        } else {
                            ItemMutation::RemoveEdgeType {
                                edge_id,
                                type_id: type_name,
                            }
                        }
                    }
                    _ => ItemMutation::SetEdgeName {
                        edge_id,
                        name: format!("ename-{op_index}"),
                    },
                };
                mutations.push(mutation);
            }
        }
        source
            .item_mutate(&key, &format!("s34-batch-{batch_idx:03}"), None, &mutations)
            .await
            .unwrap();
    }

    if source.connection().get_database_backend() == DbBackend::Sqlite {
        use weft_storage::sea_orm::Statement;
        source
            .connection()
            .execute_raw(Statement::from_string(
                DbBackend::Sqlite,
                "CREATE TEMP TABLE _s34_counts (tbl TEXT NOT NULL, op TEXT NOT NULL, cnt INTEGER NOT NULL, PRIMARY KEY (tbl, op))".to_owned(),
            ))
            .await
            .unwrap();
        for tbl in [
            "weft_item_type",
            "weft_item_eav_int",
            "weft_item_eav_real",
            "weft_item_eav_str",
            "weft_item_value_route",
            "weft_item_presence",
            "weft_item_eav_ref",
            "weft_item_eav_date",
        ] {
            for op in ["INSERT", "UPDATE", "DELETE"] {
                let sql = format!(
                    "CREATE TEMP TRIGGER _s34_{tbl}_{op} AFTER {op} ON {tbl} BEGIN \
                     INSERT INTO _s34_counts(tbl, op, cnt) VALUES ('{tbl}', '{op}', 1) \
                     ON CONFLICT(tbl, op) DO UPDATE SET cnt = cnt + 1; END;"
                );
                source
                    .connection()
                    .execute_raw(Statement::from_string(DbBackend::Sqlite, sql))
                    .await
                    .unwrap();
            }
        }
        source
            .item_mutate(
                &key,
                "s34-single-prop-budget",
                None,
                &[ItemMutation::EditProperties {
                    item: ItemRef::Id(item_ids[0].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: "ordinal".into(),
                        value: ItemPropertyValue::Json(json!(999_999)),
                    }],
                }],
            )
            .await
            .unwrap();
        let rows = source
            .connection()
            .query_all_raw(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT tbl, op, cnt FROM _s34_counts".to_owned(),
            ))
            .await
            .unwrap();
        let mut total_index_writes = 0i64;
        for row in rows {
            let tbl: String = row.try_get("", "tbl").unwrap();
            let op: String = row.try_get("", "op").unwrap();
            let cnt: i64 = row.try_get("", "cnt").unwrap();
            assert!(
                matches!(tbl.as_str(), "weft_item_eav_int" | "weft_item_eav_date"),
                "modifying one existing scalar indexed property must not rewrite {tbl}"
            );
            if op != "DELETE" {
                total_index_writes += cnt;
            }
        }
        assert!(
            total_index_writes <= 2,
            "expected <= 2 written index rows for 1 modified integer property, got {total_index_writes}"
        );

        source
            .connection()
            .execute_raw(Statement::from_string(
                DbBackend::Sqlite,
                "DELETE FROM _s34_counts".to_owned(),
            ))
            .await
            .unwrap();
        source
            .item_mutate(
                &key,
                "s34-unindexed-prop-budget",
                None,
                &[ItemMutation::EditProperties {
                    item: ItemRef::Id(item_ids[0].clone()),
                    mutations: vec![ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: "unindexed".into(),
                        value: ItemPropertyValue::Json(json!("u-updated")),
                    }],
                }],
            )
            .await
            .unwrap();
        let unindexed_rows = source
            .connection()
            .query_all_raw(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT tbl, op, cnt FROM _s34_counts".to_owned(),
            ))
            .await
            .unwrap();
        assert!(
            unindexed_rows.is_empty(),
            "modifying one existing unindexed property must write 0 index rows, got {unindexed_rows:?}"
        );
    }

    item_support::forward(&source, &peer, &key).await;

    let live_source = snapshot_projections(&source, &key).await;
    let live_peer = snapshot_projections(&peer, &key).await;
    assert_eq!(
        live_source, live_peer,
        "peer live typed projection diverged from source"
    );

    let checkpoint_state = source.item_rebuild(&key).await.unwrap();
    let checkpoint = snapshot_projections(&source, &key).await;
    assert_eq!(live_source, checkpoint);
    let genesis_state = source.item_rebuild_from_genesis(&key).await.unwrap();
    assert_eq!(checkpoint_state, genesis_state);
    let rebuilt_source = snapshot_projections(&source, &key).await;
    let digest =
        |projection: &ProjectionSnapshot| blake3::hash(&serde_json::to_vec(projection).unwrap());
    let checkpoint_digest = digest(&checkpoint);
    let genesis_digest = digest(&rebuilt_source);
    assert_eq!(checkpoint_digest, genesis_digest);
    eprintln!(
        "twelve-table logical projection: checkpoint={checkpoint_digest} genesis={genesis_digest}"
    );
    assert_eq!(
        live_source, rebuilt_source,
        "source live partial projection diverged from item_rebuild_from_genesis"
    );

    peer.item_rebuild_from_genesis(&key).await.unwrap();
    let rebuilt_peer = snapshot_projections(&peer, &key).await;
    assert_eq!(
        live_peer, rebuilt_peer,
        "peer live partial projection diverged from item_rebuild_from_genesis"
    );

    source.close().await.unwrap();
    peer.close().await.unwrap();
}

#[tokio::test]
async fn stage3_partial_projection_random_1000_edits_and_genesis_parity() {
    stage3_partial_projection_contract("sqlite::memory:").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_stage3_partial_projection_random_1000_edits_and_genesis_parity() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    stage3_partial_projection_contract(&url).await;
}
