#![cfg(not(target_arch = "wasm32"))]

mod item_support;

use serde_json::json;
use weft_storage::{
    Store, StoreError,
    items::*,
    sea_orm::{
        ConnectionTrait, Database, DbBackend,
        sea_query::{Alias, ColumnDef, Expr, ExprTrait, Func, Index, Order, Query, Table},
    },
};

async fn property_column_types(connection: &impl ConnectionTrait) -> Vec<(String, String)> {
    let mut query = Query::select();
    if connection.get_database_backend() == DbBackend::Sqlite {
        query
            .column(Alias::new("name"))
            .expr_as(Expr::col(Alias::new("type")), Alias::new("data_type"))
            .from_function(
                Func::cust(Alias::new("pragma_table_info")).arg("weft_item_property"),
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
            .and_where(Expr::col(Alias::new("table_name")).eq("weft_item_property"));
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
    let columns = property_column_types(store.connection()).await;
    assert_eq!(columns.len(), 11);
    for (column, data_type) in &columns {
        let expected = if matches!(
            column.as_str(),
            "entry_id" | "path_key" | "value_key" | "value_hash" | "value_data"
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
    for (column, _) in &columns {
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
    let before = property_column_types(store.connection()).await;
    assert!(before.iter().all(|(_, data_type)| data_type == "text"));
    store.close().await.unwrap();
    assert!(matches!(Store::open(url).await, Err(StoreError::Schema)));
    assert!(matches!(
        Store::open_existing(url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(Store::migrate(url).await, Err(StoreError::Schema)));
    let connection = Database::connect(url).await.unwrap();
    assert_eq!(property_column_types(&connection).await, before);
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

async fn assert_index_rows(
    store: &Store,
    key: &ItemSpaceKey,
    owners: &[(&str, &str)],
    expected: usize,
) {
    for table in ["weft_item_type", "weft_item_property"] {
        for &(kind, id) in owners {
            let query = Query::select()
                .column(Alias::new("owner_id"))
                .from(Alias::new(table))
                .and_where(Expr::col(Alias::new("app_id")).eq(&key.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&key.workspace_id))
                .and_where(Expr::col(Alias::new("owner_kind")).eq(kind))
                .and_where(Expr::col(Alias::new("owner_id")).eq(id))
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
        assert_index_rows(current, &key, &owners, 1).await;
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
        assert_index_rows(current, &key, &owners, 0).await;
        current.item_rebuild(&key).await.unwrap();
        assert_index_rows(current, &key, &owners, 0).await;
    }
    remote.close().await.unwrap();
    store.close().await.unwrap();
}
