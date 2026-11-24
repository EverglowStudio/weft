//! Empty SQL12 owners must be rejected before initialization can repair them.
use super::*;

async fn empty_uuid_owner_layout(url: &str, table: &str) {
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    let spaces = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("weft_item_space"))
        .to_owned();
    assert!(
        store
            .connection()
            .query_all(&spaces)
            .await
            .unwrap()
            .is_empty()
    );
    let columns = column_types(store.connection(), table).await;
    store
        .connection()
        .execute(&Table::drop().table(Alias::new(table)).to_owned())
        .await
        .unwrap();
    let mut old = Table::create();
    old.table(Alias::new(table));
    for (name, data_type) in &columns {
        if name == "local_id" {
            continue;
        }
        let mut column = ColumnDef::new(Alias::new(if name == "owner_key" {
            "owner_id"
        } else {
            name
        }));
        if name == "owner_kind" {
            column.text();
        } else if name == "owner_key"
            || matches!(data_type.as_str(), "blob" | "bytea" | "varbinary_blob")
        {
            column.blob();
        } else {
            match data_type.as_str() {
                "integer" | "bigint" => {
                    column.big_integer();
                }
                "boolean" => {
                    column.boolean();
                }
                "text" => {
                    column.text();
                }
                "varchar" => {
                    column.string();
                }
                other => panic!("unexpected owner column {name}: {other}"),
            }
        }
        old.col(&mut column);
    }
    let mut primary = Index::create();
    let owner = table.strip_suffix("_history").unwrap_or(table);
    let keys: &[&str] = match owner {
        "weft_item" => &["space_id", "item_id"],
        "weft_item_edge" => &["space_id", "edge_id"],
        "weft_item_eav_int" => &[
            "space_id",
            "path_id",
            "value_hi",
            "value_int",
            "owner_kind",
            "owner_id",
        ],
        _ => unreachable!(),
    };
    for name in keys {
        primary.col(Alias::new(*name));
    }
    if table.ends_with("_history") {
        primary
            .col(Alias::new("input_epoch"))
            .col(Alias::new("valid_from"));
    }
    old.primary_key(&mut primary);
    store.connection().execute(&old).await.unwrap();
    let before = column_types(store.connection(), table).await;
    assert!(
        !before
            .iter()
            .any(|(name, _)| matches!(name.as_str(), "local_id" | "owner_key"))
    );
    store.close().await.unwrap();
    match Store::open(url).await {
        Err(StoreError::Schema) => {}
        Ok(opened) => {
            opened.close().await.unwrap();
            panic!("old owner layout unexpectedly opened: {table}");
        }
        Err(error) => panic!("old owner layout wrong open error for {table}: {error:?}"),
    }
    assert!(matches!(
        Store::open_existing(url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(Store::migrate(url).await, Err(StoreError::Schema)));
    let connection = Database::connect(url).await.unwrap();
    assert_eq!(column_types(&connection, table).await, before);
    assert!(connection.query_all(&spaces).await.unwrap().is_empty());
    connection.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_empty_uuid_owner_layouts_are_rejected_without_migration() {
    for table in [
        "weft_item",
        "weft_item_edge",
        "weft_item_eav_int",
        "weft_item_eav_int_history",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("owners.db").display()
        );
        empty_uuid_owner_layout(&url, table).await;
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh empty isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_empty_uuid_owner_layout_is_rejected_without_migration() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
    empty_uuid_owner_layout(&url, "weft_item_eav_int").await;
}
