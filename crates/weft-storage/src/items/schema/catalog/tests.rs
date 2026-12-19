use super::*;
use crate::{Store, StoreError};
use sea_orm::{Database, TransactionTrait};

async fn leaf_layout_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let conn = Database::connect(url).await.unwrap();
    let backend = conn.get_database_backend();
    {
        let name = QueryTable::String.name();
        let leaf_index = format!("{name}_path_leaf");
        for generated in [false, true] {
            let tx = conn.begin().await.unwrap();
            tx.execute(&Index::drop().name(&leaf_index).to_owned())
                .await
                .unwrap();
            tx.execute(
                &Table::alter()
                    .table(Alias::new(name))
                    .drop_column("leaf_key")
                    .to_owned(),
            )
            .await
            .unwrap();
            let mut column = ColumnDef::new("leaf_key");
            column.blob();
            if generated {
                // Full path bytes instead of the exact last component.
                column.generated(eav::text_bytes(backend, ""), false);
            }
            tx.execute(
                &Table::alter()
                    .table(Alias::new(name))
                    .add_column(&mut column)
                    .to_owned(),
            )
            .await
            .unwrap();
            if generated && backend == DbBackend::Postgres {
                let mut wrong = Index::create();
                wrong.name(&leaf_index).table(Alias::new(name));
                for &key in eav::LEAF {
                    if key == "leaf_key" {
                        wrong.col(eav::text_bytes(backend, ""));
                    } else {
                        wrong.col(Alias::new(key));
                    }
                }
                tx.execute(&wrong).await.unwrap();
            } else {
                // SQLite indexes the named column, including its altered formula.
                graph_index::leaf_index(&tx, name).await.unwrap();
            }
            tx.commit().await.unwrap();
            assert!(
                matches!(Store::open_existing(url).await, Err(StoreError::Schema)),
                "{name}, generated={generated}"
            );
            assert!(
                matches!(Store::check_offline(&conn).await, Err(StoreError::Schema)),
                "{name}, generated={generated}"
            );
        }
        let tx = conn.begin().await.unwrap();
        tx.execute(&Index::drop().name(&leaf_index).to_owned())
            .await
            .unwrap();
        tx.execute(
            &Table::alter()
                .table(Alias::new(name))
                .drop_column("leaf_key")
                .to_owned(),
        )
        .await
        .unwrap();
        tx.execute(
            &Table::alter()
                .table(Alias::new(name))
                .add_column(eav::leaf_column(backend))
                .to_owned(),
        )
        .await
        .unwrap();
        graph_index::leaf_index(&tx, name).await.unwrap();
        tx.commit().await.unwrap();
        Store::open_existing(url)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        Store::check_offline(&conn).await.unwrap();
    }
    conn.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_rejects_plain_and_divergent_leaf_keys() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("leaf.sqlite").display()
    );
    leaf_layout_contract(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_rejects_plain_and_divergent_leaf_keys() {
    leaf_layout_contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
}

async fn generated_shuffle_key_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let conn = Database::connect(url).await.unwrap();
    let tx = conn.begin().await.unwrap();
    let indexes: Vec<_> = REBUILD_STANDARD_INDEXES
        .iter()
        .copied()
        .filter(|(_, table, keys, _)| *table == "weft_item" && keys.contains(&"shuffle_key"))
        .collect();
    for &(name, _, _, _) in &indexes {
        tx.execute(&Index::drop().name(name).to_owned())
            .await
            .unwrap();
    }
    tx.execute(
        &Table::alter()
            .table("weft_item")
            .drop_column("shuffle_key")
            .to_owned(),
    )
    .await
    .unwrap();
    // PostgreSQL can index a stored generated column, SQLite can index a virtual one.
    let mut shuffle = ColumnDef::new("shuffle_key");
    shuffle.big_integer().not_null().generated(
        Expr::col("local_id"),
        tx.get_database_backend() == DbBackend::Postgres,
    );
    tx.execute(
        &Table::alter()
            .table("weft_item")
            .add_column(&mut shuffle)
            .to_owned(),
    )
    .await
    .unwrap();
    create_standard_indexes(&tx, &indexes).await.unwrap();
    tx.commit().await.unwrap();

    let open = Store::open_existing(url).await;
    let offline = Store::check_offline(&conn).await;
    assert_eq!(
        (
            matches!(open, Err(StoreError::Schema)),
            matches!(offline, Err(StoreError::Schema))
        ),
        (true, true),
        "both validators must reject a generated shuffle_key with otherwise valid indexes"
    );
    conn.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_rejects_generated_shuffle_key() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("shuffle.sqlite").display()
    );
    generated_shuffle_key_contract(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_rejects_generated_shuffle_key() {
    generated_shuffle_key_contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
}

async fn current_only_item_catalog(url: &str) {
    use crate::items::ItemSpaceKey;
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    let key = ItemSpaceKey {
        app_id: "catalog".into(),
        workspace_id: "current".into(),
    };
    store.item_state(&key).await.unwrap();
    store.close().await.unwrap();
    let conn = Database::connect(url).await.unwrap();
    let layout = layouts(conn.get_database_backend());
    assert_eq!(layout.len(), 26);
    for table in QueryTable::ALL {
        assert_eq!(
            layout[table.name()].columns.contains("valid_from"),
            matches!(
                table,
                QueryTable::Item | QueryTable::Edge | QueryTable::Definition
            ),
            "{}",
            table.name()
        );
    }

    async fn reject(url: &str, conn: &sea_orm::DatabaseConnection, case: &str) {
        assert!(
            matches!(Store::open_existing(url).await, Err(StoreError::Schema)),
            "{case}"
        );
        assert!(
            matches!(Store::check_offline(conn).await, Err(StoreError::Schema)),
            "{case}"
        );
    }
    for version in [21, SCHEMA_VERSION] {
        let update = Query::update()
            .table(space::Entity)
            .value(space::Column::SchemaVersion, version)
            .and_where(Expr::col(space::Column::AppId).eq(&key.app_id))
            .to_owned();
        assert_eq!(conn.execute(&update).await.unwrap().rows_affected(), 1);
        if version == 21 {
            reject(url, &conn, "v21").await;
        }
    }
    let retired = QueryTable::ALL
        .into_iter()
        .map(|table| format!("{}_history", table.name()));
    for name in [
        "weft_item_retainer",
        "weft_item_retention_budget",
        "weft_item_unexpected",
    ]
    .into_iter()
    .map(String::from)
    .chain(retired)
    {
        let table = Alias::new(&name);
        conn.execute(
            &Table::create()
                .table(table.clone())
                .col(ColumnDef::new("unused").integer())
                .to_owned(),
        )
        .await
        .unwrap();
        reject(url, &conn, &name).await;
        conn.execute(&Table::drop().table(table).to_owned())
            .await
            .unwrap();
    }
    Store::open_existing(url)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    Store::check_offline(&conn).await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_accepts_only_the_current_item_catalog() {
    let temp = tempfile::tempdir().unwrap();
    current_only_item_catalog(&format!(
        "sqlite://{}?mode=rwc",
        temp.path().join("catalog.sqlite").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_accepts_only_the_current_item_catalog() {
    current_only_item_catalog(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
}

async fn change_summary_layout_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let store = Store::open_existing(url).await.unwrap();
    let key = crate::items::ItemSpaceKey {
        app_id: "layout".into(),
        workspace_id: "current".into(),
    };
    store
        .item_mutate(
            &key,
            "create",
            None,
            &[crate::items::ItemMutation::Create {
                temp_id: "row".into(),
                kind: crate::items::ItemContentKind::Metadata,
                types: vec![],
                title: "row".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    store.close().await.unwrap();
    let conn = Database::connect(url).await.unwrap();
    for version in [20, 21, SCHEMA_VERSION] {
        conn.execute(
            &Query::update()
                .table(space::Entity)
                .value(space::Column::SchemaVersion, version)
                .to_owned(),
        )
        .await
        .unwrap();
        if version != SCHEMA_VERSION {
            assert!(matches!(
                Store::open_existing(url).await,
                Err(StoreError::Schema)
            ));
            assert!(matches!(
                Store::check_offline(&conn).await,
                Err(StoreError::Schema)
            ));
        }
    }
    Store::open_existing(url)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    conn.execute(
        &Table::alter()
            .table(operation::Entity)
            .drop_column(operation::Column::ChangeSummary)
            .to_owned(),
    )
    .await
    .unwrap();
    assert!(matches!(
        Store::open_existing(url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(
        Store::check_offline(&conn).await,
        Err(StoreError::Schema)
    ));
    conn.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_requires_current_schema_and_nullable_binary_operation_summary() {
    let dir = tempfile::tempdir().unwrap();
    change_summary_layout_contract(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("summary.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_requires_current_schema_and_nullable_binary_operation_summary() {
    change_summary_layout_contract(&std::env::var("WEFT_TEST_DATABASE_URL").unwrap()).await;
}
