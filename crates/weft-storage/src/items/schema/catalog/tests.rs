use super::*;
use crate::{Store, StoreError};
use sea_orm::{Database, TransactionTrait};

async fn leaf_layout_contract(url: &str) {
    Store::migrate(url).await.unwrap();
    let conn = Database::connect(url).await.unwrap();
    let backend = conn.get_database_backend();
    for name in [
        QueryTable::String.name().to_owned(),
        QueryTable::String.history(),
    ] {
        let leaf_index = format!("{name}_path_leaf");
        for generated in [false, true] {
            let tx = conn.begin().await.unwrap();
            tx.execute(&Index::drop().name(&leaf_index).to_owned())
                .await
                .unwrap();
            tx.execute(
                &Table::alter()
                    .table(Alias::new(&name))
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
                    .table(Alias::new(&name))
                    .add_column(&mut column)
                    .to_owned(),
            )
            .await
            .unwrap();
            if generated && backend == DbBackend::Postgres {
                let mut wrong = Index::create();
                wrong.name(&leaf_index).table(Alias::new(&name));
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
                graph_index::leaf_index(&tx, &name).await.unwrap();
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
                .table(Alias::new(&name))
                .drop_column("leaf_key")
                .to_owned(),
        )
        .await
        .unwrap();
        tx.execute(
            &Table::alter()
                .table(Alias::new(&name))
                .add_column(eav::leaf_column(backend))
                .to_owned(),
        )
        .await
        .unwrap();
        graph_index::leaf_index(&tx, &name).await.unwrap();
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
async fn sqlite_rejects_plain_and_divergent_live_and_history_leaf_keys() {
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
async fn postgres_rejects_plain_and_divergent_live_and_history_leaf_keys() {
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
