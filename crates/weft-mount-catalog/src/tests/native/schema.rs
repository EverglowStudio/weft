use super::*;
use sea_orm::sea_query::{Alias, Index};

#[tokio::test]
async fn schema_nine_strictly_rejects_eight_legacy_rows_and_missing_native_layout() {
    tokio::time::timeout(WAIT, async {
        let f = configured(100).await;
        entities::metadata::Entity::update_many()
            .col_expr(entities::metadata::Column::SchemaVersion, Expr::val(8))
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(f.store.connection())
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::open(&f.store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            CatalogStore::initialize(&f.store).await,
            Err(CatalogError::Schema)
        ));
        assert_eq!(
            entities::metadata::Entity::find_by_id(1)
                .one(f.store.connection())
                .await
                .unwrap()
                .unwrap()
                .schema_version,
            8
        );
        let tx = f.catalog.begin().await.unwrap();
        assert!(
            CatalogStore::derived_file_in_use(&tx, &f.old.hash)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        entities::metadata::Entity::update_many()
            .col_expr(
                entities::metadata::Column::SchemaVersion,
                Expr::val(crate::schema::VERSION),
            )
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(f.store.connection())
            .await
            .unwrap();
        let legacy = Alias::new("weft_mount_derived_node");
        f.store
            .connection()
            .execute(
                Table::create()
                    .table(legacy.clone())
                    .col(sea_orm::sea_query::ColumnDef::new(Alias::new("id")).integer()),
            )
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::open(&f.store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            CatalogStore::initialize(&f.store).await,
            Err(CatalogError::Schema)
        ));
        f.store
            .connection()
            .execute(Table::drop().table(legacy))
            .await
            .unwrap();
        for (name, table, columns, unique) in [
            (
                "weft_mount_attributes_file",
                "weft_mount_attributes",
                vec!["mount_id", "file_id"],
                true,
            ),
            (
                "weft_mount_xattr_name",
                "weft_mount_xattr",
                vec!["mount_id", "file_id", "name"],
                true,
            ),
            (
                "weft_mount_inode_links",
                "weft_mount_entry",
                vec![
                    "mount_id",
                    "file_id",
                    "native_incarnation",
                    "reserved",
                    "live_name",
                ],
                false,
            ),
        ] {
            f.store
                .connection()
                .execute(Index::drop().name(name))
                .await
                .unwrap();
            assert!(matches!(
                CatalogStore::open(&f.store).await,
                Err(CatalogError::Schema)
            ));
            assert!(matches!(
                CatalogStore::initialize(&f.store).await,
                Err(CatalogError::Schema)
            ));
            let mut correct = Index::create();
            correct.name(name).table(Alias::new(table));
            for column in columns {
                correct.col(Alias::new(column));
            }
            if unique {
                correct.unique();
            }
            f.store.connection().execute(&correct).await.unwrap();
            CatalogStore::open(&f.store).await.unwrap();
        }
        f.close().await;
        for table in [
            "weft_mount_xattr",
            "weft_mount_attributes",
            "weft_mount_native",
        ] {
            // Each missing-table case starts with an otherwise complete layout.
            let f = configured(100).await;
            f.store
                .connection()
                .execute(Table::drop().table(Alias::new(table)))
                .await
                .unwrap();
            assert!(matches!(
                CatalogStore::open(&f.store).await,
                Err(CatalogError::Schema)
            ));
            assert!(matches!(
                CatalogStore::initialize(&f.store).await,
                Err(CatalogError::Schema)
            ));
            f.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn schema_thirteen_strictly_rejects_v12_without_mutating_metadata() {
    tokio::time::timeout(WAIT, async {
        assert_eq!(crate::schema::VERSION, 13);
        let f = configured(100).await;
        entities::metadata::Entity::update_many()
            .col_expr(entities::metadata::Column::SchemaVersion, Expr::val(12))
            .filter(entities::metadata::Column::Id.eq(1))
            .exec(f.store.connection())
            .await
            .unwrap();
        assert!(matches!(
            CatalogStore::open(&f.store).await,
            Err(CatalogError::Schema)
        ));
        assert!(matches!(
            CatalogStore::initialize(&f.store).await,
            Err(CatalogError::Schema)
        ));
        let tx = f.catalog.begin().await.unwrap();
        assert!(
            CatalogStore::derived_file_in_use(&tx, &f.old.hash)
                .await
                .is_err()
        );
        tx.rollback().await.unwrap();
        // Verify fail-closed rejection never rewrites or upgrades the old version row.
        assert_eq!(
            entities::metadata::Entity::find_by_id(1)
                .one(f.store.connection())
                .await
                .unwrap()
                .unwrap()
                .schema_version,
            12
        );
        f.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_platform_without_a_mount_catalog_has_no_materialized_file_obligations() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&format!(
        "sqlite:{}",
        dir.path().join("platform.sqlite").display()
    ))
    .await
    .unwrap();
    let tx = CatalogStore::new(&store).begin().await.unwrap();
    assert!(
        !CatalogStore::derived_file_in_use(&tx, &"1".repeat(64))
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    store.close().await.unwrap();
}
