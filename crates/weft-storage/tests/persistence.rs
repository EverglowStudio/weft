#![cfg(not(target_arch = "wasm32"))]

use weft_storage::{
    Store, StoreError,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn assert_platform_tables_only(store: &Store) {
    let rows = store
        .connection()
        .query_all(
            Query::select()
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("table")),
        )
        .await
        .unwrap();
    let names: Vec<String> = rows
        .iter()
        .map(|row| row.try_get("", "name").unwrap())
        .collect();
    assert!(names.iter().any(|name| name == "weft_metadata"));
    let item_tables = [
        "weft_item_space",
        "weft_item_space_key",
        "weft_item_name",
        "weft_item_path",
        "weft_item_operation",
        "weft_item_shard",
        "weft_item_shard_checkpoint",
        "weft_item_shard_tail",
        "weft_item_fragment_chunk",
        "weft_item_body_clock",
        "weft_item",
        "weft_item_edge",
        "weft_item_local_file",
        "weft_item_body_state",
        "weft_item_body_update",
        "weft_item_type",
        "weft_item_eav_int",
        "weft_item_eav_real",
        "weft_item_eav_str",
        "weft_item_value_route",
        "weft_item_presence",
        "weft_item_eav_ref",
        "weft_item_eav_date",
        "weft_item_definition",
        "weft_item_schema_issue",
        "weft_item_retainer",
        "weft_item_retention_budget",
        "weft_item_history",
        "weft_item_edge_history",
        "weft_item_type_history",
        "weft_item_eav_int_history",
        "weft_item_eav_real_history",
        "weft_item_eav_str_history",
        "weft_item_value_route_history",
        "weft_item_presence_history",
        "weft_item_eav_ref_history",
        "weft_item_eav_date_history",
        "weft_item_definition_history",
    ];
    assert_eq!(
        names
            .iter()
            .filter(|name| name.starts_with("weft_item"))
            .count(),
        item_tables.len()
    );
    for name in item_tables {
        assert!(names.iter().any(|table| table == name));
    }
    for name in [
        "weft_document_workspace",
        "weft_document",
        "weft_document_inbox",
        "weft_document_checkpoint",
        "weft_document_receipt",
        "weft_job",
        "weft_job_quota",
        "weft_demo_job",
        "weft_demo_job_quota",
        "weft_counter",
        "weft_receipt",
        "weft_replica_workspace",
        "weft_replica_fact",
        "weft_replica_cursor",
    ] {
        assert!(
            !names.iter().any(|table| table == name),
            "platform created demo table {name}"
        );
    }
}

#[tokio::test]
async fn sqlite_identity_documents_survive_reopen_without_demo_schema() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("platform.db");
    let url = format!("sqlite:{}", file.display());
    let store = Store::open(&url).await.unwrap();
    assert_platform_tables_only(&store).await;
    let identity = store.identity().await.unwrap();
    uuid::Uuid::parse_str(identity.strip_prefix("owner-").unwrap()).unwrap();
    let other = Store::open("sqlite::memory:").await.unwrap();
    assert_ne!(identity, other.identity().await.unwrap());
    other.close().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: "independent".into(),
    };
    let made = store
        .item_mutate(
            &space,
            "create",
            None,
            &[ItemMutation::Create {
                temp_id: "document".into(),
                kind: ItemContentKind::Text,
                types: vec![],
                title: "Persistent text".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let key = ItemBodyKey {
        space,
        item_id: made.created_items["document"].clone(),
    };
    let receipt = store
        .item_body_edit(&key, "edit", None, "Platform")
        .await
        .unwrap();
    assert!(receipt.receipt.durable && receipt.receipt.applied);
    assert_platform_tables_only(&store).await;
    store.close().await.unwrap();
    assert!(file.metadata().unwrap().len() > 0);

    Store::migrate(&url).await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(reopened.identity().await.unwrap(), identity);
    assert_eq!(
        reopened.item_body_get(&key).await.unwrap(),
        receipt.snapshot
    );
    assert_eq!(
        reopened
            .item_body_edit(&key, "edit", None, "Platform")
            .await
            .unwrap()
            .snapshot,
        receipt.snapshot
    );
    assert_platform_tables_only(&reopened).await;
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_rejects_unsupported_platform_metadata_schema() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("schema.db").display());
    let store = Store::open(&url).await.unwrap();
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), -1),
        )
        .await
        .unwrap();
    assert!(matches!(store.identity().await, Err(StoreError::Schema)));
    store.close().await.unwrap();
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
}

#[tokio::test]
async fn sqlite_rejects_existing_layout_without_identity_instead_of_reinitializing() {
    use weft_storage::sea_orm::sea_query::Table;
    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("missing-identity.db").display()
    );
    let store = Store::open(&url).await.unwrap();
    store
        .connection()
        .execute(Table::drop().table(Alias::new("weft_metadata")))
        .await
        .unwrap();
    store.close().await.unwrap();
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
    assert!(matches!(
        Store::migrate(&url).await,
        Err(StoreError::Schema)
    ));
}

#[tokio::test]
async fn old_platform_version_is_rejected_before_ddl_and_preserves_existing_tables() {
    use weft_storage::sea_orm::{Database, sea_query::Table};
    for old_version in [1, 3, 4, 6] {
        let directory = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite:{}",
            directory
                .path()
                .join(format!("pre-ddl-{old_version}.db"))
                .display()
        );
        let store = Store::open(&url).await.unwrap();
        store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_metadata"))
                    .value(Alias::new("schema_version"), old_version),
            )
            .await
            .unwrap();
        store
            .connection()
            .execute(Table::drop().table(Alias::new("weft_item_body_state")))
            .await
            .unwrap();
        store.close().await.unwrap();
        assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
        assert!(matches!(
            Store::migrate(&url).await,
            Err(StoreError::Schema)
        ));
        let conn = Database::connect(&url).await.unwrap();
        let rows = conn
            .query_all(
                Query::select()
                    .column(Alias::new("name"))
                    .from(Alias::new("sqlite_schema"))
                    .and_where(Expr::col(Alias::new("type")).eq("table")),
            )
            .await
            .unwrap();
        let names: Vec<String> = rows
            .iter()
            .map(|r| r.try_get("", "name").unwrap())
            .collect();
        assert!(
            !names.iter().any(|name| name == "weft_item_body_state"),
            "rejected open must not recreate tables"
        );
        assert!(names.iter().any(|name| name == "weft_item_body_update"));
        let version: i32 = conn
            .query_one(
                Query::select()
                    .column(Alias::new("schema_version"))
                    .from(Alias::new("weft_metadata")),
            )
            .await
            .unwrap()
            .unwrap()
            .try_get("", "schema_version")
            .unwrap();
        assert_eq!(version, old_version);
        conn.close().await.unwrap();
    }
}

#[tokio::test]
async fn native_open_existing_never_creates_or_repairs_sqlite() {
    use weft_storage::sea_orm::{Database, sea_query::Table};
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("existing.db");
    for suffix in ["", "?mode=rwc", "?cache=shared&mode=rwc"] {
        let url = format!("sqlite:{}{suffix}", file.display());
        assert!(Store::open_existing(&url).await.is_err());
        assert!(!file.exists(), "validate-only open created a file");
    }
    let url = format!("sqlite:{}", file.display());
    std::fs::File::create(&file).unwrap();
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    let empty = Database::connect(&url).await.unwrap();
    assert!(
        empty
            .query_all(
                Query::select()
                    .column(Alias::new("name"))
                    .from(Alias::new("sqlite_schema"))
                    .and_where(Expr::col(Alias::new("type")).eq("table"))
            )
            .await
            .unwrap()
            .is_empty()
    );
    empty.close().await.unwrap();

    let store = Store::open(&url).await.unwrap();
    let identity = store.identity().await.unwrap();
    store.close().await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    assert_eq!(store.identity().await.unwrap(), identity);
    assert_platform_tables_only(&store).await;
    store
        .connection()
        .execute(Table::drop().table(Alias::new("weft_item_body_state")))
        .await
        .unwrap();
    store.close().await.unwrap();
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    let connection = Database::connect(&url).await.unwrap();
    let row = connection
        .query_one(
            Query::select()
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("name")).eq("weft_item_body_state")),
        )
        .await
        .unwrap();
    assert!(
        row.is_none(),
        "reopen repaired an incomplete current layout"
    );
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 4),
        )
        .await
        .unwrap();
    connection.close().await.unwrap();
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    let connection = Database::connect(&url).await.unwrap();
    let version: i32 = connection
        .query_one(
            Query::select()
                .column(Alias::new("schema_version"))
                .from(Alias::new("weft_metadata")),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "schema_version")
        .unwrap();
    assert_eq!(version, 4);
    connection.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a fresh, empty, isolated WEFT_TEST_DATABASE_URL PostgreSQL database"]
async fn postgres_open_existing_only_validates_the_provisioned_schema() {
    use weft_storage::sea_orm::Database;
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated empty PostgreSQL fixture");
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    assert!(matches!(Store::open(&url).await, Err(StoreError::Schema)));
    Store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    let identity = store.identity().await.unwrap();
    store.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(reopened.identity().await.unwrap(), identity);
    reopened.close().await.unwrap();
    let connection = Database::connect(&url).await.unwrap();
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 4),
        )
        .await
        .unwrap();
    assert!(matches!(
        Store::open_existing(&url).await,
        Err(StoreError::Schema)
    ));
    let version: i32 = connection
        .query_one(
            Query::select()
                .column(Alias::new("schema_version"))
                .from(Alias::new("weft_metadata")),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "schema_version")
        .unwrap();
    assert_eq!(version, 4, "service open must not migrate PostgreSQL");
    connection.close().await.unwrap();
}
