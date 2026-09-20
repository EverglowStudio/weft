#![cfg(not(target_arch = "wasm32"))]

use weft_storage::{
    Store, StoreError,
    items::*,
    jobs::{JobState, SubmitJob},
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
    assert_eq!(
        names
            .iter()
            .filter(|name| name.starts_with("weft_item"))
            .count(),
        10
    );
    for name in [
        "weft_item_space",
        "weft_item_operation",
        "weft_item_shard",
        "weft_item_fragment_chunk",
        "weft_item_body_clock",
        "weft_item",
        "weft_item_edge",
        "weft_item_local_file",
        "weft_item_body_state",
        "weft_item_body_update",
    ] {
        assert!(names.iter().any(|table| table == name));
    }
    for name in [
        "weft_document_workspace",
        "weft_document",
        "weft_document_inbox",
        "weft_document_checkpoint",
        "weft_document_receipt",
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
async fn sqlite_identity_documents_and_jobs_survive_reopen_without_demo_schema() {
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
                kind: ItemKind::Document,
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
    let jobs = store.jobs();
    assert_eq!(jobs.node_id().await.unwrap(), identity);
    let request = SubmitJob {
        namespace: "platform".into(),
        command_id: "run".into(),
        target_node: identity.clone(),
        steps: 1,
        step_ms: 1,
    };
    let submitted = jobs.submit(request.clone()).await.unwrap();
    assert_eq!(submitted.state, JobState::Pending);
    let claim = jobs
        .claim(&identity, "worker", 10_000)
        .await
        .unwrap()
        .unwrap();
    jobs.advance(&claim, 0).await.unwrap();
    let completed = jobs.complete(&claim).await.unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.completed_steps, 1);
    drop(jobs);
    assert_platform_tables_only(&store).await;
    store.close().await.unwrap();
    assert!(file.metadata().unwrap().len() > 0);

    Store::migrate(&url).await.unwrap();
    let reopened = Store::open(&url).await.unwrap();
    assert_eq!(reopened.identity().await.unwrap(), identity);
    assert_eq!(reopened.jobs().node_id().await.unwrap(), identity);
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
    assert_eq!(
        reopened.jobs().query(&request.key()).await.unwrap(),
        Some(completed.clone())
    );
    assert_eq!(reopened.jobs().submit(request).await.unwrap(), completed);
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
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("pre-ddl.db").display());
    let store = Store::open(&url).await.unwrap();
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_metadata"))
                .value(Alias::new("schema_version"), 1),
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
    assert_eq!(version, 1);
    conn.close().await.unwrap();
}
