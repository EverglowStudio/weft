#![cfg(not(target_arch = "wasm32"))]

use weft_storage::{
    Store, StoreError,
    documents::DocumentKey,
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
    for name in [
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
    let key = DocumentKey {
        app_id: "platform".into(),
        workspace_id: "independent".into(),
        document_id: "document".into(),
    };
    let receipt = store
        .doc_edit(&key, "edit", &[], "Platform", "Persistent text")
        .await
        .unwrap();
    assert!(receipt.durable && receipt.applied);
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
    assert_eq!(reopened.doc_snapshot(&key).await.unwrap(), receipt.snapshot);
    assert_eq!(
        reopened
            .doc_edit(&key, "edit", &[], "Platform", "Persistent text")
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
