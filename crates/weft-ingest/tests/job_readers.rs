#![cfg(not(target_arch = "wasm32"))]
//! Point reads borrow the caller's real SQLite connection/transaction unchanged.
#[path = "support/store.rs"]
mod fixture_store;
use std::{collections::BTreeMap, fs, path::Path, time::SystemTime};
use weft_ingest::jobs::{
    JobError, JobKey, JobRecord, JobStore, SourceTarget, SubmitJob, TargetSnapshot,
};
use weft_storage::{
    Store,
    items::ItemSpaceKey,
    sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseConnection, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

fn snapshot(root: &Path) -> BTreeMap<String, (Vec<u8>, SystemTime)> {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_str().unwrap().to_owned(),
                (
                    fs::read(entry.path()).unwrap(),
                    entry.metadata().unwrap().modified().unwrap(),
                ),
            )
        })
        .collect()
}

async fn read_only(file: &Path) -> DatabaseConnection {
    let mut options = ConnectOptions::new(format!("sqlite:{}?mode=ro", file.display()));
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .map_sqlx_sqlite_opts(|options| {
            options
                .read_only(true)
                .create_if_missing(false)
                .immutable(true)
                .pragma("query_only", "ON")
        });
    Database::connect(options).await.unwrap()
}

async fn request(store: &Store) -> SubmitJob {
    let scope = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "borrowed-publication".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: scope.clone(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "directory-provider".into(),
        artifact: "v1".into(),
        space: ItemSpaceKey {
            app_id: "borrowed-readers".into(),
            workspace_id: scope,
        },
        parent_item_id: None,
        source: "canonical-directory".into(),
        incremental: None,
        expected_root: None,
        name: "Directory".into(),
        max_file_bytes: 4096,
    }
}

async fn complete(
    store: &Store,
    request: &SubmitJob,
    version: &str,
) -> (JobRecord, TargetSnapshot) {
    let jobs = JobStore::new(store);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "reader-fixture", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                version: version.into(),
                size: None,
                public_metadata: Vec::new(),
                directory: true,
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.prepare(&claim, &target.key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(store, &claim, &target.key)
        .await
        .unwrap();
    jobs.record_page(&claim, &target.key, &[], Default::default())
        .await
        .unwrap();
    let completed = jobs.complete(&claim).await.unwrap();
    (
        JobRecord::Full(Box::new(completed)),
        jobs.target(&request.key, &target.key).await.unwrap(),
    )
}

#[tokio::test]
async fn read_only_full_historical_target_and_compacted_receipt_leave_files_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("store.db");
    let store = fixture_store::open(&format!("sqlite:{}", file.display()))
        .await
        .unwrap();
    let first = request(&store).await;
    let (first_job, first_target) = complete(&store, &first, "v1").await;
    let mut second = first.clone();
    second.key.command_id = uuid::Uuid::now_v7().to_string();
    let (_, second_target) = complete(&store, &second, "v2").await;
    let original = first_target.publication.as_ref().unwrap();
    let updated = second_target.publication.as_ref().unwrap();
    assert_eq!(original.object.item_id, updated.object.item_id);
    assert_eq!((original.object.revision, updated.object.revision), (1, 2));
    let summary = JobStore::new(&store)
        .compact_completed(&second.key)
        .await
        .unwrap();
    assert_eq!(summary.request_digest, second.digest().unwrap());
    assert_eq!(summary.root_object_revision, 2);
    store.close().await.unwrap();

    let before = snapshot(dir.path());
    let connection = read_only(&file).await;
    assert_eq!(
        JobStore::query_connection(&connection, &first.key)
            .await
            .unwrap(),
        first_job
    );
    assert_eq!(
        JobStore::target_connection(&connection, &first.key, &first_target.key)
            .await
            .unwrap(),
        first_target
    );
    assert_eq!(
        JobStore::query_connection(&connection, &second.key)
            .await
            .unwrap(),
        JobRecord::Compacted(summary.clone())
    );
    assert!(matches!(
        JobStore::target_connection(&connection, &second.key, &second_target.key).await,
        Err(JobError::NotFound)
    ));
    // A transaction belongs entirely to the caller, including its rollback.
    let tx = connection.begin().await.unwrap();
    assert_eq!(
        JobStore::query_connection(&tx, &first.key).await.unwrap(),
        first_job
    );
    assert_eq!(
        JobStore::target_connection(&tx, &first.key, &first_target.key)
            .await
            .unwrap(),
        first_target
    );
    assert_eq!(
        JobStore::query_connection(&tx, &second.key).await.unwrap(),
        JobRecord::Compacted(summary)
    );
    tx.rollback().await.unwrap();
    let missing = JobKey {
        command_id: uuid::Uuid::now_v7().to_string(),
        ..first.key.clone()
    };
    assert!(matches!(
        JobStore::query_connection(&connection, &missing).await,
        Err(JobError::NotFound)
    ));
    assert!(matches!(
        JobStore::target_connection(&connection, &missing, &first_target.key).await,
        Err(JobError::NotFound)
    ));
    let other_namespace = JobKey {
        namespace: "other-namespace".into(),
        ..first.key.clone()
    };
    assert!(matches!(
        JobStore::query_connection(&connection, &other_namespace).await,
        Err(JobError::NotFound)
    ));
    assert!(matches!(
        JobStore::target_connection(&connection, &other_namespace, &first_target.key).await,
        Err(JobError::NotFound)
    ));
    // Prove mode=ro/query_only remained active rather than trusting fixture setup.
    assert!(
        connection
            .execute(
                Query::update()
                    .table(Alias::new("weft_ingest_job"))
                    .value(Alias::new("revision"), 0)
            )
            .await
            .is_err()
    );
    connection.close().await.unwrap();
    assert_eq!(
        snapshot(dir.path()),
        before,
        "point reads must not change DB/WAL/SHM or create files"
    );
}

#[tokio::test]
async fn transaction_point_readers_observe_uncommitted_rows_and_preserve_caller_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture_store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
        .await
        .unwrap();
    let r = request(&store).await;
    let (original, target) = complete(&store, &r, "v1").await;
    let tx = store.connection().begin().await.unwrap();
    assert_eq!(
        JobStore::query_connection(&tx, &r.key).await.unwrap(),
        original
    );
    assert_eq!(
        JobStore::target_connection(&tx, &r.key, &target.key)
            .await
            .unwrap(),
        target
    );
    tx.execute(
        Query::update()
            .table(Alias::new("weft_ingest_job"))
            .value(Alias::new("request"), b"{".to_vec())
            .and_where(Expr::col(Alias::new("command_id")).eq(&r.key.command_id)),
    )
    .await
    .unwrap();
    tx.execute(
        Query::delete()
            .from_table(Alias::new("weft_ingest_target"))
            .and_where(Expr::col(Alias::new("command_id")).eq(&r.key.command_id)),
    )
    .await
    .unwrap();
    // These states exist only in this transaction. A new owner/pool cannot supply them.
    assert!(matches!(
        JobStore::query_connection(&tx, &r.key).await,
        Err(JobError::Schema)
    ));
    assert!(matches!(
        JobStore::target_connection(&tx, &r.key, &target.key).await,
        Err(JobError::NotFound)
    ));
    tx.rollback().await.unwrap();
    let jobs = JobStore::new(&store);
    assert_eq!(jobs.query(&r.key).await.unwrap(), original);
    assert_eq!(jobs.target(&r.key, &target.key).await.unwrap(), target);
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn borrowed_readers_reject_bad_full_target_and_compacted_payloads_without_repair() {
    for damaged in [
        "request",
        "unknown-request-field",
        "source",
        "publication",
        "result",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("store.db");
        let store = fixture_store::open(&format!("sqlite:{}", file.display()))
            .await
            .unwrap();
        let r = request(&store).await;
        let (_, target) = complete(&store, &r, "v1").await;
        let jobs = JobStore::new(&store);
        if damaged == "result" {
            jobs.compact_completed(&r.key).await.unwrap();
        }
        let (table, column) = match damaged {
            "source" | "publication" => ("weft_ingest_target", damaged),
            "result" => ("weft_ingest_job", "result"),
            _ => ("weft_ingest_job", "request"),
        };
        let payload = if damaged == "unknown-request-field" {
            let mut value = serde_json::to_value(&r).unwrap();
            value
                .as_object_mut()
                .unwrap()
                .insert("unknown-field".into(), serde_json::Value::Bool(true));
            serde_json::to_vec(&value).unwrap()
        } else {
            b"{".to_vec()
        };
        store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new(table))
                    .value(Alias::new(column), payload)
                    .and_where(Expr::col(Alias::new("command_id")).eq(&r.key.command_id)),
            )
            .await
            .unwrap();
        if table == "weft_ingest_job" {
            assert!(matches!(jobs.query(&r.key).await, Err(JobError::Schema)));
        } else {
            assert!(matches!(
                jobs.target(&r.key, &target.key).await,
                Err(JobError::Schema)
            ));
        }
        drop(jobs);
        store.close().await.unwrap();
        let before = snapshot(dir.path());
        let connection = read_only(&file).await;
        if table == "weft_ingest_job" {
            assert!(matches!(
                JobStore::query_connection(&connection, &r.key).await,
                Err(JobError::Schema)
            ));
        } else {
            assert!(matches!(
                JobStore::target_connection(&connection, &r.key, &target.key).await,
                Err(JobError::Schema)
            ));
        }
        connection.close().await.unwrap();
        assert_eq!(snapshot(dir.path()), before);
    }
}

#[tokio::test]
async fn borrowed_readers_preserve_input_and_database_error_types_without_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture_store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
        .await
        .unwrap();
    let r = request(&store).await;
    let (_, target) = complete(&store, &r, "v1").await;
    let connection = store.connection();
    connection.close_by_ref().await.unwrap();
    let invalid = JobKey {
        namespace: String::new(),
        ..r.key.clone()
    };
    assert!(matches!(
        JobStore::query_connection(connection, &invalid).await,
        Err(JobError::Invalid(_))
    ));
    assert!(matches!(
        JobStore::target_connection(connection, &invalid, &target.key).await,
        Err(JobError::Invalid(_))
    ));
    assert!(matches!(
        JobStore::query_connection(connection, &r.key).await,
        Err(JobError::Database(_))
    ));
    assert!(matches!(
        JobStore::target_connection(connection, &r.key, &target.key).await,
        Err(JobError::Database(_))
    ));
    store.close().await.unwrap();
}
