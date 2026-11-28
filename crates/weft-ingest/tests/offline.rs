#![cfg(unix)]
#[path = "support/store.rs"]
mod fixture_store;
use std::{collections::BTreeMap, fs, path::Path, time::SystemTime};
use weft_ingest::jobs::{JobKey, JobStore, SubmitJob};
use weft_storage::{
    StoreError,
    items::ItemSpaceKey,
    sea_orm::{
        ConnectOptions, ConnectionTrait, Database, DatabaseConnection,
        sea_query::{Alias, Query},
    },
};
type Snapshot = BTreeMap<String, (Vec<u8>, SystemTime)>;

fn snapshot(root: &Path) -> Snapshot {
    fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            (
                entry.file_name().to_str().unwrap().to_owned(),
                (
                    fs::read(entry.path()).unwrap(),
                    metadata.modified().unwrap(),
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

fn space(app: &str, workspace: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: app.into(),
        workspace_id: workspace.into(),
    }
}

async fn unchanged_check(root: &Path) -> Result<(), StoreError> {
    let before = snapshot(root);
    let conn = read_only(&root.join("store.db")).await;
    let result = weft_ingest::offline::check(&conn, None).await;
    conn.close().await.unwrap();
    assert_eq!(before, snapshot(root));
    result
}
#[tokio::test]
async fn stopped_jobs_keep_history_but_running_or_expired_claims_block_offline_admission() {
    for state in ["pending", "paused", "running", "expired"] {
        let dir = tempfile::tempdir().unwrap();
        let store =
            fixture_store::open(&format!("sqlite:{}", dir.path().join("store.db").display()))
                .await
                .unwrap();
        let jobs = JobStore::new(&store);
        let request = SubmitJob {
            key: JobKey {
                namespace: "offline".into(),
                command_id: "job".into(),
            },
            publication_scope: "offline".into(),
            incremental: None,
            expected_root: None,
            target_node: store.identity().await.unwrap(),
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            space: space("offline", "unstarted"),
            parent_item_id: None,
            source: "fixture".into(),
            name: "source".into(),
            max_file_bytes: 1024,
        };
        jobs.submit(request.clone()).await.unwrap();
        if state != "pending" {
            let claim = jobs
                .claim(&request.key, &request.target_node, "old-worker", 10_000)
                .await
                .unwrap();
            if state == "paused" {
                jobs.pause(&claim).await.unwrap();
            }
            if state == "expired" {
                store
                    .connection()
                    .execute(
                        Query::update()
                            .table(Alias::new("weft_ingest_job"))
                            .value(Alias::new("lease_until_ms"), 0_i64),
                    )
                    .await
                    .unwrap();
            }
        }
        drop(jobs);
        store.close().await.unwrap();
        let result = unchanged_check(dir.path()).await;
        if matches!(state, "pending" | "paused") {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(StoreError::Schema)), "{state}");
        }
    }
}
