#![cfg(not(target_arch = "wasm32"))]
//! Real SQL interruption and borrowed-pool maintenance; no provider or fake job state.
#[path = "support/store.rs"]
mod fixture_store;
use std::{collections::BTreeMap, fs, path::Path, time::SystemTime};
use weft_ingest::jobs::*;
use weft_storage::{
    Store, StoreError, WriterFence,
    items::ItemSpaceKey,
    sea_orm::{
        ConnectOptions, ConnectionTrait, Database, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, Table},
    },
};

async fn request(store: &Store, command: &str) -> SubmitJob {
    let scope = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "offline-compaction".into(),
            command_id: command.into(),
        },
        publication_scope: scope.clone(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "directory-provider".into(),
        artifact: "fixture-v1".into(),
        space: ItemSpaceKey {
            app_id: "compaction-contract".into(),
            workspace_id: scope,
        },
        parent_item_id: None,
        source: "root".into(),
        incremental: None,
        expected_root: None,
        name: "Root".into(),
        max_file_bytes: 4096,
    }
}

async fn receipt_bytes(connection: &impl ConnectionTrait, key: &JobKey) -> Vec<u8> {
    connection
        .query_one(
            Query::select()
                .column(Alias::new("result"))
                .from(Alias::new("weft_ingest_job"))
                .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "result")
        .unwrap()
}

async fn complete(store: &Store, request: &SubmitJob) -> CompletedJobReceipt {
    let jobs = JobStore::new(store);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "fixture", 60_000)
        .await
        .unwrap();
    let root = SourceTarget {
        id: request.source.clone(),
        name: request.name.clone(),
        public_metadata: Vec::new(),
        directory: true,
        version: "v1".into(),
        size: None,
    };
    jobs.record_root(&claim, root.clone()).await.unwrap();
    publish_folder(store, &jobs, &claim, &root.key()).await;
    let child = SourceTarget {
        id: "child".into(),
        name: "Child".into(),
        ..root.clone()
    };
    let other = SourceTarget {
        id: "other-parent".into(),
        name: "Other parent".into(),
        ..root.clone()
    };
    jobs.record_page(
        &claim,
        &root.key(),
        &[],
        DiscoveryPage {
            targets: &[child.clone(), other.clone()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    publish_folder(store, &jobs, &claim, &child.key()).await;
    jobs.record_page(&claim, &child.key(), &[], Default::default())
        .await
        .unwrap();
    publish_folder(store, &jobs, &claim, &other.key()).await;
    // Only a secondary occurrence creates an ingest placement detail. The
    // primary parent is stored on the target and is not such a detail row.
    jobs.record_page(
        &claim,
        &other.key(),
        &[],
        DiscoveryPage {
            targets: std::slice::from_ref(&child),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let placement = jobs.next_placement(&request.key).await.unwrap().unwrap();
    weft_ingest::jobs::publish_job_placement(
        store,
        &claim,
        &placement.parent_item_id,
        &placement.target_key,
    )
    .await
    .unwrap();
    let completed = jobs.complete(&claim).await.unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.targets, 3);
    assert_eq!(completed.placements, 1);
    postcard::from_bytes(&receipt_bytes(store.connection(), &request.key).await).unwrap()
}

async fn publish_folder(store: &Store, jobs: &JobStore, claim: &JobClaim, key: &str) {
    jobs.pin_publication(claim, key).await.unwrap();
    jobs.prepare(claim, key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(store, claim, key)
        .await
        .unwrap();
}

#[tokio::test]
async fn retained_projection_survives_rollback_reopen_and_every_compactor() {
    use std::{sync::Arc, time::Duration};
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_ingest::{Config, IngestRuntime};
    use weft_storage::sea_orm::DatabaseTransaction;

    async fn projection_tx(store: &Store) -> DatabaseTransaction {
        let tx = store.connection().begin().await.unwrap();
        weft_storage::lock_file_lifecycle(&tx).await.unwrap();
        tx
    }
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("library.sqlite").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let rolled_back = request(&store, "rolled-back").await;
    jobs.submit(rolled_back.clone()).await.unwrap();
    let tx = projection_tx(&store).await;
    JobStore::retain_details_in_transaction(&tx, &rolled_back.key)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let ordinary = complete(&store, &rolled_back).await;
    assert_eq!(
        jobs.compact_completed(&rolled_back.key).await.unwrap(),
        ordinary
    );

    let held = request(&store, "held").await;
    let key = &held.key;
    jobs.submit(held.clone()).await.unwrap();
    let tx = projection_tx(&store).await;
    JobStore::retain_details_in_transaction(&tx, key)
        .await
        .unwrap();
    JobStore::retain_details_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let original = complete(&store, &held).await;
    let targets = jobs.targets(key, "", 128).await.unwrap();
    let tx = projection_tx(&store).await;
    JobStore::release_details_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(matches!(
        jobs.compact_completed(key).await,
        Err(JobError::Invalid("file projections are pending"))
    ));
    drop(jobs);
    store.close().await.unwrap();

    let store = Arc::new(Store::open_existing(&url).await.unwrap());
    let page =
        resume_offline_job_compactions(store.connection(), &WriterFence::Unfenced, None, 128)
            .await
            .unwrap();
    assert!(page.jobs.is_empty() && page.exhausted);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        root.path().join("stage"),
        Config {
            provider_capacity: Default::default(),
            lease_ms: 60_000,
            call_timeout: Duration::from_secs(5),
            max_staging_bytes: 1 << 20,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        runtime.compact_completed(key).await,
        Err(weft_ingest::Error::Job(JobError::Invalid(
            "file projections are pending"
        )))
    ));
    assert_eq!(runtime.jobs().targets(key, "", 128).await.unwrap(), targets);
    let tx = projection_tx(&store).await;
    JobStore::release_details_in_transaction(&tx, key)
        .await
        .unwrap();
    JobStore::release_details_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(runtime.compact_completed(key).await.unwrap(), original);
    let tx = projection_tx(&store).await;
    JobStore::release_details_in_transaction(&tx, key)
        .await
        .unwrap();
    assert!(matches!(
        JobStore::retain_details_in_transaction(&tx, key).await,
        Err(JobError::Conflict)
    ));
    tx.commit().await.unwrap();
    runtime.close().await.unwrap();
    drop(runtime);
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

async fn count(connection: &impl ConnectionTrait, table: &str, key: Option<&JobKey>) -> i64 {
    let mut query = Query::select();
    query
        .expr_as(Expr::val(1).count(), Alias::new("n"))
        .from(Alias::new(table));
    if let Some(key) = key {
        query
            .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
            .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id));
    }
    connection
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}

async fn accepted(connection: &impl ConnectionTrait) -> i32 {
    connection
        .query_one(
            Query::select()
                .column(Alias::new("accepted"))
                .from(Alias::new("weft_ingest_quota"))
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "accepted")
        .unwrap()
}

async fn interrupt(store: &Store, keys: &[JobKey], table: &str) {
    // This fixture removes only the next SQL dependency. The original public
    // algorithm commits the marker/deletions itself, then returns a real error.
    let connection = store.connection();
    if table == "weft_ingest_target" {
        for key in keys {
            assert!(count(connection, "weft_ingest_placement", Some(key)).await > 0);
        }
    }
    connection
        .execute(Table::rename().table(Alias::new(table), "fixture_compaction_missing"))
        .await
        .unwrap();
    let jobs = JobStore::new(store);
    for key in keys {
        assert!(matches!(
            jobs.compact_completed(key).await,
            Err(JobError::Database(_))
        ));
    }
    connection
        .execute(Table::rename().table("fixture_compaction_missing", Alias::new(table)))
        .await
        .unwrap();
}

fn files(root: &Path) -> BTreeMap<String, (Vec<u8>, SystemTime)> {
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

#[tokio::test]
async fn interrupted_compaction_ro_admission_and_borrowed_pool_continuation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("library.sqlite");
    let url = format!("sqlite:{}", path.display());
    let store = fixture_store::open(&url).await.unwrap();
    let r = request(&store, "interrupted").await;
    let terminal = complete(&store, &r).await;
    let original_bytes = receipt_bytes(store.connection(), &r.key).await;
    let jobs = JobStore::new(&store);
    let original_targets = jobs.targets(&r.key, "", 128).await.unwrap();
    let mut retained = r.clone();
    retained.key.command_id = "retained-full".into();
    complete(&store, &retained).await;
    let full = jobs.query(&retained.key).await.unwrap();
    let object = jobs.publication_object(&terminal.root).await.unwrap();
    interrupt(&store, std::slice::from_ref(&r.key), "weft_ingest_target").await;
    assert_eq!(
        jobs.targets(&r.key, "", 128).await.unwrap(),
        original_targets
    );
    assert_eq!(
        count(store.connection(), "weft_ingest_placement", Some(&r.key)).await,
        0
    );
    assert_eq!(accepted(store.connection()).await, 2);
    assert_eq!(
        jobs.query(&r.key).await.unwrap(),
        JobRecord::Compacting(terminal.clone())
    );
    drop(jobs);
    store.close().await.unwrap();

    let before = files(dir.path());
    let mut options = ConnectOptions::new(format!("{url}?mode=ro"));
    options
        .min_connections(1)
        .max_connections(1)
        .map_sqlx_sqlite_opts(|options| {
            options
                .read_only(true)
                .create_if_missing(false)
                .immutable(true)
                .pragma("query_only", "ON")
        });
    let connection = Database::connect(options).await.unwrap();
    assert!(matches!(
        fixture_store::check(&connection).await,
        Err(StoreError::Schema)
    ));
    assert_eq!(
        fixture_store::check_recoverable(&connection)
            .await
            .unwrap()
            .node_id,
        r.target_node
    );
    let tx = connection.begin().await.unwrap();
    fixture_store::check_recoverable(&tx).await.unwrap();
    assert!(fixture_store::check(&tx).await.is_err());
    tx.rollback().await.unwrap();
    assert!(matches!(
        weft_ingest::jobs::resume_offline_job_compactions(
            &connection,
            &WriterFence::Unfenced,
            None,
            128,
        )
        .await,
        Err(JobError::Database(_))
    ));
    assert_eq!(
        JobStore::query_connection(&connection, &r.key)
            .await
            .unwrap(),
        JobRecord::Compacting(terminal.clone())
    );
    connection.close().await.unwrap();
    assert_eq!(
        files(dir.path()),
        before,
        "RO admission changed DB/WAL/SHM or created a file"
    );

    // The new API needs only this existing pool: no Store/Owner/JobStore owner.
    let connection = Database::connect(format!("{url}?mode=rw")).await.unwrap();
    let page = weft_ingest::jobs::resume_offline_job_compactions(
        &connection,
        &WriterFence::Unfenced,
        None,
        128,
    )
    .await
    .unwrap();
    assert_eq!(page.jobs, vec![r.key.clone()]);
    assert_eq!(page.through, Some(r.key.clone()));
    assert!(page.exhausted);
    assert_eq!(
        JobStore::query_connection(&connection, &r.key)
            .await
            .unwrap(),
        JobRecord::Compacted(terminal.clone())
    );
    assert_eq!(receipt_bytes(&connection, &r.key).await, original_bytes);
    assert_eq!(
        JobStore::query_connection(&connection, &retained.key)
            .await
            .unwrap(),
        full
    );
    assert_eq!(accepted(&connection).await, 1);
    assert!(
        weft_ingest::jobs::resume_offline_job_compactions(
            &connection,
            &WriterFence::Unfenced,
            None,
            128,
        )
        .await
        .unwrap()
        .jobs
        .is_empty()
    );
    assert_eq!(accepted(&connection).await, 1);
    fixture_store::check(&connection).await.unwrap();
    connection.close().await.unwrap();

    let store = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    assert_eq!(
        jobs.publication_object(&terminal.root).await.unwrap(),
        object
    );
    assert_eq!(
        jobs.submit(r.clone()).await.unwrap(),
        JobRecord::Compacted(terminal)
    );
    let mut changed = r;
    changed.name = "Different command".into();
    assert!(matches!(
        jobs.submit(changed).await,
        Err(JobError::Conflict)
    ));
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn compaction_recovery_pages_129_real_jobs_and_rejects_invalid_inputs() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let template = request(&store, "unused").await;
    let mut receipts = Vec::new();
    let mut keys = Vec::new();
    for i in 0..129 {
        let mut r = template.clone();
        r.key.namespace = if i < 64 { "a" } else { "b" }.into();
        // A publication scope binds its namespace, so use one stable scope per namespace.
        r.key.command_id = format!("{i:03}");
        receipts.push(complete(&store, &r).await);
        keys.push(r.key);
    }
    interrupt(&store, &keys, "weft_ingest_target").await;
    let connection = store.connection();
    assert_eq!(accepted(connection).await, 129);
    for limit in [0, 129] {
        assert!(matches!(
            weft_ingest::jobs::resume_offline_job_compactions(
                connection,
                &WriterFence::Unfenced,
                None,
                limit,
            )
            .await,
            Err(JobError::Invalid(_))
        ));
    }
    assert!(
        weft_ingest::jobs::resume_offline_job_compactions(
            connection,
            &WriterFence::Unfenced,
            Some(JobKey {
                namespace: String::new(),
                command_id: "bad".into()
            }),
            128
        )
        .await
        .is_err()
    );
    assert_eq!(accepted(connection).await, 129);
    let first = weft_ingest::jobs::resume_offline_job_compactions(
        connection,
        &WriterFence::Unfenced,
        None,
        128,
    )
    .await
    .unwrap();
    assert_eq!(first.jobs, keys[..128]);
    assert_eq!(first.through, Some(keys[127].clone()));
    assert!(!first.exhausted);
    assert_eq!(accepted(connection).await, 1);
    assert!(fixture_store::check(connection).await.is_err());
    let second = weft_ingest::jobs::resume_offline_job_compactions(
        connection,
        &WriterFence::Unfenced,
        first.through,
        128,
    )
    .await
    .unwrap();
    assert_eq!(second.jobs, keys[128..]);
    assert_eq!(second.through, Some(keys[128].clone()));
    assert!(second.exhausted);
    let repeated = weft_ingest::jobs::resume_offline_job_compactions(
        connection,
        &WriterFence::Unfenced,
        second.through.clone(),
        128,
    )
    .await
    .unwrap();
    assert!(repeated.jobs.is_empty());
    assert_eq!(repeated.through, second.through);
    assert!(repeated.exhausted);
    assert_eq!(accepted(connection).await, 0);
    for receipt in receipts {
        assert_eq!(
            JobStore::query_connection(connection, &receipt.key)
                .await
                .unwrap(),
            JobRecord::Compacted(receipt)
        );
    }
    assert_eq!(count(connection, "weft_ingest_target", None).await, 0);
    fixture_store::check(connection).await.unwrap();
    store.close().await.unwrap();
}

async fn rejected_without_progress(
    store: &Store,
    local: &CompletedJobReceipt,
    expected_quota: i32,
) {
    let connection = store.connection();
    assert!(fixture_store::check_recoverable(connection).await.is_err());
    assert!(matches!(
        weft_ingest::jobs::resume_offline_job_compactions(
            connection,
            &WriterFence::Unfenced,
            None,
            1,
        )
        .await,
        Err(JobError::Schema)
    ));
    assert_eq!(
        JobStore::query_connection(connection, &local.key)
            .await
            .unwrap(),
        JobRecord::Compacting(local.clone())
    );
    assert_eq!(
        count(connection, "weft_ingest_target", Some(&local.key)).await,
        local.targets as i64
    );
    assert_eq!(accepted(connection).await, expected_quota);
}

#[tokio::test]
async fn malformed_original_proofs_and_foreign_compaction_reject_before_local_writes() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let local = request(&store, "a-local").await;
    let local_receipt = complete(&store, &local).await;
    let other = request(&store, "z-other").await;
    let other_receipt = complete(&store, &other).await;
    let original = receipt_bytes(store.connection(), &other.key).await;
    interrupt(
        &store,
        &[local.key.clone(), other.key.clone()],
        "weft_ingest_target",
    )
    .await;
    let connection = store.connection();

    // A corrupt terminal in a later job cannot permit deletion from the first.
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("result"), b"invalid-json".to_vec())
                .and_where(Expr::col(Alias::new("command_id")).eq(&other.key.command_id)),
        )
        .await
        .unwrap();
    rejected_without_progress(&store, &local_receipt, 2).await;
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("result"), original)
                .and_where(Expr::col(Alias::new("command_id")).eq(&other.key.command_id)),
        )
        .await
        .unwrap();

    let source: Vec<u8> = connection
        .query_one(
            Query::select()
                .column(Alias::new("source"))
                .from(Alias::new("weft_ingest_target"))
                .and_where(Expr::col(Alias::new("command_id")).eq(&other.key.command_id))
                .and_where(Expr::col(Alias::new("target_key")).eq(&other_receipt.root.target_key)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "source")
        .unwrap();
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_target"))
                .value(Alias::new("source"), b"invalid-json".to_vec())
                .and_where(Expr::col(Alias::new("command_id")).eq(&other.key.command_id))
                .and_where(Expr::col(Alias::new("target_key")).eq(&other_receipt.root.target_key)),
        )
        .await
        .unwrap();
    rejected_without_progress(&store, &local_receipt, 2).await;
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_target"))
                .value(Alias::new("source"), source)
                .and_where(Expr::col(Alias::new("command_id")).eq(&other.key.command_id))
                .and_where(Expr::col(Alias::new("target_key")).eq(&other_receipt.root.target_key)),
        )
        .await
        .unwrap();

    let foreign = format!("owner-{}", uuid::Uuid::now_v7());
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("target_node"), foreign.clone())
                .and_where(Expr::col(Alias::new("command_id")).eq(&other.key.command_id)),
        )
        .await
        .unwrap();
    connection
        .execute(
            Query::update()
                .table(Alias::new("weft_publication_scope"))
                .value(Alias::new("target_node"), foreign)
                .and_where(Expr::col(Alias::new("publication_scope")).eq(&other.publication_scope)),
        )
        .await
        .unwrap();
    rejected_without_progress(&store, &local_receipt, 2).await;
    // A cursor cannot bypass the required whole-database admission either.
    assert!(
        weft_ingest::jobs::resume_offline_job_compactions(
            connection,
            &WriterFence::Unfenced,
            Some(other.key),
            1,
        )
        .await
        .is_err()
    );
    assert_eq!(accepted(connection).await, 2);
    store.close().await.unwrap();
}

async fn final_quota_failure(store: &Store) {
    let r = request(store, &uuid::Uuid::now_v7().to_string()).await;
    let terminal = complete(store, &r).await;
    let connection = store.connection();
    let before = accepted(connection).await;
    interrupt(store, std::slice::from_ref(&r.key), "weft_ingest_quota").await;
    assert_eq!(
        count(connection, "weft_ingest_target", Some(&r.key)).await,
        0
    );
    assert_eq!(
        count(connection, "weft_ingest_placement", Some(&r.key)).await,
        0
    );
    assert_eq!(accepted(connection).await, before);
    assert_eq!(
        JobStore::query_connection(connection, &r.key)
            .await
            .unwrap(),
        JobRecord::Compacting(terminal.clone())
    );
    assert!(fixture_store::check(connection).await.is_err());
    fixture_store::check_recoverable(connection).await.unwrap();
    let page = weft_ingest::jobs::resume_offline_job_compactions(
        connection,
        &WriterFence::Unfenced,
        None,
        1,
    )
    .await
    .unwrap();
    assert_eq!(page.jobs, vec![r.key.clone()]);
    assert_eq!(accepted(connection).await, before - 1);
    assert_eq!(
        JobStore::query_connection(connection, &r.key)
            .await
            .unwrap(),
        JobRecord::Compacted(terminal)
    );
    assert!(
        weft_ingest::jobs::resume_offline_job_compactions(
            connection,
            &WriterFence::Unfenced,
            None,
            1,
        )
        .await
        .unwrap()
        .jobs
        .is_empty()
    );
    assert_eq!(accepted(connection).await, before - 1);
    fixture_store::check(connection).await.unwrap();
}

#[tokio::test]
async fn compaction_resumes_after_real_final_quota_transaction_failure() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    final_quota_failure(&store).await;
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_compaction_resumes_after_real_final_quota_transaction_failure() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    fixture_store::migrate(&url).await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    final_quota_failure(&store).await;
    store.close().await.unwrap();
}
