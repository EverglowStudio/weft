#![cfg(not(target_arch = "wasm32"))]
//! Source-only direct SQL contracts. No CAS/provider/host/release operation.
//! Apply the strict version wiring and source-01 lifecycle fence before integration.
#[path = "support/store.rs"]
mod fixture_store;
use weft_ingest::jobs::*;
use weft_storage::{
    Store,
    items::*,
    lock_file_lifecycle,
    sea_orm::{
        ConnectionTrait, DatabaseTransaction, DbBackend, IsolationLevel, SqliteTransactionMode,
        TransactionOptions, TransactionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn tx(store: &Store) -> DatabaseTransaction {
    let backend = store.connection().get_database_backend();
    let tx = store
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(SqliteTransactionMode::Immediate),
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(IsolationLevel::ReadCommitted),
            ..Default::default()
        })
        .await
        .unwrap();
    lock_file_lifecycle(&tx).await.unwrap();
    tx
}
async fn facts(store: &Store, hash: &str) -> JobFileObligations {
    let tx = tx(store).await;
    let value = JobStore::file_obligations_in_transaction(&tx, hash, 128)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    value
}
async fn new_request(store: &Store) -> SubmitJob {
    let id = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: format!("obligation-{id}"),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: id.clone(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "contract-provider".into(),
        artifact: "v1".into(),
        space: ItemSpaceKey {
            app_id: format!("contract-{id}"),
            workspace_id: id,
        },
        parent_item_id: None,
        source: "source".into(),
        incremental: None,
        expected_root: None,
        name: "original".into(),
        max_file_bytes: 4096,
    }
}
fn next(r: &SubmitJob) -> SubmitJob {
    let mut next = r.clone();
    next.key.command_id = uuid::Uuid::now_v7().to_string();
    next
}
fn file(c: char, size: u64) -> ItemFile {
    ItemFile {
        hash: c.to_string().repeat(64),
        size,
        media_type: "application/octet-stream".into(),
    }
}
async fn prepare(
    store: &Store,
    request: &SubmitJob,
    version: &str,
    file: &ItemFile,
) -> (JobClaim, TargetSnapshot) {
    let jobs = JobStore::new(store);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                version: version.into(),
                size: Some(file.size),
                public_metadata: Vec::new(),
                directory: false,
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.start_staging(&claim, &target.key, &stage)
        .await
        .unwrap();
    jobs.progress(&claim, &target.key, &stage, file.size)
        .await
        .unwrap();
    jobs.prepare(&claim, &target.key, Some(file.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &target.key, &file.hash, file.size)
        .await
        .unwrap();
    (claim, jobs.target(&request.key, &target.key).await.unwrap())
}
async fn mutate(store: &Store, space: &ItemSpaceKey, mutation: ItemMutation) -> ItemMutationResult {
    store
        .item_mutate(space, &uuid::Uuid::now_v7().to_string(), None, &[mutation])
        .await
        .unwrap()
}

async fn lineage_and_current_ledger(url: &str) {
    let store = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let request = new_request(&store).await;
    let a = file('a', 3);
    let b = file('b', 5);
    let (first, target) = prepare(&store, &request, "v1", &a).await;
    let prepared = facts(&store, &a.hash).await;
    assert_eq!(prepared.targets.len(), 1);
    assert_eq!(prepared.targets[0].role, JobTargetFileRole::RetainedWork);
    assert!(prepared.publications.is_empty());
    let receipt = weft_ingest::jobs::publish_job_target(&store, &first, &target.key)
        .await
        .unwrap();
    jobs.complete(&first).await.unwrap();
    let completed = facts(&store, &a.hash).await;
    assert_eq!(
        completed.targets[0].role,
        JobTargetFileRole::CompletedSource
    );
    assert_eq!(
        completed.targets[0].completion.as_ref().unwrap().key,
        request.key
    );
    assert_eq!(
        completed.targets[0].target.publication.as_ref(),
        Some(&receipt)
    );
    assert_eq!(completed.publications[0].object, receipt.object);
    let repeated_request = next(&request);
    let (repeated, repeated_target) = prepare(&store, &repeated_request, "v1", &a).await;
    assert_eq!(
        weft_ingest::jobs::publish_job_target(&store, &repeated, &repeated_target.key)
            .await
            .unwrap()
            .effect,
        PublicationEffect::Unchanged
    );
    jobs.complete(&repeated).await.unwrap();
    assert_eq!(facts(&store, &a.hash).await.targets.len(), 2);
    let update_request = next(&request);
    let (updated, updated_target) = prepare(&store, &update_request, "v2", &b).await;
    let second = weft_ingest::jobs::publish_job_target(&store, &updated, &updated_target.key)
        .await
        .unwrap();
    jobs.complete(&updated).await.unwrap();
    let old = facts(&store, &a.hash).await;
    assert_eq!(old.targets.len(), 2);
    assert!(
        old.targets
            .iter()
            .all(|t| t.role == JobTargetFileRole::CompletedSource)
    );
    assert!(old.publications.is_empty());
    assert_eq!(
        facts(&store, &b.hash).await.publications[0].object,
        second.object
    );
    jobs.compact_completed(&request.key).await.unwrap();
    jobs.compact_completed(&repeated_request.key).await.unwrap();
    assert!(facts(&store, &a.hash).await.targets.is_empty());
    jobs.compact_completed(&update_request.key).await.unwrap();
    let retained = facts(&store, &b.hash).await;
    assert!(retained.targets.is_empty());
    assert_eq!(retained.publications[0].object, second.object);
    // A later derived Item content is distinct from the still-retained original ledger.
    mutate(
        &store,
        &request.space,
        ItemMutation::SetFile {
            item: ItemRef::Id(second.object.item_id.clone()),
            file: file('c', 7),
        },
    )
    .await;
    assert_eq!(
        facts(&store, &b.hash).await.publications[0].object,
        second.object
    );
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_lineage_is_separate_from_current_ledger_and_compaction() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("lineage.db").display());
    fixture_store::open(&url)
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    lineage_and_current_ledger(&url).await;
}

#[tokio::test]
async fn sqlite_unknown_and_cancelled_work_are_not_negative_hash_evidence() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let request = new_request(&store).await;
    jobs.submit(request.clone()).await.unwrap();
    let hash = file('a', 1).hash;
    assert_eq!(
        facts(&store, &hash).await.unresolved_jobs[0].key(),
        &request.key
    );
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "directory".into(),
                name: "directory".into(),
                version: String::new(),
                size: None,
                public_metadata: Vec::new(),
                directory: true,
            },
        )
        .await
        .unwrap();
    let found = facts(&store, &hash).await;
    assert_eq!(found.targets[0].target.key, target.key);
    assert_eq!(found.targets[0].role, JobTargetFileRole::UnresolvedHash);
    jobs.cancel(&request.key).await.unwrap();
    assert_eq!(
        facts(&store, &hash).await.targets[0].role,
        JobTargetFileRole::UnresolvedHash
    );
    let second = new_request(&store).await;
    let (claim, _) = prepare(&store, &second, "v1", &file('a', 1)).await;
    jobs.fail(
        &claim,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "contract".into(),
            detail: String::new(),
        },
    )
    .await
    .unwrap();
    let found = facts(&store, &hash).await;
    assert!(
        found
            .targets
            .iter()
            .any(|t| t.job.key() == &second.key && t.role == JobTargetFileRole::RetainedWork)
    );
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_same_hash_all_namespaces_and_size_disagreement_are_returned_or_capacity() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    for size in [3, 9] {
        let request = new_request(&store).await;
        prepare(&store, &request, "v1", &file('a', size)).await;
    }
    let tx = tx(&store).await;
    let found = JobStore::file_obligations_in_transaction(&tx, &file('a', 3).hash, 2)
        .await
        .unwrap();
    let sizes: std::collections::BTreeSet<_> = found
        .targets
        .iter()
        .map(|t| {
            t.target
                .intent
                .as_ref()
                .unwrap()
                .file
                .as_ref()
                .unwrap()
                .size
        })
        .collect();
    assert_eq!(sizes, [3, 9].into_iter().collect());
    assert_ne!(found.targets[0].space, found.targets[1].space);
    assert!(matches!(
        JobStore::file_obligations_in_transaction(&tx, &file('a', 3).hash, 1).await,
        Err(JobError::Capacity)
    ));
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

async fn corruption_contract(store: Store) {
    let request = new_request(&store).await;
    let f = file('a', 3);
    let (claim, target) = prepare(&store, &request, "v1", &f).await;
    weft_ingest::jobs::publish_job_target(&store, &claim, &target.key)
        .await
        .unwrap();
    for (table, column, value, lookup) in [
        (
            "weft_ingest_target",
            "file_hash",
            Some(file('b', 3).hash),
            file('b', 3).hash,
        ),
        ("weft_ingest_target", "file_hash", None, f.hash.clone()),
        ("weft_publication_object", "file_hash", None, f.hash.clone()),
    ] {
        let tx = tx(&store).await;
        tx.execute(
            Query::update()
                .table(Alias::new(table))
                .value(Alias::new(column), value),
        )
        .await
        .unwrap();
        assert!(matches!(
            JobStore::file_obligations_in_transaction(&tx, &lookup, 128).await,
            Err(JobError::Schema)
        ));
        tx.rollback().await.unwrap();
        assert_eq!(facts(&store, &f.hash).await.targets.len(), 1);
    }
    for (table, column) in [
        ("weft_ingest_target", "intent"),
        ("weft_ingest_target", "final_plan"),
        ("weft_publication_object", "file"),
        ("weft_publication_object", "baseline"),
    ] {
        let tx = tx(&store).await;
        let value = if column == "final_plan" {
            let row = tx
                .query_one(
                    Query::select()
                        .column(Alias::new(column))
                        .from(Alias::new("weft_ingest_target")),
                )
                .await
                .unwrap()
                .unwrap();
            let bytes: Vec<u8> = row.try_get("", column).unwrap();
            String::from_utf8(bytes)
                .unwrap()
                .replace(&f.hash, &file('b', 3).hash)
                .into_bytes()
        } else {
            b"invalid".to_vec()
        };
        tx.execute(
            Query::update()
                .table(Alias::new(table))
                .value(Alias::new(column), value),
        )
        .await
        .unwrap();
        if table == "weft_ingest_target" {
            assert!(matches!(
                JobStore::target_connection(&tx, &request.key, &target.key).await,
                Err(JobError::Schema)
            ));
        }
        assert!(matches!(
            JobStore::file_obligations_in_transaction(&tx, &f.hash, 128).await,
            Err(JobError::Schema)
        ));
        tx.rollback().await.unwrap();
    }
    assert_eq!(facts(&store, &f.hash).await.publications.len(), 1);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_corrupt_payload_projection_and_final_plan_refuse_schema_then_rollback_reuses() {
    corruption_contract(fixture_store::open("sqlite::memory:").await.unwrap()).await;
}

async fn publication_rollback_contract(store: Store) {
    let request = new_request(&store).await;
    let f = file('d', 3);
    let (claim, target) = prepare(&store, &request, "v1", &f).await;
    let held = tx(&store).await;
    held.execute(
        Query::update()
            .table(Alias::new("weft_ingest_job"))
            .value(Alias::new("published_bytes"), i64::MAX)
            .and_where(Expr::col(Alias::new("namespace")).eq(&request.key.namespace))
            .and_where(Expr::col(Alias::new("command_id")).eq(&request.key.command_id)),
    )
    .await
    .unwrap();
    held.commit().await.unwrap();
    // This failure is after ledger/Item publication writes, inside their original tx.
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&store, &claim, &target.key).await,
        Err(JobError::Capacity)
    ));
    let rolled_back = facts(&store, &f.hash).await;
    assert!(rolled_back.publications.is_empty());
    assert!(rolled_back.targets[0].target.publication.is_none());
    assert_eq!(
        rolled_back.targets[0]
            .target
            .intent
            .as_ref()
            .unwrap()
            .file
            .as_ref(),
        Some(&f)
    );
    let held = tx(&store).await;
    let item_facts = Store::item_file_obligations_in_transaction(&held, &f.hash, 128)
        .await
        .unwrap();
    assert!(item_facts.items.is_empty());
    assert!(item_facts.local.is_empty());
    held.execute(
        Query::update()
            .table(Alias::new("weft_ingest_job"))
            .value(Alias::new("published_bytes"), 0_i64)
            .and_where(Expr::col(Alias::new("namespace")).eq(&request.key.namespace))
            .and_where(Expr::col(Alias::new("command_id")).eq(&request.key.command_id)),
    )
    .await
    .unwrap();
    held.commit().await.unwrap();
    weft_ingest::jobs::publish_job_target(&store, &claim, &target.key)
        .await
        .unwrap();
    assert_eq!(facts(&store, &f.hash).await.publications.len(), 1);
    let held = tx(&store).await;
    let item_facts = Store::item_file_obligations_in_transaction(&held, &f.hash, 128)
        .await
        .unwrap();
    assert_eq!(item_facts.items.len(), 1);
    assert_eq!(item_facts.local.len(), 1);
    held.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_original_publication_transaction_rolls_back_payload_and_hash_together() {
    publication_rollback_contract(fixture_store::open("sqlite::memory:").await.unwrap()).await;
}

#[tokio::test]
async fn sqlite_item_tombstone_selected_and_stale_local_hash_are_independent() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let a = file('a', 3);
    let first = new_request(&store).await.space;
    let second = new_request(&store).await.space;
    let mut ids = Vec::new();
    for space in [&first, &second] {
        let created = mutate(
            &store,
            space,
            ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![],
                title: "file".into(),
                properties: Default::default(),
                file: Some(a.clone()),
            },
        )
        .await;
        let id = created.created_items["file"].clone();
        store
            .item_set_file_choice(space, &id, Some("source"), true)
            .await
            .unwrap();
        store
            .item_record_file_fact(
                space,
                &id,
                &LocalFileFact {
                    hash: a.hash.clone(),
                    size: a.size,
                    status: LocalFileStatus::Downloading,
                    verified_bytes: 1,
                },
                false,
            )
            .await
            .unwrap();
        ids.push(id);
    }
    mutate(
        &store,
        &first,
        ItemMutation::Delete {
            item: ItemRef::Id(ids[0].clone()),
        },
    )
    .await;
    mutate(
        &store,
        &second,
        ItemMutation::SetFile {
            item: ItemRef::Id(ids[1].clone()),
            file: file('b', 9),
        },
    )
    .await;
    // Retained old local rows are legal inputs to this reader, even after current content changes.
    let tx = tx(&store).await;
    tx.execute(
        Query::update()
            .table(Alias::new("weft_item_local_file"))
            .value(Alias::new("hash"), a.hash.clone())
            .value(Alias::new("selected"), true)
            .value(Alias::new("status"), "downloading")
            .value(Alias::new("verified_bytes"), 1_i64),
    )
    .await
    .unwrap();
    let found = Store::item_file_obligations_in_transaction(&tx, &a.hash, 128)
        .await
        .unwrap();
    assert_eq!(found.items.len(), 1);
    assert!(!found.items[0].item.summary.alive);
    assert_eq!(found.local.len(), 2);
    assert!(found.local.iter().all(|r| r.local.selected));
    assert!(found.local.iter().any(|r| {
        r.current
            .as_ref()
            .unwrap()
            .summary
            .file
            .as_ref()
            .unwrap()
            .hash
            == file('b', 9).hash
    }));
    assert!(matches!(
        Store::item_file_obligations_in_transaction(&tx, &a.hash, 1).await,
        Err(ItemError::Capacity)
    ));
    tx.execute(
        Query::update()
            .table(Alias::new("weft_item_local_file"))
            .value(Alias::new("status"), "invalid"),
    )
    .await
    .unwrap();
    assert!(matches!(
        Store::item_file_obligations_in_transaction(&tx, &a.hash, 128).await,
        Err(ItemError::Schema)
    ));
    tx.rollback().await.unwrap();
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an exclusively assigned fresh empty disposable PostgreSQL database"]
async fn isolated_postgres_lineage_and_projection_contract() {
    let url = std::env::var("WEFT_FILE_OBLIGATION_PG_URL")
        .expect("explicit isolated test database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    // The owner supplies an exclusively assigned empty database; this test migrates it.
    // migrate awaits the original pool close. External cleanup and logging stay with the owner.
    fixture_store::migrate(&url).await.unwrap();
    lineage_and_current_ledger(&url).await;
    corruption_contract(Store::open_existing(&url).await.unwrap()).await;
    publication_rollback_contract(Store::open_existing(&url).await.unwrap()).await;
}
