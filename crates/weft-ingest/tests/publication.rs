#![cfg(not(target_arch = "wasm32"))]
//! Real SQL contracts for cross-command publication and offline maintenance.
#[path = "publication/file_revision.rs"]
mod file_revision;
#[path = "support/store.rs"]
mod fixture_store;
#[path = "publication/placeholder.rs"]
mod placeholder;
use weft_ingest::jobs::*;
use weft_storage::{
    Store, StoreError,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query, Table},
    },
};

async fn request(store: &Store) -> SubmitJob {
    let scope = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "generic-publication".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: scope.clone(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "provider".into(),
        artifact: "binary1".into(),
        space: ItemSpaceKey {
            app_id: "generic".into(),
            workspace_id: scope,
        },
        parent_item_id: None,
        source: "object".into(),
        incremental: None,
        expected_root: None,
        name: "Original title".into(),
        max_file_bytes: 4096,
    }
}
fn next(request: &SubmitJob) -> SubmitJob {
    let mut r = request.clone();
    r.key.command_id = uuid::Uuid::now_v7().to_string();
    r
}

async fn remote_delivery(url: &str) {
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    let temp = tempfile::tempdir().unwrap();
    let bytes = b"a verified delivery";
    let source = temp.path().join("source");
    std::fs::write(&source, bytes).unwrap();
    let cas = ManagedFiles::new(FileStore::open(temp.path().join("cas")).unwrap());
    let file_use = cas.acquire_use().await.unwrap();
    let manifest = cas.import_file(&source).await.unwrap();
    assert_eq!(
        std::fs::read(cas.ready_path(&manifest.hash).await.unwrap()).unwrap(),
        bytes
    );
    let store = fixture_store::open(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let request = request(&store).await;
    jobs.submit(request.clone()).await.unwrap();
    let old = jobs
        .claim(&request.key, &request.target_node, "first", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &old,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                directory: false,
                version: "v1".into(),
                size: None,
                public_metadata: vec![1, 2],
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&old, &target.key).await.unwrap();
    jobs.start_staging(&old, &target.key, "interrupted.part")
        .await
        .unwrap();
    jobs.progress(&old, &target.key, "interrupted.part", 3)
        .await
        .unwrap();
    let stale = old.lease_proof();
    let delivery = FileDelivery {
        command_id: uuid::Uuid::now_v7().to_string(),
        publication_scope: request.publication_scope.clone(),
        target_key: target.key.clone(),
        source_version: target.source.version,
        parent_item_id: None,
        name: target.name,
        file: file(bytes),
    };
    let expire = Query::update()
        .table(Alias::new("weft_ingest_job"))
        .value(Alias::new("lease_until_ms"), 0_i64)
        .and_where(Expr::col(Alias::new("namespace")).eq(&request.key.namespace))
        .and_where(Expr::col(Alias::new("command_id")).eq(&request.key.command_id))
        .to_owned();
    store.connection().execute(&expire).await.unwrap();
    assert!(matches!(
        publish_delivered_file(&store, &stale, &delivery).await,
        Err(JobError::LeaseLost)
    ));
    let current = jobs
        .claim(&request.key, &request.target_node, "next", 60_000)
        .await
        .unwrap();
    let proof = current.lease_proof();
    let wrong = JobLeaseProof {
        token: "0".repeat(64),
        ..proof.clone()
    };
    for invalid in [&stale, &wrong] {
        assert!(matches!(
            jobs.bind_lease(invalid).await,
            Err(JobError::LeaseLost)
        ));
        assert!(matches!(
            publish_delivered_file(&store, invalid, &delivery).await,
            Err(JobError::LeaseLost)
        ));
    }
    let rebound = jobs.bind_lease(&proof).await.unwrap();
    assert_eq!(rebound.snapshot().attempt, 2);
    assert_eq!(rebound.transfer().bytes_done_total, 3);
    let (first, same) = tokio::join!(
        publish_delivered_file(&store, &proof, &delivery),
        publish_delivered_file(&store, &proof, &delivery)
    );
    let receipt = first.unwrap();
    assert_eq!(same.unwrap(), receipt);
    let published = jobs
        .target(&request.key, &delivery.target_key)
        .await
        .unwrap();
    assert_eq!(published.publication.as_ref(), Some(&receipt));
    assert_eq!((published.staged_bytes, published.high_water_bytes), (3, 3));
    assert!(published.sealed);
    assert_eq!(
        jobs.query(&request.key).await.unwrap().state(),
        JobState::Running
    );
    let other = FileDelivery {
        command_id: uuid::Uuid::now_v7().to_string(),
        ..delivery.clone()
    };
    assert!(matches!(
        publish_delivered_file(&store, &proof, &other).await,
        Err(JobError::Conflict)
    ));
    let completed = jobs.complete(&rebound).await.unwrap();
    assert_eq!(
        (completed.published_bytes, completed.published_files),
        (bytes.len() as u64, 1)
    );
    jobs.compact_completed(&request.key).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
    let reopened = Store::open_existing(url).await.unwrap();
    assert_eq!(
        publish_delivered_file(&reopened, &stale, &delivery)
            .await
            .unwrap(),
        receipt
    );
    for conflict in [
        FileDelivery {
            name: "renamed".into(),
            ..delivery.clone()
        },
        FileDelivery {
            source_version: "v2".into(),
            ..delivery.clone()
        },
        FileDelivery {
            publication_scope: "changed".into(),
            ..delivery.clone()
        },
        FileDelivery {
            file: file(b"different"),
            ..delivery.clone()
        },
    ] {
        assert!(matches!(
            publish_delivered_file(&reopened, &stale, &conflict).await,
            Err(JobError::Conflict)
        ));
    }
    fixture_store::check(reopened.connection()).await.unwrap();
    reopened.close().await.unwrap();
    drop(file_use);
    cas.close().await.unwrap();
}

#[tokio::test]
async fn verified_delivery_is_fenced_and_replays_after_compaction() {
    let temp = tempfile::tempdir().unwrap();
    remote_delivery(&format!(
        "sqlite:{}",
        temp.path().join("delivery.db").display()
    ))
    .await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_verified_delivery_is_fenced_and_replays_after_compaction() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    fixture_store::migrate(&url).await.unwrap();
    remote_delivery(&url).await;
}
fn file(bytes: &[u8]) -> ItemFile {
    ItemFile {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
        media_type: "application/octet-stream".into(),
    }
}
async fn prepare(
    store: &Store,
    request: &SubmitJob,
    version: &str,
    bytes: &[u8],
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
                size: Some(bytes.len() as u64),
                public_metadata: Vec::new(),
                directory: false,
            },
        )
        .await
        .unwrap();
    stage_file(&jobs, &claim, &target.key, bytes).await;
    (claim, jobs.target(&request.key, &target.key).await.unwrap())
}

async fn stage_file(jobs: &JobStore, claim: &JobClaim, key: &str, bytes: &[u8]) {
    stage_descriptor(jobs, claim, key, file(bytes)).await;
}

async fn stage_descriptor(jobs: &JobStore, claim: &JobClaim, key: &str, f: ItemFile) {
    jobs.pin_publication(claim, key).await.unwrap();
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.start_staging(claim, key, &stage).await.unwrap();
    jobs.progress(claim, key, &stage, f.size).await.unwrap();
    jobs.prepare(claim, key, Some(f.clone())).await.unwrap();
    jobs.sealed(claim, key, &f.hash, f.size).await.unwrap();
}
async fn mutate(store: &Store, space: &ItemSpaceKey, mutation: ItemMutation) -> ItemMutationResult {
    store
        .item_mutate(space, &uuid::Uuid::now_v7().to_string(), None, &[mutation])
        .await
        .unwrap()
}
async fn count(store: &Store, table: &str, column: &str) -> i32 {
    store
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new(column))
                .from(Alias::new(table)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", column)
        .unwrap()
}

async fn publication_lifecycle(url: &str) {
    let now_ms = || {
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let store = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let r = request(&store).await;
    let (a, ta) = prepare(&store, &r, "v1", b"first").await;
    let before_publish = now_ms();
    let first = weft_ingest::jobs::publish_job_target(&store, &a, &ta.key)
        .await
        .unwrap();
    assert!((before_publish..=now_ms()).contains(&first.first_published_at_ms.unwrap()));
    assert!(first.replaced_at_ms.is_none());
    assert_eq!(first.effect, PublicationEffect::Created);
    assert!(first.item_receipt.as_ref().unwrap().durable);
    jobs.complete(&a).await.unwrap();
    let (b, tb) = prepare(&store, &next(&r), "v1", b"first").await;
    let before = store.item_state(&r.space).await.unwrap();
    let reused = weft_ingest::jobs::publish_job_target(&store, &b, &tb.key)
        .await
        .unwrap();
    assert_eq!(reused.object, first.object);
    assert_eq!(reused.first_published_at_ms, first.first_published_at_ms);
    assert!(reused.replaced_at_ms.is_none());
    assert_eq!(reused.effect, PublicationEffect::Unchanged);
    assert!(reused.item_receipt.is_none());
    assert_eq!(before, store.item_state(&r.space).await.unwrap());
    jobs.complete(&b).await.unwrap();
    let (c, tc) = prepare(&store, &next(&r), "v2", b"second").await;
    // An unrelated publication in the same space does not invalidate the pin.
    mutate(
        &store,
        &r.space,
        ItemMutation::Create {
            temp_id: "unrelated".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "Unrelated".into(),
            properties: Default::default(),
            file: None,
        },
    )
    .await;
    let before_replace = now_ms();
    let update = weft_ingest::jobs::publish_job_target(&store, &c, &tc.key)
        .await
        .unwrap();
    assert_eq!(update.object.item_id, first.object.item_id);
    assert_eq!(update.first_published_at_ms, first.first_published_at_ms);
    assert!((before_replace..=now_ms()).contains(&update.replaced_at_ms.unwrap()));
    assert_eq!(
        weft_ingest::jobs::publish_job_target(&store, &c, &tc.key)
            .await
            .unwrap(),
        update
    );
    assert_eq!(update.object.revision, 2);
    assert_eq!(update.effect, PublicationEffect::Updated);
    assert_eq!(
        store
            .item_local_file(&r.space, &first.object.item_id)
            .await
            .unwrap()
            .unwrap()
            .hash,
        file(b"second").hash
    );
    assert_eq!(
        jobs.target(&r.key, &ta.key).await.unwrap().publication,
        Some(first.clone())
    );
    jobs.complete(&c).await.unwrap();
    let before_quota = count(&store, "weft_ingest_quota", "accepted").await;
    let summary = jobs.compact_completed(&r.key).await.unwrap();
    assert_eq!(summary.root_object_revision, 1);
    assert_eq!(summary.root_item_id, first.object.item_id);
    assert_eq!(jobs.compact_completed(&r.key).await.unwrap(), summary);
    assert_eq!(
        count(&store, "weft_ingest_quota", "accepted").await,
        before_quota - 1
    );
    assert!(jobs.targets(&r.key, "", 128).await.unwrap().is_empty());
    assert_eq!(
        jobs.submit(r.clone()).await.unwrap(),
        JobRecord::Compacted(summary.clone())
    );
    let mut changed = r.clone();
    changed.name = "other".into();
    assert!(matches!(
        jobs.submit(changed).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        jobs.publication_object(&first.object.reference)
            .await
            .unwrap(),
        Some(update.object)
    );
    assert!(fixture_store::check(store.connection()).await.is_ok());
    drop(jobs);
    store.close().await.unwrap();
    let reopened = Store::open_existing(url).await.unwrap();
    assert_eq!(
        JobStore::new(&reopened).query(&r.key).await.unwrap(),
        JobRecord::Compacted(summary)
    );
    reopened.close().await.unwrap();
}
#[tokio::test]
async fn stable_item_update_historical_proof_compaction_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("ledger.db").display());
    fixture_store::migrate(&url).await.unwrap();
    publication_lifecycle(&url).await;
}

async fn absent_and_stale_pins(url: &str) {
    let store = Store::open_existing(url).await.unwrap();
    let other = Store::open_existing(url).await.unwrap();
    let jobs = JobStore::new(&store);
    let r = request(&store).await;
    let (a, ta) = prepare(&store, &r, "v1", b"bytes").await;
    let (b, tb) = prepare(&other, &next(&r), "v1", b"bytes").await;
    let (one, two) = tokio::join!(
        weft_ingest::jobs::publish_job_target(&store, &a, &ta.key),
        weft_ingest::jobs::publish_job_target(&other, &b, &tb.key)
    );
    let one = one.unwrap();
    let two = two.unwrap();
    assert_eq!(one.object, two.object);
    assert!(one.first_published_at_ms.is_some());
    assert_eq!(one.first_published_at_ms, two.first_published_at_ms);
    assert_ne!(one.effect, two.effect);
    assert_eq!(
        one.item_receipt.is_some() as u32 + two.item_receipt.is_some() as u32,
        1
    );
    jobs.complete(&a).await.unwrap();
    jobs.complete(&b).await.unwrap();
    let (c, tc) = prepare(&store, &next(&r), "v2", b"new").await;
    let (d, td) = prepare(&other, &next(&r), "v3", b"newer").await;
    weft_ingest::jobs::publish_job_target(&store, &c, &tc.key)
        .await
        .unwrap();
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&other, &d, &td.key).await,
        Err(JobError::Conflict)
    ));
    let (bad, tbad) = prepare(&store, &next(&r), "v2", b"different").await;
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&store, &bad, &tbad.key).await,
        Err(JobError::SourceChanged)
    ));
    assert!(
        jobs.target(&d.snapshot().request.key, &td.key)
            .await
            .unwrap()
            .publication
            .is_none()
    );
    drop(jobs);
    store.close().await.unwrap();
    other.close().await.unwrap();
}
#[tokio::test]
async fn two_pools_absent_same_version_reuse_and_revision_pin_rejects_stale_download() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("concurrent.db").display());
    fixture_store::migrate(&url).await.unwrap();
    absent_and_stale_pins(&url).await;
}
#[tokio::test]
async fn user_projection_and_entry_edits_are_conflicts_without_restore() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let mut r = request(&store).await;
    let parent = mutate(
        &store,
        &r.space,
        ItemMutation::Create {
            temp_id: "parent".into(),
            kind: ItemContentKind::Metadata,
            types: vec![DIRECTORY_TYPE.into()],
            title: "Parent".into(),
            properties: Default::default(),
            file: None,
        },
    )
    .await
    .created_items["parent"]
        .clone();
    r.parent_item_id = Some(parent);
    let (a, ta) = prepare(&store, &r, "v1", b"first").await;
    let one = weft_ingest::jobs::publish_job_target(&store, &a, &ta.key)
        .await
        .unwrap();
    jobs.complete(&a).await.unwrap();
    let edge = jobs.target(&r.key, &ta.key).await.unwrap().edge_id.unwrap();
    let (same, tsame) = prepare(&store, &next(&r), "v1", b"first").await;
    let before = store.item_state(&r.space).await.unwrap();
    assert!(
        weft_ingest::jobs::publish_job_target(&store, &same, &tsame.key)
            .await
            .unwrap()
            .item_receipt
            .is_none()
    );
    assert_eq!(before, store.item_state(&r.space).await.unwrap());
    jobs.complete(&same).await.unwrap();
    let mut renamed = next(&r);
    renamed.name = "New provider file name".into();
    let (renamed_claim, renamed_file) = prepare(&store, &renamed, "v2", b"second").await;
    assert!(matches!(
        publish_job_target(&store, &renamed_claim, &renamed_file.key).await,
        Err(JobError::Conflict)
    ));
    let (b, tb) = prepare(&store, &next(&r), "v2", b"second").await;
    mutate(
        &store,
        &r.space,
        ItemMutation::SetTitle {
            item: ItemRef::Id(one.object.item_id.clone()),
            title: "User title".into(),
        },
    )
    .await;
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&store, &b, &tb.key).await,
        Err(JobError::Conflict)
    ));
    // A fully restored projection is deliberately not an Item history/ABA promise.
    mutate(
        &store,
        &r.space,
        ItemMutation::SetTitle {
            item: ItemRef::Id(one.object.item_id.clone()),
            title: r.name.clone(),
        },
    )
    .await;
    mutate(
        &store,
        &r.space,
        ItemMutation::SetEdgeName {
            edge_id: edge.clone(),
            name: "User entry".into(),
        },
    )
    .await;
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&store, &b, &tb.key).await,
        Err(JobError::Conflict)
    ));
    mutate(
        &store,
        &r.space,
        ItemMutation::SetEdgeName {
            edge_id: edge,
            name: r.name.clone(),
        },
    )
    .await;
    mutate(
        &store,
        &r.space,
        ItemMutation::Delete {
            item: ItemRef::Id(one.object.item_id.clone()),
        },
    )
    .await;
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&store, &b, &tb.key).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        jobs.publication_object(&one.object.reference)
            .await
            .unwrap(),
        Some(one.object)
    );
    drop(jobs);
    store.close().await.unwrap();
}
#[tokio::test]
async fn expected_root_is_in_digest_and_rejects_changed_resolve_before_any_target() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let mut r = request(&store).await;
    let expected = SourceTarget {
        id: "canonical".into(),
        name: "provider name".into(),
        version: "opaque-v1".into(),
        size: Some(5),
        public_metadata: Vec::new(),
        directory: false,
    };
    r.expected_root = Some(expected.clone());
    jobs.submit(r.clone()).await.unwrap();
    let mut changed = r.clone();
    changed.expected_root.as_mut().unwrap().version = "opaque-v2".into();
    assert_ne!(r.digest().unwrap(), changed.digest().unwrap());
    assert!(matches!(
        jobs.submit(changed).await,
        Err(JobError::Conflict)
    ));
    let claim = jobs
        .claim(&r.key, &r.target_node, "worker", 60_000)
        .await
        .unwrap();
    let mut changed = expected.clone();
    changed.version = "opaque-v2".into();
    assert!(matches!(
        jobs.record_root(&claim, changed).await,
        Err(JobError::SourceChanged)
    ));
    assert!(jobs.targets(&r.key, "", 128).await.unwrap().is_empty());
    for table in [
        "weft_ingest_target",
        "weft_publication_object",
        "weft_publication_placement",
        "weft_item",
        "weft_item_local_file",
    ] {
        assert_eq!(row_count(&store, table).await, 0);
    }
    let first = jobs.record_root(&claim, expected.clone()).await.unwrap();
    let mut display_only = expected;
    display_only.name = "new label".into();
    assert_eq!(jobs.record_root(&claim, display_only).await.unwrap(), first);
    assert_eq!(row_count(&store, "weft_ingest_target").await, 1);

    drop(jobs);
    store.close().await.unwrap();
}
#[tokio::test]
async fn explicit_recovery_is_bounded_clears_owner_only_and_strict_open_does_not_recover() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("recovery.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let mut before = Vec::new();
    for _ in 0..129 {
        let r = request(&store).await;
        jobs.submit(r.clone()).await.unwrap();
        let claim = jobs
            .claim(&r.key, &r.target_node, "lost-owner", 60_000)
            .await
            .unwrap();
        before.push(claim.snapshot().clone());
    }
    drop(jobs);
    store.close().await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    assert!(matches!(
        fixture_store::check(store.connection()).await,
        Err(StoreError::Schema)
    ));
    assert_eq!(
        fixture_store::check_recoverable(store.connection())
            .await
            .unwrap()
            .node_id,
        store.identity().await.unwrap()
    );
    assert!(
        weft_ingest::jobs::recover_offline_job_claims(&store, None, 0)
            .await
            .is_err()
    );
    assert!(
        weft_ingest::jobs::recover_offline_job_claims(&store, None, 129)
            .await
            .is_err()
    );
    let first = weft_ingest::jobs::recover_offline_job_claims(&store, None, 128)
        .await
        .unwrap();
    assert_eq!(first.jobs.len(), 128);
    assert!(!first.exhausted);
    let last = weft_ingest::jobs::recover_offline_job_claims(&store, first.through, 128)
        .await
        .unwrap();
    assert_eq!(last.jobs.len(), 1);
    assert!(last.exhausted);
    let jobs = JobStore::new(&store);
    for mut old in before {
        let now = jobs
            .query(&old.request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap();
        old.state = JobState::Paused;
        old.worker_id = None;
        old.lease_until_ms = None;
        old.revision += 1;
        assert_eq!(now, old);
    }
    fixture_store::check(store.connection()).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}
#[tokio::test]
async fn foreign_node_and_malformed_claim_reject_recovery_admission() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let mut r = request(&store).await;
    r.target_node = format!("owner-{}", uuid::Uuid::now_v7());
    jobs.submit(r.clone()).await.unwrap();
    jobs.claim(&r.key, &r.target_node, "foreign", 60_000)
        .await
        .unwrap();
    assert!(
        fixture_store::check_recoverable(store.connection())
            .await
            .is_err()
    );
    assert!(matches!(
        weft_ingest::jobs::recover_offline_job_claims(&store, None, 128).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(jobs.query(&r.key).await.unwrap().state(), JobState::Running);
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_job"))
                .value(Alias::new("claim_token"), "malformed"),
        )
        .await
        .unwrap();
    assert!(
        fixture_store::check_recoverable(store.connection())
            .await
            .is_err()
    );
    drop(jobs);
    store.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_publication_lifecycle_and_two_pool_claim_object_space_locking() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    fixture_store::migrate(&url).await.unwrap();
    publication_lifecycle(&url).await;
    absent_and_stale_pins(&url).await;
}

async fn row_count(store: &Store, table: &str) -> i64 {
    store
        .connection()
        .query_one(
            Query::select()
                .expr_as(Expr::val(1).count(), Alias::new("n"))
                .from(Alias::new(table)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}
async fn folder(store: &Store, jobs: &JobStore, claim: &JobClaim, key: &str) {
    jobs.pin_publication(claim, key).await.unwrap();
    jobs.prepare(claim, key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(store, claim, key)
        .await
        .unwrap();
}

#[tokio::test]
async fn directory_revision_keeps_both_entry_names_and_accepts_new_children_until_user_rename() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let mut r = request(&store).await;
    r.incremental = Some(IncrementalDiscovery::Initial);
    let root = SourceTarget {
        id: r.source.clone(),
        name: r.name.clone(),
        version: "root".into(),
        directory: true,
        size: None,
        public_metadata: vec![],
    };
    let other = SourceTarget {
        id: "other".into(),
        name: "Other".into(),
        ..root.clone()
    };
    let directory = SourceTarget {
        id: "directory".into(),
        name: "Original".into(),
        version: "v1".into(),
        ..root.clone()
    };
    let key = directory.key();
    let list = async |claim: &JobClaim, parent: &SourceTarget, targets: &[SourceTarget]| {
        jobs.record_page(
            claim,
            &parent.key(),
            &[],
            DiscoveryPage {
                targets,
                ..Default::default()
            },
        )
        .await
    };
    let discover = async |request: &SubmitJob, target: &SourceTarget| {
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "worker", 60_000)
            .await
            .unwrap();
        jobs.record_root(&claim, root.clone()).await.unwrap();
        folder(&store, &jobs, &claim, &root.key()).await;
        list(&claim, &root, &[target.clone(), other.clone()])
            .await
            .unwrap();
        folder(&store, &jobs, &claim, &other.key()).await;
        let alias = SourceTarget {
            name: format!("Also {}", target.name),
            ..target.clone()
        };
        list(&claim, &other, &[alias]).await.unwrap();
        jobs.pin_publication(&claim, &key).await.unwrap();
        jobs.prepare(&claim, &key, None).await.unwrap();
        claim
    };
    let first = discover(&r, &directory).await;
    let created = publish_job_target(&store, &first, &key).await.unwrap();
    let id = &created.object.item_id;
    let primary = jobs.target(&r.key, &key).await.unwrap().edge_id.unwrap();
    let parent = jobs
        .next_placement(&r.key)
        .await
        .unwrap()
        .unwrap()
        .parent_item_id;
    let extra = publish_job_placement(&store, &first, &parent, &key)
        .await
        .unwrap()
        .unwrap();
    list(&first, &directory, &[]).await.unwrap();
    jobs.complete(&first).await.unwrap();
    let before = store.item_parents(&r.space, id, "", 10).await.unwrap();
    assert_eq!(before.entries.len(), 2);
    for (edge_id, name) in [(&primary, "Original"), (&extra.edge_id, "Also Original")] {
        assert!(before.entries.iter().any(|entry| {
            entry
                .edge
                .as_ref()
                .is_some_and(|e| &e.id == edge_id && e.name == name)
        }));
    }

    let mut second = next(&r);
    second.incremental = Some(IncrementalDiscovery::Checkpoint(vec![1]));
    let revised = SourceTarget {
        version: "v2".into(),
        name: "Revised".into(),
        ..directory.clone()
    };
    let claim = discover(&second, &revised).await;
    let updated = publish_job_target(&store, &claim, &key).await.unwrap();
    assert_eq!(updated.effect, PublicationEffect::Updated);
    assert_eq!(updated.object.revision, 2);
    assert_eq!(updated.object.source_version, revised.version);
    assert_eq!(&updated.object.item_id, id);
    assert!(updated.item_receipt.is_none());
    let target = jobs.target(&second.key, &key).await.unwrap();
    assert_eq!(target.name, revised.name);
    assert_eq!(target.edge_id.as_ref(), Some(&primary));
    let reused = publish_job_placement(&store, &claim, &parent, &key)
        .await
        .unwrap()
        .unwrap();
    assert!(!reused.created);
    assert_eq!(reused.edge_id, extra.edge_id);
    assert_eq!(
        store.item_parents(&r.space, id, "", 10).await.unwrap(),
        before
    );
    assert_eq!(
        store
            .item_get(&r.space, id)
            .await
            .unwrap()
            .unwrap()
            .summary
            .title,
        directory.name
    );

    // Two declarations of one directory under the same parent in a single
    // page must still agree. The failed page leaves the listing open.
    let nested = SourceTarget {
        id: "nested".into(),
        ..directory.clone()
    };
    let conflicting = SourceTarget {
        name: "Conflicting".into(),
        ..nested.clone()
    };
    assert!(matches!(
        list(&claim, &revised, &[nested, conflicting]).await,
        Err(JobError::SourceChanged)
    ));
    let child = SourceTarget {
        id: "child".into(),
        name: "Child".into(),
        directory: false,
        size: Some(4),
        ..directory.clone()
    };
    list(&claim, &revised, std::slice::from_ref(&child))
        .await
        .unwrap();
    stage_file(&jobs, &claim, &child.key(), b"data").await;
    let file = publish_job_target(&store, &claim, &child.key())
        .await
        .unwrap();
    jobs.complete(&claim).await.unwrap();
    let children = store
        .item_children(&r.space, Some(id), "", 10)
        .await
        .unwrap();
    assert_eq!(children.entries.len(), 1);
    assert_eq!(children.entries[0].item.id, file.object.item_id);

    // The provider keeps the revised label on its next unchanged listing.
    let state = store.item_state(&r.space).await.unwrap();
    let claim = discover(&next(&second), &revised).await;
    let unchanged = publish_job_target(&store, &claim, &key).await.unwrap();
    assert_eq!(unchanged.effect, PublicationEffect::Unchanged);
    assert_eq!(unchanged.object, updated.object);
    assert_eq!(
        publish_job_placement(&store, &claim, &parent, &key)
            .await
            .unwrap(),
        Some(reused)
    );
    list(&claim, &revised, &[]).await.unwrap();
    jobs.complete(&claim).await.unwrap();
    assert_eq!(store.item_state(&r.space).await.unwrap(), state);
    fixture_store::check(store.connection()).await.unwrap();

    // A matching provider label cannot legitimize a user's local edit.
    let renamed = SourceTarget {
        name: "User name".into(),
        version: "v3".into(),
        ..directory
    };
    let claim = discover(&next(&second), &renamed).await;
    mutate(
        &store,
        &r.space,
        ItemMutation::SetEdgeName {
            edge_id: primary,
            name: renamed.name.clone(),
        },
    )
    .await;
    assert!(matches!(
        publish_job_target(&store, &claim, &key).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        jobs.publication_object(&updated.object.reference)
            .await
            .unwrap(),
        Some(updated.object)
    );
    store.close().await.unwrap();
}

#[tokio::test]
async fn compact_more_than_one_page_and_resume_compacting_preserves_objects() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("compact.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let r = request(&store).await;
    jobs.submit(r.clone()).await.unwrap();
    let claim = jobs
        .claim(&r.key, &r.target_node, "worker", 60_000)
        .await
        .unwrap();
    let root = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "root".into(),
                name: "root".into(),
                version: String::new(),
                size: None,
                public_metadata: Vec::new(),
                directory: true,
            },
        )
        .await
        .unwrap();
    folder(&store, &jobs, &claim, &root.key).await;
    let children: Vec<_> = (0..128)
        .map(|i| SourceTarget {
            id: format!("child-{i:03}"),
            name: format!("child-{i:03}"),
            version: String::new(),
            size: None,
            public_metadata: Vec::new(),
            directory: true,
        })
        .collect();
    jobs.record_page(
        &claim,
        &root.key,
        &[],
        DiscoveryPage {
            targets: &children,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for child in &children {
        folder(&store, &jobs, &claim, &child.key()).await;
        jobs.record_page(&claim, &child.key(), &[], Default::default())
            .await
            .unwrap();
    }
    jobs.complete(&claim).await.unwrap();
    assert_eq!(row_count(&store, "weft_ingest_target").await, 129);
    // Force the final quota transaction to fail after the real 128+1 target
    // deletion batches commit. No job state or receipt is fabricated.
    store
        .connection()
        .execute(Table::rename().table("weft_ingest_quota", "fixture_ingest_quota"))
        .await
        .unwrap();
    assert!(matches!(
        jobs.compact_completed(&r.key).await,
        Err(JobError::Database(_))
    ));
    store
        .connection()
        .execute(Table::rename().table("fixture_ingest_quota", "weft_ingest_quota"))
        .await
        .unwrap();
    assert_eq!(row_count(&store, "weft_ingest_placement").await, 0);
    assert_eq!(row_count(&store, "weft_ingest_target").await, 0);
    drop(jobs);
    store.close().await.unwrap();
    let store = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    assert!(matches!(
        jobs.query(&r.key).await.unwrap(),
        JobRecord::Compacting(_)
    ));
    assert!(fixture_store::check(store.connection()).await.is_err());
    fixture_store::check_recoverable(store.connection())
        .await
        .unwrap();
    let page = weft_ingest::jobs::resume_offline_job_compactions(
        store.connection(),
        &weft_storage::WriterFence::Unfenced,
        None,
        128,
    )
    .await
    .unwrap();
    assert_eq!(page.jobs, vec![r.key.clone()]);
    assert_eq!(page.through, Some(r.key.clone()));
    assert!(page.exhausted);
    let result = jobs.compact_completed(&r.key).await.unwrap();
    assert_eq!(result.targets, 129);
    assert_eq!(row_count(&store, "weft_ingest_target").await, 0);
    assert_eq!(row_count(&store, "weft_publication_object").await, 129);
    assert_eq!(row_count(&store, "weft_publication_placement").await, 128);
    assert_eq!(count(&store, "weft_ingest_quota", "accepted").await, 0);
    fixture_store::check(store.connection()).await.unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn scope_binding_kind_change_and_different_absent_content_do_not_create_replacements() {
    let store = fixture_store::open("sqlite::memory:").await.unwrap();
    let jobs = JobStore::new(&store);
    let r = request(&store).await;
    let (a, ta) = prepare(&store, &r, "v1", b"one").await;
    let (b, tb) = prepare(&store, &next(&r), "v2", b"two").await;
    let one = weft_ingest::jobs::publish_job_target(&store, &a, &ta.key)
        .await
        .unwrap();
    assert!(matches!(
        weft_ingest::jobs::publish_job_target(&store, &b, &tb.key).await,
        Err(JobError::Conflict)
    ));
    let mut wrong_scope = next(&r);
    wrong_scope.plugin_id = "other-provider".into();
    assert!(matches!(
        jobs.submit(wrong_scope).await,
        Err(JobError::Conflict)
    ));
    let wrong_kind = next(&r);
    jobs.submit(wrong_kind.clone()).await.unwrap();
    let claim = jobs
        .claim(&wrong_kind.key, &wrong_kind.target_node, "worker", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: r.source.clone(),
                name: "folder".into(),
                version: "v3".into(),
                size: None,
                public_metadata: Vec::new(),
                directory: true,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        jobs.pin_publication(&claim, &target.key).await,
        Err(JobError::Conflict)
    ));
    assert_eq!(
        jobs.publication_object(&one.object.reference)
            .await
            .unwrap(),
        Some(one.object)
    );
    assert_eq!(row_count(&store, "weft_publication_object").await, 1);
    drop(jobs);
    store.close().await.unwrap();
}
