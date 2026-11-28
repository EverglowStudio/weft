use crate::fixture_store;
use crate::jobs::*;
use std::sync::Arc;
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_storage::{
    Store,
    items::*,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

struct Prepared {
    root: tempfile::TempDir,
    store: Arc<Store>,
    files: Arc<ManagedFiles>,
    jobs: JobStore,
    claim: JobClaim,
    target: TargetSnapshot,
    bytes: Vec<u8>,
}

impl Prepared {
    async fn new(url: Option<&str>) -> Self {
        let root = tempfile::tempdir().unwrap();
        let local = format!("sqlite:{}", root.path().join("state.db").display());
        let store = Arc::new(fixture_store::open(url.unwrap_or(&local)).await.unwrap());
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let jobs = JobStore::new(&store);
        let id = uuid::Uuid::now_v7().to_string();
        let request = SubmitJob {
            key: JobKey {
                namespace: "publication".into(),
                command_id: id.clone(),
            },
            publication_scope: id.clone(),
            incremental: None,
            expected_root: None,
            target_node: store.identity().await.unwrap(),
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: id,
            },
            parent_item_id: None,
            source: "file".into(),
            name: "A real file".into(),
            max_file_bytes: 1024,
        };
        jobs.submit(request.clone())
            .await
            .unwrap()
            .into_full()
            .unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "first", 60_000)
            .await
            .unwrap();
        let bytes = b"verified bytes across the CAS and SQL crash boundary".to_vec();
        let source = SourceTarget {
            id: "file".into(),
            name: "file".into(),
            version: "version-1".into(),
            size: Some(bytes.len() as u64),
            public_metadata: Vec::new(),
            directory: false,
        };
        let target = jobs.record_root(&claim, source).await.unwrap();
        jobs.pin_publication(&claim, &target.key).await.unwrap();
        let name = format!("{}.part", uuid::Uuid::now_v7());
        jobs.start_staging(&claim, &target.key, &name)
            .await
            .unwrap();
        let stage = root.path().join(&name);
        std::fs::write(&stage, &bytes).unwrap();
        std::fs::File::open(stage).unwrap().sync_all().unwrap();
        jobs.progress(&claim, &target.key, &name, bytes.len() as u64)
            .await
            .unwrap();
        let file = ItemFile {
            hash: blake3::hash(&bytes).to_hex().to_string(),
            size: bytes.len() as u64,
            media_type: "application/octet-stream".into(),
        };
        let target = jobs.prepare(&claim, &target.key, Some(file)).await.unwrap();
        Self {
            root,
            store,
            files,
            jobs,
            claim,
            target,
            bytes,
        }
    }

    async fn seal(&mut self) {
        let manifest = self
            .files
            .import_file(
                self.root
                    .path()
                    .join(self.target.stage_name.as_ref().unwrap()),
            )
            .await
            .unwrap();
        let file = self.target.intent.as_ref().unwrap().file.as_ref().unwrap();
        assert_eq!(
            (manifest.hash.as_str(), manifest.size),
            (file.hash.as_str(), file.size)
        );
        self.jobs
            .sealed(&self.claim, &self.target.key, &manifest.hash, manifest.size)
            .await
            .unwrap();
        self.target = self
            .jobs
            .target(&self.claim.snapshot().request.key, &self.target.key)
            .await
            .unwrap();
    }

    async fn take_over(&mut self) -> JobClaim {
        let key = &self.claim.snapshot().request.key;
        self.store
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_ingest_job"))
                    .value(Alias::new("lease_until_ms"), 0_i64)
                    .and_where(Expr::col(Alias::new("namespace")).eq(&key.namespace))
                    .and_where(Expr::col(Alias::new("command_id")).eq(&key.command_id)),
            )
            .await
            .unwrap();
        self.jobs
            .claim(
                key,
                &self.claim.snapshot().request.target_node,
                "replacement",
                60_000,
            )
            .await
            .unwrap()
    }

    async fn assert_unpublished(&self) {
        let request = &self.claim.snapshot().request;
        assert!(
            self.store
                .item_children(&request.space, None, "", 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        assert!(
            self.jobs
                .target(&request.key, &self.target.key)
                .await
                .unwrap()
                .item_id
                .is_none()
        );
        assert_eq!(
            self.jobs
                .query(&request.key)
                .await
                .unwrap()
                .into_full()
                .unwrap()
                .published_files,
            0
        );
    }

    async fn close(self) {
        self.files.close().await.unwrap();
        drop(self.files);
        drop(self.jobs);
        Arc::try_unwrap(self.store)
            .ok()
            .expect("publication users drained")
            .close()
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn intent_before_cas_never_publishes_ready_and_can_resume() {
    let mut p = Prepared::new(None).await;
    p.assert_unpublished().await;
    let old = p.claim.clone();
    p.claim = p.take_over().await;
    p.seal().await;
    assert!(matches!(
        crate::jobs::publish_job_target(&p.store, &old, &p.target.key).await,
        Err(JobError::LeaseLost)
    ));
    p.assert_unpublished().await;
    crate::jobs::publish_job_target(&p.store, &p.claim, &p.target.key)
        .await
        .unwrap();
    assert_eq!(
        p.jobs.complete(&p.claim).await.unwrap().published_bytes,
        p.bytes.len() as u64
    );
    p.close().await;
}

async fn buffered_bytes_cannot_publish_after_takeover(url: Option<&str>) {
    let mut p = Prepared::new(url).await;
    p.seal().await;
    let target_buffered_by_old_attempt = p.target.clone();
    let new_claim = p.take_over().await;
    // All bytes, a verified CAS object and an old successful stream result may
    // already be buffered. Only the SQL claim guard decides publish authority.
    assert!(matches!(
        crate::jobs::publish_job_target(&p.store, &p.claim, &target_buffered_by_old_attempt.key)
            .await,
        Err(JobError::LeaseLost)
    ));
    p.assert_unpublished().await;
    crate::jobs::publish_job_target(&p.store, &new_claim, &p.target.key)
        .await
        .unwrap();
    let result = p.jobs.complete(&new_claim).await.unwrap();
    assert_eq!((result.attempt, result.published_files), (2, 1));
    p.close().await;
}

#[tokio::test]
async fn sqlite_buffered_old_attempt_is_rejected_inside_publication_transaction() {
    buffered_bytes_cannot_publish_after_takeover(None).await;
}

#[tokio::test]
async fn cas_sealed_before_sql_and_lost_commit_reply_replay_one_mapping() {
    let mut p = Prepared::new(None).await;
    p.seal().await;
    p.assert_unpublished().await;
    let request = p.claim.snapshot().request.clone();
    // Treat the first successful return as a lost acknowledgement and replay
    // the same intent, including its post-write mapping and Ready observation.
    crate::jobs::publish_job_target(&p.store, &p.claim, &p.target.key)
        .await
        .unwrap();
    let first = p.jobs.target(&request.key, &p.target.key).await.unwrap();
    let first_state = p.store.item_state(&request.space).await.unwrap();
    crate::jobs::publish_job_target(&p.store, &p.claim, &p.target.key)
        .await
        .unwrap();
    assert_eq!(
        p.jobs.target(&request.key, &p.target.key).await.unwrap(),
        first
    );
    assert_eq!(
        p.store.item_state(&request.space).await.unwrap(),
        first_state
    );
    assert_eq!(
        p.jobs
            .query(&request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .published_files,
        1
    );
    let fact = p
        .store
        .item_local_file(&request.space, first.item_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.status, fact.verified_bytes),
        (LocalFileStatus::Ready, p.bytes.len() as u64)
    );
    let receipt = first
        .publication
        .as_ref()
        .unwrap()
        .item_receipt
        .as_ref()
        .unwrap();
    assert!(receipt.durable && receipt.applied);
    let operation = p
        .store
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new("batch_id"))
                .from(Alias::new("weft_item_operation"))
                .and_where(Expr::col(Alias::new("batch_id")).eq(&receipt.batch_id)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        operation.try_get::<String>("", "batch_id").unwrap(),
        receipt.batch_id
    );
    p.close().await;
}

#[tokio::test]
async fn failed_ready_postwrite_rolls_back_item_and_command_receipt() {
    let mut p = Prepared::new(None).await;
    p.seal().await;
    let request = p.claim.snapshot().request.clone();
    let file = p.target.intent.as_ref().unwrap().file.clone().unwrap();
    let command_id = uuid::Uuid::now_v7().to_string();
    let mutations = vec![ItemMutation::Create {
        types: vec!["weft:file".into()],
        temp_id: "item".into(),
        kind: ItemContentKind::File,
        title: "rollback probe".into(),
        properties: Default::default(),
        file: Some(file),
    }];
    let tx = p.jobs.begin().await.unwrap();
    p.jobs.guard_in_transaction(&tx, &p.claim).await.unwrap();
    let pending = p
        .store
        .item_mutate_in_transaction(&tx, &request.space, &command_id, None, &mutations)
        .await
        .unwrap();
    let wrong = LocalFileFact {
        hash: "0".repeat(64),
        size: p.bytes.len() as u64,
        status: LocalFileStatus::Ready,
        verified_bytes: p.bytes.len() as u64,
    };
    let (state, changed) = p
        .store
        .item_record_file_fact_in_transaction(
            &tx,
            &request.space,
            &pending.created_items["item"],
            &wrong,
            true,
        )
        .await
        .unwrap();
    assert!(state.is_none() && !changed);
    tx.rollback().await.unwrap();
    p.assert_unpublished().await;
    // This must also work after a cold external transaction was rolled back;
    // no uncommitted shard or command receipt may have escaped into the cache.
    crate::jobs::publish_job_target(&p.store, &p.claim, &p.target.key)
        .await
        .unwrap();
    assert_eq!(p.jobs.complete(&p.claim).await.unwrap().published_files, 1);
    p.close().await;
}

#[tokio::test]
async fn durable_withdrawal_between_cas_and_sql_leaves_only_unreferenced_cas() {
    let mut p = Prepared::new(None).await;
    p.seal().await;
    p.jobs
        .cancel(&p.claim.snapshot().request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert!(matches!(
        crate::jobs::publish_job_target(&p.store, &p.claim, &p.target.key).await,
        Err(JobError::LeaseLost)
    ));
    p.assert_unpublished().await;
    let file = p.target.intent.as_ref().unwrap().file.as_ref().unwrap();
    assert_eq!(
        std::fs::read(p.files.ready_path(&file.hash).await.unwrap()).unwrap(),
        p.bytes
    );
    p.close().await;
}

#[tokio::test]
async fn reopened_pool_recovers_sealed_intent_and_original_item_command() {
    let mut p = Prepared::new(None).await;
    p.seal().await;
    let original = p.target.intent.as_ref().unwrap().clone();
    let claim = p.take_over().await;
    let reopened = fixture_store::open(&format!(
        "sqlite:{}",
        p.root.path().join("state.db").display()
    ))
    .await
    .unwrap();
    let jobs = JobStore::new(&reopened);
    let target = jobs
        .target(&claim.snapshot().request.key, &p.target.key)
        .await
        .unwrap();
    assert_eq!(target.intent.as_ref(), Some(&original));
    let hash = original.file.as_ref().unwrap().hash.clone();
    assert_eq!(
        std::fs::read(p.files.ready_path(&hash).await.unwrap()).unwrap(),
        p.bytes
    );
    crate::jobs::publish_job_target(&reopened, &claim, &target.key)
        .await
        .unwrap();
    let first = jobs
        .target(&claim.snapshot().request.key, &p.target.key)
        .await
        .unwrap();
    // Replay from another cold SQL pool after the durable commit; result and
    // Ready remain tied to the original command mapping rather than new UUIDs.
    crate::jobs::publish_job_target(&p.store, &claim, &target.key)
        .await
        .unwrap();
    assert_eq!(
        jobs.target(&claim.snapshot().request.key, &p.target.key)
            .await
            .unwrap()
            .item_id,
        first.item_id
    );
    assert_eq!(jobs.complete(&claim).await.unwrap().published_files, 1);
    drop(jobs);
    reopened.close().await.unwrap();
    p.close().await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated WEFT_TEST_DATABASE_URL PostgreSQL fixture"]
async fn postgres_buffered_old_attempt_is_rejected_inside_publication_transaction() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").expect("isolated PostgreSQL fixture");
    fixture_store::migrate(&url).await.unwrap();
    buffered_bytes_cannot_publish_after_takeover(Some(&url)).await;
}
