#![cfg(not(target_arch = "wasm32"))]
//! Admission budgets over real SQLite jobs, preserving retained command receipts.
#[path = "support/store.rs"]
mod fixture_store;
use weft_ingest::jobs::*;
use weft_storage::{
    Store,
    items::ItemSpaceKey,
    sea_orm::{
        ConnectOptions, ConnectionTrait, Database,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn request(store: &Store) -> SubmitJob {
    let scope = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "jobs-budget".into(),
            command_id: "first".into(),
        },
        publication_scope: scope.clone(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "directory-provider".into(),
        artifact: "fixture-v1".into(),
        space: ItemSpaceKey {
            app_id: "budget-contract".into(),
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

fn next(request: &SubmitJob, command: &str) -> SubmitJob {
    let mut request = request.clone();
    request.key.command_id = command.into();
    request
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

async fn complete_directory(store: &Store, jobs: &JobStore, request: &SubmitJob) -> JobRecord {
    let claim = jobs
        .claim(&request.key, &request.target_node, "fixture", 60_000)
        .await
        .unwrap();
    let root = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                version: "v1".into(),
                size: None,
                public_metadata: Vec::new(),
                directory: true,
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(store, &claim, &root.key)
        .await
        .unwrap();
    jobs.record_page(&claim, &root.key, &[], Default::default())
        .await
        .unwrap();
    let completed = jobs.complete(&claim).await.unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.targets, 1);
    JobRecord::Full(Box::new(completed))
}

#[test]
fn job_budget_validates_admission_limits() {
    assert_eq!(DEFAULT_JOB_BUDGET, 4096);
    assert_eq!(MAX_JOBS, 8192);
    assert_eq!(JobBudget::default().max_jobs(), DEFAULT_JOB_BUDGET);
    assert_eq!(
        JobBudget::default(),
        JobBudget::new(DEFAULT_JOB_BUDGET).unwrap()
    );
    for limit in [1, DEFAULT_JOB_BUDGET, MAX_JOBS] {
        assert_eq!(JobBudget::new(limit).unwrap().max_jobs(), limit);
    }
    for limit in [0, MAX_JOBS + 1, u32::MAX] {
        assert!(matches!(JobBudget::new(limit), Err(JobError::Invalid(_))));
    }
}

#[tokio::test]
async fn batch_admission_isolates_a_late_scope_conflict_and_preserves_replay() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("jobs.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::with_budget(&store, JobBudget::new(2).unwrap());
    let first = request(&store).await;
    let mut conflict = next(&first, "conflict");
    conflict.plugin_id = "different-provider".into();
    let second = next(&first, "second");
    let full = next(&first, "full");
    let records = jobs
        .submit_batch(&[
            first.clone(),
            conflict.clone(),
            second.clone(),
            first.clone(),
            full.clone(),
        ])
        .await
        .unwrap();
    assert_eq!(records.len(), 5);
    assert_eq!(records[0].as_ref().unwrap().key(), &first.key);
    assert!(matches!(records[1], Err(JobError::Conflict)));
    assert_eq!(records[2].as_ref().unwrap().key(), &second.key);
    assert_eq!(records[3].as_ref().unwrap(), records[0].as_ref().unwrap());
    assert!(matches!(records[4], Err(JobError::Capacity)));
    assert_eq!(accepted(store.connection()).await, 2);
    assert!(matches!(
        jobs.query(&conflict.key).await,
        Err(JobError::NotFound)
    ));
    assert!(matches!(
        jobs.query(&full.key).await,
        Err(JobError::NotFound)
    ));
    drop(jobs);
    store.close().await.unwrap();
    let reopened = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&reopened);
    assert_eq!(
        &jobs.query(&first.key).await.unwrap(),
        records[0].as_ref().unwrap()
    );
    assert_eq!(
        &jobs.query(&second.key).await.unwrap(),
        records[2].as_ref().unwrap()
    );
    drop(jobs);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn smaller_budgets_replay_completed_jobs_without_releasing_capacity() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("jobs.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    assert_eq!(JobStore::new(&store).job_budget(), JobBudget::default());
    let budget = JobBudget::new(2).unwrap();
    let jobs = JobStore::with_budget(&store, JobBudget::new(1).unwrap());
    let cloned = jobs.clone();
    cloned.set_job_budget(budget);
    assert_eq!(jobs.job_budget(), budget);
    assert_eq!(cloned.job_budget(), budget);
    assert_eq!(JobStore::new(&store).job_budget(), JobBudget::default());
    let first = request(&store).await;
    let second = next(&first, "second");
    let third = next(&first, "third");
    let first_pending = cloned.submit(first.clone()).await.unwrap();
    let second_pending = jobs.submit(second.clone()).await.unwrap();
    assert_eq!(accepted(store.connection()).await, 2);
    assert_eq!(jobs.submit(first.clone()).await.unwrap(), first_pending);
    let mut conflict = first.clone();
    conflict.name = "Changed".into();
    assert!(matches!(
        jobs.submit(conflict.clone()).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        jobs.submit(third.clone()).await,
        Err(JobError::Capacity)
    ));
    assert!(matches!(
        jobs.query(&third.key).await,
        Err(JobError::NotFound)
    ));

    let completed = complete_directory(&store, &jobs, &first).await;
    let receipt = receipt_bytes(store.connection(), &first.key).await;
    let targets = jobs.targets(&first.key, "", MAX_PAGE).await.unwrap();
    assert_eq!(targets.len(), 1);
    assert!(targets[0].publication.is_some());
    jobs.set_job_budget(JobBudget::new(1).unwrap());
    assert_eq!(cloned.job_budget(), JobBudget::new(1).unwrap());
    assert_eq!(accepted(store.connection()).await, 2);
    assert_eq!(receipt_bytes(store.connection(), &first.key).await, receipt);
    assert_eq!(cloned.submit(first.clone()).await.unwrap(), completed);
    assert!(matches!(
        cloned.submit(third.clone()).await,
        Err(JobError::Capacity)
    ));
    cloned.set_job_budget(budget);
    assert_eq!(accepted(store.connection()).await, 2);
    assert_eq!(jobs.submit(first.clone()).await.unwrap(), completed);
    assert!(matches!(
        jobs.submit(third.clone()).await,
        Err(JobError::Capacity)
    ));

    let lower = JobStore::with_budget(&store, JobBudget::new(1).unwrap());
    assert_eq!(lower.query(&first.key).await.unwrap(), completed);
    assert_eq!(lower.submit(first.clone()).await.unwrap(), completed);
    assert_eq!(lower.submit(second.clone()).await.unwrap(), second_pending);
    assert_eq!(
        lower
            .list(&first.key.namespace, "", MAX_PAGE)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        lower.submit(conflict.clone()).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        lower.submit(third.clone()).await,
        Err(JobError::Capacity)
    ));

    let larger = JobStore::with_budget(&store, JobBudget::new(3).unwrap());
    let third_pending = larger.submit(third.clone()).await.unwrap();
    assert_eq!(accepted(store.connection()).await, 3);
    assert_eq!(jobs.job_budget(), budget);
    assert!(matches!(
        jobs.submit(next(&first, "fourth")).await,
        Err(JobError::Capacity)
    ));
    drop((jobs, cloned, lower, larger));
    store.close().await.unwrap();

    let reopened = Store::open_existing(&url).await.unwrap();
    assert_eq!(JobStore::new(&reopened).job_budget(), JobBudget::default());
    let lower = JobStore::with_budget(&reopened, JobBudget::new(1).unwrap());
    assert_eq!(accepted(reopened.connection()).await, 3);
    assert_eq!(lower.query(&first.key).await.unwrap(), completed);
    assert_eq!(lower.submit(first.clone()).await.unwrap(), completed);
    assert_eq!(lower.query(&second.key).await.unwrap(), second_pending);
    assert_eq!(lower.submit(third).await.unwrap(), third_pending);
    assert_eq!(
        lower.targets(&first.key, "", MAX_PAGE).await.unwrap(),
        targets
    );
    assert_eq!(
        receipt_bytes(reopened.connection(), &first.key).await,
        receipt
    );
    assert!(matches!(
        lower.submit(conflict).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        lower.submit(next(&first, "fourth")).await,
        Err(JobError::Capacity)
    ));
    drop(lower);
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn explicit_budget_crosses_4096_and_reopens_with_default_and_read_only_handles() {
    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", directory.path().join("jobs.db").display());
    let store = fixture_store::open(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    let first = request(&store).await;
    jobs.submit(first.clone()).await.unwrap();
    let completed = complete_directory(&store, &jobs, &first).await;
    let receipt = receipt_bytes(store.connection(), &first.key).await;
    let targets = jobs.targets(&first.key, "", MAX_PAGE).await.unwrap();

    // Every retained job is admitted through the public API; the quota is never seeded.
    for index in 1..DEFAULT_JOB_BUDGET {
        jobs.submit(next(&first, &format!("job-{index}")))
            .await
            .unwrap();
    }
    assert_eq!(
        accepted(store.connection()).await,
        DEFAULT_JOB_BUDGET as i32
    );
    let extra = next(&first, "over-default");
    assert!(matches!(
        jobs.submit(extra.clone()).await,
        Err(JobError::Capacity)
    ));
    assert_eq!(jobs.submit(first.clone()).await.unwrap(), completed);

    let budget = JobBudget::new(DEFAULT_JOB_BUDGET + 1).unwrap();
    let larger = JobStore::with_budget(&store, budget);
    let extra_record = larger.submit(extra.clone()).await.unwrap();
    assert_eq!(accepted(store.connection()).await, budget.max_jobs() as i32);
    assert_eq!(jobs.submit(extra.clone()).await.unwrap(), extra_record);
    let mut conflict = extra.clone();
    conflict.source = "changed".into();
    assert!(matches!(
        jobs.submit(conflict).await,
        Err(JobError::Conflict)
    ));
    assert!(matches!(
        larger.submit(next(&first, "over-budget")).await,
        Err(JobError::Capacity)
    ));
    drop((jobs, larger));
    store.close().await.unwrap();

    let reopened = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&reopened);
    assert_eq!(jobs.job_budget(), JobBudget::default());
    assert_eq!(accepted(reopened.connection()).await, 4097);
    assert_eq!(jobs.query(&first.key).await.unwrap(), completed);
    assert_eq!(jobs.submit(first.clone()).await.unwrap(), completed);
    assert_eq!(jobs.submit(extra.clone()).await.unwrap(), extra_record);
    assert_eq!(
        jobs.targets(&first.key, "", MAX_PAGE).await.unwrap(),
        targets
    );
    assert_eq!(
        receipt_bytes(reopened.connection(), &first.key).await,
        receipt
    );
    assert!(matches!(
        jobs.submit(next(&first, "over-budget")).await,
        Err(JobError::Capacity)
    ));
    drop(jobs);
    reopened.close().await.unwrap();

    let mut options = ConnectOptions::new(format!("{url}?mode=ro"));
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
    let connection = Database::connect(options).await.unwrap();
    fixture_store::check(&connection).await.unwrap();
    assert_eq!(accepted(&connection).await, 4097);
    assert_eq!(
        JobStore::query_connection(&connection, &first.key)
            .await
            .unwrap(),
        completed
    );
    assert_eq!(
        JobStore::query_connection(&connection, &extra.key)
            .await
            .unwrap(),
        extra_record
    );
    assert_eq!(receipt_bytes(&connection, &first.key).await, receipt);
    connection.close().await.unwrap();
}
