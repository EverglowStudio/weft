#![cfg(not(target_arch = "wasm32"))]
//! Contracts for reclaiming unsealed staging scratch files belonging to
//! permanently settled unsuccessful jobs, both at startup and live at runtime.

#[path = "support/store.rs"]
mod fixture_store;

use std::{
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{net::UnixListener, sync::Notify};
use weft_core::{ConnectError, files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{Config, Error, IngestRuntime, jobs::*};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, CancellationToken, DiscoverRequest, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin,
    PluginStream, ReadRequest, Server as PluginServer,
};
use weft_storage::{
    items::ItemSpaceKey,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

fn make_request(target_node: String, name: &str) -> SubmitJob {
    let scope = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "settled-stage-reclaim".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: scope.clone(),
        target_node,
        plugin_id: "provider".into(),
        artifact: "binary1".into(),
        space: ItemSpaceKey {
            app_id: "generic".into(),
            workspace_id: scope,
        },
        parent_item_id: None,
        source: format!("source-{name}"),
        incremental: None,
        expected_root: None,
        name: name.into(),
        max_file_bytes: 4096,
    }
}

async fn stage_and_fail_retained(
    jobs: &JobStore,
    staging_root: &Path,
    request: &SubmitJob,
    stage_name: &str,
    stage_bytes: usize,
) -> JobKey {
    jobs.submit(request.clone()).await.unwrap();
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, &request.key)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let claim = jobs
        .claim(&request.key, &request.target_node, "worker-1", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: request.source.clone(),
                name: request.name.clone(),
                directory: false,
                version: "v1".into(),
                size: Some(stage_bytes as u64),
                public_metadata: vec![],
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.start_staging(&claim, &target.key, stage_name)
        .await
        .unwrap();
    jobs.progress(&claim, &target.key, stage_name, stage_bytes as u64)
        .await
        .unwrap();

    let part_path = staging_root.join(stage_name);
    std::fs::write(&part_path, vec![0xAB; stage_bytes]).unwrap();
    std::fs::write(part_path.with_extension("chunks"), b"chunks").unwrap();

    jobs.fail(
        &claim,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "download".into(),
            detail: "network failure".into(),
        },
    )
    .await
    .unwrap();
    request.key.clone()
}

async fn settle_unsuccessful(jobs: &JobStore, key: &JobKey) -> bool {
    let tx = jobs.begin().await.unwrap();
    let archived = JobStore::settle_unsuccessful_in_transaction(&tx, key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    archived
}

#[tokio::test]
async fn startup_sweep_reclaims_settled_unsuccessful_and_preserves_claimable_retained() {
    let tmp = tempfile::tempdir().unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();

    // Job 1: permanently settled into archive (`archived_unsuccessful`).
    let archived_req = make_request(node.clone(), "archived");
    let archived_stage = format!("{}.part", uuid::Uuid::now_v7());
    let archived_key =
        stage_and_fail_retained(&jobs, &staging_root, &archived_req, &archived_stage, 512).await;
    assert!(settle_unsuccessful(&jobs, &archived_key).await);

    // Job 2: permanently settled when archive is full (`settled_full`).
    let settled_full_req = make_request(node.clone(), "settled-full");
    let settled_full_stage = format!("{}.part", uuid::Uuid::now_v7());
    let settled_full_key = stage_and_fail_retained(
        &jobs,
        &staging_root,
        &settled_full_req,
        &settled_full_stage,
        512,
    )
    .await;
    // Saturate archived_rows so settlement takes the `settled_full` disposition.
    store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_ingest_quota"))
                .value(Alias::new("archived_rows"), MAX_ARCHIVE_ROWS as i32)
                .and_where(Expr::col(Alias::new("id")).eq(1)),
        )
        .await
        .unwrap();
    assert!(!settle_unsuccessful(&jobs, &settled_full_key).await);

    // Job 3: failed but still retained (`full_retained`), e.g. awaiting credential retry.
    let retained_req = make_request(node.clone(), "retained");
    let retained_stage = format!("{}.part", uuid::Uuid::now_v7());
    let retained_key =
        stage_and_fail_retained(&jobs, &staging_root, &retained_req, &retained_stage, 512).await;

    assert!(!jobs.stage_recoverable(&archived_stage).await.unwrap());
    assert!(!jobs.stage_recoverable(&settled_full_stage).await.unwrap());
    assert!(jobs.stage_recoverable(&retained_stage).await.unwrap());
    assert!(jobs.is_settled_unsuccessful(&archived_key).await.unwrap());
    assert!(
        jobs.is_settled_unsuccessful(&settled_full_key)
            .await
            .unwrap()
    );
    assert!(!jobs.is_settled_unsuccessful(&retained_key).await.unwrap());

    // Budget (600 B) is smaller than total on-disk stages (1536 B), so open succeeds
    // ONLY because startup sweep reclaims both settled jobs before check_budget().
    let config = Config {
        provider_capacity: Host::new().capacity(),
        lease_ms: 3_000,
        call_timeout: Duration::from_secs(15),
        max_staging_bytes: 600,
    };
    let runtime = IngestRuntime::open(store.clone(), cas, &staging_root, config)
        .await
        .unwrap();

    assert_eq!(runtime.reserved_staging_bytes(), 512);
    assert!(!staging_root.join(&archived_stage).exists());
    assert!(
        !staging_root
            .join(&archived_stage)
            .with_extension("chunks")
            .exists()
    );
    assert!(!staging_root.join(&settled_full_stage).exists());
    assert!(
        !staging_root
            .join(&settled_full_stage)
            .with_extension("chunks")
            .exists()
    );
    assert!(staging_root.join(&retained_stage).exists());
    assert!(
        staging_root
            .join(&retained_stage)
            .with_extension("chunks")
            .exists()
    );

    runtime.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn reclaim_settled_stages_frees_live_budget_without_restart_and_is_fail_closed() {
    let tmp = tempfile::tempdir().unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();

    let job_a_req = make_request(node.clone(), "live-a");
    let stage_a = format!("{}.part", uuid::Uuid::now_v7());
    let key_a = stage_and_fail_retained(&jobs, &staging_root, &job_a_req, &stage_a, 900).await;

    let job_b_req = make_request(node.clone(), "live-b");
    let stage_b = format!("{}.part", uuid::Uuid::now_v7());
    let key_b = stage_and_fail_retained(&jobs, &staging_root, &job_b_req, &stage_b, 100).await;

    // A settled job belonging to another node must never be reclaimed locally.
    let foreign_req = make_request(format!("foreign-{}", uuid::Uuid::now_v7()), "foreign");
    jobs.submit(foreign_req.clone()).await.unwrap();
    let tx = jobs.begin().await.unwrap();
    JobStore::retain_details_in_transaction(&tx, &foreign_req.key)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let foreign_claim = jobs
        .claim(&foreign_req.key, &foreign_req.target_node, "remote", 60_000)
        .await
        .unwrap();
    jobs.fail(
        &foreign_claim,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "download".into(),
            detail: "remote fail".into(),
        },
    )
    .await
    .unwrap();
    assert!(settle_unsuccessful(&jobs, &foreign_req.key).await);

    let config = Config {
        provider_capacity: Host::new().capacity(),
        lease_ms: 3_000,
        call_timeout: Duration::from_secs(15),
        max_staging_bytes: 1024,
    };
    let runtime = IngestRuntime::open(store.clone(), cas, &staging_root, config)
        .await
        .unwrap();
    assert_eq!(runtime.reserved_staging_bytes(), 1000);

    // Fail-closed checks: retained job, absent job, and foreign settled job are no-ops.
    assert!(!runtime.reclaim_settled_stages(&key_a).await.unwrap());
    assert!(staging_root.join(&stage_a).exists());
    assert_eq!(runtime.reserved_staging_bytes(), 1000);

    let absent = JobKey {
        namespace: "settled-stage-reclaim".into(),
        command_id: uuid::Uuid::now_v7().to_string(),
    };
    assert!(!runtime.reclaim_settled_stages(&absent).await.unwrap());
    assert!(
        !runtime
            .reclaim_settled_stages(&foreign_req.key)
            .await
            .unwrap()
    );

    // Settle job A and reclaim live without restarting the runtime.
    assert!(settle_unsuccessful(&jobs, &key_a).await);
    assert!(runtime.reclaim_settled_stages(&key_a).await.unwrap());
    assert_eq!(runtime.reserved_staging_bytes(), 100);
    assert!(!staging_root.join(&stage_a).exists());
    assert!(
        !staging_root
            .join(&stage_a)
            .with_extension("chunks")
            .exists()
    );
    // Job B (still retained) must remain intact.
    assert!(staging_root.join(&stage_b).exists());
    assert!(
        staging_root
            .join(&stage_b)
            .with_extension("chunks")
            .exists()
    );
    assert!(!runtime.reclaim_settled_stages(&key_b).await.unwrap());

    // Idempotent replay on already-reclaimed settled job.
    assert!(runtime.reclaim_settled_stages(&key_a).await.unwrap());
    assert_eq!(runtime.reserved_staging_bytes(), 100);

    runtime.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}

struct StubPlugin;

impl Plugin for StubPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "provider".into(),
            artifact: "binary1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            max_concurrent_jobs: Some(2),
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _call: Call,
        _request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        Err(ConnectError::unimplemented("stub plugin"))
    }

    async fn read(
        &self,
        _call: Call,
        _request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        Err(ConnectError::unimplemented("stub plugin"))
    }
}

#[tokio::test]
async fn reclaim_settled_stages_cancels_live_worker_rejects_observer_and_closed_runtime() {
    let tmp = tempfile::tempdir_in("/tmp").unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();

    // Pre-create a failed+retained job with staged scratch files on disk.
    let req = make_request(node.clone(), "live-worker");
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    let key = stage_and_fail_retained(&jobs, &staging_root, &req, &stage, 640).await;

    // Spin up a minimal in-process plugin handle so start_with_context can enter Active.
    let host = Host::new();
    let sock = tmp.path().join("stub.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    let server = PluginServer::new(StubPlugin).unwrap();
    let plugin_stop = CancellationToken::new();
    let server_stop = plugin_stop.clone();
    let server_task = tokio::spawn(async move { server.serve(listener, server_stop).await });
    let plugin = host
        .register(Registration {
            plugin_id: "provider".into(),
            artifact: "binary1".into(),
            endpoint: Endpoint::DevelopmentSocket(sock),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        })
        .await
        .unwrap();

    // Wire a CompletionObserver that verifies re-entrant reclaim_settled_stages fails closed.
    let runtime_cell: Arc<OnceLock<std::sync::Weak<IngestRuntime>>> = Arc::new(OnceLock::new());
    let observer_result: Arc<std::sync::Mutex<Option<String>>> = Arc::new(Default::default());
    let obs_runtime = runtime_cell.clone();
    let obs_key = key.clone();
    let obs_out = observer_result.clone();
    let observer: weft_ingest::CompletionObserver = Arc::new(move || {
        let rt = obs_runtime.get().and_then(std::sync::Weak::upgrade);
        let k = obs_key.clone();
        let out = obs_out.clone();
        Box::pin(async move {
            if let Some(rt) = rt {
                let msg = match rt.reclaim_settled_stages(&k).await {
                    Err(Error::Invalid(s)) => format!("invalid:{s}"),
                    other => format!("unexpected:{other:?}"),
                };
                *out.lock().unwrap() = Some(msg);
            }
            Ok(())
        })
    });

    let config = Config {
        provider_capacity: host.capacity(),
        lease_ms: 60_000,
        call_timeout: Duration::from_secs(15),
        max_staging_bytes: 2048,
    };
    let runtime = Arc::new(
        IngestRuntime::open_with_completion(store.clone(), cas, &staging_root, config, observer)
            .await
            .unwrap(),
    );
    let _ = runtime_cell.set(Arc::downgrade(&runtime));
    assert_eq!(runtime.reserved_staging_bytes(), 640);

    // Start the job with a preparation callback that blocks until entry.stop is cancelled.
    let entered = Arc::new(Notify::new());
    let saw_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let entered_cb = entered.clone();
    let saw_cancel_cb = saw_cancel.clone();
    let prepare: weft_ingest::ContextPreparation = Arc::new(move |_attempt, stop| {
        let entered = entered_cb.clone();
        let saw_cancel = saw_cancel_cb.clone();
        Box::pin(async move {
            entered.notify_one();
            stop.cancelled().await;
            saw_cancel.store(true, std::sync::atomic::Ordering::SeqCst);
            Err(ConnectError::canceled("stopped by reclaim"))
        })
    });
    let _handle = runtime
        .start_with_context(&key, plugin, prepare)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("worker entered preparation");

    // Externally cancel the job in SQL while the worker is still active.
    jobs.cancel(&key).await.unwrap();

    // reclaim_settled_stages must cancel entry.stop, join the worker, and remove scratch files.
    let reclaimed =
        tokio::time::timeout(Duration::from_secs(5), runtime.reclaim_settled_stages(&key))
            .await
            .expect("reclaim must not stall on active worker")
            .unwrap();
    assert!(reclaimed);
    assert!(saw_cancel.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(runtime.reserved_staging_bytes(), 0);
    assert!(!staging_root.join(&stage).exists());
    assert!(!staging_root.join(&stage).with_extension("chunks").exists());

    // Confirm CompletionObserver re-entry returned Err(Error::Invalid(_)).
    let obs = observer_result.lock().unwrap().clone().unwrap_or_default();
    assert!(
        obs.starts_with("invalid:"),
        "expected Invalid from completion observer, got {obs}"
    );

    runtime.close().await.unwrap();
    assert!(matches!(
        runtime.reclaim_settled_stages(&key).await,
        Err(Error::Closed)
    ));

    plugin_stop.cancel();
    let _ = server_task.await;
    host.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn stage_recoverable_and_reclaim_cover_full_paused_completed_and_cancelled_states() {
    let tmp = tempfile::tempdir().unwrap();
    let staging_root = tmp.path().join("staging");
    std::fs::create_dir_all(&staging_root).unwrap();
    let cas = Arc::new(ManagedFiles::new(
        FileStore::open(tmp.path().join("cas")).unwrap(),
    ));
    let store = Arc::new(fixture_store::open("sqlite::memory:").await.unwrap());
    let jobs = JobStore::new(&store);
    let node = store.identity().await.unwrap();

    // 1. Non-retained `Failed` (details = "full") -> recoverable, NOT settled.
    let failed_full_req = make_request(node.clone(), "failed-full");
    let failed_full_stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.submit(failed_full_req.clone()).await.unwrap();
    let claim = jobs
        .claim(&failed_full_req.key, &node, "w", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: failed_full_req.source.clone(),
                name: failed_full_req.name.clone(),
                directory: false,
                version: "v1".into(),
                size: Some(128),
                public_metadata: vec![],
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    jobs.start_staging(&claim, &target.key, &failed_full_stage)
        .await
        .unwrap();
    std::fs::write(staging_root.join(&failed_full_stage), vec![1_u8; 128]).unwrap();
    jobs.fail(
        &claim,
        JobFailure {
            kind: FailureKind::Provider,
            operation: "download".into(),
            detail: "transient".into(),
        },
    )
    .await
    .unwrap();

    // 2. Non-retained `Paused` (details = "full") -> recoverable, NOT settled.
    let paused_req = make_request(node.clone(), "paused-full");
    let paused_stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.submit(paused_req.clone()).await.unwrap();
    let p_claim = jobs
        .claim(&paused_req.key, &node, "w", 60_000)
        .await
        .unwrap();
    let p_target = jobs
        .record_root(
            &p_claim,
            SourceTarget {
                id: paused_req.source.clone(),
                name: paused_req.name.clone(),
                directory: false,
                version: "v1".into(),
                size: Some(128),
                public_metadata: vec![],
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&p_claim, &p_target.key).await.unwrap();
    jobs.start_staging(&p_claim, &p_target.key, &paused_stage)
        .await
        .unwrap();
    std::fs::write(staging_root.join(&paused_stage), vec![2_u8; 128]).unwrap();
    jobs.pause(&p_claim).await.unwrap();

    // 3. `Cancelled` -> NOT recoverable, IS settled/reclaimable.
    let cancelled_req = make_request(node.clone(), "cancelled");
    let cancelled_stage = format!("{}.part", uuid::Uuid::now_v7());
    let cancelled_key =
        stage_and_fail_retained(&jobs, &staging_root, &cancelled_req, &cancelled_stage, 256).await;

    assert!(jobs.stage_recoverable(&failed_full_stage).await.unwrap());
    assert!(jobs.stage_recoverable(&paused_stage).await.unwrap());
    assert!(
        !jobs
            .is_settled_unsuccessful(&failed_full_req.key)
            .await
            .unwrap()
    );
    assert!(!jobs.is_settled_unsuccessful(&paused_req.key).await.unwrap());

    let config = Config {
        provider_capacity: Host::new().capacity(),
        lease_ms: 3_000,
        call_timeout: Duration::from_secs(15),
        max_staging_bytes: 2048,
    };
    let runtime = IngestRuntime::open(store.clone(), cas, &staging_root, config)
        .await
        .unwrap();
    assert_eq!(runtime.reserved_staging_bytes(), 128 + 128 + 256);

    assert!(
        !runtime
            .reclaim_settled_stages(&failed_full_req.key)
            .await
            .unwrap()
    );
    assert!(
        !runtime
            .reclaim_settled_stages(&paused_req.key)
            .await
            .unwrap()
    );
    assert!(staging_root.join(&failed_full_stage).exists());
    assert!(staging_root.join(&paused_stage).exists());

    // Cancel job 3 and reclaim via reclaim_settled_stages.
    jobs.cancel(&cancelled_key).await.unwrap();
    assert!(!jobs.stage_recoverable(&cancelled_stage).await.unwrap());
    assert!(jobs.is_settled_unsuccessful(&cancelled_key).await.unwrap());
    assert!(
        runtime
            .reclaim_settled_stages(&cancelled_key)
            .await
            .unwrap()
    );
    assert!(!staging_root.join(&cancelled_stage).exists());
    assert_eq!(runtime.reserved_staging_bytes(), 256);

    runtime.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    fixture_store::check(store.connection()).await.unwrap();
    Arc::try_unwrap(store)
        .unwrap_or_else(|_| panic!("store still referenced"))
        .close()
        .await
        .unwrap();
}
