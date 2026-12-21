#![cfg(unix)]

#[path = "support/store.rs"]
mod fixture_store;

use futures::future::BoxFuture;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{
    Config, DetachedFileReader, DetachedProgressSink, DetachedReadRequest, DetachedReadResult,
    DetachedStageWriter, Error, HandoffClaimExpectation, IncrementalDiscovery, IngestRuntime,
    JobKey, JobState, JobStore, ProviderCapacity, SubmitJob,
    jobs::{JobError, TargetExclusion},
};
use weft_plugin_host::{Endpoint, Host, PluginHandle, Registration};
use weft_plugin_sdk::{
    Call, CancellationToken, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream,
    Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, Server, SkipReason, Target,
    TargetCheckpoint,
};
use weft_storage::{Store, items::ItemSpaceKey};

const WAIT: Duration = Duration::from_secs(15);

fn payload_for(id: &str) -> Vec<u8> {
    let seed = id
        .bytes()
        .fold(17u8, |acc, b| acc.wrapping_mul(31).wrapping_add(b));
    (0..4096usize)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn target_file(id: &str) -> Target {
    let data = payload_for(id);
    Target {
        id: id.into(),
        display_name: format!("{id}.bin"),
        version: "v1".into(),
        directory: false,
        size: Some(data.len() as u64),
        ..Default::default()
    }
}

fn target_dir(id: &str) -> Target {
    Target {
        id: id.into(),
        display_name: id.into(),
        version: "v1".into(),
        directory: true,
        size: None,
        ..Default::default()
    }
}

#[derive(Clone)]
struct PageSpec {
    targets: Vec<Target>,
    checkpoints: Vec<TargetCheckpoint>,
    next_cursor: Vec<u8>,
    candidate_checkpoint: Vec<u8>,
    confirmed_skips: u64,
}

#[derive(Clone)]
struct DiscoveryOnlyPlugin {
    plugin_id: String,
    pages_by_root: Arc<Mutex<BTreeMap<String, Vec<PageSpec>>>>,
    direct_read_calls: Arc<AtomicUsize>,
}

impl DiscoveryOnlyPlugin {
    fn new(plugin_id: &str) -> Self {
        Self {
            plugin_id: plugin_id.into(),
            pages_by_root: Arc::new(Mutex::new(BTreeMap::new())),
            direct_read_calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn set_pages(&self, root_id: &str, pages: Vec<PageSpec>) {
        self.pages_by_root
            .lock()
            .unwrap()
            .insert(root_id.into(), pages);
    }
}

impl Plugin for DiscoveryOnlyPlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: "v1".into(),
            incremental_discovery: true,
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let pages_map = self.pages_by_root.lock().unwrap().clone();
        if request.describe_only {
            let entry = if pages_map.contains_key(&request.target) {
                target_dir(&request.target)
            } else {
                target_file(&request.target)
            };
            return Ok(Box::pin(async_stream::try_stream! {
                yield DiscoveryFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    entry: Some(entry).into(),
                    r#final: true,
                    sequence: 1,
                    ..Default::default()
                };
            }));
        }
        let pages = pages_map
            .get(&request.target)
            .cloned()
            .ok_or_else(|| ConnectError::not_found("unknown root"))?;
        let start_idx = if request.cursor.is_empty() {
            0usize
        } else {
            usize::from(request.cursor[0])
        };
        let entry = target_dir(&request.target);
        Ok(Box::pin(async_stream::try_stream! {
            for (idx, page) in pages.into_iter().skip(start_idx).enumerate() {
                let seq = (idx + 1) as u64;
                let is_final = page.next_cursor.is_empty();
                yield DiscoveryFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    entry: Some(entry.clone()).into(),
                    targets: page.targets,
                    checkpoints: page.checkpoints,
                    cursor: page.next_cursor,
                    candidate_checkpoint: page.candidate_checkpoint,
                    confirmed_skips: page.confirmed_skips,
                    r#final: is_final,
                    sequence: seq,
                    ..Default::default()
                };
                if is_final {
                    break;
                }
            }
        }))
    }

    async fn read(&self, _: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.direct_read_calls.fetch_add(1, Ordering::SeqCst);
        Err(ConnectError::internal(
            "direct plugin read must not be called when DetachedFileReader is installed",
        ))
    }
}

struct DevPluginServer {
    _sock_dir: tempfile::TempDir,
    socket: PathBuf,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl DevPluginServer {
    async fn start(_dir: &std::path::Path, plugin: DiscoveryOnlyPlugin) -> Self {
        let sock_dir = tempfile::tempdir_in("/tmp").unwrap();
        let socket = sock_dir.path().join("p.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let server = Server::new(plugin).unwrap();
        let task = tokio::spawn(async move { server.serve(listener, task_stop).await });
        Self {
            _sock_dir: sock_dir,
            socket,
            stop,
            task,
        }
    }

    async fn register(&self, host: &Host, plugin_id: &str) -> PluginHandle {
        host.register(Registration {
            plugin_id: plugin_id.into(),
            artifact: "v1".into(),
            endpoint: Endpoint::DevelopmentSocket(self.socket.clone()),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        })
        .await
        .unwrap()
    }

    async fn close(self) {
        self.stop.cancel();
        let _ = tokio::time::timeout(WAIT, self.task).await;
    }
}

fn runtime_config() -> Config {
    Config {
        provider_capacity: ProviderCapacity::new(2, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    }
}

fn make_request(node: &str, plugin_id: &str, root_source: &str, incremental: bool) -> SubmitJob {
    let id = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "detached-seam".into(),
            command_id: id.clone(),
        },
        publication_scope: id.clone(),
        target_node: node.into(),
        plugin_id: plugin_id.into(),
        artifact: "v1".into(),
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: id,
        },
        parent_item_id: None,
        source: root_source.into(),
        incremental: incremental.then_some(IncrementalDiscovery::Initial),
        expected_root: None,
        name: root_source.into(),
        max_file_bytes: 16 * 1024 * 1024,
    }
}

struct LiveTransfer {
    transfer_id: String,
    stage_path: PathBuf,
    size: u64,
    sha256: String,
    finished: bool,
}

#[derive(Default)]
struct MockDetachedState {
    read_calls: Vec<(String, String, u64, String, String)>, // (target_id, request_id, attempt, worker_id, token)
    acked: Vec<String>,
    aborted: Vec<String>,
    fail_once_targets: BTreeSet<String>,
    live: BTreeMap<(JobKey, String), LiveTransfer>,
}

struct MockDetachedReader {
    state: Mutex<MockDetachedState>,
    hold_target: Mutex<Option<String>>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    cancel_observed: Arc<AtomicBool>,
    ack_store_check: Mutex<Option<(Arc<Store>, JobKey, String)>>,
}

impl MockDetachedReader {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockDetachedState::default()),
            hold_target: Mutex::new(None),
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            cancel_observed: Arc::new(AtomicBool::new(false)),
            ack_store_check: Mutex::new(None),
        })
    }

    fn fail_once(&self, target_id: &str) {
        self.state
            .lock()
            .unwrap()
            .fail_once_targets
            .insert(target_id.into());
    }

    fn hold_on_target(&self, target_id: &str) {
        *self.hold_target.lock().unwrap() = Some(target_id.into());
    }

    fn clear_hold(&self) {
        *self.hold_target.lock().unwrap() = None;
    }

    fn set_ack_store_check(&self, store: Arc<Store>, key: JobKey, target_key: String) {
        *self.ack_store_check.lock().unwrap() = Some((store, key, target_key));
    }

    fn read_target_ids(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .read_calls
            .iter()
            .map(|(id, _, _, _, _)| id.clone())
            .collect()
    }

    fn acked_ids(&self) -> Vec<String> {
        self.state.lock().unwrap().acked.clone()
    }

    fn aborted_ids(&self) -> Vec<String> {
        self.state.lock().unwrap().aborted.clone()
    }
}

impl DetachedFileReader for MockDetachedReader {
    fn read_file(
        &self,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        handoff_stop: CancellationToken,
        cancel_stop: CancellationToken,
    ) -> BoxFuture<'_, weft_ingest::Result<DetachedReadResult>> {
        Box::pin(async move {
            let invocation = req.attempt.invocation();
            let should_fail = {
                let mut state = self.state.lock().unwrap();
                state.read_calls.push((
                    req.target.id.clone(),
                    invocation.request_id.clone(),
                    invocation.attempt,
                    req.claim_worker_id.clone(),
                    req.claim_token.clone(),
                ));
                state.fail_once_targets.remove(&req.target.id)
            };
            if should_fail {
                return Err(Error::Provider(weft_plugin_host::Error::from(
                    ConnectError::not_found("mock detached last-item failure"),
                )));
            }

            let data = payload_for(&req.target.id);
            let live_key = (req.job_key.clone(), req.target_key.clone());

            // Check if a live transfer already exists from before handoff!
            let existing = {
                let state = self.state.lock().unwrap();
                state.live.get(&live_key).map(|entry| {
                    (
                        entry.transfer_id.clone(),
                        entry.stage_path.clone(),
                        entry.size,
                        entry.sha256.clone(),
                        entry.finished,
                    )
                })
            };

            let (transfer_id, mut writer, already_finished) =
                if let Some((tid, path, size, sha, true)) = existing {
                    on_bytes(size);
                    return Ok(DetachedReadResult {
                        transfer_id: tid,
                        stage_path: path,
                        size,
                        sha256: sha,
                    });
                } else if let Some((tid, _, _, _, false)) = existing {
                    // Re-attached to in-flight transfer after handoff: rewrite/complete cleanly.
                    let w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        0,
                    )?;
                    (tid, Some(w), false)
                } else {
                    let tid = format!("tx-{}-{}", req.target.id, uuid::Uuid::now_v7());
                    let w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    self.state.lock().unwrap().live.insert(
                        live_key.clone(),
                        LiveTransfer {
                            transfer_id: tid.clone(),
                            stage_path: req.stage_dir.join(&req.stage_name),
                            size: data.len() as u64,
                            sha256: String::new(),
                            finished: false,
                        },
                    );
                    (tid, Some(w), false)
                };

            let held = self.hold_target.lock().unwrap().as_deref() == Some(req.target.id.as_str());
            let half = data.len() / 2;
            if let Some(w) = writer.as_mut()
                && !already_finished
            {
                let start = req.read_start as usize;
                if start < half {
                    w.write_chunk(&data[start..half])?;
                    on_bytes(half as u64);
                }
            }
            if held {
                self.started.notify_waiters();
                tokio::select! {
                    biased;
                    _ = cancel_stop.cancelled() => {
                        self.cancel_observed.store(true, Ordering::SeqCst);
                        return Err(Error::Cancelled);
                    }
                    _ = handoff_stop.cancelled() => {
                        // Detach cleanly WITHOUT cancelling worker or removing live transfer.
                        return Err(Error::HandedOff);
                    }
                    _ = self.release.notified() => {}
                }
            }
            if cancel_stop.is_cancelled() {
                self.cancel_observed.store(true, Ordering::SeqCst);
                return Err(Error::Cancelled);
            }
            if handoff_stop.is_cancelled() {
                return Err(Error::HandedOff);
            }

            let mut w = writer.expect("writer present");
            let write_from = w.written() as usize;
            if write_from < data.len() {
                w.write_chunk(&data[write_from..])?;
            }
            let staged = w.finish()?;
            on_bytes(staged.size);

            {
                let mut state = self.state.lock().unwrap();
                state.live.insert(
                    live_key,
                    LiveTransfer {
                        transfer_id: transfer_id.clone(),
                        stage_path: staged.path.clone(),
                        size: staged.size,
                        sha256: staged.sha256.clone(),
                        finished: true,
                    },
                );
            }

            Ok(DetachedReadResult {
                transfer_id,
                stage_path: staged.path,
                size: staged.size,
                sha256: staged.sha256,
            })
        })
    }

    fn ack_published(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let tid = transfer_id.to_owned();
        Box::pin(async move {
            let store_check = self.ack_store_check.lock().unwrap().clone();
            if let Some((store, key, target_key)) = store_check {
                let target = JobStore::new(&store)
                    .target(&key, &target_key)
                    .await
                    .expect("target must exist in DB before ack_published");
                assert!(
                    target.publication.is_some() && target.item_id.is_some(),
                    "ack_published MUST be called ONLY AFTER publish_sealed_job_targets commits!"
                );
            }
            let mut state = self.state.lock().unwrap();
            state.acked.push(tid.clone());
            state.live.retain(|_, entry| entry.transfer_id != tid);
            Ok(())
        })
    }

    fn abort_transfer(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let tid = transfer_id.to_owned();
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            state.aborted.push(tid.clone());
            state.live.retain(|_, entry| entry.transfer_id != tid);
            Ok(())
        })
    }

    fn has_live_transfer(&self, job_key: &JobKey) -> BoxFuture<'_, bool> {
        let key = job_key.clone();
        Box::pin(async move {
            self.state
                .lock()
                .unwrap()
                .live
                .keys()
                .any(|(k, _)| k == &key)
        })
    }

    fn active_transfer_id(
        &self,
        job_key: &JobKey,
        target_key: &str,
    ) -> BoxFuture<'_, Option<String>> {
        let lookup = (job_key.clone(), target_key.to_owned());
        Box::pin(async move {
            self.state
                .lock()
                .unwrap()
                .live
                .get(&lookup)
                .map(|entry| entry.transfer_id.clone())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_reader_multipage_multi_attachment_empty_skip_and_last_item_failure_retry() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("detached-multi.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        runtime_config(),
    )
    .await
    .unwrap();

    let plugin_impl = DiscoveryOnlyPlugin::new("detached-plugin");
    // 2 pages, 3 items: page 1 has 2 attachments on the same page + 1 skip;
    // page 2 has 1 attachment + 1 skip + terminal candidate_checkpoint.
    let multi_pages = vec![
        PageSpec {
            targets: vec![target_file("att-1"), target_file("att-2")],
            checkpoints: vec![
                TargetCheckpoint {
                    target_id: "att-1".into(),
                    position: 1,
                    checkpoint: b"ckpt-1".to_vec(),
                    ..Default::default()
                },
                TargetCheckpoint {
                    target_id: "att-2".into(),
                    position: 2,
                    checkpoint: b"ckpt-2".to_vec(),
                    ..Default::default()
                },
            ],
            next_cursor: vec![1],
            candidate_checkpoint: Vec::new(),
            confirmed_skips: 1,
        },
        PageSpec {
            targets: vec![target_file("att-3")],
            checkpoints: vec![TargetCheckpoint {
                target_id: "att-3".into(),
                position: 3,
                checkpoint: b"ckpt-3".to_vec(),
                ..Default::default()
            }],
            next_cursor: Vec::new(),
            candidate_checkpoint: b"ckpt-final".to_vec(),
            confirmed_skips: 1,
        },
    ];
    plugin_impl.set_pages("multi-root", multi_pages.clone());
    plugin_impl.set_pages(
        "empty-root",
        vec![PageSpec {
            targets: Vec::new(),
            checkpoints: Vec::new(),
            next_cursor: Vec::new(),
            candidate_checkpoint: b"ckpt-empty".to_vec(),
            confirmed_skips: 2,
        }],
    );
    plugin_impl.set_pages("fail-last-root", multi_pages);

    let direct_reads = plugin_impl.direct_read_calls.clone();
    let server = DevPluginServer::start(dir.path(), plugin_impl).await;
    let host = Host::with_capacity(runtime_config().provider_capacity);
    let plugin = server.register(&host, "detached-plugin").await;

    let reader = MockDetachedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    // 1) Multi-page (2 pages, 3 items), multi-attachment same page, confirmed skips.
    let req_multi = make_request(&node, "detached-plugin", "multi-root", true);
    runtime.submit(req_multi.clone()).await.unwrap();
    let snap = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_multi.key, plugin.clone(), b"ctx-multi".to_vec())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap.state, JobState::Completed);
    assert_eq!(snap.published_files, 3);
    assert_eq!(snap.confirmed_skips, 2);
    assert_eq!(
        snap.candidate_checkpoint.as_deref(),
        Some(b"ckpt-final".as_slice())
    );
    assert_eq!(reader.read_target_ids(), vec!["att-1", "att-2", "att-3"]);
    assert_eq!(reader.acked_ids().len(), 3);
    // Verify authorized invocation identity matches job_key.request_id() and attempt 1.
    let expected_req_id = req_multi.key.request_id().unwrap();
    for (_, req_id, attempt, _, _) in &reader.state.lock().unwrap().read_calls {
        assert_eq!(req_id, &expected_req_id);
        assert_eq!(*attempt, 1);
    }
    // Verify CAS actually holds the exact verified bytes for all 3 items.
    for id in ["att-1", "att-2", "att-3"] {
        let target_key = blake3::hash(id.as_bytes()).to_hex().to_string();
        let t = runtime
            .jobs()
            .target(&req_multi.key, &target_key)
            .await
            .unwrap();
        let file = t.publication.unwrap().object.file.unwrap();
        let mut r = files.open_reader(&file.hash).await.unwrap();
        let bytes = r.read_at(0, file.size).unwrap();
        assert_eq!(bytes.as_ref(), payload_for(id).as_slice());
    }

    // 2) Empty directory completes cleanly with confirmed skips and 0 detached reads.
    let reads_before_empty = reader.read_target_ids().len();
    let req_empty = make_request(&node, "detached-plugin", "empty-root", true);
    runtime.submit(req_empty.clone()).await.unwrap();
    let empty_snap = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_empty.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(empty_snap.state, JobState::Completed);
    assert_eq!(empty_snap.published_files, 0);
    assert_eq!(empty_snap.confirmed_skips, 2);
    assert_eq!(
        empty_snap.candidate_checkpoint.as_deref(),
        Some(b"ckpt-empty".as_slice())
    );
    assert_eq!(reader.read_target_ids().len(), reads_before_empty);

    // 3) Last-item failure does NOT complete/advance checkpoint; retry publishes ONLY missing item!
    reader.state.lock().unwrap().read_calls.clear();
    reader.state.lock().unwrap().acked.clear();
    reader.fail_once("att-3");
    let req_fail = make_request(&node, "detached-plugin", "fail-last-root", true);
    runtime.submit(req_fail.clone()).await.unwrap();
    let first_err = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_fail.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(first_err.is_provider_failure());
    let failed_snap = runtime
        .jobs()
        .query(&req_fail.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(failed_snap.state, JobState::Failed);
    assert_eq!(failed_snap.published_files, 2);
    assert_eq!(reader.acked_ids().len(), 2);
    let att3_key = blake3::hash(b"att-3").to_hex().to_string();
    let att3_before = runtime
        .jobs()
        .target(&req_fail.key, &att3_key)
        .await
        .unwrap();
    assert!(att3_before.publication.is_none());
    assert!(att3_before.failure.is_some());

    // Retry the exact same job: ONLY att-3 is read and published!
    reader.state.lock().unwrap().read_calls.clear();
    let retried = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_fail.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(retried.state, JobState::Completed);
    assert_eq!(retried.published_files, 3);
    assert_eq!(reader.read_target_ids(), vec!["att-3"]);
    assert_eq!(reader.acked_ids().len(), 3);
    assert_eq!(direct_reads.load(Ordering::SeqCst), 0);

    runtime.close_for_shutdown().await.unwrap();
    drop(runtime);
    drop(plugin);
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deletion_suppression_enforced_on_start_resumable_and_start_adopted_resumable() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("detached-excl.db").display());
    let bootstrap = fixture_store::open(&url).await.unwrap();
    let node = bootstrap.identity().await.unwrap();
    bootstrap.close().await.unwrap();

    let cas_root = dir.path().join("cas");
    let staging_root = dir.path().join("staging");

    let plugin_impl = DiscoveryOnlyPlugin::new("excl-plugin");
    plugin_impl.set_pages(
        "excl-root-1",
        vec![PageSpec {
            targets: vec![target_file("keep-1"), target_file("deleted-1")],
            checkpoints: Vec::new(),
            next_cursor: Vec::new(),
            candidate_checkpoint: b"ckpt-1".to_vec(),
            confirmed_skips: 0,
        }],
    );
    // Page 1 has inflight-1; Page 2 has deleted-2 (discovered after Host B adopts!).
    plugin_impl.set_pages(
        "excl-root-2",
        vec![
            PageSpec {
                targets: vec![target_file("inflight-1")],
                checkpoints: Vec::new(),
                next_cursor: vec![1],
                candidate_checkpoint: Vec::new(),
                confirmed_skips: 0,
            },
            PageSpec {
                targets: vec![target_file("deleted-2")],
                checkpoints: Vec::new(),
                next_cursor: Vec::new(),
                candidate_checkpoint: b"ckpt-2".to_vec(),
                confirmed_skips: 0,
            },
        ],
    );

    let server = DevPluginServer::start(dir.path(), plugin_impl).await;
    let host_a = Host::with_capacity(runtime_config().provider_capacity);
    let plugin_a = server.register(&host_a, "excl-plugin").await;
    let host_b = Host::with_capacity(runtime_config().provider_capacity);
    let plugin_b = server.register(&host_b, "excl-plugin").await;

    let store_a = Arc::new(Store::open_existing(&url).await.unwrap());
    let store_b = Arc::new(Store::open_existing(&url).await.unwrap());
    assert_eq!(
        store_a
            .promote_writer_epoch(Some(1), "host-a")
            .await
            .unwrap(),
        2
    );

    let files_a = Arc::new(ManagedFiles::new(FileStore::open(&cas_root).unwrap()));
    let files_b = Arc::new(ManagedFiles::new(FileStore::open(&cas_root).unwrap()));

    let reader = MockDetachedReader::new();
    let runtime_a = IngestRuntime::open(
        store_a.clone(),
        files_a.clone(),
        &staging_root,
        runtime_config(),
    )
    .await
    .unwrap();
    runtime_a.set_detached_file_reader(Some(reader.clone()));

    let policy = TargetExclusion {
        identity: |_, source| Ok(Some(source.id.clone())),
        excluded: |_, _, id| {
            Box::pin(
                async move { Ok(id.starts_with("deleted-").then_some(SkipReason::Suppressed)) },
            )
        },
        reuse: None,
        before_publish: None,
    };
    let prepare: weft_ingest::ContextPreparation =
        Arc::new(|_, _| Box::pin(async { Ok(b"prepared-ctx".to_vec()) }));

    // Part A: start_resumable enforces exclusion; deleted-1 NEVER invokes read_file.
    let req1 = make_request(&node, "excl-plugin", "excl-root-1", true);
    runtime_a.submit(req1.clone()).await.unwrap();
    let snap1 = tokio::time::timeout(
        WAIT,
        runtime_a
            .start_resumable(&req1.key, plugin_a.clone(), prepare.clone(), policy)
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap1.state, JobState::Completed);
    assert_eq!(snap1.published_files, 1);
    assert_eq!(snap1.confirmed_skips, 1);
    assert_eq!(reader.read_target_ids(), vec!["keep-1"]);
    let del1_key = blake3::hash(b"deleted-1").to_hex().to_string();
    let del1 = runtime_a.jobs().target(&req1.key, &del1_key).await.unwrap();
    assert!(del1.excluded && del1.publication.is_none());

    // Part B: start_adopted_resumable enforces exclusion even when adopt_lease_for_handoff
    // returned a raw JobClaim without exclusion attached!
    reader.state.lock().unwrap().read_calls.clear();
    reader.hold_on_target("inflight-1");
    let req2 = make_request(&node, "excl-plugin", "excl-root-2", true);
    runtime_a.submit(req2.clone()).await.unwrap();
    let started_notified = reader.started.notified();
    let run_a = runtime_a
        .start_resumable(&req2.key, plugin_a.clone(), prepare.clone(), policy)
        .await
        .unwrap();
    tokio::time::timeout(WAIT, started_notified).await.unwrap();

    // Capture Host A's active worker_id & claim before handoff deactivation.
    let before_handoff = runtime_a
        .jobs()
        .query(&req2.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    let worker_a = before_handoff.worker_id.clone().unwrap();
    let inflight_key = blake3::hash(b"inflight-1").to_hex().to_string();
    let inflight_stage = runtime_a
        .jobs()
        .target(&req2.key, &inflight_key)
        .await
        .unwrap()
        .stage_name
        .unwrap();

    runtime_a.deactivate_writer_for_handoff().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(WAIT, run_a.wait()).await.unwrap(),
        Err(Error::HandedOff)
    ));

    // Host B promotes 2 -> 3, activates writer protecting the in-flight stage & job,
    // adopts raw lease, and runs start_adopted_resumable with TargetExclusion!
    assert_eq!(
        store_b
            .promote_writer_epoch(Some(2), "host-b")
            .await
            .unwrap(),
        3
    );
    let runtime_b = IngestRuntime::open_standby(
        store_b.clone(),
        files_b.clone(),
        &staging_root,
        runtime_config(),
        None,
        None,
    )
    .await
    .unwrap();
    runtime_b.set_detached_file_reader(Some(reader.clone()));
    let protected: BTreeSet<String> = [inflight_stage].into_iter().collect();
    let skip_recovery: BTreeSet<JobKey> = [req2.key.clone()].into_iter().collect();
    runtime_b
        .activate_writer(&protected, &skip_recovery)
        .await
        .unwrap();

    let adopted = runtime_b
        .jobs()
        .adopt_lease_for_handoff(
            &req2.key,
            &HandoffClaimExpectation {
                attempt: 1,
                worker_id: worker_a,
                claim_token: None,
            },
            "host-b-worker",
            30_000,
        )
        .await
        .unwrap();
    reader.clear_hold();
    reader.release.notify_waiters();
    let snap2 = tokio::time::timeout(
        WAIT,
        runtime_b
            .start_adopted_resumable(adopted, plugin_b.clone(), prepare, policy)
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(snap2.state, JobState::Completed);
    assert_eq!(snap2.attempt, 1);
    assert_eq!(snap2.published_files, 1);
    assert_eq!(snap2.confirmed_skips, 1);
    // deleted-2 must NEVER have been passed to DetachedFileReader::read_file!
    assert!(
        !reader.read_target_ids().iter().any(|id| id == "deleted-2"),
        "excluded target on adopted claim must never invoke read_file"
    );
    let del2_key = blake3::hash(b"deleted-2").to_hex().to_string();
    let del2 = runtime_b.jobs().target(&req2.key, &del2_key).await.unwrap();
    assert!(del2.excluded && del2.publication.is_none());

    runtime_a.close().await.unwrap();
    runtime_b.close().await.unwrap();
    drop((runtime_a, runtime_b, plugin_a, plugin_b, reader));
    host_a.close().await.unwrap();
    host_b.close().await.unwrap();
    server.close().await;
    files_a.close().await.unwrap();
    files_b.close().await.unwrap();
    Arc::try_unwrap(store_a)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    Arc::try_unwrap(store_b)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_stop_detaches_without_cancelling_worker_and_adopted_host_publishes_before_ack() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        dir.path().join("detached-handoff.db").display()
    );
    let bootstrap = fixture_store::open(&url).await.unwrap();
    let node = bootstrap.identity().await.unwrap();
    bootstrap.close().await.unwrap();

    let cas_root = dir.path().join("cas");
    let staging_root = dir.path().join("staging");

    let plugin_impl = DiscoveryOnlyPlugin::new("handoff-plugin");
    let server = DevPluginServer::start(dir.path(), plugin_impl).await;
    let mut handoff_config = runtime_config();
    handoff_config.provider_capacity = ProviderCapacity::new(2, 2).unwrap();
    let host_a = Host::with_capacity(handoff_config.provider_capacity);
    let plugin_a = server.register(&host_a, "handoff-plugin").await;
    let host_b = Host::with_capacity(handoff_config.provider_capacity);
    let plugin_b = server.register(&host_b, "handoff-plugin").await;

    let store_a = Arc::new(Store::open_existing(&url).await.unwrap());
    let store_b = Arc::new(Store::open_existing(&url).await.unwrap());
    assert_eq!(
        store_a
            .promote_writer_epoch(Some(1), "host-a")
            .await
            .unwrap(),
        2
    );

    let files_a = Arc::new(ManagedFiles::new(FileStore::open(&cas_root).unwrap()));
    let files_b = Arc::new(ManagedFiles::new(FileStore::open(&cas_root).unwrap()));

    let reader = MockDetachedReader::new();
    reader.hold_on_target("big-file");

    let runtime_a = IngestRuntime::open(
        store_a.clone(),
        files_a.clone(),
        &staging_root,
        handoff_config.clone(),
    )
    .await
    .unwrap();
    runtime_a.set_detached_file_reader(Some(reader.clone()));

    let req = make_request(&node, "handoff-plugin", "big-file", false);
    runtime_a.submit(req.clone()).await.unwrap();
    let non_detached_req = make_request(&node, "handoff-plugin", "other-file", false);
    runtime_a.submit(non_detached_req.clone()).await.unwrap();
    let policy = TargetExclusion {
        identity: |_, _| Ok(None),
        excluded: |_, _, _| Box::pin(async { Ok(None) }),
        reuse: None,
        before_publish: None,
    };
    let prepare: weft_ingest::ContextPreparation =
        Arc::new(|_, _| Box::pin(async { Ok(b"ctx-handoff".to_vec()) }));

    let prep_entered = Arc::new(Notify::new());
    let prep_entered_wait = prep_entered.notified();
    let prep_signal = prep_entered.clone();
    let blocking_prepare: weft_ingest::ContextPreparation = Arc::new(move |_, cancel| {
        let signal = prep_signal.clone();
        Box::pin(async move {
            signal.notify_waiters();
            cancel.cancelled().await;
            Err(weft_core::ConnectError::canceled("handoff cancelled prep"))
        })
    });

    let started_notified = reader.started.notified();
    let run_a = runtime_a
        .start_resumable(&req.key, plugin_a.clone(), prepare.clone(), policy)
        .await
        .unwrap();
    let run_non_detached = runtime_a
        .start_resumable(
            &non_detached_req.key,
            plugin_a.clone(),
            blocking_prepare,
            policy,
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, started_notified).await.unwrap();
    tokio::time::timeout(WAIT, prep_entered_wait).await.unwrap();

    let before_handoff = runtime_a
        .jobs()
        .query(&req.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(before_handoff.state, JobState::Running);
    assert_eq!(before_handoff.attempt, 1);
    let worker_a = before_handoff.worker_id.clone().unwrap();
    let target_key = blake3::hash(b"big-file").to_hex().to_string();
    let stage_name = runtime_a
        .jobs()
        .target(&req.key, &target_key)
        .await
        .unwrap()
        .stage_name
        .unwrap();

    // Handoff deactivation MUST detach the live detached transfer cleanly without
    // cancelling its worker or pausing its PG claim, while pausing the sibling job
    // that has no live detached transfer!
    runtime_a.deactivate_writer_for_handoff().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(WAIT, run_a.wait()).await.unwrap(),
        Err(Error::HandedOff)
    ));
    let non_detached_err = tokio::time::timeout(WAIT, run_non_detached.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        !matches!(non_detached_err, Error::HandedOff),
        "non-detached job must not settle as HandedOff"
    );
    assert_eq!(
        JobStore::new(&store_b)
            .query(&non_detached_req.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused,
        "non-detached job must pause cleanly in PG during handoff"
    );
    assert!(
        !reader.cancel_observed.load(Ordering::SeqCst),
        "handoff_stop must NEVER trigger cancel_stop on detached worker"
    );
    assert!(reader.acked_ids().is_empty());
    assert!(reader.aborted_ids().is_empty());

    // Claim MUST remain Running on attempt 1 in DB!
    let after_handoff = JobStore::new(&store_b)
        .query(&req.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(after_handoff.state, JobState::Running);
    assert_eq!(after_handoff.attempt, 1);

    // Host B promotes 2 -> 3, activates writer preserving the live stage & job, adopts lease.
    assert_eq!(
        store_b
            .promote_writer_epoch(Some(2), "host-b")
            .await
            .unwrap(),
        3
    );
    let runtime_b = IngestRuntime::open_standby(
        store_b.clone(),
        files_b.clone(),
        &staging_root,
        handoff_config,
        None,
        None,
    )
    .await
    .unwrap();
    runtime_b.set_detached_file_reader(Some(reader.clone()));
    let protected: BTreeSet<String> = [stage_name].into_iter().collect();
    let skip_recovery: BTreeSet<JobKey> = [req.key.clone()].into_iter().collect();
    runtime_b
        .activate_writer(&protected, &skip_recovery)
        .await
        .unwrap();

    let adopted = runtime_b
        .jobs()
        .adopt_lease_for_handoff(
            &req.key,
            &HandoffClaimExpectation {
                attempt: 1,
                worker_id: worker_a,
                claim_token: None,
            },
            "host-b-worker",
            30_000,
        )
        .await
        .unwrap();
    let adopted_token = adopted.lease_proof().token.clone();

    // Configure ack_published assertion: DB publication MUST already be committed when ack runs!
    reader.set_ack_store_check(store_b.clone(), req.key.clone(), target_key.clone());
    reader.clear_hold();
    reader.release.notify_waiters();

    let completed = tokio::time::timeout(
        WAIT,
        runtime_b
            .start_adopted_resumable(adopted, plugin_b.clone(), prepare, policy)
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 1);
    assert_eq!(completed.published_files, 1);
    assert_eq!(reader.acked_ids().len(), 1);
    assert!(reader.aborted_ids().is_empty());

    // Confirm adopted read_file call received attempt 1 and Host B's rotated credentials.
    let calls = reader.state.lock().unwrap().read_calls.clone();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1, req.key.request_id().unwrap());
    assert_eq!(calls[1].2, 1);
    assert_eq!(calls[1].3, "host-b-worker");
    assert_eq!(calls[1].4, adopted_token);

    // Confirm CAS holds exact bytes.
    let published = runtime_b
        .jobs()
        .target(&req.key, &target_key)
        .await
        .unwrap()
        .publication
        .unwrap()
        .object
        .file
        .unwrap();
    let mut cas_reader = files_b.open_reader(&published.hash).await.unwrap();
    assert_eq!(
        cas_reader.read_at(0, published.size).unwrap().as_ref(),
        payload_for("big-file").as_slice()
    );

    runtime_a.close().await.unwrap();
    runtime_b.close().await.unwrap();
    drop((runtime_a, runtime_b, plugin_a, plugin_b, reader));
    host_a.close().await.unwrap();
    host_b.close().await.unwrap();
    server.close().await;
    files_a.close().await.unwrap();
    files_b.close().await.unwrap();
    Arc::try_unwrap(store_a)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    Arc::try_unwrap(store_b)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

static PUBLISH_HOOK_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transient_publish_failure_skips_ack_and_retry_publishes_once_then_acks() {
    PUBLISH_HOOK_ATTEMPTS.store(0, Ordering::SeqCst);

    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        dir.path().join("detached-pub-retry.db").display()
    );
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        runtime_config(),
    )
    .await
    .unwrap();

    let plugin_impl = DiscoveryOnlyPlugin::new("pub-retry-plugin");
    let server = DevPluginServer::start(dir.path(), plugin_impl).await;
    let host = Host::with_capacity(runtime_config().provider_capacity);
    let plugin = server.register(&host, "pub-retry-plugin").await;

    let reader = MockDetachedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    let req = make_request(&node, "pub-retry-plugin", "retry-file", false);
    runtime.submit(req.clone()).await.unwrap();
    let target_key = blake3::hash(b"retry-file").to_hex().to_string();
    reader.set_ack_store_check(store.clone(), req.key.clone(), target_key.clone());

    let policy = TargetExclusion {
        identity: |_, source| Ok(Some(source.id.clone())),
        excluded: |_, _, _| Box::pin(async { Ok(None) }),
        reuse: None,
        before_publish: Some(|_, _, _, _| {
            Box::pin(async {
                if PUBLISH_HOOK_ATTEMPTS.fetch_add(1, Ordering::SeqCst) == 0 {
                    // Inject one transient publish transaction failure before commit.
                    return Err(JobError::Conflict);
                }
                Ok(None)
            })
        }),
    };
    let prepare: weft_ingest::ContextPreparation =
        Arc::new(|_, _| Box::pin(async { Ok(Vec::new()) }));

    // Attempt 1: read + seal + prepare succeed, then publish fails transiently.
    let err = tokio::time::timeout(
        WAIT,
        runtime
            .start_resumable(&req.key, plugin.clone(), prepare.clone(), policy)
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, Error::Job(JobError::Conflict)));
    assert_eq!(
        reader.acked_ids().len(),
        0,
        "ack_published must NOT be called when publish fails"
    );
    assert_eq!(
        reader.aborted_ids().len(),
        0,
        "abort_transfer must NOT be called on retryable publish failure"
    );
    let target_after_fail = runtime.jobs().target(&req.key, &target_key).await.unwrap();
    assert!(target_after_fail.intent.is_some());
    assert!(target_after_fail.sealed);
    assert!(target_after_fail.publication.is_none());
    let stage_name = target_after_fail.stage_name.clone().unwrap();
    assert!(
        dir.path().join("staging").join(&stage_name).exists(),
        "stage file must remain preserved after transient publish failure"
    );

    // Attempt 2: retry reuses sealed CAS, publishes ONCE, calls ack_published ONCE, cleans stage!
    let completed = tokio::time::timeout(
        WAIT,
        runtime
            .start_resumable(&req.key, plugin.clone(), prepare, policy)
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.published_files, 1);
    assert_eq!(
        reader.read_target_ids().len(),
        1,
        "retry after seal must reuse CAS without re-reading"
    );
    assert_eq!(reader.acked_ids().len(), 1);
    assert_eq!(reader.aborted_ids().len(), 0);
    assert!(!dir.path().join("staging").join(&stage_name).exists());

    // Expected shutdown sees the earlier transient JobError::Conflict from attempt 1.
    let _ = runtime.close().await;
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}
