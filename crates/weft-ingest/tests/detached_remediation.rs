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
use weft_core::{
    files::{CHUNK_SIZE, FileStore},
    managed_files::ManagedFiles,
};
use weft_ingest::{
    Config, ContextPreparation, DetachedFileReader, DetachedProgressSink, DetachedReadRequest,
    DetachedReadResult, DetachedStageWriter, Error, HandoffClaimExpectation, IncrementalDiscovery,
    IngestRuntime, JobKey, JobState, JobStore, ProviderCapacity, SubmitJob,
    jobs::{JobError, TargetExclusion},
};
use weft_plugin_host::{Endpoint, Host, PluginHandle, Registration};
use weft_plugin_sdk::{
    Call, CancellationToken, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream,
    Manifest, PROTOCOL_VERSION, Plugin, PluginStream, ReadRequest, ReleaseRequest, Server,
    SkipReason, Target,
};
use weft_storage::{Store, WriterFence, items::ItemSpaceKey};

const WAIT: Duration = Duration::from_secs(15);

fn payload_with_len(id: &str, len: usize) -> Vec<u8> {
    let seed = id
        .bytes()
        .fold(17u8, |acc, b| acc.wrapping_mul(31).wrapping_add(b));
    (0..len)
        .map(|i| seed.wrapping_add((i % 251) as u8))
        .collect()
}

fn target_file_spec(id: &str, size: Option<u64>) -> Target {
    Target {
        id: id.into(),
        display_name: format!("{id}.bin"),
        version: "v1".into(),
        directory: false,
        size,
        ..Default::default()
    }
}

#[derive(Clone)]
struct RemediationPlugin {
    plugin_id: String,
    targets: Arc<Mutex<BTreeMap<String, Target>>>,
    dir_entries: Arc<Mutex<BTreeMap<String, Vec<Target>>>>,
    release_on_describe: Arc<AtomicBool>,
    released_leases: Arc<Mutex<Vec<u64>>>,
}

impl RemediationPlugin {
    fn new(plugin_id: &str) -> Self {
        Self {
            plugin_id: plugin_id.into(),
            targets: Arc::new(Mutex::new(BTreeMap::new())),
            dir_entries: Arc::new(Mutex::new(BTreeMap::new())),
            release_on_describe: Arc::new(AtomicBool::new(false)),
            released_leases: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn set_target(&self, target: Target) {
        self.targets
            .lock()
            .unwrap()
            .insert(target.id.clone(), target);
    }

    fn set_dir(&self, dir_id: &str, children: Vec<Target>) {
        self.dir_entries
            .lock()
            .unwrap()
            .insert(dir_id.into(), children);
    }
}

impl Plugin for RemediationPlugin {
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
        if request.describe_only {
            let mut entry = if self
                .dir_entries
                .lock()
                .unwrap()
                .contains_key(&request.target)
            {
                Target {
                    id: request.target.clone(),
                    display_name: request.target.clone(),
                    version: "v1".into(),
                    directory: true,
                    size: None,
                    ..Default::default()
                }
            } else {
                self.targets
                    .lock()
                    .unwrap()
                    .get(&request.target)
                    .cloned()
                    .unwrap_or_else(|| target_file_spec(&request.target, Some(4096)))
            };
            if !entry.directory && self.release_on_describe.load(Ordering::SeqCst) {
                entry.release_lease_id = call.invocation.lease_id;
            }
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
        let children = self
            .dir_entries
            .lock()
            .unwrap()
            .get(&request.target)
            .cloned()
            .ok_or_else(|| ConnectError::not_found("unknown dir"))?;
        let entry = Target {
            id: request.target.clone(),
            display_name: request.target.clone(),
            version: "v1".into(),
            directory: true,
            size: None,
            ..Default::default()
        };
        Ok(Box::pin(async_stream::try_stream! {
            yield DiscoveryFrame {
                invocation: Some(call.invocation.clone()).into(),
                entry: Some(entry).into(),
                targets: children,
                r#final: true,
                sequence: 1,
                ..Default::default()
            };
        }))
    }

    async fn read(&self, _: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        Err(ConnectError::internal(
            "direct read must not run with DetachedFileReader",
        ))
    }

    async fn release(&self, _: Call, request: ReleaseRequest) -> Result<(), ConnectError> {
        if let Some(target) = request.target.as_option() {
            self.released_leases
                .lock()
                .unwrap()
                .push(target.release_lease_id);
        }
        Ok(())
    }
}

struct DevPluginServer {
    _sock_dir: tempfile::TempDir,
    socket: PathBuf,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl DevPluginServer {
    async fn start(plugin: RemediationPlugin) -> Self {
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

fn make_request(node: &str, plugin_id: &str, source: &str, incremental: bool) -> SubmitJob {
    let id = uuid::Uuid::now_v7().to_string();
    SubmitJob {
        key: JobKey {
            namespace: "remediation".into(),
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
        source: source.into(),
        incremental: incremental.then_some(IncrementalDiscovery::Initial),
        expected_root: None,
        name: source.into(),
        max_file_bytes: 16 * 1024 * 1024,
    }
}

fn empty_policy() -> TargetExclusion {
    TargetExclusion {
        identity: |_, _| Ok(None),
        excluded: |_, _, _| Box::pin(async { Ok(None) }),
        reuse: None,
        before_publish: None,
    }
}

fn ok_prepare() -> ContextPreparation {
    Arc::new(|_, _| Box::pin(async { Ok(Vec::new()) }))
}

#[derive(Clone)]
struct LiveEntry {
    transfer_id: String,
}

#[derive(Clone)]
enum ReadPlan {
    Normal {
        data: Vec<u8>,
        report_final_on_bytes: bool,
        report_prefix_only: Option<usize>,
    },
    Hold {
        data: Vec<u8>,
        started: Arc<Notify>,
        release: Arc<Notify>,
        cancel_observed: Arc<AtomicBool>,
    },
    /// Stream chunks incrementally, checking `cancel_stop` after each `on_bytes` call.
    StreamChunks {
        chunks: Vec<Vec<u8>>,
        chunks_written: Arc<AtomicUsize>,
        cancel_observed: Arc<AtomicBool>,
    },
    /// Complete without calling `on_bytes`, returning `size` directly.
    SilentComplete { data: Vec<u8> },
    /// Return `Err(Error::HandedOff)` WITHOUT recording any live transfer.
    BogusHandedOff,
    /// Write `prefix_len` bytes, call `on_bytes(prefix_len)`, then return error.
    PartialThenFail {
        data: Vec<u8>,
        prefix_len: usize,
        mark_live: bool,
        retryable: bool,
    },
    /// Write `data[read_start..]` with `corrupt_byte` flipped and return mismatched SHA-256.
    CorruptTailShaMismatch {
        data: Vec<u8>,
        expected_read_start: u64,
    },
}

struct ScriptedReader {
    plans: Mutex<BTreeMap<String, Vec<ReadPlan>>>,
    live: Mutex<BTreeMap<(JobKey, String), LiveEntry>>,
    read_calls: Mutex<Vec<(String, u64)>>,
    acked: Mutex<Vec<String>>,
    aborted: Mutex<Vec<String>>,
    fail_ack_count: AtomicUsize,
    fail_abort_count: AtomicUsize,
    non_detachable_jobs: Mutex<BTreeSet<JobKey>>,
}

impl ScriptedReader {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            plans: Mutex::new(BTreeMap::new()),
            live: Mutex::new(BTreeMap::new()),
            read_calls: Mutex::new(Vec::new()),
            acked: Mutex::new(Vec::new()),
            aborted: Mutex::new(Vec::new()),
            fail_ack_count: AtomicUsize::new(0),
            fail_abort_count: AtomicUsize::new(0),
            non_detachable_jobs: Mutex::new(BTreeSet::new()),
        })
    }

    fn push_plan(&self, target_id: &str, plan: ReadPlan) {
        self.plans
            .lock()
            .unwrap()
            .entry(target_id.into())
            .or_default()
            .push(plan);
    }

    fn insert_live(&self, job_key: JobKey, target_key: String, transfer_id: String) {
        self.live
            .lock()
            .unwrap()
            .insert((job_key, target_key), LiveEntry { transfer_id });
    }

    fn mark_non_detachable(&self, key: JobKey) {
        self.non_detachable_jobs.lock().unwrap().insert(key);
    }
}

impl DetachedFileReader for ScriptedReader {
    fn read_file(
        &self,
        req: DetachedReadRequest,
        on_bytes: DetachedProgressSink,
        handoff_stop: CancellationToken,
        cancel_stop: CancellationToken,
    ) -> BoxFuture<'_, weft_ingest::Result<DetachedReadResult>> {
        Box::pin(async move {
            self.read_calls
                .lock()
                .unwrap()
                .push((req.target.id.clone(), req.read_start));
            let plan = {
                let mut plans = self.plans.lock().unwrap();
                let queue = plans.entry(req.target.id.clone()).or_default();
                if queue.is_empty() {
                    ReadPlan::Normal {
                        data: payload_with_len(&req.target.id, 4096),
                        report_final_on_bytes: true,
                        report_prefix_only: None,
                    }
                } else {
                    queue.remove(0)
                }
            };
            let live_key = (req.job_key.clone(), req.target_key.clone());
            let tid = format!("tx-{}-{}", req.target.id, uuid::Uuid::now_v7());
            match plan {
                ReadPlan::Normal {
                    data,
                    report_final_on_bytes,
                    report_prefix_only,
                } => {
                    let mut w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    let start = req.read_start as usize;
                    if start < data.len() {
                        w.write_chunk(&data[start..])?;
                    }
                    let staged = w.finish()?;
                    if let Some(prefix) = report_prefix_only {
                        on_bytes(prefix as u64);
                    } else if report_final_on_bytes {
                        on_bytes(staged.size);
                    }
                    self.live.lock().unwrap().insert(
                        live_key,
                        LiveEntry {
                            transfer_id: tid.clone(),
                        },
                    );
                    Ok(DetachedReadResult {
                        transfer_id: tid,
                        stage_path: staged.path,
                        size: staged.size,
                        sha256: staged.sha256,
                    })
                }
                ReadPlan::Hold {
                    data,
                    started,
                    release,
                    cancel_observed,
                } => {
                    let mut w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    let half = data.len() / 2;
                    let start = req.read_start as usize;
                    if start < half {
                        w.write_chunk(&data[start..half])?;
                        on_bytes(half as u64);
                    }
                    self.live.lock().unwrap().insert(
                        live_key.clone(),
                        LiveEntry {
                            transfer_id: tid.clone(),
                        },
                    );
                    started.notify_waiters();
                    tokio::select! {
                        biased;
                        _ = cancel_stop.cancelled() => {
                            cancel_observed.store(true, Ordering::SeqCst);
                            self.live.lock().unwrap().remove(&live_key);
                            return Err(Error::Cancelled);
                        }
                        _ = handoff_stop.cancelled() => {
                            return Err(Error::HandedOff);
                        }
                        _ = release.notified() => {}
                    }
                    let write_from = w.written() as usize;
                    if write_from < data.len() {
                        w.write_chunk(&data[write_from..])?;
                    }
                    let staged = w.finish()?;
                    on_bytes(staged.size);
                    Ok(DetachedReadResult {
                        transfer_id: tid,
                        stage_path: staged.path,
                        size: staged.size,
                        sha256: staged.sha256,
                    })
                }
                ReadPlan::StreamChunks {
                    chunks,
                    chunks_written,
                    cancel_observed,
                } => {
                    let mut w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    self.live.lock().unwrap().insert(
                        live_key.clone(),
                        LiveEntry {
                            transfer_id: tid.clone(),
                        },
                    );
                    for chunk in chunks {
                        if cancel_stop.is_cancelled() {
                            cancel_observed.store(true, Ordering::SeqCst);
                            self.live.lock().unwrap().remove(&live_key);
                            return Err(Error::Cancelled);
                        }
                        w.write_chunk(&chunk)?;
                        chunks_written.fetch_add(1, Ordering::SeqCst);
                        on_bytes(w.written());
                        if cancel_stop.is_cancelled() {
                            cancel_observed.store(true, Ordering::SeqCst);
                            self.live.lock().unwrap().remove(&live_key);
                            return Err(Error::Cancelled);
                        }
                    }
                    let staged = w.finish()?;
                    Ok(DetachedReadResult {
                        transfer_id: tid,
                        stage_path: staged.path,
                        size: staged.size,
                        sha256: staged.sha256,
                    })
                }
                ReadPlan::SilentComplete { data } => {
                    let mut w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    w.write_chunk(&data)?;
                    let staged = w.finish()?;
                    self.live.lock().unwrap().insert(
                        live_key,
                        LiveEntry {
                            transfer_id: tid.clone(),
                        },
                    );
                    Ok(DetachedReadResult {
                        transfer_id: tid,
                        stage_path: staged.path,
                        size: staged.size,
                        sha256: staged.sha256,
                    })
                }
                ReadPlan::BogusHandedOff => {
                    // Deliberately do NOT insert into `live`.
                    Err(Error::HandedOff)
                }
                ReadPlan::PartialThenFail {
                    data,
                    prefix_len,
                    mark_live,
                    retryable,
                } => {
                    let mut w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    let start = req.read_start as usize;
                    w.write_chunk(&data[start..prefix_len])?;
                    on_bytes(prefix_len as u64);
                    if mark_live {
                        self.live
                            .lock()
                            .unwrap()
                            .insert(live_key, LiveEntry { transfer_id: tid });
                    }
                    let err = if retryable {
                        ConnectError::unavailable("transient mid-file disconnect")
                    } else {
                        ConnectError::not_found("non-retryable mid-file failure")
                    };
                    Err(Error::Provider(weft_plugin_host::Error::from(err)))
                }
                ReadPlan::CorruptTailShaMismatch {
                    mut data,
                    expected_read_start,
                } => {
                    assert_eq!(req.read_start, expected_read_start);
                    let mut w = DetachedStageWriter::open(
                        &req.stage_dir,
                        &req.stage_name,
                        &req.target_key,
                        &req.target.version,
                        req.expected_size,
                        req.read_start,
                    )?;
                    let start = req.read_start as usize;
                    // Corrupt a byte in the resumed block so `.chunks` records the corrupt block hash.
                    data[start] ^= 0xff;
                    w.write_chunk(&data[start..])?;
                    let staged = w.finish()?;
                    on_bytes(staged.size);
                    self.live.lock().unwrap().insert(
                        live_key,
                        LiveEntry {
                            transfer_id: tid.clone(),
                        },
                    );
                    // Return wrong SHA-256 (matching uncorrupted bytes) to force seal mismatch!
                    Ok(DetachedReadResult {
                        transfer_id: tid,
                        stage_path: staged.path,
                        size: staged.size,
                        sha256: "0".repeat(64),
                    })
                }
            }
        })
    }

    fn ack_published(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let tid = transfer_id.to_owned();
        Box::pin(async move {
            let remaining = self.fail_ack_count.load(Ordering::SeqCst);
            if remaining > 0
                && self
                    .fail_ack_count
                    .compare_exchange(remaining, remaining - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                return Err(Error::Provider(weft_plugin_host::Error::from(
                    ConnectError::unavailable("injected ack_published failure"),
                )));
            }
            self.acked.lock().unwrap().push(tid.clone());
            self.live
                .lock()
                .unwrap()
                .retain(|_, entry| entry.transfer_id != tid);
            Ok(())
        })
    }

    fn abort_transfer(&self, transfer_id: &str) -> BoxFuture<'_, weft_ingest::Result<()>> {
        let tid = transfer_id.to_owned();
        Box::pin(async move {
            let remaining = self.fail_abort_count.load(Ordering::SeqCst);
            if remaining > 0
                && self
                    .fail_abort_count
                    .compare_exchange(remaining, remaining - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                return Err(Error::Io(Arc::new(std::io::Error::other(
                    "injected abort_transfer failure",
                ))));
            }
            self.aborted.lock().unwrap().push(tid.clone());
            self.live
                .lock()
                .unwrap()
                .retain(|_, entry| entry.transfer_id != tid);
            Ok(())
        })
    }

    fn has_live_transfer(&self, job_key: &JobKey) -> BoxFuture<'_, bool> {
        let key = job_key.clone();
        Box::pin(async move { self.live.lock().unwrap().keys().any(|(k, _)| k == &key) })
    }

    fn active_transfer_id(
        &self,
        job_key: &JobKey,
        target_key: &str,
    ) -> BoxFuture<'_, Option<String>> {
        let lookup = (job_key.clone(), target_key.to_owned());
        Box::pin(async move {
            self.live
                .lock()
                .unwrap()
                .get(&lookup)
                .map(|entry| entry.transfer_id.clone())
        })
    }

    fn can_detach_for_handoff(&self, job_key: &JobKey) -> BoxFuture<'_, bool> {
        let key = job_key.clone();
        Box::pin(async move { !self.non_detachable_jobs.lock().unwrap().contains(&key) })
    }
}

/// P1 #5: Cancel `prepare_stop` ONLY while context preparation is in-flight,
/// preserving already-acquired route leases on handoff.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handoff_cancels_prepare_stop_only_while_context_preparation_is_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-5.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(2, 2).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-5-plugin");
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-5-plugin").await;

    let reader = ScriptedReader::new();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let cancel_observed = Arc::new(AtomicBool::new(false));
    reader.push_plan(
        "file-ready",
        ReadPlan::Hold {
            data: payload_with_len("file-ready", 4096),
            started: started.clone(),
            release: release.clone(),
            cancel_observed: cancel_observed.clone(),
        },
    );
    runtime.set_detached_file_reader(Some(reader.clone()));

    let req_ready = make_request(&node, "p1-5-plugin", "file-ready", false);
    let req_stuck = make_request(&node, "p1-5-plugin", "file-stuck", false);
    runtime.submit(req_ready.clone()).await.unwrap();
    runtime.submit(req_stuck.clone()).await.unwrap();

    let ready_token: Arc<Mutex<Option<CancellationToken>>> = Arc::new(Mutex::new(None));
    let ready_token_capture = ready_token.clone();
    let ready_prepare: ContextPreparation = Arc::new(move |_, cancel| {
        *ready_token_capture.lock().unwrap() = Some(cancel);
        Box::pin(async { Ok(b"ready-ctx".to_vec()) })
    });

    let stuck_entered = Arc::new(Notify::new());
    let stuck_entered_sig = stuck_entered.clone();
    let stuck_token: Arc<Mutex<Option<CancellationToken>>> = Arc::new(Mutex::new(None));
    let stuck_token_capture = stuck_token.clone();
    let stuck_prepare: ContextPreparation = Arc::new(move |_, cancel| {
        *stuck_token_capture.lock().unwrap() = Some(cancel.clone());
        let sig = stuck_entered_sig.clone();
        Box::pin(async move {
            sig.notify_waiters();
            cancel.cancelled().await;
            Err(weft_core::ConnectError::canceled("handoff cancelled prep"))
        })
    });

    let started_wait = started.notified();
    let stuck_wait = stuck_entered.notified();
    let run_ready = runtime
        .start_resumable(
            &req_ready.key,
            plugin.clone(),
            ready_prepare,
            empty_policy(),
        )
        .await
        .unwrap();
    let run_stuck = runtime
        .start_resumable(
            &req_stuck.key,
            plugin.clone(),
            stuck_prepare,
            empty_policy(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, started_wait).await.unwrap();
    tokio::time::timeout(WAIT, stuck_wait).await.unwrap();

    runtime.deactivate_writer_for_handoff().await.unwrap();

    assert!(matches!(
        tokio::time::timeout(WAIT, run_ready.wait()).await.unwrap(),
        Err(Error::HandedOff)
    ));
    assert!(!cancel_observed.load(Ordering::SeqCst));
    assert!(
        !ready_token.lock().unwrap().as_ref().unwrap().is_cancelled(),
        "completed ContextPreparation token (route lease) must NOT be cancelled on handoff"
    );

    let stuck_err = tokio::time::timeout(WAIT, run_stuck.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(!matches!(stuck_err, Error::HandedOff));
    assert!(
        stuck_token.lock().unwrap().as_ref().unwrap().is_cancelled(),
        "in-flight ContextPreparation token MUST be cancelled on handoff"
    );
    assert_eq!(
        JobStore::new(&store)
            .query(&req_ready.key)
            .await
            .unwrap()
            .state(),
        JobState::Running
    );
    assert_eq!(
        JobStore::new(&store)
            .query(&req_stuck.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused
    );

    runtime.close().await.unwrap();
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #6 & P1 #7: `start_adopted_resumable` rebinds/verifies lease proof against the
/// fenced store before preparation; adopted claims renew leases while waiting for
/// queue permits; every non-handoff queue exit persists pause settlement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopted_resumable_rebinds_proof_renews_in_queue_and_persists_pause_on_queue_exit() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-6-7.db").display());
    let bootstrap = fixture_store::open(&url).await.unwrap();
    let node = bootstrap.identity().await.unwrap();
    bootstrap.close().await.unwrap();

    let store = Arc::new(Store::open_existing(&url).await.unwrap());
    let store_fenced = Arc::new(Store::open_existing(&url).await.unwrap());
    assert_eq!(
        store
            .promote_writer_epoch(Some(1), "host-active")
            .await
            .unwrap(),
        2
    );
    store_fenced.set_writer_fence(WriterFence::ReadOnly);

    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 900,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-6-7-plugin");
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-6-7-plugin").await;

    let reader = ScriptedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    // --- Part A (P1 #7): Stale/paused/fenced proof rejected BEFORE ContextPreparation ---
    let req_stale = make_request(&node, "p1-6-7-plugin", "stale-file", false);
    runtime.submit(req_stale.clone()).await.unwrap();
    let stale_claim = runtime
        .jobs()
        .claim(&req_stale.key, &node, "old-worker", 30_000)
        .await
        .unwrap();
    // Pause by user so stale_claim is no longer valid in DB.
    runtime.jobs().pause_by_user(&req_stale.key).await.unwrap();

    let prep_calls = Arc::new(AtomicUsize::new(0));
    let prep_calls_count = prep_calls.clone();
    let counting_prepare: ContextPreparation = Arc::new(move |_, _| {
        prep_calls_count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Vec::new()) })
    });
    let err = runtime
        .start_adopted_resumable(
            stale_claim.clone(),
            plugin.clone(),
            counting_prepare.clone(),
            empty_policy(),
        )
        .await
        .err()
        .expect("paused/stale claim must be rejected before preparation");
    assert!(matches!(err, Error::Job(JobError::LeaseLost)));
    assert_eq!(prep_calls.load(Ordering::SeqCst), 0);

    // Fenced store rejects start_adopted_resumable before preparation.
    let req_fenced = make_request(&node, "p1-6-7-plugin", "fenced-file", false);
    runtime.submit(req_fenced.clone()).await.unwrap();
    let live_claim_for_fence = runtime
        .jobs()
        .claim(&req_fenced.key, &node, "w-live", 30_000)
        .await
        .unwrap();
    // Supersede epoch on a second store handle so `store` becomes fenced.
    let store_next = Store::open_existing(&url).await.unwrap();
    assert_eq!(
        store_next
            .promote_writer_epoch(Some(2), "host-next")
            .await
            .unwrap(),
        3
    );
    let err = runtime
        .start_adopted_resumable(
            live_claim_for_fence.clone(),
            plugin.clone(),
            counting_prepare.clone(),
            empty_policy(),
        )
        .await
        .err()
        .expect("fenced store must fail closed in start_adopted_resumable");
    assert!(matches!(err, Error::Fenced));
    assert_eq!(prep_calls.load(Ordering::SeqCst), 0);
    // Re-promote `store` 3 -> 4 and pause `req_fenced` to keep test clean.
    assert_eq!(
        store
            .promote_writer_epoch(Some(3), "host-active")
            .await
            .unwrap(),
        4
    );
    runtime.jobs().pause(&live_claim_for_fence).await.unwrap();
    store_next.close().await.unwrap();

    // --- Part B (P1 #6): Adopted claim renews heartbeat during queue wait (> lease_ms) ---
    let hold_started = Arc::new(Notify::new());
    let hold_release = Arc::new(Notify::new());
    reader.push_plan(
        "blocker",
        ReadPlan::Hold {
            data: payload_with_len("blocker", 4096),
            started: hold_started.clone(),
            release: hold_release.clone(),
            cancel_observed: Arc::new(AtomicBool::new(false)),
        },
    );
    let req_blocker = make_request(&node, "p1-6-7-plugin", "blocker", false);
    runtime.submit(req_blocker.clone()).await.unwrap();
    let blocker_wait = hold_started.notified();
    let run_blocker = runtime
        .start_resumable(
            &req_blocker.key,
            plugin.clone(),
            ok_prepare(),
            empty_policy(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, blocker_wait).await.unwrap();

    // Adopt a 2nd running job while the single slot is occupied by `blocker`.
    let req_queued = make_request(&node, "p1-6-7-plugin", "queued-adopted", false);
    runtime.submit(req_queued.clone()).await.unwrap();
    let initial_q = runtime
        .jobs()
        .claim(&req_queued.key, &node, "host-a", config.lease_ms)
        .await
        .unwrap();
    let adopted_q = runtime
        .jobs()
        .adopt_lease_for_handoff(
            &req_queued.key,
            &HandoffClaimExpectation {
                attempt: 1,
                worker_id: "host-a".into(),
                claim_token: Some(initial_q.lease_proof().token.clone()),
            },
            "host-b",
            u64::from(config.lease_ms),
        )
        .await
        .unwrap();
    let run_queued = runtime
        .start_adopted_resumable(adopted_q, plugin.clone(), ok_prepare(), empty_policy())
        .await
        .unwrap();

    // Wait longer than the full 900 ms lease while `req_queued` sits in the queue!
    tokio::time::sleep(Duration::from_millis(1300)).await;
    // Release blocker: `req_queued` must still hold its live attempt-1 lease and complete!
    hold_release.notify_waiters();
    assert_eq!(
        tokio::time::timeout(WAIT, run_blocker.wait())
            .await
            .unwrap()
            .unwrap()
            .state,
        JobState::Completed
    );
    let queued_done = tokio::time::timeout(WAIT, run_queued.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queued_done.state, JobState::Completed);
    assert_eq!(queued_done.attempt, 1);

    // --- Part C (P1 #6): Non-handoff queue exits (pause_and_wait & close) persist Paused ---
    let hold2_started = Arc::new(Notify::new());
    let hold2_release = Arc::new(Notify::new());
    reader.push_plan(
        "blocker-2",
        ReadPlan::Hold {
            data: payload_with_len("blocker-2", 4096),
            started: hold2_started.clone(),
            release: hold2_release.clone(),
            cancel_observed: Arc::new(AtomicBool::new(false)),
        },
    );
    let req_blocker2 = make_request(&node, "p1-6-7-plugin", "blocker-2", false);
    runtime.submit(req_blocker2.clone()).await.unwrap();
    let blocker2_wait = hold2_started.notified();
    let _run_blocker2 = runtime
        .start_resumable(
            &req_blocker2.key,
            plugin.clone(),
            ok_prepare(),
            empty_policy(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, blocker2_wait).await.unwrap();

    // Adopted job 3: `pause_and_wait()` during queue wait must persist `Paused`.
    let req_q_pause = make_request(&node, "p1-6-7-plugin", "queued-pause", false);
    runtime.submit(req_q_pause.clone()).await.unwrap();
    let claim_p = runtime
        .jobs()
        .claim(&req_q_pause.key, &node, "w-p", 30_000)
        .await
        .unwrap();
    let run_q_pause = runtime
        .start_adopted_resumable(claim_p, plugin.clone(), ok_prepare(), empty_policy())
        .await
        .unwrap();
    let _ = tokio::time::timeout(WAIT, run_q_pause.pause_and_wait())
        .await
        .unwrap();
    assert_eq!(
        runtime
            .jobs()
            .query(&req_q_pause.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused,
        "pause_and_wait on queued adopted claim MUST persist Paused in DB"
    );

    // Adopted job 4: runtime shutdown (`close`) during queue wait must persist `Paused`.
    let req_q_close = make_request(&node, "p1-6-7-plugin", "queued-close", false);
    runtime.submit(req_q_close.clone()).await.unwrap();
    let claim_c = runtime
        .jobs()
        .claim(&req_q_close.key, &node, "w-c", 30_000)
        .await
        .unwrap();
    let _run_q_close = runtime
        .start_adopted_resumable(claim_c, plugin.clone(), ok_prepare(), empty_policy())
        .await
        .unwrap();

    runtime.close().await.unwrap();
    assert_eq!(
        JobStore::new(&store)
            .query(&req_q_close.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused,
        "shutdown on queued adopted claim MUST persist Paused in DB"
    );

    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store_fenced)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #9 & P1 #10: Lost `ack_published` reconciled on retry and before compaction
/// (never calling `abort_transfer` on published targets); confirmed `abort_transfer`
/// required before scratch deletion on exclusion/withdrawal; `can_detach_for_handoff == false`
/// pauses cleanly instead of handing off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_ack_reconciled_abort_settlement_gated_and_non_detachable_pauses() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-9-10.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(2, 2).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-9-10-plugin");
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-9-10-plugin").await;

    let reader = ScriptedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    // --- Part A (P1 #9): Lost `ack_published` reconciled on retry ---
    reader.fail_ack_count.store(1, Ordering::SeqCst);
    let req_ack = make_request(&node, "p1-9-10-plugin", "lost-ack-file", false);
    runtime.submit(req_ack.clone()).await.unwrap();
    let err = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_ack.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(err.is_provider_failure());
    let target_key = blake3::hash(b"lost-ack-file").to_hex().to_string();
    let target_after_fail = runtime
        .jobs()
        .target(&req_ack.key, &target_key)
        .await
        .unwrap();
    assert!(
        target_after_fail.item_id.is_some(),
        "DB publication must already be durable when ack_published fails"
    );
    let stage_name = target_after_fail.stage_name.clone().unwrap();
    let stage_path = dir.path().join("staging").join(&stage_name);
    assert!(
        stage_path.exists(),
        "stage file must NOT be removed while ack_published failed"
    );
    assert!(reader.acked.lock().unwrap().is_empty());
    assert!(reader.aborted.lock().unwrap().is_empty());

    // Retry reconciles the lost ack via `published_files`, NEVER calls `abort_transfer`,
    // deletes residual stage file, and completes the job!
    let completed = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_ack.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(reader.acked.lock().unwrap().len(), 1);
    assert!(reader.aborted.lock().unwrap().is_empty());
    assert!(!stage_path.exists());

    // --- Part B (P1 #9): Compaction reconciles unacked published transfer with ack_published ---
    std::fs::write(&stage_path, b"residual").unwrap();
    reader.insert_live(
        req_ack.key.clone(),
        target_key.clone(),
        "tx-compact-ack".into(),
    );
    // Inject ack failure: compaction must fail closed, keep stage file, and never abort.
    reader.fail_ack_count.store(1, Ordering::SeqCst);
    assert!(runtime.compact_completed(&req_ack.key).await.is_err());
    assert!(stage_path.exists());
    assert!(reader.aborted.lock().unwrap().is_empty());

    // Retry compaction: ack_published succeeds (NOT abort_transfer), stage removed, compacted!
    let receipt = runtime.compact_completed(&req_ack.key).await.unwrap();
    assert_eq!(receipt.key, req_ack.key);
    assert!(!stage_path.exists());
    assert!(
        reader
            .acked
            .lock()
            .unwrap()
            .contains(&"tx-compact-ack".into())
    );
    assert!(reader.aborted.lock().unwrap().is_empty());

    // --- Part C (P1 #10): Confirmed `abort_transfer` required before scratch deletion ---
    let req_withdraw = make_request(&node, "p1-9-10-plugin", "withdraw-file", false);
    runtime.submit(req_withdraw.clone()).await.unwrap();
    reader.push_plan(
        "withdraw-file",
        ReadPlan::PartialThenFail {
            data: payload_with_len("withdraw-file", 4096),
            prefix_len: 2048,
            mark_live: true,
            retryable: false,
        },
    );
    let _ = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_withdraw.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    let w_key = blake3::hash(b"withdraw-file").to_hex().to_string();
    let w_stage = runtime
        .jobs()
        .target(&req_withdraw.key, &w_key)
        .await
        .unwrap()
        .stage_name
        .unwrap();
    let w_path = dir.path().join("staging").join(&w_stage);
    assert!(w_path.exists());

    // Inject abort_transfer failure: withdrawal MUST fail and preserve stage file until settled!
    reader.fail_abort_count.store(1, Ordering::SeqCst);
    assert!(runtime.cancel_and_wait(&req_withdraw.key).await.is_err());
    assert!(
        w_path.exists(),
        "stage file must NOT be deleted when abort_transfer fails"
    );

    // Clear failure and retry withdrawal: abort succeeds, THEN stage file is deleted!
    // Note: cancel_and_wait preserves the prior attempt's non-interrupted provider failure
    // while still completing durable cancellation and scratch cleanup.
    let _ = runtime.cancel_and_wait(&req_withdraw.key).await;
    assert_eq!(
        runtime
            .jobs()
            .query(&req_withdraw.key)
            .await
            .unwrap()
            .state(),
        JobState::Cancelled
    );
    assert!(!w_path.exists());
    assert_eq!(reader.aborted.lock().unwrap().len(), 1);

    // --- Part D (P1 #10): `can_detach_for_handoff == false` pauses instead of handing off ---
    let req_nodetach = make_request(&node, "p1-9-10-plugin", "nodetach-file", false);
    runtime.submit(req_nodetach.clone()).await.unwrap();
    reader.mark_non_detachable(req_nodetach.key.clone());
    let nd_started = Arc::new(Notify::new());
    let nd_release = Arc::new(Notify::new());
    let nd_cancel_observed = Arc::new(AtomicBool::new(false));
    reader.push_plan(
        "nodetach-file",
        ReadPlan::Hold {
            data: payload_with_len("nodetach-file", 4096),
            started: nd_started.clone(),
            release: nd_release,
            cancel_observed: nd_cancel_observed.clone(),
        },
    );
    let nd_wait = nd_started.notified();
    let run_nd = runtime
        .start_resumable(
            &req_nodetach.key,
            plugin.clone(),
            ok_prepare(),
            empty_policy(),
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, nd_wait).await.unwrap();

    runtime.deactivate_writer_for_handoff().await.unwrap();
    let nd_err = tokio::time::timeout(WAIT, run_nd.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        !matches!(nd_err, Error::HandedOff),
        "non-detachable job must NOT settle as HandedOff"
    );
    assert!(
        nd_cancel_observed.load(Ordering::SeqCst),
        "non-detachable job must receive cancel_stop during handoff deactivation"
    );
    assert_eq!(
        JobStore::new(&store)
            .query(&req_nodetach.key)
            .await
            .unwrap()
            .state(),
        JobState::Paused
    );

    let _ = runtime.close().await;
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #11: Enforce `max_staging_bytes` incrementally for unknown-length detached reads
/// (both mid-stream via `on_bytes` and on final size reconciliation).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_length_detached_read_enforces_max_staging_bytes_incrementally() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-11.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 6 * 1024, // 6 KiB staging budget
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-11-plugin");
    plugin_impl.set_target(target_file_spec("unknown-stream", None));
    plugin_impl.set_target(target_file_spec("unknown-silent", None));
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-11-plugin").await;

    let reader = ScriptedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    // Case 1: Streaming unknown-length file hits 8 KiB > 6 KiB on chunk 2 and cancels BEFORE chunk 3!
    let chunks_written = Arc::new(AtomicUsize::new(0));
    let cancel_observed = Arc::new(AtomicBool::new(false));
    reader.push_plan(
        "unknown-stream",
        ReadPlan::StreamChunks {
            chunks: vec![vec![1u8; 4096], vec![2u8; 4096], vec![3u8; 4096]],
            chunks_written: chunks_written.clone(),
            cancel_observed: cancel_observed.clone(),
        },
    );
    let req1 = make_request(&node, "p1-11-plugin", "unknown-stream", false);
    runtime.submit(req1.clone()).await.unwrap();
    let err1 = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req1.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(err1, Error::Capacity),
        "expected Error::Capacity, got {err1:?}"
    );
    assert!(
        cancel_observed.load(Ordering::SeqCst),
        "exceeding incremental staging budget must cancel detached read"
    );
    assert_eq!(
        chunks_written.load(Ordering::SeqCst),
        2,
        "third chunk must never be written after budget overflow on chunk 2"
    );
    // Withdraw req1 so its staging scratch is reclaimed and budget is freed for Case 2.
    let _ = runtime.cancel_and_wait(&req1.key).await;
    assert_eq!(
        runtime.jobs().query(&req1.key).await.unwrap().state(),
        JobState::Cancelled
    );
    assert_eq!(runtime.reserved_staging_bytes(), 0);

    // Case 2: Silent completion (no on_bytes) returning 10 KiB > 6 KiB is rejected and aborted!
    reader.push_plan(
        "unknown-silent",
        ReadPlan::SilentComplete {
            data: payload_with_len("unknown-silent", 10 * 1024),
        },
    );
    let req2 = make_request(&node, "p1-11-plugin", "unknown-silent", false);
    runtime.submit(req2.clone()).await.unwrap();
    let err2 = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req2.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(err2, Error::Capacity),
        "expected Error::Capacity on final unknown-length size, got {err2:?}"
    );
    assert_eq!(reader.aborted.lock().unwrap().len(), 1);
    assert!(reader.acked.lock().unwrap().is_empty());

    let _ = runtime.close().await;
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #12: Retain `description` across every pre-dispatch check and release via
/// `release_unused` when dispatch to `read_file` fails before invocation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_dispatch_failure_releases_unused_description_lease() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-12.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 1024, // Smaller than 4096-byte target -> reserve_detached fails pre-dispatch!
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-12-plugin");
    plugin_impl
        .release_on_describe
        .store(true, Ordering::SeqCst);
    plugin_impl.set_target(target_file_spec("too-big-stage", Some(4096)));
    let released = plugin_impl.released_leases.clone();
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-12-plugin").await;

    let reader = ScriptedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    let req = make_request(&node, "p1-12-plugin", "too-big-stage", false);
    runtime.submit(req.clone()).await.unwrap();
    let err = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, Error::Capacity));
    assert!(
        reader.read_calls.lock().unwrap().is_empty(),
        "read_file must NOT be dispatched when reserve_detached fails"
    );
    assert_eq!(
        released.lock().unwrap().len(),
        1,
        "description lease MUST be released via release_unused on pre-dispatch failure"
    );
    assert_ne!(released.lock().unwrap()[0], 0);

    let _ = runtime.close().await;
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #13: Require positive `has_live_transfer == true` before converting to `HandedOff`
/// and preserving `Running`; otherwise persist normal `Paused`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handed_off_without_live_transfer_persists_normal_pause() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-13.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-13-plugin");
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-13-plugin").await;

    let reader = ScriptedReader::new();
    reader.push_plan("ghost-handoff", ReadPlan::BogusHandedOff);
    runtime.set_detached_file_reader(Some(reader.clone()));

    let req = make_request(&node, "p1-13-plugin", "ghost-handoff", false);
    runtime.submit(req.clone()).await.unwrap();
    let err = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(
        matches!(err, Error::Cancelled),
        "HandedOff without has_live_transfer must normalize to Cancelled, got {err:?}"
    );
    assert_eq!(
        runtime.jobs().query(&req.key).await.unwrap().state(),
        JobState::Paused,
        "claim without live detached transfer MUST persist Paused instead of remaining Running"
    );

    runtime.close().await.unwrap();
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #14: On detached SHA-256 mismatch, after confirmed worker settlement, discard
/// `.chunks` block receipts beyond `read_start` so retry never reuses corrupt blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_sha_mismatch_discards_untrusted_chunks_after_settlement_only() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-14.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let full_len = CHUNK_SIZE * 2;
    let clean_data = payload_with_len("two-blocks", full_len);
    let plugin_impl = RemediationPlugin::new("p1-14-plugin");
    plugin_impl.set_target(target_file_spec("two-blocks", Some(full_len as u64)));
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-14-plugin").await;

    let reader = ScriptedReader::new();
    // Attempt 1: write clean block 0 (CHUNK_SIZE), then fail transiently -> recoverable prefix = CHUNK_SIZE.
    reader.push_plan(
        "two-blocks",
        ReadPlan::PartialThenFail {
            data: clean_data.clone(),
            prefix_len: CHUNK_SIZE,
            mark_live: false,
            retryable: true,
        },
    );
    // Attempt 2: resume from CHUNK_SIZE, write corrupt block 1 + wrong SHA-256 -> seal fails with SourceChanged!
    reader.push_plan(
        "two-blocks",
        ReadPlan::CorruptTailShaMismatch {
            data: clean_data.clone(),
            expected_read_start: CHUNK_SIZE as u64,
        },
    );
    // Attempt 3: must recover ONLY block 0 (read_start == CHUNK_SIZE, NOT 2*CHUNK_SIZE!) and complete cleanly!
    reader.push_plan(
        "two-blocks",
        ReadPlan::Normal {
            data: clean_data.clone(),
            report_final_on_bytes: true,
            report_prefix_only: None,
        },
    );
    runtime.set_detached_file_reader(Some(reader.clone()));

    let req = make_request(&node, "p1-14-plugin", "two-blocks", false);
    runtime.submit(req.clone()).await.unwrap();
    let target_key = blake3::hash(b"two-blocks").to_hex().to_string();

    // Attempt 1 (note: single-file retryable error runs one in-attempt retry if pipeline retries;
    // since we queue both Attempt 1 and Attempt 2, observe final state after SourceChanged).
    let err = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err, Error::SourceChanged));
    assert_eq!(reader.aborted.lock().unwrap().len(), 1);

    let stage_name = runtime
        .jobs()
        .target(&req.key, &target_key)
        .await
        .unwrap()
        .stage_name
        .unwrap();
    let chunks_path = dir
        .path()
        .join("staging")
        .join(&stage_name)
        .with_extension("chunks");
    // Header (32) + 1 verified block (32) = 64 bytes; corrupt block 1 receipt MUST have been truncated!
    assert_eq!(
        std::fs::metadata(&chunks_path).unwrap().len(),
        64,
        "untrusted block 1 receipt must be discarded after worker settlement"
    );

    // Retry job: recovers block 0 (`read_start == CHUNK_SIZE`), writes clean block 1, publishes exact bytes!
    let completed = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(completed.state, JobState::Completed);
    let calls = reader.read_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].1, 0);
    assert_eq!(calls[1].1, CHUNK_SIZE as u64);
    assert_eq!(
        calls[2].1, CHUNK_SIZE as u64,
        "retry after SHA mismatch must resume from read_start (CHUNK_SIZE), never reusing corrupt block 1"
    );

    let published = runtime
        .jobs()
        .target(&req.key, &target_key)
        .await
        .unwrap()
        .publication
        .unwrap()
        .object
        .file
        .unwrap();
    let mut cas_reader = files.open_reader(&published.hash).await.unwrap();
    let block0 = cas_reader.read_at(0, CHUNK_SIZE as u64).unwrap();
    let block1 = cas_reader
        .read_at(CHUNK_SIZE as u64, (CHUNK_SIZE * 2) as u64)
        .unwrap();
    assert_eq!(block0.as_ref(), &clean_data[..CHUNK_SIZE]);
    assert_eq!(block1.as_ref(), &clean_data[CHUNK_SIZE..]);

    // Subcase: when `abort_transfer` fails on SHA-256 mismatch, `.chunks` MUST NOT
    // be truncated while the worker is unsettled!
    let req_u = make_request(&node, "p1-14-plugin", "two-blocks", false);
    runtime.submit(req_u.clone()).await.unwrap();
    reader.push_plan(
        "two-blocks",
        ReadPlan::CorruptTailShaMismatch {
            data: clean_data.clone(),
            expected_read_start: 0,
        },
    );
    reader.fail_abort_count.store(1, Ordering::SeqCst);
    let err_u = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_u.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(err_u, Error::Cleanup { .. }));
    let u_stage = runtime
        .jobs()
        .target(&req_u.key, &target_key)
        .await
        .unwrap()
        .stage_name
        .unwrap();
    let u_chunks = dir
        .path()
        .join("staging")
        .join(&u_stage)
        .with_extension("chunks");
    // Header (32) + 2 blocks (64) = 96 bytes: untouched because abort_transfer did not settle!
    assert_eq!(
        std::fs::metadata(&u_chunks).unwrap().len(),
        96,
        ".chunks must NOT be truncated when abort_transfer fails to settle the worker"
    );

    let _ = runtime.close().await;
    drop((runtime, plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

/// P1 #15: Drain final reported progress frontier before pump exit (on both completion
/// and interruption) and separate `live_reported_bytes` from `durable_checkpoint_bytes`
/// so synchronous final bytes are never double-counted and pending checkpoints are never lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn detached_progress_never_double_counts_and_drains_final_checkpoint_on_interruption() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("p1-15.db").display());
    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let node = store.identity().await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(dir.path().join("cas")).unwrap(),
    ));
    let config = Config {
        provider_capacity: ProviderCapacity::new(1, 1).unwrap(),
        lease_ms: 30_000,
        call_timeout: WAIT,
        max_staging_bytes: 64 * 1024 * 1024,
    };
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        dir.path().join("staging"),
        config.clone(),
    )
    .await
    .unwrap();

    let plugin_impl = RemediationPlugin::new("p1-15-plugin");
    let server = DevPluginServer::start(plugin_impl).await;
    let host = Host::with_capacity(config.provider_capacity);
    let plugin = server.register(&host, "p1-15-plugin").await;

    let reader = ScriptedReader::new();
    runtime.set_detached_file_reader(Some(reader.clone()));

    // Part A: Synchronous final `on_bytes(4096)` right before completion must NOT double-count!
    reader.push_plan(
        "sync-final",
        ReadPlan::Normal {
            data: payload_with_len("sync-final", 4096),
            report_final_on_bytes: true,
            report_prefix_only: None,
        },
    );
    let req_sync = make_request(&node, "p1-15-plugin", "sync-final", false);
    runtime.submit(req_sync.clone()).await.unwrap();
    let handle_sync = runtime
        .start(&req_sync.key, plugin.clone(), Vec::new())
        .await
        .unwrap();
    let stream_sync = handle_sync.progress();
    let done_sync = tokio::time::timeout(WAIT, handle_sync.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done_sync.state, JobState::Completed);
    let final_sync = stream_sync.latest();
    assert_eq!(
        final_sync.bytes_done_total, 4096,
        "synchronous final on_bytes must NEVER be double-counted (got {})",
        final_sync.bytes_done_total
    );
    assert_eq!(final_sync.bytes_retried, 0);

    // Part B: Partial `on_bytes(2048)` followed by completion at 4096 adds ONLY the 2048 tail delta!
    reader.push_plan(
        "tail-delta",
        ReadPlan::Normal {
            data: payload_with_len("tail-delta", 4096),
            report_final_on_bytes: false,
            report_prefix_only: Some(2048),
        },
    );
    let req_tail = make_request(&node, "p1-15-plugin", "tail-delta", false);
    runtime.submit(req_tail.clone()).await.unwrap();
    let handle_tail = runtime
        .start(&req_tail.key, plugin.clone(), Vec::new())
        .await
        .unwrap();
    let stream_tail = handle_tail.progress();
    let done_tail = tokio::time::timeout(WAIT, handle_tail.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done_tail.state, JobState::Completed);
    let final_tail = stream_tail.latest();
    assert_eq!(
        final_tail.bytes_done_total, 4096,
        "partial on_bytes + completion tail must sum to exact file size (got {})",
        final_tail.bytes_done_total
    );
    assert_eq!(final_tail.bytes_retried, 0);

    // Part C: Interruption right after synchronous `on_bytes(2048)` drains final checkpoint to DB!
    // Use a non-retryable exclusion / directory or fail twice so retry doesn't overwrite staged_bytes.
    reader.push_plan(
        "interrupted-ckpt",
        ReadPlan::PartialThenFail {
            data: payload_with_len("interrupted-ckpt", 4096),
            prefix_len: 2048,
            mark_live: false,
            retryable: false,
        },
    );
    let req_int = make_request(&node, "p1-15-plugin", "interrupted-ckpt", false);
    runtime.submit(req_int.clone()).await.unwrap();
    let _ = tokio::time::timeout(
        WAIT,
        runtime
            .start(&req_int.key, plugin.clone(), Vec::new())
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap_err();
    let int_key = blake3::hash(b"interrupted-ckpt").to_hex().to_string();
    let target_int = runtime.jobs().target(&req_int.key, &int_key).await.unwrap();
    assert_eq!(
        target_int.staged_bytes, 2048,
        "final reported frontier before interruption MUST be drained to durable staged_bytes"
    );

    // Also verify exclusion aborts transfer ONLY before deleting scratch (P1 #10 exclusion path).
    let req_excl = make_request(&node, "p1-15-plugin", "excl-dir", true);
    let dir_plugin = RemediationPlugin::new("p1-15-excl");
    dir_plugin.set_dir("excl-dir", vec![target_file_spec("drop-me", Some(4096))]);
    let excl_server = DevPluginServer::start(dir_plugin).await;
    let excl_plugin = excl_server.register(&host, "p1-15-excl").await;
    let mut req_excl = req_excl;
    req_excl.plugin_id = "p1-15-excl".into();
    runtime.submit(req_excl.clone()).await.unwrap();
    let drop_key = blake3::hash(b"drop-me").to_hex().to_string();
    reader.insert_live(
        req_excl.key.clone(),
        drop_key.clone(),
        "tx-excl-drop".into(),
    );
    reader.fail_abort_count.store(1, Ordering::SeqCst);
    let excl_policy = TargetExclusion {
        identity: |_, source| Ok(Some(source.id.clone())),
        excluded: |_, _, id| {
            Box::pin(async move { Ok((id == "drop-me").then_some(SkipReason::Suppressed)) })
        },
        reuse: None,
        before_publish: None,
    };
    assert!(
        tokio::time::timeout(
            WAIT,
            runtime
                .start_resumable(
                    &req_excl.key,
                    excl_plugin.clone(),
                    ok_prepare(),
                    excl_policy
                )
                .await
                .unwrap()
                .wait(),
        )
        .await
        .unwrap()
        .is_err(),
        "exclusion must fail closed when abort_transfer fails"
    );

    let _ = runtime.close().await;
    drop((runtime, plugin, excl_plugin, reader));
    host.close().await.unwrap();
    server.close().await;
    excl_server.close().await;
    files.close().await.unwrap();
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}
