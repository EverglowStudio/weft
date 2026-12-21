#![cfg(unix)]

#[path = "support/store.rs"]
mod fixture_store;
#[path = "support/stages.rs"]
mod stages;

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{
    Config, IncrementalDiscovery, IngestRuntime, JobKey, JobState, OfflineVersionPinEntry,
    OfflineVersionPinOutcome, OfflineVersionPinScope, SubmitJob,
    jobs::{
        DiscoveryPage, JobError, PublicationEffect, PublicationRef, SourceTarget,
        publish_job_target,
    },
};
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::*;
use weft_storage::{
    Store,
    items::{
        ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey, LocalFileFact,
        LocalFileStatus,
    },
};

const WAIT: Duration = Duration::from_secs(15);

#[derive(Clone)]
struct MockNode {
    target: Target,
    children: Vec<String>,
    payload: Vec<u8>,
}

#[derive(Default)]
struct ProviderState {
    nodes: BTreeMap<String, MockNode>,
    opt_in: bool,
    unversioned: bool,
    refuse_release: bool,
    next_read_error: Option<ConnectError>,
    pending: Option<(Invocation, Target, Vec<u8>)>,
    released: Vec<u64>,
}

impl ProviderState {
    fn consume(&mut self, call: &Call, target: &Target, context: &[u8]) {
        let (original, described, expected_context) =
            self.pending.take().expect("live description");
        assert_eq!(&described, target);
        assert_eq!(expected_context, context);
        assert_eq!(original.attempt, call.invocation.attempt);
        assert_eq!(original.request_id, call.invocation.request_id);
        assert_eq!(original.instance_id, call.invocation.instance_id);
        assert_eq!(original.account_ref, call.invocation.account_ref);
        assert_eq!(original.lease_id, target.release_lease_id);
        assert_ne!(original.lease_id, call.invocation.lease_id);
    }
}

struct MockProvider {
    state: Arc<Mutex<ProviderState>>,
    describe_calls: Arc<AtomicUsize>,
    discover_calls: Arc<AtomicUsize>,
    read_calls: Arc<AtomicUsize>,
}

impl Plugin for MockProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "test-provider".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            incremental_discovery: true,
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let checkpoint = if request.incremental.is_set() && self.state.lock().unwrap().opt_in {
            b"next".to_vec()
        } else {
            Vec::new()
        };
        let (entry, targets) = if request.describe_only {
            self.describe_calls.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            let mut entry = state
                .nodes
                .get(&request.target)
                .map(|node| node.target.clone())
                .ok_or_else(|| ConnectError::not_found("target not found"))?;
            if state.opt_in && !entry.directory {
                assert!(state.pending.is_none(), "duplicate Describe");
                entry.release_lease_id = call.invocation.lease_id;
                entry.metadata = call.invocation.lease_id.to_le_bytes().to_vec();
                state.pending = Some((call.invocation.clone(), entry.clone(), request.context));
            }
            (entry, Vec::new())
        } else {
            self.discover_calls.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let node = state
                .nodes
                .get(&request.target)
                .ok_or_else(|| ConnectError::not_found("directory not found"))?;
            let children = if node.target.directory {
                node.children
                    .iter()
                    .map(|id| {
                        let mut child = state.nodes[id].target.clone();
                        if state.unversioned {
                            child.version.clear();
                            child.public_metadata.clear();
                        }
                        child
                    })
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            (node.target.clone(), children)
        };
        Ok(Box::pin(async_stream::try_stream! {
            yield DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(entry).into(),
                targets,
                candidate_checkpoint: checkpoint,
                r#final: true,
                sequence: 1,
                ..Default::default()
            };
        }))
    }

    async fn release(&self, call: Call, request: ReleaseRequest) -> Result<(), ConnectError> {
        let mut state = self.state.lock().unwrap();
        state.consume(&call, &request.target, &request.context);
        state.released.push(request.target.release_lease_id);
        if state.refuse_release {
            return Err(ConnectError::unavailable("release acknowledgement lost"));
        }
        Ok(())
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        let payload = {
            let mut state = self.state.lock().unwrap();
            if state.opt_in {
                state.consume(&call, &request.target, &request.context);
            }
            if let Some(error) = state.next_read_error.take() {
                return Err(error);
            }
            state
                .nodes
                .get(&request.target.id)
                .map(|node| node.payload.clone())
                .ok_or_else(|| ConnectError::not_found("file not found"))?
        };
        let offset = request.offset as usize;
        let end = request
            .length
            .map(|len| (offset + len as usize).min(payload.len()))
            .unwrap_or(payload.len());
        let slice = payload[offset..end].to_vec();
        Ok(Box::pin(async_stream::try_stream! {
            let mut seq = 1;
            if !slice.is_empty() {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: seq,
                    offset: request.offset,
                    data: slice.clone(),
                    ..Default::default()
                };
                seq += 1;
            }
            yield ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: seq,
                offset: request.offset + slice.len() as u64,
                complete: true,
                ..Default::default()
            };
        }))
    }
}

struct RuntimeHarness {
    root: tempfile::TempDir,
    store: Arc<Store>,
    cas: FileStore,
    files: Arc<ManagedFiles>,
    host: Host,
    plugin: weft_plugin_host::PluginHandle,
    runtime: IngestRuntime,
    state: Arc<Mutex<ProviderState>>,
    describe_calls: Arc<AtomicUsize>,
    discover_calls: Arc<AtomicUsize>,
    read_calls: Arc<AtomicUsize>,
    server_stop: CancellationToken,
    server_task: tokio::task::JoinHandle<()>,
}

impl RuntimeHarness {
    async fn open() -> Self {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let url = format!("sqlite:{}", root.path().join("ingest.db").display());
        let store = Arc::new(fixture_store::open(&url).await.unwrap());
        let cas = FileStore::open(root.path().join("cas")).unwrap();
        let files = Arc::new(ManagedFiles::new(cas.clone()));
        let state = Arc::new(Mutex::new(ProviderState::default()));
        let describe_calls = Arc::new(AtomicUsize::new(0));
        let discover_calls = Arc::new(AtomicUsize::new(0));
        let read_calls = Arc::new(AtomicUsize::new(0));

        let socket = root.path().join("provider.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let server_stop = CancellationToken::new();
        let stop = server_stop.clone();
        let provider = MockProvider {
            state: state.clone(),
            describe_calls: describe_calls.clone(),
            discover_calls: discover_calls.clone(),
            read_calls: read_calls.clone(),
        };
        let server_task = tokio::spawn(async move {
            Server::new(provider)
                .unwrap()
                .serve(listener, stop)
                .await
                .unwrap();
        });

        let host = Host::new();
        let plugin = host
            .register(Registration {
                plugin_id: "test-provider".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(socket),
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            })
            .await
            .unwrap();
        let runtime = IngestRuntime::open(
            store.clone(),
            files.clone(),
            root.path().join("staging"),
            Config {
                lease_ms: 10_000,
                call_timeout: WAIT,
                max_staging_bytes: 16 * 1024 * 1024,
                provider_capacity: Default::default(),
            },
        )
        .await
        .unwrap();

        Self {
            root,
            store,
            cas,
            files,
            host,
            plugin,
            runtime,
            state,
            describe_calls,
            discover_calls,
            read_calls,
            server_stop,
            server_task,
        }
    }

    async fn run_job_result(
        &self,
        request: &SubmitJob,
    ) -> Result<weft_ingest::JobSnapshot, weft_ingest::Error> {
        self.runtime.submit(request.clone()).await.unwrap();
        tokio::time::timeout(
            WAIT,
            self.runtime
                .start(&request.key, self.plugin.clone(), Vec::new())
                .await
                .unwrap()
                .wait(),
        )
        .await
        .unwrap()
    }

    async fn run_job(&self, request: &SubmitJob) -> weft_ingest::JobSnapshot {
        self.run_job_result(request).await.unwrap()
    }

    async fn close(self) {
        self.close_with_failed(false).await;
    }

    async fn close_with_failed(self, expect_failed: bool) {
        let result = self.runtime.close().await;
        assert_eq!(result.is_err(), expect_failed);
        self.host.close().await.unwrap();
        self.server_stop.cancel();
        self.server_task.await.unwrap();
        self.files.close().await.unwrap();
        drop(self.runtime);
        drop(self.files);
        drop(self.plugin);
        Arc::try_unwrap(self.store)
            .ok()
            .expect("store drained")
            .close()
            .await
            .unwrap();
    }
}

fn dir_target(id: &str, name: &str, version: &str, public_metadata: Vec<u8>) -> Target {
    Target {
        id: id.into(),
        display_name: name.into(),
        version: version.into(),
        directory: true,
        size: None,
        public_metadata,
        ..Default::default()
    }
}

fn file_target(id: &str, name: &str, version: &str, size: u64, public_metadata: Vec<u8>) -> Target {
    Target {
        id: id.into(),
        display_name: name.into(),
        version: version.into(),
        directory: false,
        size: Some(size),
        public_metadata,
        ..Default::default()
    }
}

fn make_request(
    node: &str,
    space: &ItemSpaceKey,
    scope: &str,
    source: &str,
    incremental: Option<IncrementalDiscovery>,
) -> SubmitJob {
    SubmitJob {
        key: JobKey {
            namespace: "test-app".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: scope.into(),
        target_node: node.into(),
        plugin_id: "test-provider".into(),
        artifact: "v1".into(),
        space: space.clone(),
        parent_item_id: None,
        source: source.into(),
        incremental,
        expected_root: None,
        name: source.into(),
        max_file_bytes: 1024 * 1024,
    }
}

async fn release_fixture() -> (RuntimeHarness, SubmitJob, SubmitJob) {
    let h = RuntimeHarness::open().await;
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    {
        let mut state = h.state.lock().unwrap();
        state.opt_in = true;
        state.nodes.insert(
            "root".into(),
            MockNode {
                target: dir_target("root", "root", "r1", vec![]),
                children: vec!["file".into()],
                payload: vec![],
            },
        );
        state.nodes.insert(
            "file".into(),
            MockNode {
                target: file_target("file", "file", "v1", 4, b"member".to_vec()),
                children: vec![],
                payload: b"data".to_vec(),
            },
        );
    }
    let single = make_request(&node, &space, "release", "file", None);
    let listing = make_request(
        &node,
        &space,
        "release",
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    (h, single, listing)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn release_only_when_shared_cooldown_prevents_read_dispatch() {
    fn cooldown() -> ConnectError {
        let mut error = ConnectError::resource_exhausted("shared cooldown");
        error
            .trailers_mut()
            .insert("retry-after", "97".parse().unwrap());
        error
    }

    struct Gate {
        described: Arc<AtomicUsize>,
        read_checks: AtomicUsize,
        refuse_at: Option<usize>,
        failures: AtomicUsize,
    }
    impl weft_plugin_host::DataCallPolicy for Gate {
        fn admit(&self) -> Result<(), ConnectError> {
            if self.described.load(Ordering::SeqCst) != 0 {
                let check = self.read_checks.fetch_add(1, Ordering::SeqCst) + 1;
                if self.refuse_at.is_some_and(|limit| check >= limit) {
                    return Err(cooldown());
                }
            }
            Ok(())
        }

        fn failed(&self, _: &ConnectError) {
            self.failures.fetch_add(1, Ordering::SeqCst);
        }
    }

    // After the SDK sees Describe, the next checks guard queue entry and
    // dispatch after Open/Observe. The server returns the same refusal in case 3.
    for refuse_at in [Some(1), Some(2), None] {
        let (h, single, _) = release_fixture().await;
        if refuse_at.is_none() {
            h.state.lock().unwrap().next_read_error = Some(cooldown());
        }
        let gate = Arc::new(Gate {
            described: h.describe_calls.clone(),
            read_checks: AtomicUsize::new(0),
            refuse_at,
            failures: AtomicUsize::new(0),
        });
        h.runtime.submit(single.clone()).await.unwrap();
        let policy = gate.clone();
        let run = h
            .runtime
            .start_with_context(
                &single.key,
                h.plugin.clone(),
                Arc::new(move |attempt, _| {
                    attempt
                        .bind_account_ref(Some("ba680d2a-4141-4aec-baac-000000000001"))
                        .unwrap();
                    attempt.bind_data_policy(policy.clone()).unwrap();
                    Box::pin(async { Ok(vec![0xff, 0x42]) })
                }),
            )
            .await
            .unwrap();
        let error = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap_err();
        drop(run);
        assert!(error.is_provider_failure(), "{error:?}");
        let mut cause = &error;
        while let weft_ingest::Error::Cleanup { cause: primary, .. } = cause {
            cause = primary;
        }
        assert!(
            matches!(cause, weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(rpc))
            if rpc.code == ErrorCode::ResourceExhausted && rpc.trailers()["retry-after"] == "97")
        );
        let dispatched = usize::from(refuse_at.is_none());
        assert_eq!(
            gate.read_checks.load(Ordering::SeqCst),
            refuse_at.unwrap_or(2)
        );
        assert_eq!(gate.failures.load(Ordering::SeqCst), dispatched);
        assert_eq!(h.describe_calls.load(Ordering::SeqCst), 1);
        assert_eq!(h.read_calls.load(Ordering::SeqCst), dispatched);
        {
            let state = h.state.lock().unwrap();
            assert!(state.pending.is_none());
            assert_eq!(state.released.len(), 1 - dispatched);
        }

        // Recovery must be able to describe again and publish exactly once.
        let resumed = h.run_job(&single).await;
        assert_eq!((resumed.attempt, resumed.published_files), (2, 1));
        assert_eq!(h.describe_calls.load(Ordering::SeqCst), 2);
        assert_eq!(h.read_calls.load(Ordering::SeqCst), dispatched + 1);
        assert_eq!(h.state.lock().unwrap().released.len(), 1 - dispatched);
        h.close_with_failed(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_after_reaches_the_job_without_a_second_file_read() {
    for (mut rpc, wait) in [
        (ConnectError::unavailable("temporary refusal"), "97"),
        (
            ConnectError::deadline_exceeded("remote deadline"),
            "Thu, 01 Jan 2099 00:00:00 GMT",
        ),
    ] {
        let (h, single, _) = release_fixture().await;
        let code = rpc.code;
        let fields = match code {
            ErrorCode::Unavailable => rpc.response_headers_mut(),
            _ => rpc.trailers_mut(),
        };
        fields.insert("retry-after", wait.parse().unwrap());
        h.state.lock().unwrap().next_read_error = Some(rpc);

        let error = h.run_job_result(&single).await.unwrap_err();
        assert!(error.is_provider_failure());
        let retained = std::iter::successors(std::error::Error::source(&error), |&e| e.source())
            .find_map(|e| {
                e.downcast_ref::<ConnectError>()
                    .or_else(|| e.downcast_ref::<Arc<ConnectError>>().map(AsRef::as_ref))
            })
            .expect("the scheduler must be able to inspect the original Connect error");
        assert_eq!(retained.code, code);
        let fields = match code {
            ErrorCode::Unavailable => retained.response_headers(),
            _ => retained.trailers(),
        };
        assert_eq!(fields["retry-after"], wait);
        assert_eq!(h.read_calls.load(Ordering::SeqCst), 1);
        assert_eq!(h.describe_calls.load(Ordering::SeqCst), 1);
        let jobs = h.runtime.jobs();
        let failed = jobs.query(&single.key).await.unwrap().into_full().unwrap();
        assert_eq!(
            (failed.state, failed.published_files),
            (JobState::Failed, 0)
        );
        assert!(!failed.failure.unwrap().detail.contains(wait));
        let key = failed.root_target.unwrap();
        let target = jobs.target(&single.key, &key).await.unwrap();
        assert!(target.failure.is_none() && target.publication.is_none());

        // Only a new claim may take the next description and publish the file.
        let resumed = h.run_job(&single).await;
        assert_eq!((resumed.attempt, resumed.published_files), (2, 1));
        assert_eq!(h.read_calls.load(Ordering::SeqCst), 2);
        h.close_with_failed(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_after_in_provider_text_still_allows_the_file_retry() {
    let (h, single, _) = release_fixture().await;
    h.state.lock().unwrap().next_read_error = Some(ConnectError::unavailable("retry-after: 97"));
    let done = h.run_job(&single).await;
    assert_eq!((done.attempt, done.published_files), (1, 1));
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 2);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn release_only_consumes_fresh_descriptions_skipped_by_ready_reuse() {
    let (h, mut single, mut listing) = release_fixture().await;
    let original = h.run_job(&single).await;
    let key = original.root_target.unwrap();
    let first = h.runtime.jobs().target(&single.key, &key).await.unwrap();
    assert!(first.publication.is_some());
    assert!(h.state.lock().unwrap().pending.is_none());

    single.key.command_id = uuid::Uuid::now_v7().to_string();
    h.run_job(&single).await;
    let reused = h.runtime.jobs().target(&single.key, &key).await.unwrap();
    assert_eq!(reused.item_id, first.item_id);
    assert_eq!(
        reused.publication.unwrap().effect,
        PublicationEffect::Unchanged
    );
    assert_eq!(h.state.lock().unwrap().released.len(), 1);

    // Known versions skip both Describe and Release. A listing without a
    // version must first pin the version, then release that exact description.
    h.run_job(&listing).await;
    assert_eq!(h.state.lock().unwrap().released.len(), 1);
    h.state.lock().unwrap().unversioned = true;
    listing.key.command_id = uuid::Uuid::now_v7().to_string();
    h.run_job(&listing).await;
    let reused = h.runtime.jobs().target(&listing.key, &key).await.unwrap();
    assert_eq!(reused.item_id, first.item_id);
    assert_eq!(reused.source.public_metadata, b"member");
    assert_eq!(h.state.lock().unwrap().released.len(), 2);
    assert!(h.state.lock().unwrap().pending.is_none());

    h.state.lock().unwrap().opt_in = false;
    single.key.command_id = uuid::Uuid::now_v7().to_string();
    h.run_job(&single).await;
    assert_eq!(h.state.lock().unwrap().released.len(), 2);
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 1);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn release_rejected_root_without_reading_or_recording_it() {
    let (h, mut single, _) = release_fixture().await;
    single.expected_root = Some(SourceTarget {
        id: "file".into(),
        name: "file".into(),
        version: "prior".into(),
        size: Some(4),
        directory: false,
        public_metadata: Vec::new(),
    });
    assert!(matches!(
        h.run_job_result(&single).await,
        Err(weft_ingest::Error::Job(JobError::SourceChanged))
    ));
    let failed = h
        .runtime
        .jobs()
        .query(&single.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(failed.state, JobState::Failed);
    assert!(failed.root_target.is_none());
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(h.state.lock().unwrap().released.len(), 1);
    assert!(h.state.lock().unwrap().pending.is_none());
    h.close_with_failed(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn release_failure_cannot_retry_past_the_ready_check_or_publish() {
    let (h, single, listing) = release_fixture().await;
    let key = h.run_job(&single).await.root_target.unwrap();
    {
        let mut state = h.state.lock().unwrap();
        state.unversioned = true;
        state.refuse_release = true;
    }
    h.run_job_result(&listing).await.unwrap_err();
    let jobs = h.runtime.jobs();
    let failed = jobs.query(&listing.key).await.unwrap().into_full().unwrap();
    assert_eq!(
        (failed.state, failed.published_files),
        (JobState::Failed, 0)
    );
    let target = jobs.target(&listing.key, &key).await.unwrap();
    assert!(target.intent.is_none() && target.publication.is_none());
    assert_eq!(target.source.version, "v1");
    // The listing may propose a checkpoint, but no completion can acknowledge it.
    assert_eq!(
        failed.candidate_checkpoint.as_deref(),
        Some(b"next".as_slice())
    );
    assert!(matches!(
        jobs.compact_completed(&listing.key).await,
        Err(JobError::Invalid("only completed jobs can be compacted"))
    ));
    assert_eq!(h.state.lock().unwrap().released.len(), 1);

    // A new claim has only the pinned source. Never replay a prior lease.
    let resumed = h.run_job(&listing).await;
    assert_eq!((resumed.attempt, resumed.published_files), (2, 1));
    assert_eq!(h.state.lock().unwrap().released.len(), 1);
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 1);
    h.close_with_failed(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn release_after_resolution_exposes_excluded_member() {
    let (h, _, listing) = release_fixture().await;
    h.state.lock().unwrap().unversioned = true;
    h.runtime.submit(listing.clone()).await.unwrap();
    let run = h
        .runtime
        .start_resumable(
            &listing.key,
            h.plugin.clone(),
            Arc::new(|_, _| Box::pin(async { Ok(b"attempt context".to_vec()) })),
            weft_ingest::jobs::TargetExclusion {
                identity: |_, source| {
                    Ok((source.public_metadata == b"member").then(|| source.id.clone()))
                },
                excluded: |_, _, _| {
                    Box::pin(async { Ok(Some(weft_plugin_sdk::SkipReason::Suppressed)) })
                },
                reuse: None,
                before_publish: None,
            },
        )
        .await
        .unwrap();
    let done = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((done.confirmed_skips, done.published_files), (1, 0));
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 0);
    assert_eq!(h.state.lock().unwrap().released.len(), 1);
    assert!(h.state.lock().unwrap().pending.is_none());
    h.close().await;
}

#[test]
fn incremental_exclusion_events_match_committed_targets_and_placements() {
    use weft_ingest::jobs::{JobStore, TargetExclusion};
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = blake3::hash(b"file").to_hex().to_string();
    for case in [
        "skip-file",
        "skip-placement",
        "add-placement",
        "fail-placement",
    ] {
        let (h, _, mut listing) = runtime.block_on(release_fixture());
        listing.publication_scope = case.into();
        let skip_file = case == "skip-file";
        let failed = case == "fail-placement";
        if !skip_file {
            let mut state = h.state.lock().unwrap();
            state
                .nodes
                .get_mut("root")
                .unwrap()
                .children
                .push("other".into());
            state.nodes.insert(
                "other".into(),
                MockNode {
                    target: dir_target("other", "other", "r1", vec![]),
                    children: vec!["file".into()],
                    payload: vec![],
                },
            );
        }
        let policy = TargetExclusion {
            identity: |_, source| Ok((source.public_metadata == b"member").then(|| source.key())),
            excluded: |tx, request, key| {
                Box::pin(async move {
                    // The extra placement is checked only after the primary file commits.
                    let file = JobStore::target_connection(tx, &request.key, key).await?;
                    match request.publication_scope.as_str() {
                        "skip-file" => Ok(Some(weft_plugin_sdk::SkipReason::Suppressed)),
                        "skip-placement" => Ok(file
                            .publication
                            .is_some()
                            .then_some(weft_plugin_sdk::SkipReason::Suppressed)),
                        "fail-placement" if file.publication.is_some() => Err(JobError::Conflict),
                        _ => Ok(None),
                    }
                })
            },
            reuse: None,
            before_publish: None,
        };
        let events = stages::capture_stage_events(|| {
            runtime.block_on(async {
                h.runtime.submit(listing.clone()).await.unwrap();
                let run = h
                    .runtime
                    .start_resumable(
                        &listing.key,
                        h.plugin.clone(),
                        Arc::new(|_, _| Box::pin(async { Ok(Vec::new()) })),
                        policy,
                    )
                    .await
                    .unwrap();
                let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
                assert_eq!(result.is_err(), failed, "{case}: {result:?}");
            })
        });
        let operation = if skip_file { "exclude" } else { "placement" };
        let pair: Vec<_> = events
            .iter()
            .filter(|e| e["operation"] == operation)
            .collect();
        assert_eq!(pair.len(), 2, "{case}");
        assert_eq!(pair[0]["stage_id"], pair[1]["stage_id"]);
        assert_eq!(pair[0]["stage_state"], "1");
        assert_eq!(pair[0]["skipped"], "false");
        let end = pair[1];
        assert_eq!(end["job_id"], listing.key.command_id);
        assert_eq!(end["attempt"], "1");
        assert_eq!(end["target_key"], key);
        assert_eq!(
            end["stage_state"],
            if case == "add-placement" { "2" } else { "0" }
        );
        assert_eq!(end["failed"], failed.to_string());
        assert_eq!(end["skipped"], case.starts_with("skip-").to_string());
        assert_eq!(
            events.iter().filter(|e| e["skipped"] == "true").count(),
            usize::from(case.starts_with("skip-"))
        );
        runtime.block_on(async {
            let jobs = h.runtime.jobs();
            let job = jobs.query(&listing.key).await.unwrap().into_full().unwrap();
            assert_eq!(job.confirmed_skips, u64::from(skip_file));
            assert_eq!(job.published_files, u64::from(!skip_file));
            let file = jobs.target(&listing.key, &key).await.unwrap();
            assert_eq!(file.excluded, skip_file);
            if skip_file {
                assert!(file.stage_name.is_none() && file.publication.is_none());
                assert!(!events.iter().any(|e| e["operation"] == "transfer"));
            } else {
                let parents = h
                    .store
                    .item_parents(&listing.space, file.item_id.as_ref().unwrap(), "", 10)
                    .await
                    .unwrap();
                assert_eq!(
                    parents.entries.len(),
                    if case == "add-placement" { 2 } else { 1 }
                );
                assert_eq!(
                    jobs.next_placement(&listing.key).await.unwrap().is_some(),
                    failed
                );
            }
            h.close_with_failed(failed).await;
        });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_media_pure_work_projects_completes_replays_and_merges_later_media() {
    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let scope = "scope-zero-media";
    let work_meta_v1 =
        br#"{"work":{"id":"work-42","title":"Text only post","body":"Long body without media"}}"#
            .to_vec();

    // (a) Initial zero-media pure-work discovery under an empty-metadata root directory.
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "feed-root".into(),
            MockNode {
                target: dir_target("feed-root", "Feed Root", "root-v1", Vec::new()),
                children: vec!["work:42".into()],
                payload: Vec::new(),
            },
        );
        state.nodes.insert(
            "work:42".into(),
            MockNode {
                target: dir_target("work:42", "Text only post", "w-v1", work_meta_v1.clone()),
                children: Vec::new(),
                payload: Vec::new(),
            },
        );
    }

    let req1 = make_request(
        &node,
        &space,
        scope,
        "feed-root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap1 = h.run_job(&req1).await;
    assert_eq!(snap1.state, JobState::Completed);
    assert_eq!(snap1.published_files, 0);
    assert_eq!(snap1.published_bytes, 0);
    assert_eq!(
        h.read_calls.load(Ordering::SeqCst),
        0,
        "zero-media work must not issue any media Read calls"
    );

    // Plain empty-metadata root is NOT in pending_projections; pure-work IS.
    let root_key = SourceTarget {
        id: "feed-root".into(),
        name: "Feed Root".into(),
        version: "root-v1".into(),
        size: None,
        directory: true,
        public_metadata: Vec::new(),
    }
    .key();
    assert!(matches!(
        jobs.mark_projected(&req1.key, &root_key).await,
        Err(JobError::Invalid(_))
    ));

    let pending1 = jobs.pending_projections(&req1.key, "", 16).await.unwrap();
    assert_eq!(pending1.len(), 1);
    let work1 = &pending1[0];
    assert_eq!(work1.source.id, "work:42");
    assert!(work1.source.directory);
    assert!(work1.source.is_projectable());
    assert_eq!(work1.source.public_metadata, work_meta_v1);
    let receipt1 = work1
        .publication
        .as_ref()
        .expect("published zero-media receipt");
    assert_eq!(receipt1.effect, PublicationEffect::Created);
    assert_eq!(receipt1.object.revision, 1);
    assert_eq!(receipt1.object.kind, ItemContentKind::Metadata);
    assert_eq!(receipt1.object.file, None);
    let work_item_id = receipt1.object.item_id.clone();

    // Compaction stays fenced until the pure-work projection is acknowledged.
    assert!(matches!(
        jobs.compact_completed(&req1.key).await,
        Err(JobError::Invalid(_))
    ));
    jobs.mark_projected(&req1.key, &work1.key).await.unwrap();
    // Replaying mark_projected is idempotent and leaves revision unchanged.
    let after_ack = jobs.query(&req1.key).await.unwrap();
    jobs.mark_projected(&req1.key, &work1.key).await.unwrap();
    assert_eq!(jobs.query(&req1.key).await.unwrap(), after_ack);
    assert!(
        jobs.pending_projections(&req1.key, "", 16)
            .await
            .unwrap()
            .is_empty()
    );
    fixture_store::check(h.store.connection()).await.unwrap();

    // (b) Replaying / re-submitting the exact same zero-media work is idempotent.
    let req2 = make_request(
        &node,
        &space,
        scope,
        "feed-root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap2 = h.run_job(&req2).await;
    assert_eq!(snap2.state, JobState::Completed);
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 0);

    let pending2 = jobs.pending_projections(&req2.key, "", 16).await.unwrap();
    assert_eq!(pending2.len(), 1);
    let receipt2 = pending2[0].publication.as_ref().unwrap();
    assert_eq!(receipt2.effect, PublicationEffect::Unchanged);
    assert_eq!(receipt2.object.item_id, work_item_id);
    assert_eq!(receipt2.object.revision, 1);
    assert_eq!(receipt2.object.file, None);
    jobs.mark_projected(&req2.key, &pending2[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req2.key).await.unwrap();

    // (c) Later media arrives for the same work: work updates in place without
    // breaking its existing zero-media receipt, and child media links under it.
    let work_meta_v2 =
        br#"{"work":{"id":"work-42","title":"Text post now with media","body":"Long body"}}"#
            .to_vec();
    let media_meta =
        br#"{"work":{"id":"work-42"},"media":{"id":"media-1","kind":"image"}}"#.to_vec();
    let media_bytes = b"freshly attached media bytes for work 42".to_vec();
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "work:42".into(),
            MockNode {
                target: dir_target("work:42", "Text only post", "w-v2", work_meta_v2.clone()),
                children: vec!["work:42/media:1".into()],
                payload: Vec::new(),
            },
        );
        state.nodes.insert(
            "work:42/media:1".into(),
            MockNode {
                target: file_target(
                    "work:42/media:1",
                    "photo.jpg",
                    "m-v1",
                    media_bytes.len() as u64,
                    media_meta.clone(),
                ),
                children: Vec::new(),
                payload: media_bytes.clone(),
            },
        );
    }

    let req3 = make_request(
        &node,
        &space,
        scope,
        "feed-root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap3 = h.run_job(&req3).await;
    assert_eq!(snap3.state, JobState::Completed);
    assert_eq!(snap3.published_files, 1);
    assert_eq!(snap3.published_bytes, media_bytes.len() as u64);
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 1);

    let pending3 = jobs.pending_projections(&req3.key, "", 16).await.unwrap();
    assert_eq!(pending3.len(), 2);
    let work3 = pending3.iter().find(|t| t.source.id == "work:42").unwrap();
    let media3 = pending3
        .iter()
        .find(|t| t.source.id == "work:42/media:1")
        .unwrap();

    let work3_receipt = work3.publication.as_ref().unwrap();
    assert_eq!(work3_receipt.effect, PublicationEffect::Updated);
    assert_eq!(work3_receipt.object.item_id, work_item_id);
    assert_eq!(work3_receipt.object.revision, 2);
    assert_eq!(work3_receipt.object.file, None);

    let media3_receipt = media3.publication.as_ref().unwrap();
    assert_eq!(media3_receipt.effect, PublicationEffect::Created);
    assert_eq!(media3_receipt.object.kind, ItemContentKind::File);
    assert_eq!(
        media3.parent_item_id.as_deref(),
        Some(work_item_id.as_str())
    );
    assert!(media3.edge_id.is_some());
    assert_eq!(
        media3_receipt.object.file.as_ref().map(|f| f.size),
        Some(media_bytes.len() as u64)
    );

    // Historical Job 1 zero-media receipt remained completely intact.
    let preserved_job1_work = jobs.target(&req1.key, &work1.key).await.unwrap();
    assert_eq!(preserved_job1_work.publication.as_ref(), Some(receipt1));
    assert!(preserved_job1_work.projected);

    for target in &pending3 {
        jobs.mark_projected(&req3.key, &target.key).await.unwrap();
    }
    jobs.compact_completed(&req1.key).await.unwrap();
    jobs.compact_completed(&req3.key).await.unwrap();
    fixture_store::check(h.store.connection()).await.unwrap();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_media_root_work_and_unsuccessful_settlement_enforce_projection_ack() {
    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let work_meta = br#"{"work":{"id":"solo-work","body":"Standalone pure work"}}"#.to_vec();
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "solo-work".into(),
            MockNode {
                target: dir_target("solo-work", "Solo Work", "v1", work_meta.clone()),
                children: Vec::new(),
                payload: Vec::new(),
            },
        );
    }

    let req = make_request(&node, &space, "scope-solo", "solo-work", None);
    let snap = h.run_job(&req).await;
    assert_eq!(snap.state, JobState::Completed);
    assert_eq!(h.read_calls.load(Ordering::SeqCst), 0);

    let pending = jobs.pending_projections(&req.key, "", 16).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].source.id, "solo-work");
    assert_eq!(pending[0].source.public_metadata, work_meta);
    assert_eq!(pending[0].publication.as_ref().unwrap().object.file, None);

    jobs.mark_projected(&req.key, &pending[0].key)
        .await
        .unwrap();
    assert!(
        jobs.pending_projections(&req.key, "", 16)
            .await
            .unwrap()
            .is_empty()
    );
    jobs.compact_completed(&req.key).await.unwrap();
    fixture_store::check(h.store.connection()).await.unwrap();
    h.close().await;
}

impl RuntimeHarness {
    async fn seed_file_item(
        &self,
        space: &ItemSpaceKey,
        name: &str,
        payload: &[u8],
        mark_ready: bool,
        import_to_cas: bool,
    ) -> (String, ItemFile) {
        let hash = if import_to_cas {
            let path = self
                .root
                .path()
                .join(format!("{}-{name}", uuid::Uuid::now_v7()));
            std::fs::write(&path, payload).unwrap();
            let manifest = self.cas.import_file(&path).unwrap();
            assert_eq!(manifest.size, payload.len() as u64);
            manifest.hash
        } else {
            blake3::hash(payload).to_hex().to_string()
        };
        let file = ItemFile {
            hash: hash.clone(),
            size: payload.len() as u64,
            media_type: "application/octet-stream".into(),
        };
        let item_id = self
            .store
            .item_mutate(
                space,
                &uuid::Uuid::now_v7().to_string(),
                None,
                &[ItemMutation::Create {
                    temp_id: "f".into(),
                    kind: ItemContentKind::File,
                    types: vec!["product:file".into()],
                    title: name.into(),
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap()
            .created_items["f"]
            .clone();
        if mark_ready {
            self.store
                .item_record_file_fact(
                    space,
                    &item_id,
                    &LocalFileFact {
                        hash,
                        size: payload.len() as u64,
                        status: LocalFileStatus::Ready,
                        verified_bytes: payload.len() as u64,
                    },
                    false,
                )
                .await
                .unwrap();
        }
        (item_id, file)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_version_pin_registration_reports_dispositions_and_enforces_scope_and_ready_guard()
{
    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let scope = OfflineVersionPinScope {
        namespace: "test-app".into(),
        publication_scope: "scope-seed-unit".into(),
        plugin_id: "test-provider".into(),
        target_node: node.clone(),
        space: space.clone(),
    };

    let (ready_id, ready_file) = h
        .seed_file_item(&space, "ready.bin", b"ready blob content", true, true)
        .await;
    let (unready_id, unready_file) = h
        .seed_file_item(&space, "unready.bin", b"unready blob content", false, true)
        .await;
    let (missing_cas_id, missing_cas_file) = h
        .seed_file_item(
            &space,
            "missing-cas.bin",
            b"sql ready but missing on disk",
            true,
            false,
        )
        .await;
    let (deleted_id, deleted_file) = h
        .seed_file_item(&space, "deleted.bin", b"deleted item content", true, true)
        .await;
    h.store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Delete {
                item: ItemRef::Id(deleted_id.clone()),
            }],
        )
        .await
        .unwrap();

    let (other_id, other_file) = h
        .seed_file_item(&space, "other.bin", b"different hash blob", true, true)
        .await;

    let ready_entry = OfflineVersionPinEntry {
        scope: scope.clone(),
        canonical_id: "item:ready".into(),
        target_key: Some(blake3::hash(b"item:ready").to_hex().to_string()),
        version_pin: "v1".into(),
        item_id: ready_id.clone(),
        file_hash: ready_file.hash.clone(),
        file_size: ready_file.size,
    };
    let batch = vec![
        ready_entry.clone(),
        // Duplicate exact entry in the same batch -> AlreadyPresent.
        ready_entry.clone(),
        // Same target_key with a different hash -> ConflictDifferentHash.
        OfflineVersionPinEntry {
            scope: scope.clone(),
            canonical_id: "item:ready".into(),
            target_key: None,
            version_pin: "v1".into(),
            item_id: other_id.clone(),
            file_hash: other_file.hash.clone(),
            file_size: other_file.size,
        },
        // SQL LocalFileStatus::Ready missing -> SkippedNotReady.
        OfflineVersionPinEntry {
            scope: scope.clone(),
            canonical_id: "item:unready".into(),
            target_key: None,
            version_pin: "v1".into(),
            item_id: unready_id,
            file_hash: unready_file.hash,
            file_size: unready_file.size,
        },
        // SQL Ready present, but physical CAS blob missing on disk -> SkippedNotReady via _verified.
        OfflineVersionPinEntry {
            scope: scope.clone(),
            canonical_id: "item:missing-cas".into(),
            target_key: None,
            version_pin: "v1".into(),
            item_id: missing_cas_id,
            file_hash: missing_cas_file.hash,
            file_size: missing_cas_file.size,
        },
        // Deleted File item -> SkippedNotReady.
        OfflineVersionPinEntry {
            scope: scope.clone(),
            canonical_id: "item:deleted".into(),
            target_key: None,
            version_pin: "v1".into(),
            item_id: deleted_id,
            file_hash: deleted_file.hash,
            file_size: deleted_file.size,
        },
        // Wrong hash against live File item -> ConflictDifferentHash.
        OfflineVersionPinEntry {
            scope: scope.clone(),
            canonical_id: "item:wrong-item-hash".into(),
            target_key: None,
            version_pin: "v1".into(),
            item_id: other_id,
            file_hash: ready_file.hash.clone(),
            file_size: ready_file.size,
        },
    ];

    let report = jobs
        .register_offline_version_pins_verified(&h.cas, &batch)
        .await
        .unwrap();
    assert_eq!(report.inserted, 1);
    assert_eq!(report.already_present, 1);
    assert_eq!(report.conflict_different_hash, 2);
    assert_eq!(report.skipped_not_ready, 3);
    assert_eq!(
        report.outcomes,
        vec![
            OfflineVersionPinOutcome::Inserted,
            OfflineVersionPinOutcome::AlreadyPresent,
            OfflineVersionPinOutcome::ConflictDifferentHash,
            OfflineVersionPinOutcome::SkippedNotReady,
            OfflineVersionPinOutcome::SkippedNotReady,
            OfflineVersionPinOutcome::SkippedNotReady,
            OfflineVersionPinOutcome::ConflictDifferentHash,
        ]
    );

    // Scope mismatch against persisted weft_publication_scope rejects with Conflict.
    let mut wrong_provider = ready_entry.clone();
    wrong_provider.scope.plugin_id = "other-provider".into();
    assert!(matches!(
        jobs.register_offline_version_pins(&[wrong_provider]).await,
        Err(JobError::Conflict)
    ));

    let mut wrong_workspace = ready_entry.clone();
    wrong_workspace.scope.space.workspace_id = "other-workspace".into();
    assert!(matches!(
        jobs.register_offline_version_pins(&[wrong_workspace]).await,
        Err(JobError::Conflict)
    ));

    let mut wrong_node = ready_entry.clone();
    wrong_node.scope.target_node = "other-node".into();
    assert!(matches!(
        jobs.register_offline_version_pins(&[wrong_node]).await,
        Err(JobError::Conflict)
    ));

    // Mismatched explicit target_key rejects with Invalid.
    let mut bad_key = ready_entry.clone();
    bad_key.target_key = Some("0".repeat(64));
    assert!(matches!(
        jobs.register_offline_version_pins(&[bad_key]).await,
        Err(JobError::Invalid(_))
    ));

    // Seeded object is readable through publication_object and passes offline check.
    let stored = jobs
        .publication_object(&PublicationRef {
            namespace: scope.namespace.clone(),
            publication_scope: scope.publication_scope.clone(),
            target_key: ready_entry.target_key(),
        })
        .await
        .unwrap()
        .expect("seeded publication object");
    assert_eq!(stored.item_id, ready_id);
    assert_eq!(stored.source_version, "v1");
    assert_eq!(stored.file, Some(ready_file));
    fixture_store::check(h.store.connection()).await.unwrap();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seeded_version_pin_skips_media_download_and_isolates_versions_readiness_and_scopes() {
    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let scope_a = "account-a-scope";
    let scope_b = "account-b-scope";

    let v1_bytes = b"immutable v1 media payload already in CAS".to_vec();
    let v2_bytes = b"updated v2 media payload requiring re-download".to_vec();
    let unready_bytes = b"media payload without local Ready fact".to_vec();

    let (seeded_item_id, seeded_file) = h
        .seed_file_item(&space, "clip.mp4", &v1_bytes, true, true)
        .await;
    let (unready_item_id, unready_file) = h
        .seed_file_item(&space, "unready.mp4", &unready_bytes, false, true)
        .await;

    let report = jobs
        .register_offline_version_pins_verified(
            &h.cas,
            &[
                OfflineVersionPinEntry {
                    scope: OfflineVersionPinScope {
                        namespace: "test-app".into(),
                        publication_scope: scope_a.into(),
                        plugin_id: "test-provider".into(),
                        target_node: node.clone(),
                        space: space.clone(),
                    },
                    canonical_id: "media:100".into(),
                    target_key: None,
                    version_pin: "pin-v1".into(),
                    item_id: seeded_item_id.clone(),
                    file_hash: seeded_file.hash.clone(),
                    file_size: seeded_file.size,
                },
                OfflineVersionPinEntry {
                    scope: OfflineVersionPinScope {
                        namespace: "test-app".into(),
                        publication_scope: scope_a.into(),
                        plugin_id: "test-provider".into(),
                        target_node: node.clone(),
                        space: space.clone(),
                    },
                    canonical_id: "media:unready".into(),
                    target_key: None,
                    version_pin: "pin-u1".into(),
                    item_id: unready_item_id,
                    file_hash: unready_file.hash,
                    file_size: unready_file.size,
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(report.inserted, 1);
    assert_eq!(report.skipped_not_ready, 1);

    // (a) Seeded matching version pin in scope_a: discovery runs normally, ZERO media download!
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "root".into(),
            MockNode {
                target: dir_target("root", "Creator Root", "r1", Vec::new()),
                children: vec!["media:100".into()],
                payload: Vec::new(),
            },
        );
        state.nodes.insert(
            "media:100".into(),
            MockNode {
                target: file_target(
                    "media:100",
                    "clip.mp4",
                    "pin-v1",
                    v1_bytes.len() as u64,
                    br#"{"media":"100"}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: v1_bytes.clone(),
            },
        );
    }

    let req_hit = make_request(
        &node,
        &space,
        scope_a,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap_hit = h.run_job(&req_hit).await;
    assert_eq!(snap_hit.state, JobState::Completed);
    assert!(
        h.describe_calls.load(Ordering::SeqCst) >= 1,
        "target resolution must still run normally"
    );
    assert_eq!(
        h.discover_calls.load(Ordering::SeqCst),
        1,
        "discovery must still run normally"
    );
    assert_eq!(
        h.read_calls.load(Ordering::SeqCst),
        0,
        "matching seeded pin must open CAS reader directly with ZERO media downloads"
    );
    let (_, transfer_hit) = jobs.query_with_transfer(&req_hit.key).await.unwrap();
    assert_eq!(transfer_hit.bytes_done_total, 0);
    let hit_target = jobs
        .pending_projections(&req_hit.key, "", 16)
        .await
        .unwrap();
    assert_eq!(hit_target.len(), 1);
    let hit_receipt = hit_target[0].publication.as_ref().unwrap();
    assert_eq!(hit_receipt.effect, PublicationEffect::Unchanged);
    assert_eq!(hit_receipt.object.item_id, seeded_item_id);
    assert_eq!(hit_receipt.object.file, Some(seeded_file.clone()));
    jobs.mark_projected(&req_hit.key, &hit_target[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req_hit.key).await.unwrap();

    // (d) Cross-account / different-scope pin is strictly isolated:
    // running the exact same target + version in scope_b MUST download and create its own File!
    let req_other_scope = make_request(
        &node,
        &space,
        scope_b,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap_other = h.run_job(&req_other_scope).await;
    assert_eq!(snap_other.state, JobState::Completed);
    assert_eq!(
        h.read_calls.load(Ordering::SeqCst),
        1,
        "different publication_scope must not reuse another account's pin"
    );
    let other_targets = jobs
        .pending_projections(&req_other_scope.key, "", 16)
        .await
        .unwrap();
    assert_eq!(other_targets.len(), 1);
    let other_receipt = other_targets[0].publication.as_ref().unwrap();
    assert_eq!(other_receipt.effect, PublicationEffect::Created);
    assert_ne!(other_receipt.object.item_id, seeded_item_id);
    jobs.mark_projected(&req_other_scope.key, &other_targets[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req_other_scope.key).await.unwrap();

    // (c) Missing Ready status refuses skip and downloads fresh.
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.get_mut("root").unwrap().children = vec!["media:unready".into()];
        state.nodes.insert(
            "media:unready".into(),
            MockNode {
                target: file_target(
                    "media:unready",
                    "unready.mp4",
                    "pin-u1",
                    unready_bytes.len() as u64,
                    br#"{"media":"unready"}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: unready_bytes.clone(),
            },
        );
    }
    let req_unready = make_request(
        &node,
        &space,
        scope_a,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap_unready = h.run_job(&req_unready).await;
    assert_eq!(snap_unready.state, JobState::Completed);
    assert_eq!(
        h.read_calls.load(Ordering::SeqCst),
        2,
        "unready file must download instead of skipping"
    );
    let unready_targets = jobs
        .pending_projections(&req_unready.key, "", 16)
        .await
        .unwrap();
    jobs.mark_projected(&req_unready.key, &unready_targets[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req_unready.key).await.unwrap();

    // (b) Changed version pin ("pin-v1" -> "pin-v2") triggers real re-download and updates item!
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.get_mut("root").unwrap().children = vec!["media:100".into()];
        state.nodes.insert(
            "media:100".into(),
            MockNode {
                target: file_target(
                    "media:100",
                    "clip.mp4",
                    "pin-v2",
                    v2_bytes.len() as u64,
                    br#"{"media":"100","rev":2}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: v2_bytes.clone(),
            },
        );
    }
    let req_updated = make_request(
        &node,
        &space,
        scope_a,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap_updated = h.run_job(&req_updated).await;
    assert_eq!(snap_updated.state, JobState::Completed);
    assert_eq!(
        h.read_calls.load(Ordering::SeqCst),
        3,
        "changed version pin must trigger real re-download"
    );
    let updated_targets = jobs
        .pending_projections(&req_updated.key, "", 16)
        .await
        .unwrap();
    assert_eq!(updated_targets.len(), 1);
    let updated_receipt = updated_targets[0].publication.as_ref().unwrap();
    assert_eq!(updated_receipt.effect, PublicationEffect::Updated);
    assert_eq!(updated_receipt.object.item_id, seeded_item_id);
    assert_eq!(updated_receipt.object.revision, 2);
    assert_eq!(updated_receipt.object.source_version, "pin-v2");
    assert_eq!(
        updated_receipt
            .object
            .file
            .as_ref()
            .map(|f| f.hash.as_str()),
        Some(blake3::hash(&v2_bytes).to_hex().as_str())
    );
    jobs.mark_projected(&req_updated.key, &updated_targets[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req_updated.key).await.unwrap();

    // Also verify missing Ready status on a previously seeded object refuses skip!
    let v3_bytes = b"v3 bytes when ready fact was removed".to_vec();
    let (seeded_then_unready_id, seeded_then_unready_file) = h
        .seed_file_item(&space, "flaky.mp4", &v3_bytes, true, true)
        .await;
    let seed_flaky = jobs
        .register_offline_version_pins_verified(
            &h.cas,
            &[OfflineVersionPinEntry {
                scope: OfflineVersionPinScope {
                    namespace: "test-app".into(),
                    publication_scope: scope_a.into(),
                    plugin_id: "test-provider".into(),
                    target_node: node.clone(),
                    space: space.clone(),
                },
                canonical_id: "media:flaky".into(),
                target_key: None,
                version_pin: "pin-f1".into(),
                item_id: seeded_then_unready_id.clone(),
                file_hash: seeded_then_unready_file.hash.clone(),
                file_size: seeded_then_unready_file.size,
            }],
        )
        .await
        .unwrap();
    assert_eq!(seed_flaky.inserted, 1);
    // Mark local file fact as non-Ready (Missing) after seeding.
    h.store
        .item_record_file_fact(
            &space,
            &seeded_then_unready_id,
            &LocalFileFact {
                hash: seeded_then_unready_file.hash.clone(),
                size: seeded_then_unready_file.size,
                status: LocalFileStatus::Missing,
                verified_bytes: 0,
            },
            false,
        )
        .await
        .unwrap();
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.get_mut("root").unwrap().children = vec!["media:flaky".into()];
        state.nodes.insert(
            "media:flaky".into(),
            MockNode {
                target: file_target(
                    "media:flaky",
                    "flaky.mp4",
                    "pin-f1",
                    v3_bytes.len() as u64,
                    br#"{"media":"flaky"}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: v3_bytes.clone(),
            },
        );
    }
    let req_flaky = make_request(
        &node,
        &space,
        scope_a,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap_flaky = h.run_job(&req_flaky).await;
    assert_eq!(snap_flaky.state, JobState::Completed);
    assert_eq!(
        h.read_calls.load(Ordering::SeqCst),
        4,
        "missing Ready status after seeding must refuse skip and download"
    );
    let flaky_targets = jobs
        .pending_projections(&req_flaky.key, "", 16)
        .await
        .unwrap();
    jobs.mark_projected(&req_flaky.key, &flaky_targets[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req_flaky.key).await.unwrap();

    // Direct JobStore publish of a zero-media work with no runtime also passes offline check.
    let direct_req = make_request(&node, &space, "scope-direct-zero", "direct-work", None);
    jobs.submit(direct_req.clone()).await.unwrap();
    let claim = jobs
        .claim(&direct_req.key, &node, "direct-worker", 10_000)
        .await
        .unwrap();
    let direct_root = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "direct-work".into(),
                name: "Direct Work".into(),
                version: "v1".into(),
                size: None,
                directory: true,
                public_metadata: br#"{"work":"direct"}"#.to_vec(),
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &direct_root.key)
        .await
        .unwrap();
    jobs.prepare(&claim, &direct_root.key, None).await.unwrap();
    publish_job_target(&h.store, &claim, &direct_root.key)
        .await
        .unwrap();
    jobs.record_page(&claim, &direct_root.key, &[], DiscoveryPage::default())
        .await
        .unwrap();
    jobs.complete(&claim).await.unwrap();
    let direct_pending = jobs
        .pending_projections(&direct_req.key, "", 16)
        .await
        .unwrap();
    assert_eq!(direct_pending.len(), 1);
    jobs.mark_projected(&direct_req.key, &direct_root.key)
        .await
        .unwrap();
    jobs.compact_completed(&direct_req.key).await.unwrap();

    fixture_store::check(h.store.connection()).await.unwrap();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_version_pin_rejects_file_aliasing_enforces_scope_before_classification_and_propagates_rebuild_required()
 {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use weft_storage::items::ItemError;

    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs().clone();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let other_space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let scope_a = OfflineVersionPinScope {
        namespace: "test-app".into(),
        publication_scope: "scope-a".into(),
        plugin_id: "test-provider".into(),
        target_node: node.clone(),
        space: space.clone(),
    };
    let scope_b_same_space = OfflineVersionPinScope {
        namespace: "test-app".into(),
        publication_scope: "scope-b".into(),
        plugin_id: "test-provider".into(),
        target_node: node.clone(),
        space: space.clone(),
    };
    let scope_z_other_space = OfflineVersionPinScope {
        namespace: "z-ns".into(),
        publication_scope: "scope-z".into(),
        plugin_id: "test-provider".into(),
        target_node: node.clone(),
        space: other_space.clone(),
    };

    let (item1_id, item1_file) = h
        .seed_file_item(&space, "one.bin", b"mutable file one", true, true)
        .await;
    let (item2_id, item2_file) = h
        .seed_file_item(&space, "two.bin", b"mutable file two", true, true)
        .await;
    let (other_item_id, other_item_file) = h
        .seed_file_item(
            &other_space,
            "other.bin",
            b"other workspace file",
            true,
            true,
        )
        .await;

    // Bind target:first -> item1 in scope_a.
    let first_entry = OfflineVersionPinEntry {
        scope: scope_a.clone(),
        canonical_id: "target:first".into(),
        target_key: None,
        version_pin: "v1".into(),
        item_id: item1_id.clone(),
        file_hash: item1_file.hash.clone(),
        file_size: item1_file.size,
    };
    let r1 = jobs
        .register_offline_version_pins_verified(&h.cas, std::slice::from_ref(&first_entry))
        .await
        .unwrap();
    assert_eq!(r1.inserted, 1);

    // Exact replay succeeds as AlreadyPresent.
    let replay = jobs
        .register_offline_version_pins_verified(&h.cas, std::slice::from_ref(&first_entry))
        .await
        .unwrap();
    assert_eq!(replay.already_present, 1);

    // P1 #1a: second canonical target in the SAME scope targeting the SAME mutable File is rejected.
    let alias_same_scope = OfflineVersionPinEntry {
        canonical_id: "target:second".into(),
        ..first_entry.clone()
    };
    assert!(matches!(
        jobs.register_offline_version_pins_verified(&h.cas, &[alias_same_scope])
            .await,
        Err(JobError::Conflict)
    ));
    assert!(
        jobs.publication_object(&PublicationRef {
            namespace: scope_a.namespace.clone(),
            publication_scope: scope_a.publication_scope.clone(),
            target_key: blake3::hash(b"target:second").to_hex().to_string(),
        })
        .await
        .unwrap()
        .is_none()
    );

    // P1 #1b: another scope in the SAME space targeting the SAME mutable File is rejected.
    let alias_other_scope = OfflineVersionPinEntry {
        scope: scope_b_same_space.clone(),
        ..first_entry.clone()
    };
    assert!(matches!(
        jobs.register_offline_version_pins_verified(&h.cas, &[alias_other_scope])
            .await,
        Err(JobError::Conflict)
    ));

    // P1 #1c: intra-batch aliasing onto item2 rolls back atomically.
    let batch_alias_1 = OfflineVersionPinEntry {
        scope: scope_a.clone(),
        canonical_id: "target:x".into(),
        target_key: None,
        version_pin: "v1".into(),
        item_id: item2_id.clone(),
        file_hash: item2_file.hash.clone(),
        file_size: item2_file.size,
    };
    let batch_alias_2 = OfflineVersionPinEntry {
        canonical_id: "target:y".into(),
        ..batch_alias_1.clone()
    };
    assert!(matches!(
        jobs.register_offline_version_pins_verified(&h.cas, &[batch_alias_1, batch_alias_2])
            .await,
        Err(JobError::Conflict)
    ));
    assert!(
        jobs.publication_object(&PublicationRef {
            namespace: scope_a.namespace.clone(),
            publication_scope: scope_a.publication_scope.clone(),
            target_key: blake3::hash(b"target:x").to_hex().to_string(),
        })
        .await
        .unwrap()
        .is_none()
    );

    // P1 #2: multi-scope batch supplied in reverse canonical order locks in sorted order cleanly,
    // and mismatched workspace on an existing scope fails Conflict BEFORE classifying the object.
    let multi_z = OfflineVersionPinEntry {
        scope: scope_z_other_space.clone(),
        canonical_id: "target:z".into(),
        target_key: None,
        version_pin: "vz".into(),
        item_id: other_item_id,
        file_hash: other_item_file.hash,
        file_size: other_item_file.size,
    };
    let multi_a = OfflineVersionPinEntry {
        scope: scope_a.clone(),
        canonical_id: "target:a2".into(),
        target_key: None,
        version_pin: "va2".into(),
        item_id: item2_id.clone(),
        file_hash: item2_file.hash.clone(),
        file_size: item2_file.size,
    };
    let multi_report = jobs
        .register_offline_version_pins_verified(&h.cas, &[multi_z, multi_a])
        .await
        .unwrap();
    assert_eq!(multi_report.inserted, 2);

    let wrong_workspace_for_existing_target = OfflineVersionPinEntry {
        scope: OfflineVersionPinScope {
            space: other_space.clone(),
            ..scope_a.clone()
        },
        ..first_entry.clone()
    };
    assert!(matches!(
        jobs.register_offline_version_pins_verified(&h.cas, &[wrong_workspace_for_existing_target])
            .await,
        Err(JobError::Conflict)
    ));

    // P1 #6: a space fenced with rebuild_required propagates JobError::Item(RebuildRequired)
    // before reading the File, and succeeds once item_rebuild clears the fence.
    let (item3_id, item3_file) = h
        .seed_file_item(&space, "three.bin", b"after rebuild file", true, true)
        .await;
    h.store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_item_space"))
                .value(Alias::new("rebuild_required"), true)
                .and_where(Expr::col(Alias::new("app_id")).eq(&space.app_id))
                .and_where(Expr::col(Alias::new("workspace_id")).eq(&space.workspace_id)),
        )
        .await
        .unwrap();

    let fenced_entry = OfflineVersionPinEntry {
        scope: scope_a.clone(),
        canonical_id: "target:fenced".into(),
        target_key: None,
        version_pin: "v1".into(),
        item_id: item3_id,
        file_hash: item3_file.hash,
        file_size: item3_file.size,
    };
    assert!(matches!(
        jobs.register_offline_version_pins(std::slice::from_ref(&fenced_entry))
            .await,
        Err(JobError::Item(ItemError::RebuildRequired))
    ));
    assert!(matches!(
        jobs.register_offline_version_pins_verified(&h.cas, std::slice::from_ref(&fenced_entry))
            .await,
        Err(JobError::Item(ItemError::RebuildRequired))
    ));

    h.store.item_rebuild(&space).await.unwrap();
    let unfenced = jobs
        .register_offline_version_pins_verified(&h.cas, &[fenced_entry])
        .await
        .unwrap();
    assert_eq!(unfenced.inserted, 1);

    fixture_store::check(h.store.connection()).await.unwrap();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_incremental_zero_media_projection_blocks_compaction_and_incremental_accepts_checkpoints()
 {
    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs().clone();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };

    // P1 #3: non-incremental job (incremental: None) containing a zero-media work AND a plain file.
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "root".into(),
            MockNode {
                target: dir_target("root", "Root", "r1", Vec::new()),
                children: vec!["work:meta".into(), "file:plain".into(), "dir:empty".into()],
                payload: Vec::new(),
            },
        );
        state.nodes.insert(
            "work:meta".into(),
            MockNode {
                target: dir_target(
                    "work:meta",
                    "Zero Media Work",
                    "w1",
                    br#"{"kind":"pure-work"}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: Vec::new(),
            },
        );
        state.nodes.insert(
            "file:plain".into(),
            MockNode {
                target: file_target("file:plain", "plain.bin", "f1", 5, Vec::new()),
                children: Vec::new(),
                payload: b"hello".to_vec(),
            },
        );
        state.nodes.insert(
            "dir:empty".into(),
            MockNode {
                target: dir_target("dir:empty", "Empty Folder", "d1", Vec::new()),
                children: Vec::new(),
                payload: Vec::new(),
            },
        );
    }

    let non_inc_req = make_request(&node, &space, "scope-non-inc", "root", None);
    let snap = h.run_job(&non_inc_req).await;
    assert_eq!(snap.state, JobState::Completed);

    // Compaction MUST refuse while the zero-media metadata work is unprojected even for incremental: None!
    assert!(matches!(
        jobs.compact_completed(&non_inc_req.key).await,
        Err(JobError::Invalid(_))
    ));

    // Acknowledge ONLY the zero-media work (leaving file:plain unprojected) -> compaction succeeds,
    // preserving existing non-incremental file behavior while protecting zero-media metadata projections.
    let work_key = blake3::hash(b"work:meta").to_hex().to_string();
    jobs.mark_projected(&non_inc_req.key, &work_key)
        .await
        .unwrap();
    jobs.compact_completed(&non_inc_req.key).await.unwrap();

    // P1 #4: incremental discovery accepts TargetCheckpoint on zero-media metadata works
    // and rejects TargetCheckpoint on plain empty-metadata directories.
    let inc_req = make_request(
        &node,
        &space,
        "scope-inc-ckpt",
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    jobs.submit(inc_req.clone()).await.unwrap();
    let claim = jobs
        .claim(&inc_req.key, &node, "ckpt-worker", 10_000)
        .await
        .unwrap();
    let root_target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "root".into(),
                name: "Root".into(),
                version: "r1".into(),
                size: None,
                directory: true,
                public_metadata: Vec::new(),
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &root_target.key)
        .await
        .unwrap();
    jobs.prepare(&claim, &root_target.key, None).await.unwrap();
    publish_job_target(&h.store, &claim, &root_target.key)
        .await
        .unwrap();

    let zero_work = SourceTarget {
        id: "work:ckpt".into(),
        name: "Checkpoint Work".into(),
        version: "v1".into(),
        size: None,
        directory: true,
        public_metadata: br#"{"work":"with-checkpoint"}"#.to_vec(),
    };
    let plain_dir = SourceTarget {
        id: "dir:plain".into(),
        name: "Plain Dir".into(),
        version: "v1".into(),
        size: None,
        directory: true,
        public_metadata: Vec::new(),
    };

    // Checkpoint on plain empty-metadata directory MUST be rejected.
    let bad_ckpt = [TargetCheckpoint {
        target_id: "dir:plain".into(),
        position: 1,
        checkpoint: b"cursor-1".to_vec(),
        ..Default::default()
    }];
    assert!(matches!(
        jobs.record_page(
            &claim,
            &root_target.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                targets: &[zero_work.clone(), plain_dir.clone()],
                checkpoints: &bad_ckpt,
                candidate_checkpoint: b"cursor-final",
                confirmed_skips: 0,
                skip_counts: &[],
            },
        )
        .await,
        Err(JobError::Invalid(_))
    ));

    // Checkpoint on zero-media work MUST be accepted and persisted.
    let good_ckpt = [TargetCheckpoint {
        target_id: "work:ckpt".into(),
        position: 1,
        checkpoint: b"cursor-1".to_vec(),
        ..Default::default()
    }];
    let discovered = jobs
        .record_page(
            &claim,
            &root_target.key,
            &[],
            DiscoveryPage {
                next_cursor: &[],
                targets: &[zero_work.clone(), plain_dir],
                checkpoints: &good_ckpt,
                candidate_checkpoint: b"cursor-final",
                confirmed_skips: 0,
                skip_counts: &[],
            },
        )
        .await
        .unwrap();
    let stored_work = discovered
        .iter()
        .find(|t| t.source.id == "work:ckpt")
        .unwrap();
    let ckpt = stored_work.checkpoint_before.as_ref().unwrap();
    assert_eq!(ckpt.position, 1);
    assert_eq!(ckpt.checkpoint, b"cursor-1");

    jobs.pause(&claim).await.unwrap();
    fixture_store::check(h.store.connection()).await.unwrap();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn republish_preserves_downstream_semantic_types_on_file_and_detects_owned_type_removal() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use weft_storage::items::DIRECTORY_TYPE;

    let h = RuntimeHarness::open().await;
    let jobs = h.runtime.jobs().clone();
    let node = h.store.identity().await.unwrap();
    let space = ItemSpaceKey {
        app_id: "test-app".into(),
        workspace_id: uuid::Uuid::now_v7().to_string(),
    };
    let scope = "scope-file-types";

    // Publish a File (v1) via runtime.
    let payload_v1 = b"initial published file payload".to_vec();
    let payload_v2 = b"updated published file payload v2".to_vec();
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "root".into(),
            MockNode {
                target: dir_target("root", "Root", "r1", Vec::new()),
                children: vec!["media:1".into()],
                payload: Vec::new(),
            },
        );
        state.nodes.insert(
            "media:1".into(),
            MockNode {
                target: file_target(
                    "media:1",
                    "clip.bin",
                    "v1",
                    payload_v1.len() as u64,
                    br#"{"media":1}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: payload_v1.clone(),
            },
        );
    }

    let req1 = make_request(
        &node,
        &space,
        scope,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap1 = h.run_job(&req1).await;
    assert_eq!(snap1.state, JobState::Completed);
    let pending1 = jobs.pending_projections(&req1.key, "", 16).await.unwrap();
    assert_eq!(pending1.len(), 1);
    let item_id = pending1[0]
        .publication
        .as_ref()
        .unwrap()
        .object
        .item_id
        .clone();
    jobs.mark_projected(&req1.key, &pending1[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req1.key).await.unwrap();

    // Downstream product adds semantic catalog types to the published File item.
    h.store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[
                ItemMutation::AddType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "product:catalog".into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "product:file".into(),
                },
            ],
        )
        .await
        .unwrap();

    // Re-publish updated version v2 -> MUST succeed and preserve downstream semantic types!
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "media:1".into(),
            MockNode {
                target: file_target(
                    "media:1",
                    "clip.bin",
                    "v2",
                    payload_v2.len() as u64,
                    br#"{"media":1,"rev":2}"#.to_vec(),
                ),
                children: Vec::new(),
                payload: payload_v2.clone(),
            },
        );
    }
    let req2 = make_request(
        &node,
        &space,
        scope,
        "root",
        Some(IncrementalDiscovery::Initial),
    );
    let snap2 = h.run_job(&req2).await;
    assert_eq!(snap2.state, JobState::Completed);
    let pending2 = jobs.pending_projections(&req2.key, "", 16).await.unwrap();
    assert_eq!(pending2.len(), 1);
    let receipt2 = pending2[0].publication.as_ref().unwrap();
    assert_eq!(receipt2.effect, PublicationEffect::Updated);
    assert_eq!(receipt2.object.item_id, item_id);
    assert_eq!(receipt2.object.revision, 2);
    jobs.mark_projected(&req2.key, &pending2[0].key)
        .await
        .unwrap();
    jobs.compact_completed(&req2.key).await.unwrap();

    let live_after = h.store.item_get(&space, &item_id).await.unwrap().unwrap();
    assert!(
        live_after
            .summary
            .types
            .iter()
            .any(|t| t == "product:catalog")
    );
    assert!(live_after.summary.types.iter().any(|t| t == "product:file"));

    // Adding DIRECTORY_TYPE to a File MUST still be rejected as Conflict on re-publish.
    h.store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::AddType {
                item: ItemRef::Id(item_id.clone()),
                type_id: DIRECTORY_TYPE.into(),
            }],
        )
        .await
        .unwrap();
    let payload_v3 = b"v3 payload".to_vec();
    {
        let mut state = h.state.lock().unwrap();
        state.nodes.insert(
            "media:1".into(),
            MockNode {
                target: file_target(
                    "media:1",
                    "clip.bin",
                    "v3",
                    payload_v3.len() as u64,
                    Vec::new(),
                ),
                children: Vec::new(),
                payload: payload_v3.clone(),
            },
        );
    }
    let req_dir_conflict = make_request(&node, &space, scope, "root", None);
    assert!(matches!(
        h.run_job_result(&req_dir_conflict).await,
        Err(weft_ingest::Error::Job(JobError::Conflict))
    ));
    assert_eq!(
        jobs.query(&req_dir_conflict.key).await.unwrap().state(),
        JobState::Failed
    );

    // Remove DIRECTORY_TYPE and add an ingest-owned type into the persisted baseline,
    // then remove that owned type from the live Item -> must also fail with Conflict!
    h.store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[
                ItemMutation::RemoveType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: DIRECTORY_TYPE.into(),
                },
                ItemMutation::AddType {
                    item: ItemRef::Id(item_id.clone()),
                    type_id: "ingest:owned".into(),
                },
            ],
        )
        .await
        .unwrap();
    let mut baseline_with_owned = h.store.item_get(&space, &item_id).await.unwrap().unwrap();
    baseline_with_owned
        .summary
        .types
        .retain(|t| t == "ingest:owned");
    baseline_with_owned
        .properties
        .retain(|k, _| k == "weft:ingest:first_published_at_ms");
    let media_key = blake3::hash(b"media:1").to_hex().to_string();
    h.store
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("weft_publication_object"))
                .value(
                    Alias::new("baseline"),
                    serde_json::to_vec(&baseline_with_owned).unwrap(),
                )
                .and_where(Expr::col(Alias::new("namespace")).eq("test-app"))
                .and_where(Expr::col(Alias::new("publication_scope")).eq(scope))
                .and_where(Expr::col(Alias::new("target_key")).eq(&media_key)),
        )
        .await
        .unwrap();

    // Removing the ingest-owned type from the live Item causes Conflict.
    h.store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::RemoveType {
                item: ItemRef::Id(item_id.clone()),
                type_id: "ingest:owned".into(),
            }],
        )
        .await
        .unwrap();
    let req_owned_removed = make_request(&node, &space, scope, "root", None);
    assert!(matches!(
        h.run_job_result(&req_owned_removed).await,
        Err(weft_ingest::Error::Job(JobError::Conflict))
    ));
    assert_eq!(
        jobs.query(&req_owned_removed.key).await.unwrap().state(),
        JobState::Failed
    );

    // Restoring the ingest-owned type (while keeping downstream types) lets v3 succeed!
    h.store
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::AddType {
                item: ItemRef::Id(item_id.clone()),
                type_id: "ingest:owned".into(),
            }],
        )
        .await
        .unwrap();
    let req_v3_ok = make_request(&node, &space, scope, "root", None);
    let snap_v3_ok = h.run_job(&req_v3_ok).await;
    assert_eq!(snap_v3_ok.state, JobState::Completed);

    fixture_store::check(h.store.connection()).await.unwrap();
    h.close_with_failed(true).await;
}
