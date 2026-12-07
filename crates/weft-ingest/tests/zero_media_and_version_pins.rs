#![cfg(unix)]

#[path = "support/store.rs"]
mod fixture_store;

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
        let (entry, targets) = if request.describe_only {
            self.describe_calls.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let entry = state
                .nodes
                .get(&request.target)
                .map(|node| node.target.clone())
                .ok_or_else(|| ConnectError::not_found("target not found"))?;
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
                    .map(|id| state.nodes[id].target.clone())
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
                r#final: true,
                sequence: 1,
                ..Default::default()
            };
        }))
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        let payload = {
            let state = self.state.lock().unwrap();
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

    async fn run_job(&self, request: &SubmitJob) -> weft_ingest::JobSnapshot {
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
        .unwrap()
    }

    async fn close(self) {
        self.runtime.close().await.unwrap();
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
