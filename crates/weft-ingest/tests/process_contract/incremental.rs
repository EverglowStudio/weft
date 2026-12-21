use super::support::{Harness, SIZE, WAIT, bytes, fixture_store};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{
    Config, IncrementalDiscovery, IngestRuntime, JobKey, JobRecord, JobSnapshot, JobState,
    JobStore, SubmitJob,
    jobs::{JobError, PublicationEffect, TargetExclusion},
};
use weft_plugin_host::{Endpoint, Executable, Host, PluginHandle, Registration};

const FILE_BYTES: u64 = 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_absent_pin_reuses_a_competing_publication_before_describe_or_read() {
    use weft_ingest::jobs::SourceTarget;
    use weft_storage::items::{DIRECTORY_TYPE, ItemContentKind, ItemMutation};
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let jobs = h.runtime.jobs();
    let winner = h.request("a").await;
    let parent = h
        .store
        .item_mutate(
            &winner.space,
            "make-parent",
            None,
            &[ItemMutation::Create {
                temp_id: "parent".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Another parent".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["parent"]
        .clone();
    let mut paused = winner.clone();
    paused.key.command_id = uuid::Uuid::now_v7().to_string();
    paused.parent_item_id = Some(parent.clone());
    paused.name = "clip.bin".into();
    jobs.submit(paused.clone()).await.unwrap();
    let claim = jobs
        .claim(&paused.key, &paused.target_node, "interrupted", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(
            &claim,
            SourceTarget {
                id: "a".into(),
                name: "a".into(),
                version: "v1".into(),
                directory: false,
                size: Some(SIZE),
                public_metadata: b"public".to_vec(),
            },
        )
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    let stage = format!("{}.part", uuid::Uuid::now_v7());
    jobs.start_staging(&claim, &target.key, &stage)
        .await
        .unwrap();
    let part = h.root.path().join("staging").join(&stage);
    std::fs::write(&part, bytes(0, 7)).unwrap();
    jobs.progress(&claim, &target.key, &stage, 7).await.unwrap();
    jobs.pause(&claim).await.unwrap();
    let calls = || {
        let log = std::fs::read_to_string(&h.marker).unwrap();
        (
            log.lines().filter(|v| *v == "resolve").count(),
            log.lines().filter(|v| *v == "read").count(),
        )
    };
    run(&h.runtime, &h.plugin, &winner).await;
    let original = jobs
        .target(&winner.key, &target.key)
        .await
        .unwrap()
        .publication
        .unwrap();
    let before = calls();
    assert!(before.0 > 0 && before.1 > 0);
    run(&h.runtime, &h.plugin, &paused).await;
    assert_eq!(calls(), before);
    assert!(!part.exists());
    let reused = jobs.target(&paused.key, &target.key).await.unwrap();
    assert_eq!(reused.source.public_metadata, b"public");
    assert_eq!((reused.stage_name, reused.staged_bytes), (None, 0));
    assert_eq!(reused.parent_item_id, Some(parent));
    assert!(reused.edge_id.is_some());
    let receipt = reused.publication.unwrap();
    assert_eq!(receipt.effect, PublicationEffect::Unchanged);
    assert_eq!(receipt.object, original.object);
    assert!(receipt.item_receipt.is_some());
    assert_eq!(
        jobs.query_with_transfer(&paused.key)
            .await
            .unwrap()
            .1
            .bytes_done_total,
        7
    );
    // A new job sees the published object and a more specific provider name.
    // Reuse the actual Ready manifest without rewriting the user's directory.
    let mut refined = paused.clone();
    refined.key.command_id = uuid::Uuid::now_v7().to_string();
    refined.name = "clip.mp4".into();
    let id = &original.object.item_id;
    let state = h.store.item_state(&paused.space).await.unwrap();
    let entries = h
        .store
        .item_parents(&paused.space, id, "", 10)
        .await
        .unwrap();
    assert_eq!(entries.entries[0].edge.as_ref().unwrap().name, "clip.bin");
    let item = h.store.item_get(&paused.space, id).await.unwrap().unwrap();
    assert_eq!(
        run(&h.runtime, &h.plugin, &refined).await.state,
        JobState::Completed
    );
    let second = jobs.target(&refined.key, &target.key).await.unwrap();
    assert_eq!(second.name, refined.name);
    assert_eq!(second.edge_id, reused.edge_id);
    assert_eq!((second.stage_name, second.staged_bytes), (None, 0));
    assert_eq!(
        jobs.query_with_transfer(&refined.key)
            .await
            .unwrap()
            .1
            .bytes_done_total,
        0
    );
    assert_eq!(calls().1, before.1);
    let receipt = second.publication.unwrap();
    assert_eq!(receipt.effect, PublicationEffect::Unchanged);
    assert_eq!(receipt.object, original.object);
    assert_eq!(
        receipt.first_published_at_ms,
        original.first_published_at_ms
    );
    assert!(receipt.item_receipt.is_none() && receipt.replaced_at_ms.is_none());
    assert_eq!(h.store.item_state(&paused.space).await.unwrap(), state);
    assert_eq!(
        h.store.item_get(&paused.space, id).await.unwrap(),
        Some(item)
    );
    assert_eq!(
        h.store
            .item_parents(&paused.space, id, "", 10)
            .await
            .unwrap(),
        entries
    );
    let mut isolated = winner.clone();
    isolated.publication_scope = uuid::Uuid::now_v7().to_string();
    isolated.key.command_id = uuid::Uuid::now_v7().to_string();
    run(&h.runtime, &h.plugin, &isolated).await;
    assert_eq!(calls().1, before.1 + 1);
    fixture_store::check(h.store.connection()).await.unwrap();
    h.close(false).await;
}

async fn run(runtime: &IngestRuntime, plugin: &PluginHandle, request: &SubmitJob) -> JobSnapshot {
    runtime.submit(request.clone()).await.unwrap();
    tokio::time::timeout(
        WAIT,
        runtime
            .start(&request.key, plugin.clone(), vec![])
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap()
}

fn next(request: &SubmitJob, bounds: IncrementalDiscovery) -> SubmitJob {
    let mut next = request.clone();
    next.key.command_id = uuid::Uuid::now_v7().to_string();
    next.incremental = Some(bounds);
    next
}

async fn run_with_exclusion(
    h: &Harness,
    request: &SubmitJob,
    case: &'static str,
    policy: TargetExclusion,
) -> weft_ingest::Result<JobSnapshot> {
    h.runtime.submit(request.clone()).await.unwrap();
    std::fs::write(&h.marker, []).unwrap();
    let run = h
        .runtime
        .start_resumable(
            &request.key,
            h.plugin.clone(),
            Arc::new(move |_, _| Box::pin(async move { Ok(case.as_bytes().to_vec()) })),
            policy,
        )
        .await
        .unwrap();
    tokio::time::timeout(WAIT, run.wait()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolved_file_checks_the_published_owner_before_ready_or_read() {
    let h = Harness::open("resolve-owner", WAIT, SIZE * 4).await;
    let jobs = h.runtime.jobs();
    let seed = h.request("root").await;
    run(&h.runtime, &h.plugin, &seed).await;
    let key = blake3::hash(b"a").to_hex().to_string();
    let original = jobs.target(&seed.key, &key).await.unwrap();
    assert_eq!(original.source.public_metadata, b"owner");
    let object = original.publication.unwrap().object;
    // The fixture scope is the original command ID. Compare the durable source
    // of each candidate with the published source on the policy transaction.
    assert_eq!(seed.publication_scope, seed.key.command_id);
    let policy = TargetExclusion {
        identity: |_, source| Ok(Some(source.key())),
        excluded: |tx, request, key| {
            Box::pin(async move {
                let seed = JobKey {
                    namespace: request.key.namespace.clone(),
                    command_id: request.publication_scope.clone(),
                };
                let prior = JobStore::target_connection(tx, &seed, key).await?;
                let current = JobStore::target_connection(tx, &request.key, key).await?;
                if current.source.public_metadata != prior.source.public_metadata {
                    return Err(JobError::Conflict);
                }
                Ok(None)
            })
        },
        reuse: None,
        before_publish: None,
    };

    // A missing identity arrives with a new version, so it would require Read.
    // The other cases have a Ready hit and must still pass the owner check.
    for case in ["same", "other", "missing", "invalid"] {
        let request = next(&seed, IncrementalDiscovery::Initial);
        let result = run_with_exclusion(&h, &request, case, policy).await;
        let target = jobs.target(&request.key, &key).await.unwrap();
        if case == "same" {
            assert_eq!(result.unwrap().published_files, 1);
            assert_eq!(target.source.public_metadata, b"owner");
            let receipt = target.publication.unwrap();
            assert_eq!(receipt.effect, PublicationEffect::Unchanged);
            assert_eq!(receipt.object, object);
        } else {
            assert!(matches!(
                result,
                Err(weft_ingest::Error::Job(JobError::Conflict))
            ));
            assert!(target.intent.is_none() && target.publication.is_none());
            assert!(!target.excluded);
        }
        assert!(!target.source.version.is_empty());
        assert!(target.stage_name.is_none());
        assert_eq!(
            std::fs::read_to_string(&h.marker).unwrap(),
            "resolve\nresolve\nrelease\n"
        );
    }
    assert_eq!(
        jobs.publication_object(&object.reference).await.unwrap(),
        Some(object.clone())
    );

    let updated = next(&seed, IncrementalDiscovery::Initial);
    run_with_exclusion(&h, &updated, "updated", policy)
        .await
        .unwrap();
    let target = jobs.target(&updated.key, &key).await.unwrap();
    assert_eq!(target.source.public_metadata, b"owner");
    let receipt = target.publication.unwrap();
    assert_eq!(receipt.effect, PublicationEffect::Updated);
    assert_eq!(receipt.object.item_id, object.item_id);
    assert_eq!(receipt.object.source_version, "v2");
    assert_eq!(target.high_water_bytes, SIZE);
    assert!(
        std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .any(|event| event == "read")
    );
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unresolved_file_keeps_id_suppression_before_read_and_known_files_skip_describe() {
    let h = Harness::open("resolve-owner", WAIT, SIZE * 4).await;
    let policy = TargetExclusion {
        identity: |_, source| Ok(Some(source.id.clone())),
        excluded: |_, _, id| {
            Box::pin(
                async move { Ok((id == "a").then_some(weft_plugin_sdk::SkipReason::Suppressed)) },
            )
        },
        reuse: None,
        before_publish: None,
    };
    for case in ["missing", "pinned", "public"] {
        let request = next(&h.request("root").await, IncrementalDiscovery::Initial);
        let job = run_with_exclusion(&h, &request, case, policy)
            .await
            .unwrap();
        assert_eq!((job.confirmed_skips, job.published_files), (1, 0));
        let key = blake3::hash(b"a").to_hex().to_string();
        let target = h.runtime.jobs().target(&request.key, &key).await.unwrap();
        assert!(target.excluded && target.stage_name.is_none() && target.intent.is_none());
        assert!(target.publication.is_none());
        let events = std::fs::read_to_string(&h.marker).unwrap();
        if case == "missing" {
            assert_eq!(target.source.version, "v2");
            assert_eq!(events, "resolve\nresolve\nrelease\n");
        } else {
            assert_eq!(events, "resolve\n");
        }
    }
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "runs the separately built incremental protocol fixture and SIGKILLs its worker"]
async fn published_files_survive_sigkill_and_repeated_incremental_discovery() {
    verify_recovery(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable PostgreSQL database and the incremental protocol fixture"]
async fn postgres_published_files_survive_sigkill_and_repeated_incremental_discovery() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    fixture_store::migrate(&url).await.unwrap();
    verify_recovery(Some(url)).await;
}

async fn verify_recovery(url: Option<String>) {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url = url.unwrap_or_else(|| format!("sqlite:{}", root.path().join("state.db").display()));
    let socket = root.path().join("provider.sock");
    let gate = root.path().join("page.sock");
    let signal = tokio::net::UnixDatagram::bind(&gate).unwrap();
    let marker = root.path().join("reads");
    let binary = std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap();
    let settings = [
        ("WEFT_FIXTURE_MODE", "incremental"),
        ("WEFT_FIXTURE_RECORDS", "6"),
        ("WEFT_FIXTURE_PAGE_SIZE", "2"),
        ("WEFT_FIXTURE_FILE_BYTES", "1024"),
    ];
    let mut provider = tokio::process::Command::new(&binary)
        .envs(settings)
        .env(
            "WEFT_PLUGIN_PROTOCOL_VERSION",
            weft_plugin_sdk::PROTOCOL_VERSION.to_string(),
        )
        .env("WEFT_PLUGIN_SOCKET", &socket)
        .env("WEFT_FIXTURE_PAUSE_SOCKET", &gate)
        .env("WEFT_FIXTURE_PAUSE_CURSOR", "3")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut worker = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ingest_worker_child", "--ignored", "--nocapture"])
        .env("INGEST_WORKER_ROOT", root.path())
        .env("INGEST_WORKER_DATABASE_URL", &url)
        .env("INGEST_CATALOG_SOCKET", &socket)
        .env("INGEST_WORKER_BACKFILL", "1")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let key = JobKey {
        namespace: "abrupt-stop".into(),
        command_id: "one".into(),
    };
    let mut cursor = [0; 8];
    assert_eq!(
        tokio::time::timeout(WAIT, signal.recv(&mut cursor))
            .await
            .unwrap()
            .unwrap(),
        8
    );
    assert_eq!(u64::from_le_bytes(cursor), 3);
    let store = Arc::new(weft_storage::Store::open_existing(&url).await.unwrap());
    let jobs = JobStore::new(&store);
    // The second page is gated. Wait for both real Item/file receipts before killing.
    let prior = tokio::time::timeout(WAIT, async {
        loop {
            let current = jobs.query(&key).await.unwrap().into_full().unwrap();
            if current.published_files == 2 {
                break current;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(prior.candidate_checkpoint, None);
    let original = jobs.targets(&key, "", 8).await.unwrap();
    worker.kill().await.unwrap();
    provider.kill().await.unwrap();
    let start = std::time::Instant::now();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let notifications = Arc::new(AtomicUsize::new(0));
    let observed = notifications.clone();
    let runtime = IngestRuntime::open_with_completion(
        store.clone(),
        files.clone(),
        root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            max_staging_bytes: FILE_BYTES * 10,
            provider_capacity: Default::default(),
        },
        Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }),
    )
    .await
    .unwrap();
    let interrupted = jobs.query(&key).await.unwrap().into_full().unwrap();
    assert_eq!(interrupted.state, JobState::Paused);
    assert_eq!(interrupted.request.incremental, prior.request.incremental);
    let host = Host::new();
    let mut exe = Executable::new(binary);
    exe.env
        .extend(settings.map(|(key, value)| (key.into(), value.into())));
    exe.env
        .insert("WEFT_FIXTURE_MARKER".into(), marker.as_os_str().into());
    let plugin = host
        .register(Registration {
            plugin_id: "fixture".into(),
            artifact: "fixture-v1".into(),
            endpoint: Endpoint::Executable(exe),
            startup_timeout: WAIT,
            shutdown_timeout: WAIT,
        })
        .await
        .unwrap();
    let done = run(&runtime, &plugin, &prior.request).await;
    assert!(start.elapsed() <= Duration::from_secs(10));
    let reads = || {
        std::fs::read_to_string(&marker)
            .unwrap()
            .lines()
            .filter(|line| *line == "read")
            .count()
    };
    assert_eq!(
        (
            done.attempt,
            done.published_files,
            done.confirmed_skips,
            reads()
        ),
        (2, 4, 0, 2)
    );
    assert_eq!(
        done.candidate_checkpoint.as_deref(),
        Some(5_u64.to_le_bytes().as_slice())
    );
    for file in original.iter().filter(|target| !target.source.directory) {
        assert_eq!(jobs.target(&key, &file.key).await.unwrap(), *file);
    }
    let unprojected = jobs.pending_projections(&key, "", 8).await.unwrap();
    assert_eq!(unprojected.len(), 4);
    let completed_notifications = notifications.load(Ordering::SeqCst);
    assert!(matches!(
        runtime.compact_completed(&key).await,
        Err(weft_ingest::Error::Job(JobError::Invalid(
            "file projections are pending"
        )))
    ));
    assert_eq!(
        notifications.load(Ordering::SeqCst),
        completed_notifications
    );
    for file in &unprojected {
        let index: u64 = file
            .source
            .id
            .strip_prefix("file-")
            .unwrap()
            .parse()
            .unwrap();
        assert!((1..5).contains(&index));
        assert_eq!(file.source.public_metadata, index.to_le_bytes());
        let object = &file.publication.as_ref().unwrap().object;
        assert!(file.edge_id.is_some());
        assert_eq!(
            store
                .item_local_file(&done.request.space, &object.item_id)
                .await
                .unwrap()
                .unwrap()
                .verified_bytes,
            FILE_BYTES
        );
        let path = files
            .ready_path(&object.file.as_ref().unwrap().hash)
            .await
            .unwrap();
        assert_eq!(std::fs::read(path).unwrap(), bytes(0, FILE_BYTES as usize));
        jobs.mark_projected(&key, &file.key).await.unwrap();
        let acknowledged = jobs.query(&key).await.unwrap();
        jobs.mark_projected(&key, &file.key).await.unwrap();
        assert_eq!(jobs.query(&key).await.unwrap(), acknowledged);
    }
    assert!(
        jobs.pending_projections(&key, "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    let compact = runtime.compact_completed(&key).await.unwrap();
    assert_eq!(
        notifications.load(Ordering::SeqCst),
        completed_notifications + 1
    );
    assert_eq!(compact.candidate_checkpoint, done.candidate_checkpoint);
    assert_eq!(
        jobs.submit(prior.request.clone()).await.unwrap(),
        JobRecord::Compacted(compact)
    );
    let mut conflicting = prior.request.clone();
    conflicting.incremental = Some(IncrementalDiscovery::Initial);
    assert!(matches!(
        jobs.submit(conflicting).await,
        Err(JobError::Conflict)
    ));

    let repeat = next(&prior.request, prior.request.incremental.clone().unwrap());
    let repeated = run(&runtime, &plugin, &repeat).await;
    assert_eq!((repeated.published_files, reads()), (4, 2));
    assert_eq!(
        jobs.query_with_transfer(&repeat.key)
            .await
            .unwrap()
            .1
            .bytes_done_total,
        0
    );
    for file in jobs.pending_projections(&repeat.key, "", 8).await.unwrap() {
        let original = unprojected
            .iter()
            .find(|item| item.key == file.key)
            .unwrap();
        assert_eq!(
            file.publication.as_ref().unwrap().effect,
            PublicationEffect::Unchanged
        );
        assert_eq!(file.item_id, original.item_id);
        assert_eq!(file.edge_id, original.edge_id);
        assert_eq!((file.stage_name, file.staged_bytes), (None, 0));
    }
    let initial = next(&prior.request, IncrementalDiscovery::Initial);
    let listed = run(&runtime, &plugin, &initial).await;
    assert_eq!((listed.published_files, reads()), (6, 4));
    let tail = next(
        &initial,
        IncrementalDiscovery::Checkpoint(6_u64.to_le_bytes().to_vec()),
    );
    let empty = run(&runtime, &plugin, &tail).await;
    assert_eq!((empty.published_files, reads()), (0, 4));
    assert_eq!(empty.candidate_checkpoint, listed.candidate_checkpoint);
    runtime.compact_completed(&tail.key).await.unwrap();

    // A same-version file under another parent still needs a new edge.
    let parent = store
        .item_mutate(
            &initial.space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[weft_storage::items::ItemMutation::Create {
                temp_id: "parent".into(),
                kind: weft_storage::items::ItemContentKind::Metadata,
                types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                title: "Second import".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap()
        .created_items["parent"]
        .clone();
    let original = &unprojected[0];
    let mut placed = initial.clone();
    placed.key.command_id = uuid::Uuid::now_v7().to_string();
    placed.source.clone_from(&original.source.id);
    placed.incremental = None;
    placed.parent_item_id = Some(parent);
    let linked = run(&runtime, &plugin, &placed).await;
    let linked = jobs
        .target(&placed.key, linked.root_target.as_ref().unwrap())
        .await
        .unwrap();
    assert_eq!(reads(), 4);
    assert_eq!(linked.item_id, original.item_id);
    assert!(linked.edge_id.is_some() && linked.edge_id != original.edge_id);
    let receipt = linked.publication.unwrap();
    assert_eq!(receipt.effect, PublicationEffect::Unchanged);
    assert!(receipt.item_receipt.is_some());

    // A stale Ready SQL fact without its local CAS blob must take the byte path.
    let file = receipt.object.file.unwrap();
    let blob = files.ready_path(&file.hash).await.unwrap();
    std::fs::remove_file(&blob).unwrap();
    placed.key.command_id = uuid::Uuid::now_v7().to_string();
    assert_eq!(run(&runtime, &plugin, &placed).await.published_files, 1);
    assert_eq!(reads(), 5);
    assert_eq!(std::fs::read(blob).unwrap(), bytes(0, FILE_BYTES as usize));
    fixture_store::check(store.connection()).await.unwrap();
    runtime.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    drop(runtime);
    drop(jobs);
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

fn cross_source_policy() -> TargetExclusion {
    use weft_ingest::jobs::{PublicationRef, TargetReuse};
    TargetExclusion {
        identity: |_, source| Ok(Some(source.key())),
        excluded: |_, _, _| Box::pin(async { Ok(None) }),
        before_publish: None,
        reuse: Some(TargetReuse {
            key: |_, source| Ok(Some(format!("shared:{}", source.version))),
            candidates: |_, request, _| {
                Box::pin(async move {
                    // The test's first job uses its workspace ID as its scope.
                    Ok(["a", "b"]
                        .into_iter()
                        .map(|id| PublicationRef {
                            namespace: request.key.namespace.clone(),
                            publication_scope: request.space.workspace_id.clone(),
                            target_key: blake3::hash(id.as_bytes()).to_hex().to_string(),
                        })
                        .collect())
                })
            },
        }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_source_waiter_resumes_and_publishes_with_its_own_pin() {
    use tokio::{io::AsyncWriteExt, net::UnixListener};
    static MANUAL_PUBLISHED: AtomicUsize = AtomicUsize::new(0);
    static WAITERS: AtomicUsize = AtomicUsize::new(0);
    let h = Harness::open("resolve-owner", WAIT, SIZE * 8).await;
    let first = h.request("b").await;
    let mut next = next(&first, IncrementalDiscovery::Initial);
    next.publication_scope = next.key.command_id.clone();
    next.source = "root".into();
    next.name = "root".into();
    let mut policy = cross_source_policy();
    policy.before_publish = Some(|_, request, _, _| {
        Box::pin(async move {
            if request.incremental.is_none() {
                MANUAL_PUBLISHED.fetch_add(1, Ordering::SeqCst);
            }
            Ok(None)
        })
    });
    policy.reuse.as_mut().unwrap().key = |request, source| {
        if source.public_metadata != b"owner" {
            return Ok(None);
        }
        if request.incremental.is_some() {
            WAITERS.fetch_add(1, Ordering::SeqCst);
        }
        Ok(Some(format!("shared:{}", source.version)))
    };
    let listener = UnixListener::bind(h.marker.with_extension("leader")).unwrap();
    h.runtime.submit(first.clone()).await.unwrap();
    h.runtime.submit(next.clone()).await.unwrap();
    let leader = h
        .runtime
        .start_resumable(
            &first.key,
            h.plugin.clone(),
            Arc::new(|_, _| Box::pin(async { Ok(b"hold".to_vec()) })),
            policy,
        )
        .await
        .unwrap();
    let (mut gate, _) = tokio::time::timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let follower = || async {
        let before = WAITERS.load(Ordering::SeqCst);
        let run = h
            .runtime
            .start_resumable(
                &next.key,
                h.plugin.clone(),
                Arc::new(|_, _| Box::pin(async { Ok(b"pinned".to_vec()) })),
                policy,
            )
            .await
            .unwrap();
        tokio::time::timeout(WAIT, async {
            while WAITERS.load(Ordering::SeqCst) == before {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        run
    };
    let paused = follower().await;
    // Wait until the follower has surrendered its Describe lease. Cancelling
    // the provider attempt earlier could itself clean up that lease.
    tokio::time::timeout(WAIT, async {
        while !std::fs::read_to_string(&h.marker)
            .unwrap()
            .lines()
            .any(|event| event == "release")
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        tokio::time::timeout(WAIT, paused.pause_and_wait())
            .await
            .unwrap(),
        Err(weft_ingest::Error::Cancelled)
    ));
    let resumed = follower().await;
    gate.write_u8(1).await.unwrap();
    for task in [leader, resumed] {
        let done = tokio::time::timeout(WAIT, task.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(done.published_bytes, SIZE);
    }
    let events = std::fs::read_to_string(&h.marker).unwrap();
    assert_eq!(
        events.lines().filter(|event| *event == "release").count(),
        1
    );
    assert_eq!(MANUAL_PUBLISHED.load(Ordering::SeqCst), 1);
    let jobs = h.runtime.jobs();
    let mut objects = Vec::new();
    for (request, id, bytes) in [(&first, "b", SIZE), (&next, "a", 0)] {
        let key = blake3::hash(id.as_bytes()).to_hex().to_string();
        let (_, transfer) = jobs.query_with_transfer(&request.key).await.unwrap();
        assert_eq!(transfer.bytes_done_total, bytes);
        let target = jobs.target(&request.key, &key).await.unwrap();
        let receipt = target.publication.unwrap();
        assert_eq!(receipt.effect, PublicationEffect::Created);
        assert_eq!(
            receipt.object.reference.publication_scope,
            request.publication_scope
        );
        assert_eq!(receipt.object.reference.target_key, key);
        assert_eq!(receipt.object.source_version, "v1");
        assert_eq!(
            target.intent.unwrap().reused_from,
            objects
                .first()
                .map(|o: &weft_ingest::jobs::PublicationObject| o.reference.clone())
        );
        objects.push(receipt.object);
    }
    assert_ne!(objects[0].item_id, objects[1].item_id);
    assert_eq!(objects[0].file, objects[1].file);
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_source_rejects_foreign_workspace_and_mismatched_versions() {
    let h = Harness::open("resolve-owner", WAIT, SIZE * 4).await;
    let seed = h.request("a").await;
    let mut policy = cross_source_policy();
    run_with_exclusion(&h, &seed, "same", policy).await.unwrap();
    for (case, expected) in [("updated", SIZE), ("same", 0), ("foreign", SIZE)] {
        let mut peer = seed.clone();
        peer.key.command_id = uuid::Uuid::now_v7().to_string();
        peer.publication_scope = peer.key.command_id.clone();
        if case == "foreign" {
            peer.space.workspace_id = uuid::Uuid::now_v7().to_string();
            peer.name = seed.publication_scope.clone();
            policy.reuse.as_mut().unwrap().candidates = |_, request, source| {
                Box::pin(async move {
                    Ok(vec![weft_ingest::jobs::PublicationRef {
                        namespace: request.key.namespace.clone(),
                        publication_scope: request.name.clone(),
                        target_key: source.key(),
                    }])
                })
            };
        }
        run_with_exclusion(&h, &peer, case, policy).await.unwrap();
        let (_, transfer) = h
            .runtime
            .jobs()
            .query_with_transfer(&peer.key)
            .await
            .unwrap();
        assert_eq!(transfer.bytes_done_total, expected, "{case}");
    }
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_source_conflicting_hashes_require_a_fresh_read() {
    let h = Harness::open("conflicting-files", WAIT, SIZE * 4).await;
    let mut seed = h.request("a").await;
    run(&h.runtime, &h.plugin, &seed).await;
    seed.key.command_id = uuid::Uuid::now_v7().to_string();
    seed.source = "b".into();
    seed.name = "b".into();
    run(&h.runtime, &h.plugin, &seed).await;
    let mut peer = h.request("c").await;
    peer.space = seed.space;
    run_with_exclusion(&h, &peer, "", cross_source_policy())
        .await
        .unwrap();
    let (_, transfer) = h
        .runtime
        .jobs()
        .query_with_transfer(&peer.key)
        .await
        .unwrap();
    assert_eq!(transfer.bytes_done_total, SIZE);
    fixture_store::check(h.store.connection()).await.unwrap();
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_source_changed_authorization_is_rechecked_before_pinning() {
    static READS: AtomicUsize = AtomicUsize::new(0);
    let h = Harness::open("normal", WAIT, SIZE * 4).await;
    let seed = h.request("a").await;
    run(&h.runtime, &h.plugin, &seed).await;
    let mut peer = h.request("b").await;
    peer.space = seed.space;
    let mut policy = cross_source_policy();
    policy.reuse.as_mut().unwrap().candidates = |tx, request, source| {
        if READS.fetch_add(1, Ordering::SeqCst) == 0 {
            (cross_source_policy().reuse.unwrap().candidates)(tx, request, source)
        } else {
            Box::pin(async { Ok(vec![]) })
        }
    };
    let result = run_with_exclusion(&h, &peer, "", policy).await;
    assert!(matches!(
        result,
        Err(weft_ingest::Error::Job(JobError::Conflict))
    ));
    let key = blake3::hash(b"b").to_hex().to_string();
    let target = h.runtime.jobs().target(&peer.key, &key).await.unwrap();
    assert!(target.intent.is_none() && target.publication.is_none());
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_listing_resolves_identity_before_detached_reuse_and_checks_authority() {
    use futures::future::BoxFuture;
    use weft_ingest::{
        DetachedFileReader, DetachedProgressSink, DetachedReadRequest, DetachedReadResult, Result,
    };
    use weft_plugin_sdk::CancellationToken;

    struct NoTransfer;
    impl DetachedFileReader for NoTransfer {
        fn read_file(
            &self,
            _: DetachedReadRequest,
            _: DetachedProgressSink,
            _: CancellationToken,
            _: CancellationToken,
        ) -> BoxFuture<'_, Result<DetachedReadResult>> {
            panic!("Ready, denied or changed files cannot start detached transfers")
        }
        fn ack_published(&self, _: &str) -> BoxFuture<'_, Result<()>> {
            panic!("no transfer to acknowledge")
        }
        fn abort_transfer(&self, _: &str) -> BoxFuture<'_, Result<()>> {
            panic!("no transfer to abort")
        }
        fn has_live_transfer(&self, _: &JobKey) -> BoxFuture<'_, bool> {
            Box::pin(async { false })
        }
        fn active_transfer_id(&self, _: &JobKey, _: &str) -> BoxFuture<'_, Option<String>> {
            Box::pin(async { None })
        }
    }

    let h = Harness::open("resolve-owner", WAIT, SIZE * 4).await;
    let seed = h.request("a").await;
    run(&h.runtime, &h.plugin, &seed).await;
    h.runtime
        .set_detached_file_reader(Some(Arc::new(NoTransfer)));
    let mut policy = cross_source_policy();
    policy.reuse.as_mut().unwrap().key = |_, source| {
        Ok((source.public_metadata == b"owner").then(|| format!("owner:{}", source.version)))
    };
    policy.identity = |_, source| Ok(String::from_utf8(source.public_metadata.clone()).ok());
    policy.excluded = |_, _, key| {
        Box::pin(std::future::ready(Ok(
            (key == "other").then_some(weft_plugin_sdk::SkipReason::Suppressed)
        )))
    };
    let key = blake3::hash(b"a").to_hex().to_string();
    for case in ["pinned", "pinned-other", "pinned-updated"] {
        let mut peer = next(&seed, IncrementalDiscovery::Initial);
        peer.publication_scope = peer.key.command_id.clone();
        peer.source = "root".into();
        peer.name = "root".into();
        let result = run_with_exclusion(&h, &peer, case, policy).await;
        let jobs = h.runtime.jobs();
        let target = jobs.target(&peer.key, &key).await.unwrap();
        assert_eq!(target.source.version, "v1");
        assert_eq!(
            jobs.query_with_transfer(&peer.key)
                .await
                .unwrap()
                .1
                .bytes_done_total,
            0
        );
        assert_eq!(
            std::fs::read_to_string(&h.marker).unwrap(),
            "resolve\nresolve\nrelease\n"
        );
        match case {
            "pinned" => {
                assert_eq!(result.unwrap().published_bytes, SIZE);
                assert_eq!(target.source.public_metadata, b"owner");
                assert_eq!(
                    target
                        .intent
                        .unwrap()
                        .reused_from
                        .unwrap()
                        .publication_scope,
                    seed.publication_scope
                );
            }
            "pinned-other" => {
                assert_eq!(result.unwrap().confirmed_skips, 1);
                assert!(target.excluded && target.publication.is_none());
            }
            _ => {
                assert!(
                    matches!(
                        result,
                        Err(weft_ingest::Error::Job(JobError::SourceChanged))
                    ),
                    "{result:?}"
                );
                assert!(target.intent.is_none() && target.publication.is_none());
            }
        }
    }
    h.close(true).await;
}
