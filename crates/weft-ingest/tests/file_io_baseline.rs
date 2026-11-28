//! Central-only `weft-local-import`/UDS -> `weft-ingest` -> ManagedFiles baseline. This executable never
//! builds a plugin, changes cache policy, or reuses the HTTP transfer benchmark.
#![cfg(unix)]

#[path = "support/store.rs"]
mod fixture_store;
use std::{
    fs::File,
    io::{Read, Write},
    sync::Arc,
    time::{Duration, Instant},
};
use weft_core::{
    diagnostics::file_io::{self, Counter},
    files::FileStore,
    managed_files::ManagedFiles,
};
use weft_ingest::jobs::SourceTarget;
use weft_ingest::{Config, IngestRuntime, JobKey, JobState, SubmitJob};
use weft_plugin_host::{Attempt, Host, Registration};
use weft_plugin_sdk::DiscoverRequest;
use weft_storage::items::{ItemSpaceKey, LocalFileStatus};

const CALL_TIMEOUT: Duration = Duration::from_secs(3600);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue supplies matching real local-import executable/artifact and records source/cache conditions"]
async fn local_import_new_object_baseline() {
    let mib: u64 = std::env::var("WEFT_P21_MIB").unwrap().parse().unwrap();
    assert!([32, 256, 1024].contains(&mib));
    let size = mib * 1024 * 1024;
    let executable = std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE").unwrap();
    let artifact = std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT").unwrap();
    // Fixed generated ASCII path permits an exact JSON context without adding a
    // dependency or interpolating any arbitrary caller-supplied pathname.
    let temporary = tempfile::Builder::new()
        .prefix("weft-p21-")
        .tempdir_in("/tmp")
        .unwrap();
    let source = temporary.path().join("input.bin");
    let source_text = source.to_str().unwrap();
    assert!(
        source_text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"/-_.".contains(&byte))
    );
    let context = format!(r#"{{"root":"{source_text}"}}"#).into_bytes();
    let block: Vec<u8> = (0..1024 * 1024).map(|index| (index % 251) as u8).collect();
    let mut input = File::create(&source).unwrap();
    for _ in 0..mib {
        input.write_all(&block).unwrap();
    }
    input.sync_all().unwrap();
    drop(input);

    let store = Arc::new(
        fixture_store::open(&format!(
            "sqlite:{}",
            temporary.path().join("jobs.db").display()
        ))
        .await
        .unwrap(),
    );
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(temporary.path().join("cas")).unwrap(),
    ));
    let host = Host::new();
    let plugin = host
        .register(Registration::executable(
            "weft.local-import",
            &artifact,
            executable,
        ))
        .await
        .unwrap();
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        temporary.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: CALL_TIMEOUT,
            provider_capacity: Default::default(),
            max_staging_bytes: size,
        },
    )
    .await
    .unwrap();
    let resolved = plugin
        .describe(
            &Attempt::new("p21-inspect", 1).unwrap(),
            DiscoverRequest {
                context: context.clone(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert!(!resolved.directory);
    assert_eq!(resolved.size, Some(size));
    let request = SubmitJob {
        key: JobKey {
            namespace: "p21-baseline".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: "p21-baseline".into(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "weft.local-import".into(),
        artifact,
        space: ItemSpaceKey {
            app_id: "p21".into(),
            workspace_id: "baseline".into(),
        },
        parent_item_id: None,
        source: resolved.id.clone(),
        name: resolved.display_name.clone(),
        incremental: None,
        expected_root: Some(SourceTarget {
            id: resolved.id,
            name: resolved.display_name,
            version: resolved.version,
            size: resolved.size,
            public_metadata: resolved.public_metadata,
            directory: resolved.directory,
        }),
        max_file_bytes: size,
    };
    runtime.submit(request.clone()).await.unwrap();
    // Includes start's query/admission, actual slot wait, claim, all IO/SQL/drain
    // and RunHandle completion. Setup/inspection/verification/close are outside.
    let started = Instant::now();
    let run = runtime
        .start(&request.key, plugin.clone(), context)
        .await
        .unwrap();
    let id = run.observation_run_id();
    let completed = run.wait().await.unwrap();
    let wall_us = started.elapsed().as_micros();
    assert_eq!(
        (
            completed.state,
            completed.published_files,
            completed.published_bytes
        ),
        (JobState::Completed, 1, size)
    );
    let observed = file_io::snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == id)
        .unwrap();
    assert!(observed.drained && observed.active.is_empty());
    assert_eq!(observed.count(Counter::ReceivedBytes), size);
    assert_eq!(observed.count(Counter::DedupHits), 0);
    assert_eq!(observed.count(Counter::RemoteAcks), 0);
    assert_eq!(observed.omitted_active_phases, 0);
    println!(
        "P21_BASELINE,bytes={size},start_to_owned_completion_us={wall_us},observed_us={},attempt={},omitted_phase_events={},remote_ack=not_applicable",
        observed.elapsed_us, observed.attempt, observed.omitted_phase_events
    );
    for counter in [
        Counter::ReceivedBytes,
        Counter::ReadBytes,
        Counter::WriteBytes,
        Counter::ManifestReadBytes,
        Counter::ManifestWriteBytes,
        Counter::WholeHashBytes,
        Counter::WholeHashPasses,
        Counter::WholeHashCompleted,
        Counter::ChunkHashBytes,
        Counter::ChunkHashPasses,
        Counter::ChunkHashCompleted,
        Counter::CopyPasses,
        Counter::RetryAttempts,
        Counter::DedupHits,
    ] {
        println!("P21_COUNTER,{counter:?},{}", observed.count(counter));
    }
    for phase in observed.phases.iter().filter(|phase| phase.started != 0) {
        println!(
            "P21_PHASE,{:?},started={},succeeded={},failed={},interrupted={},inclusive_us={}",
            phase.phase,
            phase.started,
            phase.succeeded,
            phase.failed,
            phase.interrupted,
            phase.inclusive_us
        );
    }

    // Real SQL projection and full content verification, outside measured work.
    let target = runtime
        .jobs()
        .targets(&request.key, "", 1)
        .await
        .unwrap()
        .remove(0);
    let ready = store
        .item_local_file(&request.space, target.item_id.as_deref().unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (ready.status, ready.verified_bytes),
        (LocalFileStatus::Ready, size)
    );
    let manifest = target.intent.unwrap().file.unwrap();
    assert_eq!(manifest.size, size);
    let path = files.ready_path(&manifest.hash).await.unwrap();
    let mut copied = File::open(path).unwrap();
    let mut buffer = vec![0; block.len()];
    for _ in 0..mib {
        copied.read_exact(&mut buffer).unwrap();
        assert_eq!(buffer, block);
    }
    assert_eq!(copied.read(&mut buffer[..1]).unwrap(), 0);
    drop(copied);
    let closing = Instant::now();
    runtime.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    drop((run, plugin, runtime, files));
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
    println!("P21_CLOSE,owned_us={}", closing.elapsed().as_micros());
}
