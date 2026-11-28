use super::fixture_store;
use super::support::{WAIT, WINDOW_BYTES};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::jobs::JobStore;
use weft_ingest::{Config, IngestRuntime, JobKey, JobState};
use weft_plugin_host::{Endpoint, Executable, Host, Registration};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "kills a real worker during a 96 MiB transfer across two read windows"]
async fn persisted_job_progress_survives_sigkill_within_one_window() {
    verify_sigkill(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated PostgreSQL database and the separately built protocol fixture"]
async fn postgres_job_progress_survives_sigkill_within_one_window() {
    let url = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    fixture_store::migrate(&url).await.unwrap();
    verify_sigkill(Some(url)).await;
}

async fn verify_sigkill(database_url: Option<String>) {
    const KILL_AT: u64 = 80 << 20;
    const SIZE: u64 = 96 << 20;
    const CHUNK: u64 = weft_plugin_sdk::MAX_CHUNK_BYTES as u64;
    let dir = tempfile::Builder::new()
        .prefix("s1-crash-")
        .tempdir_in("/tmp")
        .unwrap();
    let root = dir.path();
    let url = database_url.unwrap_or_else(|| format!("sqlite:{}", root.join("state.db").display()));
    let key = JobKey {
        namespace: "abrupt-stop".into(),
        command_id: uuid::Uuid::now_v7().to_string(),
    };
    let provider_socket = root.join("provider.sock");
    let gate_socket = root.join("frames.sock");
    let listener = tokio::net::UnixListener::bind(&gate_socket).unwrap();
    let binary = std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap();
    let mut provider = tokio::process::Command::new(&binary)
        .env(
            "WEFT_PLUGIN_PROTOCOL_VERSION",
            weft_plugin_sdk::PROTOCOL_VERSION.to_string(),
        )
        .env("WEFT_PLUGIN_SOCKET", &provider_socket)
        .env("WEFT_FIXTURE_FILE_BYTES", SIZE.to_string())
        .env("WEFT_FIXTURE_FRAME_GATE", &gate_socket)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut worker = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ingest_worker_child", "--ignored", "--nocapture"])
        .env("INGEST_WORKER_ROOT", root)
        .env("INGEST_WORKER_DATABASE_URL", &url)
        .env("INGEST_WORKER_COMMAND_ID", &key.command_id)
        .env("INGEST_CATALOG_SOCKET", &provider_socket)
        .env("INGEST_SINGLE_FILE_BYTES", SIZE.to_string())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    tokio::time::timeout(WAIT * 3, async {
        let mut sent = 0;
        for boundary in [WINDOW_BYTES, KILL_AT] {
            let (mut gate, _) = listener.accept().await.unwrap();
            while sent < boundary {
                sent += CHUNK;
                assert_eq!(gate.read_u64().await.unwrap(), sent);
                gate.write_u8(1).await.unwrap();
            }
            if sent == KILL_AT {
                // The next frame cannot be released. Wait for the accepted
                // frame to reach the actual recovery inode before killing.
                assert_eq!(gate.read_u64().await.unwrap(), KILL_AT + CHUNK);
                let stage = std::fs::read_dir(root.join("staging"))
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .find(|p| p.extension().is_some_and(|x| x == "part"))
                    .unwrap();
                while stage.metadata().unwrap().len() < KILL_AT {
                    tokio::task::yield_now().await;
                }
                worker.kill().await.unwrap();
                assert_eq!(stage.metadata().unwrap().len(), KILL_AT);
            }
        }
    })
    .await
    .unwrap();
    provider.kill().await.unwrap();

    let store = Arc::new(fixture_store::open(&url).await.unwrap());
    let interrupted = JobStore::new(&store)
        .query(&key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(interrupted.state, JobState::Running);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.join("cas")).unwrap(),
    ));
    let runtime = IngestRuntime::open(
        store.clone(),
        files.clone(),
        root.join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE * 2,
        },
    )
    .await
    .unwrap();
    let (record, before) = runtime.jobs().query_with_transfer(&key).await.unwrap();
    let job = record.into_full().unwrap();
    assert_eq!(
        (
            job.state,
            job.paused_by_user,
            job.attempt,
            before.bytes_retried
        ),
        (JobState::Paused, false, 1, 0)
    );
    assert!(job.lease_until_ms.is_none());
    let lag = KILL_AT.checked_sub(before.bytes_done_total).unwrap();
    assert!(lag <= WINDOW_BYTES);
    let host = Host::new();
    let mut exe = Executable::new(binary);
    exe.env
        .insert("WEFT_FIXTURE_FILE_BYTES".into(), SIZE.to_string().into());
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
    let resumed = runtime.start(&key, plugin, vec![]).await.unwrap();
    let progress = resumed.progress();
    assert!(progress.latest().restored);
    assert!(progress.latest().bytes_done_total >= before.bytes_done_total);
    let done = resumed.wait().await.unwrap();
    assert_eq!(
        (done.attempt, done.published_files, done.published_bytes),
        (2, 1, SIZE)
    );
    let last = progress.latest();
    assert_eq!(
        (last.bytes_done_total, last.bytes_retried, last.percent),
        (SIZE, before.bytes_done_total, Some(100))
    );
    println!(
        "SIGKILL written={KILL_AT} persisted={} error={lag} restored_total={} retried={}",
        before.bytes_done_total, last.bytes_done_total, last.bytes_retried
    );
    runtime.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    drop(runtime);
    drop(files);
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}
