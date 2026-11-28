use super::fixture_store;
use super::support::{Harness, WAIT, WINDOW_BYTES, register};
use std::{
    io::Read,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::{
    files::{CHUNK_SIZE, FileStore},
    managed_files::ManagedFiles,
};
use weft_ingest::jobs::JobStore;
use weft_ingest::{Config, Error, IngestRuntime, JobKey, JobState, SubmitJob};
use weft_plugin_host::{Endpoint, Executable, Host, Registration};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "kills a real worker during a 208 MiB file and reads back the complete CAS object"]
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
    const BLOCK: u64 = CHUNK_SIZE as u64;
    const FRAME: u64 = 192 * 1024;
    const KILL_AT: u64 = WINDOW_BYTES + 83 * FRAME;
    const RESUME: u64 = KILL_AT / BLOCK * BLOCK;
    const SIZE: u64 = (208 << 20) + 37;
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
        .env("WEFT_FIXTURE_CHUNK_BYTES", FRAME.to_string())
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

    let killed = tokio::time::timeout(WAIT * 3, async {
        let mut sent = 0;
        for boundary in [WINDOW_BYTES, KILL_AT] {
            let (mut gate, _) = listener.accept().await.unwrap();
            while sent < boundary {
                sent = (sent + FRAME).min(boundary);
                assert_eq!(gate.read_u64().await.unwrap(), sent);
                gate.write_u8(1).await.unwrap();
            }
            if sent == KILL_AT {
                // The next frame cannot be released. Wait for the accepted
                // frame to reach the actual recovery inode before killing.
                assert_eq!(gate.read_u64().await.unwrap(), KILL_AT + FRAME);
                let stage = std::fs::read_dir(root.join("staging"))
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .find(|p| p.extension().is_some_and(|x| x == "part"))
                    .unwrap();
                let log = stage.with_extension("chunks");
                let log_end = (1 + RESUME / BLOCK) * blake3::OUT_LEN as u64;
                while stage.metadata().unwrap().len() < KILL_AT
                    || log.metadata().unwrap().len() < log_end
                {
                    tokio::task::yield_now().await;
                }
                let killed = Instant::now();
                worker.start_kill().unwrap();
                assert_eq!(worker.wait().await.unwrap().signal(), Some(9));
                assert_eq!(stage.metadata().unwrap().len(), KILL_AT);
                return killed;
            }
        }
        unreachable!("the second window must reach KILL_AT")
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
            max_staging_bytes: SIZE,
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
    exe.env
        .insert("WEFT_FIXTURE_FRAME_GATE".into(), gate_socket.into());
    exe.env
        .insert("WEFT_FIXTURE_CHUNK_BYTES".into(), FRAME.to_string().into());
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
    // The separately running provider reports each absolute frame end before
    // sending it. Observe its first actual Read and release every resumed frame.
    let (ranges, first_read_after) = tokio::time::timeout(WAIT * 6, async {
        let mut first_read_after = None;
        let mut ranges = Vec::new();
        let mut offset = RESUME;
        while offset < SIZE {
            let (mut gate, _) = listener.accept().await.unwrap();
            let end = (offset + WINDOW_BYTES).min(SIZE);
            let start = offset;
            while offset < end {
                let frame_end = gate.read_u64().await.unwrap();
                assert_eq!(frame_end, (offset + FRAME).min(end));
                if ranges.is_empty() && offset == start {
                    let elapsed = killed.elapsed();
                    assert!(
                        elapsed <= Duration::from_secs(10),
                        "first resumed Read took {elapsed:?}"
                    );
                    first_read_after = Some(elapsed);
                    let stage = runtime.jobs().targets(&key, "", 1).await.unwrap().remove(0);
                    assert_eq!(stage.staged_bytes, RESUME);
                    assert_eq!(frame_end - FRAME, stage.staged_bytes);
                    let raw = root.join("staging").join(stage.stage_name.unwrap());
                    assert_eq!(raw.metadata().unwrap().len(), RESUME);
                }
                offset = frame_end;
                gate.write_u8(1).await.unwrap();
            }
            ranges.push((start, end));
        }
        (ranges, first_read_after.unwrap())
    })
    .await
    .unwrap();
    let done = resumed.wait().await.unwrap();
    assert_eq!(
        (done.attempt, done.published_files, done.published_bytes),
        (2, 1, SIZE)
    );
    let last = progress.latest();
    assert_eq!(
        (last.bytes_done_total, last.bytes_retried, last.percent),
        (
            SIZE,
            before.bytes_done_total.saturating_sub(RESUME),
            Some(100)
        )
    );
    let target = runtime.jobs().targets(&key, "", 1).await.unwrap().remove(0);
    assert!(target.sealed && target.publication.is_some());
    let item_file = target.intent.unwrap().file.unwrap();
    let mut cas = std::fs::File::open(files.ready_path(&item_file.hash).await.unwrap()).unwrap();
    let mut hash = blake3::Hasher::new();
    let mut buffer = vec![0; BLOCK as usize];
    let mut offset = 0;
    loop {
        let count = cas.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        assert!(
            buffer[..count]
                .iter()
                .enumerate()
                .all(|(i, byte)| *byte == ((offset + i as u64) % 251) as u8)
        );
        hash.update(&buffer[..count]);
        offset += count as u64;
    }
    assert_eq!(offset, SIZE);
    assert_eq!(hash.finalize().to_hex().as_str(), item_file.hash);
    let wire: u64 = ranges.iter().map(|(start, end)| end - start).sum();
    assert_eq!(wire, SIZE - RESUME);
    assert!(
        std::fs::read_dir(root.join("cas/staging"))
            .unwrap()
            .next()
            .is_none()
    );
    assert_eq!(std::fs::read_dir(root.join("staging")).unwrap().count(), 2);
    println!(
        "SIGKILL signal=9 size={SIZE} raw_quota={SIZE} written={KILL_AT} persisted={} lag={lag} first_read={RESUME} first_read_s={:.3} first_read_ms={} windows={ranges:?} wire={wire} retried={} cas_full_blake3={}",
        before.bytes_done_total,
        first_read_after.as_secs_f64(),
        first_read_after.as_millis(),
        last.bytes_retried,
        item_file.hash
    );
    runtime.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    drop(runtime);
    drop(files);
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

async fn pause_after_first_block(h: &Harness, request: &SubmitJob) -> PathBuf {
    h.runtime.submit(request.clone()).await.unwrap();
    let run = h
        .runtime
        .start(&request.key, h.plugin.clone(), vec![])
        .await
        .unwrap();
    let raw = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(target) = h
                .runtime
                .jobs()
                .targets(&request.key, "", 1)
                .await
                .unwrap()
                .pop()
                && target.staged_bytes == CHUNK_SIZE as u64
            {
                let path = h
                    .root
                    .path()
                    .join("staging")
                    .join(target.stage_name.unwrap());
                if path
                    .with_extension("chunks")
                    .metadata()
                    .is_ok_and(|m| m.len() == 64)
                {
                    break path;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    h.runtime.close().await.unwrap();
    assert!(run.wait().await.is_err());
    h.host.remove("ingest-fixture").await.unwrap();
    raw
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopened_known_file_reserves_quota_before_read() {
    use super::support::SIZE;
    let mut h = Harness::open("stall", WAIT, SIZE).await;
    let request = h.request("a").await;
    let raw = pause_after_first_block(&h, &request).await;
    let prefix = CHUNK_SIZE as u64;
    let budget = prefix + 17;
    // An unverified tail occupies the remaining raw quota on reopen.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&raw)
        .unwrap()
        .set_len(budget)
        .unwrap();
    h.runtime = IngestRuntime::open(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: budget,
        },
    )
    .await
    .unwrap();
    let marker = h.root.path().join("quota.events");
    let plugin = register(&h.host, "normal", &marker).await;
    let run = h.runtime.start(&request.key, plugin, vec![]).await.unwrap();
    let error = run.wait().await.unwrap_err();
    assert_eq!(
        std::fs::read_to_string(marker)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["resolve"],
        "the provider must receive zero Reads when the full reservation fails"
    );
    assert!(matches!(error, Error::Capacity), "{error:?}");
    assert_eq!(raw.metadata().unwrap().len(), prefix);
    let state = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(
        state.failure.unwrap().kind,
        weft_ingest::FailureKind::Capacity
    );
    assert_eq!(state.published_files, 0);
    h.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_retry_version_keeps_partial_and_missing_raw_restarts_at_zero() {
    use super::support::SIZE;
    use weft_core::diagnostics::file_io::{self, Counter};
    use weft_ingest::FailureKind;

    let mut h = Harness::open("stall", WAIT, SIZE).await;
    let request = h.request("a").await;
    let raw = pause_after_first_block(&h, &request).await;
    h.runtime = IngestRuntime::open(
        h.store.clone(),
        h.files.clone(),
        h.root.path().join("staging"),
        Config {
            lease_ms: 3_000,
            call_timeout: WAIT,
            provider_capacity: Default::default(),
            max_staging_bytes: SIZE,
        },
    )
    .await
    .unwrap();
    let marker = h.root.path().join("next-version.events");
    let changed = register(&h.host, "changed-root", &marker).await;
    let run = h
        .runtime
        .start(&request.key, changed, vec![])
        .await
        .unwrap();
    assert!(run.wait().await.is_err());
    let state = h
        .runtime
        .jobs()
        .query(&request.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(state.failure.unwrap().kind, FailureKind::SourceChanged);
    assert_eq!(state.published_files, 0);
    assert_eq!(
        std::fs::read_to_string(&marker)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["resolve"]
    );
    assert_eq!(raw.metadata().unwrap().len(), CHUNK_SIZE as u64);

    // Lose just the raw bytes. The old SQL offset and block log still exist.
    std::fs::remove_file(&raw).unwrap();
    h.host.remove("ingest-fixture").await.unwrap();
    let normal = register(&h.host, "normal", &h.marker).await;
    let run = h.runtime.start(&request.key, normal, vec![]).await.unwrap();
    let done = run.wait().await.unwrap();
    assert_eq!((done.attempt, done.published_bytes), (3, SIZE));
    let observed = file_io::snapshot()
        .completed
        .into_iter()
        .find(|r| r.run_id == run.observation_run_id())
        .unwrap();
    assert_eq!(observed.count(Counter::ReceivedBytes), SIZE);
    assert_eq!(run.progress().latest().bytes_retried, CHUNK_SIZE as u64);
    super::assert_staging_drained(&h);
    h.close(true).await;
}
