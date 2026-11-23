use super::fixture_store;
use super::support::*;
use std::{ffi::OsString, time::Instant};
use weft_ingest::SubmitJob;
use weft_ingest::jobs::SourceTarget;
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{DiscoverRequest, Target};

const FILES: u64 = 1000;

async fn setup(
    files: u64,
    page_delay_ms: u64,
    database: Option<&str>,
    cancel_gate: bool,
    mode: &str,
) -> (
    Harness,
    PluginHandle,
    SubmitJob,
    std::path::PathBuf,
    tokio::net::UnixDatagram,
) {
    use weft_plugin_host::{Endpoint, Executable, Registration};
    // Use the running host's lease for a full graph publication. Crash-specific tests
    // configure their shorter lease separately.
    let h = Harness::database_config(
        "normal",
        weft_ingest::Config {
            lease_ms: 30_000,
            call_timeout: WAIT,
            max_staging_bytes: SIZE * 4,
        },
        database,
    )
    .await;
    let marker = h.root.path().join("catalog.events");
    let signal = h.root.path().join("read.sock");
    let received = tokio::net::UnixDatagram::bind(&signal).unwrap();
    let mut exe = Executable::new(
        std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").expect("WEFT_PROTOCOL_FIXTURE_BIN"),
    );
    if cancel_gate {
        exe.env.extend([
            ("WEFT_FIXTURE_PAUSE_CURSOR".into(), "100".into()),
            (
                "WEFT_FIXTURE_PAUSE_SOCKET".into(),
                signal.clone().into_os_string(),
            ),
            (
                "WEFT_FIXTURE_FRAME_GATE".into(),
                h.root.path().join("frames.sock").into_os_string(),
            ),
        ]);
    }
    exe.env.extend([
        ("WEFT_FIXTURE_MODE".into(), mode.into()),
        (
            "WEFT_FIXTURE_RECORDS".into(),
            OsString::from(files.to_string()),
        ),
        ("WEFT_FIXTURE_PAGE_SIZE".into(), "100".into()),
        (
            "WEFT_FIXTURE_PAGE_DELAY_MS".into(),
            page_delay_ms.to_string().into(),
        ),
        ("WEFT_FIXTURE_FILE_BYTES".into(), "1024".into()),
        ("WEFT_FIXTURE_MARKER".into(), marker.as_os_str().to_owned()),
        (
            "WEFT_FIXTURE_FIRST_READ_SOCKET".into(),
            signal.into_os_string(),
        ),
    ]);
    let plugin = h
        .host
        .register(Registration {
            plugin_id: "fixture".into(),
            artifact: "fixture-v1".into(),
            endpoint: Endpoint::Executable(exe),
            startup_timeout: WAIT,
            shutdown_timeout: WAIT,
        })
        .await
        .unwrap();
    let mut request = h.request("root").await;
    request.plugin_id = plugin.manifest().plugin_id.clone();
    request.artifact = plugin.manifest().artifact.clone();
    h.runtime.submit(request.clone()).await.unwrap();
    (h, plugin, request, marker, received)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "uses a strict single-admission protocol v2 process"]
async fn legacy_multi_page_catalog() {
    let (h, plugin, request, marker, _signal) =
        setup(105, 10, None, false, "wire-legacy-strict").await;
    assert_eq!(plugin.manifest().protocol_version, 2);
    let completed = h
        .runtime
        .start(&request.key, plugin, vec![])
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(completed.published_files, 105);
    let events = std::fs::read_to_string(marker).unwrap();
    assert_eq!(
        events
            .lines()
            .filter(|line| line.starts_with("page:"))
            .count(),
        2
    );
    assert_eq!(events.lines().filter(|line| *line == "read").count(), 105);
    h.close(false).await;
}

/// Run against the separate F-plugin binary so both discovery and bytes cross
/// real process boundaries. Its first Read is signalled by a Unix datagram.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "uses the separately built protocol fixture and publishes 1000 real files"]
async fn pipelined_configurable_catalog() {
    let (h, plugin, request, marker, received) = setup(FILES, 500, None, false, "").await;
    let started = Instant::now();
    let run = h
        .runtime
        .start(&request.key, plugin, Vec::new())
        .await
        .unwrap();
    let mut payload = [0; 4];
    tokio::time::timeout(WAIT, received.recv(&mut payload))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&payload, b"read");
    let first_ms = started.elapsed().as_secs_f64() * 1000.0;
    println!("CATALOG first_read_ms={first_ms:.3}");
    let completed = run.wait().await.unwrap();
    let total_s = started.elapsed().as_secs_f64();
    let events = std::fs::read_to_string(marker).unwrap();
    let page2 = events
        .lines()
        .position(|event| event == "page:100:200")
        .unwrap();
    let first = events.lines().position(|event| event == "read").unwrap();
    let pages = events
        .lines()
        .filter(|event| event.starts_with("page:"))
        .count();
    println!(
        "CATALOG first_read_ms={first_ms:.3} before_page2={} pages={pages} files={} wall_s={total_s:.3}",
        first < page2,
        completed.published_files
    );
    assert!(first_ms <= 2000.0 && first < page2);
    assert_eq!(pages, 10);
    assert_eq!(completed.targets, FILES + 1);
    assert_eq!(completed.published_files, FILES);
    assert_eq!(completed.published_bytes, FILES * 1024);
    let mut commands = std::collections::HashSet::new();
    let mut count = 0;
    let mut after = String::new();
    loop {
        let page = h
            .runtime
            .jobs()
            .targets(&request.key, &after, 100)
            .await
            .unwrap();
        let Some(last) = page.last() else { break };
        after.clone_from(&last.key);
        for file in page.into_iter().filter(|f| !f.source.directory) {
            let receipt = file.publication.unwrap().item_receipt.unwrap();
            assert!(receipt.applied && receipt.durable);
            commands.insert(receipt.batch_id);
            count += 1;
        }
    }
    assert_eq!(count, FILES);
    assert!(commands.len() < count as usize);
    println!(
        "GRAPH_PUBLICATION targets={count} space_batches={}",
        commands.len()
    );
    h.close(false).await;
}

fn source(target: &Target) -> SourceTarget {
    SourceTarget {
        id: target.id.clone(),
        name: target.display_name.clone(),
        version: target.version.clone(),
        size: target.size,
        directory: target.directory,
    }
}

async fn persist_catalog(
    h: &Harness,
    plugin: &PluginHandle,
    request: &SubmitJob,
    files: u64,
) -> f64 {
    let jobs = h.runtime.jobs();
    let claim = jobs
        .claim(&request.key, &request.target_node, "catalog-clock", 60_000)
        .await
        .unwrap();
    let attempt =
        Attempt::new(request.key.request_id().unwrap(), claim.snapshot().attempt).unwrap();
    let discovery = Instant::now();
    assert!(plugin.manifest().streaming_discover);
    let mut describe = plugin
        .discover_stream(
            &attempt,
            DiscoverRequest {
                target: "root".into(),
                page_size: 1,
                describe_only: true,
                ..Default::default()
            },
            WAIT,
        )
        .unwrap();
    let resolved = describe
        .message()
        .await
        .unwrap()
        .unwrap()
        .entry
        .into_option()
        .unwrap();
    assert!(describe.message().await.unwrap().is_none());
    let root = jobs.record_root(&claim, source(&resolved)).await.unwrap();
    jobs.pin_publication(&claim, &root.key).await.unwrap();
    jobs.prepare(&claim, &root.key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(&h.store, &claim, &root.key)
        .await
        .unwrap();
    let mut stream = plugin
        .discover_stream(
            &attempt,
            DiscoverRequest {
                target: root.source.id.clone(),
                page_size: 100,
                ..Default::default()
            },
            WAIT,
        )
        .unwrap();
    let mut cursor = Vec::new();
    let mut count = 0;
    let mut heartbeat = Instant::now();
    while let Some(page) = stream.message().await.unwrap() {
        let entries = page.targets.iter().map(source).collect::<Vec<_>>();
        let inserted = jobs
            .record_page(&claim, &root.key, &cursor, page.cursor.clone(), &entries)
            .await
            .unwrap();
        count += inserted.len();
        if heartbeat.elapsed() >= std::time::Duration::from_secs(10) {
            jobs.heartbeat(&claim, 60_000).await.unwrap();
            heartbeat = Instant::now();
        }
        cursor = page.cursor;
    }
    assert_eq!(count as u64, files);
    let discovery_s = discovery.elapsed().as_secs_f64();
    jobs.pause(&claim).await.unwrap();
    discovery_s
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measures peak process-tree RSS throughout discovery, download and publication"]
async fn durable_catalog_cardinality() {
    let files = std::env::var("WEFT_CATALOG_CARDINALITY")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let database = std::env::var("WEFT_RSS_TEST_DATABASE_URL").ok();
    if let Some(url) = &database {
        fixture_store::migrate(url).await.unwrap();
    }
    let (h, plugin, request, _, _signal) = setup(files, 0, database.as_deref(), false, "").await;
    let started = Instant::now();
    let run = h
        .runtime
        .start(&request.key, plugin, vec![])
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(run.state, weft_ingest::JobState::Completed);
    assert_eq!(run.published_files, files);
    assert_eq!(run.published_bytes, files * 1024);
    let jobs = h.runtime.jobs();
    let root = jobs
        .target(&request.key, run.root_target.as_ref().unwrap())
        .await
        .unwrap();
    let projection = h
        .store
        .item_snapshot(&request.space, root.item_id.as_ref().unwrap())
        .await
        .unwrap();
    assert_eq!(projection.state.item_count, files + 1);
    let elapsed = started.elapsed().as_secs_f64();
    let (job, transfer) = h
        .runtime
        .jobs()
        .query_with_transfer(&request.key)
        .await
        .unwrap();
    assert_eq!(job.into_full().unwrap().targets, files + 1);
    assert_eq!(transfer.files_known, files);
    assert_eq!(transfer.directories_pending, 0);
    println!("COMPLETED_CATALOG entries={files} seconds={elapsed:.4}");
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "separately times discovery and durable replay of the full synthetic catalog"]
async fn isolated_discovery_and_download_times() {
    let (h, plugin, request, marker, _signal) = setup(FILES, 500, None, false, "").await;
    let discovery_s = persist_catalog(&h, &plugin, &request, FILES).await;
    let download = Instant::now();
    let run = h
        .runtime
        .start(&request.key, plugin, Vec::new())
        .await
        .unwrap();
    let record = run.wait().await.unwrap();
    let download_s = download.elapsed().as_secs_f64();
    assert_eq!(record.published_files, FILES);
    let events = std::fs::read_to_string(marker).unwrap();
    assert_eq!(
        events.lines().filter(|e| e.starts_with("page:")).count(),
        10
    );
    println!(
        "ISOLATED_CATALOG discovery_s={discovery_s:.3} downloads_s={download_s:.3} files={FILES}"
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "exercises cancellation with a live paginated provider and an active file stream"]
async fn cancelling_a_page_keeps_published_files_and_drains_blocked_reads() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weft_core::diagnostics::file_io;
    let (h, plugin, request, marker, signal) = setup(200, 0, None, true, "").await;
    let frames = tokio::net::UnixListener::bind(h.root.path().join("frames.sock")).unwrap();
    let run = h.runtime.start(&request.key, plugin, vec![]).await.unwrap();
    let observation = run.observation_run_id();
    let paused = async {
        let mut message = [0; 8];
        while signal.recv(&mut message).await.unwrap() != 8 {}
        assert_eq!(u64::from_le_bytes(message), 100);
    };
    let blocked = async {
        for _ in 0..4 {
            let (mut frame, _) = frames.accept().await.unwrap();
            assert_eq!(frame.read_u64().await.unwrap(), 1024);
            frame.write_u8(1).await.unwrap();
        }
        let (mut frame, _) = frames.accept().await.unwrap();
        assert_eq!(frame.read_u64().await.unwrap(), 1024);
        frame
    };
    let mut progress = run.progress();
    let published = async {
        // A later Read can open while the preceding sealed files are still committing.
        while progress.message().await.unwrap().targets_done == 0 {}
    };
    let (_, mut frame, ()) =
        tokio::time::timeout(WAIT, async { tokio::join!(paused, blocked, published) })
            .await
            .unwrap();
    let jobs = h.runtime.jobs();
    let before = jobs
        .targets(&request.key, "", 128)
        .await
        .unwrap()
        .into_iter()
        .filter(|target| !target.source.directory && target.item_id.is_some())
        .collect::<Vec<_>>();
    assert!(!before.is_empty());
    let cancelled = tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(&request.key))
        .await
        .unwrap()
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(cancelled.state, weft_ingest::JobState::Cancelled);
    assert!(cancelled.published_files >= before.len() as u64);
    for original in &before {
        let target = jobs.target(&request.key, &original.key).await.unwrap();
        assert_eq!(target.item_id, original.item_id);
        assert_eq!(target.publication, original.publication);
        let file = target.publication.unwrap().object.file.unwrap();
        assert_eq!(
            tokio::fs::read(h.files.ready_path(&file.hash).await.unwrap())
                .await
                .unwrap()
                .len() as u64,
            file.size
        );
    }
    assert_eq!(
        tokio::time::timeout(WAIT, frame.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    let events = std::fs::read_to_string(marker).unwrap();
    let opened = events.lines().filter(|line| *line == "read").count();
    let closed = events
        .lines()
        .filter(|line| *line == "read-dropped")
        .count();
    assert_eq!(opened, closed);
    let finished = file_io::snapshot()
        .completed
        .into_iter()
        .find(|run| run.run_id == observation)
        .unwrap();
    assert!(finished.drained && finished.active.is_empty());
    println!(
        "CANCELLED_CATALOG retained={} published={} streams={} dropped={}",
        before.len(),
        cancelled.published_files,
        opened,
        closed
    );
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "kills an ingest worker after five durable pages and publishes 1000 real files on restart"]
async fn killed_at_page_five_recovers_unique_publications() {
    use std::{collections::HashSet, sync::Arc, time::Duration};
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_ingest::{Config, IngestRuntime, JobKey, JobState};
    use weft_plugin_host::{Endpoint, Executable, Host, Registration};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let socket = root.join("provider.sock");
    let paused = root.join("page.sock");
    let signal = tokio::net::UnixDatagram::bind(&paused).unwrap();
    let binary = std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap();
    let settings = [
        ("WEFT_FIXTURE_RECORDS", "1000"),
        ("WEFT_FIXTURE_PAGE_SIZE", "100"),
        ("WEFT_FIXTURE_FILE_BYTES", "1024"),
    ];
    let mut provider = tokio::process::Command::new(&binary)
        .envs(settings)
        .env(
            "WEFT_PLUGIN_PROTOCOL_VERSION",
            weft_plugin_sdk::PROTOCOL_VERSION.to_string(),
        )
        .env("WEFT_PLUGIN_SOCKET", &socket)
        .env("WEFT_FIXTURE_PAUSE_SOCKET", &paused)
        .env("WEFT_FIXTURE_PAUSE_CURSOR", "500")
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut worker = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ingest_worker_child", "--ignored", "--nocapture"])
        .env("INGEST_WORKER_ROOT", root)
        .env("INGEST_CATALOG_SOCKET", &socket)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut cursor = [0; 8];
    // Page six cannot return. The producer has already committed page five
    // and its cursor, independently of how many download workers have finished.
    tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(180), signal.recv(&mut cursor)) => {
            assert_eq!(result.unwrap().unwrap(), cursor.len());
        }
        result = worker.wait() => panic!("worker exited before checkpoint: {result:?}"),
        result = provider.wait() => panic!("provider exited before checkpoint: {result:?}"),
    }
    assert_eq!(u64::from_le_bytes(cursor), 500);
    worker.kill().await.unwrap();
    provider.kill().await.unwrap();
    let store = Arc::new(
        fixture_store::open(&format!("sqlite:{}", root.join("state.db").display()))
            .await
            .unwrap(),
    );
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
            max_staging_bytes: SIZE * 4,
        },
    )
    .await
    .unwrap();
    let key = JobKey {
        namespace: "abrupt-stop".into(),
        command_id: "one".into(),
    };
    let jobs = runtime.jobs();
    let before = jobs.query(&key).await.unwrap().into_full().unwrap();
    assert_eq!(
        (
            before.state,
            before.paused_by_user,
            before.attempt,
            before.targets
        ),
        (JobState::Paused, false, 1, 501)
    );
    assert!(before.lease_until_ms.is_none());
    let root_key = before.root_target.as_ref().unwrap();
    assert_eq!(jobs.target(&key, root_key).await.unwrap().cursor, cursor);
    let marker = root.join("restart.events");
    let mut exe = Executable::new(binary);
    exe.env
        .extend(settings.map(|(name, value)| (name.into(), value.into())));
    exe.env
        .insert("WEFT_FIXTURE_MARKER".into(), marker.as_os_str().to_owned());
    let host = Host::new();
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
    let completed = runtime
        .start(&key, plugin, Vec::new())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        (
            completed.attempt,
            completed.targets,
            completed.published_files
        ),
        (2, 1001, 1000)
    );
    let pages = std::fs::read_to_string(marker)
        .unwrap()
        .lines()
        .filter(|event| event.starts_with("page:"))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert_eq!(
        pages,
        (500..1000)
            .step_by(100)
            .map(|i| format!("page:{i}:{}", i + 100))
            .collect::<Vec<_>>()
    );
    let mut target_ids = HashSet::new();
    let mut item_ids = HashSet::new();
    let mut after = String::new();
    loop {
        let page = jobs.targets(&key, &after, 128).await.unwrap();
        let Some(last) = page.last() else { break };
        after.clone_from(&last.key);
        for target in page.into_iter().filter(|t| !t.source.directory) {
            assert!(target.publication.is_some());
            assert!(target_ids.insert(target.source.id));
            assert!(item_ids.insert(target.item_id.unwrap()));
        }
    }
    assert_eq!(
        target_ids,
        (0..FILES).map(|i| format!("file-{i}")).collect()
    );
    assert_eq!(item_ids.len(), FILES as usize);
    println!(
        "CATALOG_RECOVERY cursor=500 first_run_files={} restart_pages={} targets={} unique_items={}",
        before.published_files,
        pages.len(),
        target_ids.len(),
        item_ids.len()
    );
    runtime.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    drop(runtime);
    drop(files);
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
}

#[cfg(feature = "postgres")]
async fn committed(
    stats: &weft_storage::sea_orm::DatabaseConnection,
    name: &str,
    after_disconnect: bool,
) -> i64 {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    let query = Query::select()
        .column(Alias::new("xact_commit"))
        .column(Alias::new("numbackends"))
        .from(Alias::new("pg_stat_database"))
        .and_where(Expr::col(Alias::new("datname")).eq(name))
        .to_owned();
    tokio::time::timeout(WAIT, async {
        loop {
            let row = stats.query_one(&query).await.unwrap().unwrap();
            if !after_disconnect || row.try_get::<i32>("", "numbackends").unwrap() == 0 {
                return row.try_get("", "xact_commit").unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("workload database still has connected backends")
}

#[cfg(feature = "postgres")]
async fn flush_preflight_stats(store: &weft_storage::Store) {
    use weft_storage::sea_orm::{
        ConnectionTrait, TransactionTrait,
        sea_query::{Alias, Func, Query},
    };
    let connection = store.connection();
    let slots = connection
        .get_postgres_connection_pool()
        .options()
        .get_max_connections();
    let mut backends = Vec::new();
    for _ in 0..slots {
        backends.push(connection.begin().await.unwrap());
    }
    let flush = Query::select()
        .expr(Func::cust(Alias::new("pg_stat_force_next_flush")))
        .to_owned();
    // Holding every connection guarantees that validation queries on earlier
    // backends reach the baseline. Rolling back adds no committed transaction.
    for backend in backends {
        backend.query_one(&flush).await.unwrap().unwrap();
        backend.rollback().await.unwrap();
    }
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "compares actual single and concurrent transfer throughput on isolated PostgreSQL"]
async fn four_postgres_transfers() {
    use futures::future::join_all;
    use std::{sync::Arc, time::Duration};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_ingest::{Config, IngestRuntime, JobKey};
    use weft_plugin_host::{Endpoint, Executable, Host, Registration};
    use weft_storage::items::ItemSpaceKey;

    let database = std::env::var("WEFT_TEST_DATABASE_URL").unwrap();
    fixture_store::migrate(&database).await.unwrap();
    let store = fixture_store::open(&database).await.unwrap();
    use weft_storage::sea_orm::{
        ConnectionTrait, Database,
        sea_query::{Alias, Func, Query},
    };
    let stats = Database::connect(std::env::var("WEFT_TEST_PG_STATS_URL").unwrap())
        .await
        .unwrap();
    let db_query = Query::select()
        .expr_as(
            Func::cust(Alias::new("current_database")),
            Alias::new("name"),
        )
        .to_owned();
    let name: String = store
        .connection()
        .query_one(&db_query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "name")
        .unwrap();
    let observer: String = stats
        .query_one(&db_query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "name")
        .unwrap();
    assert_ne!(
        name, observer,
        "statistics queries require a separate database"
    );
    let node = store.identity().await.unwrap();
    store.close().await.unwrap();
    let mut speeds = Vec::new();
    let mut commit_rates = Vec::new();
    for (group, (parallel, paced, jobs, mib)) in [
        (false, false, 0, 8_u64),
        (false, false, 4, 8),
        (true, false, 4, 8),
        (false, true, 4, 8),
        (true, true, 4, 8),
        (true, true, 8, 8),
        // Eight complete 64 MiB read windows exercise sustained transfers
        // including restart checkpoints as well as fixed submission/publication costs.
        (true, true, 8, 512),
    ]
    .into_iter()
    .enumerate()
    {
        let store = Arc::new(fixture_store::open(&database).await.unwrap());
        let root = tempfile::Builder::new()
            .prefix("s1-pg-")
            .tempdir_in("/tmp")
            .unwrap();
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(root.path().join("cas")).unwrap(),
        ));
        let runtime = IngestRuntime::open(
            store.clone(),
            files.clone(),
            root.path().join("staging"),
            Config {
                lease_ms: 10_000,
                call_timeout: WAIT,
                max_staging_bytes: (mib * jobs as u64 + 1) << 20,
            },
        )
        .await
        .unwrap();
        let host = Host::new();
        let gate = root.path().join("frames");
        let listener = tokio::net::UnixListener::bind(&gate).unwrap();
        let finished = weft_plugin_sdk::CancellationToken::new();
        let transfer_end = finished.clone();
        let pacing = tokio::spawn(async move {
            if !paced {
                return;
            }
            let mut producers = tokio::task::JoinSet::new();
            loop {
                let (mut producer, _) = tokio::select! {
                    _ = transfer_end.cancelled() => break,
                    accepted = listener.accept() => accepted.unwrap(),
                };
                producers.spawn(async move {
                    // An independent source supplies at most one 64 KiB frame per tick.
                    let mut clock = tokio::time::interval(Duration::from_millis(8));
                    clock.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    let mut last = 0;
                    while let Ok(end) = producer.read_u64().await {
                        assert!(end > last);
                        last = end;
                        clock.tick().await;
                        producer.write_u8(1).await.unwrap();
                    }
                    assert!(last >= 8 << 20);
                });
            }
            while let Some(result) = producers.join_next().await {
                result.unwrap();
            }
        });
        let mut batch = Vec::new();
        let mut bytes = 0u64;
        for index in 0..jobs {
            // Distinct lengths produce independent CAS objects for every measurement.
            let size = (mib << 20) + (group * 8 + index) as u64;
            bytes += size;
            let plugin_id = format!("throughput-{index}");
            let mut exe = Executable::new(std::env::var_os("WEFT_PROTOCOL_FIXTURE_BIN").unwrap());
            exe.env.extend([
                ("WEFT_FIXTURE_ID".into(), plugin_id.clone().into()),
                ("WEFT_FIXTURE_FILE_BYTES".into(), size.to_string().into()),
                ("WEFT_FIXTURE_CHUNK_BYTES".into(), "65536".into()),
            ]);
            if paced {
                exe.env.insert(
                    "WEFT_FIXTURE_FRAME_GATE".into(),
                    gate.as_os_str().to_owned(),
                );
            }
            let plugin = host
                .register(Registration {
                    plugin_id: plugin_id.clone(),
                    artifact: "fixture-v1".into(),
                    endpoint: Endpoint::Executable(exe),
                    startup_timeout: WAIT,
                    shutdown_timeout: WAIT,
                })
                .await
                .unwrap();
            let id = uuid::Uuid::now_v7().to_string();
            let request = SubmitJob {
                key: JobKey {
                    namespace: "transfer-throughput".into(),
                    command_id: id.clone(),
                },
                publication_scope: id.clone(),
                target_node: node.clone(),
                plugin_id,
                artifact: "fixture-v1".into(),
                max_file_bytes: size,
                expected_root: None,
                parent_item_id: None,
                space: ItemSpaceKey {
                    app_id: "fixture".into(),
                    workspace_id: id,
                },
                source: "file-0".into(),
                name: "data".into(),
            };
            batch.push((request, plugin));
        }
        flush_preflight_stats(&store).await;
        let before = committed(&stats, &name, false).await;
        let start = Instant::now();
        let work = batch.into_iter().map(|(request, plugin)| {
            let runtime = &runtime;
            async move {
                runtime.submit(request.clone()).await.unwrap();
                let result = runtime
                    .start(&request.key, plugin, vec![])
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert_eq!(result.published_bytes, request.max_file_bytes);
            }
        });
        if parallel {
            join_all(work).await;
        } else {
            for task in work {
                task.await;
            }
        }
        let elapsed = start.elapsed().as_secs_f64();
        finished.cancel();
        pacing.await.unwrap();
        runtime.close().await.unwrap();
        host.close().await.unwrap();
        files.close().await.unwrap();
        drop(runtime);
        // Pool close returns before PostgreSQL finishes all backend exits. Wait on the
        // separate observer database for the server's final counters, outside elapsed.
        Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
        let delta = committed(&stats, &name, true).await - before;
        if jobs == 0 {
            println!("PG_CONTROL jobs=0 xact_commit_delta={delta}");
            assert_eq!(
                delta, 0,
                "startup or observation leaked into the job window"
            );
            continue;
        }
        if jobs == 8 {
            assert!(delta > 0);
            let actual_rate = delta as f64 / elapsed;
            commit_rates.push((mib, actual_rate));
            println!(
                "PG_COMMIT jobs={jobs} mib_per_job={mib} xact_commit_delta={delta} seconds={elapsed:.4} commits_per_second={actual_rate:.4}"
            );
        }
        let mibps = bytes as f64 / 1048576. / elapsed;
        println!(
            "PG_DOWNLOAD concurrent={parallel} paced={paced} bytes={bytes} seconds={elapsed:.4} mib_per_s={mibps:.4}"
        );
        speeds.push(mibps);
    }
    println!(
        "PG_SPEEDUP native={:.4} paced={:.4}",
        speeds[1] / speeds[0],
        speeds[3] / speeds[2]
    );
    stats.close().await.unwrap();
    assert!(
        speeds[1] / speeds[0] >= 3.0 && speeds[3] / speeds[2] >= 3.0,
        "four-job throughput multiplier (native {:.4}, paced {:.4})",
        speeds[1] / speeds[0],
        speeds[3] / speeds[2]
    );
    assert!(
        commit_rates.iter().all(|(_, rate)| *rate <= 8.0),
        "total commits per second by MiB/job: {commit_rates:?}"
    );
}
