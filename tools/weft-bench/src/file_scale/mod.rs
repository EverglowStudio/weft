mod fixture;
mod http;
mod remote;

use http::Resources;
use remote::ObservedRemote;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    future::Future,
    path::Path,
    time::{Duration, Instant},
};
use weft_core::{
    files::{
        CHECKPOINT_BYTES, CHUNK_SIZE, DOWNLOAD_CONCURRENCY, FileError, MAX_FILE_SIZE,
        MAX_MANIFEST_PAGE_CHUNKS, Manifest, TransferPhase,
    },
    managed_files::ManagedFileError,
};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
type Phases = BTreeMap<&'static str, f64>;
const MIB: u64 = 1024 * 1024;
const CONCURRENCY: u64 = DOWNLOAD_CONCURRENCY as u64;
const WAIT: Duration = Duration::from_secs(60);
const USAGE: &str = "用法：file_scale --size-mib N\nN 为正整数，每次运行仅测一个文件、输出一份 JSON；样本重复由外部 runner 执行。";

fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

fn options() -> Result<Option<u64>> {
    let mut args = std::env::args().skip(1);
    let flag = args.next().ok_or_else(|| std::io::Error::other(USAGE))?;
    if flag == "--help" || flag == "-h" {
        require(args.next().is_none(), USAGE)?;
        eprintln!("{USAGE}");
        return Ok(None);
    }
    require(flag == "--size-mib", USAGE)?;
    let raw = args.next().ok_or_else(|| std::io::Error::other(USAGE))?;
    require(
        !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()),
        USAGE,
    )?;
    let mib: u64 = raw.parse()?;
    let size = mib
        .checked_mul(MIB)
        .ok_or_else(|| std::io::Error::other("size overflows u64"))?;
    require(
        mib > 0 && size <= MAX_FILE_SIZE && args.next().is_none(),
        USAGE,
    )?;
    Ok(Some(size))
}

async fn timed<T, E: std::fmt::Display>(
    phases: &mut Phases,
    name: &'static str,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> Result<T> {
    require(!phases.contains_key(name), "duplicate measurement phase")?;
    let start = Instant::now();
    let result = operation.await;
    phases.insert(name, start.elapsed().as_secs_f64() * 1000.0);
    result.map_err(|error| std::io::Error::other(format!("{name}: {error}")).into())
}

async fn verify(path: std::path::PathBuf, manifest: &Manifest) -> Result<()> {
    let manifest = manifest.clone();
    tokio::task::spawn_blocking(move || fixture::verify(&path, &manifest)).await?
}

async fn workload(
    directory: &Path,
    size: u64,
    resources: &mut Resources,
    phases: &mut Phases,
) -> Result<Value> {
    let input_path = directory.join("input.bin");
    let source = input_path.clone();
    let expected = timed(phases, "fixture_write", async move {
        tokio::task::spawn_blocking(move || fixture::write(&source, size)).await?
    })
    .await?;
    let (source_owner, source_store) =
        timed(phases, "source_open", resources.open(directory, "source")).await?;
    let manifest = timed(
        phases,
        "import",
        source_owner.files()?.import_file(&input_path),
    )
    .await?;
    require(
        manifest == expected,
        "import changed the input identity or size",
    )?;
    manifest.validate()?;
    timed(
        phases,
        "source_verify",
        verify(
            directory
                .join("source-cas")
                .join("objects")
                .join(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(&manifest.hash),
            &expected,
        ),
    )
    .await?;
    let endpoint = timed(
        phases,
        "server_ready",
        resources.listen(source_owner, source_store, &manifest),
    )
    .await?;

    let (full_owner, _) =
        timed(phases, "full_owner_open", resources.open(directory, "full")).await?;
    let full = ObservedRemote::new(endpoint.files.clone(), 0, false, Default::default());
    resources.track(full.counters.clone());
    let full_path = timed(phases, "full_download", async {
        let transfer = full_owner
            .files()?
            .download(full.clone(), &manifest.hash)
            .await?;
        let states = transfer.states();
        let path = transfer.wait().await?;
        let state = states.borrow();
        require(
            state.phase == TransferPhase::Ready
                && state.verified_bytes == size
                && state.total_bytes == size,
            "full download did not reach verified Ready",
        )?;
        Ok::<_, Error>(path)
    })
    .await?;
    full.counters.verify_complete(0, &manifest)?;
    timed(phases, "full_verify", verify(full_path, &expected)).await?;
    timed(phases, "full_owner_close", full_owner.close()).await?;
    let mut full_report = full.counters.snapshot();
    full_report["ready"] = json!(true);
    full_report["mib_per_second"] =
        json!((size as f64 / MIB as f64) / (phases["full_download"] / 1000.0));
    drop(full);
    drop(full_owner);

    let (cancel_owner, _) = timed(
        phases,
        "cancel_owner_open",
        resources.open(directory, "resume"),
    )
    .await?;
    let interrupted = ObservedRemote::new(endpoint.files.clone(), 0, true, Default::default());
    resources.track(interrupted.counters.clone());
    let (transfer, states) = timed(phases, "cancel_prefix_ready", async {
        let transfer = cancel_owner
            .files()?
            .download(interrupted.clone(), &manifest.hash)
            .await?;
        let mut states = transfer.states();
        tokio::time::timeout(WAIT, async {
            interrupted.gate_entered.cancelled().await;
            loop {
                let state = states.borrow().clone();
                require(
                    state.verified_bytes <= CHUNK_SIZE as u64,
                    "cancellation passed the gated prefix",
                )?;
                require(
                    !matches!(
                        state.phase,
                        TransferPhase::Failed | TransferPhase::Cancelled | TransferPhase::Ready
                    ),
                    "transfer terminated before the cancellation boundary",
                )?;
                if state.verified_bytes == CHUNK_SIZE as u64 {
                    return Ok::<_, Error>(());
                }
                states.changed().await?;
            }
        })
        .await??;
        Ok::<_, Error>((transfer, states))
    })
    .await?;
    timed(phases, "cancel_wait", async {
        transfer.cancel();
        require(
            matches!(
                transfer.wait().await,
                Err(ManagedFileError::File(FileError::Cancelled))
            ),
            "explicit cancellation did not return Cancelled",
        )?;
        Ok::<_, Error>(())
    })
    .await?;
    require(
        states.borrow().phase == TransferPhase::Cancelled
            && states.borrow().verified_bytes == CHUNK_SIZE as u64,
        "cancelled state did not retain the durable prefix",
    )?;
    drop(states);
    interrupted.counters.verify_closed()?;
    let mut cancelled_report = interrupted.counters.snapshot();
    cancelled_report["verified_prefix_bytes"] = json!(CHUNK_SIZE);
    cancelled_report["phase"] = json!("cancelled");
    let previous = interrupted.counters.interrupted_indices();
    drop(interrupted);
    timed(phases, "cancel_owner_close", cancel_owner.close()).await?;
    require(
        cancel_owner.lifetime().is_cancelled() && cancel_owner.files().is_err(),
        "cancelled Owner remained open",
    )?;
    drop(cancel_owner);
    let part = directory
        .join("resume-cas")
        .join("progress")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(format!("{}.part", manifest.hash));
    let blob = directory
        .join("resume-cas")
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    timed(phases, "cancel_prefix_verify", async move {
        tokio::task::spawn_blocking(move || {
            require(
                !blob.try_exists()?,
                "cancelled transfer published a complete blob",
            )?;
            fixture::verify_prefix(&part, CHUNK_SIZE as u64)
        })
        .await?
    })
    .await?;

    let (resume_owner, _) = timed(
        phases,
        "resume_owner_open",
        resources.open(directory, "resume"),
    )
    .await?;
    let resumed = ObservedRemote::new(endpoint.files.clone(), 1, false, previous);
    resources.track(resumed.counters.clone());
    let resumed_path = timed(phases, "resume_download", async {
        let transfer = resume_owner
            .files()?
            .download(resumed.clone(), &manifest.hash)
            .await?;
        let states = transfer.states();
        let path = transfer.wait().await?;
        let state = states.borrow();
        require(
            state.phase == TransferPhase::Ready
                && state.verified_bytes == size
                && state.total_bytes == size,
            "resumed download did not reach verified Ready",
        )?;
        Ok::<_, Error>(path)
    })
    .await?;
    resumed.counters.verify_complete(1, &manifest)?;
    timed(phases, "resume_verify", verify(resumed_path, &expected)).await?;
    timed(phases, "resume_owner_close", resume_owner.close()).await?;
    let mut resumed_report = resumed.counters.snapshot();
    resumed_report["ready"] = json!(true);
    resumed_report["verified_prefix_bytes"] = json!(CHUNK_SIZE);
    resumed_report["mib_per_second"] = json!(
        ((size - CHUNK_SIZE as u64) as f64 / MIB as f64) / (phases["resume_download"] / 1000.0)
    );
    drop(resumed);
    drop(resume_owner);

    let ticket = timed(
        phases,
        "open_read",
        endpoint.client.file_open_read(&manifest.hash, 300),
    )
    .await?;
    require(
        ticket.hash == expected.hash
            && ticket.size == size
            && ticket.etag == format!("\"{}\"", expected.hash),
        "read ticket differs from imported content",
    )?;
    let tail = timed(
        phases,
        "range_tail",
        endpoint.range(&ticket, size - 4096, size, true),
    )
    .await?;
    let boundary = (size / 2 / CHUNK_SIZE as u64) * CHUNK_SIZE as u64;
    let cross = timed(
        phases,
        "range_cross_chunk",
        endpoint.range(&ticket, boundary - 31, boundary + 33, false),
    )
    .await?;

    Ok(json!({
        "schema_version": 1, "suite": "file_scale", "size_bytes": size,
        "parameters": {
            "chunk_size": CHUNK_SIZE, "manifest_page_chunks": MAX_MANIFEST_PAGE_CHUNKS,
            "download_concurrency": CONCURRENCY, "checkpoint_bytes": CHECKPOINT_BYTES,
            "fixture_buffer_bytes": fixture::BUFFER_BYTES, "runtime_threads": 2,
            "cancel_gate_chunk": 1, "cancel_verified_prefix_chunks": 1,
            "tail_range_bytes": 4096, "cross_chunk_range_bytes": 64,
            "size_mib": size / MIB, "sample_count": 1
        },
        "input": { "blake3": expected.hash, "bytes_written": size,
            "pattern": "splitmix64_word_offsets_v1", "seed_hex": format!("{:016x}", fixture::SEED),
            "sequentially_written": true, "fsync_completed": true, "sparse": false },
        "transfers": { "full": full_report, "cancelled": cancelled_report, "resumed": resumed_report },
        "range": { "ticket_size": ticket.size, "tail": tail, "cross_chunk": cross },
        "assertions": {
            "import_matches_input": true, "source_blob_verified": true, "full_blob_verified": true,
            "cancelled_after_durable_prefix": true, "cancelled_not_published": true,
            "cancelled_owner_closed_before_reopen": true, "resumed_blob_verified": true,
            "resume_skipped_verified_prefix": true, "bounded_chunk_concurrency": true,
            "no_duplicate_requests_within_attempt": true, "range_payloads_verified": true
        },
        "phase_boundaries": boundaries(),
        "measurement_scope": {
            "transport": "authenticated localhost plaintext HTTP/Connect; no TLS or WAN",
            "download": "Owner-managed FileClient transfer to verified durable CAS Ready",
            "counters": "client-side FileRemote calls around real HTTP, including the cancellation gate; delivered means returned to the downloader, not committed or fsynced",
            "repeat": "duplicate_requests counts repeats within an attempt; resumed repeated_received_chunks counts HTTP payloads already received before cancellation, including uncommitted prefetch",
            "memory": "external process CPU/RSS includes all Owners, HTTP clients, fixture generation and independent verification",
            "reopen": "new Owner and FileStore after awaited Owner close; no process restart or OS cache flush",
            "range_io": "HTTP latency and payload verification only; no public FileHttp I/O counters in this fixture's API contract",
            "statistics": "one sample; no warmup, percentiles or baseline comparison"
        }
    }))
}

fn boundaries() -> Value {
    json!({
        "fixture_write": "create input, generate and write every byte with a 256 KiB buffer while computing expected BLAKE3, fsync file and parent; no sparse allocation",
        "source_open": "open source CAS and SQLite Owner, attach ManagedFiles",
        "import": "enqueue Owner-managed import through verified durable publication; excludes fixture generation and independent reread",
        "source_verify": "independently stream source CAS blob and compare length/BLAKE3 against generated input",
        "server_ready": "bind authenticated loopback listener, spawn server and create clients; finish one real FileClient manifest RPC and verify identity",
        "full_owner_open": "open fresh destination CAS and SQLite Owner, attach ManagedFiles",
        "full_download": "enqueue managed download through Ready; includes manifest pages, all real HTTP chunk RPCs, writes, fsyncs and final whole-file verification",
        "full_verify": "independently stream full destination and compare length/BLAKE3",
        "full_owner_close": "await complete destination Owner close, including ManagedFiles and database",
        "cancel_owner_open": "open fresh resumable destination CAS and SQLite Owner, attach ManagedFiles",
        "cancel_prefix_ready": "enqueue real HTTP download until chunk 1 has reached the post-HTTP gate AND the first durable chunk is visible in progress",
        "cancel_wait": "explicit ManagedTransfer cancel through its awaited Cancelled result, including durable prefix cleanup",
        "cancel_owner_close": "await cancelled destination Owner close before creating another Owner or FileStore",
        "cancel_prefix_verify": "after Owner close check that blob is absent and part contains exactly the expected first chunk",
        "resume_owner_open": "open a new FileStore and SQLite Owner at the same destination, attach new ManagedFiles",
        "resume_download": "enqueue resumed managed download through Ready; includes local prefix revalidation, missing HTTP suffix and final verification/fsync/publication",
        "resume_verify": "independently stream resumed destination and compare length/BLAKE3",
        "resume_owner_close": "await reopened destination Owner close",
        "open_read": "authenticated Client file_open_read RPC through validated ticket; no media body",
        "range_tail": "HTTP suffix GET through complete body; includes header and byte-by-byte payload validation",
        "range_cross_chunk": "HTTP GET spanning two CAS chunks through complete body; includes header and byte-by-byte payload validation",
        "final_close": "close every tracked client and Owner, cancel/join server, check active counters and reacquire CAS writer locks; drop retained transports",
        "tempdir_cleanup": "remove the sample directory after all close/join barriers"
    })
}

pub(super) async fn run() -> Result<()> {
    let Some(size) = options()? else {
        return Ok(());
    };
    require(
        CHUNK_SIZE == fixture::BUFFER_BYTES
            && MAX_MANIFEST_PAGE_CHUNKS == 256
            && DOWNLOAD_CONCURRENCY == 8
            && CHECKPOINT_BYTES == 4 * MIB,
        "file_scale requires the frozen file-transfer protocol parameters",
    )?;
    let directory = tempfile::tempdir()?;
    let mut resources = Resources::default();
    let mut phases = Phases::new();
    let result = workload(directory.path(), size, &mut resources, &mut phases).await;
    let start = Instant::now();
    let closed = resources.close().await;
    let evidence = resources.evidence().await;
    drop(resources);
    phases.insert("final_close", start.elapsed().as_secs_f64() * 1000.0);
    let removed = timed(&mut phases, "tempdir_cleanup", async move {
        tokio::task::spawn_blocking(move || directory.close()).await??;
        Ok::<_, Error>(())
    })
    .await;
    // Cleanup is already attempted before propagating any workload failure.
    if let Err(error) = &closed {
        eprintln!("资源关闭失败：{error}");
    }
    if let Err(error) = &removed {
        eprintln!("临时目录清理失败：{error}");
    }
    let mut report = result?;
    closed?;
    let mut evidence = evidence?;
    removed?;
    evidence["tempdir_removed"] = json!(true);
    report["resources"] = evidence;
    report["phases_ms"] = serde_json::to_value(phases)?;
    report["assertions"]["resources_closed"] = json!(true);
    report["assertions"]["tempdir_removed"] = json!(true);
    println!("{}", serde_json::to_string(&report)?);
    Ok(())
}
