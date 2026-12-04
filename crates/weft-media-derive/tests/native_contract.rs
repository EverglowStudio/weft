#![cfg(unix)]
#[path = "../../weft-ingest/tests/support/store.rs"]
mod fixture_store;
mod progress;
mod remux_dts;
mod support;
mod video_probe;
use std::{path::PathBuf, time::Duration};
use support::*;
use weft_media_derive::*;
use weft_plugin_host::{Attempt, Host};
use weft_plugin_sdk::{DiscoverRequest, ReadRequest};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed media fixture corpus and real FFmpeg/FFprobe required"]
async fn real_ffmpeg_to_ingest_ready_remux_proxy_and_completed_reuse() {
    let h = Harness::open(false).await;
    let remux = h
        .request(
            "video-tracks",
            Operation::Remux {
                container: Container::Matroska,
                streams: vec![0, 1, 2, 3],
            },
        )
        .await;
    let original = sha256(&sample("video-tracks"));
    let ready = h.run(&remux).await;
    assert_ne!(ready.file.hash, remux.source.hash);
    let duplicate = h.run(&remux).await;
    assert!(duplicate.reused && duplicate.report.is_none());
    assert_eq!(duplicate.item_id, ready.item_id);
    assert_eq!(duplicate.file, ready.file);
    assert_eq!(sha256(&sample("video-tracks")), original);
    let completed = start(
        h.runtime.clone(),
        h.submit(&remux).await,
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    let still_ready = expect_ready(completed.cancel_and_wait().await.unwrap());
    assert_eq!(still_ready.file, ready.file);
    assert_eq!(still_ready.job.state, weft_ingest::JobState::Completed);
    let mp4 = h
        .request(
            "video-1080p",
            Operation::Remux {
                container: Container::Mp4,
                streams: vec![0, 1],
            },
        )
        .await;
    h.run(&mp4).await;
    let first = h.request("video-1080p", proxy(640)).await;
    let second = h.request("video-1080p", proxy(1280)).await;
    let first = h.run(&first).await;
    let second = h.run(&second).await;
    assert_ne!(first.file.hash, second.file.hash);
    assert_ne!(first.item_id, second.item_id);
    // VFR display PTS and long-GOP frame counts are checked by the real validator.
    h.run(&h.request("video-vfr", proxy(640)).await).await;
    h.run(&h.request("video-long-gop", proxy(640)).await).await;
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real FFmpeg, media fixture corpus and SQLite/ingest compact replay"]
async fn completed_compaction_replays_original_receipt_without_provider() {
    use weft_ingest::{JobRecord, JobState};

    let h = Harness::open(false).await;
    let request = h
        .request(
            "video-tracks",
            Operation::Remux {
                container: Container::Matroska,
                streams: vec![0, 1, 2, 3],
            },
        )
        .await;
    let ready = h.run(&request).await;
    let submitted = h.submit(&request).await;
    assert!(!ready.reused && ready.report.is_some());
    assert_eq!(ready.job.request, submitted);
    assert_eq!(ready.job.state, JobState::Completed);
    let root = h
        .runtime
        .jobs()
        .target(&submitted.key, ready.job.root_target.as_deref().unwrap())
        .await
        .unwrap();
    let publication = root.publication.unwrap();
    assert_eq!(publication.object.item_id, ready.item_id);
    assert_eq!(publication.object.file.as_ref(), Some(&ready.file));

    // No provider or tool is available to replay any terminal result.
    let executable = h._root.path().join("provider-must-not-start");
    let config = WorkerConfig {
        cas_root: h.config.cas_root.clone(),
        scratch_root: h._root.path().join("uncreated-scratch"),
        tools: ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: None,
            vipsheader: None,
            ..Default::default()
        },
    };
    let full = start(
        h.runtime.clone(),
        submitted.clone(),
        config.clone(),
        executable.clone(),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    let reused = expect_ready(
        tokio::time::timeout(WAIT, full.wait())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(reused.job, ready.job);
    assert_eq!(reused.request, request);
    assert_eq!(reused.item_id, ready.item_id);
    assert_eq!(reused.file, ready.file);
    assert!(reused.reused && reused.report.is_none());

    let receipt = tokio::time::timeout(WAIT, h.runtime.compact_completed(&submitted.key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.key, submitted.key);
    assert_eq!(receipt.request_digest, submitted.digest().unwrap());
    assert_eq!(receipt.root, publication.object.reference);
    assert_eq!(receipt.root_item_id, ready.item_id);
    assert_eq!(receipt.root_object_revision, publication.object.revision);
    assert_eq!(receipt.targets, ready.job.targets);
    assert_eq!(receipt.placements, ready.job.placements);
    assert_eq!(receipt.published_files, ready.job.published_files);
    assert_eq!(receipt.published_bytes, ready.job.published_bytes);
    assert!(
        h.runtime
            .jobs()
            .targets(&submitted.key, "", 2)
            .await
            .unwrap()
            .is_empty(),
        "SQL compaction must actually remove the original detail"
    );
    let compacted = JobRecord::Compacted(receipt.clone());
    assert_compact_replay(&h, &submitted, &config, &executable, &receipt).await;
    let mut changed_scope = submitted.clone();
    changed_scope.publication_scope = "unrelated-publication".into();
    let mut pinned_output = submitted.clone();
    pinned_output.expected_root = Some(root.source);
    let mut changed_request = request.clone();
    changed_request.source.version.push_str("-changed");
    let mut changed_source = submitted.clone();
    changed_source.source = changed_request.canonical().unwrap();
    for altered in [changed_scope, pinned_output, changed_source] {
        assert!(matches!(
            start(
                h.runtime.clone(),
                altered,
                config.clone(),
                executable.clone(),
                h.files.acquire_use().await.unwrap(),
            ),
            Err(Error::Invalid("derivation publication identity/executable"))
        ));
    }
    assert_eq!(
        h.runtime.jobs().query(&submitted.key).await.unwrap(),
        compacted
    );
    assert_eq!(
        tokio::time::timeout(WAIT, h.runtime.compact_completed(&submitted.key))
            .await
            .unwrap()
            .unwrap(),
        receipt
    );
    assert!(!config.scratch_root.exists());
    assert!(!executable.exists());
    h.files.ready_path(&ready.file.hash).await.unwrap();
    h.files.ready_path(&request.source.hash).await.unwrap();
    h.close(false).await;
}

async fn assert_compact_replay(
    h: &Harness,
    submitted: &weft_ingest::SubmitJob,
    config: &WorkerConfig,
    executable: &std::path::Path,
    receipt: &weft_ingest::CompletedJobReceipt,
) {
    let expected = weft_ingest::JobRecord::Compacted(receipt.clone());
    assert_eq!(
        tokio::time::timeout(WAIT, h.runtime.submit(submitted.clone()))
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    for cancel in [false, true] {
        let run = start(
            h.runtime.clone(),
            submitted.clone(),
            config.clone(),
            executable.to_owned(),
            h.files.acquire_use().await.unwrap(),
        )
        .unwrap();
        let outcome = if cancel {
            tokio::time::timeout(WAIT, run.cancel_and_wait()).await
        } else {
            tokio::time::timeout(WAIT, run.wait()).await
        }
        .unwrap()
        .unwrap();
        let DerivationOutcome::Compacted(actual) = outcome else {
            panic!("expected original compacted receipt, got {outcome:?}");
        };
        assert_eq!(&actual, receipt);
        assert_eq!(
            h.runtime.jobs().query(&submitted.key).await.unwrap(),
            expected
        );
    }
    assert_eq!(
        tokio::time::timeout(WAIT, h.runtime.cancel_and_wait(&submitted.key))
            .await
            .unwrap()
            .unwrap(),
        expected
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real tools, fixed corpus and bundled Pillow required"]
async fn real_vips_png_orientation_alpha_roi_and_large_inputs() {
    let h = Harness::open(true).await;
    for identity in [
        "image-rgb",
        "image-orientation",
        "image-alpha",
        "image-icc",
        "image-animation",
        "image-large-strip",
        "image-large-tile",
    ] {
        let request = h
            .request(identity, Operation::Thumbnail { max_edge: 1024 })
            .await;
        let ready = h.run(&request).await;
        let path = h.files.ready_path(&ready.file.hash).await.unwrap();
        let source = sample(identity);
        pillow_oracle(&source, &path, None);
        assert!(ready.file.size <= MAX_IMAGE_OUTPUT_BYTES);
        let report = ready.report.unwrap();
        assert!(u64::from(report.width.unwrap()) * u64::from(report.height.unwrap()) <= 4_194_304);
    }
    let region = Region {
        x: 40,
        y: 70,
        width: 120,
        height: 80,
    };
    let request = h
        .request(
            "image-orientation",
            Operation::Tile {
                region,
                max_edge: 1024,
            },
        )
        .await;
    let ready = h.run(&request).await;
    let output = h.files.ready_path(&ready.file.hash).await.unwrap();
    pillow_oracle(&sample("image-orientation"), &output, Some(region));
    assert_eq!(
        (
            ready.report.as_ref().unwrap().width,
            ready.report.as_ref().unwrap().height
        ),
        (Some(120), Some(80))
    );
    h.close(false).await;
}

fn pillow_oracle(source: &std::path::Path, output: &std::path::Path, region: Option<Region>) {
    let code = r#"
import io, json, sys
from PIL import Image, ImageChops, ImageCms, ImageOps
source = Image.open(sys.argv[1]); source.seek(0)
original = ImageOps.exif_transpose(source).convert('RGBA')
region = json.loads(sys.argv[3])
if region is not None:
    x,y,w,h = [region[k] for k in ('x','y','width','height')]
    original = original.crop((x,y,x+w,y+h))
result = Image.open(sys.argv[2]); result.load()
assert result.format == 'PNG' and result.mode == 'RGBA'
assert result.getexif().get(274,1) == 1
assert result.info.get('icc_profile')
assert 'srgb' in ImageCms.getProfileName(ImageCms.ImageCmsProfile(io.BytesIO(result.info['icc_profile']))).lower()
factor = min(1.0,1024/max(original.size))
assert result.size == tuple(round(d*factor) for d in original.size), (result.size, original.size)
if factor == 1.0:
    assert result.getchannel('A').tobytes() == original.getchannel('A').tobytes()
    # JPEG decoder/ICC integer rounding differs by a few code values across
    # libjpeg/Pillow/libvips; orientation and crop must still match every pixel.
    diff = ImageChops.difference(result.convert('RGB'), original.convert('RGB'))
    # Fully transparent RGB has no displayed colour; alpha itself is exact above.
    visible = original.getchannel('A').point(lambda value: 255 if value else 0)
    diff = ImageChops.multiply(diff, visible.convert('RGB'))
    assert max(v[1] for v in diff.getextrema()) <= 3
print(json.dumps({'width':result.width,'height':result.height,'alpha':result.getchannel('A').getextrema(),'mode':result.mode}))
"#;
    let result = std::process::Command::new(env_path("WEFT_M10_PYTHON"))
        .args(["-c", code])
        .arg(source)
        .arg(output)
        .arg(serde_json::to_string(&region).unwrap())
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "Pillow oracle: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    println!("{}", String::from_utf8_lossy(&result.stdout));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real libvips, fixed media fixture corpus and SDK process"]
async fn two_resolves_pin_one_output_and_cache_capacity_is_reclaimed_on_close() {
    let h = Harness::open(true).await;
    let request = h
        .request("image-alpha", Operation::Thumbnail { max_edge: 256 })
        .await;
    let host = Host::new();
    let plugin = register(&host, &h.config).await;
    let attempt = Attempt::new("m10-two-resolves", 1).unwrap();
    let resolve = DiscoverRequest {
        target: request.canonical().unwrap(),
        ..Default::default()
    };
    let first = plugin
        .describe(&attempt, resolve.clone(), WAIT)
        .await
        .unwrap();
    let second = plugin.describe(&attempt, resolve, WAIT).await.unwrap();
    assert_eq!(
        (first.version.clone(), first.size, first.metadata.clone()),
        (second.version, second.size, second.metadata)
    );
    let report: DerivationReport = serde_json::from_slice(&first.metadata).unwrap();
    let mut stream = plugin
        .read(
            &attempt,
            ReadRequest {
                target: Some(first).into(),
                offset: 0,
                length: Some(report.output_size),
                ..Default::default()
            },
            WAIT,
        )
        .unwrap();
    let mut hash = blake3::Hasher::new();
    let mut bytes = 0_u64;
    let mut complete = false;
    while let Some(frame) = stream.message().await.unwrap() {
        assert!(frame.data.len() <= weft_plugin_sdk::MAX_CHUNK_BYTES);
        hash.update(&frame.data);
        bytes += frame.data.len() as u64;
        complete |= frame.complete;
    }
    stream.cancel_and_wait().await.unwrap();
    assert!(complete);
    assert_eq!(bytes, report.output_size);
    assert_eq!(hash.finalize().to_hex().as_str(), report.output_hash);
    for i in 1..MAX_CANDIDATES {
        let mut candidate = request.clone();
        candidate.operation = Operation::Thumbnail {
            max_edge: 256 + i as u32,
        };
        plugin
            .describe(
                &attempt,
                DiscoverRequest {
                    target: candidate.canonical().unwrap(),
                    ..Default::default()
                },
                WAIT,
            )
            .await
            .unwrap();
    }
    let mut overflow = request.clone();
    overflow.operation = Operation::Thumbnail { max_edge: 300 };
    let first_cause = match plugin
        .describe(
            &attempt,
            DiscoverRequest {
                target: overflow.canonical().unwrap(),
                ..Default::default()
            },
            WAIT,
        )
        .await
    {
        Err(weft_plugin_host::Error::Rpc(cause)) => cause,
        _ => panic!("cache overflow must return a bare RPC failure"),
    };
    assert_eq!(
        first_cause.code,
        weft_plugin_sdk::ErrorCode::ResourceExhausted
    );
    // media worker error handling preserves the earlier fatal RPC cause through a later shutdown exit.
    // Error results expose no exit status or forced flag; this checks the
    // retained public error contract, not the former exit classification.
    let assert_same_cause = |error: weft_plugin_host::Error| {
        let weft_plugin_host::Error::Rpc(cause) = error else {
            panic!("close must retain the bare capacity RPC failure");
        };
        assert_eq!(cause.code, weft_plugin_sdk::ErrorCode::ResourceExhausted);
        assert!(
            std::sync::Arc::ptr_eq(&first_cause, &cause),
            "close must retain the original RPC cause"
        );
    };
    assert_same_cause(
        host.remove(PLUGIN_ID)
            .await
            .expect_err("remove must retain the capacity failure"),
    );
    for _ in 0..2 {
        assert_same_cause(
            plugin
                .wait_exit()
                .await
                .expect_err("repeated wait_exit must retain the capacity failure"),
        );
    }
    host.close().await.unwrap();
    assert_eq!(
        std::fs::read_dir(&h.config.scratch_root).unwrap().count(),
        1
    );
    // Same root opens cleanly; real `weft-ingest` receives the explicitly retried request.
    h.run(&request).await;
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real FFmpeg cancellation and provider process reap"]
async fn cancel_real_encoder_joins_children_reclaims_scratch_and_allows_new_identity() {
    let h = Harness::open(false).await;
    let request = h.request("video-4k", proxy(1920)).await;
    let submitted = h.submit(&request).await;
    let run = start(
        h.runtime.clone(),
        submitted.clone(),
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    drop(run.watch_progress());
    let pid = until_ffmpeg(&h.config.scratch_root).await;
    let error = tokio::time::timeout(Duration::from_secs(30), run.cancel_and_wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error, Error::Cancelled),
        "unexpected cancellation/cleanup error: {error:?}"
    );
    assert!(matches!(
        run.progress().outcome,
        DerivationProgressOutcome::Interrupted
    ));
    assert_eq!(
        h.runtime
            .jobs()
            .query(&submitted.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .state,
        weft_ingest::JobState::Cancelled
    );
    let output = std::process::Command::new("/bin/ps")
        .args(["-p", &pid.to_string(), "-o", "pid="])
        .output()
        .unwrap();
    assert!(
        output.stdout.is_empty(),
        "media child still exists after cancellation barrier"
    );
    assert_eq!(
        std::fs::read_dir(&h.config.scratch_root).unwrap().count(),
        1
    );
    let retry = h.request("video-4k", proxy(640)).await;
    h.run(&retry).await;
    h.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: mismatched real tool and corrupt media must not publish Ready"]
async fn changed_tools_and_corrupt_media_fail_without_ready() {
    let h = Harness::open(false).await;
    let mut request = h.request("video-1080p", proxy(640)).await;
    if let ToolIdentity::Ffmpeg { ffmpeg, .. } = &mut request.tools {
        ffmpeg.executable_blake3 = "0".repeat(64);
    }
    let submitted = h.submit(&request).await;
    let run = start(
        h.runtime.clone(),
        submitted.clone(),
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    assert!(run.wait().await.is_err());
    assert_eq!(
        h.runtime
            .jobs()
            .query(&submitted.key)
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .published_files,
        0
    );
    let corrupt_path = env_path("WEFT_M10_CORPUS").join("support/pages/page-3-broken.png");
    assert_eq!(
        sha256(&corrupt_path),
        "cbed8e75c44a9d3618d82daae546196ea1c012e48847ffcd0c7aba32c69f4798"
    );
    let corrupt = h.files.import_file(corrupt_path).await.unwrap();
    let request = DerivationRequest {
        source: CasSource {
            hash: corrupt.hash,
            size: corrupt.size,
            version: "m02-broken-page".into(),
        },
        tools: h.identities.video.clone().unwrap(),
        operation: proxy(640),
        recipe_version: RECIPE_VERSION,
    };
    let submitted = h.submit(&request).await;
    let run = start(
        h.runtime.clone(),
        submitted.clone(),
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    assert!(run.wait().await.is_err());
    let failed = h
        .runtime
        .jobs()
        .query(&submitted.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(failed.state, weft_ingest::JobState::Failed);
    assert_eq!(failed.published_files, 0);
    assert!(
        h.runtime
            .jobs()
            .targets(&submitted.key, "", 2)
            .await
            .unwrap()
            .iter()
            .all(|target| target.intent.is_none() && target.item_id.is_none())
    );
    h.close(true).await;
}

/// Only the parent below invokes this child. It opens the real `weft-ingest` Store/CAS
/// and connects to the separately owned SDK provider; no synthetic sleep job.
#[test]
#[ignore = "subprocess entry point used only by abrupt_ingest_stop_requires_explicit_reopen"]
fn ingest_child_entry() {
    let root = env_path("WEFT_M10_CHILD_ROOT");
    let socket = env_path("WEFT_M10_CHILD_SOCKET");
    let submitted: weft_ingest::SubmitJob =
        serde_json::from_slice(&std::fs::read(root.join("request.json")).unwrap()).unwrap();
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let store = std::sync::Arc::new(
                fixture_store::open(&format!("sqlite:{}", root.join("jobs.db").display()))
                    .await
                    .unwrap(),
            );
            let files = std::sync::Arc::new(weft_core::managed_files::ManagedFiles::new(
                weft_core::files::FileStore::open(root.join("cas")).unwrap(),
            ));
            let runtime = weft_ingest::IngestRuntime::open(
                store,
                files.clone(),
                root.join("ingest"),
                weft_ingest::Config {
                    lease_ms: 1_000,
                    call_timeout: WAIT,
                    provider_capacity: Default::default(),
                    max_staging_bytes: 512 * 1024 * 1024,
                },
            )
            .await
            .unwrap();
            let host = Host::new();
            let plugin = host
                .register(weft_plugin_host::Registration {
                    plugin_id: PLUGIN_ID.into(),
                    artifact: ARTIFACT.into(),
                    endpoint: weft_plugin_host::Endpoint::DevelopmentSocket(socket),
                    startup_timeout: Duration::from_secs(10),
                    shutdown_timeout: Duration::from_secs(10),
                })
                .await
                .unwrap();
            runtime.submit(submitted.clone()).await.unwrap();
            runtime
                .start(&submitted.key, plugin, Vec::new())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            runtime.close().await.unwrap();
            host.close().await.unwrap();
            files.close().await.unwrap();
        });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real process SIGKILL, expired SQL claim, FFmpeg and explicit reopen"]
async fn abrupt_ingest_stop_requires_explicit_reopen() {
    use std::sync::Arc;
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_ingest::jobs::JobStore;
    use weft_ingest::{Config, IngestRuntime, JobState};
    use weft_plugin_sdk::{CancellationToken, Server};
    use weft_storage::items::ItemSpaceKey;
    let root = tempfile::tempdir().unwrap();
    let config = WorkerConfig {
        cas_root: root.path().join("cas"),
        scratch_root: root.path().join("derive"),
        tools: tools(false),
    };
    let cas_root = config.cas_root.clone();
    let source = sample("video-4k");
    let manifest = tokio::task::spawn_blocking(move || {
        FileStore::open(cas_root)
            .unwrap()
            .import_file(source)
            .unwrap()
    })
    .await
    .unwrap();
    let open_config = config.clone();
    let provider = tokio::task::spawn_blocking(move || MediaDerive::open(open_config))
        .await
        .unwrap()
        .unwrap();
    let request = DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: CasSource {
            hash: manifest.hash,
            size: manifest.size,
            version: "m02:4k:1".into(),
        },
        operation: proxy(1920),
        tools: provider.tools().video.clone().unwrap(),
    };
    let store = fixture_store::open(&format!("sqlite:{}", root.path().join("jobs.db").display()))
        .await
        .unwrap();
    let submitted = request
        .submit(
            store.identity().await.unwrap(),
            ItemSpaceKey {
                app_id: "media-reopen".into(),
                workspace_id: "isolated".into(),
            },
            None,
        )
        .unwrap();
    JobStore::new(&store)
        .submit(submitted.clone())
        .await
        .unwrap();
    store.close().await.unwrap();
    std::fs::write(
        root.path().join("request.json"),
        serde_json::to_vec(&submitted).unwrap(),
    )
    .unwrap();
    let socket = root.path().join("provider.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let stopping = stop.clone();
    let served = provider.clone();
    let server =
        tokio::spawn(async move { Server::new(served).unwrap().serve(listener, stopping).await });
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ingest_child_entry", "--ignored", "--nocapture"])
        .env("WEFT_M10_CHILD_ROOT", root.path())
        .env("WEFT_M10_CHILD_SOCKET", &socket)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let media_pid = until_ffmpeg(&config.scratch_root).await;
    child.start_kill().unwrap();
    let killed = child.wait().await.unwrap();
    assert!(!killed.success());
    stop.cancel();
    server.await.unwrap().unwrap();
    provider.close().await.unwrap();
    drop(provider);
    let process = std::process::Command::new("/bin/ps")
        .args(["-p", &media_pid.to_string(), "-o", "pid="])
        .output()
        .unwrap();
    assert!(
        process.stdout.is_empty(),
        "orphaned media task was not drained"
    );
    assert_eq!(std::fs::read_dir(&config.scratch_root).unwrap().count(), 1);
    let store = Arc::new(
        fixture_store::open(&format!("sqlite:{}", root.path().join("jobs.db").display()))
            .await
            .unwrap(),
    );
    let before = JobStore::new(&store)
        .query(&submitted.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(before.state, JobState::Running);
    assert_eq!(before.published_files, 0);
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(&config.cas_root).unwrap(),
    ));
    let runtime = Arc::new(
        IngestRuntime::open(
            store.clone(),
            files.clone(),
            root.path().join("ingest"),
            Config {
                lease_ms: 1_000,
                call_timeout: WAIT,
                provider_capacity: Default::default(),
                max_staging_bytes: 512 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    // Opening this staging directory fences its interrupted claim. A new
    // attempt and publication still require an explicit start.
    let recovered = runtime
        .jobs()
        .query(&submitted.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(recovered.state, JobState::Paused);
    assert!(!recovered.paused_by_user);
    assert_eq!(recovered.revision, before.revision + 1);
    assert_eq!(recovered.attempt, before.attempt);
    assert_eq!(recovered.published_files, 0);
    assert_eq!(recovered.published_bytes, 0);
    let run = start(
        runtime.clone(),
        submitted.clone(),
        config,
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        files.acquire_use().await.unwrap(),
    )
    .unwrap();
    let ready = expect_ready(
        tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(ready.job.state, JobState::Completed);
    assert!(ready.job.attempt > before.attempt);
    assert_eq!(ready.job.published_files, 1);
    files.ready_path(&ready.file.hash).await.unwrap();
    files.ready_path(&request.source.hash).await.unwrap();
    runtime.close().await.unwrap();
    files.close().await.unwrap();
    drop(runtime);
    drop(files);
    Arc::try_unwrap(store)
        .ok()
        .expect("store joined")
        .close()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: fixed synthetic MP4, pinned FFmpeg/FFprobe and SQLite/ingest; --test-threads=1"]
async fn synthetic_mp4_movie_timescale_to_ingest_ready() -> Result<()> {
    use futures::FutureExt;
    use std::{fs, os::unix::fs::MetadataExt, panic::AssertUnwindSafe, sync::Arc};

    const INPUT_SHA256: &str = "5542b95ce3acdf6fac913e17f96d83c3b74ac2704c328a22ec092c2cb4146178";
    let input = env_path("WEFT_M10_TIMESCALE_FIXTURE");
    assert!(
        input.is_absolute(),
        "fixture path must be explicit and absolute"
    );
    let identity = |meta: &fs::Metadata| {
        (
            meta.dev(),
            meta.ino(),
            meta.mode(),
            meta.len(),
            meta.mtime(),
            meta.mtime_nsec(),
        )
    };
    let before = fs::symlink_metadata(&input)?;
    assert!(
        before.is_file(),
        "fixture must be a regular, non-symlink file"
    );
    assert_eq!(before.len(), 5_158);
    assert_eq!(sha256(&input), INPUT_SHA256);
    assert_eq!(identity(&before), identity(&fs::symlink_metadata(&input)?));

    let h = Harness::open(false).await;
    let mut owned = None;
    let mut imported = None;
    // Retain the real run outside assertions so a failure or observer timeout
    // still reaches its existing `weft-ingest`/provider/Host completion barrier.
    let result = AssertUnwindSafe(async {
        let manifest = h.files.import_file(&input).await.unwrap();
        assert_eq!(manifest.size, 5_158);
        let request = DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source: CasSource {
                version: manifest.hash.clone(),
                hash: manifest.hash,
                size: manifest.size,
            },
            tools: h
                .identities
                .video
                .clone()
                .ok_or(Error::Invalid("video tools absent"))?,
            operation: Operation::Remux {
                container: Container::Mp4,
                streams: vec![0],
            },
        };
        imported = Some(request.source.clone());
        println!(
            "{}",
            serde_json::json!({"case": "synthetic-mp4-movie-timescale", "request": request})
        );
        let submitted = h.submit(&request).await;
        let run = owned.insert(start(
            h.runtime.clone(),
            submitted,
            h.config.clone(),
            PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
            h.files.acquire_use().await.unwrap(),
        )?);
        let outcome = tokio::time::timeout(WAIT, run.wait())
            .await
            .map_err(|_| Error::Timeout)??;
        let ready = expect_ready(outcome);
        assert_eq!(ready.request, request);
        assert_eq!(ready.job.state, weft_ingest::JobState::Completed);
        assert_eq!(ready.job.published_files, 1);
        assert_eq!(ready.job.published_bytes, ready.file.size);
        assert!(!ready.reused);
        let report = ready.report.as_ref().expect("first-generation report");
        assert_eq!(report.output_hash, ready.file.hash);
        assert_eq!(report.output_size, ready.file.size);
        let output = h.files.ready_path(&ready.file.hash).await.unwrap();
        assert_eq!(output.metadata()?.len(), ready.file.size);
        let fact = h
            .store
            .item_local_file(&h.space, &ready.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fact.status, weft_storage::items::LocalFileStatus::Ready);
        assert_eq!(fact.verified_bytes, ready.file.size);
        assert!(!fact.selected && fact.source_pairing_id.is_none());
        assert_eq!(ready.file.media_type, "application/octet-stream");
        // The original worker verify checks all packet payloads/PTS/DTS/durations
        // and decodes the output before this real `weft-ingest` Ready publication.
        println!(
            "{}",
            serde_json::json!({"case": "synthetic-mp4-movie-timescale-ready", "ready": {
                "hash": ready.file.hash, "size": ready.file.size, "report": report
            }})
        );
        Ok::<(), Error>(())
    })
    .catch_unwind()
    .await;
    let drained = match owned {
        Some(run) => Some(run.cancel_and_wait().await),
        None => None,
    };
    let postchecks = AssertUnwindSafe(async {
        assert_eq!(sha256(&input), INPUT_SHA256);
        assert_eq!(
            identity(&before),
            identity(&fs::symlink_metadata(&input).unwrap())
        );
        if let Some(source) = imported {
            let original = h.files.ready_path(&source.hash).await.unwrap();
            assert_eq!(original.metadata().unwrap().len(), source.size);
            assert_eq!(sha256(&original), INPUT_SHA256);
        }
        if h.config.scratch_root.exists() {
            let entries = fs::read_dir(&h.config.scratch_root)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<Vec<_>>();
            assert_eq!(entries, [std::ffi::OsString::from("worker.lock")]);
            let lock = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(h.config.scratch_root.join("worker.lock"))
                .unwrap();
            lock.try_lock()
                .expect("worker/tool still holds the scratch lock");
        }
    })
    .catch_unwind()
    .await;

    // Harness::close asserts its first result. Capture all original close calls
    // first instead, so even a failing baseline drains Files and Store.
    let runtime_close = h.runtime.close().await;
    let files_close = h.files.close().await;
    let Harness {
        _root,
        runtime,
        files,
        store,
        ..
    } = h;
    drop(runtime);
    drop(files);
    let store_close = match Arc::try_unwrap(store) {
        Ok(store) => Some(store.close().await),
        Err(_) => None,
    };
    let root_path = _root.path().to_owned();
    let scratch_close = _root.close();
    eprintln!(
        "original_result={result:?}; owned_drain={drained:?}; postchecks={postchecks:?}; runtime_close={runtime_close:?}; files_close={files_close:?}; store_close={store_close:?}; scratch_close={scratch_close:?}"
    );
    let result = result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    postchecks.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert!(files_close.is_ok(), "{files_close:?}");
    assert!(
        store_close.as_ref().is_some_and(|result| result.is_ok()),
        "{store_close:?}"
    );
    assert!(scratch_close.is_ok(), "{scratch_close:?}");
    assert!(!root_path.exists(), "temporary root survived close");
    if result.is_ok() {
        assert!(runtime_close.is_ok(), "{runtime_close:?}");
        assert!(matches!(drained, Some(Ok(DerivationOutcome::Ready(_)))));
    }
    result
}
