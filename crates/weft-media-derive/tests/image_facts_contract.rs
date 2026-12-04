#![cfg(unix)]
//! Central-only real libvips/Pillow/`weft-ingest` contracts. No synthetic Ready results.
#[path = "../../weft-ingest/tests/support/store.rs"]
mod fixture_store;
use std::{
    fs, os::unix::fs::PermissionsExt, path::PathBuf, process::Command, sync::Arc, time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{IngestRuntime, JobState, SubmitJob};
use weft_media_derive::*;
use weft_storage::{Store, items::ItemSpaceKey};

const WAIT: Duration = Duration::from_secs(240);

fn env_path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central contract requires {name}; no install or skip"))
}

fn quote(path: &std::path::Path) -> String {
    format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
}

struct Harness {
    root: tempfile::TempDir,
    runtime: Arc<IngestRuntime>,
    store: Arc<Store>,
    files: Arc<ManagedFiles>,
    config: WorkerConfig,
    tools: ToolIdentity,
    space: ItemSpaceKey,
}

impl Harness {
    async fn open() -> Self {
        let root = tempfile::tempdir().unwrap();
        // The wrapper never fabricates headers: it counts real inspections and
        // can hold one actual tool process until cancellation, before exec.
        let wrapper = root.path().join("vipsheader-wrapper");
        fs::write(root.path().join("count"), "0\n").unwrap();
        fs::write(root.path().join("threshold"), "0\n").unwrap();
        fs::write(
            &wrapper,
            format!(
                r#"#!/bin/sh
exec {python} -c '
import os,pathlib,sys,time
counter,threshold,marker,gate=map(pathlib.Path,sys.argv[1:5])
real=sys.argv[5]; args=sys.argv[6:]
if args==["-a","input"]:
    count=int(counter.read_text())+1
    counter.write_text(str(count))
    if count==int(threshold.read_text()):
        marker.write_text(str(os.getpid()))
        while gate.exists(): time.sleep(0.02)
os.execv(real,[real]+args)
' {counter} {threshold} {marker} {gate} {real} "$@"
"#,
                python = quote(&env_path("WEFT_M10_PYTHON")),
                counter = quote(&root.path().join("count")),
                threshold = quote(&root.path().join("threshold")),
                marker = quote(&root.path().join("held")),
                gate = quote(&root.path().join("gate")),
                real = quote(&env_path("WEFT_M10_VIPSHEADER"))
            ),
        )
        .unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
        let paths = ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: Some(env_path("WEFT_M10_VIPS")),
            vipsheader: Some(wrapper),
            ..Default::default()
        };
        let inspect = paths.clone();
        let tools = tokio::task::spawn_blocking(move || inspect_tools(&inspect))
            .await
            .unwrap()
            .unwrap()
            .image
            .unwrap();
        let config = WorkerConfig {
            cas_root: root.path().join("cas"),
            scratch_root: root.path().join("scratch"),
            tools: paths,
        };
        let files = Arc::new(ManagedFiles::new(
            FileStore::open(&config.cas_root).unwrap(),
        ));
        let store = Arc::new(
            fixture_store::open(&format!("sqlite:{}", root.path().join("jobs.db").display()))
                .await
                .unwrap(),
        );
        let runtime = Arc::new(
            IngestRuntime::open(
                store.clone(),
                files.clone(),
                root.path().join("ingest"),
                weft_ingest::Config {
                    lease_ms: 1_000,
                    call_timeout: WAIT,
                    provider_capacity: Default::default(),
                    max_staging_bytes: MAX_SOURCE_BYTES,
                },
            )
            .await
            .unwrap(),
        );
        Self {
            root,
            runtime,
            store,
            files,
            config,
            tools,
            space: ItemSpaceKey {
                app_id: "image-facts-contract".into(),
                workspace_id: uuid::Uuid::now_v7().to_string(),
            },
        }
    }

    async fn request(&self, orientation: u32, operation: Operation) -> DerivationRequest {
        let source = self.root.path().join(format!("source-{orientation}.jpg"));
        let result = Command::new(env_path("WEFT_M10_PYTHON"))
            .args([
                "-c",
                r#"
from PIL import Image
import sys
im = Image.new('RGB', (600,400))
im.putdata([(x%256,y%256,(x^y)%256) for y in range(400) for x in range(600)])
exif = Image.Exif(); exif[274] = int(sys.argv[2])
im.save(sys.argv[1], quality=95, subsampling=0, exif=exif)
"#,
            ])
            .arg(&source)
            .arg(orientation.to_string())
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .output()
            .unwrap();
        assert!(result.status.success(), "real EXIF fixture creation failed");
        let manifest = self.files.import_file(&source).await.unwrap();
        DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source: CasSource {
                hash: manifest.hash,
                size: manifest.size,
                version: "caller-label-is-not-content-facts".into(),
            },
            tools: self.tools.clone(),
            operation,
        }
    }

    async fn submitted(&self, request: &DerivationRequest) -> SubmitJob {
        request
            .submit(
                self.store.identity().await.unwrap(),
                self.space.clone(),
                None,
            )
            .unwrap()
    }

    async fn start(&self, request: &DerivationRequest) -> DerivationRun {
        start_image(
            self.runtime.clone(),
            self.submitted(request).await,
            self.config.clone(),
            PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
            self.files.acquire_use().await.unwrap(),
        )
        .unwrap()
    }

    async fn ready(&self, request: &DerivationRequest) -> ReadyDerivation {
        let run = self.start(request).await;
        let outcome = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        let DerivationOutcome::Ready(ready) = outcome else {
            panic!("expected real ingest Ready")
        };
        let facts = ready
            .image_facts
            .as_ref()
            .expect("start_image must return facts");
        assert_eq!(facts.original.source.hash, request.source.hash);
        assert_eq!(facts.original.source.size, request.source.size);
        assert_eq!(facts.original.source.version, request.source.hash);
        assert_eq!(ready.job.state, JobState::Completed);
        let stored = self
            .store
            .item_local_file(&self.space, &ready.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, weft_storage::items::LocalFileStatus::Ready);
        assert_eq!(stored.verified_bytes, ready.file.size);
        self.assert_drained();
        *ready
    }

    async fn assert_output(&self, request: &DerivationRequest, ready: &ReadyDerivation) {
        let source = self.files.ready_path(&request.source.hash).await.unwrap();
        let output = self.files.ready_path(&ready.file.hash).await.unwrap();
        let region = match &request.operation {
            Operation::Tile { region, .. } => Some(*region),
            _ => None,
        };
        let result = Command::new(env_path("WEFT_M10_PYTHON")).args(["-c", r#"
from PIL import Image, ImageOps, ImageChops, ImageCms
import io,json,sys
source=Image.open(sys.argv[1]); source.seek(0)
stored=list(source.size); orientation=source.getexif().get(274,1)
original=ImageOps.exif_transpose(source).convert('RGBA'); oriented=list(original.size)
region=json.loads(sys.argv[3])
if region is not None:
    x,y,w,h=[region[k] for k in ('x','y','width','height')]
    original=original.crop((x,y,x+w,y+h))
output=Image.open(sys.argv[2]); output.load()
assert output.format=='PNG' and output.mode=='RGBA'
assert output.getexif().get(274,1)==1
assert 'srgb' in ImageCms.getProfileName(ImageCms.ImageCmsProfile(io.BytesIO(output.info['icc_profile']))).lower()
if output.size==original.size:
    assert output.getchannel('A').tobytes()==original.getchannel('A').tobytes()
    assert max(v[1] for v in ImageChops.difference(output.convert('RGB'),original.convert('RGB')).getextrema())<=3
print(json.dumps({'stored':stored,'orientation':orientation,'oriented':oriented,'output':list(output.size)}))
"#]).arg(source).arg(output).arg(serde_json::to_string(&region).unwrap())
            .env("PYTHONDONTWRITEBYTECODE", "1").output().unwrap();
        assert!(
            result.status.success(),
            "independent Pillow header/pixel oracle failed"
        );
        let actual: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        let facts = ready.image_facts.as_ref().unwrap();
        assert_eq!(
            actual["stored"],
            serde_json::json!([facts.original.stored_width, facts.original.stored_height])
        );
        assert_eq!(
            actual["oriented"],
            serde_json::json!([
                facts.original.oriented_width,
                facts.original.oriented_height
            ])
        );
        assert_eq!(
            actual["orientation"],
            serde_json::json!(facts.original.exif_orientation)
        );
        assert_eq!(
            actual["output"],
            serde_json::json!([facts.output.width, facts.output.height])
        );
    }

    fn count(&self) -> usize {
        fs::read_to_string(self.root.path().join("count"))
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    fn hold_header(&self, number: usize) {
        fs::write(self.root.path().join("threshold"), number.to_string()).unwrap();
        fs::write(self.root.path().join("gate"), b"").unwrap();
    }

    async fn held_pid(&self) -> u32 {
        tokio::time::timeout(WAIT, async {
            loop {
                if let Ok(text) = fs::read_to_string(self.root.path().join("held"))
                    && let Ok(pid) = text.trim().parse()
                {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("real inspection child was not observed")
    }

    fn assert_drained(&self) {
        let entries: Vec<_> = fs::read_dir(&self.config.scratch_root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("worker.lock")]);
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.config.scratch_root.join("worker.lock"))
            .unwrap();
        lock.try_lock()
            .expect("tool/provider still holds scratch lock after completion");
    }

    async fn close(self) {
        self.runtime.close().await.unwrap();
        self.files.close().await.unwrap();
        drop(self.runtime);
        drop(self.files);
        Arc::try_unwrap(self.store)
            .ok()
            .expect("store owners drained")
            .close()
            .await
            .unwrap();
    }
}

fn assert_reaped(pid: u32) {
    let status = Command::new("kill")
        .args(["-0", &pid.to_string()])
        .output()
        .unwrap()
        .status;
    assert!(
        !status.success(),
        "inspection child remains after cancel_and_wait"
    );
}

async fn start_attempt(h: &Harness, request: &DerivationRequest) -> DerivationRun {
    start_image_attempt(
        h.runtime.clone(),
        h.submitted(request).await,
        h.config.clone(),
        PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: actual generation cancellation, reopen and same-key resume"]
async fn interactive_attempt_cancel_reopens_and_resumes_same_recipe() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let submitted = h.submitted(&request).await;
    h.hold_header(2);
    let run = start_attempt(&h, &request).await;
    let pid = h.held_pid().await;
    // Cancelling the observer cannot abandon the already requested owned drain.
    let mut observer = Box::pin(run.cancel_and_wait());
    assert!(futures::poll!(&mut observer).is_pending());
    drop(observer);
    assert!(matches!(
        tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::Cancelled)
    ));
    let paused = h
        .runtime
        .jobs()
        .query(&submitted.key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(paused.state, JobState::Paused);
    assert_eq!(paused.attempt, 1);
    assert_eq!(paused.request, submitted);
    assert!(paused.failure.is_none());
    h.assert_drained();
    assert_reaped(pid);
    fs::remove_file(h.root.path().join("gate")).unwrap();
    h.runtime.close().await.unwrap();
    h.files.close().await.unwrap();
    let Harness {
        root,
        runtime,
        store,
        files,
        config,
        tools,
        space,
    } = h;
    drop(runtime);
    drop(files);
    Arc::try_unwrap(store).ok().unwrap().close().await.unwrap();
    let store = Arc::new(
        Store::open_existing(&format!("sqlite:{}", root.path().join("jobs.db").display()))
            .await
            .unwrap(),
    );
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(&config.cas_root).unwrap(),
    ));
    let runtime = Arc::new(
        IngestRuntime::open(
            store.clone(),
            files.clone(),
            root.path().join("ingest"),
            weft_ingest::Config {
                lease_ms: 1_000,
                call_timeout: WAIT,
                provider_capacity: Default::default(),
                max_staging_bytes: MAX_SOURCE_BYTES,
            },
        )
        .await
        .unwrap(),
    );
    let h = Harness {
        root,
        runtime,
        store,
        files,
        config,
        tools,
        space,
    };
    let resumed = start_attempt(&h, &request).await;
    // The old handle remains attached to its original attempt only.
    assert!(matches!(run.cancel_and_wait().await, Err(Error::Cancelled)));
    let DerivationOutcome::Ready(ready) = tokio::time::timeout(WAIT, resumed.wait())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected actual Ready");
    };
    assert_eq!(ready.job.request, submitted);
    assert_eq!(ready.job.state, JobState::Completed);
    assert_eq!(ready.job.attempt, 2);
    assert_eq!(ready.job.published_files, 1);
    assert!(ready.image_facts.is_some());
    h.assert_output(&request, &ready).await;
    h.assert_drained();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: actual Completed output inspection cancellation"]
async fn interactive_attempt_cancel_keeps_completed_receipt_and_reuse() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let first = h.ready(&request).await;
    h.hold_header(h.count() + 2);
    let run = start_attempt(&h, &request).await;
    let pid = h.held_pid().await;
    assert!(matches!(
        tokio::time::timeout(WAIT, run.cancel_and_wait())
            .await
            .unwrap(),
        Err(Error::Cancelled)
    ));
    assert_eq!(
        h.runtime
            .jobs()
            .query(&first.job.request.key)
            .await
            .unwrap()
            .into_full()
            .unwrap(),
        first.job
    );
    h.assert_drained();
    assert_reaped(pid);
    fs::remove_file(h.root.path().join("gate")).unwrap();
    let run = start_attempt(&h, &request).await;
    let DerivationOutcome::Ready(ready) = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected Ready reuse");
    };
    assert!(ready.reused);
    assert!(ready.report.is_none());
    assert!(ready.image_facts.is_some());
    assert_eq!(ready.job, first.job);
    assert_eq!(ready.file, first.file);
    h.assert_drained();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real scratch cleanup failure remains typed"]
async fn interactive_attempt_preserves_cleanup_failure() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    h.hold_header(1);
    let run = start_attempt(&h, &request).await;
    let pid = h.held_pid().await;
    let foreign = h.config.scratch_root.join("foreign-owned-by-test");
    fs::write(&foreign, b"do not sweep").unwrap();
    let error = tokio::time::timeout(WAIT, run.cancel_and_wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, Error::Cleanup { primary, .. } if matches!(primary.as_ref(), Error::Cancelled))
    );
    assert!(matches!(run.wait().await, Err(Error::Cleanup { .. })));
    assert_eq!(fs::read(&foreign).unwrap(), b"do not sweep");
    assert_reaped(pid);
    fs::remove_file(foreign).unwrap();
    h.assert_drained();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real libvips/Pillow and fresh SQLite; run with --test-threads=1"]
async fn facts_and_report_none_reuse_read_both_real_headers() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let first = h.ready(&request).await;
    assert!(!first.reused && first.report.is_some());
    h.assert_output(&request, &first).await;
    assert_eq!(
        (
            first.image_facts.as_ref().unwrap().original.oriented_width,
            first.image_facts.as_ref().unwrap().original.oriented_height
        ),
        (400, 600)
    );
    let before = h.count();
    let second = h.ready(&request).await;
    assert!(second.reused && second.report.is_none());
    assert_eq!(second.file, first.file);
    assert_eq!(second.item_id, first.item_id);
    assert_eq!(second.image_facts, first.image_facts);
    assert_eq!(
        h.count(),
        before + 2,
        "reuse must inspect original and published PNG"
    );
    h.assert_output(&request, &second).await;
    let ordinary = start(
        h.runtime.clone(),
        h.submitted(&request).await,
        h.config.clone(),
        h.root
            .path()
            .join("provider-must-not-launch-on-ordinary-reuse"),
        h.files.acquire_use().await.unwrap(),
    )
    .unwrap();
    let DerivationOutcome::Ready(ordinary) = tokio::time::timeout(WAIT, ordinary.wait())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("ordinary reuse must preserve Ready")
    };
    assert!(ordinary.image_facts.is_none() && ordinary.report.is_none() && ordinary.reused);
    assert_eq!(ordinary.file, first.file);
    assert_eq!(
        h.count(),
        before + 2,
        "ordinary reuse retains its no-worker fast path"
    );
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: eight real EXIF images/libvips/Pillow/ingest; --test-threads=1"]
async fn every_exif_orientation_and_tile_use_oriented_original_pixels() {
    let h = Harness::open().await;
    for orientation in 1..=8 {
        let request = h
            .request(
                orientation,
                Operation::Tile {
                    region: Region {
                        x: 40,
                        y: 70,
                        width: 120,
                        height: 80,
                    },
                    max_edge: 128,
                },
            )
            .await;
        let ready = h.ready(&request).await;
        let facts = ready.image_facts.as_ref().unwrap();
        assert_eq!(
            (facts.original.stored_width, facts.original.stored_height),
            (600, 400)
        );
        assert_eq!(facts.original.exif_orientation, orientation);
        assert_eq!(
            (
                facts.original.oriented_width,
                facts.original.oriented_height
            ),
            if orientation >= 5 {
                (400, 600)
            } else {
                (600, 400)
            }
        );
        assert_eq!(
            facts.output,
            ImagePixelSize {
                width: 120,
                height: 80
            }
        );
        h.assert_output(&request, &ready).await;
        let second_request = DerivationRequest {
            operation: Operation::Tile {
                region: Region {
                    x: 180,
                    y: 260,
                    width: 140,
                    height: 100,
                },
                max_edge: 160,
            },
            ..request.clone()
        };
        let second = h.ready(&second_request).await;
        assert_eq!(
            second.image_facts.as_ref().unwrap().original,
            facts.original
        );
        assert_eq!(
            second.image_facts.as_ref().unwrap().output,
            ImagePixelSize {
                width: 140,
                height: 100
            }
        );
        assert_ne!(second.file.hash, ready.file.hash);
        h.assert_output(&second_request, &second).await;
    }
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real tools and ingest; --test-threads=1"]
async fn out_of_bounds_tile_fails_after_source_inspection_before_ingest_submit() {
    let h = Harness::open().await;
    let request = h
        .request(
            6,
            Operation::Tile {
                region: Region {
                    x: 399,
                    y: 0,
                    width: 2,
                    height: 1,
                },
                max_edge: 128,
            },
        )
        .await;
    let key = h.submitted(&request).await.key;
    let run = h.start(&request).await;
    let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
    assert!(matches!(
        result,
        Err(Error::Invalid("region lies outside the oriented original"))
    ));
    assert!(
        matches!(
            h.runtime.jobs().query(&key).await,
            Err(weft_ingest::jobs::JobError::NotFound)
        ),
        "invalid ROI must not create an ingest job"
    );
    assert_eq!(h.count(), 1);
    h.assert_drained();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real worker process and tools; --test-threads=1"]
async fn cancel_source_inspection_retains_one_permit_and_reaps_before_completion() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let submitted = h.submitted(&request).await;
    h.hold_header(1);
    let run = h.start(&request).await;
    let pid = h.held_pid().await;
    assert!(matches!(
        start_image(
            h.runtime.clone(),
            submitted.clone(),
            h.config.clone(),
            PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
            h.files.acquire_use().await.unwrap(),
        ),
        Err(Error::Capacity)
    ));
    assert!(
        matches!(
            start(
                h.runtime.clone(),
                submitted.clone(),
                h.config.clone(),
                PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
                h.files.acquire_use().await.unwrap(),
            ),
            Err(Error::Capacity)
        ),
        "ordinary start and start_image must share one permit"
    );
    {
        let observer = run.clone();
        let waiting = observer.wait();
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        // Drop a genuinely polled observer while the owned child is held.
    }
    assert!(matches!(
        tokio::time::timeout(WAIT, run.cancel_and_wait())
            .await
            .unwrap(),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        h.runtime.jobs().query(&submitted.key).await,
        Err(weft_ingest::jobs::JobError::NotFound)
    ));
    h.assert_drained();
    assert_reaped(pid);
    fs::remove_file(h.root.path().join("gate")).unwrap();
    h.ready(&request).await; // Same roots, a new explicit run after the barrier.
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real Completed reuse inspection and cancellation; --test-threads=1"]
async fn cancel_published_png_inspection_preserves_completed_job_without_delivering_facts() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let first = h.ready(&request).await;
    h.hold_header(h.count() + 2);
    let run = h.start(&request).await;
    let pid = h.held_pid().await;
    assert_eq!(
        h.runtime
            .jobs()
            .query(&first.job.request.key)
            .await
            .unwrap()
            .state(),
        JobState::Completed
    );
    assert!(matches!(
        tokio::time::timeout(WAIT, run.cancel_and_wait())
            .await
            .unwrap(),
        Err(Error::Cancelled)
    ));
    assert_eq!(
        h.runtime
            .jobs()
            .query(&first.job.request.key)
            .await
            .unwrap()
            .state(),
        JobState::Completed
    );
    h.assert_drained();
    assert_reaped(pid);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real ingest generation cancellation and tools; --test-threads=1"]
async fn cancel_generation_waits_for_ingest_withdrawal_and_provider_cleanup() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let submitted = h.submitted(&request).await;
    // The first header belongs to the private source inspection. The second
    // belongs to the unchanged generation Resolve running under `weft-ingest`'s claim.
    h.hold_header(2);
    let run = h.start(&request).await;
    let pid = h.held_pid().await;
    assert!(matches!(
        tokio::time::timeout(WAIT, run.cancel_and_wait())
            .await
            .unwrap(),
        Err(Error::Cancelled)
    ));
    assert_eq!(
        h.runtime
            .jobs()
            .query(&submitted.key)
            .await
            .unwrap()
            .state(),
        JobState::Cancelled
    );
    h.assert_drained();
    assert_reaped(pid);
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real scratch cleanup failure and process reap; --test-threads=1"]
async fn cancellation_preserves_cleanup_error_and_never_sweeps_foreign_scratch() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    h.hold_header(1);
    let run = h.start(&request).await;
    let pid = h.held_pid().await;
    let foreign = h.config.scratch_root.join("foreign-owned-by-test");
    fs::write(&foreign, b"do not sweep").unwrap();
    let error = tokio::time::timeout(WAIT, run.cancel_and_wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(&error, Error::Cleanup { primary, .. } if matches!(primary.as_ref(), Error::Cancelled)),
        "primary cancellation and cleanup must both survive"
    );
    assert!(
        matches!(run.wait().await, Err(Error::Cleanup { .. })),
        "completion retains cleanup failure"
    );
    assert_eq!(fs::read(&foreign).unwrap(), b"do not sweep");
    assert_reaped(pid);
    fs::remove_file(foreign).unwrap(); // Only the explicit test-owned injection.
    h.assert_drained();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real reuse with deliberately damaged isolated CAS; --test-threads=1"]
async fn reuse_cannot_reconstruct_original_facts_from_the_report_or_png() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let first = h.ready(&request).await;
    let source = h.files.ready_path(&request.source.hash).await.unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(source)
        .unwrap()
        .set_len(0)
        .unwrap();
    let run = h.start(&request).await;
    let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
    assert!(
        result.is_err(),
        "Completed receipt and PNG cannot substitute for original bytes"
    );
    assert_eq!(
        h.runtime
            .jobs()
            .query(&first.job.request.key)
            .await
            .unwrap()
            .state(),
        JobState::Completed
    );
    h.assert_drained();
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real reuse with deliberately damaged isolated output CAS; --test-threads=1"]
async fn reuse_rejects_published_bytes_that_no_longer_match_the_completed_item() {
    let h = Harness::open().await;
    let request = h.request(6, Operation::Thumbnail { max_edge: 256 }).await;
    let first = h.ready(&request).await;
    let output = h.files.ready_path(&first.file.hash).await.unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(output)
        .unwrap()
        .set_len(0)
        .unwrap();
    let before = h.count();
    let run = h.start(&request).await;
    let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
    assert!(
        result.is_err(),
        "Completed receipt cannot substitute for published PNG bytes"
    );
    assert_eq!(
        h.count(),
        before + 1,
        "original header was read before rejecting output CAS"
    );
    assert_eq!(
        h.runtime
            .jobs()
            .query(&first.job.request.key)
            .await
            .unwrap()
            .state(),
        JobState::Completed
    );
    h.assert_drained();
    h.close().await;
}
