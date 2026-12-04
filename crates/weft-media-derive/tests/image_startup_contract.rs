#![cfg(unix)]
//! Central-only owned-startup contracts with real `weft-media-derive`/libvips/SQLite/`weft-ingest`.
#[path = "../../weft-ingest/tests/support/store.rs"]
mod fixture_store;
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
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

fn quote(path: &Path) -> String {
    format!("'{}'", path.to_str().unwrap().replace('\'', "'\\''"))
}

fn worker() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive"))
}

#[derive(serde::Deserialize)]
struct Started {
    pid: u32,
    socket: PathBuf,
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
        let paths = ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: Some(env_path("WEFT_M10_VIPS")),
            vipsheader: Some(env_path("WEFT_M10_VIPSHEADER")),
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
                app_id: "image-startup-contract".into(),
                workspace_id: uuid::Uuid::now_v7().to_string(),
            },
        }
    }

    async fn request(&self) -> DerivationRequest {
        let source = self.root.path().join("source.jpg");
        let result = Command::new(env_path("WEFT_M10_PYTHON"))
            .args([
                "-c",
                r#"
from PIL import Image
import sys
im = Image.new('RGB', (600,400))
im.putdata([(x%256,y%256,(x^y)%256) for y in range(400) for x in range(600)])
exif = Image.Exif(); exif[274] = 6
im.save(sys.argv[1], quality=95, subsampling=0, exif=exif)
"#,
            ])
            .arg(&source)
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .output()
            .unwrap();
        assert!(result.status.success(), "real EXIF fixture creation failed");
        let manifest = self.files.import_file(&source).await.unwrap();
        DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source: CasSource {
                version: manifest.hash.clone(),
                hash: manifest.hash,
                size: manifest.size,
            },
            tools: self.tools.clone(),
            operation: Operation::Thumbnail { max_edge: 256 },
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

    async fn start(&self, submitted: &SubmitJob, executable: PathBuf) -> Result<DerivationRun> {
        start_image(
            self.runtime.clone(),
            submitted.clone(),
            self.config.clone(),
            executable,
            self.files.acquire_use().await.unwrap(),
        )
    }

    fn gated_worker(&self, exit_23: bool) -> PathBuf {
        let wrapper = self.root.path().join("startup-wrapper");
        fs::write(self.root.path().join("gate"), b"").unwrap();
        // Both execs retain the actual Host-owned Child PID. This process never
        // serves a substitute handshake, result or DevelopmentSocket endpoint.
        fs::write(
            &wrapper,
            format!(
                r#"#!/bin/sh
exec {python} -c '
import json,os,pathlib,sys,time
marker,gate=map(pathlib.Path,sys.argv[1:3])
real,mode=sys.argv[3:5]
temporary=marker.with_suffix(".tmp")
temporary.write_text(json.dumps({{"pid":os.getpid(),"socket":os.environ["WEFT_PLUGIN_SOCKET"]}}))
temporary.replace(marker)
while gate.exists(): time.sleep(0.02)
if mode=="exit23": sys.exit(23)
os.execv(real,[real])
' {marker} {gate} {real} {mode}
"#,
                python = quote(&env_path("WEFT_M10_PYTHON")),
                marker = quote(&self.root.path().join("started")),
                gate = quote(&self.root.path().join("gate")),
                real = quote(&worker()),
                mode = if exit_23 { "exit23" } else { "exec" },
            ),
        )
        .unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o700)).unwrap();
        wrapper
    }

    async fn cancel_held_startup(&self, run: &DerivationRun, submitted: &SubmitJob) -> Started {
        let started: Started = tokio::time::timeout(WAIT, async {
            loop {
                if let Ok(bytes) = fs::read(self.root.path().join("started")) {
                    return serde_json::from_slice(&bytes).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("Host-owned startup wrapper was not observed");
        assert!(started.socket.parent().unwrap().is_dir());
        assert!(
            !started.socket.exists(),
            "worker has not execed or bound UDS"
        );
        assert!(!self.config.scratch_root.exists());
        self.assert_unsubmitted(submitted).await;
        {
            let observer = run.clone();
            let cancelling = observer.cancel_and_wait();
            tokio::pin!(cancelling);
            assert!(futures::poll!(cancelling.as_mut()).is_pending());
            // Actually set cancellation, then drop its polled wait observer.
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), run.wait())
                .await
                .is_err(),
            "cancellation must retain registration while the owned child is gated"
        );
        assert!(matches!(
            self.start(submitted, worker()).await,
            Err(Error::Capacity)
        ));
        assert!(matches!(
            start(
                self.runtime.clone(),
                submitted.clone(),
                self.config.clone(),
                worker(),
                self.files.acquire_use().await.unwrap(),
            ),
            Err(Error::Capacity)
        ));
        assert!(
            process_exists(started.pid),
            "owned child detached or stopped"
        );
        self.assert_unsubmitted(submitted).await;
        fs::remove_file(self.root.path().join("gate")).unwrap();
        started
    }

    async fn assert_unsubmitted(&self, submitted: &SubmitJob) {
        assert!(matches!(
            self.runtime.jobs().query(&submitted.key).await,
            Err(weft_ingest::jobs::JobError::NotFound)
        ));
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
            .expect("provider still holds scratch lock after completion");
    }

    async fn assert_same_root_ready(&self, request: &DerivationRequest, submitted: &SubmitJob) {
        let run = self.start(submitted, worker()).await.unwrap();
        let DerivationOutcome::Ready(ready) = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("expected real ingest Ready")
        };
        assert!(!ready.reused && ready.report.is_some());
        assert_eq!(ready.job.state, JobState::Completed);
        assert_eq!(ready.job.published_files, 1);
        assert_eq!(
            self.runtime
                .jobs()
                .query(&submitted.key)
                .await
                .unwrap()
                .state(),
            JobState::Completed
        );
        let facts = ready
            .image_facts
            .as_ref()
            .expect("real image facts required");
        assert_eq!(facts.original.source, request.source);
        assert_eq!(
            (facts.original.stored_width, facts.original.stored_height),
            (600, 400)
        );
        assert_eq!(facts.original.exif_orientation, 6);
        assert_eq!(
            (
                facts.original.oriented_width,
                facts.original.oriented_height
            ),
            (400, 600)
        );
        assert!(facts.output.width > 0 && facts.output.height > 0);
        assert_eq!(facts.output.width.max(facts.output.height), 256);
        let stored = self
            .store
            .item_local_file(&self.space, &ready.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, weft_storage::items::LocalFileStatus::Ready);
        assert_eq!(stored.verified_bytes, ready.file.size);
        let path = self.files.ready_path(&ready.file.hash).await.unwrap();
        let bytes = fs::read(path).unwrap();
        assert_eq!(bytes.len() as u64, ready.file.size);
        assert!(bytes.starts_with(b"\x89PNG\r\n\x1a\n"));
        assert_eq!(blake3::hash(&bytes).to_hex().as_str(), ready.file.hash);
        self.assert_drained();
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

fn process_exists(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .output()
        .unwrap()
        .status
        .success()
}

fn assert_owned_cleanup(started: &Started) {
    // Liveness alone is not a reap acknowledgment. The public result below is
    // also checked after `weft-media-derive`'s real Host registration/remove/close barriers.
    assert!(!process_exists(started.pid), "owned startup child remains");
    assert!(
        !started.socket.parent().unwrap().exists(),
        "Host socket directory remains"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: real owned worker/libvips/Pillow/SQLite/ingest; --test-threads=1"]
async fn cancel_startup_joins_owned_registration_after_observer_drop() {
    let h = Harness::open().await;
    let request = h.request().await;
    let submitted = h.submitted(&request).await;
    let run = h.start(&submitted, h.gated_worker(false)).await.unwrap();
    let started = h.cancel_held_startup(&run, &submitted).await;
    let result = tokio::time::timeout(WAIT, run.wait()).await.unwrap();
    assert!(matches!(&result, Err(Error::Cancelled)), "{result:?}");
    assert!(matches!(
        tokio::time::timeout(WAIT, run.wait()).await.unwrap(),
        Err(Error::Cancelled)
    ));
    assert_owned_cleanup(&started);
    h.assert_unsubmitted(&submitted).await;
    h.assert_drained();
    h.assert_same_root_ready(&request, &submitted).await;
    h.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue: actual startup exit 23 and same-root real image retry; --test-threads=1"]
async fn cancel_startup_preserves_exit_23_after_observer_drop() {
    let h = Harness::open().await;
    let request = h.request().await;
    let submitted = h.submitted(&request).await;
    let run = h.start(&submitted, h.gated_worker(true)).await.unwrap();
    let started = h.cancel_held_startup(&run, &submitted).await;
    let error = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let Error::Cleanup { primary, cleanup } = &error else {
        panic!("expected cancellation plus registration failure: {error:?}");
    };
    assert!(matches!(primary.as_ref(), Error::Cancelled));
    let Error::Host(host) = cleanup.as_ref() else {
        panic!("expected exact Host error: {cleanup:?}");
    };
    assert!(matches!(
        host.as_ref(),
        weft_plugin_host::Error::Crashed(status) if status.code() == Some(23)
    ));
    let repeated = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap_err();
    let Error::Cleanup {
        primary: repeated_primary,
        cleanup: repeated_cleanup,
    } = repeated
    else {
        panic!("lost retained cancellation/startup error");
    };
    assert!(Arc::ptr_eq(primary, &repeated_primary));
    assert!(Arc::ptr_eq(cleanup, &repeated_cleanup));
    // Err exposes Crashed's actual status, but no independent ExitReport/forced.
    assert_owned_cleanup(&started);
    h.assert_unsubmitted(&submitted).await;
    assert!(
        !h.config.scratch_root.exists(),
        "exit 23 must precede real worker exec"
    );
    h.assert_same_root_ready(&request, &submitted).await;
    h.close().await;
}
