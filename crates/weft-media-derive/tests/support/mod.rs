use super::fixture_store;
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    os::fd::AsFd,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{Config, IngestRuntime};
use weft_media_derive::*;
use weft_plugin_host::{Endpoint, Executable, Host, PluginHandle, Registration};
use weft_storage::{Store, items::ItemSpaceKey};

pub const WAIT: Duration = Duration::from_secs(240);
pub const MANIFEST_SHA256: &str =
    "13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7";

pub fn expect_ready(outcome: DerivationOutcome) -> ReadyDerivation {
    match outcome {
        DerivationOutcome::Ready(ready) => *ready,
        other => panic!("expected retained Ready derivation details: {other:?}"),
    }
}

pub fn env_path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central contract requires {name}; no implicit install or skip"))
}

pub fn tools(image: bool) -> ToolPaths {
    if image {
        ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: Some(env_path("WEFT_M10_VIPS")),
            vipsheader: Some(env_path("WEFT_M10_VIPSHEADER")),
            ..Default::default()
        }
    } else {
        ToolPaths {
            ffmpeg: Some(env_path("WEFT_M10_FFMPEG")),
            ffprobe: Some(env_path("WEFT_M10_FFPROBE")),
            vips: None,
            vipsheader: None,
            ..Default::default()
        }
    }
}

pub fn sha256(path: &Path) -> String {
    let mut input = std::fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0; 256 * 1024];
    loop {
        let count = input.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    format!("{:x}", hash.finalize())
}

pub fn sample(identity: &str) -> PathBuf {
    let corpus = env_path("WEFT_M10_CORPUS");
    let manifest = corpus.join("manifest.json");
    assert_eq!(
        sha256(&manifest),
        MANIFEST_SHA256,
        "media fixture input set changed"
    );
    let value: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&manifest).unwrap()).unwrap();
    let row = value["samples"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["identity"] == identity)
        .expect("required media fixture input");
    let path = corpus.join(row["path"].as_str().unwrap());
    assert_eq!(sha256(&path), row["sha256"].as_str().unwrap());
    assert_eq!(
        path.metadata().unwrap().len(),
        row["bytes"].as_u64().unwrap()
    );
    path
}

pub struct Harness {
    pub _root: tempfile::TempDir,
    pub runtime: Arc<IngestRuntime>,
    pub store: Arc<Store>,
    pub files: Arc<ManagedFiles>,
    pub config: WorkerConfig,
    pub identities: ToolIdentities,
    pub space: ItemSpaceKey,
}

impl Harness {
    pub async fn open(image: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let paths = tools(image);
        let inspect = paths.clone();
        let identities = tokio::task::spawn_blocking(move || inspect_tools(&inspect))
            .await
            .unwrap()
            .unwrap();
        let config = WorkerConfig {
            cas_root: root.path().join("cas"),
            scratch_root: root.path().join("derive"),
            tools: paths,
        };
        let cas = FileStore::open(&config.cas_root).unwrap();
        let files = Arc::new(ManagedFiles::new(cas));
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
        let space = ItemSpaceKey {
            app_id: "media-contract".into(),
            workspace_id: uuid::Uuid::now_v7().to_string(),
        };
        Self {
            _root: root,
            runtime,
            store,
            files,
            config,
            identities,
            space,
        }
    }

    pub async fn request(&self, identity: &str, operation: Operation) -> DerivationRequest {
        let path = sample(identity);
        let manifest = self.files.import_file(&path).await.unwrap();
        let source = CasSource {
            hash: manifest.hash,
            size: manifest.size,
            version: format!("m02:{identity}:1"),
        };
        DerivationRequest {
            recipe_version: RECIPE_VERSION,
            source,
            tools: if operation.is_image() {
                self.identities.image.clone().unwrap()
            } else {
                self.identities.video.clone().unwrap()
            },
            operation,
        }
    }

    pub async fn submit(&self, request: &DerivationRequest) -> weft_ingest::SubmitJob {
        request
            .submit(
                self.store.identity().await.unwrap(),
                self.space.clone(),
                None,
            )
            .unwrap()
    }

    pub async fn run(&self, request: &DerivationRequest) -> ReadyDerivation {
        let submit = self.submit(request).await;
        let started = std::time::Instant::now();
        let run = start(
            self.runtime.clone(),
            submit,
            self.config.clone(),
            PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
            self.files.acquire_use().await.unwrap(),
        )
        .unwrap();
        let ready = expect_ready(
            tokio::time::timeout(WAIT, run.wait())
                .await
                .unwrap()
                .unwrap(),
        );
        let original = self.files.ready_path(&request.source.hash).await.unwrap();
        assert_eq!(
            std::fs::metadata(original).unwrap().len(),
            request.source.size
        );
        let output = self.files.ready_path(&ready.file.hash).await.unwrap();
        assert_eq!(output.metadata().unwrap().len(), ready.file.size);
        let fact = self
            .store
            .item_local_file(&self.space, &ready.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fact.status, weft_storage::items::LocalFileStatus::Ready);
        assert_eq!(fact.verified_bytes, ready.file.size);
        assert!(!fact.selected && fact.source_pairing_id.is_none());
        assert_eq!(ready.file.media_type, "application/octet-stream");
        if let Some(report) = &ready.report {
            assert_eq!(report.output_hash, ready.file.hash);
        }
        if self.config.scratch_root.exists() {
            assert_eq!(
                std::fs::read_dir(&self.config.scratch_root)
                    .unwrap()
                    .count(),
                1,
                "only unlocked worker.lock may remain"
            );
        }
        println!(
            "{}",
            serde_json::json!({"case":"media-to-p12-ready", "request": request, "hash":ready.file.hash,
            "size":ready.file.size, "report":ready.report, "reused":ready.reused, "total_ms":started.elapsed().as_millis()})
        );
        ready
    }

    pub async fn close(self, failed: bool) {
        assert_eq!(self.runtime.close().await.is_err(), failed);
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

pub async fn register(host: &Host, config: &WorkerConfig) -> PluginHandle {
    let mut program = Executable::new(env!("CARGO_BIN_EXE_weft-media-derive"));
    let cas_root = config.cas_root.clone();
    program.inherited_fd = Some(
        tokio::task::spawn_blocking(move || {
            FileStore::open(cas_root)
                .unwrap()
                .acquire_use()
                .unwrap()
                .as_fd()
                .try_clone_to_owned()
                .unwrap()
        })
        .await
        .unwrap(),
    );
    program.env.insert(
        "WEFT_MEDIA_DERIVE_CONFIG".into(),
        serde_json::to_string(config).unwrap().into(),
    );
    host.register(Registration {
        plugin_id: PLUGIN_ID.into(),
        artifact: ARTIFACT.into(),
        endpoint: Endpoint::Executable(program),
        startup_timeout: Duration::from_secs(60),
        shutdown_timeout: Duration::from_secs(10),
    })
    .await
    .unwrap()
}

pub async fn until_ffmpeg(root: &Path) -> u32 {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(entries) = std::fs::read_dir(root) {
                for entry in entries.flatten() {
                    if let Ok(text) = std::fs::read_to_string(entry.path().join("tool.pid"))
                        && let Some(pid) = text
                            .strip_prefix("ffmpeg ")
                            .and_then(|value| value.trim().parse().ok())
                    {
                        return pid;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("real FFmpeg process was never observed")
}

pub fn proxy(edge: u32) -> Operation {
    Operation::H264Proxy {
        video_stream: 0,
        audio: Some(AudioProxy {
            stream: 1,
            bitrate_kbps: 128,
        }),
        max_edge: edge,
        crf: 23,
        preset: Preset::Medium,
        hwaccel: VideoHwAccelBackend::None,
    }
}
