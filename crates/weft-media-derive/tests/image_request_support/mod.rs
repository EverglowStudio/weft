#[path = "../../../weft-ingest/tests/support/store.rs"]
mod fixture_store;
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{Config, IngestRuntime, JobState};
use weft_media::{
    MediaSession, PinnedFileSource, SourceIdentity,
    images::{ImageDerivativeReason, ImageDerivativeRequest, ImageSession, ImageState},
};
use weft_media_derive::*;
use weft_storage::{Store, items::ItemSpaceKey};

const WAIT: Duration = Duration::from_secs(240);
const MANIFEST_SHA256: &str = "13c00a851e0c8b1dbf2787051d0a31098a74d28cd797d5f571c45897e2ac11f7";

pub fn env_path(name: &str) -> PathBuf {
    std::env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("central contract requires {name}; no implicit install or skip"))
}

fn sha256(path: &Path) -> String {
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

fn assert_cas_bytes(path: &Path, source: &CasSource) {
    let mut file = std::fs::File::open(path).unwrap();
    let mut hash = blake3::Hasher::new();
    let mut size = 0_u64;
    let mut buffer = [0; 256 * 1024];
    loop {
        let count = file.read(&mut buffer).unwrap();
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
        size += count as u64;
    }
    assert_eq!(size, source.size);
    assert_eq!(hash.finalize().to_hex().as_str(), source.hash);
}

/// Explicit input for rejection contracts; the large-image contract obtains its
/// demand from a real `weft_media::images` probe instead. Source and tool identities are real in
/// both cases, and no helper constructs a Ready result.
pub fn demand(source: &CasSource) -> ImageDerivativeRequest {
    ImageDerivativeRequest {
        original: SourceIdentity::Cas {
            hash: source.hash.clone(),
        },
        reason: ImageDerivativeReason::MetadataOutsideProbe,
        frame_index: 0,
        region: None,
        max_edge: 1024,
        recipe_version: RECIPE_VERSION,
    }
}

pub struct Harness {
    _root: tempfile::TempDir,
    runtime: Arc<IngestRuntime>,
    store: Arc<Store>,
    files: Arc<ManagedFiles>,
    config: WorkerConfig,
    space: ItemSpaceKey,
    pub tools: ToolIdentity,
}

impl Harness {
    pub async fn open() -> Self {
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
            scratch_root: root.path().join("derive"),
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
                Config {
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
            _root: root,
            runtime,
            store,
            files,
            config,
            space: ItemSpaceKey {
                app_id: "media-image-request-contract".into(),
                workspace_id: uuid::Uuid::now_v7().to_string(),
            },
            tools,
        }
    }

    pub async fn import(&self, identity: &str) -> CasSource {
        let manifest = self.files.import_file(&sample(identity)).await.unwrap();
        CasSource {
            version: manifest.hash.clone(),
            hash: manifest.hash,
            size: manifest.size,
        }
    }

    pub async fn probe(&self, source: &CasSource) -> ImageState {
        let reader = self.files.open_reader(&source.hash).await.unwrap();
        assert_eq!(reader.manifest().size, source.size);
        let media = MediaSession::open(Arc::new(PinnedFileSource::new(reader))).unwrap();
        let image = ImageSession::open(media).unwrap();
        let state = image.probe().await.unwrap();
        assert_eq!(state.source.identity, demand(source).original);
        image.close().await.unwrap();
        assert!(image.snapshot().close_complete);
        state
    }

    pub async fn run(&self, request: &DerivationRequest) -> ReadyDerivation {
        let submitted = request
            .submit(
                self.store.identity().await.unwrap(),
                self.space.clone(),
                None,
            )
            .unwrap();
        let run = start(
            self.runtime.clone(),
            submitted,
            self.config.clone(),
            PathBuf::from(env!("CARGO_BIN_EXE_weft-media-derive")),
            self.files.acquire_use().await.unwrap(),
        )
        .unwrap();
        let ready = tokio::time::timeout(WAIT, run.wait())
            .await
            .unwrap()
            .unwrap();
        let DerivationOutcome::Ready(ready) = ready else {
            panic!("fresh image derivation must retain its Ready result");
        };
        let ready = *ready;
        assert_eq!(ready.request, *request);
        assert_eq!(ready.job.state, JobState::Completed);
        let fact = self
            .store
            .item_local_file(&self.space, &ready.item_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fact.status, weft_storage::items::LocalFileStatus::Ready);
        assert_eq!(fact.verified_bytes, ready.file.size);
        assert_eq!(ready.file.media_type, "application/octet-stream");
        let output = self.files.ready_path(&ready.file.hash).await.unwrap();
        assert_cas_bytes(
            &output,
            &CasSource {
                hash: ready.file.hash.clone(),
                size: ready.file.size,
                version: ready.file.hash.clone(),
            },
        );
        let original = self.files.ready_path(&request.source.hash).await.unwrap();
        assert_cas_bytes(&original, &request.source);
        if let Some(report) = &ready.report {
            assert_eq!(report.output_hash, ready.file.hash);
        }
        if self.config.scratch_root.exists() {
            assert_eq!(
                std::fs::read_dir(&self.config.scratch_root)
                    .unwrap()
                    .count(),
                1
            );
            assert!(self.config.scratch_root.join("worker.lock").is_file());
        }
        println!(
            "{}",
            serde_json::json!({"case":"image-request-to-p12-ready", "request":request,
                "output":ready.file, "report":ready.report, "reused":ready.reused})
        );
        ready
    }

    pub async fn close(self) {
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
