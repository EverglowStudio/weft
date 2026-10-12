use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_ingest::{Config, IngestRuntime, JobKey, SubmitJob};
use weft_plugin_host::{Endpoint, Executable, Host, PluginHandle, Registration};
use weft_plugin_sdk::*;
use weft_storage::{Store, items::ItemSpaceKey};

pub const SIZE: u64 = MAX_CHUNK_BYTES as u64 * 10 + 17;
pub const WAIT: Duration = Duration::from_secs(15);
static EVENTS: Mutex<()> = Mutex::new(());

fn mark(path: &Path, value: &str) {
    let _writer = EVENTS.lock().unwrap();
    let mut output = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(output, "{value}").unwrap();
}

pub fn bytes(offset: u64, length: usize) -> Vec<u8> {
    (0..length)
        .map(|i| ((offset + i as u64) % 251) as u8)
        .collect()
}

pub struct Fixture {
    pub mode: String,
    pub marker: PathBuf,
    pub resolutions: AtomicUsize,
}

impl Fixture {
    fn mark(&self, value: &str) {
        mark(&self.marker, value);
    }

    fn check_context(&self, call: &Call, context: &[u8]) -> Result<(), ConnectError> {
        if self.mode == "bound-context"
            && context
                != format!("{}:{}", call.invocation.request_id, call.invocation.attempt).as_bytes()
        {
            return Err(ConnectError::permission_denied(
                "fixture invocation mismatch",
            ));
        }
        Ok(())
    }
}

struct Reading(PathBuf);
impl Drop for Reading {
    fn drop(&mut self) {
        mark(&self.0, "read-closed");
    }
}

fn target(id: &str) -> Target {
    let directory = matches!(id, "root" | "sub");
    Target {
        id: id.into(),
        display_name: id.into(),
        version: "v1".into(),
        directory,
        size: (!directory).then_some(SIZE),
        ..Default::default()
    }
}

impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "ingest-fixture".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "resolve".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        self.mark("resolve");
        self.check_context(&call, &request.context)?;
        if self.mode == "progress-resolve" {
            call.progress.begin(
                ProgressPhase::Resolve,
                ProgressUnit::Items,
                Some(2),
                ProgressTotalKind::Exact,
            )?;
            call.progress.report(Progress {
                completed: 1,
                ..call.progress.latest().unwrap()
            })?;
            call.cancelled.cancelled().await;
            return Err(ConnectError::canceled("controlled resolve cancelled"));
        }
        let mut target = target(&request.target);
        if self.mode == "changed-root"
            || (self.mode == "changed" && self.resolutions.fetch_add(1, Ordering::SeqCst) > 0)
        {
            target.version = "v2".into();
        }
        if self.mode == "auth" {
            return Err(ConnectError::unauthenticated(
                "secret-context-must-not-persist",
            ));
        }
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(target).into(),
            ..Default::default()
        })
    }

    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        assert!(request.page_size <= MAX_PAGE_RECORDS as u32);
        let (ids, next) = match (request.target.as_str(), request.cursor.as_slice()) {
            ("root", []) => (vec!["a", "sub"], vec![1]),
            ("root", [1]) => (vec!["a", "b"], Vec::new()),
            ("sub", []) => (vec!["a"], Vec::new()),
            _ => return Err(ConnectError::invalid_argument("fixture cursor")),
        };
        self.mark("page");
        Ok(DiscoverResponse {
            invocation: Some(call.invocation).into(),
            targets: ids.into_iter().map(target).collect(),
            next_cursor: next,
            ..Default::default()
        })
    }

    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.mark("read");
        self.check_context(&call, &request.context)?;
        if self.mode == "partial-failure" && request.target.id == "b" {
            return Err(ConnectError::data_loss("second file failed"));
        }
        if self.mode == "crash" {
            std::process::exit(73);
        }
        if self.mode == "progress-transfer" {
            call.progress.begin(
                ProgressPhase::SourceDownload,
                ProgressUnit::Bytes,
                Some(SIZE),
                ProgressTotalKind::Exact,
            )?;
        }
        let mode = self.mode.clone();
        let marker = self.marker.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let _reading = Reading(marker.clone());
            let mut offset = request.offset;
            let mut sequence = 1;
            while offset < SIZE {
                let length = (SIZE - offset).min(MAX_CHUNK_BYTES as u64) as usize;
                if mode == "progress-transfer" {
                    call.progress.report(Progress { completed: offset + length as u64, ..call.progress.latest().unwrap() })?;
                }
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                    data: bytes(offset, length), ..Default::default() };
                offset += length as u64;
                sequence += 1;
                if mode == "progress-read-frame" {
                    yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                        progress: Some(Progress {
                            stage_instance: 1, phase: ProgressPhase::SourceDownload.into(), unit: ProgressUnit::Bytes.into(),
                            completed: offset, total: Some(SIZE), total_kind: ProgressTotalKind::Exact.into(),
                            stage_state: ProgressStageState::Running.into(), ..Default::default()
                        }).into(), ..Default::default() };
                    sequence += 1;
                }
                if matches!(mode.as_str(), "stall" | "progress-transfer" | "progress-read-frame") {
                    mark(&marker, "stalled");
                    call.cancelled.cancelled().await;
                    Err(ConnectError::canceled("fixture cancelled"))?;
                }
                if mode == "truncated" { return; }
            }
            yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset,
                complete: true, ..Default::default() };
            if mode == "late-error" { Err(ConnectError::data_loss("failure after completion frame"))?; }
        }))
    }
}

pub struct Harness {
    pub root: tempfile::TempDir,
    pub store: Arc<Store>,
    pub files: Arc<ManagedFiles>,
    pub host: Host,
    pub plugin: PluginHandle,
    pub runtime: IngestRuntime,
    pub marker: PathBuf,
}

impl Harness {
    pub async fn open(mode: &str, timeout: Duration, budget: u64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::open(&format!("sqlite:{}", root.path().join("jobs.db").display()))
                .await
                .unwrap(),
        );
        let cas = FileStore::open(root.path().join("cas")).unwrap();
        let files = Arc::new(ManagedFiles::new(cas));
        let host = Host::new();
        let marker = root.path().join("provider.events");
        let plugin = register(&host, mode, &marker).await;
        let runtime = IngestRuntime::open(
            store.clone(),
            files.clone(),
            root.path().join("staging"),
            Config {
                lease_ms: 3_000,
                call_timeout: timeout,
                max_staging_bytes: budget,
            },
        )
        .await
        .unwrap();
        Self {
            root,
            store,
            files,
            host,
            plugin,
            runtime,
            marker,
        }
    }

    pub async fn request(&self, source: &str) -> SubmitJob {
        let identity = uuid::Uuid::new_v4().to_string();
        SubmitJob {
            key: JobKey {
                namespace: "aster-import-contract".into(),
                command_id: identity.clone(),
            },
            publication_scope: identity.clone(),
            expected_root: None,
            target_node: self.store.identity().await.unwrap(),
            plugin_id: "ingest-fixture".into(),
            artifact: "v1".into(),
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: identity,
            },
            parent_item_id: None,
            source: source.into(),
            name: source.into(),
            max_file_bytes: SIZE * 2,
        }
    }

    pub async fn close(self, failed: bool) {
        let result = self.runtime.close().await;
        assert_eq!(result.is_err(), failed);
        // A failing provider may already have been reaped by the host. Await
        // every close result; business failure is checked above and in SQL.
        let _ = self.host.close().await;
        self.files.close().await.unwrap();
        drop(self.runtime);
        drop(self.files);
        drop(self.plugin);
        Arc::try_unwrap(self.store)
            .ok()
            .expect("store users drained")
            .close()
            .await
            .unwrap();
    }
}

pub async fn register(host: &Host, mode: &str, marker: &Path) -> PluginHandle {
    let mut executable = Executable::new(std::env::current_exe().unwrap());
    executable.args = ["--exact", "plugin_child", "--ignored", "--nocapture"]
        .into_iter()
        .map(Into::into)
        .collect();
    executable
        .env
        .insert("INGEST_FIXTURE_MODE".into(), mode.into());
    executable.env.insert(
        "INGEST_FIXTURE_MARKER".into(),
        marker.as_os_str().to_owned(),
    );
    executable.env.insert(
        "INGEST_FIXTURE_PID".into(),
        marker.with_extension("pid").into_os_string(),
    );
    host.register(Registration {
        plugin_id: "ingest-fixture".into(),
        artifact: "v1".into(),
        endpoint: Endpoint::Executable(executable),
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_secs(2),
    })
    .await
    .unwrap()
}

pub async fn until_event(path: &Path, event: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            if std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .any(|line| line == event)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("provider event deadline");
}
