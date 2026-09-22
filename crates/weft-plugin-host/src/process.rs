use crate::{Error, protocol};
use connectrpc::client::CallOptions;
use std::{
    collections::{BTreeMap, HashMap},
    ffi::OsString,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::{Semaphore, oneshot, watch},
};
use tokio_util::task::TaskTracker;
use weft_plugin_sdk::{
    CancellationToken, Empty, HOST_SLOTS, Hello, MAX_QUEUED, Manifest, PLUGIN_SLOTS,
    PROTOCOL_VERSION, UnixClient,
};

pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_REGISTERED: usize = 64;

/// Environment inheritance is deliberately explicit. The host always sets
/// WEFT_PLUGIN_SOCKET and WEFT_PLUGIN_PROTOCOL_VERSION after these entries.
#[derive(Clone)]
pub struct Executable {
    pub path: PathBuf,
    pub args: Vec<OsString>,
    pub env: BTreeMap<OsString, OsString>,
    pub cwd: Option<PathBuf>,
}
impl Executable {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
        }
    }
}
#[derive(Clone)]
pub enum Endpoint {
    Executable(Executable),
    /// An explicitly managed development server. The host closes its own calls
    /// and connection, but neither kills nor sends Shutdown to this process.
    DevelopmentSocket(PathBuf),
}
#[derive(Clone)]
pub struct Registration {
    pub plugin_id: String,
    pub artifact: String,
    pub endpoint: Endpoint,
    pub startup_timeout: Duration,
    pub shutdown_timeout: Duration,
}
impl Registration {
    pub fn executable(
        plugin_id: impl Into<String>,
        artifact: impl Into<String>,
        path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            plugin_id: plugin_id.into(),
            artifact: artifact.into(),
            endpoint: Endpoint::Executable(Executable::new(path)),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct ExitReport {
    /// None for a development endpoint, whose process is not owned by the host.
    pub status: Option<ExitStatus>,
    pub forced: bool,
}

pub(crate) struct Scheduler {
    pub slots: Arc<Semaphore>,
    pub queue: Arc<Semaphore>,
}
struct Registry {
    closing: bool,
    plugins: HashMap<String, Arc<Runtime>>,
}
pub struct Host {
    registry: Mutex<Registry>,
    scheduler: Arc<Scheduler>,
}
#[derive(Clone)]
pub struct PluginHandle {
    pub(crate) runtime: Arc<Runtime>,
}
pub(crate) struct Runtime {
    pub gate: Mutex<bool>,
    pub stop: CancellationToken,
    pub tracker: TaskTracker,
    client: Mutex<Option<Arc<UnixClient>>>,
    pub manifest: OnceLock<Manifest>,
    pub scheduler: Arc<Scheduler>,
    pub slots: Arc<Semaphore>,
    failure: Mutex<Option<Error>>,
    done: watch::Receiver<Option<Result<ExitReport, Error>>>,
}
impl Runtime {
    pub fn stop(&self) {
        *self.gate.lock().expect("plugin admission lock") = true;
        self.stop.cancel();
        self.tracker.close();
    }
    pub fn fail(&self, error: Error) {
        self.failure
            .lock()
            .expect("plugin failure lock")
            .get_or_insert(error);
        self.stop();
    }
    pub fn stopped_error(&self) -> Error {
        self.failure
            .lock()
            .expect("plugin failure lock")
            .clone()
            .unwrap_or(Error::Closed)
    }
    pub fn client(&self) -> Result<Arc<UnixClient>, Error> {
        self.client
            .lock()
            .expect("plugin transport lock")
            .clone()
            .ok_or_else(|| self.stopped_error())
    }
    pub(crate) async fn wait(&self) -> Result<ExitReport, Error> {
        let mut done = self.done.clone();
        loop {
            if let Some(value) = done.borrow_and_update().clone() {
                return value;
            }
            done.changed().await.map_err(|_| Error::WorkerStopped)?;
        }
    }
}
impl Default for Host {
    fn default() -> Self {
        Self::new()
    }
}
impl Host {
    pub fn new() -> Self {
        Self {
            registry: Mutex::new(Registry {
                closing: false,
                plugins: HashMap::new(),
            }),
            scheduler: Arc::new(Scheduler {
                slots: Arc::new(Semaphore::new(HOST_SLOTS)),
                queue: Arc::new(Semaphore::new(MAX_QUEUED)),
            }),
        }
    }
    pub async fn register(&self, registration: Registration) -> Result<PluginHandle, Error> {
        if registration.plugin_id.is_empty()
            || registration.plugin_id.len() > 256
            || registration.artifact.is_empty()
            || registration.artifact.len() > 256
            || registration.startup_timeout.is_zero()
            || registration.shutdown_timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(registration.startup_timeout)
                .is_none()
            || tokio::time::Instant::now()
                .checked_add(registration.shutdown_timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid registration identity or timeout"));
        }
        let (done_tx, done) = watch::channel(None);
        let (ready_tx, ready) = oneshot::channel();
        let runtime = Arc::new(Runtime {
            gate: Mutex::new(false),
            stop: CancellationToken::new(),
            tracker: TaskTracker::new(),
            client: Mutex::new(None),
            manifest: OnceLock::new(),
            scheduler: self.scheduler.clone(),
            slots: Arc::new(Semaphore::new(PLUGIN_SLOTS)),
            failure: Mutex::new(None),
            done,
        });
        {
            let mut registry = self.registry.lock().expect("plugin registry lock");
            if registry.closing {
                return Err(Error::Closed);
            }
            if registry.plugins.contains_key(&registration.plugin_id) {
                return Err(Error::Invalid(
                    "plugin is already registered; remove it before replacement",
                ));
            }
            if registry.plugins.len() >= MAX_REGISTERED {
                return Err(Error::Capacity);
            }
            registry
                .plugins
                .insert(registration.plugin_id.clone(), runtime.clone());
        }
        let plugin_id = registration.plugin_id.clone();
        let worker = runtime.clone();
        tokio::spawn(async move {
            supervise(worker, registration, ready_tx, done_tx).await;
        });
        // Cancelling registration still terminates and reaps its spawned child.
        let mut guard = RegisterGuard(Some(runtime.clone()));
        match ready.await.map_err(|_| Error::WorkerStopped)? {
            Ok(()) => {
                guard.0.take();
                Ok(PluginHandle { runtime })
            }
            Err(error) => {
                runtime.stop();
                let _ = runtime.wait().await;
                let mut registry = self.registry.lock().expect("plugin registry lock");
                if registry
                    .plugins
                    .get(&plugin_id)
                    .is_some_and(|value| Arc::ptr_eq(value, &runtime))
                {
                    registry.plugins.remove(&plugin_id);
                }
                Err(error)
            }
        }
    }
    pub async fn remove(&self, plugin_id: &str) -> Result<ExitReport, Error> {
        let runtime = self
            .registry
            .lock()
            .expect("plugin registry lock")
            .plugins
            .get(plugin_id)
            .cloned()
            .ok_or(Error::Invalid("plugin is not registered"))?;
        runtime.stop();
        let result = runtime.wait().await;
        let mut registry = self.registry.lock().expect("plugin registry lock");
        if registry
            .plugins
            .get(plugin_id)
            .is_some_and(|value| Arc::ptr_eq(value, &runtime))
        {
            registry.plugins.remove(plugin_id);
        }
        result
    }
    /// Idempotent and cancellation-safe: every caller waits for process reaping,
    /// operation cleanup and socket-directory removal. Failures remain sticky.
    pub async fn close(&self) -> Result<(), Error> {
        let plugins: Vec<_> = {
            let mut registry = self.registry.lock().expect("plugin registry lock");
            registry.closing = true;
            registry.plugins.values().cloned().collect()
        };
        for plugin in &plugins {
            plugin.stop();
        }
        let mut failure = None;
        for plugin in plugins {
            if let Err(error) = plugin.wait().await {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        for plugin in self
            .registry
            .get_mut()
            .expect("plugin registry lock")
            .plugins
            .values()
        {
            plugin.stop();
        }
    }
}
struct RegisterGuard(Option<Arc<Runtime>>);
impl Drop for RegisterGuard {
    fn drop(&mut self) {
        if let Some(runtime) = &self.0 {
            runtime.stop();
        }
    }
}
impl PluginHandle {
    pub fn manifest(&self) -> &Manifest {
        self.runtime
            .manifest
            .get()
            .expect("registered plugin manifest")
    }
    pub async fn close(&self) -> Result<ExitReport, Error> {
        self.runtime.stop();
        self.runtime.wait().await
    }
    pub async fn wait_exit(&self) -> Result<ExitReport, Error> {
        self.runtime.wait().await
    }
}

async fn handshake(
    runtime: &Runtime,
    path: &std::path::Path,
    registration: &Registration,
) -> Result<(), Error> {
    let client = loop {
        match weft_plugin_sdk::connect(path).await {
            Ok(client) => break client,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let manifest = client
        .handshake_with_options(
            Hello {
                protocol_version: PROTOCOL_VERSION,
                ..Default::default()
            },
            CallOptions::default().with_timeout(registration.startup_timeout),
        )
        .await?
        .into_owned();
    weft_plugin_sdk::check_manifest(&manifest).map_err(protocol)?;
    if manifest.plugin_id != registration.plugin_id || manifest.artifact != registration.artifact {
        return Err(Error::Identity);
    }
    let _ = runtime.manifest.set(manifest);
    *runtime.client.lock().expect("plugin transport lock") = Some(Arc::new(client));
    Ok(())
}

async fn supervise(
    runtime: Arc<Runtime>,
    registration: Registration,
    ready: oneshot::Sender<Result<(), Error>>,
    done: watch::Sender<Option<Result<ExitReport, Error>>>,
) {
    let mut child = None;
    let mut directory = None;
    let prepared = prepare(&registration, &mut child, &mut directory);
    let startup = match prepared {
        Err(error) => Err(error),
        Ok(path) => tokio::select! {
            biased;
            _ = runtime.stop.cancelled() => Err(Error::Closed),
            status = wait_child(&mut child) => Err(status.map(Error::Crashed).unwrap_or_else(|error| error)),
            result = tokio::time::timeout(registration.startup_timeout, handshake(&runtime, &path, &registration)) => result.unwrap_or(Err(Error::Timeout)),
        },
    };
    let started = startup.is_ok();
    if let Err(error) = &startup {
        runtime.fail(error.clone());
    }
    let _ = ready.send(startup);
    let mut status = None;
    if started {
        tokio::select! {
            biased;
            _ = runtime.stop.cancelled() => {},
            result = wait_child(&mut child) => match result {
                Ok(value) => { status = Some(value); runtime.fail(Error::Crashed(value)); }
                Err(error) => runtime.fail(error),
            }
        }
    }
    runtime.stop();
    // Calls cancel their exact leases before transport and process cleanup.
    runtime.tracker.wait().await;
    let result = reap(&runtime, &mut child, status, registration.shutdown_timeout).await;
    // Releasing the final transport handle closes Connect's bounded worker.
    runtime.client.lock().expect("plugin transport lock").take();
    if let Err(error) = &result {
        runtime.fail(error.clone());
    }
    if let Ok(report) = &result
        && !report.forced
        && let Some(status) = report.status
        && !status.success()
    {
        // Shutdown may make the SDK exit with its retained cleanup failure.
        // That later exit must not replace the cause already saved by a call.
        runtime.fail(Error::Crashed(status));
    }
    if let Some(directory) = directory
        && let Err(error) = directory.close()
    {
        runtime.fail(error.into());
    }
    let failure = runtime.failure.lock().expect("plugin failure lock").clone();
    done.send_replace(Some(match failure {
        Some(error) => Err(error),
        None => result,
    }));
}

fn prepare(
    registration: &Registration,
    child: &mut Option<Child>,
    directory: &mut Option<tempfile::TempDir>,
) -> Result<PathBuf, Error> {
    match &registration.endpoint {
        Endpoint::DevelopmentSocket(path) => Ok(path.clone()),
        Endpoint::Executable(executable) => {
            let dir = tempfile::Builder::new()
                .prefix("wp-")
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()?;
            let path = dir.path().join("rpc.sock");
            let mut command = Command::new(&executable.path);
            command
                .args(&executable.args)
                .env_clear()
                .envs(&executable.env)
                .env("WEFT_PLUGIN_SOCKET", &path)
                .env("WEFT_PLUGIN_PROTOCOL_VERSION", PROTOCOL_VERSION.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true);
            if let Some(cwd) = &executable.cwd {
                command.current_dir(cwd);
            }
            *child = Some(command.spawn()?);
            *directory = Some(dir);
            Ok(path)
        }
    }
}
async fn wait_child(child: &mut Option<Child>) -> Result<ExitStatus, Error> {
    match child {
        Some(child) => child.wait().await.map_err(Into::into),
        None => std::future::pending().await,
    }
}
async fn reap(
    runtime: &Runtime,
    child: &mut Option<Child>,
    status: Option<ExitStatus>,
    grace: Duration,
) -> Result<ExitReport, Error> {
    let Some(child) = child.as_mut() else {
        return Ok(ExitReport {
            status: None,
            forced: false,
        });
    };
    if let Some(status) = status.or(child.try_wait()?) {
        // An exit observed before Shutdown can explain a racing Cancel
        // transport failure. Preserve the existing crash/protocol precedence
        // only here; a later shutdown exit cannot establish that ordering.
        if !status.success() {
            let mut failure = runtime.failure.lock().expect("plugin failure lock");
            if !failure.as_ref().is_some_and(Error::is_protocol) {
                *failure = Some(Error::Crashed(status));
            }
        }
        return Ok(ExitReport {
            status: Some(status),
            forced: false,
        });
    }
    if let Ok(client) = runtime.client() {
        let _ = tokio::time::timeout(
            CONTROL_TIMEOUT,
            client.shutdown_with_options(
                Empty::default(),
                CallOptions::default().with_timeout(CONTROL_TIMEOUT),
            ),
        )
        .await;
    }
    match tokio::time::timeout(grace, child.wait()).await {
        Ok(result) => Ok(ExitReport {
            status: Some(result?),
            forced: false,
        }),
        Err(_) => {
            // Kill and wait are separate so even a kill failure still attempts
            // reaping. A kill failure remains an error instead of detaching Child.
            let kill = child.start_kill();
            let status = child.wait().await;
            kill?;
            Ok(ExitReport {
                status: Some(status?),
                forced: true,
            })
        }
    }
}
