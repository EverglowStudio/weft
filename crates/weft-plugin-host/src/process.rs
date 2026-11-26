use crate::{Error, protocol};
use connectrpc::client::CallOptions;
use std::{
    collections::{BTreeMap, HashMap},
    ffi::OsString,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{fs::PermissionsExt, process::ExitStatusExt},
    },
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
    CancellationToken, Empty, HOST_SLOTS, Hello, MAX_PROTOCOL_VERSION, MAX_QUEUED,
    MIN_PROTOCOL_VERSION, Manifest, PLUGIN_SLOTS, PROTOCOL_VERSION, UnixClient,
};

pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_REGISTERED: usize = 64;

/// Environment inheritance is deliberately explicit. The host always sets
/// WEFT_PLUGIN_SOCKET, WEFT_PLUGIN_PROTOCOL_VERSION and its descriptor locator
/// after these entries. Registration owns the optional native descriptor.
pub struct Executable {
    pub path: PathBuf,
    pub args: Vec<OsString>,
    pub env: BTreeMap<OsString, OsString>,
    pub cwd: Option<PathBuf>,
    /// A CLOEXEC descriptor above stdio, consumed by the original spawn. The child
    /// receives the same open file description; stdin/stdout/stderr stay unchanged.
    pub inherited_fd: Option<OwnedFd>,
}
impl Executable {
    pub const INHERITED_FD_ENV: &'static str = "WEFT_PLUGIN_INHERITED_FD";

    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            cwd: None,
            inherited_fd: None,
        }
    }

    /// Consume the descriptor actually inherited from `weft-plugin-host`, then make later exec
    /// inheritance explicit again. A locator without a live inherited fd is rejected.
    ///
    /// # Safety
    /// Call exactly once in the freshly exec'd worker, before creating other fd
    /// owners. The locator must come from `weft-plugin-host` and no Rust owner may already own
    /// that descriptor. This transfers its unique ownership into the returned fd.
    pub unsafe fn take_inherited_fd() -> std::io::Result<OwnedFd> {
        let raw: i32 = std::env::var(Self::INHERITED_FD_ENV)
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|raw| *raw > 2)
            .ok_or_else(|| std::io::Error::other("missing inherited plugin descriptor"))?;
        // SAFETY: scalar fcntl checks liveness; ownership is established by the
        // entry-point contract above, not inferred from an arbitrary integer.
        let flags = unsafe { nix::libc::fcntl(raw, nix::libc::F_GETFD) };
        if flags < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if flags & nix::libc::FD_CLOEXEC != 0 {
            return Err(std::io::Error::other(
                "descriptor was not inherited by the plugin worker",
            ));
        }
        // SAFETY: the fresh entry point transfers this descriptor exactly once.
        let descriptor = unsafe { OwnedFd::from_raw_fd(raw) };
        // SAFETY: the local OwnedFd keeps raw valid. This changes only this child's
        // descriptor flag, never the shared OFD lock or a descriptor in the parent.
        if unsafe { nix::libc::fcntl(raw, nix::libc::F_SETFD, flags | nix::libc::FD_CLOEXEC) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(descriptor)
    }
}
pub enum Endpoint {
    Executable(Executable),
    /// An explicitly managed development server. The host closes its own calls
    /// and connection, but neither kills nor sends Shutdown to this process.
    DevelopmentSocket(PathBuf),
}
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
    pub listings: Arc<Semaphore>,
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
    pub discovery: OnceLock<Arc<weft_plugin_sdk::UnixDiscoveryClient>>,
    pub listings: Arc<Semaphore>,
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
        retain_failure(
            &mut self.failure.lock().expect("plugin failure lock"),
            error,
        );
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
// Calls and the process waiter can finish in either order. A protocol violation
// outranks an unexpected exit, which outranks errors from the broken connection.
fn retain_failure(saved: &mut Option<Error>, error: Error) {
    let replace = match (saved.as_ref(), &error) {
        (None, _) => true,
        (Some(previous), Error::Crashed(status)) => !status.success() && !previous.is_protocol(),
        (Some(Error::Crashed(_)), _) => error.is_protocol(),
        _ => false,
    };
    if replace {
        *saved = Some(error);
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
                listings: Arc::new(Semaphore::new(HOST_SLOTS)),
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
            discovery: OnceLock::new(),
            listings: Arc::new(Semaphore::new(1)),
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
    let (client, discovery) = loop {
        match weft_plugin_sdk::connect_services(path).await {
            Ok(client) => break client,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let mut manifest = client
        .handshake_with_options(
            Hello {
                protocol_version: PROTOCOL_VERSION,
                min_protocol_version: Some(MIN_PROTOCOL_VERSION),
                max_protocol_version: Some(MAX_PROTOCOL_VERSION),
                ..Default::default()
            },
            CallOptions::default().with_timeout(registration.startup_timeout),
        )
        .await?
        .into_owned();
    weft_plugin_sdk::check_manifest(&manifest).map_err(protocol)?;
    let selected = weft_plugin_sdk::negotiate_protocol(
        MIN_PROTOCOL_VERSION..=MAX_PROTOCOL_VERSION,
        weft_plugin_sdk::protocol_range(
            manifest.protocol_version,
            manifest.min_protocol_version,
            manifest.max_protocol_version,
        )
        .map_err(protocol)?,
    )
    .map_err(protocol)?;
    if selected != manifest.protocol_version {
        return Err(protocol(
            weft_plugin_sdk::ConnectError::failed_precondition(
                "plugin selected an unexpected protocol version",
            ),
        ));
    }
    if manifest.plugin_id != registration.plugin_id || manifest.artifact != registration.artifact {
        return Err(Error::Identity);
    }
    manifest.streaming_discover &= selected >= 3;
    let _ = runtime.discovery.set(Arc::new(discovery));
    let _ = runtime.manifest.set(manifest);
    *runtime.client.lock().expect("plugin transport lock") = Some(Arc::new(client));
    Ok(())
}

async fn supervise(
    runtime: Arc<Runtime>,
    mut registration: Registration,
    ready: oneshot::Sender<Result<(), Error>>,
    done: watch::Sender<Option<Result<ExitReport, Error>>>,
) {
    let mut child = None;
    let mut directory = None;
    let prepared = prepare(&mut registration, &mut child, &mut directory);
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
    let result = reap(
        &mut child,
        status,
        request_shutdown(runtime.client().ok()),
        registration.shutdown_timeout,
    )
    .await;
    // Failed preparation may still own an unconsumed descriptor. Close it before
    // publishing the terminal result, including while Host/PluginHandle stay alive.
    drop(registration);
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
        runtime
            .failure
            .lock()
            .expect("plugin failure lock")
            .get_or_insert(Error::Crashed(status));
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
    registration: &mut Registration,
    child: &mut Option<Child>,
    directory: &mut Option<tempfile::TempDir>,
) -> Result<PathBuf, Error> {
    match &mut registration.endpoint {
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
                .env_remove(Executable::INHERITED_FD_ENV)
                .env("WEFT_PLUGIN_SOCKET", &path)
                .env("WEFT_PLUGIN_PROTOCOL_VERSION", PROTOCOL_VERSION.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true);
            if let Some(cwd) = &executable.cwd {
                command.current_dir(cwd);
            }
            if let Some(inherited) = executable.inherited_fd.take() {
                let raw = inherited.as_raw_fd();
                // SAFETY: OwnedFd owns raw. Require CLOEXEC at the parent boundary
                // so unrelated concurrent execs cannot inherit this capability.
                let flags = unsafe { nix::libc::fcntl(raw, nix::libc::F_GETFD) };
                if raw <= 2 || flags < 0 || flags & nix::libc::FD_CLOEXEC == 0 {
                    return Err(Error::Invalid(
                        "inherited descriptor must be CLOEXEC and above stdio",
                    ));
                }
                command.env(Executable::INHERITED_FD_ENV, raw.to_string());
                // SAFETY: the closure owns the descriptor before fork and only
                // calls fcntl/errno after fork. No allocation, mutex or lock-mode
                // change occurs. Only this child's CLOEXEC flag is cleared.
                unsafe {
                    command.pre_exec(move || {
                        let raw = inherited.as_raw_fd();
                        let flags = nix::libc::fcntl(raw, nix::libc::F_GETFD);
                        if flags < 0
                            || nix::libc::fcntl(
                                raw,
                                nix::libc::F_SETFD,
                                flags & !nix::libc::FD_CLOEXEC,
                            ) < 0
                        {
                            return Err(std::io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
            }
            *child = Some(command.spawn()?);
            // The exec'd child now holds the descriptor; do not retain a parent
            // duplicate in the supervisor or in a completed registration.
            drop(command);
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
async fn request_shutdown(client: Option<Arc<UnixClient>>) -> bool {
    let Some(client) = client else {
        return false;
    };
    match tokio::time::timeout(
        CONTROL_TIMEOUT,
        client.shutdown_with_options(
            Empty::default(),
            CallOptions::default().with_timeout(CONTROL_TIMEOUT),
        ),
    )
    .await
    {
        Ok(Ok(_)) => true,
        // Connect attaches response headers to the SDK's retained cleanup
        // error. A disconnected socket and a local deadline have no response.
        Ok(Err(error)) => !error.response_headers().is_empty(),
        Err(_) => false,
    }
}

async fn reap(
    child: &mut Option<Child>,
    status: Option<ExitStatus>,
    shutdown: impl Future<Output = bool>,
    grace: Duration,
) -> Result<ExitReport, Error> {
    let Some(child) = child.as_mut() else {
        return Ok(ExitReport {
            status: None,
            forced: false,
        });
    };
    let (status, shutdown_replied) = if let Some(status) = status.or(child.try_wait()?) {
        (status, false)
    } else {
        // The socket can close before waitpid can observe the child's exit.
        // A reply, including an SDK error, identifies a handled Shutdown.
        let replied = shutdown.await;
        match tokio::time::timeout(grace, child.wait()).await {
            Ok(result) => (result?, replied),
            Err(_) => {
                // Always wait, including when signalling the child fails.
                let kill = child.start_kill();
                let status = child.wait().await;
                kill?;
                let status = status?;
                if status.signal() == Some(nix::libc::SIGKILL) {
                    return Ok(ExitReport {
                        status: Some(status),
                        forced: true,
                    });
                }
                // A natural exit can win the race with the grace-period kill.
                (status, replied)
            }
        }
    };
    if !status.success() && !shutdown_replied {
        return Err(Error::Crashed(status));
    }
    Ok(ExitReport {
        status: Some(status),
        forced: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_plugin_sdk::{ConnectError, Invocation};

    #[tokio::test]
    async fn transport_cleanup_before_waitpid_preserves_the_real_crash_status() {
        let socket_dir = tempfile::tempdir().unwrap();
        let path = socket_dir.path().join("rpc.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let (client, peer) = tokio::join!(weft_plugin_sdk::connect(path), listener.accept());
        let client = Arc::new(client.unwrap());
        drop(peer.unwrap());
        drop(listener);

        let mut child = Command::new("/bin/sh")
            .args(["-c", "read gate; exit 73"])
            .stdin(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        // Holding the pipe open keeps the process alive through try_wait and
        // the failed Shutdown, independently of the OS's socket/reap ordering.
        let exit_gate = child.stdin.take().unwrap();
        let cause = client.resolve(Default::default()).await.unwrap_err();
        let cleanup = client.cancel(Invocation::default()).await.unwrap_err();
        let mut failure = Some(Error::CallCleanup {
            cause: Arc::new(cause.into()),
            cleanup: Arc::new(cleanup.into()),
        });
        let shutdown = async {
            let replied = request_shutdown(Some(client)).await;
            drop(exit_gate);
            replied
        };
        let crash = reap(&mut Some(child), None, shutdown, Duration::from_secs(5))
            .await
            .unwrap_err();
        retain_failure(&mut failure, crash);
        assert!(matches!(failure, Some(Error::Crashed(status)) if status.code() == Some(73)));
    }

    #[test]
    fn protocol_failure_survives_either_order_of_call_completion_and_process_exit() {
        let protocol = Error::CallCleanup {
            cause: Arc::new(protocol(ConnectError::data_loss("invalid response"))),
            cleanup: Arc::new(Error::Closed),
        };
        let crash = Error::Crashed(ExitStatus::from_raw(73 << 8));
        for (first, second) in [(protocol.clone(), crash.clone()), (crash, protocol)] {
            let mut failure = Some(first);
            retain_failure(&mut failure, second);
            assert!(matches!(failure, Some(Error::CallCleanup { .. })));
        }
    }
}
