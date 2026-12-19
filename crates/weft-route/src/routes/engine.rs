use super::{
    CancellationToken, RouteCatalog, RouteError,
    config::{self, ControllerEndpoint},
    controller::Controller,
};
use sha2::{Digest, Sha256};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::process::{Child, Command};

pub const MIHOMO_VERSION: &str = "v1.19.31";
pub const MIHOMO_ASSET: &str = "mihomo-linux-amd64-v1-v1.19.31.gz";
pub const MIHOMO_ARCHIVE_SHA256: &str =
    "d4304c546c3cddcb6fafd4b4fddb0ba1a95ffa36606fda56d75db2e59ad24114";
const MAX_ARCHIVE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_EXECUTABLE_BYTES: u64 = 128 * 1024 * 1024;

/// A verified release shared by private generations. Each start reopens the configured archive.
#[derive(Clone)]
pub struct MihomoArtifact(Arc<VerifiedArchive>);

struct VerifiedArchive {
    path: PathBuf,
    compressed: Box<[u8]>,
    executable: Box<[u8]>,
}

impl MihomoArtifact {
    pub async fn verify(archive: PathBuf) -> Result<Self, RouteError> {
        tokio::task::spawn_blocking(move || read_verified_archive(archive))
            .await
            .map_err(|_| RouteError::Artifact)?
    }

    /// Re-verify that the on-disk archive still matches the verified release bytes.
    pub async fn verify_current(&self) -> Result<(), RouteError> {
        let artifact = self.clone();
        tokio::task::spawn_blocking(move || {
            let verified = &artifact.0;
            check_current_archive(&verified.path, &verified.compressed)
        })
        .await
        .map_err(|_| RouteError::Artifact)?
    }

    #[cfg(test)]
    pub(super) fn test_fixture(path: PathBuf, compressed: Vec<u8>) -> Self {
        Self(Arc::new(VerifiedArchive {
            path,
            compressed: compressed.into_boxed_slice(),
            executable: Vec::new().into_boxed_slice(),
        }))
    }
}

#[derive(Clone)]
pub struct RouteEngineConfig {
    pub artifact: MihomoArtifact,
    /// A new private subdirectory is created here for each generation.
    pub directory: PathBuf,
    /// Catalog-validation controller. Each active lease allocates its own loopback ports.
    pub controller: SocketAddr,
}

#[derive(Clone)]
pub(super) enum EngineSource {
    Mihomo(RouteEngineConfig),
    #[cfg(test)]
    Fixture {
        executable: PathBuf,
        directory: PathBuf,
        controller: SocketAddr,
        mode: String,
    },
}

#[cfg(not(unix))]
fn allocate_ephemeral_controller(catalog: &RouteCatalog) -> Result<SocketAddr, RouteError> {
    use std::net::{Ipv4Addr, TcpListener};
    let mut collided = Vec::new();
    for _ in 0..16 {
        let listener =
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|_| RouteError::Engine)?;
        let address = listener.local_addr().map_err(|_| RouteError::Engine)?;
        if !catalog
            .nodes
            .iter()
            .any(|node| node.mixed_port == address.port())
        {
            drop(listener);
            drop(collided);
            return Ok(address);
        }
        collided.push(listener);
    }
    Err(RouteError::Engine)
}

#[cfg(unix)]
fn short_unique_hex() -> String {
    let bytes = *uuid::Uuid::now_v7().as_bytes();
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(12);
    for byte in &bytes[10..16] {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(unix)]
fn prepare_unix_controller(
    generation_dir: &Path,
) -> Result<(PathBuf, Option<PathBuf>), RouteError> {
    use std::os::unix::{fs::DirBuilderExt, net::SocketAddr as UnixSocketAddr};
    let primary = generation_dir.join("controller.sock");
    if UnixSocketAddr::from_pathname(&primary).is_ok() {
        return Ok((primary, None));
    }
    let compact = generation_dir.join("c.sock");
    if UnixSocketAddr::from_pathname(&compact).is_ok() {
        return Ok((compact, None));
    }
    // If the configured generation root is deeply nested beyond OS sun_path limits,
    // place the private controller socket in a dedicated 0700 temp directory.
    let tmp = Path::new("/tmp");
    let base = if tmp.is_dir() {
        tmp.to_path_buf()
    } else {
        std::env::temp_dir()
    };
    let extra_dir = base.join(format!("wrc-{}", short_unique_hex()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&extra_dir)
        .map_err(|_| RouteError::Engine)?;
    let socket_path = extra_dir.join("controller.sock");
    if UnixSocketAddr::from_pathname(&socket_path).is_err() {
        let _ = std::fs::remove_dir_all(&extra_dir);
        return Err(RouteError::Engine);
    }
    Ok((socket_path, Some(extra_dir)))
}

fn validation_only_controller(
    configured: SocketAddr,
    catalog: &RouteCatalog,
) -> Result<ControllerEndpoint, RouteError> {
    if !configured.ip().is_loopback() {
        return Err(RouteError::Invalid);
    }
    if configured.port() != 0 {
        return Ok(ControllerEndpoint::Tcp(configured));
    }
    #[cfg(unix)]
    {
        let _ = catalog;
        Ok(ControllerEndpoint::Unix(PathBuf::from(
            "/tmp/weft-validation.sock",
        )))
    }
    #[cfg(not(unix))]
    {
        let port = (1024u16..=u16::MAX)
            .find(|&port| !catalog.nodes.iter().any(|node| node.mixed_port == port))
            .ok_or(RouteError::Invalid)?;
        Ok(ControllerEndpoint::Tcp(SocketAddr::new(
            configured.ip(),
            port,
        )))
    }
}

impl EngineSource {
    fn controller_addr(&self) -> SocketAddr {
        match self {
            Self::Mihomo(config) => config.controller,
            #[cfg(test)]
            Self::Fixture { controller, .. } => *controller,
        }
    }

    pub(super) async fn start_lease(
        &self,
        catalog: &RouteCatalog,
        node_id: &str,
        stop: &CancellationToken,
    ) -> Result<(Engine, SocketAddr), RouteError> {
        use std::net::{Ipv4Addr, TcpListener};
        let controller =
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|_| RouteError::Engine)?;
        let inbound =
            TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|_| RouteError::Engine)?;
        let address = inbound.local_addr().map_err(|_| RouteError::Engine)?;
        let controller_address = controller.local_addr().map_err(|_| RouteError::Engine)?;
        let mut source = self.clone();
        match &mut source {
            Self::Mihomo(options) => options.controller = controller_address,
            #[cfg(test)]
            Self::Fixture { controller, .. } => *controller = controller_address,
        }
        let mut catalog = catalog.clone();
        catalog.nodes.retain(|node| node.id == node_id);
        let node = catalog.nodes.first_mut().ok_or(RouteError::Unavailable)?;
        node.mixed_port = address.port();
        catalog
            .subscriptions
            .retain(|subscription| subscription.id == node.subscription_id);
        catalog.pools.clear();
        // Mihomo cannot inherit listeners. A competing bind fails readiness;
        // the endpoint is never issued before the authenticated controller checks pass.
        drop((controller, inbound));
        let engine = source.start(&catalog, stop).await?;
        Ok((engine, address))
    }

    pub(super) fn validate_catalog(&self, catalog: &RouteCatalog) -> Result<(), RouteError> {
        let controller = validation_only_controller(self.controller_addr(), catalog)?;
        config::generate(catalog, &controller, "validation-only").map(|_| ())
    }

    pub(super) async fn verify_standby_artifact(&self) -> Result<(), RouteError> {
        if !self.controller_addr().ip().is_loopback() {
            return Err(RouteError::Invalid);
        }
        match self {
            Self::Mihomo(config) => {
                config.artifact.verify_current().await?;
                let metadata = tokio::fs::metadata(&config.directory)
                    .await
                    .map_err(|_| RouteError::Engine)?;
                if !metadata.is_dir() {
                    return Err(RouteError::Engine);
                }
                Ok(())
            }
            #[cfg(test)]
            Self::Fixture {
                executable,
                directory,
                ..
            } => {
                let exec_meta = tokio::fs::metadata(executable)
                    .await
                    .map_err(|_| RouteError::Artifact)?;
                if !exec_meta.is_file() {
                    return Err(RouteError::Artifact);
                }
                let dir_meta = tokio::fs::metadata(directory)
                    .await
                    .map_err(|_| RouteError::Engine)?;
                if !dir_meta.is_dir() {
                    return Err(RouteError::Engine);
                }
                Ok(())
            }
        }
    }

    /// Spawn a temporary catalog-validation engine using a private `0700` Unix
    /// domain socket controller (`external-controller-unix`) so validation never
    /// collides with an active host's fixed controller port and never exposes
    /// the controller bearer secret to a TCP port-claim race.
    pub(super) async fn start_validation(
        &self,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Engine, RouteError> {
        if !self.controller_addr().ip().is_loopback() {
            return Err(RouteError::Invalid);
        }
        #[cfg(unix)]
        {
            self.start_inner(catalog, stop, true).await
        }
        #[cfg(not(unix))]
        {
            let controller_address = allocate_ephemeral_controller(catalog)?;
            let mut source = self.clone();
            match &mut source {
                Self::Mihomo(options) => options.controller = controller_address,
                #[cfg(test)]
                Self::Fixture { controller, .. } => *controller = controller_address,
            }
            source.start_inner(catalog, stop, false).await
        }
    }

    pub(super) async fn start(
        &self,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Engine, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let configured = self.controller_addr();
        if !configured.ip().is_loopback() {
            return Err(RouteError::Invalid);
        }
        if configured.port() == 0 {
            #[cfg(unix)]
            {
                return self.start_inner(catalog, stop, true).await;
            }
            #[cfg(not(unix))]
            {
                let controller_address = allocate_ephemeral_controller(catalog)?;
                let mut source = self.clone();
                match &mut source {
                    Self::Mihomo(options) => options.controller = controller_address,
                    #[cfg(test)]
                    Self::Fixture { controller, .. } => *controller = controller_address,
                }
                return source.start_inner(catalog, stop, false).await;
            }
        }
        self.start_inner(catalog, stop, false).await
    }

    async fn start_inner(
        &self,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
        use_private_unix: bool,
    ) -> Result<Engine, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        match self {
            Self::Mihomo(config) => Engine::start(config, catalog, stop, use_private_unix).await,
            #[cfg(test)]
            Self::Fixture {
                executable,
                directory,
                controller,
                mode,
            } => {
                let secret = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
                #[cfg(unix)]
                let dir_name = if use_private_unix {
                    format!("val-{}", short_unique_hex())
                } else {
                    format!("fixture-{}", uuid::Uuid::now_v7())
                };
                #[cfg(not(unix))]
                let dir_name = format!("fixture-{}", uuid::Uuid::now_v7());
                let directory = directory.join(dir_name);
                #[cfg(unix)]
                let (endpoint, extra_socket_dir) = if use_private_unix {
                    let (sock, extra) = prepare_unix_controller(&directory)?;
                    (ControllerEndpoint::Unix(sock), extra)
                } else {
                    (ControllerEndpoint::Tcp(*controller), None)
                };
                #[cfg(not(unix))]
                let (endpoint, extra_socket_dir) = {
                    let _ = use_private_unix;
                    (ControllerEndpoint::Tcp(*controller), None)
                };
                let bytes = match config::generate(catalog, &endpoint, &secret) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        if let Some(extra) = extra_socket_dir {
                            let _ = tokio::fs::remove_dir_all(&extra).await;
                        }
                        return Err(error);
                    }
                };
                let created = (|| {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
                        std::fs::DirBuilder::new()
                            .mode(0o700)
                            .create(&directory)
                            .map_err(|_| RouteError::Engine)?;
                        let mut file = std::fs::OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .mode(0o600)
                            .open(directory.join("config.yaml"))
                            .map_err(|_| RouteError::Engine)?;
                        file.write_all(&bytes).map_err(|_| RouteError::Engine)?;
                    }
                    #[cfg(not(unix))]
                    {
                        std::fs::create_dir(&directory).map_err(|_| RouteError::Engine)?;
                        std::fs::write(directory.join("config.yaml"), &bytes)
                            .map_err(|_| RouteError::Engine)?;
                    }
                    std::fs::write(directory.join("fixture-mode"), mode)
                        .map_err(|_| RouteError::Engine)?;
                    Ok::<(), RouteError>(())
                })();
                if let Err(error) = created {
                    let _ = tokio::fs::remove_dir_all(&directory).await;
                    if let Some(extra) = extra_socket_dir {
                        let _ = tokio::fs::remove_dir_all(&extra).await;
                    }
                    return Err(error);
                }
                let result = Engine::launch(
                    executable,
                    directory.clone(),
                    extra_socket_dir.clone(),
                    &endpoint,
                    secret,
                    catalog,
                    stop,
                )
                .await;
                if result.is_err() {
                    let _ = tokio::fs::remove_dir_all(&directory).await;
                    if let Some(extra) = extra_socket_dir {
                        let _ = tokio::fs::remove_dir_all(&extra).await;
                    }
                }
                result
            }
        }
    }
}

pub(super) struct Engine {
    pub(super) controller: Controller,
    child: Child,
    directory: PathBuf,
    extra_socket_dir: Option<PathBuf>,
    detached: bool,
}

impl Engine {
    pub(super) async fn start(
        options: &RouteEngineConfig,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
        use_private_unix: bool,
    ) -> Result<Self, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            return Err(RouteError::Artifact);
        }
        let secret = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
        #[cfg(unix)]
        let dir_name = if use_private_unix {
            format!("val-{}", short_unique_hex())
        } else {
            format!("generation-{}", uuid::Uuid::now_v7())
        };
        #[cfg(not(unix))]
        let dir_name = format!("generation-{}", uuid::Uuid::now_v7());
        let directory = options.directory.join(dir_name);
        #[cfg(unix)]
        let (endpoint, extra_socket_dir) = if use_private_unix {
            let (sock, extra) = prepare_unix_controller(&directory)?;
            (ControllerEndpoint::Unix(sock), extra)
        } else {
            (ControllerEndpoint::Tcp(options.controller), None)
        };
        #[cfg(not(unix))]
        let (endpoint, extra_socket_dir) = {
            let _ = use_private_unix;
            (ControllerEndpoint::Tcp(options.controller), None)
        };
        let bytes = match config::generate(catalog, &endpoint, &secret) {
            Ok(bytes) => bytes,
            Err(error) => {
                if let Some(extra) = extra_socket_dir {
                    let _ = tokio::fs::remove_dir_all(&extra).await;
                }
                return Err(error);
            }
        };
        let artifact = options.artifact.clone();
        let stopped = stop.clone();
        let target = directory.clone();
        let executable = match tokio::task::spawn_blocking(move || {
            let verified = &artifact.0;
            check_current_archive(&verified.path, &verified.compressed)?;
            if stopped.is_cancelled() {
                return Err(RouteError::Cancelled);
            }
            write_private_generation(&target, &bytes, &verified.executable)
        })
        .await
        .map_err(|_| RouteError::Artifact)
        .and_then(|res| res)
        {
            Ok(executable) => executable,
            Err(error) => {
                if let Some(extra) = extra_socket_dir {
                    let _ = tokio::fs::remove_dir_all(&extra).await;
                }
                return Err(error);
            }
        };
        let result = Self::launch(
            &executable,
            directory.clone(),
            extra_socket_dir.clone(),
            &endpoint,
            secret,
            catalog,
            stop,
        )
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_dir_all(&directory).await;
            if let Some(extra) = extra_socket_dir {
                let _ = tokio::fs::remove_dir_all(&extra).await;
            }
        }
        result
    }

    async fn launch(
        executable: &Path,
        directory: PathBuf,
        extra_socket_dir: Option<PathBuf>,
        endpoint: &ControllerEndpoint,
        secret: String,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Self, RouteError> {
        // Materialization is awaited before this check, so no detached writer or child
        // can outlive the supervisor's close completion.
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let mut check_command = command(executable, &directory);
        check_command.arg("-t").kill_on_drop(true);
        let mut check = check_command.spawn().map_err(|_| RouteError::Engine)?;
        let checked = tokio::select! { biased;
            _ = stop.cancelled() => Err(RouteError::Cancelled),
            result = tokio::time::timeout(Duration::from_secs(10), check.wait()) => match result {
                Ok(Ok(status)) if status.success() => Ok(()),
                _ => Err(RouteError::Engine),
            },
        };
        if let Err(error) = checked {
            terminate(&mut check).await?;
            return Err(error);
        }
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let controller = Controller::from_endpoint(endpoint, secret)?;
        let child = command(executable, &directory)
            .spawn()
            .map_err(|_| RouteError::Engine)?;
        let mut engine = Self {
            controller,
            child,
            directory,
            extra_socket_dir,
            detached: false,
        };
        let ready = async {
            loop {
                if engine.exited()? {
                    return Err(RouteError::Engine);
                }
                match engine.controller.ready(catalog).await {
                    Ok(()) => return Ok(()),
                    Err(RouteError::Artifact) => return Err(RouteError::Artifact),
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        };
        let ready = tokio::select! { biased;
            _ = stop.cancelled() => Err(RouteError::Cancelled),
            result = tokio::time::timeout(Duration::from_secs(15), ready) => {
                result.unwrap_or(Err(RouteError::Engine))
            },
        };
        if let Err(error) = ready {
            engine.close().await?;
            return Err(error);
        }
        Ok(engine)
    }

    pub(super) fn exited(&mut self) -> Result<bool, RouteError> {
        self.child
            .try_wait()
            .map(|status| status.is_some())
            .map_err(|_| RouteError::Engine)
    }

    /// Detach the running proxy engine for rolling host handoff without
    /// terminating the child process or removing its directories.
    pub(super) fn detach(mut self) -> (Option<u32>, Option<u32>, PathBuf, Option<PathBuf>) {
        self.detached = true;
        let pid = self.child.id();
        #[cfg(unix)]
        let pgid = pid;
        #[cfg(not(unix))]
        let pgid = None;
        (
            pid,
            pgid,
            self.directory.clone(),
            self.extra_socket_dir.clone(),
        )
    }

    pub(super) async fn close(&mut self) -> Result<(), RouteError> {
        terminate(&mut self.child).await?;
        let mut result = match tokio::fs::remove_dir_all(&self.directory).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(RouteError::Shutdown),
        };
        if let Some(extra) = self.extra_socket_dir.take() {
            match tokio::fs::remove_dir_all(&extra).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => result = Err(RouteError::Shutdown),
            }
        }
        result
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if self.detached {
            return;
        }
        let _ = self.child.start_kill();
        if let Some(extra) = self.extra_socket_dir.take() {
            let _ = std::fs::remove_dir_all(extra);
        }
    }
}

fn command(executable: &Path, directory: &Path) -> Command {
    let mut command = Command::new(executable);
    command
        .arg("-d")
        .arg(directory)
        .arg("-f")
        .arg(directory.join("config.yaml"))
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(false);
    #[cfg(unix)]
    {
        // Isolate the proxy engine in its own process group so stopping the
        // host's process group during rolling handoff never kills a detached engine.
        command.process_group(0);
    }
    command
}

#[cfg(unix)]
const DETACHED_TERM_WAIT: Duration = Duration::from_secs(2);
#[cfg(unix)]
const DETACHED_KILL_WAIT: Duration = Duration::from_secs(2);
#[cfg(unix)]
const DETACHED_POLL_INTERVAL: Duration = Duration::from_millis(10);

#[cfg(unix)]
fn validated_detached_targets(
    engine_pid: Option<u32>,
    engine_pgid: Option<u32>,
) -> (Option<i32>, Option<i32>) {
    let self_pid = nix::unistd::getpid().as_raw();
    let self_pgid = nix::unistd::getpgrp().as_raw();
    let pid = engine_pid
        .and_then(|raw| i32::try_from(raw).ok())
        .filter(|&pid| pid > 1 && pid != self_pid);
    let pgid = engine_pgid
        .and_then(|raw| i32::try_from(raw).ok())
        .filter(|&pgid| pgid > 1 && pgid != self_pid && pgid != self_pgid);
    (pid, pgid)
}

#[cfg(unix)]
fn is_detached_target_alive(pid: Option<i32>, pgid: Option<i32>) -> bool {
    use nix::{
        errno::Errno,
        sys::{
            signal::{kill, killpg},
            wait::{WaitPidFlag, WaitStatus, waitpid},
        },
        unistd::Pid,
    };

    let mut pid_alive = false;
    if let Some(raw_pid) = pid {
        let target = Pid::from_raw(raw_pid);
        loop {
            match waitpid(target, Some(WaitPidFlag::WNOHANG)) {
                Ok(WaitStatus::Exited(_, _) | WaitStatus::Signaled(_, _, _)) => {
                    // Reaped our own direct child process.
                    break;
                }
                Ok(_) => {
                    pid_alive = true;
                    break;
                }
                Err(Errno::EINTR) => continue,
                Err(_) => {
                    // Not our unreaped child (reparented or already reaped): probe via signal 0.
                    // Treat EPERM as non-signalable so cleanup never stalls on a recycled PID.
                    pid_alive = kill(target, None).is_ok();
                    break;
                }
            }
        }
    }
    if pid_alive {
        return true;
    }
    if let Some(raw_pgid) = pgid {
        return killpg(Pid::from_raw(raw_pgid), None).is_ok();
    }
    false
}

#[cfg(unix)]
fn signal_detached_target(pid: Option<i32>, pgid: Option<i32>, signal: nix::sys::signal::Signal) {
    use nix::{
        sys::signal::{kill, killpg},
        unistd::Pid,
    };
    let pgid_sent = pgid.is_some_and(|raw_pgid| killpg(Pid::from_raw(raw_pgid), signal).is_ok());
    if let Some(raw_pid) = pid
        && (!pgid_sent || pgid != Some(raw_pid))
    {
        let _ = kill(Pid::from_raw(raw_pid), signal);
    }
}

/// Safely terminate a detached proxy engine process and remove its directories.
/// Idempotent if the process has already exited or the directories are already absent.
pub(super) async fn cleanup_detached(
    engine_pid: Option<u32>,
    engine_pgid: Option<u32>,
    directory: Option<&Path>,
    extra_socket_dir: Option<&Path>,
) {
    #[cfg(unix)]
    {
        use nix::sys::signal::Signal;

        let (pid, pgid) = validated_detached_targets(engine_pid, engine_pgid);
        if (pid.is_some() || pgid.is_some()) && is_detached_target_alive(pid, pgid) {
            signal_detached_target(pid, pgid, Signal::SIGTERM);
            let term_deadline = tokio::time::Instant::now() + DETACHED_TERM_WAIT;
            while is_detached_target_alive(pid, pgid) {
                let now = tokio::time::Instant::now();
                if now >= term_deadline {
                    break;
                }
                tokio::time::sleep(DETACHED_POLL_INTERVAL.min(term_deadline - now)).await;
            }
            if is_detached_target_alive(pid, pgid) {
                signal_detached_target(pid, pgid, Signal::SIGKILL);
                let kill_deadline = tokio::time::Instant::now() + DETACHED_KILL_WAIT;
                while is_detached_target_alive(pid, pgid) {
                    let now = tokio::time::Instant::now();
                    if now >= kill_deadline {
                        break;
                    }
                    tokio::time::sleep(DETACHED_POLL_INTERVAL.min(kill_deadline - now)).await;
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = (engine_pid, engine_pgid);

    for dir in [directory, extra_socket_dir].into_iter().flatten() {
        if !dir.as_os_str().is_empty() {
            match tokio::fs::remove_dir_all(dir).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {}
            }
        }
    }
}

/// Blocking counterpart to [`cleanup_detached`] for synchronous teardown paths.
pub(super) fn cleanup_detached_blocking(
    engine_pid: Option<u32>,
    engine_pgid: Option<u32>,
    directory: Option<&Path>,
    extra_socket_dir: Option<&Path>,
) {
    #[cfg(unix)]
    {
        use nix::sys::signal::Signal;

        let (pid, pgid) = validated_detached_targets(engine_pid, engine_pgid);
        if (pid.is_some() || pgid.is_some()) && is_detached_target_alive(pid, pgid) {
            signal_detached_target(pid, pgid, Signal::SIGTERM);
            let term_deadline = std::time::Instant::now() + DETACHED_TERM_WAIT;
            while is_detached_target_alive(pid, pgid) {
                let now = std::time::Instant::now();
                if now >= term_deadline {
                    break;
                }
                std::thread::sleep(DETACHED_POLL_INTERVAL.min(term_deadline - now));
            }
            if is_detached_target_alive(pid, pgid) {
                signal_detached_target(pid, pgid, Signal::SIGKILL);
                let kill_deadline = std::time::Instant::now() + DETACHED_KILL_WAIT;
                while is_detached_target_alive(pid, pgid) {
                    let now = std::time::Instant::now();
                    if now >= kill_deadline {
                        break;
                    }
                    std::thread::sleep(DETACHED_POLL_INTERVAL.min(kill_deadline - now));
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = (engine_pid, engine_pgid);

    for dir in [directory, extra_socket_dir].into_iter().flatten() {
        if !dir.as_os_str().is_empty() {
            match std::fs::remove_dir_all(dir) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {}
            }
        }
    }
}

/// Always reap an owned child. Cancellation of the caller never drops the supervisor's close task.
pub(super) async fn terminate(child: &mut Child) -> Result<(), RouteError> {
    if child
        .try_wait()
        .map_err(|_| RouteError::Shutdown)?
        .is_some()
    {
        return Ok(());
    }
    #[cfg(unix)]
    if let Some(id) = child.id() {
        use nix::{
            errno::Errno,
            sys::signal::{Signal, kill},
            unistd::Pid,
        };
        match kill(Pid::from_raw(id as i32), Signal::SIGTERM) {
            Ok(()) | Err(Errno::ESRCH) => {}
            Err(_) => {
                child.start_kill().map_err(|_| RouteError::Shutdown)?;
            }
        }
    }
    #[cfg(not(unix))]
    child.start_kill().map_err(|_| RouteError::Shutdown)?;
    match tokio::time::timeout(Duration::from_secs(3), child.wait()).await {
        Ok(result) => {
            result.map_err(|_| RouteError::Shutdown)?;
        }
        Err(_) => {
            child.start_kill().map_err(|_| RouteError::Shutdown)?;
            tokio::time::timeout(Duration::from_secs(3), child.wait())
                .await
                .map_err(|_| RouteError::Shutdown)?
                .map_err(|_| RouteError::Shutdown)?;
        }
    }
    Ok(())
}

fn read_verified_archive(path: PathBuf) -> Result<MihomoArtifact, RouteError> {
    let mut compressed = Vec::new();
    std::fs::File::open(&path)
        .map_err(|_| RouteError::Artifact)?
        .take(MAX_ARCHIVE_BYTES + 1)
        .read_to_end(&mut compressed)
        .map_err(|_| RouteError::Artifact)?;
    if compressed.len() as u64 > MAX_ARCHIVE_BYTES
        || format!("{:x}", Sha256::digest(&compressed)) != MIHOMO_ARCHIVE_SHA256
    {
        return Err(RouteError::Artifact);
    }
    let mut executable = Vec::new();
    flate2::read::GzDecoder::new(compressed.as_slice())
        .take(MAX_EXECUTABLE_BYTES + 1)
        .read_to_end(&mut executable)
        .map_err(|_| RouteError::Artifact)?;
    if executable.is_empty() || executable.len() as u64 > MAX_EXECUTABLE_BYTES {
        return Err(RouteError::Artifact);
    }
    Ok(MihomoArtifact(Arc::new(VerifiedArchive {
        path,
        compressed: compressed.into_boxed_slice(),
        executable: executable.into_boxed_slice(),
    })))
}

fn check_current_archive(path: &Path, mut verified: &[u8]) -> Result<(), RouteError> {
    let file = std::fs::File::open(path).map_err(|_| RouteError::Artifact)?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    loop {
        let chunk = reader.fill_buf().map_err(|_| RouteError::Artifact)?;
        if chunk.is_empty() {
            return if verified.is_empty() {
                Ok(())
            } else {
                Err(RouteError::Artifact)
            };
        }
        verified = verified.strip_prefix(chunk).ok_or(RouteError::Artifact)?;
        let size = chunk.len();
        reader.consume(size);
    }
}

fn write_private_generation(
    directory: &Path,
    config: &[u8],
    executable: &[u8],
) -> Result<PathBuf, RouteError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .map_err(|_| RouteError::Engine)?;
        let result = (|| {
            for (name, bytes, mode) in [
                ("config.yaml", config, 0o600),
                ("mihomo", executable, 0o700),
            ] {
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(mode)
                    .open(directory.join(name))
                    .map_err(|_| RouteError::Engine)?;
                file.write_all(bytes).map_err(|_| RouteError::Engine)?;
                file.sync_all().map_err(|_| RouteError::Engine)?;
            }
            Ok(directory.join("mihomo"))
        })();
        if result.is_err() {
            let _ = std::fs::remove_dir_all(directory);
        }
        result
    }
    #[cfg(not(unix))]
    {
        let _ = (directory, config, executable);
        Err(RouteError::Artifact)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_generation_checks_the_entire_current_archive() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("engine.gz");
        let replacement = root.path().join("replacement.gz");
        let expected = vec![0x5a; 2 * 64 * 1024 + 17];
        let check = || check_current_archive(&path, &expected);

        std::fs::write(&path, &expected).unwrap();
        check().unwrap();
        let mut changed = expected.clone();
        *changed.last_mut().unwrap() ^= 1;
        std::fs::write(&replacement, changed).unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        assert!(matches!(check(), Err(RouteError::Artifact)));

        std::fs::write(&path, &expected[..expected.len() - 1]).unwrap();
        assert!(matches!(check(), Err(RouteError::Artifact)));
        std::fs::write(&path, &expected).unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&[0])
            .unwrap();
        assert!(matches!(check(), Err(RouteError::Artifact)));
        std::fs::remove_file(&path).unwrap();
        assert!(matches!(check(), Err(RouteError::Artifact)));
        std::fs::write(&path, expected.as_slice()).unwrap();
        check().unwrap();
    }
}
