use super::{
    CancellationToken, DetachedRouteLease, RouteCatalog, RouteError,
    config::{self, ControllerEndpoint},
    controller::Controller,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    io::{BufRead, BufReader, Read, Write},
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    pin::Pin,
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::process::{Child, Command};

const GENERATION_MARKER_FILE: &str = ".weft-route-generation.json";
const MAX_MARKER_BYTES: u64 = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct GenerationMarker {
    marker_token: String,
    trusted_root: PathBuf,
    directory: PathBuf,
}

/// Reference to a proxy engine managed by an external supervisor (such as a
/// sibling container's worker supervisor) rather than spawned as a direct child
/// of this host process.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteRouteEngineHandle {
    pub supervisor_socket: PathBuf,
    pub engine_id: String,
}

/// Request passed to [`RouteEngineLauncher`] after `weft-route` has verified the
/// pinned release archive and materialized the private generation directory
/// (`config.yaml`, binary, and `.weft-route-generation.json`).
#[derive(Clone, Debug)]
pub struct LaunchEngineRequest {
    pub executable: PathBuf,
    pub directory: PathBuf,
    pub extra_socket_dir: Option<PathBuf>,
    pub trusted_root: PathBuf,
    pub marker_token: String,
    pub validation_only: bool,
}

/// Handle returned by [`RouteEngineLauncher::start_engine`] representing a live
/// externally supervised proxy engine instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LaunchedEngine {
    pub remote: RemoteRouteEngineHandle,
    pub engine_pid: Option<u32>,
    pub engine_pgid: Option<u32>,
    pub process_start_id: Option<String>,
}

/// Optional cross-process / external-supervisor launcher for proxy engines.
///
/// When installed via [`super::attach_routes_with_launcher`] or
/// [`super::attach_routes_standby_with_launcher`], `weft-route` still verifies
/// the pinned release artifact, materializes private generation directories with
/// ownership markers, and validates readiness through the authenticated
/// controller endpoint while delegating process execution to this launcher.
pub trait RouteEngineLauncher: Send + Sync {
    /// Validate the generated configuration (equivalent to `mihomo -t`).
    fn check_config<'a>(
        &'a self,
        request: &'a LaunchEngineRequest,
        stop: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouteError>> + Send + 'a>>;

    /// Start the proxy engine for `request` inside the supervisor's environment.
    fn start_engine<'a>(
        &'a self,
        request: &'a LaunchEngineRequest,
        stop: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<LaunchedEngine, RouteError>> + Send + 'a>>;

    /// Return `true` when the launched engine has exited or is no longer live.
    fn is_exited<'a>(
        &'a self,
        handle: &'a RemoteRouteEngineHandle,
    ) -> Pin<Box<dyn Future<Output = Result<bool, RouteError>> + Send + 'a>>;

    /// Terminate the launched engine and wait until it has exited.
    fn stop_engine<'a>(
        &'a self,
        handle: &'a RemoteRouteEngineHandle,
    ) -> Pin<Box<dyn Future<Output = Result<(), RouteError>> + Send + 'a>>;

    /// Best-effort synchronous stop trigger invoked from `Drop` when an engine
    /// is dropped without an explicit async `close()`.
    fn start_stop(&self, handle: &RemoteRouteEngineHandle);
}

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
fn unix_socket_temp_base() -> PathBuf {
    let tmp = Path::new("/tmp");
    if tmp.is_dir() {
        tmp.to_path_buf()
    } else {
        std::env::temp_dir()
    }
}

fn write_generation_marker(
    directory: &Path,
    trusted_root: &Path,
    marker_token: &str,
) -> Result<PathBuf, RouteError> {
    if marker_token.is_empty() {
        return Err(RouteError::Engine);
    }
    let canonical_root = std::fs::canonicalize(trusted_root).map_err(|_| RouteError::Engine)?;
    let canonical_dir = std::fs::canonicalize(directory).map_err(|_| RouteError::Engine)?;
    if canonical_dir.parent() != Some(canonical_root.as_path()) {
        return Err(RouteError::Engine);
    }
    let marker = GenerationMarker {
        marker_token: marker_token.to_owned(),
        trusted_root: canonical_root.clone(),
        directory: canonical_dir,
    };
    let encoded = serde_json::to_vec(&marker).map_err(|_| RouteError::Engine)?;
    let marker_path = directory.join(GENERATION_MARKER_FILE);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(&marker_path)
            .map_err(|_| RouteError::Engine)?;
        file.write_all(&encoded).map_err(|_| RouteError::Engine)?;
        file.sync_all().map_err(|_| RouteError::Engine)?;
    }
    #[cfg(not(unix))]
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker_path)
            .map_err(|_| RouteError::Engine)?;
        file.write_all(&encoded).map_err(|_| RouteError::Engine)?;
        file.sync_all().map_err(|_| RouteError::Engine)?;
    }
    Ok(canonical_root)
}

#[cfg(unix)]
fn prepare_unix_controller(
    generation_dir: &Path,
    marker_token: &str,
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
    let base = unix_socket_temp_base();
    let extra_dir = base.join(format!("weft-route-{}", short_unique_hex()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&extra_dir)
        .map_err(|_| RouteError::Engine)?;
    let socket_path = extra_dir.join("controller.sock");
    if UnixSocketAddr::from_pathname(&socket_path).is_err()
        || write_generation_marker(&extra_dir, &base, marker_token).is_err()
    {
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
        launcher: Option<&Arc<dyn RouteEngineLauncher>>,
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
        let engine = source.start(launcher, &catalog, stop).await?;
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
        launcher: Option<&Arc<dyn RouteEngineLauncher>>,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Engine, RouteError> {
        if !self.controller_addr().ip().is_loopback() {
            return Err(RouteError::Invalid);
        }
        #[cfg(unix)]
        {
            self.start_inner(launcher, catalog, stop, true, true).await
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
            source
                .start_inner(launcher, catalog, stop, false, true)
                .await
        }
    }

    pub(super) async fn start(
        &self,
        launcher: Option<&Arc<dyn RouteEngineLauncher>>,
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
                return self.start_inner(launcher, catalog, stop, true, false).await;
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
                return source
                    .start_inner(launcher, catalog, stop, false, false)
                    .await;
            }
        }
        self.start_inner(launcher, catalog, stop, false, false)
            .await
    }

    async fn start_inner(
        &self,
        launcher: Option<&Arc<dyn RouteEngineLauncher>>,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
        use_private_unix: bool,
        validation_only: bool,
    ) -> Result<Engine, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        match self {
            Self::Mihomo(config) => {
                Engine::start(
                    config,
                    launcher,
                    catalog,
                    stop,
                    use_private_unix,
                    validation_only,
                )
                .await
            }
            #[cfg(test)]
            Self::Fixture {
                executable,
                directory: root_dir,
                controller,
                mode,
            } => {
                let secret = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
                let marker_token =
                    weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
                #[cfg(unix)]
                let dir_name = if use_private_unix {
                    format!("val-{}", short_unique_hex())
                } else {
                    format!("generation-{}", uuid::Uuid::now_v7())
                };
                #[cfg(not(unix))]
                let dir_name = format!("generation-{}", uuid::Uuid::now_v7());
                let directory = root_dir.join(dir_name);
                #[cfg(unix)]
                let (endpoint, extra_socket_dir) = if use_private_unix {
                    let (sock, extra) = prepare_unix_controller(&directory, &marker_token)?;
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
                    write_generation_marker(&directory, root_dir, &marker_token)
                })();
                let trusted_root = match created {
                    Ok(trusted_root) => trusted_root,
                    Err(error) => {
                        let _ = tokio::fs::remove_dir_all(&directory).await;
                        if let Some(extra) = extra_socket_dir {
                            let _ = tokio::fs::remove_dir_all(&extra).await;
                        }
                        return Err(error);
                    }
                };
                let result = Engine::launch(
                    executable,
                    directory.clone(),
                    extra_socket_dir.clone(),
                    trusted_root,
                    marker_token,
                    launcher.cloned(),
                    validation_only,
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

enum EngineProcess {
    Local(Child),
    Remote {
        launcher: Arc<dyn RouteEngineLauncher>,
        handle: RemoteRouteEngineHandle,
        pid: Option<u32>,
        pgid: Option<u32>,
    },
}

pub(super) struct DetachedEngine {
    pub(super) engine_pid: Option<u32>,
    pub(super) engine_pgid: Option<u32>,
    pub(super) directory: PathBuf,
    pub(super) extra_socket_dir: Option<PathBuf>,
    pub(super) trusted_root: PathBuf,
    pub(super) marker_token: String,
    pub(super) process_start_id: Option<String>,
    pub(super) remote_engine: Option<RemoteRouteEngineHandle>,
}

pub(super) struct Engine {
    pub(super) controller: Controller,
    process: EngineProcess,
    directory: PathBuf,
    extra_socket_dir: Option<PathBuf>,
    trusted_root: PathBuf,
    marker_token: String,
    process_start_id: Option<String>,
    detached: bool,
}

impl Engine {
    pub(super) async fn start(
        options: &RouteEngineConfig,
        launcher: Option<&Arc<dyn RouteEngineLauncher>>,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
        use_private_unix: bool,
        validation_only: bool,
    ) -> Result<Self, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        if launcher.is_none() && !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            return Err(RouteError::Artifact);
        }
        let secret = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
        let marker_token = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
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
            let (sock, extra) = prepare_unix_controller(&directory, &marker_token)?;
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
        let root_dir = options.directory.clone();
        let marker_for_write = marker_token.clone();
        let (executable, trusted_root) = match tokio::task::spawn_blocking(move || {
            let verified = &artifact.0;
            check_current_archive(&verified.path, &verified.compressed)?;
            if stopped.is_cancelled() {
                return Err(RouteError::Cancelled);
            }
            write_private_generation(
                &target,
                &root_dir,
                &marker_for_write,
                &bytes,
                &verified.executable,
            )
        })
        .await
        .map_err(|_| RouteError::Artifact)
        .and_then(|res| res)
        {
            Ok(written) => written,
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
            trusted_root,
            marker_token,
            launcher.cloned(),
            validation_only,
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

    #[allow(clippy::too_many_arguments)]
    async fn launch(
        executable: &Path,
        directory: PathBuf,
        extra_socket_dir: Option<PathBuf>,
        trusted_root: PathBuf,
        marker_token: String,
        launcher: Option<Arc<dyn RouteEngineLauncher>>,
        validation_only: bool,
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
        let (process, process_start_id) = if let Some(launcher) = launcher {
            let request = LaunchEngineRequest {
                executable: executable.to_path_buf(),
                directory: directory.clone(),
                extra_socket_dir: extra_socket_dir.clone(),
                trusted_root: trusted_root.clone(),
                marker_token: marker_token.clone(),
                validation_only,
            };
            let checked = tokio::select! { biased;
                _ = stop.cancelled() => Err(RouteError::Cancelled),
                result = tokio::time::timeout(
                    Duration::from_secs(10),
                    launcher.check_config(&request, stop),
                ) => match result {
                    Ok(res) => res,
                    Err(_) => Err(RouteError::Engine),
                },
            };
            checked?;
            if stop.is_cancelled() {
                return Err(RouteError::Cancelled);
            }
            let launched = tokio::select! { biased;
                _ = stop.cancelled() => Err(RouteError::Cancelled),
                result = launcher.start_engine(&request, stop) => result,
            }?;
            let start_id = launched.process_start_id;
            let process = EngineProcess::Remote {
                launcher,
                handle: launched.remote,
                pid: launched.engine_pid,
                pgid: launched.engine_pgid,
            };
            (process, start_id)
        } else {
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
            let child = command(executable, &directory)
                .spawn()
                .map_err(|_| RouteError::Engine)?;
            #[cfg(all(unix, not(target_os = "tvos")))]
            let start_id = child.id().and_then(capture_process_start_id);
            #[cfg(any(not(unix), target_os = "tvos"))]
            let start_id = None;
            (EngineProcess::Local(child), start_id)
        };
        let controller = Controller::from_endpoint(endpoint, secret)?;
        let mut engine = Self {
            controller,
            process,
            directory,
            extra_socket_dir,
            trusted_root,
            marker_token,
            process_start_id,
            detached: false,
        };
        let ready = async {
            loop {
                if engine.exited().await? {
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

    pub(super) async fn exited(&mut self) -> Result<bool, RouteError> {
        match &mut self.process {
            EngineProcess::Local(child) => child
                .try_wait()
                .map(|status| status.is_some())
                .map_err(|_| RouteError::Engine),
            EngineProcess::Remote {
                launcher, handle, ..
            } => launcher.is_exited(handle).await,
        }
    }

    /// Detach the running proxy engine for rolling host handoff without
    /// terminating the child process or removing its directories.
    pub(super) fn detach(mut self) -> DetachedEngine {
        self.detached = true;
        let (engine_pid, engine_pgid, remote_engine) = match &self.process {
            EngineProcess::Local(child) => {
                let pid = child.id();
                #[cfg(unix)]
                let pgid = pid;
                #[cfg(not(unix))]
                let pgid = None;
                (pid, pgid, None)
            }
            EngineProcess::Remote {
                handle, pid, pgid, ..
            } => (*pid, *pgid, Some(handle.clone())),
        };
        DetachedEngine {
            engine_pid,
            engine_pgid,
            directory: self.directory.clone(),
            extra_socket_dir: self.extra_socket_dir.clone(),
            trusted_root: self.trusted_root.clone(),
            marker_token: self.marker_token.clone(),
            process_start_id: self.process_start_id.clone(),
            remote_engine,
        }
    }

    pub(super) async fn close(&mut self) -> Result<(), RouteError> {
        match &mut self.process {
            EngineProcess::Local(child) => terminate(child).await?,
            EngineProcess::Remote {
                launcher, handle, ..
            } => {
                launcher
                    .stop_engine(handle)
                    .await
                    .map_err(|_| RouteError::Shutdown)?;
            }
        }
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
        match &mut self.process {
            EngineProcess::Local(child) => {
                let _ = child.start_kill();
            }
            EngineProcess::Remote {
                launcher, handle, ..
            } => {
                launcher.start_stop(handle);
            }
        }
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
    #[cfg(all(unix, not(target_os = "tvos")))]
    {
        // Isolate the proxy engine in its own process group so stopping the
        // host's process group during rolling handoff never kills a detached engine.
        command.process_group(0);
    }
    command
}

#[cfg(all(unix, not(target_os = "tvos")))]
const DETACHED_TERM_WAIT: Duration = Duration::from_secs(2);
#[cfg(all(unix, not(target_os = "tvos")))]
const DETACHED_KILL_WAIT: Duration = Duration::from_secs(2);
#[cfg(all(unix, not(target_os = "tvos")))]
const DETACHED_POLL_INTERVAL: Duration = Duration::from_millis(10);

#[cfg(all(unix, not(target_os = "tvos")))]
#[derive(Clone, Debug, PartialEq, Eq)]
enum ProcessBirthProbe {
    Alive(String),
    Gone,
    Unverifiable,
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_proc_stat(contents: &str) -> Option<(char, String)> {
    let close_paren = contents.rfind(')')?;
    let rest = contents.get(close_paren + 1..)?.trim_start();
    let mut fields = rest.split_ascii_whitespace();
    let state = fields.next()?.chars().next()?;
    // Field 3 is `state` (consumed above). Field 22 is `starttime` (19th after `state`, 0-indexed 18).
    let starttime = fields.nth(18)?;
    if starttime.parse::<u64>().is_err() {
        return None;
    }
    Some((state, format!("linux:{starttime}")))
}

#[cfg(all(
    unix,
    not(target_os = "tvos"),
    not(target_os = "macos"),
    not(target_os = "linux")
))]
fn query_ps_lstart(pid: nix::libc::pid_t) -> ProcessBirthProbe {
    let output = match std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "lstart="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    {
        Ok(output) => output,
        Err(_) => return ProcessBirthProbe::Unverifiable,
    };
    if !output.status.success() {
        // Confirm via signal 0 whether the PID is gone vs uninspectable.
        return match nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None) {
            Err(nix::errno::Errno::ESRCH) => ProcessBirthProbe::Gone,
            _ => ProcessBirthProbe::Unverifiable,
        };
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if text.is_empty() {
        ProcessBirthProbe::Gone
    } else {
        ProcessBirthProbe::Alive(format!("ps:{text}"))
    }
}

#[cfg(target_os = "macos")]
fn probe_process_birth_id(pid: nix::libc::pid_t) -> ProcessBirthProbe {
    let mut info = std::mem::MaybeUninit::<nix::libc::proc_bsdinfo>::zeroed();
    let expected_size = std::mem::size_of::<nix::libc::proc_bsdinfo>();
    let Ok(buf_size) = nix::libc::c_int::try_from(expected_size) else {
        return ProcessBirthProbe::Unverifiable;
    };
    // SAFETY: `info` points to `buf_size` writable bytes of `proc_bsdinfo`, and
    // `PROC_PIDTBSDINFO` writes a `proc_bsdinfo` struct when returning `expected_size`.
    let written = unsafe {
        nix::libc::proc_pidinfo(
            pid,
            nix::libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast::<nix::libc::c_void>(),
            buf_size,
        )
    };
    if written <= 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(nix::libc::ESRCH)
            || matches!(
                nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
                Err(nix::errno::Errno::ESRCH)
            )
        {
            return ProcessBirthProbe::Gone;
        }
        return ProcessBirthProbe::Unverifiable;
    }
    if (written as usize) < expected_size {
        return ProcessBirthProbe::Unverifiable;
    }
    // SAFETY: `proc_pidinfo` returned at least `size_of::<proc_bsdinfo>()` bytes
    // into `info` (which was also zero-initialized), so all fields are valid to read.
    let info = unsafe { info.assume_init() };
    if info.pbi_status == nix::libc::SZOMB {
        return ProcessBirthProbe::Gone;
    }
    if nix::libc::pid_t::try_from(info.pbi_pid).ok() != Some(pid) {
        return ProcessBirthProbe::Unverifiable;
    }
    ProcessBirthProbe::Alive(format!(
        "macos:{}:{}",
        info.pbi_start_tvsec, info.pbi_start_tvusec
    ))
}

#[cfg(target_os = "linux")]
fn probe_process_birth_id(pid: nix::libc::pid_t) -> ProcessBirthProbe {
    let stat_path = format!("/proc/{pid}/stat");
    let contents = match std::fs::read_to_string(&stat_path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return ProcessBirthProbe::Gone;
        }
        Err(_) => return ProcessBirthProbe::Unverifiable,
    };
    match parse_linux_proc_stat(&contents) {
        Some(('Z' | 'X', _)) => ProcessBirthProbe::Gone,
        Some((_, id)) => ProcessBirthProbe::Alive(id),
        None => ProcessBirthProbe::Unverifiable,
    }
}

#[cfg(all(
    unix,
    not(target_os = "tvos"),
    not(target_os = "macos"),
    not(target_os = "linux")
))]
fn probe_process_birth_id(pid: nix::libc::pid_t) -> ProcessBirthProbe {
    query_ps_lstart(pid)
}

#[cfg(all(unix, not(target_os = "tvos")))]
pub(super) fn capture_process_start_id(pid: u32) -> Option<String> {
    let raw_pid = i32::try_from(pid).ok()?;
    if raw_pid <= 1 {
        return None;
    }
    match probe_process_birth_id(raw_pid) {
        ProcessBirthProbe::Alive(id) => Some(id),
        ProcessBirthProbe::Gone | ProcessBirthProbe::Unverifiable => None,
    }
}

#[cfg(target_os = "macos")]
fn probe_process_args(pid: nix::libc::pid_t) -> Option<Vec<Vec<u8>>> {
    let mut mib: [nix::libc::c_int; 3] = [nix::libc::CTL_KERN, nix::libc::KERN_PROCARGS2, pid];
    let mut size: nix::libc::size_t = 0;
    // SAFETY: Read-only size query with `mib` of length 3 and null `oldp`/`newp`.
    let rc = unsafe {
        nix::libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as nix::libc::c_uint,
            std::ptr::null_mut(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 || size < std::mem::size_of::<nix::libc::c_int>() {
        return None;
    }
    let alloc_size = size.saturating_add(4096).min(4 * 1024 * 1024);
    let mut buf = vec![0u8; alloc_size];
    let mut actual_size = buf.len();
    // SAFETY: `buf` provides `actual_size` writable bytes; `mib` has length 3; read-only query.
    let rc = unsafe {
        nix::libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as nix::libc::c_uint,
            buf.as_mut_ptr().cast::<nix::libc::c_void>(),
            &mut actual_size,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 || actual_size < std::mem::size_of::<nix::libc::c_int>() {
        return None;
    }
    buf.truncate(actual_size.min(buf.len()));
    let argc = i32::from_ne_bytes(buf[..4].try_into().ok()?);
    if argc <= 0 {
        return Some(Vec::new());
    }
    let mut pos = 4usize;
    while pos < buf.len() && buf[pos] != 0 {
        pos += 1;
    }
    while pos < buf.len() && buf[pos] == 0 {
        pos += 1;
    }
    let mut args = Vec::with_capacity((argc as usize).min(256));
    for _ in 0..(argc as usize) {
        if pos >= buf.len() {
            break;
        }
        let start = pos;
        while pos < buf.len() && buf[pos] != 0 {
            pos += 1;
        }
        args.push(buf[start..pos].to_vec());
        if pos < buf.len() {
            pos += 1;
        }
    }
    Some(args)
}

#[cfg(target_os = "linux")]
fn probe_process_args(pid: nix::libc::pid_t) -> Option<Vec<Vec<u8>>> {
    let bytes = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let args = bytes
        .split(|&byte| byte == 0)
        .filter(|slice| !slice.is_empty())
        .map(|slice| slice.to_vec())
        .collect();
    Some(args)
}

#[cfg(all(
    unix,
    not(target_os = "tvos"),
    not(target_os = "macos"),
    not(target_os = "linux")
))]
fn probe_process_args(pid: nix::libc::pid_t) -> Option<Vec<Vec<u8>>> {
    let output = std::process::Command::new("ps")
        .args(["-ww", "-p", &pid.to_string(), "-o", "args="])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    Some(
        text.split_whitespace()
            .map(|part| part.as_bytes().to_vec())
            .collect(),
    )
}

#[cfg(all(unix, not(target_os = "tvos")))]
fn cmdline_matches_generation_dir(
    pid: nix::libc::pid_t,
    directory: &Path,
    canonical_dir: Option<&Path>,
) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Some(args) = probe_process_args(pid) else {
        return false;
    };
    let raw_bytes = directory.as_os_str().as_bytes();
    let raw_config = directory.join("config.yaml");
    let raw_config_bytes = raw_config.as_os_str().as_bytes();
    let canonical_bytes = canonical_dir.map(|path| path.as_os_str().as_bytes());
    let canonical_config = canonical_dir.map(|path| path.join("config.yaml"));
    let canonical_config_bytes = canonical_config
        .as_ref()
        .map(|path| path.as_os_str().as_bytes());
    args.iter().any(|arg| {
        let slice = arg.as_slice();
        slice == raw_bytes
            || slice == raw_config_bytes
            || canonical_bytes.is_some_and(|expected| slice == expected)
            || canonical_config_bytes.is_some_and(|expected| slice == expected)
    })
}

#[cfg(all(unix, not(target_os = "tvos")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProcessMatch {
    /// Live process verified to match the recorded birth identity and generation directory.
    Matched(nix::unistd::Pid),
    /// Original process has exited (or the PID was recycled to a different birth identity).
    Gone,
    /// Process identity could not be verified safely; never signal and never delete.
    Invalid,
}

#[cfg(all(unix, not(target_os = "tvos")))]
fn inspect_detached_process(
    lease: &DetachedRouteLease,
    canonical_dir: Option<&Path>,
) -> ProcessMatch {
    use nix::{
        errno::Errno,
        sys::wait::{WaitPidFlag, WaitStatus, waitpid},
        unistd::Pid,
    };

    if lease.engine_pid.is_none() && lease.engine_pgid.is_none() {
        return ProcessMatch::Gone;
    }
    let self_pid = nix::unistd::getpid().as_raw();
    let Some(raw_pid) = lease
        .engine_pid
        .and_then(|raw| i32::try_from(raw).ok())
        .filter(|&pid| pid > 1 && pid != self_pid)
    else {
        return ProcessMatch::Invalid;
    };
    let Some(expected_start_id) = lease
        .process_start_id
        .as_deref()
        .filter(|id| !id.is_empty())
    else {
        return ProcessMatch::Invalid;
    };
    let Some(directory) = lease
        .directory
        .as_deref()
        .filter(|d| !d.as_os_str().is_empty())
    else {
        return ProcessMatch::Invalid;
    };

    let target = Pid::from_raw(raw_pid);
    // Reap our own direct child if it has already exited so zombies do not linger.
    loop {
        match waitpid(target, Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::Exited(_, _) | WaitStatus::Signaled(_, _, _)) => {
                return ProcessMatch::Gone;
            }
            Ok(_) => break,
            Err(Errno::EINTR) => continue,
            Err(_) => break,
        }
    }

    match probe_process_birth_id(raw_pid) {
        ProcessBirthProbe::Gone => ProcessMatch::Gone,
        ProcessBirthProbe::Unverifiable => ProcessMatch::Invalid,
        ProcessBirthProbe::Alive(live_start_id) => {
            if live_start_id != expected_start_id {
                // PID has been recycled to a different process; original engine is gone.
                return ProcessMatch::Gone;
            }
            // Require verified generation directory ownership before signalling any live process.
            let Some(verified_dir) = canonical_dir else {
                return ProcessMatch::Invalid;
            };
            if cmdline_matches_generation_dir(raw_pid, directory, Some(verified_dir)) {
                ProcessMatch::Matched(target)
            } else if matches!(probe_process_birth_id(raw_pid), ProcessBirthProbe::Gone) {
                ProcessMatch::Gone
            } else {
                ProcessMatch::Invalid
            }
        }
    }
}

fn has_allowed_generation_prefix(name: &str, is_extra_socket_dir: bool) -> bool {
    if is_extra_socket_dir {
        name.starts_with("weft-route-")
    } else {
        name.starts_with("generation-")
            || name.starts_with("val-")
            || name.starts_with("weft-route-")
    }
}

fn validate_owned_generation_dir(
    dir: &Path,
    trusted_root: Option<&Path>,
    marker_token: Option<&str>,
    is_extra_socket_dir: bool,
) -> Option<PathBuf> {
    let trusted_root = trusted_root.filter(|root| !root.as_os_str().is_empty())?;
    let expected_token = marker_token.filter(|token| !token.is_empty())?;
    if dir.as_os_str().is_empty()
        || dir
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return None;
    }
    let dir_name = dir.file_name()?.to_str()?;
    if !has_allowed_generation_prefix(dir_name, is_extra_socket_dir) {
        return None;
    }
    let meta = std::fs::symlink_metadata(dir).ok()?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return None;
    }
    let canonical_dir = std::fs::canonicalize(dir).ok()?;
    let canonical_name = canonical_dir.file_name()?.to_str()?;
    if !has_allowed_generation_prefix(canonical_name, is_extra_socket_dir) {
        return None;
    }
    let canonical_parent = canonical_dir.parent()?;
    let canonical_trusted_root = std::fs::canonicalize(trusted_root).ok()?;
    let expected_marker_root = if is_extra_socket_dir {
        let mut allowed = vec![canonical_trusted_root];
        #[cfg(unix)]
        {
            if let Ok(base) = std::fs::canonicalize(unix_socket_temp_base()) {
                allowed.push(base);
            }
            if let Ok(tmp) = std::fs::canonicalize(std::env::temp_dir()) {
                allowed.push(tmp);
            }
        }
        allowed
            .into_iter()
            .find(|root| root.as_path() == canonical_parent)?
    } else {
        if canonical_parent != canonical_trusted_root.as_path() {
            return None;
        }
        canonical_trusted_root
    };

    let marker_path = canonical_dir.join(GENERATION_MARKER_FILE);
    let mut open = std::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.custom_flags(nix::libc::O_NOFOLLOW);
    }
    let file = open.open(&marker_path).ok()?;
    let file_meta = file.metadata().ok()?;
    if !file_meta.is_file() || file_meta.len() > MAX_MARKER_BYTES {
        return None;
    }
    let mut raw = Vec::new();
    file.take(MAX_MARKER_BYTES + 1).read_to_end(&mut raw).ok()?;
    if raw.len() as u64 > MAX_MARKER_BYTES {
        return None;
    }
    let marker: GenerationMarker = serde_json::from_slice(&raw).ok()?;
    if marker.marker_token.is_empty()
        || marker.marker_token != expected_token
        || marker.trusted_root != expected_marker_root
        || marker.directory != canonical_dir
    {
        return None;
    }
    Some(canonical_dir)
}

fn validated_cleanup_directories(lease: &DetachedRouteLease) -> Vec<PathBuf> {
    let mut targets = Vec::new();
    if let Some(dir) = lease.directory.as_deref()
        && let Some(validated) = validate_owned_generation_dir(
            dir,
            lease.trusted_root.as_deref(),
            lease.marker_token.as_deref(),
            false,
        )
    {
        targets.push(validated);
    }
    if let Some(extra) = lease.extra_socket_dir.as_deref()
        && let Some(validated) = validate_owned_generation_dir(
            extra,
            lease.trusted_root.as_deref(),
            lease.marker_token.as_deref(),
            true,
        )
    {
        targets.push(validated);
    }
    targets
}

/// Safely terminate a detached proxy engine process and remove its validated
/// generation directories. Fails closed if process identity or ownership
/// markers cannot be verified. Idempotent if already exited or removed.
pub(super) async fn cleanup_detached(
    lease: &DetachedRouteLease,
    launcher: Option<&dyn RouteEngineLauncher>,
) {
    let canonical_dir = lease.directory.as_deref().and_then(|dir| {
        validate_owned_generation_dir(
            dir,
            lease.trusted_root.as_deref(),
            lease.marker_token.as_deref(),
            false,
        )
    });

    let process_settled = if let Some(remote) = lease.remote_engine.as_ref() {
        if let Some(launcher) = launcher {
            launcher.stop_engine(remote).await.is_ok()
        } else if lease.engine_pid.is_some() {
            terminate_verified_local_process(lease, canonical_dir.as_deref()).await
        } else {
            false
        }
    } else {
        terminate_verified_local_process(lease, canonical_dir.as_deref()).await
    };

    if !process_settled {
        return;
    }

    for dir in validated_cleanup_directories(lease) {
        match tokio::fs::remove_dir_all(&dir).await {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {}
        }
    }
}

#[cfg(all(unix, not(target_os = "tvos")))]
async fn terminate_verified_local_process(
    lease: &DetachedRouteLease,
    canonical_dir: Option<&Path>,
) -> bool {
    use nix::sys::signal::{Signal, kill};

    match inspect_detached_process(lease, canonical_dir) {
        ProcessMatch::Gone => return true,
        ProcessMatch::Invalid => return false,
        ProcessMatch::Matched(target) => {
            let _ = kill(target, Signal::SIGTERM);
        }
    }
    let term_deadline = tokio::time::Instant::now() + DETACHED_TERM_WAIT;
    loop {
        match inspect_detached_process(lease, canonical_dir) {
            ProcessMatch::Gone => return true,
            ProcessMatch::Invalid => return false,
            ProcessMatch::Matched(_) => {
                let now = tokio::time::Instant::now();
                if now >= term_deadline {
                    break;
                }
                tokio::time::sleep(DETACHED_POLL_INTERVAL.min(term_deadline - now)).await;
            }
        }
    }
    match inspect_detached_process(lease, canonical_dir) {
        ProcessMatch::Gone => return true,
        ProcessMatch::Invalid => return false,
        ProcessMatch::Matched(target) => {
            let _ = kill(target, Signal::SIGKILL);
        }
    }
    let kill_deadline = tokio::time::Instant::now() + DETACHED_KILL_WAIT;
    loop {
        match inspect_detached_process(lease, canonical_dir) {
            ProcessMatch::Gone => return true,
            ProcessMatch::Invalid => return false,
            ProcessMatch::Matched(_) => {
                let now = tokio::time::Instant::now();
                if now >= kill_deadline {
                    return false;
                }
                tokio::time::sleep(DETACHED_POLL_INTERVAL.min(kill_deadline - now)).await;
            }
        }
    }
}

#[cfg(any(not(unix), target_os = "tvos"))]
async fn terminate_verified_local_process(
    lease: &DetachedRouteLease,
    _canonical_dir: Option<&Path>,
) -> bool {
    lease.engine_pid.is_none() && lease.engine_pgid.is_none()
}

/// Blocking counterpart to [`cleanup_detached`] for synchronous teardown paths.
pub(super) fn cleanup_detached_blocking(lease: &DetachedRouteLease) {
    if lease.remote_engine.is_some() && lease.engine_pid.is_none() {
        return;
    }
    let canonical_dir = lease.directory.as_deref().and_then(|dir| {
        validate_owned_generation_dir(
            dir,
            lease.trusted_root.as_deref(),
            lease.marker_token.as_deref(),
            false,
        )
    });

    if !terminate_verified_local_process_blocking(lease, canonical_dir.as_deref()) {
        return;
    }

    for dir in validated_cleanup_directories(lease) {
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => {}
        }
    }
}

#[cfg(all(unix, not(target_os = "tvos")))]
fn terminate_verified_local_process_blocking(
    lease: &DetachedRouteLease,
    canonical_dir: Option<&Path>,
) -> bool {
    use nix::sys::signal::{Signal, kill};

    match inspect_detached_process(lease, canonical_dir) {
        ProcessMatch::Gone => return true,
        ProcessMatch::Invalid => return false,
        ProcessMatch::Matched(target) => {
            let _ = kill(target, Signal::SIGTERM);
        }
    }
    let term_deadline = std::time::Instant::now() + DETACHED_TERM_WAIT;
    loop {
        match inspect_detached_process(lease, canonical_dir) {
            ProcessMatch::Gone => return true,
            ProcessMatch::Invalid => return false,
            ProcessMatch::Matched(_) => {
                let now = std::time::Instant::now();
                if now >= term_deadline {
                    break;
                }
                std::thread::sleep(DETACHED_POLL_INTERVAL.min(term_deadline - now));
            }
        }
    }
    match inspect_detached_process(lease, canonical_dir) {
        ProcessMatch::Gone => return true,
        ProcessMatch::Invalid => return false,
        ProcessMatch::Matched(target) => {
            let _ = kill(target, Signal::SIGKILL);
        }
    }
    let kill_deadline = std::time::Instant::now() + DETACHED_KILL_WAIT;
    loop {
        match inspect_detached_process(lease, canonical_dir) {
            ProcessMatch::Gone => return true,
            ProcessMatch::Invalid => return false,
            ProcessMatch::Matched(_) => {
                let now = std::time::Instant::now();
                if now >= kill_deadline {
                    return false;
                }
                std::thread::sleep(DETACHED_POLL_INTERVAL.min(kill_deadline - now));
            }
        }
    }
}

#[cfg(any(not(unix), target_os = "tvos"))]
fn terminate_verified_local_process_blocking(
    lease: &DetachedRouteLease,
    _canonical_dir: Option<&Path>,
) -> bool {
    lease.engine_pid.is_none() && lease.engine_pgid.is_none()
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
    #[cfg(all(unix, not(target_os = "tvos")))]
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
    #[cfg(any(not(unix), target_os = "tvos"))]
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
    trusted_root: &Path,
    marker_token: &str,
    config: &[u8],
    executable: &[u8],
) -> Result<(PathBuf, PathBuf), RouteError> {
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
            let canonical_root = write_generation_marker(directory, trusted_root, marker_token)?;
            Ok((directory.join("mihomo"), canonical_root))
        })();
        if result.is_err() {
            let _ = std::fs::remove_dir_all(directory);
        }
        result
    }
    #[cfg(not(unix))]
    {
        let _ = (directory, trusted_root, marker_token, config, executable);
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

    #[test]
    fn linux_proc_stat_parser_handles_parentheses_in_comm_and_zombie_state() {
        // Fields: 1:pid 2:(comm) 3:state 4..21 (18 fields) 22:starttime 23:vsize
        let sample = "4242 (mihomo (v1.19) worker) S 1 4242 4242 0 -1 4194304 100 0 0 0 5 2 0 0 20 0 8 0 987654321 1024";
        assert_eq!(
            parse_linux_proc_stat(sample),
            Some(('S', "linux:987654321".into()))
        );
        let zombie = "4242 (mihomo) Z 1 4242 4242 0 -1 4194304 100 0 0 0 5 2 0 0 20 0 8 0 12345 0";
        assert_eq!(
            parse_linux_proc_stat(zombie),
            Some(('Z', "linux:12345".into()))
        );
        assert_eq!(parse_linux_proc_stat("4242 (mihomo) S 1 2"), None);
    }
}
