use super::{CancellationToken, RouteCatalog, RouteError, config, controller::Controller};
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

impl EngineSource {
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
        let controller = match self {
            Self::Mihomo(config) => config.controller,
            #[cfg(test)]
            Self::Fixture { controller, .. } => *controller,
        };
        config::generate(catalog, controller, "validation-only").map(|_| ())
    }

    pub(super) async fn start(
        &self,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Engine, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        match self {
            Self::Mihomo(config) => Engine::start(config, catalog, stop).await,
            #[cfg(test)]
            Self::Fixture {
                executable,
                directory,
                controller,
                mode,
            } => {
                let secret = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
                let directory = directory.join(format!("fixture-{}", uuid::Uuid::now_v7()));
                let bytes = config::generate(catalog, *controller, &secret)?;
                std::fs::create_dir(&directory).map_err(|_| RouteError::Engine)?;
                std::fs::write(directory.join("config.yaml"), bytes)
                    .map_err(|_| RouteError::Engine)?;
                std::fs::write(directory.join("fixture-mode"), mode)
                    .map_err(|_| RouteError::Engine)?;
                let result = Engine::launch(
                    executable,
                    directory.clone(),
                    *controller,
                    secret,
                    catalog,
                    stop,
                )
                .await;
                if result.is_err() {
                    let _ = tokio::fs::remove_dir_all(&directory).await;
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
}

impl Engine {
    pub(super) async fn start(
        options: &RouteEngineConfig,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Self, RouteError> {
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        if !cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            return Err(RouteError::Artifact);
        }
        let secret = weft_storage::random_secret_hex().map_err(|_| RouteError::Engine)?;
        let bytes = config::generate(catalog, options.controller, &secret)?;
        let directory = options
            .directory
            .join(format!("generation-{}", uuid::Uuid::now_v7()));
        let artifact = options.artifact.clone();
        let stopped = stop.clone();
        let target = directory.clone();
        let executable = tokio::task::spawn_blocking(move || {
            let verified = &artifact.0;
            check_current_archive(&verified.path, &verified.compressed)?;
            if stopped.is_cancelled() {
                return Err(RouteError::Cancelled);
            }
            write_private_generation(&target, &bytes, &verified.executable)
        })
        .await
        .map_err(|_| RouteError::Artifact)??;
        let result = Self::launch(
            &executable,
            directory.clone(),
            options.controller,
            secret,
            catalog,
            stop,
        )
        .await;
        if result.is_err() {
            let _ = tokio::fs::remove_dir_all(&directory).await;
        }
        result
    }

    async fn launch(
        executable: &Path,
        directory: PathBuf,
        address: SocketAddr,
        secret: String,
        catalog: &RouteCatalog,
        stop: &CancellationToken,
    ) -> Result<Self, RouteError> {
        // Materialization is awaited before this check, so no detached writer or child
        // can outlive the supervisor's close completion.
        if stop.is_cancelled() {
            return Err(RouteError::Cancelled);
        }
        let mut check = command(executable, &directory)
            .arg("-t")
            .spawn()
            .map_err(|_| RouteError::Engine)?;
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
        let controller = Controller::new(address, secret)?;
        let child = command(executable, &directory)
            .spawn()
            .map_err(|_| RouteError::Engine)?;
        let mut engine = Self {
            controller,
            child,
            directory,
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

    pub(super) async fn close(&mut self) -> Result<(), RouteError> {
        terminate(&mut self.child).await?;
        match tokio::fs::remove_dir_all(&self.directory).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(RouteError::Shutdown),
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
        .kill_on_drop(true);
    command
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
