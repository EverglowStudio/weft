use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io,
    os::unix::ffi::OsStrExt,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Mutex,
};
use tokio::{
    net::UnixListener,
    signal::unix::{Signal, SignalKind, signal},
};
use weft_core::files::FileLock;

pub struct Signals {
    interrupt: Signal,
    terminate: Signal,
}
impl Signals {
    pub fn install() -> io::Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }
    pub async fn wait(&mut self) {
        tokio::select! { _ = self.interrupt.recv() => {}, _ = self.terminate.recv() => {} }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

pub fn private_directory(path: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir()
        || metadata.mode() & 0o077 != 0
        || metadata.uid() != rustix::process::geteuid().as_raw()
    {
        return Err(invalid("expected a private directory owned by this user"));
    }
    Ok(())
}

fn lock_file(path: &Path, create: bool) -> io::Result<FileLock> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid("expected a regular lock file"));
    }
    FileLock::try_exclusive(file).map_err(|e| match e {
        fs::TryLockError::WouldBlock => {
            io::Error::new(io::ErrorKind::AddrInUse, "host lock is held")
        }
        fs::TryLockError::Error(error) => error,
    })
}

/// Removes only a socket bearing this binding's filesystem identity.
pub struct BoundSocket {
    path: PathBuf,
    identity: (u64, u64),
}
#[derive(Debug)]
pub enum SocketPathError {
    NotSocket,
    Replaced,
}
impl std::fmt::Display for SocketPathError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotSocket => "socket path is occupied by a non-socket",
            Self::Replaced => "socket path was replaced",
        })
    }
}
impl std::error::Error for SocketPathError {}

impl BoundSocket {
    pub fn bind(path: &Path) -> io::Result<(Self, UnixListener)> {
        super::single_line(path.as_os_str().as_bytes())?;
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                if !meta.file_type().is_socket() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        SocketPathError::NotSocket,
                    ));
                }
                let address = socket2::SockAddr::unix(path)?;
                let probe =
                    socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
                probe.set_nonblocking(true)?;
                match probe.connect(&address) {
                    Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {}
                    _ => {
                        return Err(io::Error::new(
                            io::ErrorKind::AddrInUse,
                            "socket is active or its status is unknown",
                        ));
                    }
                }
                remove_socket(path, (meta.dev(), meta.ino()))?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(path)?;
        let metadata = fs::symlink_metadata(path)?;
        let bound = Self {
            path: path.into(),
            identity: (metadata.dev(), metadata.ino()),
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        Ok((bound, listener))
    }
    pub fn remove(&self) -> io::Result<()> {
        remove_socket(&self.path, self.identity)
    }
}
impl Drop for BoundSocket {
    fn drop(&mut self) {
        let _ = self.remove();
    }
}

fn remove_socket(path: &Path, identity: (u64, u64)) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == identity =>
        {
            fs::remove_file(path)
        }
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            SocketPathError::Replaced,
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

struct RootState {
    sockets: BTreeMap<String, BoundSocket>,
    _lock: FileLock,
}
pub struct RootLease {
    pub root: PathBuf,
    state: Mutex<Option<RootState>>,
}
impl RootLease {
    pub fn open(root: &Path, initialize: bool) -> io::Result<Self> {
        let root = std::path::absolute(root)?;
        if initialize {
            fs::DirBuilder::new().mode(0o700).create(&root)?;
        }
        private_directory(&root)?;
        let lock = lock_file(&root.join("host.lock"), initialize)?;
        Ok(Self {
            root,
            state: Mutex::new(Some(RootState {
                sockets: BTreeMap::new(),
                _lock: lock,
            })),
        })
    }
    pub fn bind(&self, name: &str) -> io::Result<UnixListener> {
        if name.is_empty()
            || name.len() > 32
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
            || name == "."
            || name == ".."
        {
            return Err(invalid("invalid socket filename"));
        }
        let mut state = self.state.lock().expect("root lease");
        let state = state
            .as_mut()
            .ok_or_else(|| invalid("root lease released"))?;
        if state.sockets.contains_key(name) {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "socket already bound by this host",
            ));
        }
        let (socket, listener) = BoundSocket::bind(&self.root.join(name))?;
        state.sockets.insert(name.into(), socket);
        Ok(listener)
    }
    pub fn release(&self) {
        self.state.lock().expect("root lease").take();
    }
}

#[derive(Clone, Copy)]
pub enum ParentAccess {
    Private,
    ExplicitPath,
}

pub struct DatabaseLease {
    pub database: PathBuf,
    pub socket: PathBuf,
    bound: Option<BoundSocket>,
    _database_lock: FileLock,
    _socket_lock: FileLock,
}
impl DatabaseLease {
    pub fn acquire(
        database: &Path,
        socket: &Path,
        initialize: bool,
        lock_suffix: &str,
        access: ParentAccess,
    ) -> io::Result<Self> {
        if database.as_os_str().is_empty()
            || database == Path::new(":memory:")
            || socket.as_os_str().is_empty()
        {
            return Err(invalid("persistent database and socket paths are required"));
        }
        super::single_line(socket.as_os_str().as_bytes())?;
        let database = absolute_file(database, access)?;
        let socket = absolute_file(socket, access)?;
        super::single_line(socket.as_os_str().as_bytes())?;
        std::os::unix::net::SocketAddr::from_pathname(&socket)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(initialize)
            .mode(0o600)
            .open(&database)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || (!initialize && metadata.len() == 0) {
            return Err(invalid("an initialized database file is required"));
        }
        let database = fs::canonicalize(database)?;
        let lock = |path: &Path, suffix: &str| {
            let mut name = path.as_os_str().to_owned();
            name.push(suffix);
            lock_file(Path::new(&name), true)
        };
        let database_lock = lock(&database, lock_suffix)?;
        let socket_lock = lock(&socket, ".lock")?;
        Ok(Self {
            database,
            socket,
            bound: None,
            _database_lock: database_lock,
            _socket_lock: socket_lock,
        })
    }
    pub fn bind(&mut self) -> io::Result<UnixListener> {
        let (socket, listener) = BoundSocket::bind(&self.socket)?;
        self.bound = Some(socket);
        Ok(listener)
    }
    pub fn database_url(&self) -> io::Result<String> {
        let url = url::Url::from_file_path(&self.database)
            .map_err(|_| invalid("invalid database path"))?;
        Ok(format!("sqlite:{}", url.path()))
    }
}
fn absolute_file(path: &Path, access: ParentAccess) -> io::Result<PathBuf> {
    if matches!(access, ParentAccess::Private) && !path.is_absolute() {
        return Err(invalid("absolute host paths required"));
    }
    let path = std::path::absolute(path)?;
    let name = path
        .file_name()
        .ok_or_else(|| invalid("file path has no name"))?;
    let parent = path
        .parent()
        .ok_or_else(|| invalid("file path has no parent"))?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)?;
    let parent = fs::canonicalize(parent)?;
    if matches!(access, ParentAccess::Private) {
        private_directory(&parent)?;
    }
    Ok(parent.join(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process::{Command, Stdio},
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    struct TempRoot(PathBuf);
    impl TempRoot {
        fn new() -> Self {
            static COUNTER: AtomicUsize = AtomicUsize::new(0);
            let base = std::env::temp_dir();
            loop {
                let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
                let path = base.join(format!("weft-host-lease-{}-{seq}", std::process::id()));
                match fs::DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("failed to create temporary lease parent: {error}"),
                }
            }
        }
    }
    impl Drop for TempRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn root_lease_release_unlocks_immediately_during_concurrent_spawn() {
        struct StopOnDrop<'a>(&'a AtomicBool);
        impl Drop for StopOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let parent = TempRoot::new();
        let root = parent.0.join("host");
        let exe = std::env::current_exe().unwrap();
        let stop = AtomicBool::new(false);
        let spawns = AtomicUsize::new(0);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();

        std::thread::scope(|scope| {
            let _stop_on_exit = StopOnDrop(&stop);
            for _ in 0..2 {
                let exe = &exe;
                let stop = &stop;
                let spawns = &spawns;
                let mut ready_tx = Some(ready_tx.clone());
                scope.spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        let result = Command::new(exe)
                            .arg("--list")
                            .stdin(Stdio::null())
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .status()
                            .map_err(|error| format!("spawn failed: {error}"))
                            .and_then(|status| {
                                if status.success() {
                                    Ok(())
                                } else {
                                    Err(format!("child exited with {status}"))
                                }
                            });
                        match result {
                            Ok(()) => {
                                spawns.fetch_add(1, Ordering::Release);
                                if let Some(tx) = ready_tx.take() {
                                    let _ = tx.send(Ok(()));
                                }
                            }
                            Err(message) => {
                                if let Some(tx) = ready_tx.take() {
                                    let _ = tx.send(Err(message));
                                    return;
                                }
                                panic!("{message}");
                            }
                        }
                    }
                    if let Some(tx) = ready_tx.take() {
                        let _ = tx.send(Err("spawner stopped before first spawn".into()));
                    }
                });
            }
            drop(ready_tx);
            for _ in 0..2 {
                ready_rx
                    .recv()
                    .expect("spawner worker exited without reporting startup")
                    .expect("spawner worker failed during startup");
            }

            for index in 0..200 {
                let lease = RootLease::open(&root, index == 0).unwrap();
                assert_eq!(
                    RootLease::open(&root, false).err().unwrap().kind(),
                    io::ErrorKind::AddrInUse
                );
                lease.release();
            }
        });

        assert!(spawns.load(Ordering::Acquire) > 0);
    }
}
