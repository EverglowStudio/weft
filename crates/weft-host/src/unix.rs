use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io,
    os::unix::ffi::OsStrExt,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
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

/// Removes only a socket bearing this binding's filesystem identity when armed.
pub struct BoundSocket {
    path: PathBuf,
    identity: (u64, u64),
    armed: AtomicBool,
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
            armed: AtomicBool::new(true),
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        Ok((bound, listener))
    }

    /// Adopt an existing Unix socket pathname without arming automatic unlink on drop.
    /// The caller must invoke [`Self::arm_unlink`] only after ownership handoff commits.
    pub fn adopt_existing(path: PathBuf) -> io::Result<Self> {
        super::single_line(path.as_os_str().as_bytes())?;
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.file_type().is_socket() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                SocketPathError::NotSocket,
            ));
        }
        Ok(Self {
            path,
            identity: (metadata.dev(), metadata.ino()),
            armed: AtomicBool::new(false),
        })
    }

    /// Arm automatic unlink on drop for this socket's recorded `(dev, ino)` identity.
    pub fn arm_unlink(&self) {
        self.armed.store(true, Ordering::Release);
    }

    /// Disarm automatic unlink on drop so handing off this socket preserves its pathname.
    pub fn disarm_unlink(&self) {
        self.armed.store(false, Ordering::Release);
    }

    /// Whether dropping this `BoundSocket` will unlink its recorded socket identity.
    pub fn is_unlink_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }

    pub fn remove(&self) -> io::Result<()> {
        remove_socket(&self.path, self.identity)
    }
}
impl Drop for BoundSocket {
    fn drop(&mut self) {
        if self.armed.load(Ordering::Acquire) {
            let _ = self.remove();
        }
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

pub struct RootLease {
    pub root: PathBuf,
    // Keep sockets before `lock` so dropping a `RootLease` unlinks bound sockets
    // while `host.lock` is still held.
    sockets: Mutex<Option<BTreeMap<String, BoundSocket>>>,
    lock: Mutex<Option<FileLock>>,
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
            sockets: Mutex::new(Some(BTreeMap::new())),
            lock: Mutex::new(Some(lock)),
        })
    }

    /// Open an existing private `0700` user-owned host root in standby mode without
    /// acquiring `<root>/host.lock`.
    pub fn open_standby(root: &Path) -> io::Result<Self> {
        let root = std::path::absolute(root)?;
        private_directory(&root)?;
        Ok(Self {
            root,
            sockets: Mutex::new(Some(BTreeMap::new())),
            lock: Mutex::new(None),
        })
    }

    /// Acquire the non-blocking exclusive `<root>/host.lock` (`O_NOFOLLOW`, `0600`).
    /// Returns `Ok(())` immediately if already held by this lease, or `AddrInUse`
    /// if held by another process or lease handle.
    pub fn acquire_exclusive(&self) -> io::Result<()> {
        let sockets = self.sockets.lock().expect("root lease");
        if sockets.is_none() {
            return Err(invalid("root lease released"));
        }
        let mut guard = self.lock.lock().expect("root lease lock");
        if guard.is_some() {
            return Ok(());
        }
        private_directory(&self.root)?;
        let lock = lock_file(&self.root.join("host.lock"), true)?;
        *guard = Some(lock);
        Ok(())
    }

    /// Explicitly unlock and release `<root>/host.lock` while keeping this `RootLease`
    /// usable for rollback re-acquisition via [`Self::acquire_exclusive`].
    pub fn release_exclusive(&self) -> io::Result<()> {
        // `FileLock::drop` explicitly calls `unlock` before closing the descriptor.
        self.lock.lock().expect("root lease lock").take();
        Ok(())
    }

    /// Whether this `RootLease` currently holds the exclusive `<root>/host.lock`.
    pub fn holds_exclusive(&self) -> bool {
        self.lock.lock().expect("root lease lock").is_some()
    }

    /// Non-blocking probe reporting whether another process or lease currently holds
    /// `<root>/host.lock`. Acquires and immediately unlocks if free; returns `Ok(false)`
    /// without creating the file if `<root>/host.lock` does not exist.
    pub fn try_probe_exclusive_held(root: &Path) -> io::Result<bool> {
        let root = std::path::absolute(root)?;
        private_directory(&root)?;
        match lock_file(&root.join("host.lock"), false) {
            Ok(lock) => {
                drop(lock);
                Ok(false)
            }
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn validate_socket_name(name: &str) -> io::Result<()> {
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
        Ok(())
    }

    pub fn bind(&self, name: &str) -> io::Result<UnixListener> {
        Self::validate_socket_name(name)?;
        let mut sockets = self.sockets.lock().expect("root lease");
        let sockets = sockets
            .as_mut()
            .ok_or_else(|| invalid("root lease released"))?;
        if sockets.contains_key(name) {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "socket already bound by this host",
            ));
        }
        let (socket, listener) = BoundSocket::bind(&self.root.join(name))?;
        sockets.insert(name.into(), socket);
        Ok(listener)
    }

    /// Adopt an existing socket pathname under this root lease in disarmed state.
    /// Call [`Self::arm_socket`] only after handoff commits.
    pub fn adopt_socket(&self, name: &str) -> io::Result<()> {
        Self::validate_socket_name(name)?;
        let mut sockets = self.sockets.lock().expect("root lease");
        let sockets = sockets
            .as_mut()
            .ok_or_else(|| invalid("root lease released"))?;
        if sockets.contains_key(name) {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                "socket already tracked by this host",
            ));
        }
        let socket = BoundSocket::adopt_existing(self.root.join(name))?;
        sockets.insert(name.into(), socket);
        Ok(())
    }

    /// Arm automatic unlink on drop/release for a tracked socket name.
    pub fn arm_socket(&self, name: &str) {
        let sockets = self.sockets.lock().expect("root lease");
        if let Some(socket) = sockets.as_ref().and_then(|map| map.get(name)) {
            socket.arm_unlink();
        }
    }

    /// Disarm automatic unlink for a bound socket whose ownership has been
    /// handed off so releasing or dropping this lease never unlinks its path.
    pub fn disarm_socket(&self, name: &str) {
        let sockets = self.sockets.lock().expect("root lease");
        if let Some(socket) = sockets.as_ref().and_then(|map| map.get(name)) {
            socket.disarm_unlink();
        }
    }

    pub fn release(&self) {
        let mut sockets = self.sockets.lock().expect("root lease");
        sockets.take();
        self.lock.lock().expect("root lease lock").take();
    }
}

/// Safe Unix domain `SCM_RIGHTS` file descriptor passing helpers.
pub mod fd_passing {
    use rustix::{
        io::{FdFlags, fcntl_getfd, fcntl_setfd},
        net::{
            RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
            SendAncillaryMessage, SendFlags, recvmsg, sendmsg,
        },
    };
    use std::{
        io::{self, IoSlice, IoSliceMut},
        mem::MaybeUninit,
        os::unix::{
            io::{AsFd, BorrowedFd, OwnedFd},
            net::UnixStream as StdUnixStream,
        },
    };
    use tokio::net::UnixStream as TokioUnixStream;

    /// Upper bound on file descriptors passed in a single `SCM_RIGHTS` message
    /// (matches Linux `SCM_MAX_FD`).
    pub const MAX_FDS_PER_MESSAGE: usize = 253;

    fn send_flags() -> SendFlags {
        #[cfg(not(target_vendor = "apple"))]
        {
            SendFlags::NOSIGNAL
        }
        #[cfg(target_vendor = "apple")]
        {
            SendFlags::empty()
        }
    }

    fn recv_flags() -> RecvFlags {
        #[cfg(any(
            target_os = "linux",
            target_os = "freebsd",
            target_os = "netbsd",
            target_os = "openbsd"
        ))]
        {
            RecvFlags::CMSG_CLOEXEC
        }
        #[cfg(not(any(
            target_os = "linux",
            target_os = "freebsd",
            target_os = "netbsd",
            target_os = "openbsd"
        )))]
        {
            RecvFlags::empty()
        }
    }

    fn validate_send_args(payload: &[u8], fds: &[BorrowedFd<'_>]) -> io::Result<()> {
        if payload.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SCM_RIGHTS message requires a non-empty payload",
            ));
        }
        if fds.len() > MAX_FDS_PER_MESSAGE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many file descriptors for a single SCM_RIGHTS message",
            ));
        }
        Ok(())
    }

    fn validate_recv_args(max_payload: usize, max_fds: usize) -> io::Result<()> {
        if max_payload == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_payload must be greater than zero",
            ));
        }
        if max_fds > MAX_FDS_PER_MESSAGE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_fds exceeds single-message SCM_RIGHTS limit",
            ));
        }
        Ok(())
    }

    fn sendmsg_once(
        socket: BorrowedFd<'_>,
        payload: &[u8],
        fds: &[BorrowedFd<'_>],
    ) -> io::Result<usize> {
        let iov = [IoSlice::new(payload)];
        let flags = send_flags();
        let mut cmsg_space = if fds.is_empty() {
            Vec::new()
        } else {
            vec![MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(fds.len()))]
        };
        let mut control = if fds.is_empty() {
            SendAncillaryBuffer::default()
        } else {
            SendAncillaryBuffer::new(&mut cmsg_space)
        };
        if !fds.is_empty() && !control.push(SendAncillaryMessage::ScmRights(fds)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "control message buffer too small for file descriptors",
            ));
        }
        loop {
            match sendmsg(socket, &iov, &mut control, flags) {
                Ok(written) => return Ok(written),
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(io::Error::from(error)),
            }
        }
    }

    fn recvmsg_once(
        socket: BorrowedFd<'_>,
        max_payload: usize,
        max_fds: usize,
    ) -> io::Result<(Vec<u8>, Vec<OwnedFd>)> {
        validate_recv_args(max_payload, max_fds)?;
        let mut payload = vec![0u8; max_payload];
        let mut iov = [IoSliceMut::new(&mut payload)];
        // Always supply a non-null control buffer (even when `max_fds == 0`) so
        // BSD/macOS kernels report unexpected or truncated `SCM_RIGHTS` instead
        // of silently discarding ancillary data when `msg_control == NULL`.
        let mut cmsg_space =
            vec![MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(max_fds.max(1)))];
        let mut control = RecvAncillaryBuffer::new(&mut cmsg_space);
        let flags = recv_flags();
        let message = loop {
            match recvmsg(socket, &mut iov, &mut control, flags) {
                Ok(message) => break message,
                Err(rustix::io::Errno::INTR) => continue,
                Err(error) => return Err(io::Error::from(error)),
            }
        };
        // Always drain received descriptors into OwnedFd values so they close
        // deterministically if this message is rejected (e.g. MSG_CTRUNC).
        let mut received = Vec::new();
        for cmsg in control.drain() {
            if let RecvAncillaryMessage::ScmRights(fds) = cmsg {
                received.extend(fds);
            }
        }
        if message.flags.contains(ReturnFlags::CTRUNC) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ancillary control message was truncated",
            ));
        }
        if received.len() > max_fds {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "received more file descriptors than allowed",
            ));
        }
        for fd in &received {
            let current = fcntl_getfd(fd).map_err(io::Error::from)?;
            if !current.contains(FdFlags::CLOEXEC) {
                fcntl_setfd(fd, current | FdFlags::CLOEXEC).map_err(io::Error::from)?;
            }
        }
        payload.truncate(message.bytes);
        Ok((payload, received))
    }

    /// Send `payload` together with `fds` via `SCM_RIGHTS` over a Unix stream socket.
    ///
    /// Callers should keep the source descriptors open until the peer confirms
    /// receipt (`recv_fds` / `recv_fds_async` has returned) before closing them;
    /// closing the sender's last copy before receipt was associated with
    /// intermittent handoff interruptions on macOS under concurrent Unix socket
    /// activity (whereas keeping sources open until receipt had zero failures).
    pub fn send_fds(
        stream: &StdUnixStream,
        payload: &[u8],
        fds: &[BorrowedFd<'_>],
    ) -> io::Result<()> {
        validate_send_args(payload, fds)?;
        let mut offset = 0;
        let mut fds_sent = false;
        while offset < payload.len() {
            let batch: &[BorrowedFd<'_>] = if fds_sent { &[] } else { fds };
            let written = sendmsg_once(stream.as_fd(), &payload[offset..], batch)?;
            if written == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "unix stream closed while sending file descriptors",
                ));
            }
            offset += written;
            fds_sent = true;
        }
        Ok(())
    }

    /// Receive up to `max_payload` bytes and up to `max_fds` file descriptors via `SCM_RIGHTS`.
    /// Every returned descriptor has `FD_CLOEXEC` set.
    pub fn recv_fds(
        stream: &StdUnixStream,
        max_payload: usize,
        max_fds: usize,
    ) -> io::Result<(Vec<u8>, Vec<OwnedFd>)> {
        recvmsg_once(stream.as_fd(), max_payload, max_fds)
    }

    /// Async convenience wrapper around `SCM_RIGHTS` sending for a Tokio Unix stream.
    /// Duplicates every borrowed descriptor into an owned `CLOEXEC` descriptor before
    /// awaiting writability so concurrent closes can never recycle descriptors across `.await`.
    ///
    /// Callers must still keep their original descriptors open until the peer
    /// acknowledges `recv_fds_async` completion (as `trove-host`'s ingress handoff does).
    pub async fn send_fds_async(
        stream: &TokioUnixStream,
        payload: &[u8],
        fds: &[BorrowedFd<'_>],
    ) -> io::Result<()> {
        validate_send_args(payload, fds)?;
        let mut owned_fds: Vec<OwnedFd> = fds
            .iter()
            .map(|fd| fd.try_clone_to_owned())
            .collect::<io::Result<Vec<_>>>()?;
        let mut offset = 0;
        let mut fds_sent = false;
        while offset < payload.len() {
            stream.writable().await?;
            let batch: Vec<BorrowedFd<'_>> = if fds_sent {
                Vec::new()
            } else {
                owned_fds.iter().map(AsFd::as_fd).collect()
            };
            match stream.try_io(tokio::io::Interest::WRITABLE, || {
                sendmsg_once(stream.as_fd(), &payload[offset..], &batch)
            }) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "unix stream closed while sending file descriptors",
                    ));
                }
                Ok(written) => {
                    offset += written;
                    if !fds_sent {
                        fds_sent = true;
                        owned_fds.clear();
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Async convenience wrapper around `SCM_RIGHTS` receiving for a Tokio Unix stream.
    /// Every returned descriptor has `FD_CLOEXEC` set.
    pub async fn recv_fds_async(
        stream: &TokioUnixStream,
        max_payload: usize,
        max_fds: usize,
    ) -> io::Result<(Vec<u8>, Vec<OwnedFd>)> {
        validate_recv_args(max_payload, max_fds)?;
        loop {
            stream.readable().await?;
            match stream.try_io(tokio::io::Interest::READABLE, || {
                recvmsg_once(stream.as_fd(), max_payload, max_fds)
            }) {
                Ok(result) => return Ok(result),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) => return Err(error),
            }
        }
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
        sync::atomic::AtomicUsize,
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

    #[test]
    fn root_lease_standby_promotion_rollback_and_probe() {
        let parent = TempRoot::new();
        let root = parent.0.join("host");
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();

        // Probe must report free without creating host.lock.
        assert!(!RootLease::try_probe_exclusive_held(&root).unwrap());
        assert!(!root.join("host.lock").exists());

        // Non-private directory is rejected by open_standby.
        let insecure = parent.0.join("insecure");
        fs::create_dir(&insecure).unwrap();
        // A private umask would otherwise turn this rejection fixture into a valid root.
        fs::set_permissions(&insecure, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            RootLease::open_standby(&insecure).err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );

        let host_a = RootLease::open_standby(&root).unwrap();
        let host_b = RootLease::open_standby(&root).unwrap();
        assert!(!host_a.holds_exclusive());
        assert!(!host_b.holds_exclusive());

        // Host A acquires exclusive ownership; repeated acquisition is idempotent.
        host_a.acquire_exclusive().unwrap();
        assert!(host_a.holds_exclusive());
        host_a.acquire_exclusive().unwrap();
        assert!(RootLease::try_probe_exclusive_held(&root).unwrap());

        // Host B cannot acquire while Host A holds host.lock.
        assert_eq!(
            host_b.acquire_exclusive().unwrap_err().kind(),
            io::ErrorKind::AddrInUse
        );
        assert!(!host_b.holds_exclusive());

        // Host A releases exclusive lock; Host B promotes cleanly.
        host_a.release_exclusive().unwrap();
        assert!(!host_a.holds_exclusive());
        assert!(!RootLease::try_probe_exclusive_held(&root).unwrap());

        host_b.acquire_exclusive().unwrap();
        assert!(host_b.holds_exclusive());
        assert!(RootLease::try_probe_exclusive_held(&root).unwrap());
        assert_eq!(
            host_a.acquire_exclusive().unwrap_err().kind(),
            io::ErrorKind::AddrInUse
        );

        // Rollback: Host B releases and Host A re-acquires without reopening RootLease.
        host_b.release_exclusive().unwrap();
        assert!(!host_b.holds_exclusive());
        host_a.acquire_exclusive().unwrap();
        assert!(host_a.holds_exclusive());
        assert!(RootLease::try_probe_exclusive_held(&root).unwrap());

        host_a.release();
        assert!(!host_a.holds_exclusive());
        assert!(!RootLease::try_probe_exclusive_held(&root).unwrap());
        assert_eq!(
            host_a.acquire_exclusive().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn fd_passing_transfers_real_tcp_and_unix_listeners_sync() {
        use std::{
            io::{Read, Write},
            net::{Ipv4Addr, TcpListener as StdTcpListener, TcpStream as StdTcpStream},
            os::unix::{
                io::AsFd,
                net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream},
            },
        };

        let root = TempRoot::new();
        let unix_path = root.0.join("handed.sock");
        let tcp_listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let tcp_addr = tcp_listener.local_addr().unwrap();
        let unix_listener = StdUnixListener::bind(&unix_path).unwrap();

        let (tx, rx) = StdUnixStream::pair().unwrap();
        let payload = br#"{"listeners":["tcp","unix"]}"#;
        fd_passing::send_fds(&tx, payload, &[tcp_listener.as_fd(), unix_listener.as_fd()]).unwrap();

        let (received_payload, mut fds) = fd_passing::recv_fds(&rx, 1024, 4).unwrap();

        // Drop the sender's copies only after the receiver has taken ownership,
        // matching the async test and production ingress handoff ACK protocol.
        drop(tcp_listener);
        drop(unix_listener);
        assert_eq!(received_payload, payload);
        assert_eq!(fds.len(), 2);
        for fd in &fds {
            let flags = rustix::io::fcntl_getfd(fd).unwrap();
            assert!(flags.contains(rustix::io::FdFlags::CLOEXEC));
        }

        let handed_unix: StdUnixListener = fds.pop().unwrap().into();
        let handed_tcp: StdTcpListener = fds.pop().unwrap().into();

        // Queue a disconnected peer ahead of the test client.
        drop(StdTcpStream::connect(tcp_addr).unwrap());
        let mut tcp_client = StdTcpStream::connect(tcp_addr).unwrap();
        let expected = tcp_client.local_addr().unwrap();
        assert_eq!(handed_tcp.local_addr().unwrap(), tcp_addr);
        let mut accepted_tcp = (0..8)
            .find_map(|_| {
                use rustix::event::{PollFd, PollFlags, Timespec, poll};
                let mut fds = [PollFd::new(&handed_tcp, PollFlags::IN)];
                let timeout = Timespec {
                    tv_sec: 2,
                    tv_nsec: 0,
                };
                assert_eq!(poll(&mut fds, Some(&timeout)).unwrap(), 1);
                let (stream, peer) = handed_tcp.accept().unwrap();
                (peer == expected).then_some(stream)
            })
            .expect("test TCP client was not accepted");
        tcp_client.write_all(b"tcp-ping").unwrap();
        let mut req = [0u8; 8];
        accepted_tcp.read_exact(&mut req).unwrap();
        assert_eq!(&req, b"tcp-ping");
        accepted_tcp.write_all(b"tcp-pong").unwrap();
        let mut reply = [0u8; 8];
        tcp_client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"tcp-pong");

        let mut unix_client = StdUnixStream::connect(&unix_path).unwrap();
        let (mut accepted_unix, _) = handed_unix.accept().unwrap();
        unix_client.write_all(b"unix-hi").unwrap();
        let mut ureq = [0u8; 7];
        accepted_unix.read_exact(&mut ureq).unwrap();
        assert_eq!(&ureq, b"unix-hi");
        accepted_unix.write_all(b"unix-ok").unwrap();
        let mut reply = [0u8; 7];
        unix_client.read_exact(&mut reply).unwrap();
        assert_eq!(&reply, b"unix-ok");
    }

    async fn connect_handed_tcp(
        listener: &tokio::net::TcpListener,
        addr: std::net::SocketAddr,
    ) -> (tokio::net::TcpStream, tokio::net::TcpStream) {
        assert_eq!(listener.local_addr().unwrap(), addr);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let client = tokio::net::TcpStream::connect(addr).await.unwrap();
            let expected = client.local_addr().unwrap();
            loop {
                let (server, peer) = listener.accept().await.unwrap();
                if peer == expected {
                    return (client, server);
                }
            }
        })
        .await
        .expect("test TCP client was not accepted")
    }

    #[tokio::test]
    async fn fd_passing_transfers_real_tcp_and_unix_listeners_async() {
        use std::{
            net::{Ipv4Addr, TcpListener as StdTcpListener},
            os::unix::{io::AsFd, net::UnixListener as StdUnixListener},
        };
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::{TcpListener, UnixStream},
        };

        let root = TempRoot::new();
        let unix_path = root.0.join("handed-async.sock");
        let tcp_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tcp_addr = tcp_listener.local_addr().unwrap();
        let unix_listener = UnixListener::bind(&unix_path).unwrap();

        let (tx, rx) = UnixStream::pair().unwrap();
        let payload = b"handoff-v1";
        let fds = [tcp_listener.as_fd(), unix_listener.as_fd()];

        let (send_res, recv_res) = tokio::join!(
            fd_passing::send_fds_async(&tx, payload, &fds),
            fd_passing::recv_fds_async(&rx, 256, 4),
        );
        send_res.unwrap();
        let (received_payload, mut received_fds) = recv_res.unwrap();
        assert_eq!(received_payload, payload);
        assert_eq!(received_fds.len(), 2);
        for fd in &received_fds {
            let flags = rustix::io::fcntl_getfd(fd).unwrap();
            assert!(flags.contains(rustix::io::FdFlags::CLOEXEC));
        }

        // Drop original listeners before converting and serving on received descriptors.
        drop(tcp_listener);
        drop(unix_listener);

        let std_unix: StdUnixListener = received_fds.pop().unwrap().into();
        std_unix.set_nonblocking(true).unwrap();
        let handed_unix = UnixListener::from_std(std_unix).unwrap();

        let std_tcp: StdTcpListener = received_fds.pop().unwrap().into();
        std_tcp.set_nonblocking(true).unwrap();
        let handed_tcp = TcpListener::from_std(std_tcp).unwrap();

        let (mut client_tcp, mut server_tcp) = connect_handed_tcp(&handed_tcp, tcp_addr).await;
        client_tcp.write_all(b"hello-tcp").await.unwrap();
        let mut buf = [0u8; 9];
        server_tcp.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello-tcp");

        let (client_unix, server_unix) =
            tokio::join!(UnixStream::connect(&unix_path), handed_unix.accept());
        let mut client_unix = client_unix.unwrap();
        let (mut server_unix, _) = server_unix.unwrap();
        client_unix.write_all(b"hello-uds").await.unwrap();
        server_unix.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello-uds");
    }

    #[test]
    fn fd_passing_rejects_invalid_arguments_and_truncated_cmsg() {
        use std::{
            net::{Ipv4Addr, TcpListener as StdTcpListener},
            os::unix::{io::AsFd, net::UnixStream as StdUnixStream},
        };

        let (tx, rx) = StdUnixStream::pair().unwrap();
        assert_eq!(
            fd_passing::send_fds(&tx, b"", &[]).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            fd_passing::recv_fds(&rx, 0, 1).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );

        let l1 = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let l2 = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let too_many = vec![l1.as_fd(); fd_passing::MAX_FDS_PER_MESSAGE + 1];
        assert_eq!(
            fd_passing::send_fds(&tx, b"x", &too_many)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        fd_passing::send_fds(&tx, b"two", &[l1.as_fd(), l2.as_fd()]).unwrap();
        let err = fd_passing::recv_fds(&rx, 16, 0).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn bound_socket_and_root_lease_handoff_preserve_path_and_aborted_receiver_is_harmless() {
        use std::os::unix::{io::AsFd, net::UnixListener as StdUnixListener};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::UnixStream,
        };

        let parent = TempRoot::new();
        let root = parent.0.join("host");
        let sender_lease = RootLease::open(&root, true).unwrap();
        let sender_listener = sender_lease.bind("control.sock").unwrap();
        let sock_path = root.join("control.sock");
        assert!(sock_path.exists());

        // `adopt_existing` rejects non-socket files.
        let regular_path = root.join("not-a-socket");
        fs::write(&regular_path, b"data").unwrap();
        assert_eq!(
            BoundSocket::adopt_existing(regular_path)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidInput
        );

        // Transfer the UnixListener over SCM_RIGHTS using safe BorrowedFd.
        let (tx, rx) = UnixStream::pair().unwrap();
        let fds = [sender_listener.as_fd()];
        let (send_res, recv_res) = tokio::join!(
            fd_passing::send_fds_async(&tx, b"control-handoff", &fds),
            fd_passing::recv_fds_async(&rx, 64, 2),
        );
        send_res.unwrap();
        let (payload, mut received_fds) = recv_res.unwrap();
        assert_eq!(payload, b"control-handoff");
        assert_eq!(received_fds.len(), 1);

        // An aborted receiver that adopted the path (disarmed by default) MUST NOT
        // unlink the sender's live socket pathname when dropped.
        {
            let aborted_adopt = BoundSocket::adopt_existing(sock_path.clone()).unwrap();
            assert!(!aborted_adopt.is_unlink_armed());
        }
        assert!(sock_path.exists());

        // Same guarantee via RootLease::adopt_socket when a standby receiver aborts.
        {
            let aborted_lease = RootLease::open_standby(&root).unwrap();
            aborted_lease.adopt_socket("control.sock").unwrap();
            aborted_lease.release();
        }
        assert!(sock_path.exists());

        // Committed handoff: sender disarms unlink before releasing/dropping its lease,
        // and receiver arms its adopted BoundSocket to take cleanup responsibility.
        let receiver_adopted = BoundSocket::adopt_existing(sock_path.clone()).unwrap();
        sender_lease.disarm_socket("control.sock");
        receiver_adopted.arm_unlink();
        assert!(receiver_adopted.is_unlink_armed());

        drop(sender_listener);
        sender_lease.release_exclusive().unwrap();
        sender_lease.release();
        drop(sender_lease);

        // The socket pathname MUST remain intact after the old RootLease releases & drops.
        assert!(sock_path.exists());

        let std_unix: StdUnixListener = received_fds.pop().unwrap().into();
        std_unix.set_nonblocking(true).unwrap();
        let receiver_listener = UnixListener::from_std(std_unix).unwrap();

        let (client, accepted) =
            tokio::join!(UnixStream::connect(&sock_path), receiver_listener.accept());
        let mut client = client.unwrap();
        let (mut accepted, _) = accepted.unwrap();
        client.write_all(b"post-handoff").await.unwrap();
        let mut buf = [0u8; 12];
        accepted.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"post-handoff");

        // Direct BoundSocket::disarm_unlink test: a disarmed BoundSocket leaves its socket on disk.
        let direct_path = root.join("direct.sock");
        let (direct_bound, direct_listener) = BoundSocket::bind(&direct_path).unwrap();
        assert!(direct_bound.is_unlink_armed());
        direct_bound.disarm_unlink();
        assert!(!direct_bound.is_unlink_armed());
        drop(direct_bound);
        assert!(direct_path.exists());
        drop(direct_listener);
        let direct_reclaimed = BoundSocket::adopt_existing(direct_path.clone()).unwrap();
        direct_reclaimed.arm_unlink();
        drop(direct_reclaimed);
        assert!(!direct_path.exists());

        // Dropping the receiver's armed BoundSocket cleanly unlinks the handed-off pathname.
        drop(receiver_listener);
        drop(receiver_adopted);
        assert!(!sock_path.exists());
    }

    #[tokio::test]
    async fn fd_passing_send_async_duplicates_before_await_across_backpressure() {
        use std::{
            net::{Ipv4Addr, TcpListener as StdTcpListener},
            os::unix::io::AsFd,
        };
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::{TcpListener, UnixStream},
        };

        let (tx, mut rx) = UnixStream::pair().unwrap();
        // Saturate the Unix stream send buffer so `send_fds_async` must yield at
        // `stream.writable().await` before sending the SCM_RIGHTS control message.
        tx.writable().await.unwrap();
        let filler = vec![0x41u8; 4096];
        let mut filled_bytes = 0usize;
        loop {
            match tx.try_write(&filler) {
                Ok(0) => break,
                Ok(n) => filled_bytes += n,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                Err(err) => panic!("unexpected filler write error: {err}"),
            }
        }
        assert!(filled_bytes > 0);

        let tcp_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let tcp_addr = tcp_listener.local_addr().unwrap();

        // Start sending while the buffer is full; drain on the receiver concurrently.
        let send_task = async {
            let fds = [tcp_listener.as_fd()];
            fd_passing::send_fds_async(&tx, b"after-backpressure", &fds).await
        };
        let recv_task = async {
            let mut drained = vec![0u8; filled_bytes];
            rx.read_exact(&mut drained).await.unwrap();
            fd_passing::recv_fds_async(&rx, 64, 2).await
        };
        let (send_res, recv_res) = tokio::join!(send_task, recv_task);
        send_res.unwrap();
        let (payload, mut fds) = recv_res.unwrap();
        assert_eq!(payload, b"after-backpressure");
        assert_eq!(fds.len(), 1);

        drop(tcp_listener);
        let std_tcp: StdTcpListener = fds.pop().unwrap().into();
        std_tcp.set_nonblocking(true).unwrap();
        let handed_tcp = TcpListener::from_std(std_tcp).unwrap();

        let (mut client, mut server) = connect_handed_tcp(&handed_tcp, tcp_addr).await;
        client.write_all(b"ok").await.unwrap();
        let mut buf = [0u8; 2];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ok");
    }
}
