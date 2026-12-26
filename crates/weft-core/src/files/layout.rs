use super::{FileError, FileResult, FileStore, check_cancelled, validate_hash};
use rust_runtime::CancellationToken;
use std::{
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};

/// RAII guard for a process-local advisory file lock (`flock`) that is never
/// inherited by a child process.
///
/// Explicitly unlocks the open file description before closing its descriptor
/// when dropped in the acquiring process. On macOS/Unix, a concurrent
/// `posix_spawn` or `fork` in another thread can momentarily duplicate
/// `O_CLOEXEC` descriptors before `exec` closes them; closing alone leaves the
/// open-file-description refcount above zero and keeps the `flock` held until
/// the spawning child completes `exec`. Checking the acquiring PID ensures a
/// forked child dropping its duplicated guard only closes its own descriptor
/// and never issues `LOCK_UN` against the parent's live lock.
#[derive(Debug)]
#[must_use = "dropping the guard releases the advisory file lock"]
pub struct FileLock {
    file: File,
    #[cfg(unix)]
    owner_pid: u32,
}

impl FileLock {
    /// Acquire a non-blocking exclusive advisory lock on `file`.
    pub fn try_exclusive(file: File) -> Result<Self, fs::TryLockError> {
        file.try_lock()?;
        Ok(Self::from_locked(file))
    }

    /// Acquire a non-blocking shared advisory lock on `file`.
    pub fn try_shared(file: File) -> Result<Self, fs::TryLockError> {
        file.try_lock_shared()?;
        Ok(Self::from_locked(file))
    }

    pub(super) fn from_locked(file: File) -> Self {
        Self {
            file,
            #[cfg(unix)]
            owner_pid: std::process::id(),
        }
    }

    #[cfg(all(test, unix))]
    pub(super) fn clone_for_other_pid(&self) -> io::Result<Self> {
        Ok(Self {
            file: self.file.try_clone()?,
            owner_pid: self.owner_pid.wrapping_add(1),
        })
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        if std::process::id() != self.owner_pid {
            return;
        }
        unlock_before_close(&self.file);
    }
}

pub(super) fn unlock_before_close(file: &File) {
    while let Err(error) = file.unlock() {
        if error.kind() != io::ErrorKind::Interrupted {
            break;
        }
    }
}

impl FileStore {
    pub(super) fn object_path(&self, hash: &str) -> FileResult<PathBuf> {
        self.sharded_path("objects", hash, "")
    }

    pub(super) fn manifest_path(&self, hash: &str) -> FileResult<PathBuf> {
        self.sharded_path("manifests", hash, "")
    }

    pub(super) fn partial_path(&self, hash: &str) -> FileResult<PathBuf> {
        self.sharded_path("progress", hash, "part")
    }

    pub(super) fn progress_manifest_path(&self, hash: &str) -> FileResult<PathBuf> {
        self.sharded_path("progress", hash, "manifest")
    }

    fn sharded_path(&self, directory: &str, hash: &str, extension: &str) -> FileResult<PathBuf> {
        sharded_path(&self.root, directory, hash, extension)
    }

    // Retain the lock file: unlinking it would allow processes to lock different inodes.
    pub(super) fn writer(&self) -> FileResult<FileLock> {
        if matches!(self.writer_fence(), super::FileWriterFence::ReadOnly) {
            return Err(FileError::Fenced);
        }
        let file = self.open_lock("writer.lock")?;
        let lock = lock_file_result(FileLock::try_exclusive(file))?;
        self.check_writer_fence_locked()?;
        Ok(lock)
    }

    // Release and recovery still exclude cooperative publishers. Distinct objects
    // take shared access to that gate and exclusive access only to their own hash.
    pub(super) fn object_writer(
        &self,
        hash: &str,
        wait: Option<&CancellationToken>,
    ) -> FileResult<(FileLock, FileLock)> {
        if matches!(self.writer_fence(), super::FileWriterFence::ReadOnly) {
            return Err(FileError::Fenced);
        }
        let gate = lock_file_result(FileLock::try_shared(self.open_lock("writer.lock")?))?;
        self.check_writer_fence_locked()?;
        let path = self.sharded_path("locks", hash, "lock")?;
        // Keep the lock inode for all live processes. After a power loss there are
        // no surviving lock holders, so this coordination namespace can be recreated.
        self.create_parents(&path, |directory| create_directory(directory).map(|_| ()))?;
        let object = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        loop {
            match object.try_lock() {
                Ok(()) => return Ok((gate, FileLock::from_locked(object))),
                Err(fs::TryLockError::WouldBlock) => {
                    let stop = wait.ok_or(FileError::Busy)?;
                    check_cancelled(stop)?;
                    // Independent processes also use this permanent inode. Waiting
                    // stays cancellable even when the other writer belongs to a peer.
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            }
        }
    }

    // Every acquisition opens a distinct description. Never upgrade a shared descriptor or
    // unlink either lock name: clones, independent stores and processes use the same inode.
    pub(super) fn open_use_lock(&self) -> FileResult<File> {
        self.open_lock("use.lock")
    }

    pub(super) fn open_lock(&self, name: &str) -> FileResult<File> {
        let path = self.root.join(name);
        regular_or_missing(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        if !file.metadata()?.is_file() {
            return Err(FileError::Invalid("non-regular lock file"));
        }
        Ok(file)
    }

    /// Create only the explicit destination's parents, flushing every new directory entry.
    pub(super) fn prepare_parent(&self, destination: &Path) -> FileResult<()> {
        self.create_parents(destination, ensure_directory)
    }

    /// Return the directory whose final link must be synced before acknowledging publication.
    pub(super) fn publication_directory(&self, destination: &Path) -> FileResult<File> {
        let path = destination
            .parent()
            .ok_or(FileError::Invalid("file has no parent directory"))?;
        #[cfg(target_vendor = "apple")]
        {
            self.create_parents(destination, |dir| create_directory(dir).map(|_| ()))?;
            let directory = File::open(path)?;
            // Darwin F_FULLFSYNC persists all prior fsyncs on the same device. Include
            // ancestor entries created by racing publishers. Other mounts require their
            // own full flush. The caller fully syncs the leaf after creating the link.
            for ancestor in path
                .ancestors()
                .skip(1)
                .take_while(|entry| entry.starts_with(self.root.as_path()))
            {
                let parent = File::open(ancestor)?;
                sync_before_directory_flush(&parent, &directory)?;
            }
            Ok(directory)
        }
        #[cfg(not(target_vendor = "apple"))]
        {
            self.prepare_parent(destination)?;
            Ok(File::open(path)?)
        }
    }

    fn create_parents(
        &self,
        destination: &Path,
        create: impl Fn(&Path) -> FileResult<()>,
    ) -> FileResult<()> {
        let relative = destination
            .parent()
            .and_then(|parent| parent.strip_prefix(self.root.as_ref()).ok())
            .ok_or(FileError::Invalid("destination outside file store"))?;
        let mut path = self.root.as_ref().clone();
        for component in relative.components() {
            path.push(component);
            create(&path)?;
        }
        Ok(())
    }

    pub(super) fn staging(&self, kind: &str) -> FileResult<StagedFile> {
        let _gate = self.check_writer_fence_with_shared_lock()?;
        let directory = self.root.join("staging");
        ensure_directory(&directory)?;
        let path = directory.join(format!("{kind}-{}.tmp", uuid::Uuid::now_v7()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(StagedFile { file, path })
    }
}

pub(super) fn lock_result(result: Result<(), fs::TryLockError>) -> FileResult<()> {
    match result {
        Ok(()) => Ok(()),
        Err(fs::TryLockError::WouldBlock) => Err(FileError::Busy),
        Err(fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

pub(super) fn lock_file_result(result: Result<FileLock, fs::TryLockError>) -> FileResult<FileLock> {
    match result {
        Ok(lock) => Ok(lock),
        Err(fs::TryLockError::WouldBlock) => Err(FileError::Busy),
        Err(fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

pub(super) fn sharded_path(
    root: &Path,
    directory: &str,
    hash: &str,
    extension: &str,
) -> FileResult<PathBuf> {
    validate_hash(hash)?;
    let mut path = root.to_path_buf();
    for component in [directory, &hash[..2], &hash[2..4]] {
        path.push(component);
        directory_or_missing(&path)?;
    }
    path.push(hash);
    if !extension.is_empty() {
        path.set_extension(extension);
    }
    regular_or_missing(&path)?;
    Ok(path)
}

/// Own only files created by this operation. Cleanup never removes sources or final objects.
pub(super) struct StagedFile {
    pub file: File,
    pub path: PathBuf,
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Complete this inode's writeback before the caller fully syncs the directory.
pub(super) fn sync_before_directory_flush(file: &File, _directory: &File) -> FileResult<()> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::unix::fs::MetadataExt;
        if file.metadata()?.dev() == _directory.metadata()?.dev() {
            // F_FULLFSYNC on the same device covers all preceding fsyncs.
            while let Err(error) = nix::unistd::fsync(file) {
                if error != nix::errno::Errno::EINTR {
                    return Err(io::Error::from(error).into());
                }
            }
            return Ok(());
        }
    }
    file.sync_all()?;
    Ok(())
}

pub(super) fn open_parent(path: &Path) -> FileResult<File> {
    let parent = path
        .parent()
        .ok_or(FileError::Invalid("file has no parent directory"))?;
    Ok(File::open(parent)?)
}

pub(super) fn sync_parent(path: &Path) -> FileResult<()> {
    open_parent(path)?.sync_all()?;
    Ok(())
}

pub(super) fn ensure_directory(path: &Path) -> FileResult<()> {
    if create_directory(path)? {
        sync_parent(path)?;
    }
    Ok(())
}

fn create_directory(path: &Path) -> FileResult<bool> {
    directory_or_missing(path)?;
    match fs::create_dir(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            directory_or_missing(path)?;
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

fn directory_or_missing(path: &Path) -> FileResult<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_dir() => {
            Err(FileError::Invalid("non-directory or symlink in file store"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn regular_or_missing(path: &Path) -> FileResult<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() => {
            Err(FileError::Invalid("non-regular file or symlink"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Open an existing regular file read-only without following a trailing symlink
/// (`O_NOFOLLOW | O_NONBLOCK`) and verify the opened descriptor is a regular file.
#[cfg(unix)]
pub fn open_regular_nofollow(path: &Path) -> FileResult<File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error)
            if error.raw_os_error() == Some(nix::libc::ELOOP)
                || error.raw_os_error() == Some(nix::libc::EMLINK) =>
        {
            return Err(FileError::Invalid("staged path is not a regular file"));
        }
        Err(error) => return Err(error.into()),
    };
    if !file.metadata()?.is_file() {
        return Err(FileError::Invalid("staged path is not a regular file"));
    }
    Ok(file)
}
