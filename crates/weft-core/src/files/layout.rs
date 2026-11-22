use super::{FileError, FileResult, FileStore, check_cancelled, validate_hash};
use std::{
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
};
use uniffi_core::async_runtime::CancellationToken;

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
    pub(super) fn writer(&self) -> FileResult<File> {
        let file = self.open_lock("writer.lock")?;
        lock_result(file.try_lock())?;
        Ok(file)
    }

    // Release and recovery still exclude cooperative publishers. Distinct objects
    // take shared access to that gate and exclusive access only to their own hash.
    pub(super) fn object_writer(
        &self,
        hash: &str,
        wait: Option<&CancellationToken>,
    ) -> FileResult<(File, File)> {
        let gate = self.open_lock("writer.lock")?;
        lock_result(gate.try_lock_shared())?;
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
                Ok(()) => return Ok((gate, object)),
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

    fn open_lock(&self, name: &str) -> FileResult<File> {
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

pub(super) fn sync_parent(path: &Path) -> FileResult<()> {
    let parent = path
        .parent()
        .ok_or(FileError::Invalid("file has no parent directory"))?;
    File::open(parent)?.sync_all()?;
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
