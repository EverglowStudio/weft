//! Cooperative CAS exclusion and exact two-name removal, without business authorization.

use super::{
    FileError, FileResult, FileStore, Manifest,
    disk::{check_source, verify_file},
    layout::{FileLock, lock_file_result, lock_result, sync_parent, unlock_before_close},
    manifest::ManifestFile,
};
use rust_runtime::CancellationToken;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

/// A shared use of this entire CAS, including activity on unrelated hashes.
/// Each acquisition independently opens the permanent lock file. Drop explicitly
/// unlocks an unborrowed descriptor in the acquiring process before closing it
/// so transient `O_CLOEXEC` duplication during concurrent process spawn cannot
/// delay lock release; once borrowed via `AsFd` for child inheritance, or when
/// dropped in a forked child with a different PID, drop only closes this
/// descriptor without issuing `LOCK_UN` against the shared open file description.
/// Keep this guard through actual I/O/child completion, not just path validation.
#[derive(Debug)]
#[must_use = "the guard must outlive the protected work"]
pub struct FileUse {
    _file: File,
    _activity: Option<super::activity::ActiveUse>,
    #[cfg(unix)]
    owner_pid: u32,
    #[cfg(unix)]
    borrowed_fd: AtomicBool,
}

impl Drop for FileUse {
    fn drop(&mut self) {
        #[cfg(unix)]
        if *self.borrowed_fd.get_mut() || std::process::id() != self.owner_pid {
            return;
        }
        unlock_before_close(&self._file);
    }
}

#[cfg(all(test, unix))]
impl FileUse {
    pub(super) fn clone_for_other_pid(&self) -> io::Result<Self> {
        Ok(Self {
            _file: self._file.try_clone()?,
            _activity: None,
            owner_pid: self.owner_pid.wrapping_add(1),
            borrowed_fd: AtomicBool::new(false),
        })
    }
}

#[cfg(unix)]
impl FileUse {
    /// Check an existing descriptor against the configured CAS's permanent use gate.
    /// Call on a blocking worker, before touching CAS content or scratch. This checks
    /// real device/inode identity, not path spelling. It does not acquire a lock or
    /// prove an arbitrary descriptor is locked: inheritance must originate in FileUse.
    pub fn validate_descriptor(
        cas_root: &Path,
        descriptor: std::os::fd::BorrowedFd<'_>,
    ) -> FileResult<()> {
        use std::os::unix::fs::MetadataExt;
        if !cas_root.is_absolute() {
            return Err(FileError::Invalid("CAS root must be absolute"));
        }
        let descriptor = File::from(descriptor.try_clone_to_owned()?);
        let held = descriptor.metadata()?;
        let named = fs::symlink_metadata(cas_root.join("use.lock"))?;
        if !held.is_file()
            || !named.is_file()
            || (held.dev(), held.ino()) != (named.dev(), named.ino())
        {
            return Err(FileError::Invalid(
                "inherited use descriptor belongs to another CAS",
            ));
        }
        Ok(())
    }
}

#[cfg(unix)]
impl std::os::fd::AsFd for FileUse {
    /// Borrow for explicit child inheritance. Duplication is not a new lock acquisition;
    /// do not unlock the borrowed/duplicated descriptor or change its lock mode.
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.borrowed_fd.store(true, Ordering::Release);
        std::os::fd::AsFd::as_fd(&self._file)
    }
}

/// Presence of the exact blob/manifest names at the time an operation failed.
/// This is not a content check, durable receipt, or proof of reclaimed disk blocks.
/// An acquisition error has already dropped its locks; its state is not a permit
/// to update metadata from that observation without renewed exclusion and checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExactFileState {
    BothPresent,
    BlobMissing,
    ManifestMissing,
    BothMissing,
    /// An entry has an unexpected type, or its presence cannot be determined.
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseStage {
    Validate,
    RemoveBlob,
    SyncBlobParent,
    RemoveManifest,
    SyncManifestParent,
}

/// Both exact names were removed and each parent directory was synced in order.
/// The size is logical content length, not measured physical storage savings or
/// a product Released receipt. Metadata/retention authorization belongs to the caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovedFile {
    pub manifest: Manifest,
}

/// Exclusive CAS use followed by the existing writer lock, for one validated object.
/// This proves only cooperative filesystem exclusion, never reference/retention safety.
/// Keep it until the caller's metadata transaction and owned work have actually settled.
/// Failed or already completed removal is never retried or repaired by this guard.
#[derive(Debug)]
#[must_use = "the guard must outlive the protected transaction"]
pub struct ExactReleaseGuard {
    expected: Manifest,
    names: Names,
    blob: File,
    table: File,
    blob_before: fs::Metadata,
    table_before: fs::Metadata,
    attempted: bool,
    // Fields drop in declaration order: close object descriptors before releasing locks.
    _writer: FileLock,
    _use: FileLock,
}

impl FileStore {
    /// Try to acquire a shared gate on a blocking worker, without waiting for a releaser.
    /// A separate open is used even for another guard from the same FileStore clone.
    /// Managed queue admission and external metadata/path/child users must retain their
    /// own guard; this method does not discover consumers of an older lock protocol.
    pub fn acquire_use(&self) -> FileResult<FileUse> {
        self.acquire_file_use(Some(self.activity.enter()))
    }

    pub(super) fn acquire_maintenance_use(&self) -> FileResult<FileUse> {
        self.acquire_file_use(None)
    }

    fn acquire_file_use(
        &self,
        activity: Option<super::activity::ActiveUse>,
    ) -> FileResult<FileUse> {
        let file = self.open_use_lock()?;
        lock_result(file.try_lock_shared())?;
        Ok(FileUse {
            _file: file,
            _activity: activity,
            #[cfg(unix)]
            owner_pid: std::process::id(),
            #[cfg(unix)]
            borrowed_fd: AtomicBool::new(false),
        })
    }

    /// Try exclusive use, then writer exclusion, without waiting or upgrading a shared fd.
    /// Fully verify the supplied manifest and bytes under these locks before returning.
    /// Missing/partial objects are reported, never adopted as a successful removal or
    /// automatically completed from an old recovery record. No business checks run here.
    pub fn try_release_exact(&self, expected: &Manifest) -> FileResult<ExactReleaseGuard> {
        expected.validate()?;
        if matches!(self.writer_fence(), super::FileWriterFence::ReadOnly) {
            return Err(FileError::Fenced);
        }
        let gate = lock_file_result(FileLock::try_exclusive(self.open_use_lock()?))?;
        let writer = self.writer()?;
        let names = Names {
            blob: self.object_path(&expected.hash)?,
            table: self.manifest_path(&expected.hash)?,
        };
        let opened = (|| {
            let mut blob = File::open(&names.blob)?;
            let blob_before = blob.metadata()?;
            let mut table = File::open(&names.table)?;
            let table_before = table.metadata()?;
            let mut manifest = ManifestFile::from_file(&mut table, &expected.hash)?;
            if manifest.summary != *expected || !blob_before.is_file() {
                return Err(FileError::Integrity("exact release identity or size"));
            }
            // Private verification never re-enters open_reader/acquire_use under exclusivity.
            verify_file(&mut blob, &mut manifest, &CancellationToken::new())?;
            check_source(&names.blob, &blob, &blob_before)?;
            check_source(&names.table, &table, &table_before)?;
            Ok((blob, table, blob_before, table_before))
        })();
        let (blob, table, blob_before, table_before) =
            opened.map_err(|error| names.error(ReleaseStage::Validate, error))?;
        Ok(ExactReleaseGuard {
            expected: expected.clone(),
            names,
            blob,
            table,
            blob_before,
            table_before,
            attempted: false,
            _writer: writer,
            _use: gate,
        })
    }
}

impl ExactReleaseGuard {
    pub fn manifest(&self) -> &Manifest {
        &self.expected
    }

    /// Remove blob -> sync its parent -> remove manifest -> sync its parent.
    /// Locks stay held on both success and failure until this guard is dropped.
    /// No shard, lock, progress, staging, or unknown name is removed. After any
    /// error, the caller must preserve its recovery record and settle metadata;
    /// a subsequent call cannot turn a partial removal into success.
    pub fn remove_exact(&mut self) -> FileResult<RemovedFile> {
        if std::mem::replace(&mut self.attempted, true) {
            return Err(self.names.error(
                ReleaseStage::Validate,
                FileError::Invalid("exact release already attempted"),
            ));
        }
        let checked = (|| {
            check_source(&self.names.blob, &self.blob, &self.blob_before)?;
            check_source(&self.names.table, &self.table, &self.table_before)
        })();
        checked.map_err(|error| self.names.error(ReleaseStage::Validate, error))?;
        fs::remove_file(&self.names.blob)
            .map_err(|error| self.names.error(ReleaseStage::RemoveBlob, error.into()))?;
        sync_parent(&self.names.blob)
            .map_err(|error| self.names.error(ReleaseStage::SyncBlobParent, error))?;
        fs::remove_file(&self.names.table)
            .map_err(|error| self.names.error(ReleaseStage::RemoveManifest, error.into()))?;
        sync_parent(&self.names.table)
            .map_err(|error| self.names.error(ReleaseStage::SyncManifestParent, error))?;
        Ok(RemovedFile {
            manifest: self.expected.clone(),
        })
    }
}

#[derive(Debug)]
struct Names {
    blob: PathBuf,
    table: PathBuf,
}

impl Names {
    fn error(&self, stage: ReleaseStage, source: FileError) -> FileError {
        FileError::Release {
            stage,
            state: self.state().unwrap_or(ExactFileState::Unknown),
            source: Box::new(source),
        }
    }

    fn state(&self) -> FileResult<ExactFileState> {
        Ok(match (present(&self.blob)?, present(&self.table)?) {
            (true, true) => ExactFileState::BothPresent,
            (false, true) => ExactFileState::BlobMissing,
            (true, false) => ExactFileState::ManifestMissing,
            (false, false) => ExactFileState::BothMissing,
        })
    }
}

fn present(path: &Path) -> FileResult<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(FileError::Invalid("non-regular release entry")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}
