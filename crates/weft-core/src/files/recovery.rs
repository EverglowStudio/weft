//! Current, held observations for one expected CAS object. No business permission.
use super::{
    FileError, FileResult, FileStore, MAX_MANIFEST_PAGE_CHUNKS, Manifest, check_cancelled,
    disk::{check_source, verify_file},
    layout::{FileLock, lock_file_result, sharded_path},
    manifest::ManifestFile,
    release::{ExactFileState, ReleaseStage},
};
use rust_runtime::CancellationToken;
use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(test)]
mod tests;

/// Only states admitted under the live use-exclusive then writer locks.
/// Complete includes full byte verification; missing states cannot prove bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryState {
    Complete,
    BlobMissing,
    BothMissing,
}

/// Allocation reported by the verified descriptor. A remaining hard link or
/// filesystem allocation sharing can retain blocks after the CAS name is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryAllocation {
    pub device: u64,
    pub inode: u64,
    pub links: u64,
    pub allocated_bytes: u64,
}

/// Both names are currently absent and their directory entries have been synced.
/// This is not a retention receipt, SQL commit, Released result or reclaimed size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredFile {
    pub manifest: Manifest,
    pub initial_state: RecoveryState,
}

/// Keep this guard through the actual blocking join AND metadata commit/rollback.
/// Dropping it only closes descriptors. No Clone, unlock, or detached repair.
#[derive(Debug)]
#[must_use = "retain through the actual I/O join and metadata transaction settlement"]
pub struct HeldRecoveryGuard {
    expected: Manifest,
    root: Arc<PathBuf>,
    blob_name: PathBuf,
    table_name: PathBuf,
    blob: Option<CheckedFile>,
    table: Option<CheckedFile>,
    blob_parent: DirectoryAnchor,
    table_parent: DirectoryAnchor,
    initial: RecoveryState,
    attempted: bool,
    #[cfg(test)]
    fault: Option<Fault>,
    // Close object and directory descriptors before releasing writer, then use.
    _writer: FileLock,
    _use: FileLock,
}

#[derive(Debug)]
struct CheckedFile {
    file: File,
    before: fs::Metadata,
}

// Fixed test boundaries only; no production hook or arbitrary callback.
#[cfg(test)]
#[derive(Debug)]
enum Fault {
    Sync(ReleaseStage),
    CancelAfterBoundary,
}

impl CheckedFile {
    fn open(path: &Path) -> FileResult<Option<Self>> {
        if !present(path)? {
            return Ok(None);
        }
        let file = File::open(path)?;
        let before = file.metadata()?;
        if !before.is_file() {
            return Err(FileError::Invalid("non-regular recovery entry"));
        }
        check_source(path, &file, &before)?;
        Ok(Some(Self { file, before }))
    }

    fn check(&self, path: &Path) -> FileResult<()> {
        check_source(path, &self.file, &self.before)
    }
}

impl FileStore {
    /// Blocking-worker-only acquisition. Does not create shards or change names.
    /// Missing objects return a held observation; errors have dropped all locks.
    /// Normal try_release_exact semantics are deliberately unchanged.
    pub fn try_recover_exact(
        &self,
        expected: &Manifest,
        stop: &CancellationToken,
    ) -> FileResult<HeldRecoveryGuard> {
        expected.validate()?;
        check_cancelled(stop)?;
        if matches!(self.writer_fence(), super::FileWriterFence::ReadOnly) {
            return Err(FileError::Fenced);
        }
        let use_lock = lock_file_result(FileLock::try_exclusive(self.open_use_lock()?))?;
        let writer = self.writer()?;
        let blob_name = self.object_path(&expected.hash)?;
        let table_name = self.manifest_path(&expected.hash)?;
        let opened = (|| {
            let mut blob = CheckedFile::open(&blob_name)?;
            let mut table = CheckedFile::open(&table_name)?;
            let initial = match (&mut blob, &mut table) {
                (Some(blob), Some(table)) => {
                    let mut manifest = ManifestFile::from_file(&mut table.file, &expected.hash)?;
                    if &manifest.summary != expected {
                        return Err(FileError::Integrity("recovery manifest identity or size"));
                    }
                    verify_file(&mut blob.file, &mut manifest, stop)?;
                    RecoveryState::Complete
                }
                (None, Some(table)) => {
                    // Header, identity, size, exact table length and bounded readability.
                    // Without the blob, the chunk table cannot be reauthenticated.
                    let mut manifest = ManifestFile::from_file(&mut table.file, &expected.hash)?;
                    if &manifest.summary != expected {
                        return Err(FileError::Integrity("recovery manifest identity or size"));
                    }
                    let mut start = 0;
                    while start < expected.chunk_count() {
                        check_cancelled(stop)?;
                        manifest.page(start)?.validate(expected, start)?;
                        start += MAX_MANIFEST_PAGE_CHUNKS as u64;
                    }
                    RecoveryState::BlobMissing
                }
                (None, None) => RecoveryState::BothMissing,
                (Some(_), None) => {
                    return Err(FileError::Integrity("recovery manifest is missing"));
                }
            };
            check_cancelled(stop)?;
            let blob_parent = DirectoryAnchor::open(&self.root, &blob_name)?;
            let table_parent = DirectoryAnchor::open(&self.root, &table_name)?;
            Ok((blob, table, blob_parent, table_parent, initial))
        })();
        let (blob, table, blob_parent, table_parent, initial) = opened.map_err(|error| {
            release_error(&blob_name, &table_name, ReleaseStage::Validate, error)
        })?;
        let guard = HeldRecoveryGuard {
            expected: expected.clone(),
            root: self.root.clone(),
            blob_name,
            table_name,
            blob,
            table,
            blob_parent,
            table_parent,
            initial,
            attempted: false,
            #[cfg(test)]
            fault: None,
            _writer: writer,
            _use: use_lock,
        };
        if guard.observe()? != initial {
            return Err(guard.error(
                ReleaseStage::Validate,
                FileError::Integrity("recovery state changed"),
            ));
        }
        check_cancelled(stop)?;
        Ok(guard)
    }
}

impl HeldRecoveryGuard {
    pub fn manifest(&self) -> &Manifest {
        &self.expected
    }

    /// Snapshot of the exact verified blob and manifest acquired under this guard.
    #[cfg(unix)]
    pub fn allocation(&self) -> (Option<RecoveryAllocation>, Option<RecoveryAllocation>) {
        use std::os::unix::fs::MetadataExt;
        let allocation = |file: &CheckedFile| RecoveryAllocation {
            device: file.before.dev(),
            inode: file.before.ino(),
            links: file.before.nlink(),
            allocated_bytes: file.before.blocks().saturating_mul(512),
        };
        (
            self.blob.as_ref().map(allocation),
            self.table.as_ref().map(allocation),
        )
    }

    /// Recheck both exact names under this still-live guard. Surviving files must
    /// be the descriptors verified at acquisition; any reappeared name is rejected.
    /// After a failed finish this can prove current absence, never successful fsync.
    pub fn observe(&self) -> FileResult<RecoveryState> {
        self.observe_inner()
            .map_err(|error| self.error(ReleaseStage::Validate, error))
    }

    fn observe_inner(&self) -> FileResult<RecoveryState> {
        // Revalidate the fixed path components; never follow a substituted symlink.
        if sharded_path(&self.root, "objects", &self.expected.hash, "")? != self.blob_name
            || sharded_path(&self.root, "manifests", &self.expected.hash, "")? != self.table_name
        {
            return Err(FileError::Integrity("recovery canonical names changed"));
        }
        self.blob_parent.check(&self.root, &self.blob_name)?;
        self.table_parent.check(&self.root, &self.table_name)?;
        let blob = present(&self.blob_name)?;
        let table = present(&self.table_name)?;
        if blob {
            self.blob
                .as_ref()
                .ok_or(FileError::Integrity("recovery blob reappeared"))?
                .check(&self.blob_name)?;
        }
        if table {
            self.table
                .as_ref()
                .ok_or(FileError::Integrity("recovery manifest reappeared"))?
                .check(&self.table_name)?;
        }
        match (blob, table) {
            (true, true) => Ok(RecoveryState::Complete),
            (false, true) => Ok(RecoveryState::BlobMissing),
            (false, false) => Ok(RecoveryState::BothMissing),
            (true, false) => Err(FileError::Integrity("recovery manifest is missing")),
        }
    }

    /// Attempt once. Cancellation is checked before the first mutation/sync;
    /// after that boundary all directory durability and actual I/O must settle.
    /// Complete still requires the caller's NEW Ensure and all current obligations.
    /// Missing states never acquire authority from an old receipt or saved inode.
    pub fn finish(&mut self, stop: &CancellationToken) -> FileResult<RecoveredFile> {
        if std::mem::replace(&mut self.attempted, true) {
            return Err(self.error(
                ReleaseStage::Validate,
                FileError::Invalid("recovery already attempted"),
            ));
        }
        check_cancelled(stop).map_err(|error| self.error(ReleaseStage::Validate, error))?;
        if self.observe()? != self.initial {
            return Err(self.error(
                ReleaseStage::Validate,
                FileError::Integrity("recovery state changed"),
            ));
        }
        check_cancelled(stop).map_err(|error| self.error(ReleaseStage::Validate, error))?;
        if self.initial == RecoveryState::Complete {
            fs::remove_file(&self.blob_name)
                .map_err(|error| self.error(ReleaseStage::RemoveBlob, error.into()))?;
        }
        #[cfg(test)]
        if matches!(self.fault, Some(Fault::CancelAfterBoundary)) {
            stop.cancel();
        }
        // This also persists a prior crashed unlink, before removing its manifest.
        self.sync_directory(
            ReleaseStage::SyncBlobParent,
            &self.blob_parent,
            &self.blob_name,
        )
        .map_err(|error| self.error(ReleaseStage::SyncBlobParent, error))?;
        let expected = match self.initial {
            RecoveryState::Complete | RecoveryState::BlobMissing => RecoveryState::BlobMissing,
            RecoveryState::BothMissing => RecoveryState::BothMissing,
        };
        if self.observe()? != expected {
            return Err(self.error(
                ReleaseStage::Validate,
                FileError::Integrity("recovery state changed"),
            ));
        }
        if self.initial != RecoveryState::BothMissing {
            fs::remove_file(&self.table_name)
                .map_err(|error| self.error(ReleaseStage::RemoveManifest, error.into()))?;
        }
        self.sync_directory(
            ReleaseStage::SyncManifestParent,
            &self.table_parent,
            &self.table_name,
        )
        .map_err(|error| self.error(ReleaseStage::SyncManifestParent, error))?;
        if self.observe()? != RecoveryState::BothMissing {
            return Err(self.error(
                ReleaseStage::Validate,
                FileError::Integrity("recovery names not absent"),
            ));
        }
        Ok(RecoveredFile {
            manifest: self.expected.clone(),
            initial_state: self.initial,
        })
    }

    fn error(&self, stage: ReleaseStage, source: FileError) -> FileError {
        release_error(&self.blob_name, &self.table_name, stage, source)
    }

    fn sync_directory(
        &self,
        stage: ReleaseStage,
        parent: &DirectoryAnchor,
        name: &Path,
    ) -> FileResult<()> {
        #[cfg(not(test))]
        let _ = stage;
        #[cfg(test)]
        if matches!(&self.fault, Some(Fault::Sync(at)) if *at == stage) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected recovery sync failure",
            )
            .into());
        }
        parent.sync(&self.root, name)
    }
}

/// The nearest surviving parent, at most the fixed shard chain back to CAS root.
/// If shards are absent, syncing their nearest existing ancestor persists that
/// absence without creating directories. No directory enumeration is performed.
#[derive(Debug)]
struct DirectoryAnchor {
    path: PathBuf,
    file: File,
    before: fs::Metadata,
}

impl DirectoryAnchor {
    fn open(root: &Path, name: &Path) -> FileResult<Self> {
        let path = surviving_parent(root, name)?;
        let before = fs::symlink_metadata(&path)?;
        let file = File::open(&path)?;
        check_directory(&before, &file.metadata()?)?;
        check_directory(&before, &fs::symlink_metadata(&path)?)?;
        Ok(Self { path, file, before })
    }

    fn check(&self, root: &Path, name: &Path) -> FileResult<()> {
        if surviving_parent(root, name)? != self.path {
            return Err(FileError::Integrity("recovery parent changed"));
        }
        check_directory(&self.before, &self.file.metadata()?)?;
        check_directory(&self.before, &fs::symlink_metadata(&self.path)?)
    }

    fn sync(&self, root: &Path, name: &Path) -> FileResult<()> {
        self.check(root, name)?;
        self.file.sync_all()?;
        self.check(root, name)
    }
}

fn surviving_parent(root: &Path, name: &Path) -> FileResult<PathBuf> {
    let relative = name
        .strip_prefix(root)
        .map_err(|_| FileError::Invalid("recovery name outside store"))?;
    if relative.components().count() != 4 {
        return Err(FileError::Invalid("recovery shard depth"));
    }
    let mut parent = name.parent().ok_or(FileError::Invalid("recovery parent"))?;
    for _ in 0..4 {
        match fs::symlink_metadata(parent) {
            Ok(metadata) if metadata.is_dir() => return Ok(parent.to_owned()),
            Ok(_) => return Err(FileError::Invalid("non-directory recovery parent")),
            Err(error) if error.kind() == io::ErrorKind::NotFound && parent != root => {
                parent = parent.parent().ok_or(FileError::Invalid("recovery root"))?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(FileError::Invalid("recovery parent depth"))
}

fn check_directory(before: &fs::Metadata, current: &fs::Metadata) -> FileResult<()> {
    if !before.is_dir() || !current.is_dir() {
        return Err(FileError::Invalid("non-directory recovery anchor"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != current.dev() || before.ino() != current.ino() {
            return Err(FileError::Integrity("recovery directory identity changed"));
        }
    }
    #[cfg(not(unix))]
    {
        // Do not invent a cross-platform identity proof from timestamps.
        return Err(FileError::Invalid(
            "held recovery directory identity unsupported",
        ));
    }
    #[cfg(unix)]
    Ok(())
}

fn present(path: &Path) -> FileResult<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(FileError::Invalid("non-regular recovery entry")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn release_error(blob: &Path, table: &Path, stage: ReleaseStage, source: FileError) -> FileError {
    // Diagnostics only. Errors from acquisition no longer retain exclusion.
    let state = match (present(blob), present(table)) {
        (Ok(true), Ok(true)) => ExactFileState::BothPresent,
        (Ok(false), Ok(true)) => ExactFileState::BlobMissing,
        (Ok(true), Ok(false)) => ExactFileState::ManifestMissing,
        (Ok(false), Ok(false)) => ExactFileState::BothMissing,
        _ => ExactFileState::Unknown,
    };
    FileError::Release {
        stage,
        state,
        source: Box::new(source),
    }
}
