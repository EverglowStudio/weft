use super::{
    CHUNK_SIZE, FileError, FileResult, FileStore, FileUse, MAX_FILE_SIZE, Manifest,
    check_cancelled,
    disk::{check_source, recheck_held_manifest},
    layout::{
        StagedFile, ensure_directory, open_regular_nofollow, regular_or_missing,
        sync_before_directory_flush,
    },
    manifest::{ManifestFile, ManifestWriter, write_header},
};
use crate::diagnostics::file_io::{Io, IoKind};
use rust_runtime::CancellationToken;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(test)]
#[path = "owned_tests.rs"]
mod tests;

/// An exclusive sequential CAS writer. The caller owns its blocking worker and
/// staging-directory exclusion until publication/cleanup, just as for `weft-writeback` sealing.
/// No descriptor, mutable path or caller-supplied digest can be extracted.
/// Drop retains raw scratch for the caller's durable recovery and budget catalog.
pub struct OwnedFileWriter {
    store: FileStore,
    recovery: PathBuf,
    blob: StagedFile,
    mirror: Option<File>,
    table: StagedFile,
    hashes: ManifestWriter,
    size: u64,
    written: u64,
    failed: bool,
    lifetime: CancellationToken,
    // Last to drop, after private scratch cleanup and descriptor close.
    file_use: FileUse,
}

/// A stopped, synced candidate made only by OwnedFileWriter. This is neither
/// published CAS nor SQL Ready. Its raw scratch remains caller-owned on every
/// outcome; private CAS working names and the temporary hash table are reclaimed
/// on drop. The recovery name is retained until the caller explicitly removes it.
pub struct OwnedFile {
    root: Arc<PathBuf>,
    recovery: PathBuf,
    blob: StagedFile,
    mirror: Option<(File, fs::Metadata)>,
    before: fs::Metadata,
    table: StagedFile,
    durable_table: Option<fs::Metadata>,
    summary: Manifest,
    lifetime: CancellationToken,
    #[cfg(test)]
    fault: Option<tests::Fault>,
    _file_use: FileUse,
}

impl OwnedFile {
    pub fn manifest(&self) -> &Manifest {
        &self.summary
    }

    fn check_sources(&self) -> FileResult<()> {
        check_source(&self.blob.path, &self.blob.file, &self.before)?;
        match &self.mirror {
            Some((file, before)) => check_source(&self.recovery, file, before),
            None => check_source(&self.recovery, &self.blob.file, &self.before),
        }
    }
}

impl OwnedFileWriter {
    pub(crate) fn with_lifetime(mut self, lifetime: CancellationToken) -> Self {
        self.lifetime = lifetime;
        self
    }

    /// Any failed write poisons this candidate, even if its caller ignores the error.
    pub fn write(&mut self, bytes: &[u8], stop: &CancellationToken) -> FileResult<()> {
        self.write_with_chunk_hashes(bytes, stop, |_| Ok(()))
    }

    /// Report each full CHUNK_SIZE digest after its bytes and manifest entry have
    /// been written. A short EOF chunk has no resume boundary. The caller owns
    /// checkpoint durability and must revalidate retained bytes after a crash.
    /// A callback error poisons the writer just like a failed data write.
    pub fn write_with_chunk_hashes(
        &mut self,
        bytes: &[u8],
        stop: &CancellationToken,
        mut completed: impl FnMut(&[u8; 32]) -> io::Result<()>,
    ) -> FileResult<()> {
        if self.failed {
            return Err(FileError::Invalid("owned writer previously failed"));
        }
        self.failed = true;
        check_cancelled(stop)?;
        check_cancelled(&self.lifetime)?;
        self.written
            .checked_add(bytes.len() as u64)
            .filter(|end| *end <= self.size)
            .ok_or(FileError::Integrity("owned file exceeds declared length"))?;
        if bytes.is_empty() {
            let _gate = self.store.check_writer_fence_with_shared_lock()?;
        }
        for chunk in bytes.chunks(CHUNK_SIZE) {
            check_cancelled(stop)?;
            check_cancelled(&self.lifetime)?;
            let _gate = self.store.check_writer_fence_with_shared_lock()?;
            Io::new(&mut self.blob.file, IoKind::Content).write_all(chunk)?;
            if let Some(mirror) = &mut self.mirror {
                Io::new(mirror, IoKind::Content).write_all(chunk)?;
            }
            self.hashes
                .update_with_chunks(&mut self.table.file, chunk, &mut completed)?;
            self.written += chunk.len() as u64;
            // On Mac, flush a large prefix while the next checkpoint is in
            // flight. A short tail cannot hide a device flush. Keep the final
            // journal, manifest, data and directory syncs unconditional.
            #[cfg(any(target_os = "macos", target_abi = "macabi"))]
            {
                use super::CHECKPOINT_BYTES;
                if self.size >= 2 * CHECKPOINT_BYTES
                    && self.written.is_multiple_of(CHECKPOINT_BYTES)
                    && (CHECKPOINT_BYTES / 2..=CHECKPOINT_BYTES)
                        .contains(&(self.size - self.written))
                {
                    self.blob.file.sync_all()?;
                }
            }
        }
        self.failed = false;
        Ok(())
    }

    /// Consume the only writer before returning a candidate; the retained data
    /// descriptor is reopened read-only. No publication occurs here.
    pub fn finish(self, stop: &CancellationToken) -> FileResult<OwnedFile> {
        self.finish_with_journal(stop, None)
    }

    /// Flush an optional caller-held checkpoint journal with the recovery
    /// data. The journal confers no authority and never replaces verification.
    pub fn finish_with_journal(
        mut self,
        stop: &CancellationToken,
        journal: Option<&File>,
    ) -> FileResult<OwnedFile> {
        check_cancelled(stop)?;
        check_cancelled(&self.lifetime)?;
        let _gate = self.store.check_writer_fence_with_shared_lock()?;
        if self.failed || self.written != self.size || self.blob.file.metadata()?.len() != self.size
        {
            return Err(FileError::Integrity("owned file incomplete or failed"));
        }
        let summary = self.hashes.finish()?;
        write_header(&mut self.table.file, &summary)?;
        let recovery_directory = File::open(
            self.recovery
                .parent()
                .ok_or(FileError::Invalid("recovery file has no parent directory"))?,
        )?;
        if let Some(journal) = journal {
            sync_before_directory_flush(journal, &recovery_directory)?;
        }
        // The same drive flush can persist the sealed table, the raw bytes and
        // the recovery name. Other mounts require their own complete sync.
        let durable_table = cfg!(target_vendor = "apple")
            .then(|| self.table.file.metadata())
            .transpose()?;
        #[cfg(target_vendor = "apple")]
        sync_before_directory_flush(&self.table.file, &recovery_directory)?;
        sync_before_directory_flush(&self.blob.file, &recovery_directory)?;
        if let Some(mirror) = &self.mirror {
            if mirror.metadata()?.len() != self.size {
                return Err(FileError::Integrity("owned recovery length"));
            }
            sync_before_directory_flush(mirror, &recovery_directory)?;
        }
        recovery_directory.sync_all()?;
        let before = self.blob.file.metadata()?;
        let file = File::open(&self.blob.path)?;
        check_source(&self.blob.path, &file, &before)?;
        drop(std::mem::replace(&mut self.blob.file, file));
        let mirror = match self.mirror {
            Some(writer) => {
                let before = writer.metadata()?;
                let file = File::open(&self.recovery)?;
                check_source(&self.recovery, &file, &before)?;
                drop(writer);
                Some((file, before))
            }
            None => {
                check_source(&self.recovery, &self.blob.file, &before)?;
                None
            }
        };
        check_cancelled(stop)?;
        check_cancelled(&self.lifetime)?;
        Ok(OwnedFile {
            root: self.store.root,
            recovery: self.recovery,
            blob: self.blob,
            mirror,
            before,
            table: self.table,
            durable_table,
            summary,
            lifetime: self.lifetime,
            #[cfg(test)]
            fault: None,
            _file_use: self.file_use,
        })
    }
}

impl FileStore {
    /// Create a private CAS inode with a new recovery name in the caller's
    /// exclusively owned staging directory. Recovery uses a hard link when available on the same device.
    /// Across devices and in Android and HarmonyOS apps a streamed mirror preserves the original raw byte budget
    /// and crash recovery. Existing paths are never adopted or replaced.
    /// All methods on the returned writer belong on the caller's joined blocking worker.
    pub fn create_owned_file(
        &self,
        path: impl AsRef<Path>,
        size: u64,
    ) -> FileResult<OwnedFileWriter> {
        if size > MAX_FILE_SIZE {
            return Err(FileError::Invalid("source type or size out of bounds"));
        }
        let _gate = self.check_writer_fence_with_shared_lock()?;
        let file_use = self.acquire_use()?;
        let path = recovery_path(path.as_ref())?;
        if path.starts_with(self.root.as_ref())
            && path.parent() != Some(self.root.join("staging").as_path())
        {
            return Err(FileError::Invalid(
                "owned scratch cannot create a published CAS path",
            ));
        }
        ensure_directory(&self.root.join("staging"))?;
        let blob = create_private(self.owned_path(&path, "data"))?;
        #[cfg(any(target_os = "android", target_env = "ohos"))]
        let needs_mirror = true;
        #[cfg(not(any(target_os = "android", target_env = "ohos")))]
        let needs_mirror = match fs::hard_link(&blob.path, &path) {
            Ok(()) => false,
            Err(error) if error.kind() == io::ErrorKind::CrossesDevices => true,
            Err(error) => return Err(error.into()),
        };
        let mirror = needs_mirror
            .then(|| OpenOptions::new().write(true).create_new(true).open(&path))
            .transpose()?;
        let mut table = create_private(self.owned_path(&path, "manifest"))?;
        let hashes = ManifestWriter::new(&mut table.file, size)?;
        Ok(OwnedFileWriter {
            store: self.clone(),
            recovery: path,
            blob,
            mirror,
            table,
            hashes,
            size,
            written: 0,
            failed: false,
            lifetime: CancellationToken::new(),
            file_use,
        })
    }

    /// Remove only this recovery name's private work files after its writer and
    /// any queued seal have joined. The caller then removes its raw recovery name
    /// and releases its reservation. This is targeted scratch cleanup, not CAS GC.
    pub fn discard_owned_file(&self, recovery: impl AsRef<Path>) -> FileResult<()> {
        let _gate = self.check_writer_fence_with_shared_lock()?;
        let _file_use = self.acquire_use()?;
        let recovery = recovery_path(recovery.as_ref())?;
        let mut removed = false;
        for kind in ["data", "manifest"] {
            let path = self.owned_path(&recovery, kind);
            regular_or_missing(&path)?;
            match fs::remove_file(&path) {
                Ok(()) => removed = true,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        if removed {
            File::open(self.root.join("staging"))?.sync_all()?;
        }
        Ok(())
    }

    fn owned_path(&self, recovery: &Path, kind: &str) -> PathBuf {
        // A fixed-width key makes both names recoverable without persisting
        // paths, manifests or trust in SQL. It is never a diagnostic label.
        let key = blake3::hash(recovery.as_os_str().as_encoded_bytes());
        self.root
            .join("staging")
            .join(format!("owned-{}-{kind}.tmp", key.to_hex()))
    }

    /// Publish a live owned stream after the caller's durable intent. Recovery
    /// without this capability must use the ordinary import/readiness checks.
    /// Existing/raced objects and manifests keep the `weft-writeback` no-clobber validation.
    pub fn seal_owned_stream_cancellable(
        &self,
        owned: OwnedFile,
        stop: &CancellationToken,
    ) -> FileResult<Manifest> {
        check_cancelled(stop)?;
        check_cancelled(&owned.lifetime)?;
        if self.root != owned.root {
            return Err(FileError::Invalid(
                "owned candidate belongs to another file store",
            ));
        }
        if matches!(self.writer_fence(), super::FileWriterFence::ReadOnly) {
            return Err(FileError::Fenced);
        }
        owned.check_sources()?;
        let _writer = self.object_writer(&owned.summary.hash, Some(stop))?;
        let mut manifest = ManifestFile::open(&owned.table.path, &owned.summary.hash)?;
        if manifest.summary != owned.summary {
            return Err(FileError::Integrity("owned manifest identity"));
        }
        // Only a missing table can make an existing blob newly readable. Verify
        // that blob before linking. With a held table, the final no-clobber
        // collision will reopen and fully verify the actual winner once.
        let destination = self.manifest_path(&owned.summary.hash)?;
        let mut existing = match open_regular_nofollow(&destination) {
            Ok(file) => Some((file.metadata()?, file)),
            Err(FileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                self.verify_existing_object(&owned.summary, &mut manifest, stop)?;
                None
            }
            Err(error) => return Err(error),
        };
        owned.check_sources()?;
        check_cancelled(stop)?;
        check_cancelled(&owned.lifetime)?;
        #[cfg(test)]
        if let Some(fault) = owned.fault {
            fault.before_manifest(&destination, &owned.table.path);
        }
        self.link_manifest(
            &owned.table.path,
            &owned.summary,
            owned.durable_table.as_ref(),
            existing.as_mut().map(|(_, file)| file),
            stop,
        )?;
        if let Some((before, file)) = &mut existing {
            recheck_held_manifest(&destination, file, before, &mut manifest, Some(stop))?;
            check_source(
                &owned.table.path,
                &owned.table.file,
                &owned.table.file.metadata()?,
            )?;
        }
        #[cfg(test)]
        if let Some(fault) = owned.fault {
            fault.before_object(self, &owned, stop);
        }
        owned.check_sources()?;
        check_cancelled(stop)?;
        check_cancelled(&owned.lifetime)?;
        self.publish_object(&owned.blob.path, &owned.summary, stop)?;
        if let Some((before, file)) = &mut existing {
            // Publication is committed. Finish the identity check even if cancellation races it.
            recheck_held_manifest(&destination, file, before, &mut manifest, None)?;
        }
        Ok(owned.summary.clone())
    }
}

#[cfg(test)]
#[test]
fn unflushable_checkpoint_fails_before_publication_and_leaves_recovery_data() {
    use std::os::{fd::OwnedFd, unix::net::UnixStream};

    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let path = root.path().join("candidate");
    let stop = CancellationToken::new();
    let mut writer = store.create_owned_file(&path, 4).unwrap();
    writer.write(b"file", &stop).unwrap();
    let (socket, _peer) = UnixStream::pair().unwrap();
    let invalid = File::from(OwnedFd::from(socket));
    assert!(writer.finish_with_journal(&stop, Some(&invalid)).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"file");
    assert!(store.ready_path(&blake3::hash(b"file").to_hex()).is_err());
    store.discard_owned_file(&path).unwrap();
}

#[cfg(all(test, target_os = "macos"))]
#[test]
fn failed_prefix_flush_stops_before_the_last_window_and_poisons_the_writer() {
    use crate::files::CHECKPOINT_BYTES;
    use std::os::{fd::OwnedFd, unix::net::UnixStream};

    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let path = root.path().join("partial");
    let stop = CancellationToken::new();
    let mut writer = store
        .create_owned_file(&path, CHECKPOINT_BYTES * 2)
        .unwrap();
    let prefix = vec![1; CHECKPOINT_BYTES as usize - 1];
    writer.write(&prefix, &stop).unwrap();
    // A socket accepts the boundary byte but cannot acknowledge durable storage.
    let (socket, _peer) = UnixStream::pair().unwrap();
    let file = std::mem::replace(&mut writer.blob.file, File::from(OwnedFd::from(socket)));
    assert!(matches!(writer.write(&[1], &stop), Err(FileError::Io(_))));
    writer.blob.file = file;
    assert!(writer.write(&[2], &stop).is_err());
    assert!(writer.finish(&stop).is_err());
    assert_eq!(fs::read(&path).unwrap(), prefix);
    store.discard_owned_file(&path).unwrap();
}

#[cfg(test)]
#[test]
fn a_failed_full_block_receipt_poisons_the_owned_candidate() {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let path = root.path().join("partial");
    let stop = CancellationToken::new();
    let mut writer = store.create_owned_file(&path, CHUNK_SIZE as u64).unwrap();
    let block = vec![7; CHUNK_SIZE];
    writer
        .write_with_chunk_hashes(&block[..17], &stop, |_| panic!("short block"))
        .unwrap();
    let error = writer
        .write_with_chunk_hashes(&block[17..], &stop, |digest| {
            assert_eq!(digest, blake3::hash(&block).as_bytes());
            Err(io::Error::other("block receipt failed"))
        })
        .unwrap_err();
    assert!(matches!(error, FileError::Io(_)));
    assert!(writer.finish(&stop).is_err());
    assert_eq!(fs::read(path).unwrap(), block);
}

#[cfg(all(test, target_vendor = "apple"))]
#[test]
fn a_replaced_owned_manifest_cannot_reuse_the_original_drive_flush() {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let recovery = root.path().join("candidate");
    let stop = CancellationToken::new();
    let mut writer = store.create_owned_file(&recovery, 4).unwrap();
    writer.write(b"file", &stop).unwrap();
    let owned = writer.finish(&stop).unwrap();
    let hash = owned.summary.hash.clone();
    let replacement = root.path().join("replacement");
    fs::copy(&owned.table.path, &replacement).unwrap();
    fs::rename(replacement, &owned.table.path).unwrap();
    assert!(matches!(
        store.seal_owned_stream_cancellable(owned, &stop),
        Err(FileError::Integrity("source changed during import"))
    ));
    assert!(!store.object_path(&hash).unwrap().exists());
    assert_eq!(fs::read(recovery).unwrap(), b"file");
}

fn recovery_path(source: &Path) -> FileResult<PathBuf> {
    let parent = source
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = source
        .file_name()
        .ok_or(FileError::Invalid("staging path has no name"))?;
    Ok(fs::canonicalize(parent)?.join(name))
}

fn create_private(path: PathBuf) -> FileResult<StagedFile> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    Ok(StagedFile { file, path })
}
