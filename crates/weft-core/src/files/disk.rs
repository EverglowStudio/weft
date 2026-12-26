use super::{
    CHUNK_SIZE, FileError, FileLock, FileReader, FileResult, MAX_FILE_SIZE, Manifest, ManifestPage,
    check_cancelled, chunk_offset,
    layout::{ensure_directory, lock_file_result, regular_or_missing, sync_parent},
    manifest::{ManifestFile, ManifestWriter, write_header},
    reader::{Pins, ReadPin},
    validate_hash,
};
use crate::diagnostics::file_io::{self, Counter, Io, IoKind, Phase, WaitReason};
use rust_runtime::CancellationToken;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
};

// Android and HarmonyOS app storage restricts hard links. Move only private staging names,
// never an import source or the caller's recovery file. A racing destination
// must still reach the full existing-file verification below.
#[cfg(any(
    target_os = "android",
    target_env = "ohos",
    all(test, any(target_vendor = "apple", target_os = "linux"))
))]
fn rename_exclusive(source: &Path, destination: &Path) -> io::Result<()> {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    Ok(renameat_with(
        CWD,
        source,
        CWD,
        destination,
        RenameFlags::NOREPLACE,
    )?)
}

#[cfg(any(target_os = "android", target_env = "ohos"))]
use rename_exclusive as publish_staged;
#[cfg(not(any(target_os = "android", target_env = "ohos")))]
use std::fs::hard_link as publish_staged;

/// Process-level CAS writer epoch fence enforced on all CAS mutations.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum FileWriterFence {
    #[default]
    Unfenced,
    ReadOnly,
    Active {
        epoch: u64,
        holder_id: String,
    },
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedWriterEpoch {
    epoch: u64,
    holder_id: String,
}

#[derive(Clone)]
pub struct FileStore {
    pub(super) root: Arc<PathBuf>,
    root_identity: (u64, u64),
    pins: Pins,
    writer_fence: Arc<RwLock<FileWriterFence>>,
    pub(super) activity: super::activity::Activity,
}

impl FileStore {
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn writer_fence(&self) -> FileWriterFence {
        self.writer_fence
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_writer_fence(&self, fence: FileWriterFence) {
        *self.writer_fence.write().unwrap_or_else(|e| e.into_inner()) = fence;
    }

    /// Read the persisted `<cas_root>/writer.epoch` record if present.
    pub fn read_writer_epoch(&self) -> FileResult<Option<(u64, String)>> {
        let path = self.root.join("writer.epoch");
        regular_or_missing(&path)?;
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let record: PersistedWriterEpoch = serde_json::from_slice(&bytes)
            .map_err(|_| FileError::Integrity("invalid writer epoch file"))?;
        if record.epoch == 0 || record.holder_id.is_empty() || record.holder_id.contains('\0') {
            return Err(FileError::Integrity("invalid writer epoch record"));
        }
        Ok(Some((record.epoch, record.holder_id)))
    }

    /// Atomically advance `<cas_root>/writer.epoch` under exclusive `writer.lock`
    /// and update this `FileStore`'s active `FileWriterFence`.
    pub fn advance_writer_epoch(
        &self,
        expected_prev: Option<u64>,
        new_epoch: u64,
        holder_id: &str,
    ) -> FileResult<()> {
        if new_epoch == 0 || holder_id.is_empty() || holder_id.contains('\0') {
            return Err(FileError::Invalid(
                "CAS writer epoch must be >= 1 and holder_id non-empty",
            ));
        }
        let _lock = lock_file_result(FileLock::try_exclusive(self.open_lock("writer.lock")?))?;
        match self.read_writer_epoch()? {
            Some((current_epoch, _)) => {
                if new_epoch <= current_epoch
                    || expected_prev.is_some_and(|prev| prev != current_epoch)
                {
                    return Err(FileError::Fenced);
                }
            }
            None => {
                if expected_prev.is_some_and(|prev| prev != 0) {
                    return Err(FileError::Fenced);
                }
            }
        }
        let payload = serde_json::to_vec(&PersistedWriterEpoch {
            epoch: new_epoch,
            holder_id: holder_id.to_owned(),
        })
        .map_err(|_| FileError::Invalid("failed to encode writer epoch"))?;
        let target = self.root.join("writer.epoch");
        regular_or_missing(&target)?;
        let tmp = self
            .root
            .join(format!("writer.epoch.{}.tmp", uuid::Uuid::now_v7()));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let write_result = (|| -> FileResult<()> {
            let mut file = options.open(&tmp)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(&payload)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp, &target)?;
            File::open(self.root.as_path())?.sync_all()?;
            Ok(())
        })();
        if write_result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        write_result?;
        self.set_writer_fence(FileWriterFence::Active {
            epoch: new_epoch,
            holder_id: holder_id.to_owned(),
        });
        Ok(())
    }

    /// Enforce this `FileStore`'s writer fence while the caller holds `writer.lock`
    /// (shared or exclusive). `Unfenced` writes are permitted only when
    /// `<cas_root>/writer.epoch` does not exist; once an epoch file is established,
    /// reopened `Unfenced` stores fail closed with `FileError::Fenced`.
    pub(super) fn check_writer_fence_locked(&self) -> FileResult<()> {
        match self.writer_fence() {
            FileWriterFence::Unfenced => match self.read_writer_epoch()? {
                None => Ok(()),
                Some(_) => Err(FileError::Fenced),
            },
            FileWriterFence::ReadOnly => Err(FileError::Fenced),
            FileWriterFence::Active { epoch, holder_id } => match self.read_writer_epoch()? {
                Some((disk_epoch, disk_holder))
                    if disk_epoch == epoch && disk_holder == holder_id =>
                {
                    Ok(())
                }
                _ => Err(FileError::Fenced),
            },
        }
    }

    /// Verify the writer fence under a shared `writer.lock` guard. Fails immediately
    /// when `ReadOnly`; otherwise acquires shared `writer.lock`, checks the persisted
    /// `<cas_root>/writer.epoch` against this handle's fence, and returns the lock guard.
    pub(super) fn check_writer_fence_with_shared_lock(&self) -> FileResult<FileLock> {
        if matches!(self.writer_fence(), FileWriterFence::ReadOnly) {
            return Err(FileError::Fenced);
        }
        let gate = lock_file_result(FileLock::try_shared(self.open_lock("writer.lock")?))?;
        self.check_writer_fence_locked()?;
        Ok(gate)
    }

    /// Confirm that the attached directory still denotes the original CAS root.
    pub fn verify_root(&self) -> FileResult<()> {
        let metadata = fs::symlink_metadata(self.root())?;
        if !metadata.is_dir() || self.root_identity != (metadata.dev(), metadata.ino()) {
            return Err(FileError::Integrity("attached CAS root changed"));
        }
        Ok(())
    }

    pub fn open(path: impl AsRef<Path>) -> FileResult<Self> {
        fs::create_dir_all(path.as_ref())?;
        let root = fs::canonicalize(path)?;
        let directory = File::open(&root)?;
        let metadata = directory.metadata()?;
        directory.sync_all()?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }
        for directory in ["objects", "manifests", "progress", "staging"] {
            ensure_directory(&root.join(directory))?;
        }
        Ok(Self {
            root: Arc::new(root),
            root_identity: (metadata.dev(), metadata.ino()),
            pins: Arc::new(Mutex::new(Default::default())),
            writer_fence: Arc::new(RwLock::new(FileWriterFence::Unfenced)),
            activity: Default::default(),
        })
    }

    /// Import without external cancellation. The source is never removed.
    pub fn import_file(&self, source: impl AsRef<Path>) -> FileResult<Manifest> {
        self.import_file_cancellable(source, &CancellationToken::new())
    }

    /// Copy and hash the source, reread the source, then verify the copy against every chunk hash
    /// and the whole-file hash. Cancellation is checked at each chunk boundary before publication.
    pub fn import_file_cancellable(
        &self,
        source: impl AsRef<Path>,
        stop: &CancellationToken,
    ) -> FileResult<Manifest> {
        check_cancelled(stop)?;
        drop(self.check_writer_fence_with_shared_lock()?);
        let _file_use = self.acquire_use()?;
        let source = source.as_ref();
        regular_or_missing(source)?;
        let mut input = File::open(source)?;
        let before = input.metadata()?;
        if !before.is_file() || before.len() > MAX_FILE_SIZE {
            return Err(FileError::Invalid("source type or size out of bounds"));
        }
        let mut blob = self.staging("import")?;
        let mut table = self.staging("manifest")?;
        let summary = copy_source(
            &mut input,
            &mut blob.file,
            &mut table.file,
            before.len(),
            stop,
            |_, _| {},
        )?;
        write_header(&mut table.file, &summary)?;
        let mut manifest = ManifestFile::open(&table.path, &summary.hash)?;
        verify_file(&mut input, &mut manifest, stop)?;
        verify_file(&mut blob.file, &mut manifest, stop)?;
        blob.file.sync_all()?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        // Validate a pre-existing object against the verified candidate BEFORE exposing a new
        // manifest. Corrupt or incomplete existing objects are never overwritten or repaired.
        let _writer = self.object_writer(&summary.hash, Some(stop))?;
        self.verify_existing_object(&summary, &mut manifest, stop)?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        self.publish_manifest(&table.path, &summary, stop)?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        self.publish_object(&blob.path, &summary, stop)?;
        Ok(summary)
    }

    /// Seal a caller-owned work file in one sequential copy/hash pass. The caller
    /// must have durably stopped writes and must exclusively own the source path
    /// and inode until this method returns (for example, `weft-writeback`'s Sealing record,
    /// dirty-root lock and serial owned worker). The source is always retained.
    /// Use ordinary import for an independently mutable or unowned source.
    ///
    /// Unlike import, this does not reread the source or the newly copied blob.
    /// Existing or raced-in immutable objects still receive the full validation
    /// required by no-clobber publication; deduplication/retry may therefore read
    /// an existing object in addition to the one source pass. Identity/metadata
    /// rechecks, manifest/blob fsync and publication durability remain unchanged.
    ///
    /// Progress reports copied bytes, not durable publication. Cancellation is
    /// checked at chunk boundaries and before publication. Once the object name
    /// is published, its durability work finishes even if cancellation races it.
    pub fn seal_owned_file_cancellable(
        &self,
        source: impl AsRef<Path>,
        stop: &CancellationToken,
        progress: impl FnMut(u64, u64),
    ) -> FileResult<Manifest> {
        check_cancelled(stop)?;
        drop(self.check_writer_fence_with_shared_lock()?);
        let _file_use = self.acquire_use()?;
        let source = source.as_ref();
        regular_or_missing(source)?;
        let mut input = File::open(source)?;
        let before = input.metadata()?;
        if !before.is_file() || before.len() > MAX_FILE_SIZE {
            return Err(FileError::Invalid("source type or size out of bounds"));
        }
        let mut blob = self.staging("import")?;
        let mut table = self.staging("manifest")?;
        let summary = copy_source(
            &mut input,
            &mut blob.file,
            &mut table.file,
            before.len(),
            stop,
            progress,
        )?;
        write_header(&mut table.file, &summary)?;
        let mut manifest = ManifestFile::open(&table.path, &summary.hash)?;
        blob.file.sync_all()?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        let _writer = self.object_writer(&summary.hash, Some(stop))?;
        self.verify_existing_object(&summary, &mut manifest, stop)?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        self.publish_manifest(&table.path, &summary, stop)?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        self.publish_object(&blob.path, &summary, stop)?;
        Ok(summary)
    }

    /// Return metadata only for published files. This is not a full content health check.
    pub fn manifest(&self, hash: &str) -> FileResult<Manifest> {
        Ok(self.open_reader(hash)?.manifest)
    }

    /// Return one complete bounded hash page; partial downloads are never shared.
    pub fn manifest_page(&self, hash: &str, start: u64) -> FileResult<ManifestPage> {
        self.open_reader(hash)?.table.page(start)
    }

    /// Acquire shared CAS use before opening either object, then check only fixed metadata.
    /// HTTP HEAD/ticket/conditional responses do not attest to the current health of all content.
    pub fn open_reader(&self, hash: &str) -> FileResult<FileReader> {
        self.open_reader_in(hash, self.acquire_use()?)
    }

    fn open_reader_in(&self, hash: &str, file_use: super::FileUse) -> FileResult<FileReader> {
        let table = self.load_manifest(hash)?;
        let file = File::open(self.object_path(hash)?)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != table.summary.size {
            return Err(FileError::Integrity("completed file length"));
        }
        Ok(FileReader {
            file,
            manifest: table.summary.clone(),
            table,
            _pin: ReadPin::acquire(&self.pins, hash)?,
            _file_use: file_use,
        })
    }

    /// Verify immutable bytes without writes, using the same reader and exclusion gate.
    pub fn inspect_object(
        &self,
        hash: &str,
        expected_size: Option<u64>,
        stop: &CancellationToken,
    ) -> FileResult<Manifest> {
        check_cancelled(stop)?;
        let mut reader = self.open_reader_in(hash, self.acquire_maintenance_use()?)?;
        if expected_size.is_some_and(|size| size != reader.manifest.size) {
            return Err(FileError::Integrity("inspection reference size"));
        }
        verify_file(&mut reader.file, &mut reader.table, stop)?;
        Ok(reader.manifest.clone())
    }

    /// Number of live readers opened by this store and its clones, excluding other independently
    /// opened stores/processes. Diagnostic only: release exclusion uses the shared CAS gate.
    pub fn pin_count(&self, hash: &str) -> FileResult<usize> {
        validate_hash(hash)?;
        let pins = self.pins.lock().unwrap_or_else(|error| error.into_inner());
        Ok(pins.get(hash).copied().unwrap_or(0))
    }

    pub fn chunk(&self, hash: &str, index: u64) -> FileResult<Vec<u8>> {
        let mut reader = self.open_reader(hash)?;
        let mut bytes = vec![0; reader.manifest.chunk_len(index)?];
        reader.file.seek(SeekFrom::Start(chunk_offset(index)?))?;
        reader.file.read_exact(&mut bytes)?;
        reader.table.verify_chunk(index, &bytes)?;
        Ok(bytes)
    }

    /// Completion checks verify every stored chunk and the whole hash, including after restart.
    /// The returned path is not a use lease. Retain an outer FileUse for subsequent path access,
    /// or retain a FileReader instead; this method releases its own use when it returns.
    pub fn ready_path(&self, hash: &str) -> FileResult<PathBuf> {
        self.ready_path_cancellable(hash, &CancellationToken::new())
    }

    pub(crate) fn ready_path_cancellable(
        &self,
        hash: &str,
        stop: &CancellationToken,
    ) -> FileResult<PathBuf> {
        check_cancelled(stop)?;
        let mut reader = self.open_reader(hash)?;
        verify_file(&mut reader.file, &mut reader.table, stop)?;
        reader.file.sync_all()?;
        let path = self.object_path(hash)?;
        sync_parent(&path)?;
        sync_parent(&self.manifest_path(hash)?)?;
        check_cancelled(stop)?;
        Ok(path)
    }

    pub(super) fn load_manifest(&self, hash: &str) -> FileResult<ManifestFile> {
        ManifestFile::open(&self.manifest_path(hash)?, hash)
    }

    /// Existing object names are immutable, even when their bytes are corrupt. Never replace
    /// one to make an import succeed; explicit offline repair is outside this store's contract.
    pub(super) fn verify_existing_object(
        &self,
        summary: &Manifest,
        candidate: &mut ManifestFile,
        stop: &CancellationToken,
    ) -> FileResult<()> {
        let destination = self.object_path(&summary.hash)?;
        match File::open(destination) {
            Ok(mut existing) => verify_file(&mut existing, candidate, stop),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Publish a sealed object's name without replacing an existing inode. Callers hold the
    /// writer lock and have fully verified and synced the candidate and its published table.
    pub(super) fn publish_object(
        &self,
        source: &Path,
        summary: &Manifest,
        stop: &CancellationToken,
    ) -> FileResult<PathBuf> {
        file_io::phase(Phase::ObjectPublish, WaitReason::BlockingIo).observe_sync(|| {
            let destination = self.object_path(&summary.hash)?;
            let directory = self.publication_directory(&destination)?;
            check_cancelled(stop)?;
            match publish_staged(source, &destination) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    // A raced-in target is not evidence of success: revalidate its bytes and root.
                    let mut reader = self.open_reader(&summary.hash)?;
                    if reader.manifest != *summary {
                        return Err(FileError::Integrity("immutable object changed"));
                    }
                    verify_file(&mut reader.file, &mut reader.table, stop)?;
                    file_io::record(Counter::DedupHits, 1);
                    reader.file.sync_all()?;
                }
                Err(error) => return Err(error.into()),
            }
            // Publication has committed. Finish durability even if cancellation now races it.
            directory.sync_all()?;
            Ok(destination)
        })
    }

    /// Publish an already-verified table without replacing a table retained by live readers.
    /// A complete durable manifest precedes the object name, so partial bytes are never shared.
    pub(super) fn publish_manifest(
        &self,
        staged: &Path,
        summary: &Manifest,
        stop: &CancellationToken,
    ) -> FileResult<()> {
        self.link_manifest(staged, summary, None, None, stop)
    }

    pub(super) fn link_manifest(
        &self,
        staged: &Path,
        summary: &Manifest,
        durable_table: Option<&fs::Metadata>,
        compare_only: Option<&mut File>,
        stop: &CancellationToken,
    ) -> FileResult<()> {
        file_io::phase(Phase::ManifestPublish, WaitReason::BlockingIo).observe_sync(|| {
            check_cancelled(stop)?;
            let mut candidate = ManifestFile::open(staged, &summary.hash)?;
            if candidate.summary != *summary {
                return Err(FileError::Integrity("staged manifest identity"));
            }
            let file = File::open(staged)?;
            if let Some(before) = durable_table {
                check_source(staged, &file, before)?;
            } else {
                file.sync_all()?;
            }
            let destination = self.manifest_path(&summary.hash)?;
            let directory = self.publication_directory(&destination)?;
            check_cancelled(stop)?;
            // A live stream may defer object verification only when this operation
            // cannot create a table. Compare the held descriptor even if its name moves.
            if let Some(table) = compare_only {
                let mut existing = ManifestFile::from_file(&mut *table, &summary.hash)?;
                compare_manifests(&mut candidate, &mut existing, Some(stop))?;
                table.sync_all()?;
            } else {
                match publish_staged(staged, &destination) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                        let mut existing = self.load_manifest(&summary.hash)?;
                        compare_manifests(&mut candidate, &mut existing, Some(stop))?;
                        File::open(&destination)?.sync_all()?;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            directory.sync_all()?;
            check_cancelled(stop)
        })
    }
}

fn compare_manifests(
    candidate: &mut ManifestFile,
    existing: &mut ManifestFile<impl std::borrow::BorrowMut<File>>,
    stop: Option<&CancellationToken>,
) -> FileResult<()> {
    if existing.summary != candidate.summary {
        return Err(FileError::Integrity("immutable manifest changed"));
    }
    let mut start = 0;
    while start < candidate.summary.chunk_count() {
        if let Some(stop) = stop {
            check_cancelled(stop)?;
        }
        let page = candidate.page(start)?;
        if page != existing.page(start)? {
            return Err(FileError::Integrity("immutable manifest changed"));
        }
        start = start
            .checked_add(page.chunk_hashes.len() as u64)
            .ok_or(FileError::Invalid("manifest page offset overflow"))?;
    }
    Ok(())
}

/// A previous publisher can unlink its staging alias after releasing the writer
/// lock. Only the held, already compared table may tolerate that metadata change.
pub(super) fn recheck_held_manifest(
    path: &Path,
    table: &mut File,
    before: &mut fs::Metadata,
    candidate: &mut ManifestFile,
    stop: Option<&CancellationToken>,
) -> FileResult<()> {
    let held = table.metadata()?;
    let named = fs::symlink_metadata(path)?;
    for current in [&held, &named] {
        if !current.is_file()
            || current.dev() != before.dev()
            || current.ino() != before.ino()
            || current.len() != before.len()
            || current.modified()? != before.modified()?
        {
            return Err(FileError::Integrity("source changed during import"));
        }
    }
    let stamp = |m: &fs::Metadata| (m.ctime(), m.ctime_nsec(), m.nlink());
    if stamp(&held) != stamp(before) || stamp(&named) != stamp(before) {
        let mut existing = ManifestFile::from_file(&mut *table, &candidate.summary.hash)?;
        compare_manifests(candidate, &mut existing, stop)?;
        check_source(path, table, &named)?;
        *before = named;
    }
    Ok(())
}

pub(super) fn check_source(path: &Path, input: &File, before: &fs::Metadata) -> FileResult<()> {
    if !same_source(before, &input.metadata()?)?
        || !same_source(before, &fs::symlink_metadata(path)?)?
    {
        return Err(FileError::Integrity("source changed during import"));
    }
    Ok(())
}

pub(super) fn same_source(before: &fs::Metadata, after: &fs::Metadata) -> FileResult<bool> {
    if !after.is_file() || before.len() != after.len() || before.modified()? != after.modified()? {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev()
            || before.ino() != after.ino()
            || before.ctime() != after.ctime()
            || before.ctime_nsec() != after.ctime_nsec()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) fn copy_source(
    input: &mut File,
    output: &mut impl Write,
    table: &mut File,
    size: u64,
    stop: &CancellationToken,
    mut progress: impl FnMut(u64, u64),
) -> FileResult<Manifest> {
    file_io::phase(Phase::Copy, WaitReason::BlockingIo).observe_sync(|| {
        progress(0, size);
        check_cancelled(stop)?;
        let mut hashes = ManifestWriter::new(table, size)?;
        file_io::record(Counter::CopyPasses, 1);
        let mut buffer = vec![0; CHUNK_SIZE];
        let mut remaining = size;
        while remaining > 0 {
            check_cancelled(stop)?;
            let length = remaining.min(CHUNK_SIZE as u64) as usize;
            Io::new(input, IoKind::Content).read_exact(&mut buffer[..length])?;
            hashes.update(table, &buffer[..length])?;
            Io::new(output, IoKind::Content).write_all(&buffer[..length])?;
            remaining -= length as u64;
            progress(size - remaining, size);
        }
        check_cancelled(stop)?;
        if Io::new(input, IoKind::Content).read(&mut buffer[..1])? != 0
            || input.metadata()?.len() != size
        {
            return Err(FileError::Integrity("source length changed during import"));
        }
        hashes.finish()
    })
}

/// The summary alone does not authenticate the on-disk hash table. Always check both every
/// table entry and the whole-file root before reporting full content verification.
pub(super) fn verify_file(
    file: &mut File,
    manifest: &mut ManifestFile<impl std::borrow::BorrowMut<File>>,
    stop: &CancellationToken,
) -> FileResult<()> {
    file_io::phase(Phase::Verify, WaitReason::BlockingIo).observe_sync(|| {
        check_cancelled(stop)?;
        if file.metadata()?.len() != manifest.summary.size {
            return Err(FileError::Integrity("whole file length"));
        }
        file.seek(SeekFrom::Start(0))?;
        file_io::record(Counter::WholeHashPasses, 1);
        file_io::record(Counter::ChunkHashPasses, 1);
        let whole = verify_chunks(file, manifest, stop)?;
        file_io::record(Counter::ChunkHashCompleted, 1);
        check_cancelled(stop)?;
        if Io::new(file, IoKind::Content).read(&mut [0])? != 0
            || file.metadata()?.len() != manifest.summary.size
            || {
                file_io::record(Counter::WholeHashCompleted, 1);
                whole.to_hex().as_str() != manifest.summary.hash
            }
        {
            return Err(FileError::Integrity("whole file hash or length"));
        }
        Ok(())
    })
}

// Verify the exact same bytes against the chunk table and the independent
// whole-file digest. Large files overlap those two hashes using two recycled
// blocks. The scoped worker is joined on cancellation, short reads and errors.
fn verify_chunks(
    file: &mut File,
    manifest: &mut ManifestFile<impl std::borrow::BorrowMut<File>>,
    stop: &CancellationToken,
) -> FileResult<blake3::Hash> {
    let count = manifest.summary.chunk_count();
    let mut read = |index, buffer: &mut Vec<u8>| -> FileResult<()> {
        check_cancelled(stop)?;
        buffer.truncate(manifest.summary.chunk_len(index)?);
        Io::new(file, IoKind::Content).read_exact(buffer)?;
        manifest.verify_chunk(index, buffer)
    };
    let mut buffer = vec![0; CHUNK_SIZE];
    let mut whole = blake3::Hasher::new();
    let hash = |whole: &mut blake3::Hasher, bytes: &[u8]| {
        whole.update(bytes);
        file_io::record(Counter::WholeHashBytes, bytes.len() as u64);
    };
    if count < 32 {
        for index in 0..count {
            read(index, &mut buffer)?;
            hash(&mut whole, &buffer);
        }
        return Ok(whole.finalize());
    }
    std::thread::scope(|scope| {
        let (send, work) = std::sync::mpsc::sync_channel::<Vec<u8>>(1);
        let (recycle, free) = std::sync::mpsc::sync_channel(2);
        let disconnected = || FileError::Io(io::Error::other("file verifier stopped"));
        recycle
            .send(vec![0; CHUNK_SIZE])
            .map_err(|_| disconnected())?;
        let context = file_io::current();
        let worker = std::thread::Builder::new()
            .name("file-verify".into())
            .spawn_scoped(scope, move || {
                context.scope_sync(|| {
                    for bytes in work {
                        hash(&mut whole, &bytes);
                        if recycle.send(bytes).is_err() {
                            break;
                        }
                    }
                    whole.finalize()
                })
            })?;
        for index in 0..count {
            read(index, &mut buffer)?;
            send.send(buffer).map_err(|_| disconnected())?;
            buffer = free.recv().map_err(|_| disconnected())?;
        }
        drop(send);
        worker.join().map_err(|_| disconnected())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_verification_checks_short_tail_chunk_and_whole_digest_independently() {
        let mut input = tempfile::tempfile().unwrap();
        let full = vec![41; CHUNK_SIZE];
        for _ in 0..32 {
            input.write_all(&full).unwrap();
        }
        input.write_all(b"tail").unwrap();
        let mut table = tempfile::tempfile().unwrap();
        let size = input.metadata().unwrap().len();
        let stop = CancellationToken::new();
        let mut writer = ManifestWriter::new(&mut table, size).unwrap();
        for _ in 0..32 {
            writer.update(&mut table, &full).unwrap();
        }
        writer.update(&mut table, b"tail").unwrap();
        let mut summary = writer.finish().unwrap();
        write_header(&mut table, &summary).unwrap();
        let mut verify = |file: &mut File, hash: &str| {
            let mut manifest = ManifestFile::from_file(file, hash).unwrap();
            verify_file(&mut input, &mut manifest, &stop)
        };
        verify(&mut table, &summary.hash).unwrap();
        summary.hash = blake3::hash(b"wrong root").to_hex().to_string();
        write_header(&mut table, &summary).unwrap();
        assert!(matches!(
            verify(&mut table, &summary.hash),
            Err(FileError::Integrity("whole file hash or length"))
        ));
        table.seek(SeekFrom::End(-32)).unwrap();
        table.write_all(&[0; 32]).unwrap();
        assert!(matches!(
            verify(&mut table, &summary.hash),
            Err(FileError::Integrity("chunk hash"))
        ));
        stop.cancel();
        assert!(matches!(
            verify(&mut table, &summary.hash),
            Err(FileError::Cancelled)
        ));
    }

    #[test]
    fn manifest_comparison_checks_the_short_last_page() {
        use crate::files::MAX_MANIFEST_PAGE_CHUNKS;

        let summary = Manifest {
            hash: blake3::hash(b"table comparison").to_hex().to_string(),
            size: (MAX_MANIFEST_PAGE_CHUNKS * CHUNK_SIZE + 1) as u64,
        };
        let table = |last: u8| {
            let mut file = tempfile::tempfile().unwrap();
            write_header(&mut file, &summary).unwrap();
            file.write_all(&[0; MAX_MANIFEST_PAGE_CHUNKS * 32]).unwrap();
            file.write_all(&[last; 32]).unwrap();
            ManifestFile::from_file(file, &summary.hash).unwrap()
        };
        let stop = CancellationToken::new();
        assert!(matches!(
            compare_manifests(&mut table(1), &mut table(2), Some(&stop)),
            Err(FileError::Integrity("immutable manifest changed"))
        ));
    }

    #[cfg(any(target_os = "android", target_vendor = "apple", target_os = "linux"))]
    #[test]
    fn exclusive_publication_keeps_the_winner_and_the_losing_candidate() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("staged");
        let destination = directory.path().join("published");
        fs::write(&source, b"first").unwrap();
        rename_exclusive(&source, &destination).unwrap();
        assert!(!source.exists());
        fs::write(&source, b"second").unwrap();
        let error = rename_exclusive(&source, &destination).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&source).unwrap(), b"second");
        assert_eq!(fs::read(&destination).unwrap(), b"first");
    }

    #[test]
    fn object_publication_never_replaces_an_existing_target_even_after_preflight() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source");
        let bytes = b"sealed content to publish";
        fs::write(&source, bytes).unwrap();
        let store = FileStore::open(directory.path().join("cas")).unwrap();
        let summary = store.import_file(&source).unwrap();
        let object = store.object_path(&summary.hash).unwrap();
        let mut staged = store.staging("import").unwrap();
        staged.file.write_all(bytes).unwrap();
        staged.file.sync_all().unwrap();
        let stop = CancellationToken::new();
        let before = fs::metadata(&object).unwrap();
        assert_eq!(
            store.publish_object(&staged.path, &summary, &stop).unwrap(),
            object
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(before.ino(), fs::metadata(&object).unwrap().ino());
        }
        assert_eq!(
            before.modified().unwrap(),
            fs::metadata(&object).unwrap().modified().unwrap()
        );

        // Model a target changed between preflight and the no-replace publication syscall.
        let corrupt = vec![0; bytes.len()];
        fs::write(&object, &corrupt).unwrap();
        assert!(matches!(
            store.publish_object(&staged.path, &summary, &stop),
            Err(FileError::Integrity(_))
        ));
        assert_eq!(fs::read(&object).unwrap(), corrupt);
        assert_eq!(fs::read(&staged.path).unwrap(), bytes);
        assert_eq!(store.pin_count(&summary.hash).unwrap(), 0);
    }

    #[test]
    fn cancellation_between_manifest_and_object_publication_is_not_readable_and_retries() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source");
        let bytes = b"complete object after an interrupted publication";
        fs::write(&source, bytes).unwrap();
        let root = directory.path().join("cas");
        let store = FileStore::open(&root).unwrap();
        let summary = store.import_file(&source).unwrap();
        let object = store.object_path(&summary.hash).unwrap();
        fs::remove_file(&object).unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        assert!(matches!(
            store.publish_object(&source, &summary, &stop),
            Err(FileError::Cancelled)
        ));
        assert!(!object.exists());
        assert!(store.open_reader(&summary.hash).is_err());
        assert!(store.manifest_page(&summary.hash, 0).is_err());
        drop(store);
        let reopened = FileStore::open(&root).unwrap();
        assert_eq!(reopened.import_file(&source).unwrap(), summary);
        assert_eq!(
            fs::read(reopened.ready_path(&summary.hash).unwrap()).unwrap(),
            bytes
        );
    }
}
