use super::{
    CHUNK_SIZE, FileError, FileResult, MAX_FILE_SIZE, Manifest, ManifestPage, check_cancelled,
    chunk_offset,
    manifest::{HEADER_SIZE, ManifestFile, write_header},
    validate_hash,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use uniffi_core::async_runtime::CancellationToken;

#[derive(Clone)]
pub struct FileStore {
    root: Arc<PathBuf>,
}

impl FileStore {
    pub fn open(path: impl AsRef<Path>) -> FileResult<Self> {
        fs::create_dir_all(path.as_ref())?;
        let root = fs::canonicalize(path)?;
        File::open(&root)?.sync_all()?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(Self {
            root: Arc::new(root),
        })
    }

    pub(super) fn path(&self, hash: &str, suffix: &str) -> FileResult<PathBuf> {
        validate_hash(hash)?;
        let path = self.root.join(format!("{hash}.{suffix}"));
        regular_or_missing(&path)?;
        Ok(path)
    }

    // Retain the lock file: unlinking it would allow two processes to lock different inodes.
    pub(super) fn writer(&self) -> FileResult<File> {
        let path = self.root.join("writer.lock");
        regular_or_missing(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(fs::TryLockError::WouldBlock) => Err(FileError::Busy),
            Err(fs::TryLockError::Error(error)) => Err(error.into()),
        }
    }

    pub(super) fn sync_parent(&self) -> FileResult<()> {
        File::open(self.root.as_ref())?.sync_all()?;
        Ok(())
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
        let _writer = self.writer()?;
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
        )?;
        write_header(&mut table.file, &summary)?;
        let mut manifest = ManifestFile::open(&table.path, &summary.hash)?;
        verify_file(&mut input, &mut manifest, stop)?;
        verify_file(&mut blob.file, &mut manifest, stop)?;
        blob.file.sync_all()?;
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        self.publish_manifest(table, &summary, stop)?;
        // Publishing/comparing a large existing table may take time; recheck source metadata last.
        check_source(source, &input, &before)?;
        check_cancelled(stop)?;
        let destination = self.path(&summary.hash, "blob")?;
        // Importing an already-owned blob must not replace the source itself.
        if fs::canonicalize(source)? != destination {
            blob.publish(&destination)?;
        }
        self.sync_parent()?;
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

    /// Open independent blob and manifest handles and check only their fixed metadata.
    /// HTTP HEAD/ticket/conditional responses do not attest to the current health of all content.
    pub(crate) fn open_reader(&self, hash: &str) -> FileResult<FileReader> {
        let table = self.load_manifest(hash)?;
        let file = File::open(self.path(hash, "blob")?)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != table.summary.size {
            return Err(FileError::Integrity("completed file length"));
        }
        Ok(FileReader {
            file,
            manifest: table.summary.clone(),
            table,
        })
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
        self.sync_parent()?;
        check_cancelled(stop)?;
        self.path(hash, "blob")
    }

    pub(super) fn load_manifest(&self, hash: &str) -> FileResult<ManifestFile> {
        ManifestFile::open(&self.path(hash, "manifest")?, hash)
    }

    pub(super) fn staging(&self, kind: &str) -> FileResult<StagedFile> {
        let path = self
            .root
            .join(format!("{kind}-{}.tmp", uuid::Uuid::new_v4()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(StagedFile {
            file,
            path,
            published: false,
        })
    }

    /// A complete table becomes visible atomically. Existing tables are immutable and compared
    /// one page at a time, without replacing the handles retained by active HTTP readers.
    pub(super) fn publish_manifest(
        &self,
        staged: StagedFile,
        summary: &Manifest,
        stop: &CancellationToken,
    ) -> FileResult<()> {
        check_cancelled(stop)?;
        let mut candidate = ManifestFile::open(&staged.path, &summary.hash)?;
        if candidate.summary != *summary {
            return Err(FileError::Integrity("staged manifest identity"));
        }
        let destination = self.path(&summary.hash, "manifest")?;
        if destination.try_exists()? {
            let mut existing = self.load_manifest(&summary.hash)?;
            if existing.summary != *summary {
                return Err(FileError::Integrity("immutable manifest changed"));
            }
            let mut start = 0;
            while start < summary.chunk_count() {
                check_cancelled(stop)?;
                let page = candidate.page(start)?;
                if page != existing.page(start)? {
                    return Err(FileError::Integrity("immutable manifest changed"));
                }
                start = start
                    .checked_add(page.chunk_hashes.len() as u64)
                    .ok_or(FileError::Invalid("manifest page offset overflow"))?;
            }
            return check_cancelled(stop);
        }
        staged.file.sync_all()?;
        check_cancelled(stop)?;
        staged.publish(&destination)?;
        self.sync_parent()
    }
}

pub(crate) struct FileReader {
    file: File,
    table: ManifestFile,
    pub(crate) manifest: Manifest,
}

impl FileReader {
    /// Read one chunk intersecting the requested range and verify the entire chunk before
    /// delivering any of its bytes. Corruption elsewhere does not block a healthy range.
    pub(crate) fn read_at(&mut self, start: u64, end: u64) -> FileResult<bytes::Bytes> {
        if start >= end || end > self.manifest.size {
            return Err(FileError::Invalid("reader range out of bounds"));
        }
        let index = start / CHUNK_SIZE as u64;
        let base = chunk_offset(index)?;
        let mut bytes = vec![0; self.manifest.chunk_len(index)?];
        self.file.seek(SeekFrom::Start(base))?;
        self.file.read_exact(&mut bytes)?;
        self.table.verify_chunk(index, &bytes)?;
        let from = (start - base) as usize;
        let to = (end - base).min(bytes.len() as u64) as usize;
        Ok(bytes::Bytes::from(bytes).slice(from..to))
    }
}

/// Own only files created for this operation; errors and cancellation never remove source data.
pub(super) struct StagedFile {
    pub file: File,
    pub path: PathBuf,
    published: bool,
}

impl StagedFile {
    pub fn publish(mut self, destination: &Path) -> FileResult<()> {
        fs::rename(&self.path, destination)?;
        self.published = true;
        Ok(())
    }
}

impl Drop for StagedFile {
    fn drop(&mut self) {
        if !self.published {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn regular_or_missing(path: &Path) -> FileResult<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() => {
            Err(FileError::Invalid("non-regular file or symlink"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn check_source(path: &Path, input: &File, before: &fs::Metadata) -> FileResult<()> {
    if !same_source(before, &input.metadata()?)?
        || !same_source(before, &fs::symlink_metadata(path)?)?
    {
        return Err(FileError::Integrity("source changed during import"));
    }
    Ok(())
}

fn same_source(before: &fs::Metadata, after: &fs::Metadata) -> FileResult<bool> {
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

fn copy_source(
    input: &mut File,
    output: &mut File,
    table: &mut File,
    size: u64,
    stop: &CancellationToken,
) -> FileResult<Manifest> {
    table.write_all(&[0; HEADER_SIZE as usize])?;
    let mut whole = blake3::Hasher::new();
    let mut buffer = vec![0; CHUNK_SIZE];
    let mut remaining = size;
    while remaining > 0 {
        check_cancelled(stop)?;
        let length = remaining.min(CHUNK_SIZE as u64) as usize;
        input.read_exact(&mut buffer[..length])?;
        whole.update(&buffer[..length]);
        table.write_all(blake3::hash(&buffer[..length]).as_bytes())?;
        output.write_all(&buffer[..length])?;
        remaining -= length as u64;
    }
    check_cancelled(stop)?;
    if input.read(&mut buffer[..1])? != 0 || input.metadata()?.len() != size {
        return Err(FileError::Integrity("source length changed during import"));
    }
    Ok(Manifest {
        hash: whole.finalize().to_hex().to_string(),
        size,
    })
}

/// The summary alone does not authenticate the on-disk hash table. Always check both every
/// table entry and the whole-file root before reporting full content verification.
pub(super) fn verify_file(
    file: &mut File,
    manifest: &mut ManifestFile,
    stop: &CancellationToken,
) -> FileResult<()> {
    check_cancelled(stop)?;
    if file.metadata()?.len() != manifest.summary.size {
        return Err(FileError::Integrity("whole file length"));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut whole = blake3::Hasher::new();
    let mut buffer = vec![0; CHUNK_SIZE];
    for index in 0..manifest.summary.chunk_count() {
        check_cancelled(stop)?;
        let length = manifest.summary.chunk_len(index)?;
        file.read_exact(&mut buffer[..length])?;
        manifest.verify_chunk(index, &buffer[..length])?;
        whole.update(&buffer[..length]);
    }
    check_cancelled(stop)?;
    if file.read(&mut buffer[..1])? != 0
        || file.metadata()?.len() != manifest.summary.size
        || whole.finalize().to_hex().as_str() != manifest.summary.hash
    {
        return Err(FileError::Integrity("whole file hash or length"));
    }
    Ok(())
}
