mod prefix;
use crate::{Error, Result};
pub(crate) use prefix::Recovered;
use prefix::{ChunkLog, Streamed};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{sync::mpsc, task::JoinHandle};
use weft_core::{
    diagnostics::file_io::{self, Phase, WaitReason},
    files::{CHECKPOINT_BYTES, FileError, FileLock, OwnedFile},
    managed_files::{ManagedFileError, ManagedFiles},
};
use weft_plugin_sdk::CancellationToken;

const MAX_STAGE_FILES: usize = crate::jobs::MAX_JOBS as usize * 2;

/// One directory per node/runtime. Only import scratch files are reclaimed;
/// CAS objects and upload/dirty data are outside this directory and untouched.
pub(crate) struct Staging {
    root: PathBuf,
    pub worker_id: String,
    lock: Mutex<Option<FileLock>>,
    limit: u64,
    reservations: Mutex<BTreeMap<String, u64>>,
    files: Arc<ManagedFiles>,
}

pub(crate) struct Writer {
    send: mpsc::Sender<Vec<u8>>,
    stop: CancellationToken,
    done: JoinHandle<Result<Verified>>,
}

pub(crate) struct Verified {
    pub hash: String,
    pub size: u64,
    pub owned: Option<OwnedFile>,
}

impl Staging {
    #[cfg(test)]
    pub async fn open(root: PathBuf, limit: u64, files: Arc<ManagedFiles>) -> Result<Arc<Self>> {
        Self::open_with_protected(root, limit, files, BTreeSet::new()).await
    }

    pub async fn open_with_protected(
        root: PathBuf,
        limit: u64,
        files: Arc<ManagedFiles>,
        protected_stage_names: BTreeSet<String>,
    ) -> Result<Arc<Self>> {
        tokio::task::spawn_blocking(move || {
            fs::create_dir_all(&root)?;
            let root = fs::canonicalize(root)?;
            File::open(&root)?.sync_all()?;
            if let Some(parent) = root.parent() {
                File::open(parent)?.sync_all()?;
            }
            let path = root.join("writer.lock");
            regular_or_missing(&path)?;
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?;
            let lock = match FileLock::try_exclusive(lock) {
                Ok(lock) => lock,
                Err(fs::TryLockError::WouldBlock) => {
                    return Err(Error::Invalid("staging directory already owned"));
                }
                Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            };
            // The process lock identifies this exact staging owner across restarts.
            // Persist the identity before any claim can reference it.
            let identity = root.join("owner-id");
            regular_or_missing(&identity)?;
            let worker_id = if identity.try_exists()? {
                uuid::Uuid::from_slice(&fs::read(&identity)?)
                    .map_err(|_| Error::Invalid("invalid staging worker identity"))?
            } else {
                let id = uuid::Uuid::now_v7();
                let staging = root.join("owner-id.tmp");
                regular_or_missing(&staging)?;
                let mut file = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&staging)?;
                file.write_all(id.as_bytes())?;
                file.sync_all()?;
                fs::rename(staging, &identity)?;
                File::open(&root)?.sync_all()?;
                id
            }
            .to_string();
            let protected_stems = normalize_protected_stems(&protected_stage_names);
            let mut reservations = BTreeMap::new();
            // Bounded by file count even when an interrupted process left
            // unpublished files. No file's bytes are read into this catalog.
            for entry in fs::read_dir(&root)? {
                let entry = entry?;
                if entry.file_name() == "writer.lock" || entry.file_name() == "owner-id" {
                    continue;
                }
                if entry.file_name() == "transfers" {
                    let meta = fs::symlink_metadata(entry.path())?;
                    if !meta.is_dir() || meta.file_type().is_symlink() {
                        return Err(Error::Invalid("staging transfers entry is not a directory"));
                    }
                    continue;
                }
                let name = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| Error::Invalid("unknown staging entry"))?;
                let raw = name.strip_suffix(".chunks").map(|id| format!("{id}.part"));
                let stage = raw.as_ref().unwrap_or(&name);
                let is_protected = protected_stems.contains(stage_stem(&name));
                if is_protected {
                    regular_or_missing(&entry.path())?;
                    if validate_name(stage).is_err() {
                        // Protected detached stage files outside `<uuid>.part` are
                        // preserved untouched without entering the sweepable catalog.
                        continue;
                    }
                } else {
                    validate_name(stage)?;
                    regular_or_missing(&entry.path())?;
                }
                let reserved = reservations.entry(stage.to_owned()).or_insert(0);
                if raw.is_none() {
                    *reserved = entry.metadata()?.len();
                }
                if reservations.len() > MAX_STAGE_FILES {
                    return Err(Error::Capacity);
                }
            }
            Ok(Arc::new(Self {
                root,
                lock: Mutex::new(Some(lock)),
                worker_id,
                limit,
                reservations: Mutex::new(reservations),
                files,
            }))
        })
        .await?
    }

    pub fn close(&self) {
        self.lock.lock().expect("staging writer").take();
    }

    pub fn dir(&self) -> &Path {
        &self.root
    }

    pub fn names(&self) -> Vec<String> {
        self.reservations
            .lock()
            .expect("staging reservations")
            .keys()
            .cloned()
            .collect()
    }

    pub fn path(&self, name: &str) -> Result<PathBuf> {
        validate_name(name)?;
        Ok(self.root.join(name))
    }

    pub async fn remove(self: &Arc<Self>, name: &str) -> Result<()> {
        let name = name.to_owned();
        let staging = self.clone();
        tokio::task::spawn_blocking(move || {
            let path = staging.path(&name)?;
            regular_or_missing(&path)?;
            // Keep raw bytes and their reservation if private CAS cleanup fails.
            // No writer/queued seal is still running when this boundary is reached.
            staging
                .files
                .discard_owned_file(&path)
                .map_err(staging_error)?;
            let mut removed = false;
            for path in [path.with_extension("chunks"), path] {
                regular_or_missing(&path)?;
                match fs::remove_file(path) {
                    Ok(()) => removed = true,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            if removed {
                File::open(&staging.root)?.sync_all()?;
            }
            staging
                .reservations
                .lock()
                .expect("staging reservations")
                .remove(&name);
            Ok(())
        })
        .await?
    }

    pub fn reserved_bytes(&self) -> u64 {
        self.reservations
            .lock()
            .expect("staging reservations")
            .values()
            .fold(0_u64, |sum, value| sum.saturating_add(*value))
    }

    pub(crate) fn has_reservation(&self, name: &str) -> bool {
        self.reservations
            .lock()
            .expect("staging reservations")
            .contains_key(name)
    }

    pub fn check_budget(&self) -> Result<()> {
        let used = self
            .reservations
            .lock()
            .expect("staging reservations")
            .values()
            .try_fold(0_u64, |sum, value| sum.checked_add(*value))
            .ok_or(Error::Capacity)?;
        if used > self.limit {
            return Err(Error::Capacity);
        }
        Ok(())
    }

    fn reserve(&self, name: &str, bytes: u64, initial: bool) -> Result<()> {
        let mut reservations = self.reservations.lock().expect("staging reservations");
        let previous = reservations.get(name).copied();
        if initial != previous.is_none() || (initial && reservations.len() == MAX_STAGE_FILES) {
            return Err(Error::Capacity);
        }
        let old = previous.unwrap_or(0);
        let total = reservations
            .values()
            .try_fold(0_u64, |sum, size| sum.checked_add(*size))
            .and_then(|sum| (sum - old).checked_add(bytes));
        if total.is_none_or(|sum| sum > self.limit) {
            return Err(Error::Capacity);
        }
        reservations.insert(name.into(), bytes);
        Ok(())
    }

    pub(crate) fn reserve_detached(&self, name: &str, bytes: u64) -> Result<()> {
        validate_name(name)?;
        let mut reservations = self.reservations.lock().expect("staging reservations");
        let previous = reservations.get(name).copied();
        if previous.is_none() && reservations.len() >= MAX_STAGE_FILES {
            return Err(Error::Capacity);
        }
        let old = previous.unwrap_or(0);
        let total = reservations
            .values()
            .try_fold(0_u64, |sum, size| sum.checked_add(*size))
            .and_then(|sum| (sum - old).checked_add(bytes));
        if total.is_none_or(|sum| sum > self.limit) {
            return Err(Error::Capacity);
        }
        reservations.insert(name.into(), bytes);
        Ok(())
    }

    /// Monotonically grow the staging reservation for an unknown-length detached
    /// read as bytes arrive, failing closed with [`Error::Capacity`] before
    /// total staging reservations across all active transfers can exceed `limit`.
    pub(crate) fn try_reserve_incremental(&self, name: &str, bytes: u64) -> Result<()> {
        validate_name(name)?;
        let mut reservations = self.reservations.lock().expect("staging reservations");
        let previous = reservations.get(name).copied();
        if previous.is_none() && reservations.len() >= MAX_STAGE_FILES {
            return Err(Error::Capacity);
        }
        let old = previous.unwrap_or(0);
        let next = old.max(bytes);
        if previous.is_some() && next == old {
            return Ok(());
        }
        let total = reservations
            .values()
            .try_fold(0_u64, |sum, size| sum.checked_add(*size))
            .and_then(|sum| (sum - old).checked_add(next));
        if total.is_none_or(|sum| sum > self.limit) {
            return Err(Error::Capacity);
        }
        reservations.insert(name.into(), next);
        Ok(())
    }

    pub(crate) fn reconcile_detached_reservation(&self, name: &str) {
        let Ok(path) = self.path(name) else {
            return;
        };
        let on_disk = match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() && !meta.file_type().is_symlink() => Some(meta.len()),
            _ => None,
        };
        let mut reservations = self.reservations.lock().expect("staging reservations");
        match on_disk {
            Some(len) => {
                reservations.insert(name.into(), len);
            }
            None => {
                reservations.remove(name);
            }
        }
    }

    /// Private work names may outlive a killed writer, including when its raw
    /// name was lost. Only the exclusively owned recovery bytes can be adopted.
    pub async fn recover(
        &self,
        name: &str,
        source: &crate::jobs::SourceTarget,
        limit: u64,
        stop: CancellationToken,
    ) -> Result<Option<Recovered>> {
        let path = self.path(name)?;
        let log = ChunkLog::new(&path, &source.key(), &source.version);
        let limit = limit.min(source.size.unwrap_or(limit));
        let files = self.files.clone();
        let verify = file_io::phase(Phase::Verify, WaitReason::BlockingIo);
        tokio::task::spawn_blocking(move || {
            verify.observe_sync(|| {
                files.discard_owned_file(&path).map_err(staging_error)?;
                log.recover(&path, limit, &stop)
            })
        })
        .await?
    }

    pub async fn discard_untrusted_read(&self, name: &str, start: u64) -> Result<()> {
        let path = self.path(name)?.with_extension("chunks");
        tokio::task::spawn_blocking(move || ChunkLog::discard_after(&path, start)).await?
    }

    pub async fn writer(
        self: &Arc<Self>,
        name: &str,
        source: &crate::jobs::SourceTarget,
        recovered: Option<Recovered>,
        stop: CancellationToken,
        progress: crate::progress::ProgressState,
    ) -> Result<Writer> {
        let path = self.path(name)?;
        let size = source.size;
        let log = ChunkLog::new(&path, &source.key(), &source.version);
        let mut written = recovered.as_ref().map_or(0, |prefix| prefix.bytes);
        let recovered = if let Some(prefix) = recovered {
            let stream = tokio::task::spawn_blocking(move || prefix.into_writer()).await??;
            // The raw tail is now gone. Keep the real prefix charged even if
            // another file leaves too little quota for the announced length.
            if let Err(error) = self.reserve(name, size.unwrap_or(written), false) {
                self.reserve(name, written, false)?;
                return Err(error);
            }
            Some(stream)
        } else {
            self.reserve(name, size.unwrap_or(0), true)?;
            None
        };
        let staging = self.clone();
        let name = name.to_owned();
        let (send, mut receive) = mpsc::channel::<Vec<u8>>(1);
        let finish_stop = stop.clone();
        let observation = file_io::phase(Phase::StageWrite, WaitReason::BlockingIo);
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let done = tokio::task::spawn_blocking(move || {
            observation.observe_sync(|| {
                let (mut file, mut log) = match (recovered, size) {
                    (Some((file, log)), _) => (Output::Streaming(Box::new(file)), log),
                    (None, Some(size)) => (
                        Output::Known(Box::new(
                            staging
                                .files
                                .create_owned_file(&path, size)
                                .map_err(staging_error)?,
                        )),
                        log,
                    ),
                    (None, None) => {
                        let file = OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(&path)?;
                        (
                            Output::Streaming(Box::new(Streamed::new(
                                file,
                                blake3::Hasher::new(),
                            ))),
                            log,
                        )
                    }
                };
                let disk_stop = weft_core::CancellationToken::new();
                file_io::current().waiting(WaitReason::WriterInput);
                while let Some(bytes) = receive.blocking_recv() {
                    file_io::current().waiting(WaitReason::BlockingIo);
                    let end = written
                        .checked_add(bytes.len() as u64)
                        .ok_or(Error::SourceChanged)?;
                    if bytes.len() > weft_plugin_sdk::MAX_CHUNK_BYTES
                        || size.is_some_and(|size| end > size)
                    {
                        return Err(Error::SourceChanged);
                    }
                    match &mut file {
                        Output::Known(file) => file
                            .write_with_chunk_hashes(&bytes, &disk_stop, |digest| {
                                log.append(digest)
                            })
                            .map_err(|error| staging_error(error.into()))?,
                        Output::Streaming(file) => {
                            if size.is_none() {
                                staging.reserve(&name, end, false)?;
                            }
                            file.write(&bytes, &mut log)?;
                        }
                    }
                    if end / CHECKPOINT_BYTES > written / CHECKPOINT_BYTES && size != Some(end) {
                        log.sync(&path)?;
                    }
                    written = end;
                    file_io::current().waiting(WaitReason::WriterInput);
                }
                if finish_stop.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if size.is_some_and(|size| written != size) {
                    return Err(Error::SourceChanged);
                }
                file_io::current().waiting(WaitReason::BlockingIo);
                // The owned writer finalizes hashes and syncs its manifest and
                // recovery file together. Keep that real boundary intact.
                let _dispatch = tracing::dispatcher::set_default(&dispatch);
                let sync = progress.stage(crate::ProgressPhase::Verify, "finalize_sync");
                sync.observe_sync(|| {
                    let (hash, owned) = match file {
                        Output::Known(file) => {
                            let owned = file
                                .finish(&disk_stop)
                                .map_err(|error| staging_error(error.into()))?;
                            (owned.manifest().hash.clone(), Some(owned))
                        }
                        Output::Streaming(file) => {
                            file.file.sync_all()?;
                            File::open(&staging.root)?.sync_all()?;
                            (file.whole.finalize().to_hex().to_string(), None)
                        }
                    };
                    Ok(Verified {
                        hash,
                        size: written,
                        owned,
                    })
                })
            })
        });
        Ok(Writer { send, stop, done })
    }
}

// A recovered prefix or an unannounced length uses the stopped raw scratch
// and ordinary CAS import. A fresh known length keeps its live owned candidate.
enum Output {
    Known(Box<weft_core::files::OwnedFileWriter>),
    Streaming(Box<Streamed>),
}

/// Completed stage file finalized by [`DetachedStageWriter::finish`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DetachedStagedFile {
    pub path: PathBuf,
    pub size: u64,
    pub sha256: String,
    pub blake3: String,
}

/// Block-verified resumable stage writer using the exact `<uuid>.part` and
/// `<uuid>.chunks` format read by `Staging::recover`.
///
/// Detached transfer workers write directly through this type so that transient
/// interruptions preserve every verified `CHUNK_SIZE` block for subsequent resume.
pub struct DetachedStageWriter {
    stage_dir: PathBuf,
    part_path: PathBuf,
    expected_size: Option<u64>,
    stream: Streamed,
    log: ChunkLog,
    sha256: crate::sha256::Sha256,
    written: u64,
}

impl DetachedStageWriter {
    /// Open a fresh (`resume_from == 0`) or resumed (`resume_from > 0`) stage file
    /// under `stage_dir` bound to `(stage_name, target_key, source_version)`.
    pub fn open(
        stage_dir: &Path,
        stage_name: &str,
        target_key: &str,
        source_version: &str,
        expected_size: Option<u64>,
        resume_from: u64,
    ) -> Result<Self> {
        validate_name(stage_name)?;
        if expected_size.is_some_and(|size| resume_from > size) {
            return Err(Error::SourceChanged);
        }
        if resume_from > 0
            && !resume_from.is_multiple_of(weft_core::files::CHUNK_SIZE as u64)
        {
            return Err(Error::Invalid("resume offset must align to chunk boundary"));
        }
        let part_path = stage_dir.join(stage_name);
        let chunks_path = part_path.with_extension("chunks");
        regular_or_missing(&part_path)?;
        regular_or_missing(&chunks_path)?;

        let mut log = ChunkLog::new(&part_path, target_key, source_version);
        let (stream, sha256) = if resume_from == 0 {
            for stale in [&chunks_path, &part_path] {
                match fs::remove_file(stale) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&part_path)?;
            (
                Streamed::new(file, blake3::Hasher::new()),
                crate::sha256::Sha256::new(),
            )
        } else {
            log.recover_exact(&part_path, resume_from)?
        };

        Ok(Self {
            stage_dir: stage_dir.to_path_buf(),
            part_path,
            expected_size,
            stream,
            log,
            sha256,
            written: resume_from,
        })
    }

    /// Append bytes to the stage file, recording completed block digests into
    /// `.chunks` and syncing at `CHECKPOINT_BYTES` boundaries.
    pub fn write_chunk(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let end = self
            .written
            .checked_add(bytes.len() as u64)
            .ok_or(Error::SourceChanged)?;
        if self.expected_size.is_some_and(|size| end > size) {
            return Err(Error::SourceChanged);
        }
        self.stream.write(bytes, &mut self.log)?;
        self.sha256.update(bytes);
        if end / CHECKPOINT_BYTES > self.written / CHECKPOINT_BYTES
            && self.expected_size != Some(end)
        {
            self.log.sync(&self.part_path)?;
        }
        self.written = end;
        Ok(())
    }

    /// Flush data and verified chunk receipts to disk so a subsequent resume
    /// observes every completed block.
    pub fn sync_checkpoint(&mut self) -> Result<()> {
        self.stream.file.sync_data()?;
        self.log.sync(&self.part_path)?;
        Ok(())
    }

    /// Total bytes written (including any resumed prefix).
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Highest full-block offset backed by a `.chunks` digest.
    pub fn verified_resume_offset(&self) -> u64 {
        let block = weft_core::files::CHUNK_SIZE as u64;
        (self.written / block) * block
    }

    pub fn path(&self) -> &Path {
        &self.part_path
    }

    pub fn chunks_path(&self) -> PathBuf {
        self.part_path.with_extension("chunks")
    }

    /// Verify final length, fsync data, chunk log, and parent directory, and
    /// return full-file SHA-256 and BLAKE3 digests.
    pub fn finish(self) -> Result<DetachedStagedFile> {
        if self.expected_size.is_some_and(|size| self.written != size) {
            return Err(Error::SourceChanged);
        }
        self.stream.file.sync_all()?;
        self.log.sync(&self.part_path)?;
        File::open(&self.stage_dir)?.sync_all()?;
        Ok(DetachedStagedFile {
            path: self.part_path,
            size: self.written,
            sha256: self.sha256.finalize_hex(),
            blake3: self.stream.whole.finalize().to_hex().to_string(),
        })
    }
}

fn staging_error(error: ManagedFileError) -> Error {
    // Preserve the existing ingest filesystem cause for the same OS failure.
    match error {
        ManagedFileError::File(FileError::Io(error)) => error.into(),
        other => other.into(),
    }
}

impl Writer {
    pub async fn write(&self, bytes: Vec<u8>) -> Result<()> {
        // On cancellation the worker still drains every frame already admitted.
        if self.stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let observed = file_io::current();
        observed.waiting(WaitReason::WriterCapacity);
        let result = tokio::select! {
            biased;
            _ = self.stop.cancelled() => Err(Error::Cancelled),
            result = self.send.send(bytes) => {
                result.map_err(|_| Error::Invalid("staging worker ended"))
            }
        };
        observed.waiting(WaitReason::Provider);
        result
    }

    /// Always awaited, also after stream/DB/cancellation errors. Closing the
    /// one-frame channel ends the blocking writer; its I/O is never detached.
    pub async fn finish(self) -> Result<Verified> {
        file_io::phase(Phase::DiskDrain, WaitReason::OwnedDrain)
            .observe(async {
                drop(self.send);
                self.done.await?
            })
            .await
    }
}

/// Normalize a stage file name to its family stem by stripping a trailing
/// `.part` or `.chunks` suffix so protecting any sibling protects the entire family.
pub(crate) fn stage_stem(name: &str) -> &str {
    name.strip_suffix(".part")
        .or_else(|| name.strip_suffix(".chunks"))
        .filter(|stem| !stem.is_empty())
        .unwrap_or(name)
}

pub(crate) fn normalize_protected_stems(names: &BTreeSet<String>) -> BTreeSet<String> {
    names
        .iter()
        .map(|name| stage_stem(name).to_owned())
        .collect()
}

fn validate_name(name: &str) -> Result<()> {
    let id = name
        .strip_suffix(".part")
        .ok_or(Error::Invalid("invalid staging name"))?;
    let parsed = uuid::Uuid::parse_str(id).map_err(|_| Error::Invalid("invalid staging name"))?;
    if parsed.to_string() != id {
        return Err(Error::Invalid("noncanonical staging name"));
    }
    Ok(())
}

fn regular_or_missing(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => Ok(()),
        Ok(_) => Err(Error::Invalid("staging entry is not a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn writer_io_failure_is_joined_and_cannot_be_verified() {
        let root = tempfile::tempdir().unwrap();
        let cas = tempfile::tempdir().unwrap();
        let files = Arc::new(ManagedFiles::new(
            weft_core::files::FileStore::open(cas.path()).unwrap(),
        ));
        let staging = Staging::open(root.path().to_owned(), 1024, files.clone())
            .await
            .unwrap();
        let name = format!("{}.part", uuid::Uuid::now_v7());
        // A deterministic real filesystem failure without exhausting the host
        // disk or relying on permission denial when the test runs as root.
        std::fs::create_dir(staging.path(&name).unwrap()).unwrap();
        let writer = staging
            .writer(
                &name,
                &crate::jobs::SourceTarget {
                    id: "file".into(),
                    version: "v1".into(),
                    name: "file".into(),
                    directory: false,
                    size: Some(8),
                    public_metadata: Vec::new(),
                },
                None,
                CancellationToken::new(),
                crate::progress::ProgressState::new(
                    crate::JobKey {
                        namespace: "test".into(),
                        command_id: "writer".into(),
                    },
                    "node".into(),
                    true,
                ),
            )
            .await
            .unwrap();
        assert!(matches!(writer.finish().await, Err(Error::Io(_))));
        std::fs::remove_dir(staging.path(&name).unwrap()).unwrap();
        staging.remove(&name).await.unwrap();
        staging.close();
        Staging::open(root.path().to_owned(), 1024, files.clone())
            .await
            .unwrap()
            .close();
        files.close().await.unwrap();
    }

    #[tokio::test]
    async fn slow_writer_write_cancels_at_frame_boundary_and_drains_cleanly() {
        let stop = CancellationToken::new();
        let (send, mut receive) = mpsc::channel::<Vec<u8>>(1);
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let worker_stop = stop.clone();
        let done = tokio::task::spawn_blocking(move || {
            let first = receive.blocking_recv().expect("first frame");
            assert_eq!(first.len(), 16);
            let _ = started_tx.send(());
            let _ = release_rx.blocking_recv();
            while receive.blocking_recv().is_some() {}
            if worker_stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            unreachable!("worker must observe cancellation after drain");
        });
        let writer = Writer {
            send,
            stop: stop.clone(),
            done,
        };
        // Frame 1 enters the blocked worker; frame 2 fills the 1-slot channel.
        writer.write(vec![1; 16]).await.unwrap();
        started_rx.await.unwrap();
        writer.write(vec![2; 16]).await.unwrap();

        // Frame 3 blocks waiting for writer capacity; cancelling stop must wake it
        // immediately without enqueueing frame 3.
        let mut third = Box::pin(writer.write(vec![3; 16]));
        assert!(futures::poll!(third.as_mut()).is_pending());
        stop.cancel();
        assert!(matches!(third.await, Err(Error::Cancelled)));

        // Releasing the slow worker lets finish() join and drain cleanly.
        let _ = release_tx.send(());
        assert!(matches!(writer.finish().await, Err(Error::Cancelled)));
    }

    #[tokio::test]
    async fn detached_stage_writer_preserves_verified_blocks_and_resumes_via_staging_recover() {
        let block = weft_core::files::CHUNK_SIZE;
        let total_size = (block * 3 + 13_337) as u64;
        let payload: Vec<u8> = (0..total_size as usize)
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 7)) & 0xff) as u8)
            .collect();
        let expected_blake3 = blake3::hash(&payload).to_hex().to_string();
        let expected_sha256 = {
            let mut hasher = crate::sha256::Sha256::new();
            hasher.update(&payload);
            hasher.finalize_hex()
        };

        let root = tempfile::tempdir().unwrap();
        let cas = tempfile::tempdir().unwrap();
        let files = Arc::new(ManagedFiles::new(
            weft_core::files::FileStore::open(cas.path()).unwrap(),
        ));
        let staging = Staging::open(root.path().to_owned(), total_size * 4, files.clone())
            .await
            .unwrap();
        let source = crate::jobs::SourceTarget {
            id: "detached-resumable-file".into(),
            version: "v7".into(),
            name: "resumable.bin".into(),
            directory: false,
            size: Some(total_size),
            public_metadata: Vec::new(),
        };
        let stage_name = format!("{}.part", uuid::Uuid::now_v7());

        // Write 2 full blocks + an incomplete 5_000-byte tail across irregular chunk splits,
        // flush verified blocks, then drop without finish() to simulate a mid-file interruption.
        let interrupted_bytes = block * 2 + 5_000;
        {
            let mut writer = DetachedStageWriter::open(
                staging.dir(),
                &stage_name,
                &source.key(),
                &source.version,
                Some(total_size),
                0,
            )
            .unwrap();
            let mut pos = 0;
            for step in [17_000, block + 3_333, block - 12_000, interrupted_bytes] {
                let end = (pos + step).min(interrupted_bytes);
                if pos < end {
                    writer.write_chunk(&payload[pos..end]).unwrap();
                    pos = end;
                }
            }
            assert_eq!(writer.written(), interrupted_bytes as u64);
            assert_eq!(writer.verified_resume_offset(), (block * 2) as u64);
            writer.sync_checkpoint().unwrap();
        }

        // Staging::recover must validate the exact `.part` + `.chunks` format and
        // report the exact 2-block boundary (discarding the unverified 5_000-byte tail).
        let recovered = staging
            .recover(
                &stage_name,
                &source,
                total_size * 2,
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .expect("interrupted detached stage must recover verified blocks");
        assert_eq!(recovered.bytes, (block * 2) as u64);
        let resume_from = recovered.bytes;
        drop(recovered);

        // Wrong target_key, wrong source_version, or unaligned offset must fail closed.
        assert!(matches!(
            DetachedStageWriter::open(
                staging.dir(),
                &stage_name,
                "wrong-key",
                &source.version,
                Some(total_size),
                resume_from,
            ),
            Err(Error::SourceChanged)
        ));
        assert!(matches!(
            DetachedStageWriter::open(
                staging.dir(),
                &stage_name,
                &source.key(),
                "wrong-version",
                Some(total_size),
                resume_from,
            ),
            Err(Error::SourceChanged)
        ));
        assert!(matches!(
            DetachedStageWriter::open(
                staging.dir(),
                &stage_name,
                &source.key(),
                &source.version,
                Some(total_size),
                resume_from + 1,
            ),
            Err(Error::Invalid(_))
        ));

        // Resume at exact verified block boundary and finish the remaining bytes.
        let mut resumed = DetachedStageWriter::open(
            staging.dir(),
            &stage_name,
            &source.key(),
            &source.version,
            Some(total_size),
            resume_from,
        )
        .unwrap();
        assert_eq!(resumed.written(), resume_from);
        resumed
            .write_chunk(&payload[resume_from as usize..])
            .unwrap();
        let staged = resumed.finish().unwrap();
        assert_eq!(staged.path, staging.dir().join(&stage_name));
        assert_eq!(staged.size, total_size);
        assert_eq!(staged.sha256, expected_sha256);
        assert_eq!(staged.blake3, expected_blake3);
        assert_eq!(fs::read(&staged.path).unwrap(), payload);

        // Zero-byte file works cleanly too.
        let empty_name = format!("{}.part", uuid::Uuid::now_v7());
        let empty_writer = DetachedStageWriter::open(
            staging.dir(),
            &empty_name,
            &blake3::hash(b"empty").to_hex(),
            "v1",
            Some(0),
            0,
        )
        .unwrap();
        let empty_staged = empty_writer.finish().unwrap();
        assert_eq!(empty_staged.size, 0);
        assert_eq!(
            empty_staged.sha256,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );

        staging.remove(&stage_name).await.unwrap();
        staging.remove(&empty_name).await.unwrap();
        staging.close();
        files.close().await.unwrap();
    }
}
