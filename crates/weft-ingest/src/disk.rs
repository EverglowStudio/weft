use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{sync::mpsc, task::JoinHandle};
use weft_core::{
    diagnostics::file_io::{self, Phase, WaitReason},
    files::{FileError, OwnedFile},
    managed_files::{ManagedFileError, ManagedFiles},
};
use weft_plugin_sdk::CancellationToken;

const MAX_STAGE_FILES: usize = crate::jobs::MAX_JOBS as usize * 2;

/// One directory per node/runtime. Only import scratch files are reclaimed;
/// CAS objects and upload/dirty data are outside this directory and untouched.
pub(crate) struct Staging {
    root: PathBuf,
    pub worker_id: String,
    lock: Mutex<Option<File>>,
    limit: u64,
    reservations: Mutex<BTreeMap<String, u64>>,
    files: Arc<ManagedFiles>,
}

pub(crate) struct Writer {
    send: mpsc::Sender<Vec<u8>>,
    done: JoinHandle<Result<Verified>>,
}

pub(crate) struct Verified {
    pub hash: String,
    pub size: u64,
    pub owned: Option<OwnedFile>,
}

impl Staging {
    pub async fn open(root: PathBuf, limit: u64, files: Arc<ManagedFiles>) -> Result<Arc<Self>> {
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
            match lock.try_lock() {
                Ok(()) => {}
                Err(fs::TryLockError::WouldBlock) => {
                    return Err(Error::Invalid("staging directory already owned"));
                }
                Err(fs::TryLockError::Error(error)) => return Err(error.into()),
            }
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
            let mut reservations = BTreeMap::new();
            // Bounded by file count even when an interrupted process left
            // unpublished files. No file's bytes are read into this catalog.
            for entry in fs::read_dir(&root)? {
                let entry = entry?;
                if entry.file_name() == "writer.lock" || entry.file_name() == "owner-id" {
                    continue;
                }
                let name = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| Error::Invalid("unknown staging entry"))?;
                validate_name(&name)?;
                regular_or_missing(&entry.path())?;
                if reservations.len() == MAX_STAGE_FILES {
                    return Err(Error::Capacity);
                }
                reservations.insert(name, entry.metadata()?.len());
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
            match fs::remove_file(path) {
                Ok(()) => File::open(&staging.root)?.sync_all()?,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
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
        let growth = bytes.checked_sub(old).ok_or(Error::Capacity)?;
        let total = reservations
            .values()
            .try_fold(growth, |sum, size| sum.checked_add(*size));
        if total.is_none_or(|sum| sum > self.limit) {
            return Err(Error::Capacity);
        }
        reservations.insert(name.into(), bytes);
        Ok(())
    }

    pub fn writer(
        self: &Arc<Self>,
        name: &str,
        size: Option<u64>,
        stop: CancellationToken,
    ) -> Result<Writer> {
        let path = self.path(name)?;
        self.reserve(name, size.unwrap_or(0), true)?;
        let staging = self.clone();
        let name = name.to_owned();
        let (send, mut receive) = mpsc::channel::<Vec<u8>>(1);
        let observation = file_io::phase(Phase::StageWrite, WaitReason::BlockingIo);
        let done = tokio::task::spawn_blocking(move || {
            observation.observe_sync(|| {
                let mut file = match size {
                    Some(size) => Output::Known(
                        staging
                            .files
                            .create_owned_file(&path, size)
                            .map_err(staging_error)?,
                    ),
                    None => Output::Streaming {
                        file: OpenOptions::new()
                            .write(true)
                            .create_new(true)
                            .open(&path)?,
                        hash: blake3::Hasher::new(),
                    },
                };
                let disk_stop = weft_core::CancellationToken::new();
                let mut written = 0_u64;
                file_io::current().waiting(WaitReason::WriterInput);
                while let Some(bytes) = receive.blocking_recv() {
                    file_io::current().waiting(WaitReason::BlockingIo);
                    if stop.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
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
                            .write(&bytes, &disk_stop)
                            .map_err(|error| staging_error(error.into()))?,
                        Output::Streaming { file, hash } => {
                            staging.reserve(&name, end, false)?;
                            file.write_all(&bytes)?;
                            hash.update(&bytes);
                        }
                    }
                    written = end;
                    file_io::current().waiting(WaitReason::WriterInput);
                }
                if stop.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if size.is_some_and(|size| written != size) {
                    return Err(Error::SourceChanged);
                }
                file_io::current().waiting(WaitReason::BlockingIo);
                let (hash, owned) = match file {
                    Output::Known(file) => {
                        let owned = file
                            .finish(&disk_stop)
                            .map_err(|error| staging_error(error.into()))?;
                        (owned.manifest().hash.clone(), Some(owned))
                    }
                    Output::Streaming { file, hash } => {
                        file.sync_all()?;
                        File::open(&staging.root)?.sync_all()?;
                        (hash.finalize().to_hex().to_string(), None)
                    }
                };
                Ok(Verified {
                    hash,
                    size: written,
                    owned,
                })
            })
        });
        Ok(Writer { send, done })
    }
}

// An unannounced length streams to durable scratch. Its EOF establishes the
// size and digest for the SQL intent before the ordinary CAS import seals it.
#[expect(
    clippy::large_enum_variant,
    reason = "one writer lives on its blocking worker stack"
)]
enum Output {
    Known(weft_core::files::OwnedFileWriter),
    Streaming { file: File, hash: blake3::Hasher },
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
        let observed = file_io::current();
        observed.waiting(WaitReason::WriterCapacity);
        let result = self
            .send
            .send(bytes)
            .await
            .map_err(|_| Error::Invalid("staging worker ended"));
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
            .writer(&name, Some(8), CancellationToken::new())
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
}
