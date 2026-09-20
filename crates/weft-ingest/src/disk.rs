use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{sync::mpsc, task::JoinHandle};
use weft_plugin_sdk::CancellationToken;

const MAX_STAGE_FILES: usize = weft_storage::jobs::MAX_JOBS as usize * 2;

/// One directory per node/runtime. Only import scratch files are reclaimed;
/// CAS objects and upload/dirty data are outside this directory and untouched.
pub(crate) struct Staging {
    root: PathBuf,
    lock: Mutex<Option<File>>,
    limit: u64,
    reservations: Mutex<BTreeMap<String, u64>>,
}

pub(crate) struct Writer {
    send: mpsc::Sender<Vec<u8>>,
    done: JoinHandle<Result<Verified>>,
}

pub(crate) struct Verified {
    pub hash: String,
    pub size: u64,
}

impl Staging {
    pub async fn open(root: PathBuf, limit: u64) -> Result<Arc<Self>> {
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
            let mut reservations = BTreeMap::new();
            // Bounded by file count even when an interrupted process left
            // unpublished files. No file's bytes are read into this catalog.
            for entry in fs::read_dir(&root)? {
                let entry = entry?;
                if entry.file_name() == "writer.lock" {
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
                limit,
                reservations: Mutex::new(reservations),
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

    pub fn writer(
        self: &Arc<Self>,
        name: &str,
        size: u64,
        stop: CancellationToken,
    ) -> Result<Writer> {
        let path = self.path(name)?;
        {
            let mut reservations = self.reservations.lock().expect("staging reservations");
            let used = reservations
                .values()
                .try_fold(0_u64, |sum, value| sum.checked_add(*value))
                .ok_or(Error::Capacity)?;
            if reservations.contains_key(name)
                || reservations.len() == MAX_STAGE_FILES
                || used.checked_add(size).is_none_or(|sum| sum > self.limit)
            {
                return Err(Error::Capacity);
            }
            reservations.insert(name.to_owned(), size);
        }
        let staging = self.clone();
        let (send, mut receive) = mpsc::channel::<Vec<u8>>(1);
        let done = tokio::task::spawn_blocking(move || {
            let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
            let mut hash = blake3::Hasher::new();
            let mut written = 0_u64;
            while let Some(bytes) = receive.blocking_recv() {
                if stop.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if bytes.len() > weft_plugin_sdk::MAX_CHUNK_BYTES
                    || written
                        .checked_add(bytes.len() as u64)
                        .is_none_or(|end| end > size)
                {
                    return Err(Error::SourceChanged);
                }
                file.write_all(&bytes)?;
                hash.update(&bytes);
                written += bytes.len() as u64;
            }
            if stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if written != size {
                return Err(Error::SourceChanged);
            }
            file.sync_all()?;
            File::open(&staging.root)?.sync_all()?;
            Ok(Verified {
                hash: hash.finalize().to_hex().to_string(),
                size: written,
            })
        });
        Ok(Writer { send, done })
    }
}

impl Writer {
    pub async fn write(&self, bytes: Vec<u8>) -> Result<()> {
        self.send
            .send(bytes)
            .await
            .map_err(|_| Error::Invalid("staging worker ended"))
    }

    /// Always awaited, also after stream/DB/cancellation errors. Closing the
    /// one-frame channel ends the blocking writer; its I/O is never detached.
    pub async fn finish(self) -> Result<Verified> {
        drop(self.send);
        self.done.await?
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
        let staging = Staging::open(root.path().to_owned(), 1024).await.unwrap();
        let name = format!("{}.part", uuid::Uuid::new_v4());
        // A deterministic real filesystem failure without exhausting the host
        // disk or relying on permission denial when the test runs as root.
        std::fs::create_dir(staging.path(&name).unwrap()).unwrap();
        let writer = staging.writer(&name, 8, CancellationToken::new()).unwrap();
        assert!(matches!(writer.finish().await, Err(Error::Io(_))));
        std::fs::remove_dir(staging.path(&name).unwrap()).unwrap();
        staging.remove(&name).await.unwrap();
        staging.close();
        Staging::open(root.path().to_owned(), 1024)
            .await
            .unwrap()
            .close();
    }
}
