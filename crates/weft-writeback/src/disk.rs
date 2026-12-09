use crate::{
    Error, Result,
    types::{FORMAT, MAX_WRITE_BYTES, Mutation, uuid},
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
};
use weft_core::files::FileLock;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Owner {
    format: u32,
    root_id: String,
    node: String,
}

/// Owns only this dirty root. It never scans or deletes CAS/cache directories.
/// The lock remains held until the worker has drained all accepted operations.
pub(crate) struct Disk {
    root: PathBuf,
    pub root_id: String,
    _lock: FileLock,
    #[cfg(test)]
    sync_faults: crate::fault::Faults,
}

impl Disk {
    pub fn open(
        path: &Path,
        node: &str,
        #[cfg(test)] sync_faults: crate::fault::Faults,
    ) -> Result<Self> {
        if path.exists() {
            if fs::symlink_metadata(path)?.file_type().is_symlink() || !path.is_dir() {
                return Err(Error::Invalid("dirty root is not a real directory"));
            }
        } else {
            fs::create_dir(path)?;
        }
        let root = fs::canonicalize(path)?;
        // An earlier creation can leave a visible root after parent sync fails.
        // Existence does not establish that directory entry's durability.
        #[cfg(test)]
        sync_faults.before_sync(crate::fault::Fault::RootParentSync)?;
        sync_parent(&root)?;
        let owner_path = root.join("owner.json");
        let lock_path = root.join("writer.lock");
        // Reject a plainly foreign directory before adding even a lock file.
        // The same check is repeated under the lock before creating ownership.
        if !owner_path.exists() {
            for entry in fs::read_dir(&root)? {
                if entry?.file_name() != "writer.lock" {
                    return Err(Error::Invalid("unmarked dirty directory is not empty"));
                }
            }
        }
        regular_or_missing(&lock_path)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        let lock = match FileLock::try_exclusive(lock) {
            Ok(lock) => lock,
            Err(fs::TryLockError::WouldBlock) => return Err(Error::Busy),
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        };
        let (owner, owner_file): (Owner, File) = if owner_path.exists() {
            regular_or_missing(&owner_path)?;
            let mut bytes = Vec::new();
            let mut file = File::open(&owner_path)?;
            (&mut file).take(1025).read_to_end(&mut bytes)?;
            if bytes.len() > 1024 {
                return Err(Error::Schema);
            }
            (
                serde_json::from_slice(&bytes).map_err(|_| Error::Schema)?,
                file,
            )
        } else {
            for entry in fs::read_dir(&root)? {
                if entry?.file_name() != "writer.lock" {
                    return Err(Error::Invalid("unmarked dirty directory is not empty"));
                }
            }
            let owner = Owner {
                format: FORMAT,
                root_id: uuid::Uuid::now_v7().to_string(),
                node: node.to_owned(),
            };
            let mut file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&owner_path)?;
            file.write_all(&serde_json::to_vec(&owner).map_err(|_| Error::Schema)?)?;
            (owner, file)
        };
        uuid(&owner.root_id)?;
        if owner.format != FORMAT || owner.node != node {
            return Err(Error::Schema);
        }
        // Valid JSON can also survive a failed file/directory sync. Reestablish
        // both barriers under the root lock before admitting the SQL journal.
        #[cfg(test)]
        sync_faults.before_sync(crate::fault::Fault::OwnerFileSync)?;
        owner_file.sync_all()?;
        #[cfg(test)]
        sync_faults.before_sync(crate::fault::Fault::OwnerDirectorySync)?;
        File::open(&root)?.sync_all()?;
        Ok(Self {
            root,
            root_id: owner.root_id,
            _lock: lock,
            #[cfg(test)]
            sync_faults,
        })
    }

    pub fn work_path(&self, session: &str) -> Result<PathBuf> {
        uuid(session)?;
        Ok(self.root.join(format!("{session}.work")))
    }

    pub fn has_payloads(&self) -> Result<bool> {
        for entry in fs::read_dir(&self.root)? {
            let name = entry?.file_name();
            if name != "owner.json" && name != "writer.lock" {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn redo_path(&self, session: &str, operation: &str) -> Result<PathBuf> {
        uuid(session)?;
        uuid(operation)?;
        Ok(self.root.join(format!("{session}.{operation}.redo")))
    }

    pub fn create_work(&self, session: &str) -> Result<File> {
        let path = self.work_path(session)?;
        regular_or_missing(&path)?;
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        self.sync_initializing(&file)?;
        Ok(file)
    }

    /// An Initializing file may be visible after any earlier sync failed.
    /// Recovery and hydration both require these barriers; only hydration can
    /// subsequently commit Dirty and allow a write/truncate acknowledgement.
    pub fn sync_initializing(&self, file: &File) -> Result<()> {
        #[cfg(test)]
        self.sync_faults
            .before_sync(crate::fault::Fault::InitializingFileSync)?;
        file.sync_all()?;
        #[cfg(test)]
        self.sync_faults
            .before_sync(crate::fault::Fault::InitializingDirectorySync)?;
        self.sync()
    }

    pub fn open_work(&self, session: &str) -> Result<File> {
        let path = self.work_path(session)?;
        regular_or_missing(&path)?;
        Ok(OpenOptions::new().read(true).write(true).open(path)?)
    }

    pub fn stage_redo(&self, session: &str, operation: &str, bytes: &[u8]) -> Result<()> {
        if bytes.len() > MAX_WRITE_BYTES {
            return Err(Error::Capacity);
        }
        let path = self.redo_path(session, operation)?;
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        self.sync()
    }

    /// A Preparing record has not touched the work file. Recovery may abort it
    /// when its redo payload is missing or incomplete. Ready records may not.
    pub fn redo_complete(
        &self,
        session: &str,
        operation: &str,
        mutation: &Mutation,
    ) -> Result<bool> {
        match mutation {
            Mutation::Truncate { .. } => Ok(true),
            Mutation::Write { bytes, hash, .. } => {
                let path = self.redo_path(session, operation)?;
                regular_or_missing(&path)?;
                let mut file = match File::open(path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                    Err(error) => return Err(error.into()),
                };
                if *bytes as usize > MAX_WRITE_BYTES || file.metadata()?.len() != u64::from(*bytes)
                {
                    return Ok(false);
                }
                let mut buffer = vec![0; *bytes as usize];
                file.read_exact(&mut buffer)?;
                if blake3::hash(&buffer).to_hex().as_str() != hash {
                    return Ok(false);
                }
                file.sync_all()?;
                self.sync()?;
                Ok(true)
            }
        }
    }

    /// Reapplying the same journaled write/truncate is idempotent. The caller
    /// persists Ready before this method, and Applied only after it succeeds.
    pub fn apply(&self, session: &str, operation: &str, mutation: &Mutation) -> Result<()> {
        let file = self.open_work(session)?;
        match mutation {
            Mutation::Write {
                offset,
                bytes,
                hash,
            } => {
                if *bytes as usize > MAX_WRITE_BYTES {
                    return Err(Error::Schema);
                }
                let path = self.redo_path(session, operation)?;
                regular_or_missing(&path)?;
                let mut input = File::open(path)?;
                if input.metadata()?.len() != u64::from(*bytes) {
                    return Err(Error::Schema);
                }
                let mut buffer = vec![0; *bytes as usize];
                input.read_exact(&mut buffer)?;
                if blake3::hash(&buffer).to_hex().as_str() != hash {
                    return Err(Error::Schema);
                }
                file.write_all_at(&buffer, *offset)?;
            }
            Mutation::Truncate { size } => file.set_len(*size)?,
        }
        file.sync_all()?;
        Ok(())
    }

    pub fn read(
        &self,
        session: &str,
        size: u64,
        start: u64,
        length: usize,
    ) -> Result<bytes::Bytes> {
        if length > MAX_WRITE_BYTES {
            return Err(Error::Invalid("dirty read bounds"));
        }
        let count = size.saturating_sub(start).min(length as u64) as usize;
        let mut buffer = vec![0; count];
        self.open_work(session)?.read_exact_at(&mut buffer, start)?;
        Ok(bytes::Bytes::from(buffer))
    }

    pub fn remove_redo(&self, session: &str, operation: &str) -> Result<()> {
        self.remove(&self.redo_path(session, operation)?)
    }

    pub fn remove_work(&self, session: &str) -> Result<()> {
        self.remove(&self.work_path(session)?)
    }

    fn remove(&self, path: &Path) -> Result<()> {
        regular_or_missing(path)?;
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.sync()
    }

    pub fn sync(&self) -> Result<()> {
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

fn regular_or_missing(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => Ok(()),
        Ok(_) => Err(Error::Invalid("dirty entry is not a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn sync_parent(path: &Path) -> Result<()> {
    File::open(
        path.parent()
            .ok_or(Error::Invalid("dirty root has no parent"))?,
    )?
    .sync_all()?;
    Ok(())
}
