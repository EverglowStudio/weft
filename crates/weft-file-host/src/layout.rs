use crate::{Error, Result};
use std::{
    collections::BTreeSet,
    fs::{self, DirBuilder, File, OpenOptions},
    os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Mutex,
};

/// One host owns this private root. Closing never removes the database, CAS or lock identity.
pub(crate) struct Layout {
    pub root: PathBuf,
    lock: Mutex<Option<File>>,
    bound: Mutex<BTreeSet<String>>,
}
impl Layout {
    pub fn open(path: &Path, initialize: bool, local_cas: bool) -> Result<Self> {
        let root = std::path::absolute(path)?;
        if initialize {
            DirBuilder::new().mode(0o700).create(&root)?;
        }
        private_directory(&root)?;
        let lock_path = root.join("host.lock");
        match fs::symlink_metadata(&lock_path) {
            Ok(metadata) if !metadata.is_file() => {
                return Err(Error::Invalid("host lock is not a regular file"));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(lock_path)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err(Error::Invalid("data root already owned"));
            }
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        let layout = Self {
            root,
            lock: Mutex::new(Some(lock)),
            bound: Mutex::new(BTreeSet::new()),
        };
        for name in ["cas", "staging", "logs"] {
            if name == "cas" && !local_cas {
                continue;
            }
            let path = layout.root.join(name);
            if initialize {
                DirBuilder::new().mode(0o700).create(&path)?;
            }
            private_directory(&path)?;
        }
        let database = layout.root.join("library.sqlite");
        if initialize {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&database)?;
        } else {
            let metadata = fs::symlink_metadata(&database)?;
            if !metadata.is_file() || metadata.len() == 0 {
                return Err(Error::Invalid("existing database required"));
            }
        }
        Ok(layout)
    }
    pub fn database_url(&self) -> Result<String> {
        let url = url::Url::from_file_path(self.root.join("library.sqlite"))
            .map_err(|_| Error::Invalid("database path"))?;
        Ok(format!("sqlite://{}?mode=rw", url.path()))
    }
    pub fn release(&self) {
        self.lock.lock().expect("host lock").take();
    }
    pub fn mount_paths(&self, initialize: bool) -> Result<(PathBuf, PathBuf)> {
        let cache = self.root.join("mount-cache");
        let dirty = self.root.join("mount-dirty");
        for (path, marker) in [(&cache, "format"), (&dirty, "owner.json")] {
            if initialize {
                DirBuilder::new().mode(0o700).create(path)?;
            }
            private_directory(path)?;
            if !initialize && !fs::symlink_metadata(path.join(marker))?.is_file() {
                return Err(Error::Invalid("existing mount storage required"));
            }
        }
        Ok((cache, dirty))
    }
    pub fn bind(&self, name: &str) -> Result<tokio::net::UnixListener> {
        if name.is_empty()
            || name.len() > 32
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
        {
            return Err(Error::Invalid("socket filename"));
        }
        let mut bound = self.bound.lock().expect("bound sockets");
        if bound.contains(name) {
            return Err(Error::Invalid("socket already bound by this host"));
        }
        let path = self.root.join(name);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_socket() => fs::remove_file(&path)?,
            Ok(_) => return Err(Error::Invalid("socket path contains another file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let listener = tokio::net::UnixListener::bind(path)?;
        bound.insert(name.to_owned());
        Ok(listener)
    }
}

fn private_directory(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(Error::Invalid(
            "a private nonsymlink data directory is required",
        ));
    }
    Ok(())
}
