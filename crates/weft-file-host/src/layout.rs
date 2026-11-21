use crate::{Error, Result};
use std::{
    fs::{self, DirBuilder, OpenOptions},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

/// One host owns this private root. Closing never removes the database, CAS or lock identity.
pub(crate) struct Layout {
    pub root: PathBuf,
    lease: weft_host::RootLease,
}
impl Layout {
    pub fn open(path: &Path, initialize: bool, local_cas: bool) -> Result<Self> {
        let lease = weft_host::RootLease::open(path, initialize)?;
        let layout = Self {
            root: lease.root.clone(),
            lease,
        };
        for name in ["cas", "staging", "logs"] {
            if name == "cas" && !local_cas {
                continue;
            }
            let path = layout.root.join(name);
            if initialize {
                DirBuilder::new().mode(0o700).create(&path)?;
            }
            weft_host::private_directory(&path)?;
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
        self.lease.release();
    }
    pub fn mount_paths(&self, initialize: bool) -> Result<(PathBuf, PathBuf)> {
        let cache = self.root.join("mount-cache");
        let dirty = self.root.join("mount-dirty");
        for (path, marker) in [(&cache, "format"), (&dirty, "owner.json")] {
            if initialize {
                DirBuilder::new().mode(0o700).create(path)?;
            }
            weft_host::private_directory(path)?;
            if !initialize && !fs::symlink_metadata(path.join(marker))?.is_file() {
                return Err(Error::Invalid("existing mount storage required"));
            }
        }
        Ok((cache, dirty))
    }
    pub fn bind(&self, name: &str) -> Result<tokio::net::UnixListener> {
        Ok(self.lease.bind(name)?)
    }
}
