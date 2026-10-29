use crate::{Error, Result};
use rustix::fs::{self, AtFlags, FileType, Mode, OFlags, RenameFlags};
use std::{fs::File, path::Path, sync::Arc};
use weft_mount_catalog::{EntryKind, FileId, MAX_DEPTH, MAX_NAME_BYTES};

const DIRECTORY_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const MAX_LINK_BYTES: usize = MAX_DEPTH * 3;

#[derive(Clone, Debug)]
pub(crate) struct Component {
    pub name: String,
    pub file_id: FileId,
}

struct Root {
    directory: Arc<File>,
    identity: fs::Stat,
}

/// A descriptor anchored to an explicitly registered mounted session. Opening a
/// regular directory here is useful for low-level syscall contracts only; it
/// does not establish that an FSKit session exists or that a callback committed.
#[derive(Clone)]
pub(crate) struct Native(Arc<Root>);

#[derive(Clone)]
pub(crate) struct Directory {
    root: Arc<Root>,
    file: Arc<File>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Observed {
    pub file_id: FileId,
    pub kind: EntryKind,
    pub size: u64,
    pub link_target: Option<String>,
}

impl Native {
    pub(crate) fn open(path: &Path, expected_root: FileId) -> Result<Self> {
        let directory = Arc::new(File::from(fs::open(path, DIRECTORY_FLAGS, Mode::empty())?));
        let identity = fs::fstat(&*directory)?;
        if identity.st_ino != expected_root.0
            || FileType::from_raw_mode(identity.st_mode) != FileType::Directory
        {
            return Err(Error::ReconciliationRequired);
        }
        Ok(Self(Arc::new(Root {
            directory,
            identity,
        })))
    }

    /// Resolve only catalog-provided directory components. Open-at descriptors
    /// avoid following a replaced path outside the mount during later syscalls.
    pub(crate) fn directory(&self, components: &[Component]) -> Result<Directory> {
        if components.len() >= MAX_DEPTH {
            return Err(Error::Invalid(
                "directory ancestry exceeds the catalog bound",
            ));
        }
        let mut directory = self.0.directory.clone();
        for component in components {
            name(&component.name)?;
            let next = File::from(fs::openat(
                &*directory,
                component.name.as_str(),
                DIRECTORY_FLAGS,
                Mode::empty(),
            )?);
            let stat = fs::fstat(&next)?;
            if stat.st_dev != self.0.identity.st_dev || stat.st_ino != component.file_id.0 {
                return Err(Error::ReconciliationRequired);
            }
            directory = Arc::new(next);
        }
        Ok(Directory {
            root: self.0.clone(),
            file: directory,
        })
    }
}

impl Directory {
    pub(crate) fn observe(&self, component: &str) -> Result<Option<Observed>> {
        name(component)?;
        let stat = match fs::statat(&*self.file, component, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if stat.st_dev != self.root.identity.st_dev {
            return Err(Error::ReconciliationRequired);
        }
        let (kind, link_target) = match FileType::from_raw_mode(stat.st_mode) {
            FileType::RegularFile => (EntryKind::File, None),
            FileType::Directory => (EntryKind::Directory, None),
            FileType::Symlink => {
                let mut buffer = [0; MAX_LINK_BYTES + 1];
                let length = fs::readlinkat_raw(&*self.file, component, &mut buffer[..])?;
                if length > MAX_LINK_BYTES {
                    return Err(Error::ReconciliationRequired);
                }
                let target = std::str::from_utf8(&buffer[..length])
                    .map_err(|_| Error::ReconciliationRequired)?;
                (
                    if weft_mount_catalog::generation_target(target).is_some() {
                        EntryKind::GenerationLink
                    } else {
                        EntryKind::CycleLink
                    },
                    Some(target.to_owned()),
                )
            }
            _ => return Err(Error::ReconciliationRequired),
        };
        Ok(Some(Observed {
            file_id: FileId(stat.st_ino),
            kind,
            size: u64::try_from(stat.st_size).map_err(|_| Error::ReconciliationRequired)?,
            link_target,
        }))
    }

    pub(crate) fn create(
        &self,
        component: &str,
        kind: EntryKind,
        link_target: Option<&str>,
    ) -> Result<()> {
        name(component)?;
        match kind {
            EntryKind::File => {
                if link_target.is_some() {
                    return Err(Error::Invalid("a regular file cannot have a link target"));
                }
                // Read-only open avoids `weft-writeback` write admission. No truncate, data
                // write, or fsync simulates a business content commit. The real
                // FSKit create result supplies this virtual file's attributes.
                let file = fs::openat(
                    &*self.file,
                    component,
                    OFlags::RDONLY
                        | OFlags::CREATE
                        | OFlags::EXCL
                        | OFlags::NOFOLLOW
                        | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o644),
                )?;
                drop(file);
            }
            EntryKind::Directory => {
                if link_target.is_some() {
                    return Err(Error::Invalid("a directory cannot have a link target"));
                }
                fs::mkdirat(&*self.file, component, Mode::from_raw_mode(0o755))?;
            }
            EntryKind::GenerationLink => {
                let target =
                    link_target.ok_or(Error::Invalid("a generation link needs a target"))?;
                if weft_mount_catalog::generation_target(target).is_none() {
                    return Err(Error::Invalid("invalid generation root component"));
                }
                // Preparation is checked by the catalog. Here verify the target
                // really is a directory on this mounted device before symlinkat.
                let root = self.observe(target)?.ok_or(Error::ReconciliationRequired)?;
                if root.kind != EntryKind::Directory {
                    return Err(Error::ReconciliationRequired);
                }
                fs::symlinkat(target, &*self.file, component)?;
            }
            EntryKind::CycleLink => {
                let target = link_target.ok_or(Error::Invalid("a cycle link needs a target"))?;
                if target.len() > MAX_LINK_BYTES
                    || (target != "." && !target.split('/').all(|part| part == ".."))
                {
                    return Err(Error::Invalid("invalid relative cycle link"));
                }
                fs::symlinkat(target, &*self.file, component)?;
            }
        }
        Ok(())
    }

    pub(crate) fn rename(
        &self,
        component: &str,
        destination: &Self,
        name_after: &str,
        replace: bool,
    ) -> Result<()> {
        name(component)?;
        name(name_after)?;
        if self.root.identity.st_dev != destination.root.identity.st_dev {
            return Err(Error::ReconciliationRequired);
        }
        if replace {
            fs::renameat(&*self.file, component, &*destination.file, name_after)?;
        } else {
            fs::renameat_with(
                &*self.file,
                component,
                &*destination.file,
                name_after,
                RenameFlags::NOREPLACE,
            )?;
        }
        Ok(())
    }

    pub(crate) fn remove(&self, component: &str, kind: EntryKind) -> Result<()> {
        name(component)?;
        fs::unlinkat(
            &*self.file,
            component,
            if kind == EntryKind::Directory {
                AtFlags::REMOVEDIR
            } else {
                AtFlags::empty()
            },
        )?;
        Ok(())
    }
}

fn name(value: &str) -> Result<()> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.len() > MAX_NAME_BYTES
        || value.contains(['/', '\0'])
    {
        return Err(Error::Invalid("expected a single bounded path component"));
    }
    Ok(())
}

pub(crate) async fn blocking<T, F>(work: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    tokio::task::spawn_blocking(work).await?
}

impl From<rustix::io::Errno> for Error {
    fn from(error: rustix::io::Errno) -> Self {
        Self::from(std::io::Error::from(error))
    }
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
