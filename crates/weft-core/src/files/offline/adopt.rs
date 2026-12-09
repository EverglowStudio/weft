use super::{check_manifest_read_only, write_manifest_from_object};
use crate::files::{
    FileError, FileResult, FileStore, Manifest, check_cancelled, disk::check_source,
    layout::ensure_directory,
};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use uniffi_core::async_runtime::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Adoption {
    Linked,
    Reused,
}

impl FileStore {
    /// Adopt one immutable source on the destination volume. The caller owns the
    /// source name during this call and excludes writes to its inode for as long
    /// as either store retains it. A new CAS object shares that inode permanently.
    /// An existing object keeps its own inode after complete verification.
    /// Retry with the same hash after cancellation or a crash.
    pub fn adopt_immutable_object(
        &self,
        source: &Path,
        expected: &Manifest,
        stop: &CancellationToken,
    ) -> FileResult<Adoption> {
        self.adopt_immutable(source, expected, stop, true)
    }

    /// Same publication as offline adoption, under the node's background admission.
    pub fn adopt_in_maintenance(
        &self,
        source: &Path,
        expected: &Manifest,
        stop: &CancellationToken,
    ) -> FileResult<Adoption> {
        self.adopt_immutable(source, expected, stop, false)
    }

    fn adopt_immutable(
        &self,
        source: &Path,
        expected: &Manifest,
        stop: &CancellationToken,
        foreground: bool,
    ) -> FileResult<Adoption> {
        expected.validate()?;
        check_cancelled(stop)?;
        let _use = if foreground {
            self.acquire_use()?
        } else {
            self.acquire_maintenance_use()?
        };
        let _writer = self.object_writer(&expected.hash, Some(stop))?;
        let mut input = OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
            .open(source)?;
        let before = input.metadata()?;
        if !before.is_file() || before.len() != expected.size {
            return Err(FileError::Integrity("adoption source type or size"));
        }
        let destination = self.object_path(&expected.hash)?;
        let directory = self.publication_directory(&destination)?;
        if before.dev() != directory.metadata()?.dev() {
            return Err(io::Error::from_raw_os_error(nix::libc::EXDEV).into());
        }
        let scratch = Scratch::open(&self.root, &expected.hash, source)?;
        let mut existing = match File::open(&destination) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if existing.is_none() {
            // Pin the source under an owned name before verification. Publication
            // then links exactly this inode even if the old name is later replaced.
            fs::hard_link(source, &scratch.object)?;
            check_source(&scratch.object, &input, &input.metadata()?)?;
        }
        let pinned = input.metadata()?;
        let mut table = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&scratch.manifest)?;
        write_manifest_from_object(&mut input, &mut table, expected, stop)?;
        check_source(source, &input, &pinned)?;
        if let Some(file) = &mut existing {
            let existing_meta = file.metadata()?;
            if (existing_meta.dev(), existing_meta.ino()) == (pinned.dev(), pinned.ino()) {
                // `write_manifest_from_object` already hashed and verified this exact inode.
                check_source(&destination, file, &pinned)?;
            } else {
                // Reject a corrupt pre-existing object before installing a missing table.
                check_manifest_read_only(file, &mut table, expected, stop)?;
                check_source(&destination, file, &file.metadata()?)?;
            }
            file.sync_all()?;
        } else {
            input.sync_all()?;
        }
        self.publish_manifest(&scratch.manifest, expected, stop)?;
        if existing.is_some() {
            directory.sync_all()?;
            return Ok(Adoption::Reused);
        }
        let published = self.publish_object(&scratch.object, expected, stop)?;
        let final_inode = fs::symlink_metadata(published)?;
        if (final_inode.dev(), final_inode.ino()) != (pinned.dev(), pinned.ino()) {
            return Err(FileError::Integrity("adoption inode mismatch"));
        }
        Ok(Adoption::Linked)
    }
}

// These two scratch names belong exclusively to the per-hash writer. Reclaim
// them on retry, including a hard link left by a process killed before Drop.
struct Scratch {
    object: PathBuf,
    manifest: PathBuf,
}

impl Scratch {
    fn open(root: &Path, hash: &str, source: &Path) -> FileResult<Self> {
        let staging = root.join("staging");
        ensure_directory(&staging)?;
        let object = staging.join(format!("adopt-{hash}.object"));
        let manifest = staging.join(format!("adopt-{hash}.manifest"));
        let source = fs::canonicalize(source)?;
        if source == object || source == manifest {
            return Err(FileError::Invalid("adoption source is its own scratch"));
        }
        for path in [&object, &manifest] {
            match fs::remove_file(path) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                result => result?,
            }
        }
        Ok(Self { object, manifest })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.object);
        let _ = fs::remove_file(&self.manifest);
    }
}
