#![forbid(unsafe_code)]

#[cfg(unix)]
mod adopt;
#[cfg(unix)]
pub use adopt::Adoption;

use super::{
    FileError, FileResult, Manifest, disk::verify_file, layout::sharded_path,
    manifest::ManifestFile,
};
use std::{fs, fs::File, path::Path};
use uniffi_core::async_runtime::CancellationToken;

#[cfg(unix)]
use super::{
    check_cancelled,
    disk::{copy_source, same_source},
    manifest::write_header,
};
#[cfg(unix)]
use std::{
    io::{self, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
};

/// Generate a current WEFTFL02 manifest without copying or modifying the object.
///
/// The caller must exclude object writers and own a private, unpublished candidate.
/// The object must be an O_RDONLY regular file. The candidate must be an empty
/// O_RDWR regular file, without O_APPEND, on a different (device, inode). These
/// conditions are checked before candidate writes. Descriptors are borrowed:
/// this does not open, duplicate, close, fsync, publish or remove any file.
///
/// Both descriptors are positioned at zero before scanning. Success leaves the
/// object at EOF and the candidate at zero. On error offsets are unspecified and
/// the candidate may contain partial bytes: it MUST NOT be published, even if a
/// header is present. Its owner must discard it or truncate/recreate it for retry.
/// The header is written only after the chunk/whole hash and source metadata checks.
///
/// Cancellation is checked at chunk boundaries and before completion; it cannot
/// interrupt an in-flight filesystem syscall. Run on a blocking worker that owns
/// both Files, signal cancellation explicitly, and await it before cleanup. Dropping
/// a worker observer does not stop synchronous I/O or transfer cleanup ownership.
/// Source atime can be changed by the filesystem's read policy.
#[cfg(unix)]
pub fn write_manifest_from_object(
    object: &mut File,
    candidate: &mut File,
    expected: &Manifest,
    cancel: &CancellationToken,
) -> FileResult<()> {
    write_manifest_with_progress(object, candidate, expected, cancel, |_, _| {})
}

#[cfg(unix)]
fn write_manifest_with_progress(
    object: &mut File,
    candidate: &mut File,
    expected: &Manifest,
    cancel: &CancellationToken,
    progress: impl FnMut(u64, u64),
) -> FileResult<()> {
    use nix::fcntl::OFlag;

    check_cancelled(cancel)?;
    expected.validate()?;
    let before = regular_descriptor(object)?;
    let output = regular_descriptor(candidate)?;
    let source_flags = descriptor_flags(object)?;
    let output_flags = descriptor_flags(candidate)?;
    if source_flags & OFlag::O_ACCMODE != OFlag::O_RDONLY
        || output_flags & OFlag::O_ACCMODE != OFlag::O_RDWR
        || output_flags.contains(OFlag::O_APPEND)
        || output.len() != 0
        || (before.dev(), before.ino()) == (output.dev(), output.ino())
    {
        return Err(FileError::Invalid(
            "independent read-only object and empty read-write candidate required",
        ));
    }
    if before.len() != expected.size {
        return Err(FileError::Integrity("object size"));
    }
    object.seek(SeekFrom::Start(0))?;
    candidate.seek(SeekFrom::Start(0))?;
    let summary = copy_source(
        object,
        &mut io::sink(),
        candidate,
        expected.size,
        cancel,
        progress,
    )?;
    if summary != *expected {
        return Err(FileError::Integrity("object identity"));
    }
    if !same_input(&before, &object.metadata()?)? {
        return Err(FileError::Integrity(
            "object changed during manifest generation",
        ));
    }
    check_cancelled(cancel)?;
    write_header(candidate, &summary)?;
    candidate.seek(SeekFrom::Start(0))?;
    check_cancelled(cancel)
}

/// Verify a borrowed object and current manifest, including every chunk and whole hash.
///
/// Both descriptors must be readable regular files. They are borrowed without
/// duplicate handles, writes, fsync or publication; the caller keeps ownership
/// and excludes writers for the entire call. Input cursors are reset to zero.
/// Success leaves the object at EOF and the manifest at zero; error offsets are
/// unspecified. Cancellation/worker ownership and source atime follow
/// [`write_manifest_from_object`]. This does not confer publication or Ready state.
#[cfg(unix)]
pub fn check_manifest_read_only(
    object: &mut File,
    manifest: &mut File,
    expected: &Manifest,
    cancel: &CancellationToken,
) -> FileResult<()> {
    use nix::fcntl::OFlag;

    check_cancelled(cancel)?;
    expected.validate()?;
    let before_object = regular_descriptor(object)?;
    let before_manifest = regular_descriptor(manifest)?;
    for file in [&*object, &*manifest] {
        let mode = descriptor_flags(file)? & OFlag::O_ACCMODE;
        if mode != OFlag::O_RDONLY && mode != OFlag::O_RDWR {
            return Err(FileError::Invalid("readable object and manifest required"));
        }
    }
    {
        let mut table = ManifestFile::from_file(&mut *manifest, &expected.hash)?;
        if table.summary != *expected {
            return Err(FileError::Integrity("manifest reference identity"));
        }
        verify_file(object, &mut table, cancel)?;
    }
    if !same_input(&before_object, &object.metadata()?)?
        || !same_input(&before_manifest, &manifest.metadata()?)?
    {
        return Err(FileError::Integrity(
            "object or manifest changed during verification",
        ));
    }
    manifest.seek(SeekFrom::Start(0))?;
    check_cancelled(cancel)
}

#[cfg(unix)]
fn regular_descriptor(file: &File) -> FileResult<fs::Metadata> {
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(FileError::Invalid("regular file descriptor required"));
    }
    Ok(metadata)
}

#[cfg(unix)]
fn descriptor_flags(file: &File) -> FileResult<nix::fcntl::OFlag> {
    use nix::fcntl::{FcntlArg, OFlag, fcntl};
    Ok(OFlag::from_bits_truncate(
        fcntl(file, FcntlArg::F_GETFL).map_err(io::Error::from)?,
    ))
}

#[cfg(unix)]
fn same_input(before: &fs::Metadata, after: &fs::Metadata) -> FileResult<bool> {
    Ok(same_source(before, after)?
        && before.mode() == after.mode()
        && before.nlink() == after.nlink()
        && before.uid() == after.uid()
        && before.gid() == after.gid())
}

/// Verify one Ready reference against the current CAS layout without opening a writer.
/// The caller owns offline exclusion. This opens read-only descriptors, creates no paths,
/// takes no locks and performs no fsync. It does not audit unreferenced CAS objects.
/// Every persisted chunk hash and the whole-file hash are checked with a CHUNK_SIZE buffer.
/// Call on a native blocking worker; this synchronous full verification is not cancellable.
pub fn check_ready_read_only(root: &Path, hash: &str, size: u64) -> FileResult<()> {
    Manifest {
        hash: hash.to_owned(),
        size,
    }
    .validate()?;
    if !fs::symlink_metadata(root)?.is_dir() {
        return Err(FileError::Invalid("non-directory or symlink in file store"));
    }
    let mut table = ManifestFile::open(&sharded_path(root, "manifests", hash, "")?, hash)?;
    if table.summary.size != size {
        return Err(FileError::Integrity("Ready reference size"));
    }
    let mut file = File::open(sharded_path(root, "objects", hash, "")?)?;
    if !file.metadata()?.is_file() {
        return Err(FileError::Invalid("non-regular object"));
    }
    verify_file(&mut file, &mut table, &CancellationToken::new())
}

#[cfg(all(test, unix))]
mod tests;
