use super::{
    FileError, FileResult, Manifest, disk::verify_file, layout::sharded_path,
    manifest::ManifestFile,
};
use std::{fs, fs::File, path::Path};
use uniffi_core::async_runtime::CancellationToken;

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
