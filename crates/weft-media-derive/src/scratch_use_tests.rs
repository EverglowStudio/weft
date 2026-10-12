use super::*;
use weft_core::files::{FileError, Manifest};

fn fixture() -> (tempfile::TempDir, Scratch, FileStore, Manifest) {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let input = root.path().join("source");
    fs::write(&input, b"same CAS source, retained after scratch copy\n").unwrap();
    let manifest = store.import_file(&input).unwrap();
    let scratch = Scratch::open(
        &root.path().join("scratch"),
        &root.path().join("cas"),
        ToolPaths {
            ffmpeg: None,
            ffprobe: None,
            vips: None,
            vipsheader: None,
        },
    )
    .unwrap();
    let independent = FileStore::open(root.path().join("cas")).unwrap();
    (root, scratch, independent, manifest)
}

#[test]
#[ignore = "central queue: real temporary CAS and scratch lifecycle"]
fn copy_completion_keeps_cas_busy_until_worker_cleanup() {
    let (_root, scratch, store, manifest) = fixture();
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    let partial = scratch.root.join(format!("{}.partial", "a".repeat(64)));
    fs::create_dir(&partial).unwrap();
    let input = partial.join("input");
    let source = CasSource {
        hash: manifest.hash.clone(),
        size: manifest.size,
        version: manifest.hash.clone(),
    };
    scratch
        .copy_source(
            &source,
            &input,
            &Stop::standalone(std::time::Duration::from_secs(10)),
        )
        .unwrap();
    let copied = fs::read(&input).unwrap();
    assert_eq!(copied, b"same CAS source, retained after scratch copy\n");
    assert_eq!(blake3::hash(&copied).to_hex().as_str(), manifest.hash);
    // copy_source's reader has already closed; the actual Scratch worker still owns use.
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    scratch.clear_and_unlock().unwrap();
    assert!(!partial.exists());
    assert!(matches!(scratch.file_use(), Err(Error::Closed)));
    drop(store.try_release_exact(&manifest).unwrap());
    // No deletion was performed. Re-open and verify the original exact bytes.
    let mut reader = store.open_reader(&manifest.hash).unwrap();
    assert_eq!(
        reader.read_at(0, manifest.size).unwrap().as_ref(),
        copied.as_slice()
    );
    assert!(
        reader
            .read_at(manifest.size, manifest.size)
            .unwrap()
            .is_empty()
    );
}

#[test]
#[ignore = "central queue: actual scratch failure must retain same-CAS use"]
fn cleanup_failure_keeps_guard_until_successful_cleanup() {
    let (_root, scratch, store, manifest) = fixture();
    let unexpected = scratch.root.join("unexpected-owned-fixture");
    fs::write(&unexpected, b"must not be swept").unwrap();
    assert!(scratch.clear_and_unlock().is_err());
    assert_eq!(fs::read(&unexpected).unwrap(), b"must not be swept");
    assert!(matches!(
        store.try_release_exact(&manifest),
        Err(FileError::Busy)
    ));
    fs::remove_file(unexpected).unwrap();
    scratch.clear_and_unlock().unwrap();
    scratch.clear_and_unlock().unwrap();
    drop(store.try_release_exact(&manifest).unwrap());
    assert_eq!(store.manifest(&manifest.hash).unwrap(), manifest);
}
