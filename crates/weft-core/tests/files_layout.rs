#![cfg(not(target_arch = "wasm32"))]

use std::{
    fs,
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};
use weft_core::{
    CancellationToken,
    files::{CHUNK_SIZE, FileError, FileStore, Manifest, Transfer, TransferPhase},
};

fn path(root: &Path, directory: &str, hash: &str) -> PathBuf {
    root.join(directory)
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash)
}

fn bytes() -> Vec<u8> {
    (0..CHUNK_SIZE * 2 + 31)
        .map(|index| (index % 251) as u8)
        .collect()
}

// Reproduce the documented offline table encoding without calling the online importer.
fn offline_table(bytes: &[u8], summary: &Manifest) -> Vec<u8> {
    let mut table = b"WEFTFL02".to_vec();
    table.extend_from_slice(summary.hash.as_bytes());
    table.extend_from_slice(&summary.size.to_le_bytes());
    table.extend_from_slice(&summary.chunk_count().to_le_bytes());
    for chunk in bytes.chunks(CHUNK_SIZE) {
        table.extend_from_slice(blake3::hash(chunk).as_bytes());
    }
    table
}

fn summary(bytes: &[u8]) -> Manifest {
    Manifest {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
    }
}

#[test]
fn only_canonical_shards_are_read_and_legacy_files_are_never_touched() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("cas");
    fs::create_dir(&root).unwrap();
    let bytes = bytes();
    let expected = summary(&bytes);
    let table = offline_table(&bytes, &expected);
    let legacy_blob = root.join(format!("{}.blob", expected.hash));
    let legacy_table = root.join(format!("{}.manifest", expected.hash));
    let legacy_partial = root.join(format!("{}.part", expected.hash));
    fs::write(&legacy_blob, &bytes).unwrap();
    fs::write(&legacy_table, &table).unwrap();
    fs::write(&legacy_partial, b"unrelated old progress").unwrap();
    let store = FileStore::open(&root).unwrap();
    assert!(store.manifest(&expected.hash).is_err());
    assert!(store.open_reader(&expected.hash).is_err());
    assert!(store.ready_path(&expected.hash).is_err());

    let source = directory.path().join("source");
    fs::write(&source, &bytes).unwrap();
    assert_eq!(store.import_file(&source).unwrap(), expected);
    let object = path(&root, "objects", &expected.hash);
    let manifest = path(&root, "manifests", &expected.hash);
    assert_eq!(
        store.ready_path(&expected.hash).unwrap(),
        path(&fs::canonicalize(&root).unwrap(), "objects", &expected.hash)
    );
    assert_eq!(fs::read(&manifest).unwrap(), table);
    assert_eq!(fs::read(&legacy_blob).unwrap(), bytes);
    assert_eq!(fs::read(&legacy_table).unwrap(), table);
    assert_eq!(
        fs::read(&legacy_partial).unwrap(),
        b"unrelated old progress"
    );
    assert_eq!(fs::read_dir(root.join("staging")).unwrap().count(), 0);
    assert_eq!(fs::read_dir(root.join("progress")).unwrap().count(), 0);

    fs::remove_file(object).unwrap();
    assert!(store.open_reader(&expected.hash).is_err());
    assert_eq!(store.pin_count(&expected.hash).unwrap(), 0);
}

#[test]
fn offline_objects_require_explicit_tables_and_share_the_online_read_contract() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let bytes = bytes();
    let expected = summary(&bytes);
    let object = path(root, "objects", &expected.hash);
    fs::create_dir_all(object.parent().unwrap()).unwrap();
    fs::write(&object, &bytes).unwrap();
    // Even malformed unrelated names are not scanned or collected by open/import.
    let unrelated = root.join("objects").join("unindexed");
    fs::write(&unrelated, b"keep old object").unwrap();
    let store = FileStore::open(root).unwrap();
    let manifest = path(root, "manifests", &expected.hash);
    assert!(store.open_reader(&expected.hash).is_err());
    assert!(!manifest.exists());

    fs::create_dir_all(manifest.parent().unwrap()).unwrap();
    fs::write(&manifest, offline_table(&bytes, &expected)).unwrap();
    let mut reader = store.open_reader(&expected.hash).unwrap();
    assert_eq!(reader.manifest(), &expected);
    let start = CHUNK_SIZE as u64 - 7;
    let end = CHUNK_SIZE as u64 + 13;
    let first = reader.read_at(start, end).unwrap();
    assert_eq!(first.as_ref(), &bytes[CHUNK_SIZE - 7..CHUNK_SIZE]);
    assert_eq!(
        reader
            .read_at(start + first.len() as u64, end)
            .unwrap()
            .as_ref(),
        &bytes[CHUNK_SIZE..CHUNK_SIZE + 13]
    );
    assert_eq!(
        store.ready_path(&expected.hash).unwrap(),
        path(&fs::canonicalize(&root).unwrap(), "objects", &expected.hash)
    );
    assert_eq!(fs::read(&unrelated).unwrap(), b"keep old object");
}

#[test]
fn repeated_imports_preserve_object_and_manifest_inodes_and_active_readers() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let bytes = bytes();
    fs::write(&source, &bytes).unwrap();
    let root = directory.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let expected = store.import_file(&source).unwrap();
    let object = store.ready_path(&expected.hash).unwrap();
    let table = path(&root, "manifests", &expected.hash);
    let mut reader = store.open_reader(&expected.hash).unwrap();
    let object_before = fs::metadata(&object).unwrap();
    let table_before = fs::metadata(&table).unwrap();
    for source in [&source, &object] {
        assert_eq!(store.import_file(source).unwrap(), expected);
        assert_eq!(store.pin_count(&expected.hash).unwrap(), 1);
    }
    assert_eq!(fs::read(&object).unwrap(), bytes);
    assert_eq!(
        object_before.modified().unwrap(),
        fs::metadata(&object).unwrap().modified().unwrap()
    );
    assert_eq!(
        table_before.modified().unwrap(),
        fs::metadata(&table).unwrap().modified().unwrap()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(object_before.ino(), fs::metadata(&object).unwrap().ino());
        assert_eq!(table_before.ino(), fs::metadata(&table).unwrap().ino());
    }
    assert_eq!(reader.read_at(0, 19).unwrap().as_ref(), &bytes[..19]);
    drop(reader);
    assert_eq!(store.pin_count(&expected.hash).unwrap(), 0);
}

#[test]
fn importing_over_corrupt_existing_objects_never_repairs_or_replaces_them() {
    for table_exists in [false, true] {
        for truncate in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let source = directory.path().join("source");
            let bytes = bytes();
            fs::write(&source, &bytes).unwrap();
            let root = directory.path().join("cas");
            let store = FileStore::open(&root).unwrap();
            let expected = store.import_file(&source).unwrap();
            let object = store.ready_path(&expected.hash).unwrap();
            let table = path(&root, "manifests", &expected.hash);
            let original_table = fs::read(&table).unwrap();
            if !table_exists {
                fs::remove_file(&table).unwrap();
            }
            let mut corrupt = bytes.clone();
            corrupt[17] ^= 1;
            if truncate {
                corrupt.truncate(CHUNK_SIZE + 2);
            }
            fs::write(&object, &corrupt).unwrap();
            assert!(matches!(
                store.import_file(&source),
                Err(FileError::Integrity(_))
            ));
            assert_eq!(fs::read(&object).unwrap(), corrupt);
            assert_eq!(fs::read(&source).unwrap(), bytes);
            assert_eq!(table.exists(), table_exists);
            if table_exists {
                assert_eq!(fs::read(&table).unwrap(), original_table);
            }
            assert_eq!(fs::read_dir(root.join("staging")).unwrap().count(), 0);
            assert_eq!(store.pin_count(&expected.hash).unwrap(), 0);
        }
    }
}

#[tokio::test]
async fn download_refuses_corrupt_published_content_even_when_remote_has_good_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let bytes = bytes();
    fs::write(&source, &bytes).unwrap();
    let remote = FileStore::open(directory.path().join("remote")).unwrap();
    let expected = remote.import_file(&source).unwrap();
    let root = directory.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    store.import_file(&source).unwrap();
    let object = store.ready_path(&expected.hash).unwrap();
    let mut corrupt = bytes.clone();
    corrupt[CHUNK_SIZE] ^= 1;
    fs::write(&object, &corrupt).unwrap();
    let transfer = Transfer::download(store.clone(), Arc::new(remote), &expected.hash).unwrap();
    let states = transfer.states();
    assert!(matches!(
        transfer.wait().await,
        Err(FileError::Integrity(_))
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    assert_eq!(fs::read(&object).unwrap(), corrupt);
    assert_eq!(store.pin_count(&expected.hash).unwrap(), 0);
    assert_eq!(fs::read_dir(root.join("progress")).unwrap().count(), 0);
}

#[test]
fn public_readers_are_bounded_independent_and_release_pins() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let bytes = bytes();
    fs::write(&source, &bytes).unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let expected = store.import_file(&source).unwrap();
    let clone = store.clone();
    let mut first = store.open_reader(&expected.hash).unwrap();
    let mut second = clone.open_reader(&expected.hash).unwrap();
    assert_eq!(store.pin_count(&expected.hash).unwrap(), 2);
    assert_eq!(
        first.read_at(0, expected.size).unwrap().as_ref(),
        &bytes[..CHUNK_SIZE]
    );
    assert_eq!(
        second
            .read_at(expected.size - 7, expected.size)
            .unwrap()
            .as_ref(),
        &bytes[bytes.len() - 7..]
    );
    assert_eq!(first.read_at(7, 13).unwrap().as_ref(), &bytes[7..13]);
    for (start, end) in [(9, 7), (0, expected.size + 1), (u64::MAX, u64::MAX)] {
        assert!(matches!(
            first.read_at(start, end),
            Err(FileError::Invalid(_))
        ));
    }
    assert!(
        first
            .read_at(expected.size, expected.size)
            .unwrap()
            .is_empty()
    );
    drop(second);
    assert_eq!(clone.pin_count(&expected.hash).unwrap(), 1);
    drop(store);
    drop(clone);
    assert_eq!(first.read_at(0, 3).unwrap().as_ref(), &bytes[..3]);
}

#[test]
fn an_empty_object_has_a_pinned_identity_and_an_empty_eof_range() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    fs::write(&source, []).unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let summary = store.import_file(&source).unwrap();
    let mut reader = store.open_reader(&summary.hash).unwrap();
    assert_eq!(reader.manifest(), &summary);
    assert_eq!(store.pin_count(&summary.hash).unwrap(), 1);
    assert!(reader.read_at(0, 0).unwrap().is_empty());
    assert!(matches!(reader.read_at(0, 1), Err(FileError::Invalid(_))));
    drop(reader);
    assert_eq!(store.pin_count(&summary.hash).unwrap(), 0);
}

#[test]
fn open_does_not_scan_content_but_even_a_tiny_range_verifies_the_whole_chunk() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let bytes = bytes();
    fs::write(&source, &bytes).unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let expected = store.import_file(&source).unwrap();
    let object = store.ready_path(&expected.hash).unwrap();
    let mut corrupt = fs::OpenOptions::new().write(true).open(object).unwrap();
    corrupt
        .seek(SeekFrom::Start(CHUNK_SIZE as u64 + 17))
        .unwrap();
    corrupt.write_all(&[bytes[CHUNK_SIZE + 17] ^ 1]).unwrap();
    corrupt.sync_all().unwrap();
    let mut reader = store.open_reader(&expected.hash).unwrap();
    assert_eq!(reader.manifest(), &expected);
    assert_eq!(reader.read_at(3, 11).unwrap().as_ref(), &bytes[3..11]);
    assert!(matches!(
        reader.read_at(CHUNK_SIZE as u64 + 1, CHUNK_SIZE as u64 + 2),
        Err(FileError::Integrity(_))
    ));
    drop(reader);
    assert_eq!(store.pin_count(&expected.hash).unwrap(), 0);
}

#[test]
fn precancelled_import_leaves_no_published_or_staged_files() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    let bytes = bytes();
    fs::write(&source, &bytes).unwrap();
    let expected = summary(&bytes);
    let root = directory.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let stop = CancellationToken::new();
    stop.cancel();
    assert!(matches!(
        store.import_file_cancellable(&source, &stop),
        Err(FileError::Cancelled)
    ));
    for directory in ["objects", "manifests", "progress", "staging"] {
        assert_eq!(fs::read_dir(root.join(directory)).unwrap().count(), 0);
    }
    assert_eq!(fs::read(&source).unwrap(), bytes);
    assert_eq!(store.import_file(&source).unwrap(), expected);
}

#[cfg(unix)]
#[test]
fn sharded_directory_symlinks_are_rejected_without_touching_targets() {
    use std::os::unix::fs::symlink;
    for directory in ["objects", "manifests", "progress", "staging"] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("cas");
        let outside = temp.path().join("outside");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&outside).unwrap();
        symlink(&outside, root.join(directory)).unwrap();
        assert!(matches!(FileStore::open(&root), Err(FileError::Invalid(_))));
        assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
    }
    for directory in ["objects", "manifests"] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("cas");
        let source = temp.path().join("source");
        let outside = temp.path().join("outside");
        let bytes = bytes();
        fs::write(&source, &bytes).unwrap();
        fs::create_dir(&outside).unwrap();
        let expected = summary(&bytes);
        let store = FileStore::open(&root).unwrap();
        symlink(&outside, root.join(directory).join(&expected.hash[..2])).unwrap();
        assert!(matches!(
            store.import_file(&source),
            Err(FileError::Invalid(_))
        ));
        assert!(matches!(
            store.open_reader(&expected.hash),
            Err(FileError::Invalid(_)) | Err(FileError::Io(_))
        ));
        assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
        assert_eq!(fs::read_dir(root.join("staging")).unwrap().count(), 0);
        assert_eq!(fs::read(&source).unwrap(), bytes);
    }
}
