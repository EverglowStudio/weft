#![cfg(unix)]

use std::{
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
use weft_core::{
    CancellationToken,
    files::{CHUNK_SIZE, FileError, FileReader, FileStore},
};

fn object(root: &Path, hash: &str) -> PathBuf {
    root.join("objects")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash)
}

fn read_all(reader: &mut FileReader) -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() as u64 != reader.manifest().size {
        let chunk = reader
            .read_at(bytes.len() as u64, reader.manifest().size)
            .unwrap();
        assert!(!chunk.is_empty());
        assert!(chunk.len() <= CHUNK_SIZE);
        bytes.extend_from_slice(&chunk);
    }
    bytes
}

#[test]
fn owned_seal_empty_multichunk_progress_reopen_and_retained_source() {
    for size in [0, 2 * CHUNK_SIZE + 193] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("owned.work");
        let bytes: Vec<u8> = (0..size).map(|n| (n % 251) as u8).collect();
        fs::write(&source, &bytes).unwrap();
        fs::File::open(&source).unwrap().sync_all().unwrap();
        let root = temp.path().join("cas");
        let store = FileStore::open(&root).unwrap();
        let mut progress = Vec::new();
        let manifest = store
            .seal_owned_file_cancellable(&source, &CancellationToken::new(), |done, total| {
                progress.push((done, total))
            })
            .unwrap();
        assert_eq!(
            (manifest.hash.as_str(), manifest.size),
            (blake3::hash(&bytes).to_hex().as_str(), size as u64)
        );
        assert_eq!(progress.first(), Some(&(0, size as u64)));
        assert_eq!(progress.last(), Some(&(size as u64, size as u64)));
        assert_eq!(progress.len(), size.div_ceil(CHUNK_SIZE) + 1);
        for pair in progress.windows(2) {
            assert!(pair[1].0 > pair[0].0 && pair[1].0 - pair[0].0 <= CHUNK_SIZE as u64);
        }
        assert_eq!(fs::read(&source).unwrap(), bytes);
        drop(store);
        let reopened = FileStore::open(&root).unwrap();
        let mut reader = reopened.open_reader(&manifest.hash).unwrap();
        assert_eq!(read_all(&mut reader), bytes);
    }
}

#[test]
fn copy_progress_cancellation_has_no_published_object_and_can_retry() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("owned.work");
    let bytes = vec![79; CHUNK_SIZE * 3 + 11];
    fs::write(&source, &bytes).unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let stop = CancellationToken::new();
    let mut through = 0;
    let result = store.seal_owned_file_cancellable(&source, &stop, |done, total| {
        assert_eq!(total, bytes.len() as u64);
        through = done;
        if done >= CHUNK_SIZE as u64 {
            stop.cancel();
        }
    });
    assert!(matches!(result, Err(FileError::Cancelled)));
    assert_eq!(through, CHUNK_SIZE as u64);
    let hash = blake3::hash(&bytes).to_hex().to_string();
    assert!(!object(&root, &hash).exists());
    assert!(store.open_reader(&hash).is_err());
    assert_eq!(fs::read(&source).unwrap(), bytes);
    let manifest = store
        .seal_owned_file_cancellable(&source, &CancellationToken::new(), |_, _| {})
        .unwrap();
    assert_eq!(manifest.hash, hash);
    drop(store);
    assert_eq!(
        read_all(&mut FileStore::open(&root).unwrap().open_reader(&hash).unwrap()),
        bytes
    );
}

#[test]
fn owned_work_changes_and_dedup_do_not_retarget_an_old_reader() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("owned.work");
    let bytes = vec![31; CHUNK_SIZE + 29];
    fs::write(&source, &bytes).unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let stop = CancellationToken::new();
    let first = store
        .seal_owned_file_cancellable(&source, &stop, |_, _| {})
        .unwrap();
    let mut old = store.open_reader(&first.hash).unwrap();
    let inode = fs::metadata(object(&root, &first.hash)).unwrap().ino();
    assert_eq!(
        store
            .seal_owned_file_cancellable(&source, &stop, |_, _| {})
            .unwrap(),
        first
    );
    assert_eq!(
        fs::metadata(object(&root, &first.hash)).unwrap().ino(),
        inode
    );
    let changed = vec![91; CHUNK_SIZE + 29];
    fs::write(&source, &changed).unwrap();
    let second = store
        .seal_owned_file_cancellable(&source, &stop, |_, _| {})
        .unwrap();
    assert_ne!(first.hash, second.hash);
    assert_eq!(read_all(&mut old), bytes);
    assert_eq!(
        read_all(&mut store.open_reader(&second.hash).unwrap()),
        changed
    );
    assert_eq!(fs::read(&source).unwrap(), changed);
}

#[test]
fn an_existing_corrupt_object_is_rejected_without_repair_or_inode_replacement() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("owned.work");
    let bytes = vec![17; CHUNK_SIZE + 7];
    fs::write(&source, &bytes).unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let stop = CancellationToken::new();
    let manifest = store
        .seal_owned_file_cancellable(&source, &stop, |_, _| {})
        .unwrap();
    let mut old = store.open_reader(&manifest.hash).unwrap();
    let path = object(&root, &manifest.hash);
    let inode = fs::metadata(&path).unwrap().ino();
    let mut corrupt = bytes.clone();
    corrupt[13] ^= 1;
    fs::write(&path, &corrupt).unwrap();
    assert!(matches!(
        store.seal_owned_file_cancellable(&source, &stop, |_, _| {}),
        Err(FileError::Integrity(_))
    ));
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
    assert_eq!(fs::read(&path).unwrap(), corrupt);
    assert_eq!(fs::read(&source).unwrap(), bytes);
    assert!(matches!(old.read_at(0, 32), Err(FileError::Integrity(_))));
}

#[test]
fn source_identity_changes_are_still_checked_before_publication() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("owned.work");
    let moved = temp.path().join("old.work");
    let bytes = vec![7; CHUNK_SIZE + 3];
    fs::write(&source, &bytes).unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let mut changed = false;
    let result =
        store.seal_owned_file_cancellable(&source, &CancellationToken::new(), |done, _| {
            // Deliberately violate ownership to exercise the identity backstop.
            if done != 0 && !changed {
                changed = true;
                fs::rename(&source, &moved).unwrap();
                fs::write(&source, &bytes).unwrap();
            }
        });
    assert!(matches!(result, Err(FileError::Integrity(_))));
    assert!(!object(&root, blake3::hash(&bytes).to_hex().as_str()).exists());
    assert_eq!(fs::read(&moved).unwrap(), bytes);
}
