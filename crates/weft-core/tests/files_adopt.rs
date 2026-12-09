#![cfg(unix)]
use std::{
    fs::{self, File},
    os::unix::fs::{MetadataExt, symlink},
    path::Path,
};
use weft_core::{
    CancellationToken,
    files::{Adoption, CHUNK_SIZE, FileError, FileStore, Manifest, check_ready_read_only},
};

fn identity(path: &Path) -> (u64, u64, u64) {
    let file = fs::symlink_metadata(path).unwrap();
    (file.dev(), file.ino(), file.nlink())
}

fn expected(data: &[u8]) -> Manifest {
    Manifest {
        hash: blake3::hash(data).to_hex().to_string(),
        size: data.len() as u64,
    }
}

fn table(root: &Path, hash: &str) -> std::path::PathBuf {
    root.join("manifests")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash)
}

#[test]
fn links_the_verified_inode_and_replays_the_manifest_only_state() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cas");
    let source = temp.path().join("frozen");
    let data = vec![37; CHUNK_SIZE + 11];
    let manifest = expected(&data);
    fs::write(&source, &data).unwrap();
    let stop = CancellationToken::new();
    let store = FileStore::open(&root).unwrap();
    assert_eq!(
        store
            .adopt_immutable_object(&source, &manifest, &stop)
            .unwrap(),
        Adoption::Linked
    );
    let object = store.ready_path(&manifest.hash).unwrap();
    assert_eq!(identity(&source), identity(&object));
    assert_eq!(identity(&source).2, 2);
    let published_table = table(&root, &manifest.hash);
    let table_inode = identity(&published_table);
    drop(store);

    // Only the durable table survived at the publication boundary. Also leave
    // both exact scratch names as a killed writer could, then restart the store.
    fs::remove_file(&object).unwrap();
    let staging = root.join("staging");
    fs::hard_link(
        &source,
        staging.join(format!("adopt-{}.object", manifest.hash)),
    )
    .unwrap();
    fs::write(
        staging.join(format!("adopt-{}.manifest", manifest.hash)),
        b"partial",
    )
    .unwrap();
    let store = FileStore::open(&root).unwrap();
    assert_eq!(
        store
            .adopt_immutable_object(&source, &manifest, &stop)
            .unwrap(),
        Adoption::Linked
    );
    assert_eq!(
        store
            .adopt_immutable_object(&source, &manifest, &stop)
            .unwrap(),
        Adoption::Reused
    );
    assert_eq!(identity(&source), identity(&object));
    assert_eq!(identity(&source).2, 2);
    assert_eq!(table_inode, identity(&published_table));
    assert_eq!(fs::read_dir(staging).unwrap().count(), 0);
    drop(store);
    check_ready_read_only(&root, &manifest.hash, manifest.size).unwrap();
    let reopened = FileStore::open(&root).unwrap();
    let mut reader = reopened.open_reader(&manifest.hash).unwrap();
    assert_eq!(reader.manifest(), &manifest);
    let mut bytes = Vec::new();
    while bytes.len() < data.len() {
        let chunk = reader.read_at(bytes.len() as u64, manifest.size).unwrap();
        assert!(!chunk.is_empty());
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, data);
}

#[test]
fn dedup_keeps_the_existing_object_and_verifies_both_inputs() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("legacy");
    let root = temp.path().join("cas");
    let data = b"immutable object";
    fs::write(&source, data).unwrap();
    let store = FileStore::open(&root).unwrap();
    let manifest = store.import_file(&source).unwrap();
    let object = store.ready_path(&manifest.hash).unwrap();
    let initial = identity(&object);
    assert_ne!(initial.1, identity(&source).1);
    let stop = CancellationToken::new();
    assert_eq!(
        store
            .adopt_immutable_object(&source, &manifest, &stop)
            .unwrap(),
        Adoption::Reused
    );
    assert_eq!(initial, identity(&object));
    assert_eq!(identity(&source).2, 1);

    let wrong = vec![0; data.len()];
    fs::write(&source, &wrong).unwrap();
    assert!(matches!(
        store.adopt_immutable_object(&source, &manifest, &stop),
        Err(FileError::Integrity(_))
    ));
    assert_eq!(fs::read(&object).unwrap(), data);
    fs::write(&source, data).unwrap();
    let table = table(&root, &manifest.hash);
    fs::remove_file(&table).unwrap();
    fs::write(&object, &wrong).unwrap();
    assert!(matches!(
        store.adopt_immutable_object(&source, &manifest, &stop),
        Err(FileError::Integrity(_))
    ));
    assert!(!table.exists());
    assert_eq!(fs::read(&object).unwrap(), wrong);
    assert_eq!(initial, identity(&object));

    fs::write(&object, data).unwrap();
    assert_eq!(
        store
            .adopt_immutable_object(&source, &manifest, &stop)
            .unwrap(),
        Adoption::Reused
    );
    let mut damaged = fs::read(&table).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&table, &damaged).unwrap();
    assert!(matches!(
        store.adopt_immutable_object(&source, &manifest, &stop),
        Err(FileError::Integrity(_))
    ));
    assert_eq!(fs::read(&table).unwrap(), damaged);
    assert_eq!(initial, identity(&object));
}

#[test]
fn empty_files_and_parallel_claims_use_the_same_inode() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("empty");
    File::create(&source).unwrap();
    let root = temp.path().join("cas");
    let manifest = expected(b"");
    let store = FileStore::open(&root).unwrap();
    let stop = CancellationToken::new();
    let alias = temp.path().join("symlink");
    symlink(&source, &alias).unwrap();
    assert!(
        store
            .adopt_immutable_object(&alias, &manifest, &stop)
            .is_err()
    );
    let first = store.clone();
    let second = FileStore::open(&root).unwrap();
    let results = std::thread::scope(|scope| {
        let a = scope.spawn(|| first.adopt_immutable_object(&source, &manifest, &stop));
        let b = scope.spawn(|| second.adopt_immutable_object(&source, &manifest, &stop));
        [a.join().unwrap().unwrap(), b.join().unwrap().unwrap()]
    });
    assert!(results.contains(&Adoption::Linked) && results.contains(&Adoption::Reused));
    assert_eq!(
        identity(&source),
        identity(&store.ready_path(&manifest.hash).unwrap())
    );
    assert_eq!(identity(&source).2, 2);
    check_ready_read_only(&root, &manifest.hash, 0).unwrap();
}

#[test]
fn prelinked_same_inode_object_publishes_missing_manifest_and_rejects_corrupt_source() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cas");
    let source = temp.path().join("prelinked");
    let data = vec![91; CHUNK_SIZE + 37];
    let manifest = expected(&data);
    fs::write(&source, &data).unwrap();
    let stop = CancellationToken::new();
    let store = FileStore::open(&root).unwrap();

    // Simulate an object already hard-linked into `objects/` before manifest backfill.
    let obj_path = root
        .join("objects")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    fs::create_dir_all(obj_path.parent().unwrap()).unwrap();
    fs::hard_link(&source, &obj_path).unwrap();
    assert_eq!(identity(&source), identity(&obj_path));

    assert_eq!(
        store
            .adopt_immutable_object(&source, &manifest, &stop)
            .unwrap(),
        Adoption::Reused
    );
    assert_eq!(identity(&source), identity(&obj_path));
    assert_eq!(identity(&source).2, 2);
    check_ready_read_only(&root, &manifest.hash, manifest.size).unwrap();

    // Corrupting the shared inode when manifest is absent must still fail integrity verification.
    let published_table = table(&root, &manifest.hash);
    fs::remove_file(&published_table).unwrap();
    let mut bad = data.clone();
    bad[0] ^= 0xff;
    fs::write(&source, &bad).unwrap();
    assert!(matches!(
        store.adopt_immutable_object(&source, &manifest, &stop),
        Err(FileError::Integrity(_))
    ));
    assert!(!published_table.exists());
}
