#![cfg(not(target_arch = "wasm32"))]

use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::SystemTime,
};
use weft_core::files::{CHUNK_SIZE, FileError, Manifest, check_ready_read_only};

#[derive(Debug, PartialEq, Eq)]
enum Entry {
    Directory(SystemTime),
    File(Vec<u8>, SystemTime),
    Link(PathBuf),
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
    fn walk(root: &Path, path: &Path, result: &mut BTreeMap<PathBuf, Entry>) {
        let metadata = fs::symlink_metadata(path).unwrap();
        let entry = if metadata.is_symlink() {
            Entry::Link(fs::read_link(path).unwrap())
        } else if metadata.is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                walk(root, &entry.unwrap().path(), result);
            }
            Entry::Directory(metadata.modified().unwrap())
        } else {
            Entry::File(fs::read(path).unwrap(), metadata.modified().unwrap())
        };
        result.insert(path.strip_prefix(root).unwrap().to_owned(), entry);
    }
    let mut result = BTreeMap::new();
    walk(root, root, &mut result);
    result
}

fn path(root: &Path, directory: &str, hash: &str) -> PathBuf {
    root.join(directory)
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash)
}

fn fixture(root: &Path, bytes: &[u8]) -> Manifest {
    let manifest = Manifest {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
    };
    let object = path(root, "objects", &manifest.hash);
    let table = path(root, "manifests", &manifest.hash);
    for file in [&object, &table] {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
    }
    fs::write(object, bytes).unwrap();
    let mut encoded = b"WEFTFL02".to_vec();
    encoded.extend_from_slice(manifest.hash.as_bytes());
    encoded.extend_from_slice(&manifest.size.to_le_bytes());
    encoded.extend_from_slice(&manifest.chunk_count().to_le_bytes());
    for chunk in bytes.chunks(CHUNK_SIZE) {
        encoded.extend_from_slice(blake3::hash(chunk).as_bytes());
    }
    fs::write(table, encoded).unwrap();
    manifest
}

#[test]
fn read_only_check_verifies_empty_and_multichunk_objects_without_writer_layout() {
    let dir = tempfile::tempdir().unwrap();
    for bytes in [
        vec![],
        (0..CHUNK_SIZE * 2 + 17)
            .map(|index| (index % 251) as u8)
            .collect(),
    ] {
        let manifest = fixture(dir.path(), &bytes);
        // Unreferenced malformed content is outside this single Ready-reference check.
        fs::write(dir.path().join("unreferenced"), b"not a manifest").unwrap();
        let before = snapshot(dir.path());
        check_ready_read_only(dir.path(), &manifest.hash, manifest.size).unwrap();
        assert_eq!(snapshot(dir.path()), before);
        for name in ["writer.lock", "staging", "progress"] {
            assert!(!dir.path().join(name).exists());
        }
    }
}

#[test]
fn read_only_check_requires_reference_size_manifest_identity_and_all_chunk_hashes() {
    for defect in [
        "reference-size",
        "object-size",
        "last-chunk",
        "table-chunk",
        "whole-hash",
        "version",
        "identity",
        "table-size",
        "missing-object",
        "missing-table",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut bytes = (0..CHUNK_SIZE * 2 + 17)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let manifest = fixture(dir.path(), &bytes);
        let object = path(dir.path(), "objects", &manifest.hash);
        let table = path(dir.path(), "manifests", &manifest.hash);
        let mut encoded = fs::read(&table).unwrap();
        match defect {
            "object-size" => {
                bytes.pop();
                fs::write(&object, &bytes).unwrap();
            }
            "last-chunk" => {
                let last = bytes.len() - 1;
                bytes[last] ^= 1;
                fs::write(&object, &bytes).unwrap();
            }
            "table-chunk" => {
                encoded[88 + 32] ^= 1;
                fs::write(&table, &encoded).unwrap();
            }
            "whole-hash" => {
                // Every chunk hash matches its bytes, but the persisted root still names the old file.
                bytes[0] ^= 1;
                encoded[88..120].copy_from_slice(blake3::hash(&bytes[..CHUNK_SIZE]).as_bytes());
                fs::write(&table, &encoded).unwrap();
                fs::write(&object, &bytes).unwrap();
            }
            "version" => {
                encoded[7] = b'1';
                fs::write(&table, &encoded).unwrap();
            }
            "identity" => {
                encoded[8] = if encoded[8] == b'a' { b'b' } else { b'a' };
                fs::write(&table, &encoded).unwrap();
            }
            "table-size" => {
                encoded.pop();
                fs::write(&table, &encoded).unwrap();
            }
            "missing-object" => fs::remove_file(&object).unwrap(),
            "missing-table" => fs::remove_file(&table).unwrap(),
            "reference-size" => {}
            _ => unreachable!(),
        }
        let before = snapshot(dir.path());
        let size = manifest.size + u64::from(defect == "reference-size");
        let result = check_ready_read_only(dir.path(), &manifest.hash, size);
        assert!(result.is_err(), "accepted {defect}");
        if defect == "whole-hash" {
            assert!(matches!(
                result,
                Err(FileError::Integrity("whole file hash or length"))
            ));
        }
        assert_eq!(snapshot(dir.path()), before, "changed {defect}");
    }
}

#[test]
fn missing_roots_and_invalid_hashes_create_nothing_and_legacy_layout_is_not_consulted() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("absent");
    let hash = blake3::hash(b"legacy").to_hex().to_string();
    let before = snapshot(dir.path());
    assert!(check_ready_read_only(&root, &hash, 6).is_err());
    for invalid in ["../escape".to_owned(), "A".repeat(64), "f".repeat(63)] {
        assert!(matches!(
            check_ready_read_only(&root, &invalid, 6),
            Err(FileError::Invalid(_))
        ));
    }
    assert_eq!(snapshot(dir.path()), before);
    fs::create_dir(&root).unwrap();
    fs::write(root.join(format!("{hash}.blob")), b"legacy").unwrap();
    let before = snapshot(dir.path());
    assert!(check_ready_read_only(&root, &hash, 6).is_err());
    assert_eq!(snapshot(dir.path()), before);
}

#[cfg(unix)]
#[test]
fn symlinked_objects_manifests_shards_and_roots_are_rejected_without_writes() {
    use std::os::unix::fs::symlink;
    for kind in ["objects", "manifests", "shard", "root"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("cas");
        let manifest = fixture(&root, b"symlink fixture");
        let link = match kind {
            "objects" | "manifests" => path(&root, kind, &manifest.hash),
            "shard" => root.join("objects").join(&manifest.hash[..2]),
            "root" => root.clone(),
            _ => unreachable!(),
        };
        let moved = dir.path().join("moved");
        fs::rename(&link, &moved).unwrap();
        symlink(&moved, &link).unwrap();
        let before = snapshot(dir.path());
        assert!(matches!(
            check_ready_read_only(&root, &manifest.hash, manifest.size),
            Err(FileError::Invalid(_))
        ));
        assert_eq!(snapshot(dir.path()), before);
    }
}
