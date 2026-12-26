#![cfg(unix)]
#![forbid(unsafe_code)]

use std::{
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    path::Path,
};
use weft_core::{
    CancellationToken,
    files::{
        CHUNK_SIZE, FileError, Manifest, check_manifest_read_only, write_manifest_from_object,
    },
};

#[derive(Debug, PartialEq, Eq)]
struct SourceStat {
    device: u64,
    inode: u64,
    length: u64,
    mode: u32,
    links: u64,
    owner: (u32, u32),
    modified: (i64, i64),
    changed: (i64, i64),
    hash: blake3::Hash,
}

fn source_stat(path: &Path) -> SourceStat {
    let hash = blake3::hash(&fs::read(path).unwrap());
    let metadata = fs::metadata(path).unwrap();
    SourceStat {
        device: metadata.dev(),
        inode: metadata.ino(),
        length: metadata.len(),
        mode: metadata.mode(),
        links: metadata.nlink(),
        owner: (metadata.uid(), metadata.gid()),
        modified: (metadata.mtime(), metadata.mtime_nsec()),
        changed: (metadata.ctime(), metadata.ctime_nsec()),
        hash,
    }
}

fn expected(bytes: &[u8]) -> Manifest {
    Manifest {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
    }
}

fn bytes() -> Vec<u8> {
    (0..CHUNK_SIZE * 2 + 17)
        .map(|index| (index % 251) as u8)
        .collect()
}

fn candidate(path: &Path) -> File {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap()
}

#[test]
fn borrowed_fds_generate_current_bytes_and_verify_without_changing_source_inode() {
    for data in [vec![], vec![17; CHUNK_SIZE], bytes()] {
        let dir = tempfile::tempdir().unwrap();
        let object_path = dir.path().join("object");
        let table_path = dir.path().join("candidate");
        fs::write(&object_path, &data).unwrap();
        let before = source_stat(&object_path);
        let expected = expected(&data);
        let mut object = File::open(&object_path).unwrap();
        let mut table = candidate(&table_path);
        object.seek(SeekFrom::Start(13)).unwrap();
        table.seek(SeekFrom::Start(27)).unwrap();
        write_manifest_from_object(
            &mut object,
            &mut table,
            &expected,
            &CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(object.stream_position().unwrap(), expected.size);
        assert_eq!(table.stream_position().unwrap(), 0);
        assert_eq!(source_stat(&object_path), before);

        let encoded = fs::read(&table_path).unwrap();
        assert_eq!(encoded.len() as u64, 88 + expected.chunk_count() * 32);
        assert_eq!(&encoded[..8], b"WEFTFL02");
        assert_eq!(&encoded[8..72], expected.hash.as_bytes());
        assert_eq!(&encoded[72..80], &expected.size.to_le_bytes());
        assert_eq!(&encoded[80..88], &expected.chunk_count().to_le_bytes());
        for (index, chunk) in data.chunks(CHUNK_SIZE).enumerate() {
            assert_eq!(
                &encoded[88 + index * 32..120 + index * 32],
                blake3::hash(chunk).as_bytes()
            );
        }
        let table_before = source_stat(&table_path);
        // The checker accepts readable O_RDWR candidates as well as O_RDONLY input.
        object.seek(SeekFrom::Start(23)).unwrap();
        table.seek(SeekFrom::End(0)).unwrap();
        check_manifest_read_only(
            &mut object,
            &mut table,
            &expected,
            &CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(object.stream_position().unwrap(), expected.size);
        assert_eq!(table.stream_position().unwrap(), 0);
        let mut read_only_table = File::open(&table_path).unwrap();
        check_manifest_read_only(
            &mut object,
            &mut read_only_table,
            &expected,
            &CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(source_stat(&object_path), before);
        assert_eq!(source_stat(&table_path), table_before);
        // Borrowing retained both caller-owned descriptors and created no store layout.
        assert!(object.metadata().is_ok());
        assert!(table.metadata().is_ok());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
    }
}

#[test]
fn generation_checks_real_descriptor_modes_empty_candidate_and_inode_identity_before_writing() {
    for defect in [
        "writable-object",
        "read-only-candidate",
        "write-only-candidate",
        "append",
        "nonempty",
        "same-inode",
        "hardlink",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let object_path = dir.path().join("object");
        let table_path = dir.path().join("candidate");
        // Empty aliases must be rejected too: otherwise a header could overwrite the source.
        fs::write(&object_path, b"").unwrap();
        let mut object = OpenOptions::new()
            .read(true)
            .write(defect == "writable-object")
            .open(&object_path)
            .unwrap();
        let mut table = if defect == "same-inode" {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&object_path)
                .unwrap()
        } else if defect == "hardlink" {
            fs::hard_link(&object_path, &table_path).unwrap();
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&table_path)
                .unwrap()
        } else {
            fs::write(
                &table_path,
                if defect == "nonempty" {
                    b"retained".as_slice()
                } else {
                    b"".as_slice()
                },
            )
            .unwrap();
            OpenOptions::new()
                .read(defect != "write-only-candidate")
                .write(defect != "read-only-candidate")
                .append(defect == "append")
                .open(&table_path)
                .unwrap()
        };
        let before = source_stat(&object_path);
        let table_before = table_path.exists().then(|| source_stat(&table_path));
        assert!(
            matches!(
                write_manifest_from_object(
                    &mut object,
                    &mut table,
                    &expected(b""),
                    &CancellationToken::new()
                ),
                Err(FileError::Invalid(_))
            ),
            "accepted {defect}"
        );
        assert_eq!(
            source_stat(&object_path),
            before,
            "changed source for {defect}"
        );
        assert_eq!(
            table_path.exists().then(|| source_stat(&table_path)),
            table_before
        );
    }
}

#[test]
fn invalid_identity_length_and_cancelled_generation_never_complete_a_header() {
    for defect in ["hash", "size", "invalid-hash", "cancelled"] {
        let dir = tempfile::tempdir().unwrap();
        let object_path = dir.path().join("object");
        let data = bytes();
        fs::write(&object_path, &data).unwrap();
        let before = source_stat(&object_path);
        let mut table = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
        let table_path = table.path().to_owned();
        let mut object = File::open(&object_path).unwrap();
        let mut expected = expected(&data);
        let cancel = CancellationToken::new();
        match defect {
            "hash" => expected.hash = "0".repeat(64),
            "size" => expected.size += 1,
            "invalid-hash" => expected.hash = "invalid".into(),
            "cancelled" => cancel.cancel(),
            _ => unreachable!(),
        }
        let result =
            write_manifest_from_object(&mut object, table.as_file_mut(), &expected, &cancel);
        assert!(result.is_err(), "accepted {defect}");
        if defect == "cancelled" {
            assert!(matches!(result, Err(FileError::Cancelled)));
        }
        let encoded = fs::read(&table_path).unwrap();
        assert!(!encoded.starts_with(b"WEFTFL02"));
        assert_eq!(source_stat(&object_path), before);
        // The function borrows, so only its caller removes this failed candidate.
        assert!(table_path.exists());
        drop(table);
        assert!(!table_path.exists());
        assert_eq!(source_stat(&object_path), before);
        assert!(object.metadata().is_ok());
    }
}

#[test]
fn checker_rejects_corrupt_headers_chunks_lengths_and_whole_identity_without_writes() {
    for defect in [
        "version",
        "header-hash",
        "header-size",
        "count",
        "truncated",
        "trailing",
        "chunk",
        "object-length",
        "object-chunk",
        "whole-hash",
        "reference-size",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let object_path = dir.path().join("object");
        let table_path = dir.path().join("candidate");
        let mut data = bytes();
        fs::write(&object_path, &data).unwrap();
        let mut expected = expected(&data);
        let mut object = File::open(&object_path).unwrap();
        let mut table = candidate(&table_path);
        write_manifest_from_object(
            &mut object,
            &mut table,
            &expected,
            &CancellationToken::new(),
        )
        .unwrap();
        let mut encoded = fs::read(&table_path).unwrap();
        match defect {
            "version" => encoded[7] = b'1',
            "header-hash" => encoded[8] = if encoded[8] == b'0' { b'1' } else { b'0' },
            "header-size" => encoded[72] ^= 1,
            "count" => encoded[80] ^= 1,
            "truncated" => encoded.truncate(83),
            "trailing" => encoded.push(0),
            "chunk" => encoded[120] ^= 1,
            "object-length" => {
                data.pop();
            }
            "object-chunk" => {
                *data.last_mut().unwrap() ^= 1;
            }
            "whole-hash" => {
                data[0] ^= 1;
                encoded[88..120].copy_from_slice(blake3::hash(&data[..CHUNK_SIZE]).as_bytes());
            }
            "reference-size" => expected.size += 1,
            _ => unreachable!(),
        }
        fs::write(&object_path, &data).unwrap();
        fs::write(&table_path, &encoded).unwrap();
        let before = source_stat(&object_path);
        let table_before = source_stat(&table_path);
        let result = check_manifest_read_only(
            &mut object,
            &mut table,
            &expected,
            &CancellationToken::new(),
        );
        assert!(result.is_err(), "accepted {defect}");
        if defect == "whole-hash" {
            assert!(matches!(
                result,
                Err(FileError::Integrity("whole file hash or length"))
            ));
        }
        assert_eq!(source_stat(&object_path), before);
        assert_eq!(source_stat(&table_path), table_before);
    }
}

#[test]
fn checker_requires_readable_regular_descriptors_and_honors_precancellation() {
    let dir = tempfile::tempdir().unwrap();
    let object_path = dir.path().join("object");
    let table_path = dir.path().join("candidate");
    fs::write(&object_path, b"readonly").unwrap();
    let expected = expected(b"readonly");
    let mut object = File::open(&object_path).unwrap();
    let mut table = candidate(&table_path);
    write_manifest_from_object(
        &mut object,
        &mut table,
        &expected,
        &CancellationToken::new(),
    )
    .unwrap();
    let before = source_stat(&object_path);
    let table_before = source_stat(&table_path);
    let mut unreadable_object = OpenOptions::new().write(true).open(&object_path).unwrap();
    let mut unreadable_manifest = OpenOptions::new().write(true).open(&table_path).unwrap();
    assert!(matches!(
        check_manifest_read_only(
            &mut unreadable_object,
            &mut table,
            &expected,
            &CancellationToken::new()
        ),
        Err(FileError::Invalid(_))
    ));
    assert!(matches!(
        check_manifest_read_only(
            &mut object,
            &mut unreadable_manifest,
            &expected,
            &CancellationToken::new()
        ),
        Err(FileError::Invalid(_))
    ));
    let mut directory = File::open(dir.path()).unwrap();
    assert!(matches!(
        check_manifest_read_only(
            &mut directory,
            &mut table,
            &expected,
            &CancellationToken::new()
        ),
        Err(FileError::Invalid(_))
    ));
    assert!(matches!(
        check_manifest_read_only(
            &mut object,
            &mut directory,
            &expected,
            &CancellationToken::new()
        ),
        Err(FileError::Invalid(_))
    ));
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(matches!(
        check_manifest_read_only(&mut object, &mut table, &expected, &cancel),
        Err(FileError::Cancelled)
    ));
    assert_eq!(source_stat(&object_path), before);
    assert_eq!(source_stat(&table_path), table_before);
}

#[test]
fn generation_rejects_nonregular_fds_without_creating_a_store_or_writing_output() {
    let dir = tempfile::tempdir().unwrap();
    let object_path = dir.path().join("object");
    let table_path = dir.path().join("candidate");
    fs::write(&object_path, b"").unwrap();
    let mut object = File::open(&object_path).unwrap();
    let mut table = candidate(&table_path);
    let mut directory = File::open(dir.path()).unwrap();
    assert!(matches!(
        write_manifest_from_object(
            &mut directory,
            &mut table,
            &expected(b""),
            &CancellationToken::new()
        ),
        Err(FileError::Invalid(_))
    ));
    assert!(matches!(
        write_manifest_from_object(
            &mut object,
            &mut directory,
            &expected(b""),
            &CancellationToken::new()
        ),
        Err(FileError::Invalid(_))
    ));
    assert_eq!(object.metadata().unwrap().len(), 0);
    assert_eq!(table.metadata().unwrap().len(), 0);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
}

// This measures actual reads between acquiring and releasing the exclusive
// CAS gate. Allow scheduling skew while detecting scans of all sibling spans.
#[test]
#[ignore = "isolated large-object I/O regression with an exclusive release"]
fn first_corrupt_chunk_stops_sibling_reads_under_exclusive_release() {
    use std::io::Write;
    use weft_core::{
        diagnostics::{
            Outcome,
            file_io::{self, Counter, Task, TaskKind},
        },
        files::FileStore,
    };
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let source = root.path().join("source");
    let len = 256 * CHUNK_SIZE as u64;
    fs::File::create(&source).unwrap().set_len(len).unwrap();
    let expected = store.import_file(&source).unwrap();
    let object = store.ready_path(&expected.hash).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&object)
        .unwrap()
        .write_all(&[1])
        .unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    let error = task
        .context()
        .scope_sync(|| store.try_release_exact(&expected));
    assert!(error.is_err());
    drop(error);
    task.finish(Outcome::Failed, true);
    let done = file_io::snapshot()
        .completed
        .into_iter()
        .find(|s| s.run_id == run)
        .unwrap();
    let read = done.count(Counter::ReadBytes);
    println!(
        "file_bytes={len} actual_read={read} chunks={} cores={:?}",
        read / CHUNK_SIZE as u64,
        std::thread::available_parallelism()
    );
    assert_eq!(done.count(Counter::WholeHashCompleted), 0);
    assert!(object.exists());
    assert!(store.acquire_use().is_ok());
    assert!(read >= CHUNK_SIZE as u64 && read < len / 2);
}
