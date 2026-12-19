use crate::{
    ACTIVE_FILE, HISTORY_FILES, MAX_FILE_BYTES, MAX_RECORD_BYTES,
    file::{FileSink, Sink, log_path},
    record::Record,
};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
};

fn full_record(sequence: usize) -> Record {
    let mut record = format!("{{\"sequence\":{sequence},\"padding\":\"").into_bytes();
    record.resize(MAX_RECORD_BYTES - Record::TRAILER_LEN - 1, b'x');
    record.push(b'"');
    let record = Record::new(record).expect("record with room for eviction count");
    assert_eq!(record.len(), MAX_RECORD_BYTES);
    record
}

#[test]
fn real_files_rotate_at_the_fixed_budget_and_retain_four_complete_histories() {
    let directory = tempfile::tempdir().expect("log directory");
    let mut sink = FileSink::open(directory.path()).expect("open writer");
    let per_file = MAX_FILE_BYTES as usize / MAX_RECORD_BYTES;
    assert_eq!(per_file * MAX_RECORD_BYTES, MAX_FILE_BYTES as usize);
    // Write through the production sink at the production 20 MiB/4-history budget.
    // This bypasses producer admission to measure rotation independently of drops.
    let last = (HISTORY_FILES + 1) * per_file;
    for sequence in 0..=last {
        sink.append(full_record(sequence)).expect("append record");
        if sequence == per_file - 1 {
            assert_eq!(
                fs::metadata(directory.path().join(ACTIVE_FILE))
                    .expect("stat active")
                    .len(),
                MAX_FILE_BYTES
            );
            assert!(
                !log_path(directory.path(), 1).exists(),
                "exactly-full file stays active"
            );
        }
    }
    sink.finish().expect("sync records");
    drop(sink);

    // Five files remain: the active line and the four newest complete segments.
    assert_eq!(
        fs::read_dir(directory.path()).expect("list logs").count(),
        HISTORY_FILES + 2
    );
    for history in 1..=HISTORY_FILES {
        let path = log_path(directory.path(), history);
        assert_eq!(
            fs::metadata(&path).expect("stat history").len(),
            MAX_FILE_BYTES
        );
        let first = (HISTORY_FILES + 1 - history) * per_file;
        let mut reader = BufReader::new(File::open(path).expect("open history"));
        let mut line = Vec::new();
        for sequence in first..first + per_file {
            line.clear();
            assert_eq!(
                reader.read_until(b'\n', &mut line).expect("read history"),
                MAX_RECORD_BYTES
            );
            assert_eq!(line.last(), Some(&b'\n'));
            let value: serde_json::Value = serde_json::from_slice(&line).expect("whole JSON line");
            assert_eq!(value["sequence"].as_u64(), Some(sequence as u64));
            assert_eq!(value["overwritten_files"], 0);
        }
        line.clear();
        assert_eq!(reader.read_until(b'\n', &mut line).expect("history end"), 0);
    }
    let active = super::records(&directory.path().join(ACTIVE_FILE));
    assert_eq!(active.len(), 1);
    assert_eq!(active[0]["sequence"].as_u64(), Some(last as u64));
    assert_eq!(active[0]["overwritten_files"], 1);

    let mut reopened = FileSink::open(directory.path()).expect("reopen after lock release");
    reopened
        .append(full_record(last + 1))
        .expect("append after reopen");
    reopened.finish().expect("sync reopened log");
    drop(reopened);
    let active = super::records(&directory.path().join(ACTIVE_FILE));
    assert_eq!(active.len(), 2);
    assert_eq!(active[1]["sequence"].as_u64(), Some((last + 1) as u64));
    assert_eq!(active[1]["overwritten_files"], 0);
}

#[test]
fn crossing_the_byte_boundary_moves_a_whole_record() {
    let directory = tempfile::tempdir().expect("log directory");
    let mut file = File::create(directory.path().join(ACTIVE_FILE)).expect("seed active");
    let full = full_record(0).render(0);
    let per_file = MAX_FILE_BYTES as usize / MAX_RECORD_BYTES;
    for _ in 0..per_file - 1 {
        file.write_all(&full).expect("seed complete line");
    }
    file.write_all(b"{}\n").expect("seed short line");
    file.sync_all().expect("sync seed");
    drop(file);
    let mut sink = FileSink::open(directory.path()).expect("open writer");
    sink.append(full_record(1)).expect("cross boundary");
    sink.finish().expect("sync rotation");
    drop(sink);
    assert_eq!(
        fs::metadata(log_path(directory.path(), 1))
            .expect("stat history")
            .len(),
        MAX_FILE_BYTES - MAX_RECORD_BYTES as u64 + 3
    );
    let active = super::records(&directory.path().join(ACTIVE_FILE));
    assert_eq!(active.len(), 1);
    assert_eq!(active[0]["sequence"], 1);
}

#[test]
fn incomplete_or_oversized_existing_files_are_rejected_without_repair() {
    for index in [0, HISTORY_FILES] {
        let directory = tempfile::tempdir().expect("log directory");
        let path = log_path(directory.path(), index);
        let partial = b"{\"partial\":";
        fs::write(&path, partial).expect("seed partial line");
        assert!(FileSink::open(directory.path()).is_err());
        assert_eq!(fs::read(&path).expect("read unchanged file"), partial);
        fs::remove_file(&path).expect("remove test fixture");
        let file = File::create(&path).expect("seed oversized file");
        file.set_len(MAX_FILE_BYTES + 1).expect("set fixture size");
        drop(file);
        assert!(FileSink::open(directory.path()).is_err());
        assert_eq!(
            fs::metadata(&path).expect("stat unchanged file").len(),
            MAX_FILE_BYTES + 1
        );
    }
}

#[cfg(unix)]
#[test]
fn known_log_paths_must_be_regular_files_and_do_not_follow_symlinks() {
    use std::os::unix::fs::symlink;
    for name in [ACTIVE_FILE, "host.1.jsonl", "host.lock"] {
        let directory = tempfile::tempdir().expect("log directory");
        let outside = tempfile::NamedTempFile::new().expect("outside file");
        fs::write(outside.path(), b"outside\n").expect("seed outside");
        let path = directory.path().join(name);
        symlink(outside.path(), &path).expect("symlink fixture");
        assert!(FileSink::open(directory.path()).is_err());
        assert_eq!(
            fs::read(outside.path()).expect("outside remains"),
            b"outside\n"
        );
        assert!(
            fs::symlink_metadata(&path)
                .expect("link remains")
                .file_type()
                .is_symlink()
        );
        fs::remove_file(&path).expect("remove test symlink");
        fs::create_dir(&path).expect("directory fixture");
        assert!(FileSink::open(directory.path()).is_err());
        assert!(path.is_dir());
    }
}

#[test]
fn named_file_sink_rotates_under_its_own_prefix_without_touching_peer_files() {
    let directory = tempfile::tempdir().expect("log directory");
    let peer = directory.path().join("host-green.jsonl");
    fs::write(&peer, b"{\"peer\":true}\n").expect("seed peer active file");

    let active_blue = directory.path().join("host-blue.jsonl");
    let mut file = File::create(&active_blue).expect("seed blue active");
    let full = full_record(0).render(0);
    let per_file = MAX_FILE_BYTES as usize / MAX_RECORD_BYTES;
    for _ in 0..per_file - 1 {
        file.write_all(&full).expect("seed complete line");
    }
    file.write_all(b"{}\n").expect("seed short line");
    file.sync_all().expect("sync seed");
    drop(file);

    let mut sink =
        FileSink::open_named(directory.path(), "host-blue.lock", "host-blue").expect("open blue");
    sink.append(full_record(7)).expect("rotate blue");
    sink.finish().expect("sync blue");
    drop(sink);

    assert!(directory.path().join("host-blue.1.jsonl").is_file());
    let active = super::records(&active_blue);
    assert_eq!(active.len(), 1);
    assert_eq!(active[0]["sequence"].as_u64(), Some(7));
    assert_eq!(
        fs::read(&peer).expect("peer untouched"),
        b"{\"peer\":true}\n"
    );
}
