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

#[test]
fn owned_stream_matches_manifest_across_frame_boundaries_without_copy_or_reread() {
    use weft_core::diagnostics::{
        Outcome,
        file_io::{self, Counter, Task, TaskKind},
    };

    for size in [
        0,
        CHUNK_SIZE - 1,
        CHUNK_SIZE,
        CHUNK_SIZE + 1,
        2 * CHUNK_SIZE + 193,
    ] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("stream.part");
        let root = temp.path().join("cas");
        let store = FileStore::open(&root).unwrap();
        let bytes: Vec<u8> = (0..size).map(|n| (n % 251) as u8).collect();
        let stop = CancellationToken::new();
        let task = Task::begin(TaskKind::Ingest, None);
        let run = task.run_id();
        let manifest = task.context().scope_sync(|| {
            let mut writer = store.create_owned_file(&source, size as u64).unwrap();
            // Frames are deliberately not aligned to 256 KiB manifest chunks.
            for frame in bytes.chunks(137_117) {
                writer.write(frame, &stop).unwrap();
            }
            let owned = writer.finish(&stop).unwrap();
            assert_eq!(
                owned.manifest().hash,
                blake3::hash(&bytes).to_hex().as_str()
            );
            assert!(store.open_reader(&owned.manifest().hash).is_err());
            store.seal_owned_stream_cancellable(owned, &stop).unwrap()
        });
        task.finish(Outcome::Succeeded, true);
        let observed = file_io::snapshot()
            .completed
            .into_iter()
            .find(|value| value.run_id == run)
            .unwrap();
        for count in [
            Counter::WholeHashPasses,
            Counter::WholeHashCompleted,
            Counter::ChunkHashPasses,
            Counter::ChunkHashCompleted,
        ] {
            assert_eq!(observed.count(count), 1);
        }
        for count in [
            Counter::WholeHashBytes,
            Counter::ChunkHashBytes,
            Counter::WriteBytes,
        ] {
            assert_eq!(observed.count(count), size as u64);
        }
        assert_eq!(observed.count(Counter::ReadBytes), 0);
        assert_eq!(observed.count(Counter::CopyPasses), 0);
        assert_eq!(
            fs::metadata(&source).unwrap().ino(),
            fs::metadata(object(&root, &manifest.hash)).unwrap().ino()
        );
        for (index, chunk) in bytes.chunks(CHUNK_SIZE).enumerate() {
            let page = store.manifest_page(&manifest.hash, index as u64).unwrap();
            assert_eq!(page.chunk_hashes[0], *blake3::hash(chunk).as_bytes());
        }
        fs::remove_file(&source).unwrap();
        drop(store);
        let reopened = FileStore::open(&root).unwrap();
        assert_eq!(
            read_all(&mut reopened.open_reader(&manifest.hash).unwrap()),
            bytes
        );
        assert!(reopened.ready_path(&manifest.hash).is_ok());
    }
}

#[test]
fn owned_stream_incomplete_overflow_cancel_and_mutated_candidates_never_publish() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let bytes = b"complete owned bytes";
    let stop = CancellationToken::new();
    let mut short = store
        .create_owned_file(temp.path().join("short"), bytes.len() as u64)
        .unwrap();
    short.write(&bytes[..3], &stop).unwrap();
    assert!(
        store
            .create_owned_file(temp.path().join("short"), 0)
            .is_err()
    );
    assert!(matches!(
        store.create_owned_file(root.join("objects").join("unpublished"), 0),
        Err(FileError::Invalid(_))
    ));
    assert!(matches!(short.finish(&stop), Err(FileError::Integrity(_))));
    let mut long = store
        .create_owned_file(temp.path().join("long"), 3)
        .unwrap();
    assert!(matches!(
        long.write(bytes, &stop),
        Err(FileError::Integrity(_))
    ));
    assert!(long.write(b"abc", &stop).is_err());
    assert!(long.finish(&stop).is_err());
    let mut cancelled = store
        .create_owned_file(temp.path().join("cancelled"), bytes.len() as u64)
        .unwrap();
    cancelled.write(bytes, &stop).unwrap();
    let cancelled_stop = CancellationToken::new();
    cancelled_stop.cancel();
    assert!(matches!(
        cancelled.finish(&cancelled_stop),
        Err(FileError::Cancelled)
    ));

    for replace_inode in [false, true] {
        let source = temp.path().join(format!("mutated-{replace_inode}"));
        let mut writer = store
            .create_owned_file(&source, bytes.len() as u64)
            .unwrap();
        writer.write(bytes, &stop).unwrap();
        let owned = writer.finish(&stop).unwrap();
        if replace_inode {
            fs::rename(&source, source.with_extension("old")).unwrap();
        }
        fs::write(&source, vec![0; bytes.len()]).unwrap();
        assert!(matches!(
            store.seal_owned_stream_cancellable(owned, &stop),
            Err(FileError::Integrity(_))
        ));
    }
    assert!(
        store
            .open_reader(blake3::hash(bytes).to_hex().as_str())
            .is_err()
    );
    assert!(fs::read_dir(root.join("staging")).unwrap().next().is_none());
    assert_eq!(fs::read(temp.path().join("short")).unwrap(), &bytes[..3]);
}

#[test]
fn owned_stream_dedup_verifies_the_existing_object_exactly_once() {
    use weft_core::diagnostics::{
        Outcome,
        file_io::{self, Counter, Task, TaskKind},
    };

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let bytes: Vec<u8> = (0..2 * CHUNK_SIZE + 193).map(|n| (n % 251) as u8).collect();
    let seed = temp.path().join("seed");
    fs::write(&seed, &bytes).unwrap();
    let expected = store.import_file(&seed).unwrap();
    let path = store.ready_path(&expected.hash).unwrap();
    let inode = fs::metadata(&path).unwrap().ino();
    let recovery = temp.path().join("duplicate");
    let stop = CancellationToken::new();
    let mut writer = store.create_owned_file(&recovery, expected.size).unwrap();
    writer.write(&bytes, &stop).unwrap();
    let owned = writer.finish(&stop).unwrap();
    assert_eq!(owned.manifest(), &expected);

    // Isolate sealing from the writer's incremental hashes and the final readiness check.
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    let sealed = task
        .context()
        .scope_sync(|| store.seal_owned_stream_cancellable(owned, &stop))
        .unwrap();
    task.finish(Outcome::Succeeded, true);
    let observed = file_io::snapshot()
        .completed
        .into_iter()
        .find(|value| value.run_id == run)
        .unwrap();
    assert_eq!(sealed, expected);
    assert_eq!(observed.count(Counter::DedupHits), 1);
    assert_eq!(observed.count(Counter::ReadBytes), expected.size);
    assert_eq!(observed.count(Counter::WholeHashBytes), expected.size);
    assert_eq!(observed.count(Counter::ChunkHashBytes), expected.size);
    assert_eq!(observed.count(Counter::WholeHashPasses), 1);
    assert_eq!(observed.count(Counter::WholeHashCompleted), 1);
    assert_eq!(observed.count(Counter::ChunkHashPasses), 1);
    assert_eq!(observed.count(Counter::ChunkHashCompleted), 1);
    assert_eq!(observed.count(Counter::CopyPasses), 0);
    assert_eq!(observed.count(Counter::WriteBytes), 0);
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
    assert_eq!(fs::read(recovery).unwrap(), bytes);
    drop(store);
    let reopened = FileStore::open(&root).unwrap();
    assert_eq!(reopened.ready_path(&expected.hash).unwrap(), path);
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn owned_stream_dedup_survives_prior_manifest_link_cleanup() {
    use tracing_subscriber::{Layer, Registry, layer::SubscriberExt};
    use weft_core::diagnostics::{
        Outcome,
        file_io::{self, Counter, Phase, Task, TaskKind},
    };

    // Phase completion runs synchronously before control returns to the seal.
    // Unlink the previous publisher's scratch at each identity check in turn.
    struct Cleanup(Phase, PathBuf);
    impl Layer<Registry> for Cleanup {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, Registry>,
        ) {
            if event.metadata().target() != "weft.file_io"
                || *event.metadata().level() != tracing::Level::DEBUG
            {
                return;
            }
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    if field.name() == "phase" && format!("{value:?}") == format!("{:?}", self.0) {
                        fs::remove_file(&self.1).unwrap();
                    }
                },
            );
        }
    }

    for phase in [Phase::ManifestPublish, Phase::ObjectPublish] {
        let temp = tempfile::tempdir().unwrap();
        let store = FileStore::open(temp.path().join("cas")).unwrap();
        let bytes = vec![73; CHUNK_SIZE + 17];
        let seed = temp.path().join("seed");
        fs::write(&seed, &bytes).unwrap();
        let expected = store.import_file(seed).unwrap();
        let table = store
            .root()
            .join("manifests")
            .join(&expected.hash[..2])
            .join(&expected.hash[2..4])
            .join(&expected.hash);
        let alias = store.root().join("staging").join("prior-manifest.tmp");
        fs::hard_link(&table, &alias).unwrap();
        let before = fs::metadata(&table).unwrap();
        assert_eq!(before.nlink(), 2);

        let stop = CancellationToken::new();
        let recovery = temp.path().join("duplicate");
        let mut writer = store.create_owned_file(&recovery, expected.size).unwrap();
        writer.write(&bytes, &stop).unwrap();
        let owned = writer.finish(&stop).unwrap();
        let subscriber = Registry::default().with(Cleanup(phase, alias.clone()));
        let task =
            tracing::subscriber::with_default(subscriber, || Task::begin(TaskKind::Ingest, None));
        let run = task.run_id();
        let sealed = task
            .context()
            .scope_sync(|| store.seal_owned_stream_cancellable(owned, &stop));
        assert!(!alias.exists());
        let after = fs::metadata(&table).unwrap();
        assert_eq!(after.nlink(), 1);
        assert_eq!((after.dev(), after.ino()), (before.dev(), before.ino()));
        assert_eq!(sealed.unwrap(), expected);
        task.finish(Outcome::Succeeded, true);
        let observed = file_io::snapshot()
            .completed
            .into_iter()
            .find(|value| value.run_id == run)
            .unwrap();
        assert_eq!(observed.count(Counter::ReadBytes), expected.size);
        assert_eq!(observed.count(Counter::WholeHashBytes), expected.size);
        assert_eq!(observed.count(Counter::ChunkHashBytes), expected.size);
        assert_eq!(observed.count(Counter::DedupHits), 1);
        assert_eq!(fs::read(recovery).unwrap(), bytes);
        assert_eq!(
            fs::read(store.ready_path(&expected.hash).unwrap()).unwrap(),
            bytes
        );
    }
}

#[test]
fn owned_stream_only_completes_partial_pairs_with_valid_surviving_bytes() {
    #[derive(Clone, Copy)]
    enum Damage {
        Head,
        LastByte,
        Truncate,
    }

    for keep_object in [true, false] {
        for damage in [
            None,
            Some(Damage::Head),
            Some(Damage::LastByte),
            Some(Damage::Truncate),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let store = FileStore::open(temp.path().join("cas")).unwrap();
            let bytes = vec![43; CHUNK_SIZE + 13];
            let seed = temp.path().join("seed");
            fs::write(&seed, &bytes).unwrap();
            let expected = store.import_file(seed).unwrap();
            let object = store.ready_path(&expected.hash).unwrap();
            let table = store
                .root()
                .join("manifests")
                .join(&expected.hash[..2])
                .join(&expected.hash[2..4])
                .join(&expected.hash);
            let (survivor, missing) = if keep_object {
                (&object, &table)
            } else {
                (&table, &object)
            };
            fs::remove_file(missing).unwrap();
            let inode = fs::metadata(survivor).unwrap().ino();
            let mut retained = fs::read(survivor).unwrap();
            if let Some(damage) = damage {
                match damage {
                    Damage::Head => retained[8] ^= 1,
                    Damage::LastByte => *retained.last_mut().unwrap() ^= 1,
                    Damage::Truncate => retained.truncate(retained.len() - 1),
                }
                fs::write(survivor, &retained).unwrap();
            }

            let recovery = temp.path().join("duplicate");
            let stop = CancellationToken::new();
            let mut writer = store.create_owned_file(&recovery, expected.size).unwrap();
            writer.write(&bytes, &stop).unwrap();
            let result = store.seal_owned_stream_cancellable(writer.finish(&stop).unwrap(), &stop);
            if damage.is_none() {
                assert_eq!(result.unwrap(), expected);
                assert_eq!(store.ready_path(&expected.hash).unwrap(), object);
            } else {
                if !keep_object && matches!(damage, Some(Damage::Truncate)) {
                    assert!(matches!(
                        result,
                        Err(FileError::Invalid("persisted manifest bounds"))
                    ));
                } else {
                    assert!(matches!(result, Err(FileError::Integrity(_))));
                }
                assert!(!missing.exists());
            }
            assert_eq!(fs::metadata(survivor).unwrap().ino(), inode);
            assert_eq!(fs::read(survivor).unwrap(), retained);
            assert_eq!(fs::read(recovery).unwrap(), bytes);
        }
    }
}

#[test]
fn owned_stream_dedup_corruption_and_store_binding_keep_immutable_identity() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let bytes = vec![19; CHUNK_SIZE + 17];
    let stop = CancellationToken::new();
    let candidate = |name: &str| {
        let mut writer = store
            .create_owned_file(temp.path().join(name), bytes.len() as u64)
            .unwrap();
        writer.write(&bytes, &stop).unwrap();
        writer.finish(&stop).unwrap()
    };
    let first = store
        .seal_owned_stream_cancellable(candidate("first"), &stop)
        .unwrap();
    let path = object(&root, &first.hash);
    let inode = fs::metadata(&path).unwrap().ino();
    let mut reader = store.open_reader(&first.hash).unwrap();
    assert_eq!(
        store
            .seal_owned_stream_cancellable(candidate("same"), &stop)
            .unwrap(),
        first
    );
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
    assert_eq!(read_all(&mut reader), bytes);
    let other = FileStore::open(temp.path().join("other-cas")).unwrap();
    assert!(matches!(
        other.seal_owned_stream_cancellable(candidate("wrong-store"), &stop),
        Err(FileError::Invalid(_))
    ));
    assert!(other.open_reader(&first.hash).is_err());
    let mut corrupt = bytes.clone();
    corrupt[13] ^= 1;
    fs::write(&path, &corrupt).unwrap();
    assert!(matches!(
        store.seal_owned_stream_cancellable(candidate("corrupt"), &stop),
        Err(FileError::Integrity(_))
    ));
    assert_eq!(fs::read(&path).unwrap(), corrupt);
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
}

#[test]
#[ignore = "requires WEFT_P21_RECOVERY_VOLUME on an explicitly supplied different filesystem"]
fn owned_stream_cross_device_recovery_counts_both_writes_without_rehashing() {
    use weft_core::diagnostics::{
        Outcome,
        file_io::{self, Counter, Task, TaskKind},
    };

    let recovery_volume = std::env::var_os("WEFT_P21_RECOVERY_VOLUME")
        .expect("an existing writable directory on a different filesystem is required");
    let temp = tempfile::tempdir().unwrap();
    let recovery = tempfile::tempdir_in(recovery_volume).unwrap();
    assert_ne!(
        fs::metadata(temp.path()).unwrap().dev(),
        fs::metadata(recovery.path()).unwrap().dev()
    );
    let store = FileStore::open(temp.path().join("cas")).unwrap();
    let path = recovery.path().join("stream.part");
    let bytes = vec![37; CHUNK_SIZE + 3];
    let task = Task::begin(TaskKind::Ingest, None);
    let run = task.run_id();
    let manifest = task.context().scope_sync(|| {
        let stop = CancellationToken::new();
        let mut writer = store.create_owned_file(&path, bytes.len() as u64).unwrap();
        writer.write(&bytes, &stop).unwrap();
        store
            .seal_owned_stream_cancellable(writer.finish(&stop).unwrap(), &stop)
            .unwrap()
    });
    task.finish(Outcome::Succeeded, true);
    let observed = file_io::snapshot()
        .completed
        .into_iter()
        .find(|v| v.run_id == run)
        .unwrap();
    assert_eq!(observed.count(Counter::WriteBytes), 2 * bytes.len() as u64);
    assert_eq!(observed.count(Counter::WholeHashBytes), bytes.len() as u64);
    assert_eq!(observed.count(Counter::ChunkHashBytes), bytes.len() as u64);
    assert_eq!(observed.count(Counter::WholeHashPasses), 1);
    assert_eq!(observed.count(Counter::ChunkHashPasses), 1);
    assert_eq!(observed.count(Counter::ReadBytes), 0);
    assert_eq!(observed.count(Counter::CopyPasses), 0);
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert_eq!(
        read_all(&mut store.open_reader(&manifest.hash).unwrap()),
        bytes
    );
}
