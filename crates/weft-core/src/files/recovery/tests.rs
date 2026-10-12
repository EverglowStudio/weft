//! Source-only real temporary-CAS contracts. Fault injection is cfg(test)-only,
//! at fixed sync/cancellation boundaries; no business success is synthesized.
#![cfg(unix)]

use super::*;
use std::os::unix::fs::symlink;

struct Cas {
    root: tempfile::TempDir,
    store: FileStore,
    manifest: Manifest,
    bytes: Vec<u8>,
    blob: PathBuf,
    table: PathBuf,
}

impl Cas {
    fn new(state: RecoveryState) -> Self {
        let root = tempfile::tempdir().unwrap();
        let bytes = (0..super::super::CHUNK_SIZE * 2 + 37)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        let input = root.path().join("input");
        fs::write(&input, &bytes).unwrap();
        let store = FileStore::open(root.path().join("cas")).unwrap();
        let manifest = store.import_file(input).unwrap();
        let blob = store.object_path(&manifest.hash).unwrap();
        let table = store.manifest_path(&manifest.hash).unwrap();
        // Deliberately omit fsync, representing only an interrupted name state.
        // Recovery must perform its own durability; this is not a crash test.
        if state != RecoveryState::Complete {
            fs::remove_file(&blob).unwrap();
        }
        if state == RecoveryState::BothMissing {
            fs::remove_file(&table).unwrap();
        }
        Self {
            root,
            store,
            manifest,
            bytes,
            blob,
            table,
        }
    }

    fn guard(&self) -> HeldRecoveryGuard {
        self.store
            .try_recover_exact(&self.manifest, &CancellationToken::new())
            .unwrap()
    }

    fn independent(&self) -> FileStore {
        FileStore::open(self.root.path().join("cas")).unwrap()
    }

    fn assert_missing(&self) {
        for path in [&self.blob, &self.table] {
            assert_eq!(
                fs::symlink_metadata(path).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        }
    }
}

fn states() -> [RecoveryState; 3] {
    [
        RecoveryState::Complete,
        RecoveryState::BlobMissing,
        RecoveryState::BothMissing,
    ]
}

fn assert_busy(cas: &Cas) {
    for store in [&cas.store, &cas.independent()] {
        assert!(matches!(store.acquire_use(), Err(FileError::Busy)));
        assert!(matches!(store.writer(), Err(FileError::Busy)));
        assert!(matches!(
            store.try_recover_exact(&cas.manifest, &CancellationToken::new()),
            Err(FileError::Busy)
        ));
    }
}

fn assert_release_error(error: FileError, stage: ReleaseStage, state: ExactFileState) -> FileError {
    let FileError::Release {
        stage: actual_stage,
        state: actual_state,
        source,
    } = error
    else {
        panic!("expected typed release error");
    };
    assert_eq!(actual_stage, stage);
    assert_eq!(actual_state, state);
    *source
}

#[test]
fn three_held_states_finish_once_and_preserve_unrelated_names_and_locks() {
    for initial in states() {
        let cas = Cas::new(initial);
        let other_input = cas.root.path().join("other-input");
        fs::write(&other_input, b"unrelated object").unwrap();
        let other = cas.store.import_file(other_input).unwrap();
        let staging = cas.root.path().join("cas/staging/keep");
        let progress = cas.root.path().join("cas/progress/keep");
        fs::write(&staging, b"staging").unwrap();
        fs::write(&progress, b"progress").unwrap();
        let mut guard = cas.guard();
        assert_eq!(guard.manifest(), &cas.manifest);
        assert_eq!(guard.observe().unwrap(), initial);
        assert_busy(&cas);
        let result = guard.finish(&CancellationToken::new()).unwrap();
        assert_eq!(
            result,
            RecoveredFile {
                manifest: cas.manifest.clone(),
                initial_state: initial
            }
        );
        assert_eq!(guard.observe().unwrap(), RecoveryState::BothMissing);
        cas.assert_missing();
        assert_busy(&cas);
        assert!(guard.finish(&CancellationToken::new()).is_err());
        assert_busy(&cas);
        assert_eq!(fs::read(staging).unwrap(), b"staging");
        assert_eq!(fs::read(progress).unwrap(), b"progress");
        assert_eq!(
            fs::read(cas.store.object_path(&other.hash).unwrap()).unwrap(),
            b"unrelated object"
        );
        for name in [
            "objects",
            "manifests",
            "progress",
            "staging",
            "use.lock",
            "writer.lock",
        ] {
            assert!(fs::symlink_metadata(cas.root.path().join("cas").join(name)).is_ok());
        }
        drop(guard);
        drop(cas.independent().acquire_use().unwrap());
    }
}

#[test]
fn both_missing_without_shards_syncs_existing_anchors_without_creating_directories() {
    let root = tempfile::tempdir().unwrap();
    let store = FileStore::open(root.path().join("cas")).unwrap();
    let expected = Manifest {
        hash: blake3::hash(b"absent").to_hex().to_string(),
        size: 6,
    };
    let object = store.object_path(&expected.hash).unwrap();
    let table = store.manifest_path(&expected.hash).unwrap();
    for path in [&object, &table] {
        assert_eq!(
            fs::symlink_metadata(path.parent().unwrap())
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    }
    let mut guard = store
        .try_recover_exact(&expected, &CancellationToken::new())
        .unwrap();
    assert_eq!(guard.observe().unwrap(), RecoveryState::BothMissing);
    assert_eq!(
        guard
            .finish(&CancellationToken::new())
            .unwrap()
            .initial_state,
        RecoveryState::BothMissing
    );
    for path in [&object, &table] {
        assert_eq!(
            fs::symlink_metadata(path.parent().unwrap())
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );
    }
}

#[test]
fn normal_exact_release_still_rejects_missing_states_without_repair() {
    for initial in [RecoveryState::BlobMissing, RecoveryState::BothMissing] {
        let cas = Cas::new(initial);
        let expected = if initial == RecoveryState::BlobMissing {
            ExactFileState::BlobMissing
        } else {
            ExactFileState::BothMissing
        };
        let error = cas.store.try_release_exact(&cas.manifest).unwrap_err();
        assert_release_error(error, ReleaseStage::Validate, expected);
        drop(cas.store.acquire_use().unwrap());
        assert_eq!(cas.guard().observe().unwrap(), initial);
        assert_eq!(cas.table.exists(), initial == RecoveryState::BlobMissing);
    }
}

#[test]
fn complete_requires_whole_bytes_and_chunk_table_verification() {
    for corrupt_table in [false, true] {
        let cas = Cas::new(RecoveryState::Complete);
        let path = if corrupt_table { &cas.table } else { &cas.blob };
        let mut bytes = fs::read(path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        fs::write(path, bytes).unwrap();
        assert!(
            cas.store
                .try_recover_exact(&cas.manifest, &CancellationToken::new())
                .is_err()
        );
        assert!(cas.blob.is_file());
        assert!(cas.table.is_file());
        drop(cas.store.acquire_use().unwrap());
    }
}

#[test]
fn missing_blob_requires_strict_surviving_manifest_envelope() {
    for corruption in 0..6 {
        let cas = Cas::new(RecoveryState::BlobMissing);
        let mut bytes = fs::read(&cas.table).unwrap();
        match corruption {
            0 => bytes[0] ^= 1,
            1 => bytes[8] = if bytes[8] == b'a' { b'b' } else { b'a' },
            2 => bytes[72..80].copy_from_slice(&(cas.manifest.size + 1).to_le_bytes()),
            3 => bytes[80..88].copy_from_slice(&0_u64.to_le_bytes()),
            4 => {
                bytes.pop();
            }
            5 => bytes.push(0),
            _ => unreachable!(),
        }
        fs::write(&cas.table, &bytes).unwrap();
        assert!(
            cas.store
                .try_recover_exact(&cas.manifest, &CancellationToken::new())
                .is_err()
        );
        assert_eq!(fs::read(&cas.table).unwrap(), bytes);
        assert!(!cas.blob.exists());
        drop(cas.store.acquire_use().unwrap());
    }
}

#[test]
fn object_only_wrong_size_and_non_regular_names_are_rejected() {
    let cas = Cas::new(RecoveryState::Complete);
    fs::remove_file(&cas.table).unwrap();
    let error = cas
        .store
        .try_recover_exact(&cas.manifest, &CancellationToken::new())
        .unwrap_err();
    assert_release_error(
        error,
        ReleaseStage::Validate,
        ExactFileState::ManifestMissing,
    );
    assert_eq!(fs::read(&cas.blob).unwrap(), cas.bytes);
    for state in [RecoveryState::Complete, RecoveryState::BlobMissing] {
        let cas = Cas::new(state);
        let wrong = Manifest {
            size: cas.manifest.size + 1,
            ..cas.manifest.clone()
        };
        assert!(
            cas.store
                .try_recover_exact(&wrong, &CancellationToken::new())
                .is_err()
        );
    }
    for directory in [false, true] {
        let cas = Cas::new(RecoveryState::BlobMissing);
        fs::remove_file(&cas.table).unwrap();
        if directory {
            fs::create_dir(&cas.table).unwrap();
        } else {
            symlink(cas.root.path().join("input"), &cas.table).unwrap();
        }
        assert!(
            cas.store
                .try_recover_exact(&cas.manifest, &CancellationToken::new())
                .is_err()
        );
        assert_eq!(fs::read(cas.root.path().join("input")).unwrap(), cas.bytes);
        drop(cas.store.acquire_use().unwrap());
    }
}

#[test]
fn identical_same_name_replacement_is_not_adopted() {
    for (state, replace_blob) in [
        (RecoveryState::Complete, true),
        (RecoveryState::Complete, false),
        (RecoveryState::BlobMissing, false),
    ] {
        let cas = Cas::new(state);
        let mut guard = cas.guard();
        let target = if replace_blob { &cas.blob } else { &cas.table };
        let bytes = fs::read(target).unwrap();
        let replacement = cas.root.path().join("replacement");
        fs::write(&replacement, &bytes).unwrap();
        fs::rename(replacement, target).unwrap();
        assert!(guard.observe().is_err());
        assert!(guard.finish(&CancellationToken::new()).is_err());
        assert_eq!(fs::read(target).unwrap(), bytes);
        assert_busy(&cas);
    }
}

#[test]
fn completed_guard_cannot_remove_later_recreated_names() {
    let cas = Cas::new(RecoveryState::Complete);
    let table = fs::read(&cas.table).unwrap();
    let mut guard = cas.guard();
    guard.finish(&CancellationToken::new()).unwrap();
    fs::write(&cas.blob, &cas.bytes).unwrap();
    fs::write(&cas.table, &table).unwrap();
    assert!(guard.observe().is_err());
    assert!(guard.finish(&CancellationToken::new()).is_err());
    assert_eq!(fs::read(&cas.blob).unwrap(), cas.bytes);
    assert_eq!(fs::read(&cas.table).unwrap(), table);
}

#[test]
fn reappeared_names_and_recreated_directories_are_not_removed() {
    for state in [RecoveryState::BlobMissing, RecoveryState::BothMissing] {
        let cas = Cas::new(state);
        let mut guard = cas.guard();
        fs::write(&cas.blob, &cas.bytes).unwrap();
        assert!(guard.observe().is_err());
        assert!(guard.finish(&CancellationToken::new()).is_err());
        assert_eq!(fs::read(&cas.blob).unwrap(), cas.bytes);
    }
    let cas = Cas::new(RecoveryState::BothMissing);
    let mut guard = cas.guard();
    let parent = cas.blob.parent().unwrap();
    let old = cas.root.path().join("old-shard");
    fs::rename(parent, &old).unwrap();
    fs::create_dir(parent).unwrap();
    assert!(guard.observe().is_err());
    assert!(guard.finish(&CancellationToken::new()).is_err());
    assert!(old.is_dir());
    assert!(parent.is_dir());
}

#[test]
fn unexpected_disappearance_is_observed_but_not_silently_finished() {
    let cas = Cas::new(RecoveryState::Complete);
    let mut guard = cas.guard();
    fs::remove_file(&cas.blob).unwrap();
    assert_eq!(guard.observe().unwrap(), RecoveryState::BlobMissing);
    assert!(guard.finish(&CancellationToken::new()).is_err());
    assert!(cas.table.is_file());
    assert_busy(&cas);
}

#[test]
fn cancellation_before_start_preserves_names_and_consumes_only_this_attempt() {
    for state in states() {
        let cas = Cas::new(state);
        let stopped = CancellationToken::new();
        stopped.cancel();
        assert!(matches!(
            cas.store.try_recover_exact(&cas.manifest, &stopped),
            Err(FileError::Cancelled)
        ));
        let mut guard = cas.guard();
        let error = guard.finish(&stopped).unwrap_err();
        let source = assert_release_error(
            error,
            ReleaseStage::Validate,
            match state {
                RecoveryState::Complete => ExactFileState::BothPresent,
                RecoveryState::BlobMissing => ExactFileState::BlobMissing,
                RecoveryState::BothMissing => ExactFileState::BothMissing,
            },
        );
        assert!(matches!(source, FileError::Cancelled));
        assert_eq!(guard.observe().unwrap(), state);
        assert!(guard.finish(&CancellationToken::new()).is_err());
        assert_busy(&cas);
    }
}

#[test]
fn cancellation_after_critical_boundary_does_not_replace_actual_durable_result() {
    for state in states() {
        let cas = Cas::new(state);
        let mut guard = cas.guard();
        guard.fault = Some(Fault::CancelAfterBoundary);
        let stop = CancellationToken::new();
        let result = guard.finish(&stop).unwrap();
        assert!(stop.is_cancelled());
        assert_eq!(result.initial_state, state);
        cas.assert_missing();
        assert_eq!(guard.observe().unwrap(), RecoveryState::BothMissing);
        assert_busy(&cas);
    }
}

#[test]
fn sync_failures_keep_held_current_absence_and_never_become_success() {
    for state in states() {
        for stage in [
            ReleaseStage::SyncBlobParent,
            ReleaseStage::SyncManifestParent,
        ] {
            let cas = Cas::new(state);
            let mut guard = cas.guard();
            guard.fault = Some(Fault::Sync(stage));
            let error = guard.finish(&CancellationToken::new()).unwrap_err();
            let current =
                if stage == ReleaseStage::SyncBlobParent && state != RecoveryState::BothMissing {
                    RecoveryState::BlobMissing
                } else {
                    RecoveryState::BothMissing
                };
            let source = assert_release_error(
                error,
                stage,
                if current == RecoveryState::BlobMissing {
                    ExactFileState::BlobMissing
                } else {
                    ExactFileState::BothMissing
                },
            );
            assert!(
                matches!(source, FileError::Io(error) if error.kind() == io::ErrorKind::PermissionDenied)
            );
            assert_eq!(guard.observe().unwrap(), current);
            assert!(guard.finish(&CancellationToken::new()).is_err());
            assert_busy(&cas);
            drop(guard);
            // A newly acquired live guard must do fresh checks and durability.
            let mut resumed = cas.guard();
            assert_eq!(resumed.observe().unwrap(), current);
            assert_eq!(
                resumed
                    .finish(&CancellationToken::new())
                    .unwrap()
                    .initial_state,
                current
            );
            cas.assert_missing();
        }
    }
}

#[test]
fn writer_conflict_releases_the_new_exclusive_use_lock() {
    let cas = Cas::new(RecoveryState::Complete);
    let writer = cas.store.writer().unwrap();
    assert!(matches!(
        cas.store
            .try_recover_exact(&cas.manifest, &CancellationToken::new()),
        Err(FileError::Busy)
    ));
    drop(cas.store.acquire_use().unwrap());
    drop(writer);
    drop(cas.guard());
    assert_eq!(fs::read(&cas.blob).unwrap(), cas.bytes);
}
