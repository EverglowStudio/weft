use super::*;
use futures::future::BoxFuture;
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::PathBuf,
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::Notify,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(10);

struct Cas {
    directory: tempfile::TempDir,
    store: FileStore,
    manifest: Manifest,
    bytes: Vec<u8>,
}

impl Cas {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let bytes = (0..CHUNK_SIZE * 2 + 37)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let source = directory.path().join("source");
        fs::write(&source, &bytes).unwrap();
        let store = FileStore::open(directory.path().join("cas")).unwrap();
        let manifest = store.import_file(source).unwrap();
        Self {
            directory,
            store,
            manifest,
            bytes,
        }
    }

    fn reopen(&self) -> FileStore {
        FileStore::open(self.directory.path().join("cas")).unwrap()
    }

    fn names(&self) -> (PathBuf, PathBuf) {
        (
            self.store.object_path(&self.manifest.hash).unwrap(),
            self.store.manifest_path(&self.manifest.hash).unwrap(),
        )
    }

    fn assert_present(&self) {
        let (blob, _) = self.names();
        assert_eq!(fs::read(blob).unwrap(), self.bytes);
        assert_eq!(
            self.store.manifest(&self.manifest.hash).unwrap(),
            self.manifest
        );
    }
}

fn assert_busy(store: &FileStore, manifest: &Manifest) {
    assert!(matches!(
        store.try_release_exact(manifest),
        Err(FileError::Busy)
    ));
}

fn assert_bytes(reader: &mut FileReader, bytes: &[u8]) {
    let mut actual = Vec::new();
    while actual.len() < bytes.len() {
        let chunk = reader
            .read_at(actual.len() as u64, bytes.len() as u64)
            .unwrap();
        assert!(!chunk.is_empty());
        actual.extend_from_slice(&chunk);
    }
    assert_eq!(actual, bytes);
    assert!(
        reader
            .read_at(bytes.len() as u64, bytes.len() as u64)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn clone_and_independent_readers_hold_use_until_the_last_descriptor_closes() {
    let cas = Cas::new();
    let independent = cas.reopen();
    let mut first = cas.store.open_reader(&cas.manifest.hash).unwrap();
    let mut second = cas.store.clone().open_reader(&cas.manifest.hash).unwrap();
    let mut third = independent.open_reader(&cas.manifest.hash).unwrap();
    assert_eq!(cas.store.pin_count(&cas.manifest.hash).unwrap(), 2);
    assert_eq!(independent.pin_count(&cas.manifest.hash).unwrap(), 1);
    for reader in [&mut first, &mut second, &mut third] {
        assert_busy(&cas.store, &cas.manifest);
        assert_busy(&independent, &cas.manifest);
        assert_bytes(reader, &cas.bytes);
    }
    drop(first);
    assert_busy(&independent, &cas.manifest);
    drop(second);
    assert_eq!(cas.store.pin_count(&cas.manifest.hash).unwrap(), 0);
    assert_busy(&cas.store, &cas.manifest);
    drop(third);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
    cas.assert_present();
}

#[test]
fn independent_shared_acquisitions_do_not_upgrade_each_other() {
    let cas = Cas::new();
    let first = cas.store.acquire_use().unwrap();
    let second = cas.store.clone().acquire_use().unwrap();
    let third = cas.reopen().acquire_use().unwrap();
    drop(first);
    assert_busy(&cas.store, &cas.manifest);
    drop(second);
    assert_busy(&cas.store, &cas.manifest);
    drop(third);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
}

#[cfg(unix)]
#[test]
fn dropping_file_use_does_not_unlock_a_duplicated_descriptor() {
    use std::os::fd::AsFd;
    let cas = Cas::new();
    let usage = cas.store.acquire_use().unwrap();
    let duplicated = usage.as_fd().try_clone_to_owned().unwrap();
    drop(usage);
    assert_busy(&cas.reopen(), &cas.manifest);
    drop(duplicated);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
}

#[test]
fn exclusive_use_precedes_object_path_access_and_prevents_new_writers() {
    let cas = Cas::new();
    let guard = cas.store.try_release_exact(&cas.manifest).unwrap();
    let other = cas.reopen();
    // Neither bad hash nor missing object can be reached ahead of the gate.
    for hash in ["invalid", &"0".repeat(64), &cas.manifest.hash] {
        assert!(matches!(other.open_reader(hash), Err(FileError::Busy)));
    }
    assert!(matches!(other.acquire_use(), Err(FileError::Busy)));
    assert!(matches!(
        other.import_file(cas.directory.path().join("missing")),
        Err(FileError::Busy)
    ));
    let recovery = cas.directory.path().join("new-owned");
    assert!(matches!(
        other.create_owned_file(&recovery, 1),
        Err(FileError::Busy)
    ));
    assert!(!recovery.exists());
    assert_busy(&other, &cas.manifest);
    drop(guard);
    cas.assert_present();
}

#[test]
fn writer_conflict_returns_busy_and_releases_the_temporary_exclusive_gate() {
    let cas = Cas::new();
    let writer = cas.store.writer().unwrap();
    assert_busy(&cas.reopen(), &cas.manifest);
    let usage = cas.store.acquire_use().unwrap();
    cas.assert_present();
    drop(writer);
    assert_busy(&cas.store, &cas.manifest);
    drop(usage);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
}

#[test]
fn owned_writer_stopped_candidate_and_seal_hold_one_continuous_use() {
    let cas = Cas::new();
    let recovery = cas.directory.path().join("owned");
    let bytes = b"sequential owned output";
    let mut writer = cas
        .store
        .create_owned_file(&recovery, bytes.len() as u64)
        .unwrap();
    // No publication writer lock is held yet; the separate use lock is essential here.
    drop(cas.store.writer().unwrap());
    assert_busy(&cas.reopen(), &cas.manifest);
    writer.write(bytes, &CancellationToken::new()).unwrap();
    let candidate = writer.finish(&CancellationToken::new()).unwrap();
    assert_busy(&cas.reopen(), &cas.manifest);
    let expected = candidate.manifest().clone();
    let sealed = cas
        .reopen()
        .seal_owned_stream_cancellable(candidate, &CancellationToken::new())
        .unwrap();
    assert_eq!(sealed, expected);
    assert_eq!(
        fs::read(cas.store.ready_path(&sealed.hash).unwrap()).unwrap(),
        bytes
    );
    assert_eq!(fs::read(&recovery).unwrap(), bytes);
    assert_eq!(
        fs::read_dir(cas.store.root.join("staging"))
            .unwrap()
            .count(),
        0
    );
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
}

#[test]
fn cancelled_owned_work_retains_use_through_drop_and_preserves_recovery_bytes() {
    let cas = Cas::new();
    let recovery = cas.directory.path().join("cancelled-owned");
    let mut writer = cas.store.create_owned_file(&recovery, 6).unwrap();
    writer.write(b"abc", &CancellationToken::new()).unwrap();
    let stop = CancellationToken::new();
    stop.cancel();
    assert!(matches!(
        writer.write(b"def", &stop),
        Err(FileError::Cancelled)
    ));
    assert_busy(&cas.reopen(), &cas.manifest);
    drop(writer);
    assert_eq!(fs::read(&recovery).unwrap(), b"abc");
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());

    let recovery2 = cas.directory.path().join("cancelled-seal");
    let mut writer = cas.store.create_owned_file(&recovery2, 3).unwrap();
    writer.write(b"xyz", &CancellationToken::new()).unwrap();
    let candidate = writer.finish(&CancellationToken::new()).unwrap();
    let expected = candidate.manifest().clone();
    assert_busy(&cas.store, &cas.manifest);
    assert!(matches!(
        cas.store.seal_owned_stream_cancellable(candidate, &stop),
        Err(FileError::Cancelled)
    ));
    assert!(!cas.store.object_path(&expected.hash).unwrap().exists());
    assert_eq!(fs::read(&recovery2).unwrap(), b"xyz");
    assert_eq!(
        fs::read_dir(cas.store.root.join("staging"))
            .unwrap()
            .count(),
        0
    );
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
    cas.assert_present();
}

#[test]
fn synchronous_seal_keeps_shared_use_during_progress_and_cancel_cleanup() {
    let cas = Cas::new();
    let source = cas.directory.path().join("source");
    let independent = cas.reopen();
    let stop = CancellationToken::new();
    let mut observed = 0;
    let result = cas
        .store
        .seal_owned_file_cancellable(&source, &stop, |copied, _| {
            observed += 1;
            assert_busy(&independent, &cas.manifest);
            let mut reader = independent.open_reader(&cas.manifest.hash).unwrap();
            assert_bytes(&mut reader, &cas.bytes);
            if copied > 0 {
                stop.cancel();
            }
        });
    assert!(matches!(result, Err(FileError::Cancelled)));
    assert!(observed >= 2);
    assert_eq!(fs::read(&source).unwrap(), cas.bytes);
    assert_eq!(
        fs::read_dir(cas.store.root.join("staging"))
            .unwrap()
            .count(),
        0
    );
    // Existing-object publication opens another shared reader; it must not self-deadlock.
    assert_eq!(cas.store.import_file(&source).unwrap(), cas.manifest);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
}

#[test]
fn release_removes_only_the_selected_pair_and_keeps_locks_until_guard_drop() {
    let cas = Cas::new();
    let second_source = cas.directory.path().join("second-source");
    fs::write(&second_source, b"unrelated immutable bytes").unwrap();
    let second = cas.store.import_file(&second_source).unwrap();
    let unrelated = cas.store.open_reader(&second.hash).unwrap();
    assert_busy(&cas.reopen(), &cas.manifest);
    drop(unrelated);

    let (blob, table) = cas.names();
    let progress = cas.store.partial_path(&cas.manifest.hash).unwrap();
    cas.store.prepare_parent(&progress).unwrap();
    let progress_table = cas
        .store
        .progress_manifest_path(&cas.manifest.hash)
        .unwrap();
    let staging = cas.store.root.join("staging/unknown.tmp");
    let unknown = blob.parent().unwrap().join("unknown");
    for path in [&progress, &progress_table, &staging, &unknown] {
        fs::write(path, b"retain this name").unwrap();
    }
    let use_lock = cas.store.root.join("use.lock");
    let writer_lock = cas.store.root.join("writer.lock");
    let use_before = fs::metadata(&use_lock).unwrap();
    let writer_before = fs::metadata(&writer_lock).unwrap();
    let mut guard = cas.store.try_release_exact(&cas.manifest).unwrap();
    assert_eq!(guard.manifest(), &cas.manifest);
    assert_eq!(guard.remove_exact().unwrap().manifest, cas.manifest);
    assert!(!blob.exists());
    assert!(!table.exists());
    assert!(blob.parent().unwrap().is_dir());
    assert!(table.parent().unwrap().is_dir());
    for path in [&progress, &progress_table, &staging, &unknown] {
        assert_eq!(fs::read(path).unwrap(), b"retain this name");
    }
    assert!(matches!(cas.store.acquire_use(), Err(FileError::Busy)));
    assert!(matches!(cas.store.writer(), Err(FileError::Busy)));
    assert!(matches!(
        guard.remove_exact(),
        Err(FileError::Release {
            stage: ReleaseStage::Validate,
            state: ExactFileState::BothMissing,
            ..
        })
    ));
    assert!(super::disk::same_source(&use_before, &fs::metadata(&use_lock).unwrap()).unwrap());
    assert!(
        super::disk::same_source(&writer_before, &fs::metadata(&writer_lock).unwrap()).unwrap()
    );
    drop(guard);
    assert_eq!(
        fs::read(cas.store.ready_path(&second.hash).unwrap()).unwrap(),
        b"unrelated immutable bytes"
    );
    assert!(matches!(
        cas.reopen().try_release_exact(&cas.manifest),
        Err(FileError::Release {
            stage: ReleaseStage::Validate,
            state: ExactFileState::BothMissing,
            ..
        })
    ));
}

#[test]
fn wrong_manifest_size_content_and_table_never_authorize_removal() {
    let cas = Cas::new();
    let (blob, table) = cas.names();
    let mut wrong = cas.manifest.clone();
    wrong.size += 1;
    assert!(
        matches!(cas.store.try_release_exact(&wrong), Err(FileError::Release {
        stage: ReleaseStage::Validate, state: ExactFileState::BothPresent, source,
    }) if matches!(*source, FileError::Integrity(_)))
    );
    wrong.hash = "../invalid".into();
    assert!(matches!(
        cas.store.try_release_exact(&wrong),
        Err(FileError::Invalid(_))
    ));
    cas.assert_present();

    let mut damaged = cas.bytes.clone();
    damaged[0] ^= 1;
    fs::write(&blob, &damaged).unwrap();
    assert!(
        matches!(cas.store.try_release_exact(&cas.manifest), Err(FileError::Release {
        state: ExactFileState::BothPresent, source, ..
    }) if matches!(*source, FileError::Integrity(_)))
    );
    assert_eq!(fs::read(&blob).unwrap(), damaged);
    assert!(table.is_file());

    let other = Cas::new();
    let (other_blob, other_table) = other.names();
    OpenOptions::new()
        .write(true)
        .open(&other_table)
        .unwrap()
        .write_all(b"BADMAGIC")
        .unwrap();
    assert!(
        matches!(other.store.try_release_exact(&other.manifest), Err(FileError::Release {
        state: ExactFileState::BothPresent, source, ..
    }) if matches!(*source, FileError::Integrity(_)))
    );
    assert_eq!(fs::read(other_blob).unwrap(), other.bytes);
    assert_eq!(&fs::read(other_table).unwrap()[..8], b"BADMAGIC");
}

#[test]
fn incomplete_pairs_are_typed_failures_and_are_not_repaired() {
    for (remove_blob, remove_table, expected) in [
        (true, false, ExactFileState::BlobMissing),
        (false, true, ExactFileState::ManifestMissing),
        (true, true, ExactFileState::BothMissing),
    ] {
        let cas = Cas::new();
        let (blob, table) = cas.names();
        if remove_blob {
            fs::remove_file(&blob).unwrap();
        }
        if remove_table {
            fs::remove_file(&table).unwrap();
        }
        assert!(
            matches!(cas.reopen().try_release_exact(&cas.manifest), Err(FileError::Release {
            stage: ReleaseStage::Validate, state, source,
        }) if state == expected && matches!(*source, FileError::Io(ref error) if error.kind() == std::io::ErrorKind::NotFound))
        );
        assert_eq!(blob.exists(), !remove_blob);
        assert_eq!(table.exists(), !remove_table);
        drop(cas.store.acquire_use().unwrap());
    }
}

#[test]
fn changed_object_identity_and_partial_failure_never_become_success_on_same_guard() {
    let cas = Cas::new();
    let (blob, table) = cas.names();
    let mut guard = cas.store.try_release_exact(&cas.manifest).unwrap();
    let replacement = cas.directory.path().join("replacement");
    fs::write(&replacement, &cas.bytes).unwrap();
    fs::rename(&replacement, &blob).unwrap();
    assert!(matches!(
        guard.remove_exact(),
        Err(FileError::Release {
            stage: ReleaseStage::Validate,
            state: ExactFileState::BothPresent,
            ..
        })
    ));
    assert!(table.exists());
    assert_eq!(fs::read(&blob).unwrap(), cas.bytes);
    assert!(guard.remove_exact().is_err());
    drop(guard);

    let mut guard = cas.store.try_release_exact(&cas.manifest).unwrap();
    // Model an interrupted pair with real filesystem names, not a fake release receipt.
    fs::remove_file(&blob).unwrap();
    assert!(matches!(
        guard.remove_exact(),
        Err(FileError::Release {
            stage: ReleaseStage::Validate,
            state: ExactFileState::BlobMissing,
            ..
        })
    ));
    assert!(table.exists());
    assert!(guard.remove_exact().is_err());
    assert!(table.exists());
}

#[test]
fn non_regular_objects_are_rejected_without_deleting_the_entry() {
    for blob_entry in [true, false] {
        let cas = Cas::new();
        let (blob, table) = cas.names();
        let target = if blob_entry { &blob } else { &table };
        fs::remove_file(target).unwrap();
        fs::create_dir(target).unwrap();
        assert!(matches!(
            cas.store.try_release_exact(&cas.manifest),
            Err(FileError::Invalid(_))
        ));
        assert!(target.is_dir());
    }
}

#[cfg(unix)]
#[test]
fn symlink_objects_and_use_locks_are_rejected_without_touching_targets() {
    use std::os::unix::fs::symlink;
    for entry in ["blob", "table", "use.lock"] {
        let cas = Cas::new();
        let (blob, table) = cas.names();
        let path = match entry {
            "blob" => blob,
            "table" => table,
            _ => cas.store.root.join(entry),
        };
        let target = cas.directory.path().join("untouched");
        fs::write(&target, b"external bytes").unwrap();
        fs::remove_file(&path).unwrap();
        symlink(&target, &path).unwrap();
        assert!(matches!(
            cas.store.try_release_exact(&cas.manifest),
            Err(FileError::Invalid(_))
        ));
        assert!(fs::symlink_metadata(path).unwrap().is_symlink());
        assert_eq!(fs::read(target).unwrap(), b"external bytes");
    }
}

struct PausedRemote {
    source: FileStore,
    entered: Notify,
    resume: Notify,
}

impl FileRemote for PausedRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { self.source.manifest(hash) })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move { self.source.manifest_page(hash, start) })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            if index == 1 {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            self.source.chunk(hash, index)
        })
    }
}

#[tokio::test]
async fn transfer_holds_use_during_network_wait_and_cancel_keeps_verified_prefix() {
    let source = Cas::new();
    let destination_dir = tempfile::tempdir().unwrap();
    let store = FileStore::open(destination_dir.path()).unwrap();
    let observer = FileStore::open(destination_dir.path()).unwrap();
    let remote = Arc::new(PausedRemote {
        source: source.store.clone(),
        entered: Notify::new(),
        resume: Notify::new(),
    });
    let transfer =
        Transfer::download(store.clone(), remote.clone(), &source.manifest.hash).unwrap();
    let mut states = transfer.states();
    timeout(WAIT, remote.entered.notified()).await.unwrap();
    timeout(WAIT, async {
        while states.borrow().verified_bytes < CHUNK_SIZE as u64 {
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_busy(&observer, &source.manifest);
    // Reader use remains compatible with a running transfer's separate writer lock.
    drop(observer.acquire_use().unwrap());
    transfer.cancel();
    assert!(matches!(
        timeout(WAIT, transfer.wait()).await.unwrap(),
        Err(FileError::Cancelled)
    ));
    let partial = store.partial_path(&source.manifest.hash).unwrap();
    assert_eq!(fs::read(&partial).unwrap(), source.bytes[..CHUNK_SIZE]);
    assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
    assert!(!store.object_path(&source.manifest.hash).unwrap().exists());
    assert!(matches!(
        observer.try_release_exact(&source.manifest),
        Err(FileError::Release {
            state: ExactFileState::BothMissing,
            ..
        })
    ));

    let resumed = Transfer::download(
        store.clone(),
        Arc::new(source.store.clone()),
        &source.manifest.hash,
    )
    .unwrap();
    let path = timeout(WAIT, resumed.wait()).await.unwrap().unwrap();
    assert_eq!(fs::read(path).unwrap(), source.bytes);
    assert!(!partial.exists());
    assert!(
        !store
            .progress_manifest_path(&source.manifest.hash)
            .unwrap()
            .exists()
    );
    drop(observer.try_release_exact(&source.manifest).unwrap());
}

const CHILD_ROOT: &str = "WEFT_P25_RELEASE_READER_ROOT";
const CHILD_HASH: &str = "WEFT_P25_RELEASE_READER_HASH";

fn process_reader_child(root: std::ffi::OsString) {
    let hash = std::env::var(CHILD_HASH).unwrap();
    let store = FileStore::open(root).unwrap();
    let mut reader = store.open_reader(&hash).unwrap();
    let mut expected = Vec::new();
    File::open(store.object_path(&hash).unwrap())
        .unwrap()
        .read_to_end(&mut expected)
        .unwrap();
    println!("P25D_READER_READY");
    std::io::stdout().flush().unwrap();
    let mut command = [0; 1];
    std::io::stdin().read_exact(&mut command).unwrap();
    assert_eq!(command, [1]);
    assert_bytes(&mut reader, &expected);
}

#[tokio::test]
async fn independent_process_reader_shares_use_and_blocks_exact_release() {
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        process_reader_child(root);
        return;
    }
    let cas = Cas::new();
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "files::release_tests::independent_process_reader_shares_use_and_blocks_exact_release",
            "--nocapture",
        ])
        .env(CHILD_ROOT, cas.store.root.as_ref())
        .env(CHILD_HASH, &cas.manifest.hash)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let ready = timeout(WAIT, async {
        for _ in 0..8 {
            let mut line = String::new();
            if output.read_line(&mut line).await.unwrap() == 0 {
                break;
            }
            if line.trim_end().ends_with("P25D_READER_READY") {
                return true;
            }
        }
        false
    })
    .await;
    if !matches!(ready, Ok(true)) {
        child.kill().await.unwrap();
        child.wait().await.unwrap();
        panic!("child did not acknowledge its real reader: {ready:?}");
    }
    assert_busy(&cas.reopen(), &cas.manifest);
    let mut parent_reader = cas.store.open_reader(&cas.manifest.hash).unwrap();
    assert_bytes(&mut parent_reader, &cas.bytes);
    input.write_all(&[1]).await.unwrap();
    drop(input);
    let status = match timeout(WAIT, child.wait()).await {
        Ok(status) => status.unwrap(),
        Err(error) => {
            child.kill().await.unwrap();
            child.wait().await.unwrap();
            panic!("child failed to close: {error}");
        }
    };
    assert!(status.success());
    assert_busy(&cas.store, &cas.manifest);
    drop(parent_reader);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
    cas.assert_present();
}

#[cfg(unix)]
#[test]
fn forked_child_drop_preserves_parent_file_lock_and_file_use() {
    let cas = Cas::new();
    let lock_path = cas.directory.path().join("owner-pid.lock");
    let open = || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .unwrap()
    };

    let parent_lock = FileLock::try_exclusive(open()).unwrap();
    let child_lock = parent_lock.clone_for_other_pid().unwrap();
    drop(child_lock);
    assert!(matches!(
        FileLock::try_exclusive(open()),
        Err(fs::TryLockError::WouldBlock)
    ));
    drop(parent_lock);
    drop(FileLock::try_exclusive(open()).unwrap());

    let parent_use = cas.store.acquire_use().unwrap();
    let child_use = parent_use.clone_for_other_pid().unwrap();
    drop(child_use);
    assert_busy(&cas.reopen(), &cas.manifest);
    drop(parent_use);
    drop(cas.store.try_release_exact(&cas.manifest).unwrap());
}

#[cfg(unix)]
#[test]
fn unborrowed_release_and_use_guards_unlock_immediately_during_concurrent_spawn() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct StopOnDrop<'a>(&'a AtomicBool);
    impl Drop for StopOnDrop<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let cas = Cas::new();
    let exe = std::env::current_exe().unwrap();
    let stop = AtomicBool::new(false);
    let spawns = AtomicUsize::new(0);
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();

    std::thread::scope(|scope| {
        let _stop_on_exit = StopOnDrop(&stop);
        for _ in 0..2 {
            let exe = &exe;
            let stop = &stop;
            let spawns = &spawns;
            let mut ready_tx = Some(ready_tx.clone());
            scope.spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    let result = std::process::Command::new(exe)
                        .arg("--list")
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status()
                        .map_err(|error| format!("spawn failed: {error}"))
                        .and_then(|status| {
                            if status.success() {
                                Ok(())
                            } else {
                                Err(format!("child exited with {status}"))
                            }
                        });
                    match result {
                        Ok(()) => {
                            spawns.fetch_add(1, Ordering::Release);
                            if let Some(tx) = ready_tx.take() {
                                let _ = tx.send(Ok(()));
                            }
                        }
                        Err(message) => {
                            if let Some(tx) = ready_tx.take() {
                                let _ = tx.send(Err(message));
                                return;
                            }
                            panic!("{message}");
                        }
                    }
                }
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(Err("spawner stopped before first spawn".into()));
                }
            });
        }
        drop(ready_tx);
        for _ in 0..2 {
            ready_rx
                .recv()
                .expect("spawner worker exited without reporting startup")
                .expect("spawner worker failed during startup");
        }

        for _ in 0..200 {
            let guard = cas.store.try_release_exact(&cas.manifest).unwrap();
            assert!(matches!(cas.store.acquire_use(), Err(FileError::Busy)));
            drop(guard);

            let usage = cas.store.acquire_use().unwrap();
            assert_busy(&cas.store, &cas.manifest);
            drop(usage);
        }
    });

    assert!(spawns.load(Ordering::Acquire) > 0);
    cas.assert_present();
}
