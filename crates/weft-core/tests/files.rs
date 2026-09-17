#![cfg(not(target_arch = "wasm32"))]

use futures::future::BoxFuture;
use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    sync::{Arc, Mutex},
};
use tempfile::TempDir;
use tokio::sync::Notify;
use weft_core::files::{
    CHUNK_SIZE, FileError, FileRemote, FileResult, FileStore, MAX_CHUNKS, MAX_FILE_SIZE, Manifest,
    Transfer, TransferPhase,
};

fn fixture(size: usize) -> (TempDir, FileStore, Manifest, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let bytes = (0..size)
        .map(|index| ((index * 13 + index / 251) % 256) as u8)
        .collect::<Vec<_>>();
    fs::write(&source, &bytes).unwrap();
    let store = FileStore::open(dir.path().join("store")).unwrap();
    let manifest = store.import_file(&source).unwrap();
    (dir, store, manifest, bytes)
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    Interrupt(u32),
    Corrupt(u32),
    Truncate(u32),
    Oversize(u32),
    Pause(u32),
    Exit(u32),
}
struct Remote {
    store: FileStore,
    fault: Fault,
    requested: Mutex<Vec<u32>>,
    paused: Notify,
}
impl Remote {
    fn new(store: FileStore, fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            store,
            fault,
            requested: Mutex::new(Vec::new()),
            paused: Notify::new(),
        })
    }
}
impl FileRemote for Remote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { self.store.manifest(hash) })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            self.requested.lock().unwrap().push(index);
            match self.fault {
                Fault::Interrupt(at) if index == at => {
                    return Err(FileError::Remote(weft_core::ConnectError::unavailable(
                        "interrupted",
                    )));
                }
                Fault::Pause(at) if index == at => {
                    self.paused.notify_one();
                    return futures::future::pending().await;
                }
                Fault::Exit(at) if index == at => std::process::exit(73),
                _ => {}
            }
            let mut bytes = self.store.chunk(hash, index)?;
            match self.fault {
                Fault::Corrupt(at) if index == at => bytes[0] ^= 1,
                Fault::Truncate(at) if index == at => {
                    bytes.pop();
                }
                Fault::Oversize(at) if index == at => bytes.resize(CHUNK_SIZE + 1, 0),
                _ => {}
            }
            Ok(bytes)
        })
    }
}

#[tokio::test]
async fn imports_owned_bytes_and_downloads_more_than_64k_with_persistent_completion() {
    let (source_dir, source, manifest, bytes) = fixture(CHUNK_SIZE * 3 + 731);
    assert_eq!(manifest.hash, blake3::hash(&bytes).to_hex().as_str());
    assert_eq!(manifest.size, bytes.len() as u64);
    assert_eq!(manifest.chunk_hashes.len(), 4);
    // Changes to the source file do not alter the immutable imported content.
    fs::write(source_dir.path().join("source"), b"changed after import").unwrap();
    assert_eq!(
        fs::read(source.ready_path(&manifest.hash).unwrap()).unwrap(),
        bytes
    );
    let dir = tempfile::tempdir().unwrap();
    let destination = FileStore::open(dir.path()).unwrap();
    let remote = Remote::new(source, Fault::None);
    let transfer = Transfer::download(destination.clone(), remote.clone(), &manifest.hash).unwrap();
    let states = transfer.states();
    let path = transfer.wait().await.unwrap();
    assert_eq!(states.borrow().phase, TransferPhase::Ready);
    assert_eq!(states.borrow().verified_bytes, bytes.len() as u64);
    assert_eq!(fs::metadata(&path).unwrap().len(), manifest.size);
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(*remote.requested.lock().unwrap(), vec![0, 1, 2, 3]);
    drop(destination);
    let reopened = FileStore::open(dir.path()).unwrap();
    assert_eq!(reopened.manifest(&manifest.hash).unwrap(), manifest);
    assert_eq!(reopened.ready_path(&manifest.hash).unwrap(), path);
    // Recovering a completed transfer makes no remote calls; durable completion does not depend on in-memory task state.
    let offline = Arc::new(Offline);
    let transfer = Transfer::download(reopened, offline, &manifest.hash).unwrap();
    let states = transfer.states();
    assert_eq!(transfer.wait().await.unwrap(), path);
    assert_eq!(states.borrow().phase, TransferPhase::Ready);
}

struct Offline;
impl FileRemote for Offline {
    fn manifest<'a>(&'a self, _: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async { Err(FileError::Invalid("offline manifest must not be called")) })
    }
    fn chunk<'a>(&'a self, _: &'a str, _: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async { Err(FileError::Invalid("offline chunk must not be called")) })
    }
}

#[tokio::test]
async fn interrupted_transfer_reopens_and_only_fetches_missing_prefix_suffix() {
    let (_source_dir, source, manifest, bytes) = fixture(CHUNK_SIZE * 4 + 7);
    let dir = tempfile::tempdir().unwrap();
    let destination = FileStore::open(dir.path()).unwrap();
    let transfer = Transfer::download(
        destination.clone(),
        Remote::new(source.clone(), Fault::Interrupt(2)),
        &manifest.hash,
    )
    .unwrap();
    let states = transfer.states();
    assert!(transfer.wait().await.is_err());
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    assert_eq!(states.borrow().verified_bytes, (CHUNK_SIZE * 2) as u64);
    assert!(destination.ready_path(&manifest.hash).is_err());
    assert!(destination.manifest(&manifest.hash).is_err());
    drop(destination);
    let reopened = FileStore::open(dir.path()).unwrap();
    let remote = Remote::new(source, Fault::None);
    let path = Transfer::download(reopened, remote.clone(), &manifest.hash)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(*remote.requested.lock().unwrap(), vec![2, 3, 4]);
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[tokio::test]
async fn resume_rehashes_partial_bytes_and_discards_corrupt_or_truncated_suffix() {
    for truncate in [false, true] {
        let (_source_dir, source, manifest, bytes) = fixture(CHUNK_SIZE * 3 + 17);
        let dir = tempfile::tempdir().unwrap();
        let destination = FileStore::open(dir.path()).unwrap();
        assert!(
            Transfer::download(
                destination,
                Remote::new(source.clone(), Fault::Interrupt(2)),
                &manifest.hash
            )
            .unwrap()
            .wait()
            .await
            .is_err()
        );
        let partial = dir.path().join(format!("{}.part", manifest.hash));
        let mut file = OpenOptions::new().write(true).open(&partial).unwrap();
        if truncate {
            file.set_len((CHUNK_SIZE + 100) as u64).unwrap();
        } else {
            file.seek(SeekFrom::Start(CHUNK_SIZE as u64 + 1)).unwrap();
            file.write_all(&[bytes[CHUNK_SIZE + 1] ^ 1]).unwrap();
            // A partial file that appears long enough must not be accepted as complete.
            file.set_len(manifest.size + 900).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);
        let remote = Remote::new(source, Fault::None);
        let path = Transfer::download(
            FileStore::open(dir.path()).unwrap(),
            remote.clone(),
            &manifest.hash,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
        assert_eq!(*remote.requested.lock().unwrap(), vec![1, 2, 3]);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
}

#[tokio::test]
async fn corrupted_truncated_and_oversized_responses_never_publish_completion() {
    for fault in [Fault::Corrupt(1), Fault::Truncate(1), Fault::Oversize(1)] {
        let (_source_dir, source, manifest, _bytes) = fixture(CHUNK_SIZE * 3 + 3);
        let dir = tempfile::tempdir().unwrap();
        let store = FileStore::open(dir.path()).unwrap();
        let transfer =
            Transfer::download(store.clone(), Remote::new(source, fault), &manifest.hash).unwrap();
        let states = transfer.states();
        assert!(matches!(
            transfer.wait().await,
            Err(FileError::Integrity(_))
        ));
        assert_eq!(states.borrow().phase, TransferPhase::Failed);
        assert_eq!(states.borrow().verified_bytes, CHUNK_SIZE as u64);
        assert!(!dir.path().join(format!("{}.blob", manifest.hash)).exists());
        assert_eq!(
            fs::metadata(dir.path().join(format!("{}.part", manifest.hash)))
                .unwrap()
                .len(),
            CHUNK_SIZE as u64
        );
        assert!(store.ready_path(&manifest.hash).is_err());
    }
}

#[tokio::test]
async fn cancellation_interrupts_pending_request_and_retains_synced_progress() {
    let (_source_dir, source, manifest, bytes) = fixture(CHUNK_SIZE * 3 + 11);
    let dir = tempfile::tempdir().unwrap();
    let remote = Remote::new(source.clone(), Fault::Pause(1));
    let transfer = Transfer::download(
        FileStore::open(dir.path()).unwrap(),
        remote.clone(),
        &manifest.hash,
    )
    .unwrap();
    let states = transfer.states();
    tokio::time::timeout(std::time::Duration::from_secs(5), remote.paused.notified())
        .await
        .unwrap();
    assert_eq!(states.borrow().phase, TransferPhase::Downloading);
    assert_eq!(states.borrow().verified_bytes, CHUNK_SIZE as u64);
    // Reopening the same directory must not allow concurrent modification of a partial file during download.
    let concurrent = Transfer::download(
        FileStore::open(dir.path()).unwrap(),
        remote.clone(),
        &manifest.hash,
    )
    .unwrap();
    assert!(matches!(concurrent.wait().await, Err(FileError::Busy)));
    transfer.cancel();
    assert!(matches!(
        tokio::time::timeout(std::time::Duration::from_secs(5), transfer.wait())
            .await
            .unwrap(),
        Err(FileError::Cancelled)
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
    let resumed_remote = Remote::new(source, Fault::None);
    let path = Transfer::download(
        FileStore::open(dir.path()).unwrap(),
        resumed_remote.clone(),
        &manifest.hash,
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    assert_eq!(*resumed_remote.requested.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[tokio::test]
async fn empty_file_is_hash_verified_persisted_and_requests_no_chunks() {
    let (_source_dir, source, manifest, _) = fixture(0);
    assert_eq!(manifest.hash, blake3::hash(&[]).to_hex().as_str());
    assert!(manifest.chunk_hashes.is_empty());
    assert!(source.chunk(&manifest.hash, 0).is_err());
    let dir = tempfile::tempdir().unwrap();
    let remote = Remote::new(source, Fault::None);
    let transfer = Transfer::download(
        FileStore::open(dir.path()).unwrap(),
        remote.clone(),
        &manifest.hash,
    )
    .unwrap();
    let states = transfer.states();
    let path = transfer.wait().await.unwrap();
    assert_eq!(states.borrow().phase, TransferPhase::Ready);
    assert_eq!(states.borrow().total_bytes, 0);
    assert!(remote.requested.lock().unwrap().is_empty());
    assert_eq!(fs::metadata(path).unwrap().len(), 0);
    assert!(
        FileStore::open(dir.path())
            .unwrap()
            .ready_path(&manifest.hash)
            .is_ok()
    );
}

struct WrongRoot {
    store: FileStore,
    real_hash: String,
}
impl FileRemote for WrongRoot {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            let mut manifest = self.store.manifest(&self.real_hash)?;
            manifest.hash = hash.to_owned();
            Ok(manifest)
        })
    }
    fn chunk<'a>(&'a self, _: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move { self.store.chunk(&self.real_hash, index) })
    }
}

#[tokio::test]
async fn final_whole_hash_is_checked_even_when_every_chunk_hash_matches() {
    let (_source_dir, source, manifest, _) = fixture(CHUNK_SIZE * 3);
    let fake_hash = "0".repeat(64);
    let remote = Arc::new(WrongRoot {
        store: source,
        real_hash: manifest.hash,
    });
    let dir = tempfile::tempdir().unwrap();
    let transfer =
        Transfer::download(FileStore::open(dir.path()).unwrap(), remote, &fake_hash).unwrap();
    let states = transfer.states();
    assert!(matches!(
        transfer.wait().await,
        Err(FileError::Integrity(_))
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    assert!(!dir.path().join(format!("{fake_hash}.blob")).exists());
}

#[test]
fn manifest_and_source_bounds_and_path_traversal_are_rejected() {
    let (dir, store, manifest, _) = fixture(1);
    for hash in [
        "../source".to_owned(),
        "/tmp/source".to_owned(),
        "A".repeat(64),
        format!("{}..", "0".repeat(62)),
    ] {
        assert!(store.manifest(&hash).is_err());
        assert!(store.chunk(&hash, 0).is_err());
        assert!(store.ready_path(&hash).is_err());
        assert!(Transfer::download(store.clone(), Arc::new(Offline), &hash).is_err());
    }
    for changed in [
        Manifest {
            size: MAX_FILE_SIZE + 1,
            ..manifest.clone()
        },
        Manifest {
            chunk_hashes: vec![[0; 32]; MAX_CHUNKS + 1],
            ..manifest.clone()
        },
        Manifest {
            chunk_hashes: vec![],
            ..manifest.clone()
        },
    ] {
        assert!(changed.validate().is_err());
    }
    assert!(store.chunk(&manifest.hash, 1).is_err());
    assert!(store.chunk(&manifest.hash, u32::MAX).is_err());
    let oversized = dir.path().join("oversized");
    let file = fs::File::create(&oversized).unwrap();
    file.set_len(MAX_FILE_SIZE + 1).unwrap();
    assert!(matches!(
        store.import_file(oversized),
        Err(FileError::Invalid(_))
    ));
}

#[test]
fn completed_storage_detects_modified_content_length_and_manifest() {
    for damage in 0..3 {
        let (dir, store, manifest, _) = fixture(CHUNK_SIZE * 3 + 4);
        let path = store.ready_path(&manifest.hash).unwrap();
        match damage {
            0 => {
                let mut file = OpenOptions::new().write(true).open(path).unwrap();
                file.write_all(&[255]).unwrap();
                assert!(store.chunk(&manifest.hash, 0).is_err());
            }
            1 => {
                OpenOptions::new()
                    .write(true)
                    .open(path)
                    .unwrap()
                    .set_len(1)
                    .unwrap();
            }
            _ => {
                let path = dir
                    .path()
                    .join("store")
                    .join(format!("{}.manifest", manifest.hash));
                let mut file = OpenOptions::new().write(true).open(path).unwrap();
                file.seek(SeekFrom::Start(80)).unwrap();
                file.write_all(&u32::MAX.to_le_bytes()).unwrap();
            }
        }
        let reopened = FileStore::open(dir.path().join("store")).unwrap();
        assert!(reopened.ready_path(&manifest.hash).is_err());
    }
}

#[cfg(unix)]
#[test]
fn storage_symlinks_are_rejected_without_touching_target() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target");
    fs::write(&target, b"do not modify").unwrap();
    let root = dir.path().join("store");
    let store = FileStore::open(&root).unwrap();
    symlink(&target, root.join("writer.lock")).unwrap();
    assert!(store.import_file(&target).is_err());
    assert_eq!(fs::read(&target).unwrap(), b"do not modify");
    let hash = "0".repeat(64);
    symlink(&target, root.join(format!("{hash}.manifest"))).unwrap();
    assert!(store.manifest(&hash).is_err());
}

#[test]
fn hard_process_exit_resumes_using_durable_manifest_and_rehashed_partial() {
    const CHILD_ROOT: &str = "WEFT_FILES_TEST_CRASH_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = std::path::PathBuf::from(root);
        let hash = std::env::var("WEFT_FILES_TEST_CRASH_HASH").unwrap();
        let source = FileStore::open(root.join("source-store")).unwrap();
        let destination = FileStore::open(root.join("destination-store")).unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                // After syncing the second chunk, exit the process on the third request without running Drop.
                let transfer =
                    Transfer::download(destination, Remote::new(source, Fault::Exit(2)), &hash)
                        .unwrap();
                let _ = transfer.wait().await;
            });
        panic!("child must exit from the interrupted request");
    }
    let dir = tempfile::tempdir().unwrap();
    let bytes = (0..CHUNK_SIZE * 3 + 41)
        .map(|i| (i % 247) as u8)
        .collect::<Vec<_>>();
    let source_path = dir.path().join("source");
    fs::write(&source_path, &bytes).unwrap();
    let source = FileStore::open(dir.path().join("source-store")).unwrap();
    let manifest = source.import_file(source_path).unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "hard_process_exit_resumes_using_durable_manifest_and_rehashed_partial",
            "--nocapture",
        ])
        .env(CHILD_ROOT, dir.path())
        .env("WEFT_FILES_TEST_CRASH_HASH", &manifest.hash)
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(73),
        "child failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let remote = Remote::new(source, Fault::None);
    let path = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            Transfer::download(
                FileStore::open(dir.path().join("destination-store")).unwrap(),
                remote.clone(),
                &manifest.hash,
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
        });
    assert_eq!(*remote.requested.lock().unwrap(), vec![2, 3]);
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn exact_eight_mib_maximum_has_a_bounded_256_hash_manifest() {
    let (_dir, store, manifest, bytes) = fixture(MAX_FILE_SIZE as usize);
    assert_eq!(manifest.size, MAX_FILE_SIZE);
    assert_eq!(manifest.chunk_hashes.len(), MAX_CHUNKS);
    assert_eq!(
        store
            .chunk(&manifest.hash, (MAX_CHUNKS - 1) as u32)
            .unwrap()
            .len(),
        CHUNK_SIZE
    );
    assert_eq!(manifest.hash, blake3::hash(&bytes).to_hex().as_str());
}
