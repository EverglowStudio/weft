#![cfg(not(target_arch = "wasm32"))]

use futures::future::BoxFuture;
use std::{
    fs::{self, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::TempDir;
use tokio::sync::{Notify, watch};
use weft_core::CancellationToken;
use weft_core::files::{
    CHUNK_SIZE, DOWNLOAD_CONCURRENCY, FileError, FileRemote, FileResult, FileStore, MAX_FILE_SIZE,
    MAX_MANIFEST_PAGE_CHUNKS, Manifest, ManifestPage, Transfer, TransferPhase, TransferState,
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
    Interrupt(u64),
    Corrupt(u64),
    Truncate(u64),
    Oversize(u64),
    Pause(u64),
}
struct Remote {
    store: FileStore,
    fault: Fault,
    requested: Mutex<Vec<u64>>,
    paused: Notify,
    release: Notify,
}
impl Remote {
    fn new(store: FileStore, fault: Fault) -> Arc<Self> {
        Arc::new(Self {
            store,
            fault,
            requested: Mutex::new(Vec::new()),
            paused: Notify::new(),
            release: Notify::new(),
        })
    }
}
impl FileRemote for Remote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { self.store.manifest(hash) })
    }
    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move { self.store.manifest_page(hash, start) })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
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
                    self.release.notified().await;
                }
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
    assert_eq!(manifest.chunk_count(), 4);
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
    fn manifest_page<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async { Err(FileError::Invalid("offline page must not be called")) })
    }
    fn chunk<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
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
        let partial = dir
            .path()
            .join("progress")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(format!("{}.part", manifest.hash));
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
        assert!(
            !dir.path()
                .join("objects")
                .join(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(&manifest.hash)
                .exists()
        );
        assert_eq!(
            fs::metadata(
                dir.path()
                    .join("progress")
                    .join(&manifest.hash[..2])
                    .join(&manifest.hash[2..4])
                    .join(format!("{}.part", manifest.hash))
            )
            .unwrap()
            .len(),
            CHUNK_SIZE as u64
        );
        assert!(store.ready_path(&manifest.hash).is_err());
    }
}

#[tokio::test]
async fn cancellation_interrupts_pending_request_and_retains_synced_progress() {
    for pause_at in [1, 3] {
        let (_source_dir, source, manifest, bytes) = fixture(CHUNK_SIZE * 3 + 11);
        let dir = tempfile::tempdir().unwrap();
        let remote = Remote::new(source.clone(), Fault::Pause(pause_at));
        let transfer = Transfer::download(
            FileStore::open(dir.path()).unwrap(),
            remote.clone(),
            &manifest.hash,
        )
        .unwrap();
        let mut states = transfer.states();
        tokio::time::timeout(std::time::Duration::from_secs(5), remote.paused.notified())
            .await
            .unwrap();
        durable_prefix(&mut states, CHUNK_SIZE as u64).await;
        let partial = dir
            .path()
            .join("progress")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(format!("{}.part", manifest.hash));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while fs::metadata(&partial).unwrap().len() != pause_at * CHUNK_SIZE as u64 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(states.borrow().phase, TransferPhase::Downloading);
        assert_eq!(states.borrow().verified_bytes, CHUNK_SIZE as u64);
        let progress_manifest = partial.with_extension("manifest");
        assert!(progress_manifest.exists());
        assert!(
            !dir.path()
                .join("manifests")
                .join(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(&manifest.hash)
                .exists()
        );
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
        // Cancellation must sync and report even the tail below the four-MiB checkpoint interval.
        assert_eq!(states.borrow().verified_bytes, pause_at * CHUNK_SIZE as u64);
        assert_eq!(
            fs::metadata(&partial).unwrap().len(),
            pause_at * CHUNK_SIZE as u64
        );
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
        assert_eq!(
            *resumed_remote.requested.lock().unwrap(),
            (pause_at..manifest.chunk_count()).collect::<Vec<_>>()
        );
        assert_eq!(fs::read(path).unwrap(), bytes);
        assert!(!partial.exists());
        assert!(!progress_manifest.exists());
    }
}

#[tokio::test]
async fn empty_file_is_hash_verified_persisted_and_requests_no_chunks() {
    let (_source_dir, source, manifest, _) = fixture(0);
    assert_eq!(manifest.hash, blake3::hash(&[]).to_hex().as_str());
    assert_eq!(manifest.chunk_count(), 0);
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
    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            let mut page = self.store.manifest_page(&self.real_hash, start)?;
            page.hash = hash.to_owned();
            Ok(page)
        })
    }
    fn chunk<'a>(&'a self, _: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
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
    let store = FileStore::open(dir.path()).unwrap();
    let transfer = Transfer::download(store.clone(), remote, &fake_hash).unwrap();
    let states = transfer.states();
    assert!(matches!(
        transfer.wait().await,
        Err(FileError::Integrity(_))
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    assert!(
        !dir.path()
            .join("objects")
            .join(&fake_hash[..2])
            .join(&fake_hash[2..4])
            .join(&fake_hash)
            .exists()
    );
    assert!(store.manifest(&fake_hash).is_err());
    assert!(store.manifest_page(&fake_hash, 0).is_err());
    assert!(store.chunk(&fake_hash, 0).is_err());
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
    for size in [MAX_FILE_SIZE + 1, u64::MAX] {
        assert!(matches!(
            Manifest {
                size,
                ..manifest.clone()
            }
            .validate(),
            Err(FileError::Invalid(_))
        ));
    }
    assert!(store.chunk(&manifest.hash, 1).is_err());
    assert!(store.chunk(&manifest.hash, u64::MAX).is_err());
    assert!(store.manifest_page(&manifest.hash, 1).is_err());
    assert!(store.manifest_page(&manifest.hash, u64::MAX).is_err());
    assert!(matches!(
        store.import_file(dir.path()),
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
                    .join("manifests")
                    .join(&manifest.hash[..2])
                    .join(&manifest.hash[2..4])
                    .join(&manifest.hash);
                let file = OpenOptions::new().write(true).open(path).unwrap();
                file.set_len(7).unwrap();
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
    fs::create_dir_all(root.join("manifests").join(&hash[..2]).join(&hash[2..4])).unwrap();
    symlink(
        &target,
        root.join("manifests")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash),
    )
    .unwrap();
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
                // Exit only after the first durable notification; later responses remain gated.
                let transfer =
                    Transfer::download(destination, Remote::new(source, Fault::Pause(1)), &hash)
                        .unwrap();
                durable_prefix(&mut transfer.states(), CHUNK_SIZE as u64).await;
                std::process::exit(73);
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
    assert_eq!(*remote.requested.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn imports_real_content_above_eight_mib_without_a_product_size_cap() {
    let (_dir, store, manifest, bytes) = fixture(9 * 1024 * 1024 + 17);
    assert_eq!(manifest.size, bytes.len() as u64);
    assert_eq!(manifest.chunk_count(), 37);
    assert_eq!(
        store.chunk(&manifest.hash, 36).unwrap(),
        bytes[36 * CHUNK_SIZE..]
    );
    assert_eq!(manifest.hash, blake3::hash(&bytes).to_hex().as_str());
}

async fn durable_prefix(states: &mut watch::Receiver<TransferState>, expected: u64) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if states.borrow_and_update().verified_bytes == expected {
                return;
            }
            states
                .changed()
                .await
                .expect("transfer ended before durable prefix");
        }
    })
    .await
    .expect("durable prefix was never reported");
}

#[test]
fn manifest_u64_boundaries_do_not_allocate_content_or_hash_tables() {
    assert_eq!(MAX_FILE_SIZE, i64::MAX as u64);
    assert_eq!(CHUNK_SIZE, 256 * 1024);
    let maximum = Manifest {
        hash: "1".repeat(64),
        size: i64::MAX as u64,
    };
    maximum.validate().unwrap();
    assert_eq!(maximum.chunk_count(), 1_u64 << 45);
    assert_eq!(
        maximum.chunk_len(u64::from(u32::MAX) + 1).unwrap(),
        CHUNK_SIZE
    );
    assert_eq!(
        maximum.chunk_len(maximum.chunk_count() - 1).unwrap(),
        CHUNK_SIZE - 1
    );
    for index in [maximum.chunk_count(), u64::MAX] {
        assert!(matches!(
            maximum.chunk_len(index),
            Err(FileError::Invalid(_))
        ));
    }
    for (size, chunks, last) in [
        (1, 1, 1),
        (CHUNK_SIZE as u64, 1, CHUNK_SIZE),
        (CHUNK_SIZE as u64 + 1, 2, 1),
    ] {
        let manifest = Manifest {
            size,
            ..maximum.clone()
        };
        manifest.validate().unwrap();
        assert_eq!(manifest.chunk_count(), chunks);
        assert_eq!(manifest.chunk_len(chunks - 1).unwrap(), last);
    }
    let empty = Manifest {
        hash: blake3::hash(&[]).to_hex().to_string(),
        size: 0,
    };
    empty.validate().unwrap();
    assert_eq!(empty.chunk_count(), 0);
    assert!(empty.chunk_len(0).is_err());
}

#[test]
fn manifest_pages_require_identity_order_and_exact_bounded_length() {
    assert_eq!(MAX_MANIFEST_PAGE_CHUNKS, 256);
    let manifest = Manifest {
        hash: "1".repeat(64),
        size: 65 * 1024 * 1024 + 17,
    };
    let first = ManifestPage {
        hash: manifest.hash.clone(),
        start: 0,
        chunk_hashes: vec![[1; 32]; 256],
    };
    let last = ManifestPage {
        hash: manifest.hash.clone(),
        start: 256,
        chunk_hashes: vec![[2; 32]; 5],
    };
    first.validate(&manifest, 0).unwrap();
    last.validate(&manifest, 256).unwrap();
    for bad in [
        ManifestPage {
            hash: "2".repeat(64),
            ..first.clone()
        },
        ManifestPage {
            start: 1,
            ..first.clone()
        },
        ManifestPage {
            chunk_hashes: vec![[1; 32]; 255],
            ..first.clone()
        },
        ManifestPage {
            chunk_hashes: vec![[1; 32]; 257],
            ..first.clone()
        },
    ] {
        assert!(bad.validate(&manifest, 0).is_err());
    }
    assert!(first.validate(&manifest, 256).is_err());
    assert!(last.validate(&manifest, 0).is_err());
    for hashes in [vec![], vec![[2; 32]; 4], vec![[2; 32]; 6]] {
        assert!(
            ManifestPage {
                chunk_hashes: hashes,
                ..last.clone()
            }
            .validate(&manifest, 256)
            .is_err()
        );
    }
    for start in [manifest.chunk_count(), u64::MAX] {
        let page = ManifestPage {
            start,
            chunk_hashes: vec![],
            ..last.clone()
        };
        assert!(page.validate(&manifest, start).is_err());
    }
    let maximum = Manifest {
        size: i64::MAX as u64,
        ..manifest
    };
    let tail_start = maximum.chunk_count() - 256;
    ManifestPage {
        start: tail_start,
        ..first
    }
    .validate(&maximum, tail_start)
    .unwrap();
}

// Write and compare large fixtures one block at a time; the test never needs a whole-file Vec.
fn paged_fixture() -> (TempDir, FileStore, Manifest) {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let mut file = fs::File::create(&source).unwrap();
    let mut digest = blake3::Hasher::new();
    let mut block = vec![0; CHUNK_SIZE];
    for index in 0..260 {
        block.fill((index % 251) as u8);
        file.write_all(&block).unwrap();
        digest.update(&block);
    }
    file.write_all(b"seventeen bytes!!").unwrap();
    digest.update(b"seventeen bytes!!");
    drop(file);
    let store = FileStore::open(dir.path().join("store")).unwrap();
    let manifest = store.import_file(source).unwrap();
    assert_eq!(manifest.size, 65 * 1024 * 1024 + 17);
    assert_eq!(manifest.hash, digest.finalize().to_hex().as_str());
    (dir, store, manifest)
}

fn assert_file_hash(path: &std::path::Path, manifest: &Manifest) {
    let mut file = fs::File::open(path).unwrap();
    let mut buffer = vec![0; CHUNK_SIZE];
    let mut digest = blake3::Hasher::new();
    let mut size = 0;
    loop {
        let read = file.read(&mut buffer).unwrap();
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        size += read as u64;
    }
    assert_eq!(size, manifest.size);
    assert_eq!(digest.finalize().to_hex().as_str(), manifest.hash);
}

struct WindowRemote {
    store: FileStore,
    pages: Mutex<Vec<(u64, usize)>>,
    requested: Mutex<Vec<u64>>,
    active: AtomicUsize,
    peak: AtomicUsize,
    followers_done: AtomicUsize,
    changed: Notify,
    first: CancellationToken,
    followers: CancellationToken,
}

struct ActiveRequest<'a>(&'a AtomicUsize);
impl Drop for ActiveRequest<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl FileRemote for WindowRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { self.store.manifest(hash) })
    }
    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            let page = self.store.manifest_page(hash, start)?;
            self.pages
                .lock()
                .unwrap()
                .push((start, page.chunk_hashes.len()));
            Ok(page)
        })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            assert!(
                index < 8 || self.first.is_cancelled(),
                "must not accumulate an unbounded out-of-order suffix"
            );
            self.requested.lock().unwrap().push(index);
            let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            let _guard = ActiveRequest(&self.active);
            self.peak.fetch_max(active, Ordering::SeqCst);
            assert!(active <= 8, "too many in-flight chunks");
            self.changed.notify_one();
            if index == 0 {
                self.first.cancelled().await;
            } else if index < 8 {
                self.followers.cancelled().await;
            }
            let bytes = self.store.chunk(hash, index)?;
            assert!(bytes.len() <= CHUNK_SIZE);
            if (1..8).contains(&index) {
                self.followers_done.fetch_add(1, Ordering::SeqCst);
                self.changed.notify_one();
            }
            Ok(bytes)
        })
    }
}

#[tokio::test]
async fn real_file_over_one_manifest_page_uses_eight_bounded_ordered_requests() {
    assert_eq!(DOWNLOAD_CONCURRENCY, 8);
    let (_source_dir, source, manifest) = paged_fixture();
    let dir = tempfile::tempdir().unwrap();
    let destination = FileStore::open(dir.path()).unwrap();
    let remote = Arc::new(WindowRemote {
        store: source,
        pages: Mutex::new(Vec::new()),
        requested: Mutex::new(Vec::new()),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        followers_done: AtomicUsize::new(0),
        changed: Notify::new(),
        first: CancellationToken::new(),
        followers: CancellationToken::new(),
    });
    let transfer = Transfer::download(destination.clone(), remote.clone(), &manifest.hash).unwrap();
    let states = transfer.states();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while remote.active.load(Ordering::SeqCst) != 8 {
            remote.changed.notified().await;
        }
        remote.followers.cancel();
        while remote.followers_done.load(Ordering::SeqCst) != 7 {
            remote.changed.notified().await;
        }
    })
    .await
    .expect("eight chunks should progress independently while chunk zero is gated");
    assert_eq!(*remote.pages.lock().unwrap(), [(0, 256), (256, 5)]);
    assert_eq!(states.borrow().verified_bytes, 0);
    assert_eq!(
        fs::metadata(
            dir.path()
                .join("progress")
                .join(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(format!("{}.part", manifest.hash))
        )
        .unwrap()
        .len(),
        0
    );
    assert!(destination.manifest(&manifest.hash).is_err());
    assert!(destination.manifest_page(&manifest.hash, 0).is_err());
    assert!(destination.chunk(&manifest.hash, 0).is_err());
    remote.first.cancel();
    let path = tokio::time::timeout(std::time::Duration::from_secs(30), transfer.wait())
        .await
        .unwrap()
        .unwrap();
    assert_file_hash(&path, &manifest);
    assert_eq!(states.borrow().phase, TransferPhase::Ready);
    assert_eq!(states.borrow().verified_bytes, manifest.size);
    assert_eq!(remote.peak.load(Ordering::SeqCst), 8);
    assert_eq!(remote.active.load(Ordering::SeqCst), 0);
    assert_eq!(
        *remote.requested.lock().unwrap(),
        (0..manifest.chunk_count()).collect::<Vec<_>>()
    );
    assert_eq!(
        destination
            .manifest_page(&manifest.hash, 256)
            .unwrap()
            .chunk_hashes
            .len(),
        5
    );
}

#[derive(Clone, Copy, Debug)]
enum PageFault {
    Identity,
    Order,
    Missing,
    Oversized,
}
struct BadPage {
    store: FileStore,
    at: u64,
    fault: PageFault,
    chunks: AtomicUsize,
}
impl FileRemote for BadPage {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { self.store.manifest(hash) })
    }
    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            let mut page = self.store.manifest_page(hash, start)?;
            if start == self.at {
                match self.fault {
                    PageFault::Identity => page.hash = "f".repeat(64),
                    PageFault::Order => page.start = start + 1,
                    PageFault::Missing => {
                        page.chunk_hashes.pop();
                    }
                    PageFault::Oversized => page.chunk_hashes.push([0; 32]),
                }
            }
            Ok(page)
        })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            self.chunks.fetch_add(1, Ordering::SeqCst);
            self.store.chunk(hash, index)
        })
    }
}

#[tokio::test]
async fn malformed_first_and_final_pages_fail_before_downloading_or_sharing() {
    let (_source_dir, source, manifest) = paged_fixture();
    for at in [0, 256] {
        for fault in [
            PageFault::Identity,
            PageFault::Order,
            PageFault::Missing,
            PageFault::Oversized,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let store = FileStore::open(dir.path()).unwrap();
            let remote = Arc::new(BadPage {
                store: source.clone(),
                at,
                fault,
                chunks: AtomicUsize::new(0),
            });
            let transfer =
                Transfer::download(store.clone(), remote.clone(), &manifest.hash).unwrap();
            let states = transfer.states();
            let error = transfer.wait().await.unwrap_err();
            match fault {
                PageFault::Identity | PageFault::Order => assert!(
                    matches!(error, FileError::Integrity(_)),
                    "page {at} with {fault:?}: {error}"
                ),
                PageFault::Missing | PageFault::Oversized => assert!(
                    matches!(error, FileError::Invalid(_)),
                    "page {at} with {fault:?}: {error}"
                ),
            }
            assert_eq!(states.borrow().phase, TransferPhase::Failed);
            assert_eq!(states.borrow().verified_bytes, 0);
            assert_eq!(remote.chunks.load(Ordering::SeqCst), 0);
            assert!(
                !dir.path()
                    .join("objects")
                    .join(&manifest.hash[..2])
                    .join(&manifest.hash[2..4])
                    .join(&manifest.hash)
                    .exists()
            );
            assert!(store.manifest(&manifest.hash).is_err());
            assert!(store.manifest_page(&manifest.hash, 0).is_err());
        }
    }
}

#[test]
fn correct_root_with_a_corrupt_persisted_hash_table_never_returns_ready() {
    let (dir, store, manifest, bytes) = fixture(CHUNK_SIZE + 7);
    let blob = store.ready_path(&manifest.hash).unwrap();
    assert_eq!(
        blake3::hash(&fs::read(&blob).unwrap()).to_hex().as_str(),
        manifest.hash
    );
    let path = dir
        .path()
        .join("store")
        .join("manifests")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    let mut table = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    table.seek(SeekFrom::End(-1)).unwrap();
    let mut last = [0];
    table.read_exact(&mut last).unwrap();
    last[0] ^= 1;
    table.seek(SeekFrom::End(-1)).unwrap();
    table.write_all(&last).unwrap();
    table.sync_all().unwrap();
    drop(table);
    let reopened = FileStore::open(dir.path().join("store")).unwrap();
    assert_eq!(reopened.manifest(&manifest.hash).unwrap(), manifest);
    assert!(matches!(
        reopened.ready_path(&manifest.hash),
        Err(FileError::Integrity(_))
    ));
    assert!(matches!(
        reopened.chunk(&manifest.hash, 1),
        Err(FileError::Integrity(_))
    ));
    assert_eq!(fs::read(blob).unwrap(), bytes);
}

#[tokio::test]
async fn final_scan_rechecks_the_persisted_table_even_when_downloaded_root_is_correct() {
    let (_dir, source, manifest, _) = fixture(CHUNK_SIZE + 17);
    let directory = tempfile::tempdir().unwrap();
    let store = FileStore::open(directory.path()).unwrap();
    let remote = Remote::new(source, Fault::Pause(1));
    let transfer = Transfer::download(store.clone(), remote.clone(), &manifest.hash).unwrap();
    let mut states = transfer.states();
    durable_prefix(&mut states, CHUNK_SIZE as u64).await;
    let path = directory
        .path()
        .join("progress")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(format!("{}.manifest", manifest.hash));
    let mut table = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let first_hash = -(manifest.chunk_count() as i64 * 32);
    table.seek(SeekFrom::End(first_hash)).unwrap();
    let mut byte = [0];
    table.read_exact(&mut byte).unwrap();
    byte[0] ^= 1;
    table.seek(SeekFrom::End(first_hash)).unwrap();
    table.write_all(&byte).unwrap();
    table.sync_all().unwrap();
    drop(table);
    remote.release.notify_one();
    assert!(matches!(
        transfer.wait().await,
        Err(FileError::Integrity(_))
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    assert!(
        !directory
            .path()
            .join("manifests")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash)
            .exists()
    );
    assert!(
        !directory
            .path()
            .join("objects")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash)
            .exists()
    );
    assert!(store.ready_path(&manifest.hash).is_err());
    assert!(store.manifest_page(&manifest.hash, 0).is_err());
}
