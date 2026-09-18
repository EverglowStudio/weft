#![cfg(not(target_arch = "wasm32"))]

use futures::{future::BoxFuture, poll};
use std::{
    fs,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};
use uniffi_core::async_runtime::TaskError;
use weft_core::{
    files::{
        CHUNK_SIZE, FileError, FileRemote, FileResult, FileStore, MAX_FILE_SIZE, Manifest,
        TransferPhase, TransferState,
    },
    managed_files::{MANAGED_FILE_QUEUE_CAPACITY, ManagedFileError, ManagedFiles},
};

const DEADLINE: Duration = Duration::from_secs(5);

struct Remote {
    bytes: Vec<u8>,
    manifest: Manifest,
    pause_at: Option<u32>,
    manifests: AtomicUsize,
    requested: Mutex<Vec<u32>>,
    paused: Notify,
    release: Notify,
    active: AtomicUsize,
}

impl Remote {
    fn new(size: usize, pause_at: Option<u32>) -> Arc<Self> {
        let bytes = (0..size)
            .map(|index| ((index * 17 + index / 251) % 256) as u8)
            .collect::<Vec<_>>();
        let manifest = Manifest {
            hash: blake3::hash(&bytes).to_hex().to_string(),
            size: size as u64,
            chunk_hashes: bytes
                .chunks(CHUNK_SIZE)
                .map(|chunk| *blake3::hash(chunk).as_bytes())
                .collect(),
        };
        Arc::new(Self {
            bytes,
            manifest,
            pause_at,
            manifests: AtomicUsize::new(0),
            requested: Mutex::new(Vec::new()),
            paused: Notify::new(),
            release: Notify::new(),
            active: AtomicUsize::new(0),
        })
    }

    async fn wait_until_paused(&self) {
        tokio::time::timeout(DEADLINE, self.paused.notified())
            .await
            .expect("the remote request should start");
    }
}

struct ActiveRequest<'a>(&'a AtomicUsize);

impl Drop for ActiveRequest<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl FileRemote for Remote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            assert_eq!(hash, self.manifest.hash);
            self.manifests.fetch_add(1, Ordering::SeqCst);
            Ok(self.manifest.clone())
        })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            assert_eq!(hash, self.manifest.hash);
            self.active.fetch_add(1, Ordering::SeqCst);
            let _active = ActiveRequest(&self.active);
            self.requested.lock().unwrap().push(index);
            if self.pause_at == Some(index) {
                self.paused.notify_one();
                self.release.notified().await;
            }
            let start = index as usize * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(self.bytes.len());
            Ok(self.bytes[start..end].to_vec())
        })
    }
}

async fn phase(
    states: &mut watch::Receiver<TransferState>,
    expected: TransferPhase,
) -> TransferState {
    tokio::time::timeout(DEADLINE, async {
        loop {
            let state = states.borrow_and_update().clone();
            if state.phase == expected {
                return state;
            }
            states.changed().await.expect("expected transfer state");
        }
    })
    .await
    .expect("the transfer should reach its expected phase")
}

#[tokio::test]
async fn close_stops_slow_remote_drains_writer_and_cancels_queued_work() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileStore::open(dir.path().join("cas")).unwrap();
    let files = ManagedFiles::new(store.clone());
    let remote = Remote::new(CHUNK_SIZE * 3 + 19, Some(1));
    let transfer = files
        .download(remote.clone(), &remote.manifest.hash)
        .unwrap();
    let states = transfer.states();
    remote.wait_until_paused().await;
    assert_eq!(remote.active.load(Ordering::SeqCst), 1);

    let queued_remote = Remote::new(47, None);
    let queued = files
        .download(queued_remote.clone(), &queued_remote.manifest.hash)
        .unwrap();
    let queued_states = queued.states();
    let source = dir.path().join("source");
    fs::write(&source, b"queued import").unwrap();
    let mut import = Box::pin(files.import_file(&source));
    let mut ready = Box::pin(files.ready_path(&remote.manifest.hash));
    assert!(poll!(import.as_mut()).is_pending());
    assert!(poll!(ready.as_mut()).is_pending());

    files.begin_close();
    assert!(matches!(
        files.download(remote.clone(), &remote.manifest.hash),
        Err(ManagedFileError::Closed)
    ));
    assert!(matches!(
        files.import_file(&source).await,
        Err(ManagedFileError::Closed)
    ));
    assert!(matches!(
        files.ready_path(&remote.manifest.hash).await,
        Err(ManagedFileError::Closed)
    ));
    let mut abandoned_close = Box::pin(files.close());
    assert!(poll!(abandoned_close.as_mut()).is_pending());
    drop(abandoned_close);
    let (first, second) = tokio::time::timeout(DEADLINE, async {
        tokio::join!(files.close(), files.close())
    })
    .await
    .expect("close must interrupt and drain the pending remote");
    first.unwrap();
    second.unwrap();
    files.close().await.unwrap();

    assert_eq!(remote.active.load(Ordering::SeqCst), 0);
    assert!(matches!(
        transfer.wait().await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(matches!(
        queued.wait().await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(matches!(
        import.await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(matches!(
        ready.await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
    assert_eq!(states.borrow().verified_bytes, CHUNK_SIZE as u64);
    assert_eq!(queued_states.borrow().phase, TransferPhase::Cancelled);
    assert_eq!(queued_remote.manifests.load(Ordering::SeqCst), 0);
    assert!(queued_remote.requested.lock().unwrap().is_empty());
    assert!(store.ready_path(&remote.manifest.hash).is_err());
    assert_eq!(
        fs::metadata(
            dir.path()
                .join("cas")
                .join(format!("{}.part", remote.manifest.hash))
        )
        .unwrap()
        .len(),
        CHUNK_SIZE as u64
    );
    // Acquiring the real filesystem writer immediately after close proves it is no longer held
    // by a detached transfer or blocking worker.
    store.import_file(&source).unwrap();
}

#[tokio::test]
async fn explicit_cancel_retains_verified_chunks_and_resumes_only_the_missing_suffix() {
    let dir = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(dir.path()).unwrap());
    let size = CHUNK_SIZE * 3 + 11;
    let remote = Remote::new(size, Some(1));
    let transfer = files
        .download(remote.clone(), &remote.manifest.hash)
        .unwrap();
    let states = transfer.states();
    remote.wait_until_paused().await;
    transfer.cancel();
    assert!(matches!(
        tokio::time::timeout(DEADLINE, transfer.wait())
            .await
            .unwrap(),
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert_eq!(remote.active.load(Ordering::SeqCst), 0);
    assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
    assert_eq!(states.borrow().verified_bytes, CHUNK_SIZE as u64);
    assert!(files.ready_path(&remote.manifest.hash).await.is_err());

    let resumed = Remote::new(size, None);
    let transfer = files
        .download(resumed.clone(), &resumed.manifest.hash)
        .unwrap();
    let states = transfer.states();
    let path = tokio::time::timeout(DEADLINE, transfer.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*resumed.requested.lock().unwrap(), vec![1, 2, 3]);
    assert_eq!(fs::read(&path).unwrap(), remote.bytes);
    assert_eq!(states.borrow().phase, TransferPhase::Ready);
    assert_eq!(states.borrow().verified_bytes, size as u64);
    assert_eq!(files.ready_path(&remote.manifest.hash).await.unwrap(), path);
    files.close().await.unwrap();
}

#[tokio::test]
async fn dropping_a_handle_or_wait_future_does_not_cancel_owned_downloads() {
    let dir = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(dir.path()).unwrap());
    for (size, drop_wait) in [(CHUNK_SIZE + 3, false), (CHUNK_SIZE + 7, true)] {
        let remote = Remote::new(size, Some(0));
        let transfer = files
            .download(remote.clone(), &remote.manifest.hash)
            .unwrap();
        let mut states = transfer.states();
        remote.wait_until_paused().await;
        if drop_wait {
            let mut waiting = Box::pin(transfer.wait());
            assert!(poll!(waiting.as_mut()).is_pending());
            drop(waiting);
        } else {
            drop(transfer);
        }
        remote.release.notify_one();
        assert_eq!(
            phase(&mut states, TransferPhase::Ready)
                .await
                .verified_bytes,
            size as u64
        );
        let path = files.ready_path(&remote.manifest.hash).await.unwrap();
        assert_eq!(fs::read(path).unwrap(), remote.bytes);
        assert_eq!(remote.active.load(Ordering::SeqCst), 0);
    }
    files.close().await.unwrap();
}

#[tokio::test]
async fn admission_is_bounded_and_cancelled_queued_downloads_never_start() {
    let dir = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(dir.path()).unwrap());
    let remote = Remote::new(CHUNK_SIZE + 5, Some(0));
    let active = files
        .download(remote.clone(), &remote.manifest.hash)
        .unwrap();
    remote.wait_until_paused().await;

    let queued_remote = Remote::new(23, None);
    let mut queued = Vec::new();
    for _ in 0..MANAGED_FILE_QUEUE_CAPACITY {
        queued.push(
            files
                .download(queued_remote.clone(), &queued_remote.manifest.hash)
                .unwrap(),
        );
    }
    assert!(matches!(
        files.download(queued_remote.clone(), &queued_remote.manifest.hash),
        Err(ManagedFileError::Capacity)
    ));
    for transfer in &queued {
        transfer.cancel();
    }
    active.cancel();
    tokio::time::timeout(DEADLINE, async {
        assert!(matches!(
            active.wait().await,
            Err(ManagedFileError::File(FileError::Cancelled))
        ));
        for transfer in queued {
            assert!(matches!(
                transfer.wait().await,
                Err(ManagedFileError::File(FileError::Cancelled))
            ));
        }
    })
    .await
    .unwrap();
    assert_eq!(queued_remote.manifests.load(Ordering::SeqCst), 0);
    assert!(queued_remote.requested.lock().unwrap().is_empty());
    // Queue rejection and per-request cancellation do not close the runtime.
    files
        .download(queued_remote.clone(), &queued_remote.manifest.hash)
        .unwrap()
        .wait()
        .await
        .unwrap();
    files.close().await.unwrap();
}

#[tokio::test]
async fn import_validation_failure_never_publishes_a_blob_and_does_not_stop_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cas");
    let source = dir.path().join("source");
    fs::write(&source, b"immutable manifest validation").unwrap();
    let store = FileStore::open(&root).unwrap();
    let manifest = store.import_file(&source).unwrap();
    fs::remove_file(store.ready_path(&manifest.hash).unwrap()).unwrap();
    // Keep a syntactically valid but conflicting immutable manifest. Import must reject it,
    // remove its staging file, and never claim the verified source was published.
    let manifest_path = root.join(format!("{}.manifest", manifest.hash));
    let mut corrupt = fs::read(&manifest_path).unwrap();
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(manifest_path, corrupt).unwrap();

    let files = ManagedFiles::new(store);
    assert!(matches!(
        files.import_file(&source).await,
        Err(ManagedFileError::File(FileError::Integrity(_)))
    ));
    assert!(files.ready_path(&manifest.hash).await.is_err());
    assert!(!root.join(format!("{}.blob", manifest.hash)).exists());
    assert!(!fs::read_dir(&root).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("import-")
    }));

    fs::write(&source, b"a different immutable blob").unwrap();
    let valid = files.import_file(&source).await.unwrap();
    let path = files.ready_path(&valid.hash).await.unwrap();
    assert_eq!(fs::read(path).unwrap(), b"a different immutable blob");
    files.close().await.unwrap();
}

#[tokio::test]
async fn imports_enforce_bounds_and_ready_paths_reverify_content() {
    let dir = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
    let source = dir.path().join("source");
    let oversized = fs::File::create(&source).unwrap();
    oversized.set_len(MAX_FILE_SIZE + 1).unwrap();
    drop(oversized);
    assert!(matches!(
        files.import_file(&source).await,
        Err(ManagedFileError::File(FileError::Invalid(_)))
    ));
    assert!(matches!(
        files.import_file(dir.path()).await,
        Err(ManagedFileError::File(FileError::Invalid(_)))
    ));
    #[cfg(unix)]
    {
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&source, &link).unwrap();
        assert!(matches!(
            files.import_file(&link).await,
            Err(ManagedFileError::File(FileError::Invalid(_)))
        ));
    }

    fs::write(&source, b"verified owned bytes").unwrap();
    let manifest = files.import_file(&source).await.unwrap();
    let path = files.ready_path(&manifest.hash).await.unwrap();
    let mut corrupt = fs::read(&path).unwrap();
    corrupt[0] ^= 1;
    fs::write(&path, corrupt).unwrap();
    assert!(matches!(
        files.ready_path(&manifest.hash).await,
        Err(ManagedFileError::File(FileError::Integrity(_)))
    ));
    files.close().await.unwrap();
}

struct PanickingRemote;

impl FileRemote for PanickingRemote {
    fn manifest<'a>(&'a self, _: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async { panic!("injected remote worker panic") })
    }

    fn chunk<'a>(&'a self, _: &'a str, _: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async { unreachable!("manifest panics before any chunk") })
    }
}

#[tokio::test]
async fn worker_failure_is_typed_and_retained_across_repeated_close() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileStore::open(dir.path().join("cas")).unwrap();
    let files = ManagedFiles::new(store.clone());
    let hash = blake3::hash(b"worker failure").to_hex().to_string();
    let transfer = files.download(Arc::new(PanickingRemote), &hash).unwrap();
    let states = transfer.states();
    assert!(
        matches!(tokio::time::timeout(DEADLINE, transfer.wait()).await.unwrap(), Err(ManagedFileError::File(FileError::Worker(error))) if error.is_panic())
    );
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    for _ in 0..2 {
        assert!(matches!(
            files.close().await,
            Err(ManagedFileError::Worker(TaskError::Panicked))
        ));
    }
    assert!(matches!(
        files.download(Arc::new(PanickingRemote), &hash),
        Err(ManagedFileError::Closed)
    ));
    let source = dir.path().join("source");
    fs::write(&source, b"writer released after panic").unwrap();
    store.import_file(source).unwrap();
}

#[tokio::test]
async fn dropping_runtime_cancels_without_a_strong_owner_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let files = Arc::new(ManagedFiles::new(FileStore::open(dir.path()).unwrap()));
    let weak = Arc::downgrade(&files);
    let remote = Remote::new(CHUNK_SIZE + 13, Some(0));
    let transfer = files
        .download(remote.clone(), &remote.manifest.hash)
        .unwrap();
    remote.wait_until_paused().await;
    drop(files);
    assert!(weak.upgrade().is_none());
    assert!(matches!(
        tokio::time::timeout(DEADLINE, transfer.wait())
            .await
            .unwrap(),
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert_eq!(remote.active.load(Ordering::SeqCst), 0);
}
