#![cfg(not(target_arch = "wasm32"))]

use futures::{future::BoxFuture, poll};
use std::{
    fs,
    io::{Read, Write},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};
use uniffi_core::async_runtime::TaskError;
use weft_core::{
    CancellationToken,
    files::{
        CHUNK_SIZE, FileError, FileRemote, FileResult, FileStore, MAX_MANIFEST_PAGE_CHUNKS,
        Manifest, ManifestPage, TransferPhase, TransferState,
    },
    managed_files::{MANAGED_FILE_QUEUE_CAPACITY, ManagedFileError, ManagedFiles},
    service::Owner,
};

const DEADLINE: Duration = Duration::from_secs(5);

#[tokio::test]
async fn owned_stream_reply_drop_keeps_publication_owned_and_close_rejects_live_writer() {
    let root = tempfile::tempdir().unwrap();
    let cas_root = root.path().join("cas");
    let files = ManagedFiles::new(FileStore::open(&cas_root).unwrap());
    let stop = CancellationToken::new();
    let source = root.path().join("owned.part");
    let mut writer = files.create_owned_file(&source, 7).unwrap();
    writer.write(b"content", &stop).unwrap();
    let owned = writer.finish(&stop).unwrap();
    let expected = owned.manifest().clone();
    let mut seal = Box::pin(files.seal_owned_stream_cancellable(owned, stop.clone()));
    assert!(poll!(seal.as_mut()).is_pending());
    drop(seal);
    // A read can reach its own queue before the detached seal publishes the object.
    let path = tokio::time::timeout(DEADLINE, async {
        loop {
            match files.ready_path(&expected.hash).await {
                Err(ManagedFileError::File(FileError::Io(error)))
                    if error.kind() == std::io::ErrorKind::NotFound =>
                {
                    tokio::task::yield_now().await;
                }
                result => break result.unwrap(),
            }
        }
    })
    .await
    .expect("the worker must publish after its observer is dropped");
    assert_eq!(fs::read(path).unwrap(), b"content");

    let mut live = files
        .create_owned_file(root.path().join("live.part"), 1)
        .unwrap();
    files.close().await.unwrap();
    assert!(matches!(live.write(b"x", &stop), Err(FileError::Cancelled)));
    assert!(matches!(live.finish(&stop), Err(FileError::Cancelled)));
    assert!(matches!(
        files.create_owned_file(root.path().join("closed.part"), 0),
        Err(ManagedFileError::Closed)
    ));
    assert!(!root.path().join("closed.part").exists());
    assert_eq!(
        FileStore::open(&cas_root)
            .unwrap()
            .manifest(&expected.hash)
            .unwrap(),
        expected
    );
}

#[tokio::test]
async fn cancelled_owned_seal_retains_raw_recovery_without_a_published_object() {
    let root = tempfile::tempdir().unwrap();
    let cas_root = root.path().join("cas");
    let files = ManagedFiles::new(FileStore::open(&cas_root).unwrap());
    let source = root.path().join("owned.part");
    let stop = CancellationToken::new();
    let mut writer = files.create_owned_file(&source, 7).unwrap();
    writer.write(b"content", &stop).unwrap();
    let owned = writer.finish(&stop).unwrap();
    let hash = owned.manifest().hash.clone();
    stop.cancel();
    assert!(matches!(
        files.seal_owned_stream_cancellable(owned, stop).await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert_no_staging(&cas_root);
    files.close().await.unwrap();
    assert_eq!(fs::read(source).unwrap(), b"content");
    assert!(
        FileStore::open(cas_root)
            .unwrap()
            .open_reader(&hash)
            .is_err()
    );
}

#[tokio::test]
async fn close_drains_queued_owned_candidate_and_preserves_raw_recovery() {
    let root = tempfile::tempdir().unwrap();
    let cas_root = root.path().join("cas");
    let store = FileStore::open(&cas_root).unwrap();
    let files = ManagedFiles::new(store.clone());
    let source = root.path().join("owned.part");
    let stop = CancellationToken::new();
    let mut writer = files.create_owned_file(&source, 7).unwrap();
    writer.write(b"content", &stop).unwrap();
    let owned = writer.finish(&stop).unwrap();
    let hash = owned.manifest().hash.clone();
    let remote = Remote::new(CHUNK_SIZE + 1, Some(0));
    let transfer = files
        .download(remote.clone(), &remote.manifest.hash)
        .await
        .unwrap();
    remote.wait_until_paused().await;
    let mut seal = Box::pin(files.seal_owned_stream_cancellable(owned, stop));
    assert!(poll!(seal.as_mut()).is_pending());
    tokio::time::timeout(DEADLINE, files.close())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        seal.await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(matches!(
        transfer.wait().await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert_no_staging(&cas_root);
    assert!(store.open_reader(&hash).is_err());
    assert_eq!(fs::read(source).unwrap(), b"content");
}

struct Remote {
    bytes: Vec<u8>,
    manifest: Manifest,
    pause_at: Option<u64>,
    manifests: AtomicUsize,
    requested: Mutex<Vec<u64>>,
    paused: Notify,
    release: Notify,
    active: AtomicUsize,
}

impl Remote {
    fn new(size: usize, pause_at: Option<u64>) -> Arc<Self> {
        let bytes = (0..size)
            .map(|index| ((index * 17 + index / 251) % 256) as u8)
            .collect::<Vec<_>>();
        let manifest = Manifest {
            hash: blake3::hash(&bytes).to_hex().to_string(),
            size: size as u64,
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

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            assert_eq!(hash, self.manifest.hash);
            let page = ManifestPage {
                hash: hash.to_owned(),
                start,
                chunk_hashes: self
                    .bytes
                    .chunks(CHUNK_SIZE)
                    .skip(start as usize)
                    .take(MAX_MANIFEST_PAGE_CHUNKS)
                    .map(|bytes| *blake3::hash(bytes).as_bytes())
                    .collect(),
            };
            page.validate(&self.manifest, start)?;
            Ok(page)
        })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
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

async fn durable_prefix(states: &mut watch::Receiver<TransferState>, expected: u64) {
    tokio::time::timeout(DEADLINE, async {
        loop {
            if states.borrow_and_update().verified_bytes == expected {
                return;
            }
            states
                .changed()
                .await
                .expect("transfer ended before durable progress");
        }
    })
    .await
    .expect("the first chunk should be durable while the second is gated");
}

#[tokio::test]
async fn close_stops_slow_remote_drains_writer_and_cancels_queued_work() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileStore::open(dir.path().join("cas")).unwrap();
    let files = ManagedFiles::new(store.clone());
    let remote = Remote::new(CHUNK_SIZE * 3 + 19, Some(1));
    let transfer = files
        .download(remote.clone(), &remote.manifest.hash)
        .await
        .unwrap();
    let mut states = transfer.states();
    remote.wait_until_paused().await;
    durable_prefix(&mut states, CHUNK_SIZE as u64).await;
    assert!((1..=8).contains(&remote.active.load(Ordering::SeqCst)));

    let queued_remote = Remote::new(47, None);
    // The active operation owns the sole worker. This request waits for shared-use
    // acquisition, so it has no admitted Pending transfer or cancellation handle yet.
    let mut queued = Box::pin(files.download(queued_remote.clone(), &queued_remote.manifest.hash));
    assert!(poll!(queued.as_mut()).is_pending());
    let source = dir.path().join("source");
    fs::write(&source, b"queued import").unwrap();
    let mut import = Box::pin(files.import_file(&source));
    let mut ready = Box::pin(files.ready_path(&remote.manifest.hash));
    assert!(poll!(import.as_mut()).is_pending());
    assert!(poll!(ready.as_mut()).is_pending());

    files.begin_close();
    assert!(matches!(
        files.download(remote.clone(), &remote.manifest.hash).await,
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
        queued.await,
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
    assert_eq!(queued_remote.manifests.load(Ordering::SeqCst), 0);
    assert!(queued_remote.requested.lock().unwrap().is_empty());
    assert!(store.ready_path(&remote.manifest.hash).is_err());
    assert_eq!(
        fs::metadata(
            dir.path()
                .join("cas")
                .join("progress")
                .join(&remote.manifest.hash[..2])
                .join(&remote.manifest.hash[2..4])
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
        .await
        .unwrap();
    let mut states = transfer.states();
    remote.wait_until_paused().await;
    durable_prefix(&mut states, CHUNK_SIZE as u64).await;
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
        .await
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
            .await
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
async fn acquisition_admission_is_bounded_and_abandoned_downloads_never_start() {
    let dir = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(dir.path()).unwrap());
    let remote = Remote::new(CHUNK_SIZE + 5, Some(0));
    let active = files
        .download(remote.clone(), &remote.manifest.hash)
        .await
        .unwrap();
    remote.wait_until_paused().await;

    let queued_remote = Remote::new(23, None);
    let mut queued = Vec::new();
    for _ in 0..MANAGED_FILE_QUEUE_CAPACITY {
        let mut admission =
            Box::pin(files.download(queued_remote.clone(), &queued_remote.manifest.hash));
        assert!(poll!(admission.as_mut()).is_pending());
        queued.push(admission);
    }
    assert!(matches!(
        files
            .download(queued_remote.clone(), &queued_remote.manifest.hash)
            .await,
        Err(ManagedFileError::Capacity)
    ));
    // No object command has been admitted. Abandoning these acquire observers must
    // discard returned guards, without ever submitting their remote work. Admitted
    // Pending cancellation is checked separately against the real gate in use_tests.
    drop(queued);
    active.cancel();
    assert!(matches!(
        tokio::time::timeout(DEADLINE, active.wait()).await.unwrap(),
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    // Allow one command slot to open, then a FIFO acquisition joins the abandoned acquires.
    tokio::time::timeout(DEADLINE, async {
        loop {
            match files.acquire_use().await {
                Ok(guard) => {
                    drop(guard);
                    break;
                }
                Err(ManagedFileError::Capacity) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected acquisition result: {error}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(queued_remote.manifests.load(Ordering::SeqCst), 0);
    assert!(queued_remote.requested.lock().unwrap().is_empty());
    files
        .download(queued_remote.clone(), &queued_remote.manifest.hash)
        .await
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
    let manifest_path = root
        .join("manifests")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(&manifest.hash);
    let mut corrupt = fs::read(&manifest_path).unwrap();
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(manifest_path, corrupt).unwrap();

    let files = ManagedFiles::new(store);
    assert!(matches!(
        files.import_file(&source).await,
        Err(ManagedFileError::File(FileError::Integrity(_)))
    ));
    assert!(files.ready_path(&manifest.hash).await.is_err());
    assert!(
        !root
            .join("objects")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash)
            .exists()
    );
    assert!(!fs::read_dir(root.join("staging")).unwrap().any(|entry| {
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
async fn imports_above_eight_mib_and_ready_paths_reverify_content() {
    let dir = tempfile::tempdir().unwrap();
    let files = ManagedFiles::new(FileStore::open(dir.path().join("cas")).unwrap());
    let source = dir.path().join("source");
    let bytes = vec![91; 9 * 1024 * 1024 + 17];
    fs::write(&source, &bytes).unwrap();
    let large = files.import_file(&source).await.unwrap();
    assert_eq!(large.size, bytes.len() as u64);
    assert_eq!(large.hash, blake3::hash(&bytes).to_hex().as_str());
    assert_eq!(
        fs::read(files.ready_path(&large.hash).await.unwrap()).unwrap(),
        bytes
    );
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

    fn manifest_page<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async { unreachable!("manifest panics before any page") })
    }
    fn chunk<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async { unreachable!("manifest panics before any chunk") })
    }
}

#[tokio::test]
async fn worker_failure_is_typed_and_retained_across_repeated_close() {
    let dir = tempfile::tempdir().unwrap();
    let store = FileStore::open(dir.path().join("cas")).unwrap();
    let files = ManagedFiles::new(store.clone());
    let hash = blake3::hash(b"worker failure").to_hex().to_string();
    let transfer = files
        .download(Arc::new(PanickingRemote), &hash)
        .await
        .unwrap();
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
        files.download(Arc::new(PanickingRemote), &hash).await,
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
        .await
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

#[tokio::test]
async fn cancelled_queued_import_does_not_publish_or_close_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let files = ManagedFiles::new(store.clone());
    let remote = Remote::new(CHUNK_SIZE + 7, Some(0));
    let active = files
        .download(remote.clone(), &remote.manifest.hash)
        .await
        .unwrap();
    remote.wait_until_paused().await;
    let source = dir.path().join("source");
    fs::write(&source, b"cancelled import must leave the source untouched").unwrap();
    let cancel = CancellationToken::new();
    let mut import = Box::pin(files.import_file_cancellable(&source, cancel.clone()));
    assert!(poll!(import.as_mut()).is_pending());
    cancel.cancel();
    active.cancel();
    assert!(matches!(
        active.wait().await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(matches!(
        tokio::time::timeout(DEADLINE, import).await.unwrap(),
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    let expected = fs::read(&source).unwrap();
    let hash = blake3::hash(&expected).to_hex().to_string();
    assert!(
        !root
            .join("objects")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash)
            .exists()
    );
    assert_no_staging(&root);
    let imported = files.import_file(&source).await.unwrap();
    assert_eq!(
        fs::read(files.ready_path(&imported.hash).await.unwrap()).unwrap(),
        expected
    );
    files.close().await.unwrap();
}

fn write_scan_source(path: &Path) -> Manifest {
    let mut file = fs::File::create(path).unwrap();
    let mut digest = blake3::Hasher::new();
    let mut block = vec![0; CHUNK_SIZE];
    for index in 0..260 {
        block.fill((index % 251) as u8);
        file.write_all(&block).unwrap();
        digest.update(&block);
    }
    Manifest {
        hash: digest.finalize().to_hex().to_string(),
        size: 65 * 1024 * 1024,
    }
}

fn assert_no_staging(root: &Path) {
    assert!(!fs::read_dir(root.join("staging")).unwrap().any(|entry| {
        entry
            .unwrap()
            .path()
            .extension()
            .is_some_and(|extension| extension == "tmp")
    }));
}

async fn started_scan(root: &Path) {
    tokio::time::timeout(DEADLINE, async {
        loop {
            let started = fs::read_dir(root.join("staging")).unwrap().any(|entry| {
                let entry = entry.unwrap();
                entry.file_name().to_string_lossy().starts_with("import-")
                    && entry
                        .metadata()
                        .is_ok_and(|metadata| metadata.len() >= CHUNK_SIZE as u64)
            });
            if started {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an import must start copying before this test cancels it");
}

fn verify_source(path: &Path, expected: &Manifest) {
    let mut file = fs::File::open(path).unwrap();
    let mut digest = blake3::Hasher::new();
    let mut block = vec![0; CHUNK_SIZE];
    loop {
        let read = file.read(&mut block).unwrap();
        if read == 0 {
            break;
        }
        digest.update(&block[..read]);
    }
    assert_eq!(file.metadata().unwrap().len(), expected.size);
    assert_eq!(digest.finalize().to_hex().as_str(), expected.hash);
}

#[tokio::test]
async fn explicit_import_cancel_stops_a_started_scan_and_releases_its_writer() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let files = ManagedFiles::new(store.clone());
    let source = dir.path().join("source");
    let expected = write_scan_source(&source);
    let cancel = CancellationToken::new();
    let import = files.import_file_cancellable(&source, cancel.clone());
    let (result, ()) = tokio::join!(import, async {
        started_scan(&root).await;
        cancel.cancel();
    });
    assert!(matches!(
        result,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(
        !root
            .join("objects")
            .join(&expected.hash[..2])
            .join(&expected.hash[2..4])
            .join(&expected.hash)
            .exists()
    );
    assert!(store.ready_path(&expected.hash).is_err());
    assert_no_staging(&root);
    verify_source(&source, &expected);
    let spare = dir.path().join("spare");
    fs::write(&spare, b"writer released after explicit cancellation").unwrap();
    let manifest = files.import_file(&spare).await.unwrap();
    assert_eq!(manifest.size, fs::metadata(spare).unwrap().len());
    files.close().await.unwrap();
}

#[tokio::test]
async fn owner_close_cancels_a_started_import_scan_and_drains_file_resources() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cas");
    let store = FileStore::open(&root).unwrap();
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    owner.attach_files(store.clone()).unwrap();
    let files = owner.files().unwrap();
    let source = dir.path().join("source");
    let expected = write_scan_source(&source);
    let (result, ()) = tokio::join!(files.import_file(&source), async {
        started_scan(&root).await;
        tokio::time::timeout(DEADLINE, owner.close())
            .await
            .unwrap()
            .unwrap();
    });
    assert!(matches!(
        result,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(
        !root
            .join("objects")
            .join(&expected.hash[..2])
            .join(&expected.hash[2..4])
            .join(&expected.hash)
            .exists()
    );
    assert_no_staging(&root);
    verify_source(&source, &expected);
    assert!(owner.lifetime().is_cancelled());
    assert!(matches!(
        files.import_file(&source).await,
        Err(ManagedFileError::Closed)
    ));
    owner.close().await.unwrap();
    let weak = Arc::downgrade(&owner);
    drop(owner);
    assert!(weak.upgrade().is_none());
    let spare = dir.path().join("spare");
    fs::write(&spare, b"owner close drained its blocking writer").unwrap();
    store.import_file(spare).unwrap();
}

#[tokio::test]
async fn returned_readers_keep_fixed_content_and_release_pins_after_runtime_close() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    fs::write(&source, b"first immutable version").unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let files = ManagedFiles::new(store.clone());
    let first = files.import_file(&source).await.unwrap();
    let mut reader = files.open_reader(&first.hash).await.unwrap();
    assert_eq!(store.pin_count(&first.hash).unwrap(), 1);
    fs::write(&source, b"another published version").unwrap();
    let second = files.import_file(&source).await.unwrap();
    assert_ne!(first.hash, second.hash);
    assert_eq!(reader.manifest(), &first);
    files.close().await.unwrap();
    assert!(matches!(
        files.open_reader(&first.hash).await,
        Err(ManagedFileError::Closed)
    ));
    assert_eq!(store.pin_count(&first.hash).unwrap(), 1);
    let size = first.size;
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            reader.read_at(0, size).unwrap().as_ref(),
            b"first immutable version"
        );
    })
    .await
    .unwrap();
    assert_eq!(store.pin_count(&first.hash).unwrap(), 0);
    assert_eq!(store.pin_count(&second.hash).unwrap(), 0);
}

#[tokio::test]
async fn close_cancels_queued_reader_requests_without_retaining_pins() {
    let directory = tempfile::tempdir().unwrap();
    let source = directory.path().join("source");
    fs::write(&source, b"local content while download is blocked").unwrap();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let manifest = store.import_file(&source).unwrap();
    let files = ManagedFiles::new(store.clone());
    let remote = Remote::new(CHUNK_SIZE + 1, Some(0));
    let transfer = files
        .download(remote.clone(), &remote.manifest.hash)
        .await
        .unwrap();
    remote.wait_until_paused().await;
    let mut abandoned = Box::pin(files.open_reader(&manifest.hash));
    assert!(poll!(&mut abandoned).is_pending());
    drop(abandoned);
    let mut pending = Box::pin(files.open_reader(&manifest.hash));
    assert!(poll!(&mut pending).is_pending());
    tokio::time::timeout(DEADLINE, files.close())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        pending.await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert!(matches!(
        transfer.wait().await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    assert_eq!(store.pin_count(&manifest.hash).unwrap(), 0);
}
