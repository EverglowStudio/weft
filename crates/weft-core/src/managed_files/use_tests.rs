//! Real temporary-CAS contracts. These tests never remove a published object.

use super::*;
use crate::files::{ExactReleaseGuard, ManifestPage};
use futures::{future::BoxFuture, poll};
use std::{
    fs,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc as blocking_channel,
    },
    time::Duration,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);

struct Cas {
    directory: tempfile::TempDir,
    store: FileStore,
    independent: FileStore,
    manifest: Manifest,
    bytes: &'static [u8],
}

async fn cas(bytes: &'static [u8]) -> Cas {
    tokio::task::spawn_blocking(move || {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("input");
        fs::write(&source, bytes).unwrap();
        let root = directory.path().join("cas");
        let store = FileStore::open(&root).unwrap();
        let manifest = store.import_file(source).unwrap();
        let independent = FileStore::open(root).unwrap();
        Cas {
            directory,
            store,
            independent,
            manifest,
            bytes,
        }
    })
    .await
    .unwrap()
}

async fn release_gate(cas: &Cas) -> FileResult<ExactReleaseGuard> {
    let store = cas.independent.clone();
    let manifest = cas.manifest.clone();
    tokio::task::spawn_blocking(move || store.try_release_exact(&manifest))
        .await
        .unwrap()
}

async fn busy(cas: &Cas) {
    assert!(matches!(release_gate(cas).await, Err(FileError::Busy)));
}

async fn acquired(cas: &Cas) -> FileUse {
    let store = cas.store.clone();
    tokio::task::spawn_blocking(move || store.acquire_use().unwrap())
        .await
        .unwrap()
}

async fn intact(cas: &Cas) {
    drop(release_gate(cas).await.unwrap());
    let store = cas.independent.clone();
    let manifest = cas.manifest.clone();
    let bytes = cas.bytes;
    let staging = cas.directory.path().join("cas/staging");
    tokio::task::spawn_blocking(move || {
        let mut reader = store.open_reader(&manifest.hash).unwrap();
        assert_eq!(reader.read_at(0, manifest.size).unwrap().as_ref(), bytes);
        assert!(
            reader
                .read_at(manifest.size, manifest.size)
                .unwrap()
                .is_empty()
        );
        assert_eq!(fs::read_dir(staging).unwrap().count(), 0);
    })
    .await
    .unwrap();
}

// The actual queue and run loop are unchanged. Delaying the first receive makes Pending
// and cancellation-before-dequeue deterministic, without mocking filesystem or lock calls.
fn paused_queue(store: FileStore) -> (ManagedFiles, oneshot::Sender<()>) {
    let (tx, rx) = mpsc::channel(MANAGED_FILE_QUEUE_CAPACITY);
    let (reads, read_rx) = mpsc::channel(MANAGED_FILE_QUEUE_CAPACITY);
    let stop = CancellationToken::new();
    let (start, started) = oneshot::channel();
    let worker_store = store.clone();
    let worker_stop = stop.clone();
    let task = crate::spawn(async move {
        started.await.map_err(|_| TaskError::ExecutorStopped)?;
        run(worker_store, rx, read_rx, worker_stop).await
    });
    (
        ManagedFiles {
            tx: Mutex::new(tx),
            reads,
            stop,
            done: Owned::observe(async move { task.wait().await? }, || {
                Err(TaskError::ExecutorStopped)
            }),
            writer_store: store,
        },
        start,
    )
}

struct DiskRemote {
    store: FileStore,
    manifests: AtomicUsize,
}

impl DiskRemote {
    fn new(store: FileStore) -> Arc<Self> {
        Arc::new(Self {
            store,
            manifests: AtomicUsize::new(0),
        })
    }
}

impl FileRemote for DiskRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            self.manifests.fetch_add(1, Ordering::SeqCst);
            self.store.manifest(hash)
        })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move { self.store.manifest_page(hash, start) })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move { self.store.chunk(hash, index) })
    }
}

#[tokio::test]
async fn acquisition_uses_real_gate_and_idle_runtime_never_pins_the_store() {
    let cas = cas(b"idle runtime is not an active use").await;
    let files = ManagedFiles::new(cas.store.clone());
    intact(&cas).await;
    let guard = files.acquire_use().await.unwrap();
    busy(&cas).await;
    files.close().await.unwrap();
    // Closing admission cannot revoke a guard transferred to the caller.
    busy(&cas).await;
    drop(guard);
    intact(&cas).await;
    assert!(matches!(
        files.acquire_use().await,
        Err(ManagedFileError::Closed)
    ));
}

#[tokio::test]
async fn exclusive_gate_rejects_public_admission_before_remote_or_object_work() {
    let cas = cas(b"exclusive acquisition wins first").await;
    let files = ManagedFiles::new(cas.store.clone());
    let remote = DiskRemote::new(cas.store.clone());
    let guard = release_gate(&cas).await.unwrap();
    assert!(matches!(
        files.acquire_use().await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    assert!(matches!(
        files.download(remote.clone(), &cas.manifest.hash).await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    assert!(matches!(
        files.import_file(cas.directory.path().join("input")).await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    assert!(matches!(
        files.ready_path(&cas.manifest.hash).await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    assert!(matches!(
        files.open_reader(&cas.manifest.hash).await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    let raw_store = cas.store.clone();
    let raw_remote = remote.clone();
    let raw_hash = cas.manifest.hash.clone();
    // The standalone synchronous entry also acquires before spawn, on its blocking caller.
    assert!(matches!(
        tokio::task::spawn_blocking(move || Transfer::download(raw_store, raw_remote, &raw_hash))
            .await
            .unwrap(),
        Err(FileError::Busy)
    ));
    assert_eq!(remote.manifests.load(Ordering::SeqCst), 0);
    drop(guard);
    files.ready_path(&cas.manifest.hash).await.unwrap();
    files.close().await.unwrap();
    intact(&cas).await;
}

#[tokio::test]
async fn abandoned_acquisition_is_joined_without_leaking_its_returned_guard() {
    let cas = cas(b"detached acquisition reply").await;
    let (files, start) = paused_queue(cas.store.clone());
    let mut acquire = Box::pin(files.acquire_use());
    assert!(poll!(acquire.as_mut()).is_pending());
    drop(acquire);
    start.send(()).unwrap();
    // The next FIFO acquisition completes only after the abandoned reply is dropped.
    drop(
        tokio::time::timeout(WAIT, files.acquire_use())
            .await
            .unwrap()
            .unwrap(),
    );
    files.close().await.unwrap();
    intact(&cas).await;
}

#[tokio::test]
async fn pending_observer_drop_retains_guard_until_queue_close_actually_drains() {
    let cas = cas(b"pending guard survives its observer").await;
    let remote = DiskRemote::new(cas.store.clone());
    let (files, start) = paused_queue(cas.store.clone());
    let transfer = files
        .submit_download(
            remote.clone(),
            &cas.manifest.hash,
            acquired(&cas).await,
            false,
        )
        .unwrap();
    let states = transfer.states();
    assert_eq!(states.borrow().phase, TransferPhase::Pending);
    busy(&cas).await;
    drop(transfer);
    files.begin_close();
    busy(&cas).await;
    let mut close = Box::pin(files.close());
    assert!(poll!(close.as_mut()).is_pending());
    drop(close);
    start.send(()).unwrap();
    tokio::time::timeout(WAIT, files.close())
        .await
        .unwrap()
        .unwrap();
    files.close().await.unwrap();
    assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
    assert_eq!(remote.manifests.load(Ordering::SeqCst), 0);
    // A rejected command also releases the newly supplied guard before returning.
    assert!(matches!(
        files.submit_download(remote, &cas.manifest.hash, acquired(&cas).await, false),
        Err(ManagedFileError::Closed)
    ));
    intact(&cas).await;
}

#[tokio::test]
async fn sixteen_pending_guards_cancel_without_starting_remote_and_capacity_stays_fixed() {
    let cas = cas(b"sixteen admitted operations").await;
    let remote = DiskRemote::new(cas.store.clone());
    let (files, start) = paused_queue(cas.store.clone());
    assert_eq!(MANAGED_FILE_QUEUE_CAPACITY, 16);
    let mut pending = Vec::new();
    for _ in 0..MANAGED_FILE_QUEUE_CAPACITY {
        let transfer = files
            .submit_download(
                remote.clone(),
                &cas.manifest.hash,
                acquired(&cas).await,
                false,
            )
            .unwrap();
        assert_eq!(transfer.states().borrow().phase, TransferPhase::Pending);
        pending.push(transfer);
    }
    assert!(matches!(
        files.submit_download(
            remote.clone(),
            &cas.manifest.hash,
            acquired(&cas).await,
            false
        ),
        Err(ManagedFileError::Capacity)
    ));
    for transfer in &pending {
        transfer.cancel();
    }
    busy(&cas).await;
    start.send(()).unwrap();
    tokio::time::timeout(WAIT, async {
        for transfer in pending {
            let states = transfer.states();
            assert!(matches!(
                transfer.wait().await,
                Err(ManagedFileError::File(FileError::Cancelled))
            ));
            assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
        }
    })
    .await
    .unwrap();
    assert_eq!(remote.manifests.load(Ordering::SeqCst), 0);
    intact(&cas).await;
    // Per-request cancellation and capacity failure did not close the runtime.
    let path = files
        .download(remote, &cas.manifest.hash)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let bytes = cas.bytes;
    tokio::task::spawn_blocking(move || assert_eq!(fs::read(path).unwrap(), bytes))
        .await
        .unwrap();
    files.close().await.unwrap();
    intact(&cas).await;
}

struct BlockedDiskRemote {
    disk: Arc<DiskRemote>,
    entered: Notify,
    resume: Mutex<Option<blocking_channel::Receiver<()>>>,
    left: AtomicBool,
}

impl FileRemote for BlockedDiskRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            let manifest = self.disk.manifest(hash).await?;
            self.entered.notify_one();
            // Deliberately keep the actual transfer blocking worker inside this call.
            // A cancel signal cannot replace its physical completion.
            self.resume
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .recv_timeout(WAIT)
                .unwrap();
            self.left.store(true, Ordering::SeqCst);
            Ok(manifest)
        })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        self.disk.manifest_page(hash, start)
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        self.disk.chunk(hash, index)
    }
}

#[tokio::test]
async fn observer_and_close_future_drop_cannot_release_an_active_blocking_worker() {
    for drop_wait in [false, true] {
        let target = cas(b"unrelated local object remains protected too").await;
        let source = cas(b"actual remote immutable bytes").await;
        let files = ManagedFiles::new(target.store.clone());
        let (resume, continued) = blocking_channel::channel();
        let remote = Arc::new(BlockedDiskRemote {
            disk: DiskRemote::new(source.store.clone()),
            entered: Notify::new(),
            resume: Mutex::new(Some(continued)),
            left: AtomicBool::new(false),
        });
        let transfer = files
            .download(remote.clone(), &source.manifest.hash)
            .await
            .unwrap();
        let states = transfer.states();
        tokio::time::timeout(WAIT, remote.entered.notified())
            .await
            .unwrap();
        if drop_wait {
            let mut waiting = Box::pin(transfer.wait());
            assert!(poll!(waiting.as_mut()).is_pending());
            drop(waiting);
        } else {
            drop(transfer);
        }
        busy(&target).await;
        let mut close = Box::pin(files.close());
        assert!(poll!(close.as_mut()).is_pending());
        assert!(
            tokio::time::timeout(Duration::from_millis(25), close.as_mut())
                .await
                .is_err()
        );
        drop(close);
        assert!(!remote.left.load(Ordering::SeqCst));
        busy(&target).await;
        resume.send(()).unwrap();
        tokio::time::timeout(WAIT, files.close())
            .await
            .unwrap()
            .unwrap();
        assert!(remote.left.load(Ordering::SeqCst));
        assert_eq!(states.borrow().phase, TransferPhase::Cancelled);
        intact(&target).await;
        intact(&source).await;
    }
}

#[tokio::test]
async fn corrupt_disk_remote_failure_joins_checkpoint_cleanup_and_releases_guard() {
    let target = cas(b"local object survives remote failure").await;
    let source = cas(b"remote chunk content checked against its real manifest").await;
    let store = source.store.clone();
    let manifest = source.manifest.clone();
    tokio::task::spawn_blocking(move || {
        let path = store.ready_path(&manifest.hash).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
    })
    .await
    .unwrap();
    let files = ManagedFiles::new(target.store.clone());
    let remote = DiskRemote::new(source.store.clone());
    let transfer = files
        .download(remote.clone(), &source.manifest.hash)
        .await
        .unwrap();
    let states = transfer.states();
    assert!(matches!(
        tokio::time::timeout(WAIT, transfer.wait()).await.unwrap(),
        Err(ManagedFileError::File(FileError::Integrity(_)))
    ));
    assert_eq!(states.borrow().phase, TransferPhase::Failed);
    assert_eq!(states.borrow().verified_bytes, 0);
    assert_eq!(remote.manifests.load(Ordering::SeqCst), 1);
    let root = target.directory.path().join("cas");
    let hash = source.manifest.hash.clone();
    tokio::task::spawn_blocking(move || {
        let part = root
            .join("progress")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(format!("{hash}.part"));
        assert_eq!(fs::metadata(part).unwrap().len(), 0);
        assert!(
            !root
                .join("objects")
                .join(&hash[..2])
                .join(&hash[2..4])
                .join(&hash)
                .exists()
        );
    })
    .await
    .unwrap();
    intact(&target).await;
    files.ready_path(&target.manifest.hash).await.unwrap();
    files.close().await.unwrap();
    intact(&target).await;
}

#[tokio::test]
async fn failed_import_and_ready_path_release_guard_but_returned_reader_keeps_its_use() {
    let cas = cas(b"reader survives runtime close").await;
    let files = ManagedFiles::new(cas.store.clone());
    assert!(matches!(
        files.import_file(cas.directory.path().join("absent")).await,
        Err(ManagedFileError::File(FileError::Io(_)))
    ));
    assert!(files.ready_path(&"a".repeat(64)).await.is_err());
    intact(&cas).await;
    files.ready_path(&cas.manifest.hash).await.unwrap();
    intact(&cas).await;
    let mut reader = files.open_reader(&cas.manifest.hash).await.unwrap();
    files.close().await.unwrap();
    busy(&cas).await;
    let bytes = cas.bytes;
    let size = cas.manifest.size;
    tokio::task::spawn_blocking(move || {
        assert_eq!(reader.read_at(0, size).unwrap().as_ref(), bytes);
        assert!(reader.read_at(size, size).unwrap().is_empty());
    })
    .await
    .unwrap();
    intact(&cas).await;
}

#[tokio::test]
async fn owned_candidate_keeps_original_guard_through_queued_close_and_cleanup() {
    let cas = cas(b"existing object protected by stopped candidate").await;
    let (files, start) = paused_queue(cas.store.clone());
    let files = Arc::new(files);
    let recovery = cas.directory.path().join("owned.part");
    let writer_files = files.clone();
    let path = recovery.clone();
    let owned = tokio::task::spawn_blocking(move || {
        let stop = CancellationToken::new();
        let mut writer = writer_files.create_owned_file(path, 7).unwrap();
        writer.write(b"content", &stop).unwrap();
        writer.finish(&stop).unwrap()
    })
    .await
    .unwrap();
    busy(&cas).await;
    let mut seal = Box::pin(files.seal_owned_stream_cancellable(owned, CancellationToken::new()));
    assert!(poll!(seal.as_mut()).is_pending());
    busy(&cas).await;
    files.begin_close();
    start.send(()).unwrap();
    tokio::time::timeout(WAIT, files.close())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        seal.await,
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    tokio::task::spawn_blocking(move || assert_eq!(fs::read(recovery).unwrap(), b"content"))
        .await
        .unwrap();
    intact(&cas).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "256 MiB per distinct source; run on an isolated local CAS"]
async fn concurrent_import_and_shared_use_measurement() {
    use futures::future::join_all;
    use std::{io::Write, time::Instant};

    const BYTES: u64 = 256 * 1024 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let sources: Vec<_> = (0..4)
        .map(|tag| {
            let path = directory.path().join(format!("source-{tag}"));
            let mut file = fs::File::create(&path).unwrap();
            file.set_len(BYTES).unwrap();
            file.write_all(&[tag]).unwrap();
            file.sync_all().unwrap();
            path
        })
        .collect();
    let store = FileStore::open(directory.path().join("cas")).unwrap();
    let files = ManagedFiles::new(store);
    let sequential = Instant::now();
    for source in &sources[..2] {
        assert_eq!(files.import_file(source).await.unwrap().size, BYTES);
    }
    let sequential_s = sequential.elapsed().as_secs_f64();
    let concurrent = Instant::now();
    let mut latency_ms = Vec::new();
    let observer = async {
        // The unique staging entry establishes actual import work has started.
        let staging = directory.path().join("cas/staging");
        while fs::read_dir(&staging).unwrap().next().is_none() {
            tokio::task::yield_now().await;
        }
        for _ in 0..2 {
            latency_ms.extend(
                join_all((0..12).map(|_| async {
                    let started = Instant::now();
                    drop(files.acquire_use().await.unwrap());
                    started.elapsed().as_secs_f64() * 1e3
                }))
                .await,
            );
        }
    };
    let (a, b, _) = tokio::join!(
        files.import_file(&sources[2]),
        files.import_file(&sources[3]),
        observer
    );
    assert_ne!(a.unwrap().hash, b.unwrap().hash);
    let concurrent_s = concurrent.elapsed().as_secs_f64();
    files.close().await.unwrap();
    latency_ms.sort_by(f64::total_cmp);
    println!(
        "CAS_IMPORT bytes={BYTES} sequential_s={sequential_s:.4} concurrent_s={concurrent_s:.4} ratio={:.4} samples={} p95_ms={:.4}",
        concurrent_s / sequential_s,
        latency_ms.len(),
        latency_ms[(latency_ms.len() * 95).div_ceil(100) - 1]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "times real seal publication and concurrent shared use for 256 MiB streams"]
async fn concurrent_owned_stream_seal_measurement() {
    use crate::{
        diagnostics::file_io::{Task, TaskKind},
        files::CHUNK_SIZE,
    };
    use std::time::Instant;

    const SIZE: u64 = 256 * 1024 * 1024;
    let root = tempfile::tempdir().unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let prepare = |label: &'static str, tags: [u8; 2]| {
        let root = root.path().to_owned();
        let files = files.clone();
        tokio::task::spawn_blocking(move || {
            tags.map(|tag| {
                let stop = CancellationToken::new();
                let path = root.join(format!("{label}-{tag}.part"));
                let mut writer = files.create_owned_file(path, SIZE).unwrap();
                let chunk = vec![tag; CHUNK_SIZE];
                for _ in 0..SIZE / CHUNK_SIZE as u64 {
                    writer.write(&chunk, &stop).unwrap();
                }
                writer.finish(&stop).unwrap()
            })
        })
    };
    let sequential = |candidates: [OwnedFile; 2]| async {
        let start = Instant::now();
        for owned in candidates {
            assert_eq!(
                files
                    .seal_owned_stream_cancellable(owned, CancellationToken::new())
                    .await
                    .unwrap()
                    .size,
                SIZE
            );
        }
        start.elapsed().as_secs_f64()
    };
    let parallel = |[a, b]: [OwnedFile; 2]| async {
        let start = Instant::now();
        let (a, b) = tokio::join!(
            files.seal_owned_stream_cancellable(a, CancellationToken::new()),
            files.seal_owned_stream_cancellable(b, CancellationToken::new()),
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_eq!((a.size, b.size), (SIZE, SIZE));
        assert_ne!(a.hash, b.hash);
        start.elapsed().as_secs_f64()
    };

    // Hash, write and sync each candidate before starting the seal timer.
    let fresh_serial = sequential(prepare("new-serial", [0, 1]).await.unwrap()).await;
    let fresh_parallel = parallel(prepare("new-parallel", [2, 3]).await.unwrap()).await;
    // A byte-identical candidate for each distinct object exercises the physical
    // verifier that runs when no database-backed Ready evidence is supplied.
    let existing_serial = sequential(prepare("existing-serial", [2, 3]).await.unwrap()).await;
    let existing = prepare("existing-parallel", [2, 3]).await.unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let active_verification = || {
        file_io::snapshot().active.iter().any(|run| {
            run.run_id == task.run_id() && run.active.iter().any(|p| p.phase == Phase::Verify)
        })
    };
    let samples = async {
        tokio::time::timeout(WAIT, async {
            while !active_verification() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut latency = Vec::new();
        for _ in 0..24 {
            assert!(active_verification());
            let start = Instant::now();
            drop(files.acquire_use().await.unwrap());
            latency.push(start.elapsed().as_secs_f64() * 1e3);
        }
        latency.sort_by(f64::total_cmp);
        latency
    };
    let (existing_parallel, latency) =
        tokio::join!(task.context().scope(parallel(existing)), samples);
    task.finish(Outcome::Succeeded, true);
    files.close().await.unwrap();
    println!(
        "CAS_SEAL bytes={SIZE} fresh_serial_s={fresh_serial:.6} fresh_parallel_s={fresh_parallel:.6} existing_serial_s={existing_serial:.6} existing_parallel_s={existing_parallel:.6} samples={} p95_ms={:.4}",
        latency.len(),
        latency[(latency.len() * 95).div_ceil(100) - 1]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "writes two real 4 GiB candidates and measures shared access during a verified duplicate seal"]
async fn shared_use_during_four_gibibyte_seal() {
    use crate::{
        diagnostics::file_io::{Task, TaskKind},
        files::CHUNK_SIZE,
    };
    use std::time::Instant;

    const SIZE: u64 = 4 << 30;
    let root = tempfile::tempdir().unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let prepare = |name: &str| {
        let path = root.path().join(name);
        let files = files.clone();
        tokio::task::spawn_blocking(move || {
            let stop = CancellationToken::new();
            let mut writer = files.create_owned_file(&path, SIZE).unwrap();
            let chunk = vec![0x41; CHUNK_SIZE];
            for _ in 0..SIZE / CHUNK_SIZE as u64 {
                writer.write(&chunk, &stop).unwrap();
            }
            writer.finish(&stop).unwrap()
        })
    };
    files
        .seal_owned_stream_cancellable(prepare("seed").await.unwrap(), CancellationToken::new())
        .await
        .unwrap();
    let candidate = prepare("duplicate").await.unwrap();
    let task = Task::begin(TaskKind::Ingest, None);
    let verifying = || {
        file_io::snapshot()
            .active
            .iter()
            .any(|r| r.run_id == task.run_id() && r.active.iter().any(|p| p.phase == Phase::Verify))
    };
    let samples = async {
        tokio::time::timeout(WAIT, async {
            while !verifying() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut measured = Vec::new();
        for _ in 0..32 {
            assert!(verifying());
            let start = Instant::now();
            drop(files.acquire_use().await.unwrap());
            measured.push(start.elapsed().as_secs_f64() * 1000.0);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        measured.sort_by(f64::total_cmp);
        measured
    };
    let (sealed, latency) = tokio::join!(
        task.context()
            .scope(files.seal_owned_stream_cancellable(candidate, CancellationToken::new())),
        samples
    );
    assert_eq!(sealed.unwrap().size, SIZE);
    let p95 = latency[(latency.len() * 95).div_ceil(100) - 1];
    println!(
        "CAS_LIVE_SEAL bytes={SIZE} samples={} acquire_p95_ms={p95:.4}",
        latency.len()
    );
    assert!(p95 < 100.0);
    task.finish(Outcome::Succeeded, true);
    files.close().await.unwrap();
}
