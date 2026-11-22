//! Real temp CAS and the original queue/blocking helper; source only in this packet.
#![cfg(unix)]

use super::*;
use crate::files::{HeldRecoveryGuard, RecoveryState};
use futures::poll;
use std::{
    fs,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc as blocking_channel,
    },
    time::Duration,
};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);

struct Cas {
    _directory: tempfile::TempDir,
    store: FileStore,
    manifest: Manifest,
}

async fn cas() -> Cas {
    tokio::task::spawn_blocking(|| {
        let directory = tempfile::tempdir().unwrap();
        let input = directory.path().join("input");
        fs::write(&input, b"held recovery queued fixture").unwrap();
        let store = FileStore::open(directory.path().join("cas")).unwrap();
        let manifest = store.import_file(input).unwrap();
        Cas {
            _directory: directory,
            store,
            manifest,
        }
    })
    .await
    .unwrap()
}

async fn use_busy(store: &FileStore) {
    let store = store.clone();
    tokio::task::spawn_blocking(move || {
        assert!(matches!(store.acquire_use(), Err(FileError::Busy)));
    })
    .await
    .unwrap();
}

async fn intact(cas: &Cas) {
    let store = cas.store.clone();
    let expected = cas.manifest.clone();
    tokio::task::spawn_blocking(move || {
        let mut reader = store.open_reader(&expected.hash).unwrap();
        assert_eq!(
            &reader.read_at(0, expected.size).unwrap()[..],
            b"held recovery queued fixture"
        );
        assert!(
            reader
                .read_at(expected.size, expected.size)
                .unwrap()
                .is_empty()
        );
    })
    .await
    .unwrap();
}

// The existing queue/run loop is used verbatim. Only its first receive is gated.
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
            done: async move { task.wait().await? }.boxed().shared(),
            writer_store: store,
        },
        start,
    )
}

#[tokio::test]
async fn queue_handoff_and_close_preserve_guard_through_actual_finish_join() {
    let cas = cas().await;
    let files = ManagedFiles::new(cas.store.clone());
    let guard = timeout(
        WAIT,
        files.try_recover_exact(&cas.manifest, CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap();
    let parent = Arc::new(Mutex::new(guard));
    timeout(WAIT, files.close()).await.unwrap().unwrap();
    use_busy(&cas.store).await;
    let worker_guard = parent.clone();
    let result = timeout(
        WAIT,
        tokio::task::spawn_blocking(move || {
            let mut held = worker_guard.lock().unwrap();
            assert_eq!(held.observe().unwrap(), RecoveryState::Complete);
            held.finish(&CancellationToken::new())
        }),
    )
    .await
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(result.manifest, cas.manifest);
    // Parent represents only the held ownership span, not a synthetic SQL commit.
    use_busy(&cas.store).await;
    drop(parent);
    let store = cas.store.clone();
    let expected = cas.manifest.clone();
    tokio::task::spawn_blocking(move || {
        let guard = store
            .try_recover_exact(&expected, &CancellationToken::new())
            .unwrap();
        assert_eq!(guard.observe().unwrap(), RecoveryState::BothMissing);
    })
    .await
    .unwrap();
    assert!(matches!(
        files
            .try_recover_exact(&cas.manifest, CancellationToken::new())
            .await,
        Err(ManagedFileError::Closed)
    ));
}

#[tokio::test]
async fn dropped_queue_observer_does_not_cancel_or_leak_a_handed_off_guard() {
    let cas = cas().await;
    let (files, start) = paused_queue(cas.store.clone());
    let stop = CancellationToken::new();
    let mut observer = Box::pin(files.try_recover_exact(&cas.manifest, stop.clone()));
    assert!(poll!(observer.as_mut()).is_pending());
    drop(observer);
    assert!(!stop.is_cancelled());
    start.send(()).unwrap();
    // FIFO completion proves the detached guard result was dropped by the worker.
    drop(timeout(WAIT, files.acquire_use()).await.unwrap().unwrap());
    assert!(!stop.is_cancelled());
    intact(&cas).await;
    timeout(WAIT, files.close()).await.unwrap().unwrap();
}

#[tokio::test]
async fn explicit_cancel_before_dequeue_has_no_mutation_and_keeps_typed_cause() {
    let cas = cas().await;
    let (files, start) = paused_queue(cas.store.clone());
    let stop = CancellationToken::new();
    let mut waiting = Box::pin(files.try_recover_exact(&cas.manifest, stop.clone()));
    assert!(poll!(waiting.as_mut()).is_pending());
    stop.cancel();
    start.send(()).unwrap();
    assert!(matches!(
        timeout(WAIT, waiting).await.unwrap(),
        Err(ManagedFileError::File(FileError::Cancelled))
    ));
    intact(&cas).await;
    timeout(WAIT, files.close()).await.unwrap().unwrap();
}

#[tokio::test]
async fn original_capacity_is_still_sixteen_and_dropped_requests_are_drained() {
    let cas = cas().await;
    let (files, start) = paused_queue(cas.store.clone());
    assert_eq!(MANAGED_FILE_QUEUE_CAPACITY, 16);
    let mut accepted = Vec::new();
    for _ in 0..MANAGED_FILE_QUEUE_CAPACITY {
        let mut future = Box::pin(files.try_recover_exact(&cas.manifest, CancellationToken::new()));
        assert!(poll!(future.as_mut()).is_pending());
        accepted.push(future);
    }
    assert!(matches!(
        files
            .try_recover_exact(&cas.manifest, CancellationToken::new())
            .await,
        Err(ManagedFileError::Capacity)
    ));
    drop(accepted);
    start.send(()).unwrap();
    // Close owns draining; it may cancel queued acquisitions, but must join all.
    timeout(WAIT, files.close()).await.unwrap().unwrap();
    intact(&cas).await;
}

#[tokio::test]
async fn original_blocking_helper_never_abandons_a_started_acquisition() {
    for cancel in [false, true] {
        let cas = cas().await;
        let (reply, receive) = oneshot::channel::<FileResult<HeldRecoveryGuard>>();
        let owner_stop = CancellationToken::new();
        let external = CancellationToken::new();
        let (entered, entered_rx) = oneshot::channel();
        let (release, released) = blocking_channel::sync_channel(1);
        let ended = Arc::new(AtomicBool::new(false));
        let worker_ended = ended.clone();
        let expected = cas.manifest.clone();
        let mut work = Box::pin(blocking(
            cas.store.clone(),
            &owner_stop,
            external.clone(),
            reply,
            Context::default().phase(Phase::CasReady, WaitReason::BlockingIo),
            move |store, stop| {
                let guard = store.try_recover_exact(&expected, &stop)?;
                entered.send(()).unwrap();
                released.recv_timeout(WAIT).unwrap();
                worker_ended.store(true, Ordering::SeqCst);
                Ok(guard)
            },
        ));
        assert!(poll!(work.as_mut()).is_pending());
        timeout(WAIT, entered_rx).await.unwrap().unwrap();
        drop(receive);
        if cancel {
            external.cancel();
        }
        assert!(poll!(work.as_mut()).is_pending());
        assert!(!ended.load(Ordering::SeqCst));
        assert_eq!(external.is_cancelled(), cancel);
        use_busy(&cas.store).await;
        release.send(()).unwrap();
        assert!(timeout(WAIT, work).await.unwrap().is_none());
        assert!(ended.load(Ordering::SeqCst));
        assert_eq!(external.is_cancelled(), cancel);
        intact(&cas).await;
    }
}

#[tokio::test]
async fn parent_retains_exclusion_after_a_panicked_finish_worker_joins() {
    let cas = cas().await;
    let files = ManagedFiles::new(cas.store.clone());
    let guard = timeout(
        WAIT,
        files.try_recover_exact(&cas.manifest, CancellationToken::new()),
    )
    .await
    .unwrap()
    .unwrap();
    let parent = Arc::new(Mutex::new(guard));
    let worker_guard = parent.clone();
    let joined: Result<(), tokio::task::JoinError> = timeout(
        WAIT,
        tokio::task::spawn_blocking(move || {
            let _held = worker_guard.lock().unwrap();
            panic!("fixed recovery worker panic");
        }),
    )
    .await
    .unwrap();
    assert!(joined.unwrap_err().is_panic());
    use_busy(&cas.store).await;
    drop(parent);
    intact(&cas).await;
    timeout(WAIT, files.close()).await.unwrap().unwrap();
}
