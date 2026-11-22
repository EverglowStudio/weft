//! Real temporary SQLite/CAS contracts. Prepared for central execution only.
//! Probes take and drop the exact-release guard; they never remove an object.
use super::*;
use crate::{
    contracts::Fixture,
    fault::{Fault, Faults},
};
use sea_orm::TransactionTrait;
use std::{io::Write, time::Duration};
use weft_core::files::{FileError, FileResult};

async fn acquire(files: &FileStore) -> Result<Arc<FileUse>> {
    let files = files.clone();
    Ok(Arc::new(
        tokio::task::spawn_blocking(move || files.acquire_use()).await??,
    ))
}

// Joining an independent native probe does not poll the current-thread Tokio
// worker. Thus Queued -> Busy below cannot be explained by worker execution.
fn probe(f: &Fixture) -> FileResult<()> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let manifest = f.files.manifest(&f.request.initial_file.hash)?;
                f.files.try_release_exact(&manifest).map(drop)
            })
            .join()
            .unwrap()
    })
}

fn busy(f: &Fixture) {
    assert!(matches!(probe(f), Err(FileError::Busy)));
}

async fn eventually_free(f: &Fixture) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match probe(f) {
                Ok(()) => break,
                Err(FileError::Busy) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected real CAS probe: {error}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_task_is_busy_before_worker_poll_and_after_observer_drop() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let handle = f.handle(&runtime).await;
    probe(&f).unwrap(); // A live Writeback/WriteHandle is not a global CAS pin.
    let task = handle
        .truncate(
            uuid::Uuid::now_v7().to_string(),
            2,
            CancellationToken::new(),
            acquire(&f.files).await.unwrap(),
        )
        .unwrap();
    assert!(matches!(*task.progress().borrow(), Progress::Queued));
    busy(&f);
    drop(task);
    busy(&f);
    runtime.begin_close();
    runtime.close().await.unwrap();
    probe(&f).unwrap(); // The handle is deliberately still alive here.
    drop(handle);
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn full_closed_and_invalid_rejections_do_not_retain_guards() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let handle = f.handle(&runtime).await;
    // Acquire outside every queue/admission/SQL lock. No await is inserted in
    // the original synchronous burst; exactly sixteen waiting slots remain.
    let file_use = acquire(&f.files).await.unwrap();
    let mut uses: Vec<_> = (0..QUEUE_CAPACITY + 4).map(|_| file_use.clone()).collect();
    drop(file_use);
    let (started, ready) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let path = f.root.path().join("joined-file");
    let running = runtime
        .submit(Kind::Normal, uses.pop().unwrap(), move |_, _| {
            async move {
                blocking(move || {
                    let mut file = std::fs::File::create(path)?;
                    file.write_all(b"real blocking work")?;
                    file.sync_all()?;
                    let _ = started.send(());
                    blocked.recv().map_err(|_| Error::WorkerLost)?;
                    file.sync_all()?;
                    Ok(())
                })
                .await
            }
            .boxed()
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    let mut queued = Vec::new();
    for _ in 0..QUEUE_CAPACITY {
        queued.push(runtime.list(String::new(), 1, uses.pop().unwrap()).unwrap());
    }
    assert_eq!(queued.len(), 16);
    assert!(matches!(
        runtime.list(String::new(), 1, uses.pop().unwrap()),
        Err(Error::Capacity)
    ));
    assert!(matches!(
        handle.truncate(
            "invalid".into(),
            0,
            CancellationToken::new(),
            uses.pop().unwrap()
        ),
        Err(Error::Invalid(_))
    ));
    runtime.begin_close();
    assert!(matches!(
        runtime.recover(uses.pop().unwrap()),
        Err(Error::Closed)
    ));
    assert!(uses.is_empty());
    drop(running);
    drop(queued);
    busy(&f);
    release.send(()).unwrap();
    runtime.close().await.unwrap();
    probe(&f).unwrap();
    assert_eq!(
        std::fs::read(f.root.path().join("joined-file")).unwrap(),
        b"real blocking work"
    );
    drop(handle);
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn blocking_join_sql_rollback_poison_reply_and_close_keep_the_original_use() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let handle = f.handle(&runtime).await;
    let failing_use = acquire(&f.files).await.unwrap();
    let shared_use = Arc::downgrade(&failing_use);
    let source = f.source();
    let path = f.root.path().join("joined-error-file");
    let (started, ready) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let failing = runtime
        .submit(Kind::Normal, failing_use, move |worker, _| {
            async move {
                let tx = worker.journal.begin().await?;
                // After actual SourceClose there is no source-reader CAS pin to
                // hide premature loss of the queued job's own FileUse.
                source.close().await?;
                blocking(move || {
                    let mut file = std::fs::File::create(path)?;
                    file.write_all(b"joined before rollback")?;
                    file.sync_all()?;
                    let _ = started.send(());
                    blocked.recv().map_err(|_| Error::WorkerLost)?;
                    file.sync_all()?;
                    Ok(())
                })
                .await?;
                tx.rollback().await?;
                Err::<(), _>(std::io::Error::other("retained admission contract error").into())
            }
            .boxed()
        })
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    drop(failing);
    busy(&f); // SourceClose finished; only this running job can exclude release.
    let skipped_use = shared_use
        .upgrade()
        .expect("the running Job still owns its use");
    let recover_use = skipped_use.clone();
    let skipped = handle
        .truncate(
            uuid::Uuid::now_v7().to_string(),
            1,
            CancellationToken::new(),
            skipped_use,
        )
        .unwrap();
    let recovered = runtime.recover(recover_use).unwrap();
    let mut close = Box::pin(runtime.close());
    assert!(futures::poll!(&mut close).is_pending());
    drop(close); // Losing the close observer still joins the original worker.
    busy(&f);
    release.send(()).unwrap();
    assert!(matches!(skipped.wait().await, Err(Error::RecoveryRequired)));
    recovered.wait().await.unwrap();
    for _ in 0..2 {
        match runtime.close().await {
            Err(Error::Io(error)) => {
                assert_eq!(error.to_string(), "retained admission contract error")
            }
            _ => panic!("the original first error was not retained"),
        }
    }
    probe(&f).unwrap();
    assert_eq!(
        std::fs::read(f.root.path().join("joined-error-file")).unwrap(),
        b"joined before rollback"
    );
    drop(handle);
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn real_sql_wait_and_dropped_write_observer_remain_busy_until_drain() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let handle = f.handle(&runtime).await;
    let file_use = acquire(&f.files).await.unwrap();
    let other = Store::open(&f.url()).await.unwrap();
    let tx = other
        .connection()
        .begin_with_options(sea_orm::TransactionOptions {
            sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let operation = uuid::Uuid::now_v7().to_string();
    drop(
        handle
            .write_at(
                operation.clone(),
                0,
                Bytes::from_static(b"next"),
                CancellationToken::new(),
                file_use,
            )
            .unwrap(),
    );
    let mut close = Box::pin(runtime.close());
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut close)
            .await
            .is_err()
    );
    busy(&f);
    tx.rollback().await.unwrap();
    close.await.unwrap();
    probe(&f).unwrap();
    drop(handle);
    let reopened = f.runtime().await;
    let receipt = reopened
        .mutation_receipt(
            f.request.session_id.clone(),
            operation,
            acquire(&f.files).await.unwrap(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt.durable_revision, 2);
    reopened.close().await.unwrap();
    probe(&f).unwrap();
    other.connection().close_by_ref().await.unwrap();
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn busy_caller_acquisition_cannot_initialize_or_enqueue_recovery() {
    let f = Fixture::new(b"base").await;
    let files = f.files.clone();
    let hash = f.request.initial_file.hash.clone();
    let exclusive = tokio::task::spawn_blocking(move || {
        let manifest = files.manifest(&hash).unwrap();
        files.try_release_exact(&manifest).unwrap()
    })
    .await
    .unwrap();
    let result = async {
        let file_use = acquire(&f.files).await?;
        Writeback::open(
            f.store.clone(),
            f.files.clone(),
            f.dirty(),
            crate::contracts::limits(),
            file_use,
        )
        .await
    }
    .await;
    assert!(matches!(result, Err(Error::Busy)));
    assert!(!f.dirty().exists());
    drop(exclusive);
    let runtime = f.runtime().await;
    let files = f.files.clone();
    let hash = f.request.initial_file.hash.clone();
    let exclusive = tokio::task::spawn_blocking(move || {
        let manifest = files.manifest(&hash).unwrap();
        files.try_release_exact(&manifest).unwrap()
    })
    .await
    .unwrap();
    let result = async { runtime.recover(acquire(&f.files).await?)?.wait().await }.await;
    assert!(matches!(result, Err(Error::Busy)));
    drop(exclusive);
    assert!(
        runtime
            .list(String::new(), 1, acquire(&f.files).await.unwrap())
            .unwrap()
            .wait()
            .await
            .unwrap()
            .is_empty()
    );
    runtime.close().await.unwrap();
    probe(&f).unwrap();
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_initializer_observer_keeps_use_before_first_poll_and_through_sql() {
    let f = Fixture::new(b"base").await;
    let file_use = acquire(&f.files).await.unwrap();
    let other = Store::open(&f.url()).await.unwrap();
    let tx = other
        .connection()
        .begin_with_options(sea_orm::TransactionOptions {
            sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut opening = Box::pin(Writeback::open(
        f.store.clone(),
        f.files.clone(),
        f.dirty(),
        crate::contracts::limits(),
        file_use,
    ));
    assert!(futures::poll!(&mut opening).is_pending());
    busy(&f); // Original initializer has been spawned, but cannot yet be polled.
    drop(opening);
    tokio::task::yield_now().await;
    busy(&f);
    tx.rollback().await.unwrap();
    eventually_free(&f).await;
    // The dropped initializer's returned Writeback also closes its worker.
    // Await that actual root-lock teardown, not a scheduling-delay guess.
    let reopened = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match Writeback::open(
                f.store.clone(),
                f.files.clone(),
                f.dirty(),
                crate::contracts::limits(),
                acquire(&f.files).await.unwrap(),
            )
            .await
            {
                Ok(runtime) => break runtime,
                Err(Error::Busy) => tokio::task::yield_now().await,
                Err(error) => panic!("initializer cleanup failed: {error}"),
            }
        }
    })
    .await
    .unwrap();
    reopened.close().await.unwrap();
    probe(&f).unwrap();
    other.connection().close_by_ref().await.unwrap();
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn initialization_sync_failure_drops_guard_without_erasing_typed_error() {
    let f = Fixture::new(b"base").await;
    let faults = Faults::default();
    faults.arm(Fault::OwnerFileSync);
    let result = Writeback::open_owned(
        f.store.clone(),
        f.files.clone(),
        f.dirty(),
        crate::contracts::limits(),
        acquire(&f.files).await.unwrap(),
        faults,
    )
    .await;
    match result {
        Err(Error::Io(error)) => assert_eq!(
            error.to_string(),
            "injected OwnerFileSync failure before sync_all"
        ),
        _ => panic!("initialization sync error was erased"),
    }
    probe(&f).unwrap();
    let recovered = f.runtime().await;
    recovered.close().await.unwrap();
    probe(&f).unwrap();
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn one_outer_arc_spans_mutation_snapshot_cancel_and_normal_cleanup() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let handle = f.handle(&runtime).await;
    let outer = acquire(&f.files).await.unwrap();
    let weak = Arc::downgrade(&outer);
    let first_use = outer.clone();
    assert!(Arc::ptr_eq(&outer, &first_use));
    let first = handle
        .write_at(
            uuid::Uuid::now_v7().to_string(),
            0,
            Bytes::from_static(b"next"),
            CancellationToken::new(),
            first_use,
        )
        .unwrap();
    assert_eq!(Arc::strong_count(&outer), 2);
    assert!(matches!(*first.progress().borrow(), Progress::Queued));
    busy(&f); // The original worker has not been polled yet.
    first.wait().await.unwrap();
    assert_eq!(Arc::strong_count(&outer), 1);
    busy(&f); // Between Jobs, the original outer operation still owns the fd.

    let status = runtime
        .snapshot(f.request.session_id.clone(), outer.clone())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!((status.phase, status.durable_revision), (Phase::Dirty, 2));
    assert_eq!(
        handle
            .read_at(0, 4, outer.clone())
            .unwrap()
            .wait()
            .await
            .unwrap(),
        Bytes::from_static(b"next")
    );
    let stop = CancellationToken::new();
    stop.cancel();
    assert!(matches!(
        handle
            .close(uuid::Uuid::now_v7().to_string(), stop, outer.clone())
            .unwrap()
            .wait()
            .await,
        Err(Error::Cancelled)
    ));
    let after = runtime
        .snapshot(f.request.session_id.clone(), outer.clone())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(after, status);
    runtime.close().await.unwrap();
    assert_eq!(Arc::strong_count(&outer), 1);
    busy(&f); // Outer cleanup, not the observer or long-lived runtime, owns it.
    drop(outer);
    assert_eq!(weak.strong_count(), 0);
    probe(&f).unwrap();
    drop(handle);
    f.store.connection().close_by_ref().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn last_job_keeps_the_same_fd_after_outer_and_all_observers_drop() {
    let f = Fixture::new(b"base").await;
    let runtime = f.runtime().await;
    let handle = f.handle(&runtime).await;
    let outer = acquire(&f.files).await.unwrap();
    let weak = Arc::downgrade(&outer);
    let mutation = handle
        .truncate(
            uuid::Uuid::now_v7().to_string(),
            2,
            CancellationToken::new(),
            outer.clone(),
        )
        .unwrap();
    let inspection = runtime
        .snapshot(f.request.session_id.clone(), outer.clone())
        .unwrap();
    let path = f.root.path().join("shared-last-job");
    let (started, ready) = oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let last = runtime
        .submit(Kind::Inspect, outer.clone(), move |_, _| {
            async move {
                blocking(move || {
                    let mut file = std::fs::File::create(path)?;
                    file.write_all(b"one fd, last real blocking join")?;
                    file.sync_all()?;
                    let _ = started.send(());
                    blocked.recv().map_err(|_| Error::WorkerLost)?;
                    file.sync_all()?;
                    Ok(())
                })
                .await
            }
            .boxed()
        })
        .unwrap();
    assert_eq!(Arc::strong_count(&outer), 4);
    assert!(matches!(*last.progress().borrow(), Progress::Queued));
    drop(mutation);
    drop(inspection);
    drop(outer);
    assert_eq!(weak.strong_count(), 3);
    busy(&f); // Three accepted Jobs, no outer or observer reference.
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(weak.strong_count(), 1); // Only the last Job remains.
    drop(last);
    let mut close = Box::pin(runtime.close());
    assert!(futures::poll!(&mut close).is_pending());
    drop(close);
    busy(&f);
    release.send(()).unwrap();
    runtime.close().await.unwrap();
    assert_eq!(weak.strong_count(), 0);
    probe(&f).unwrap();
    assert_eq!(
        std::fs::read(f.root.path().join("shared-last-job")).unwrap(),
        b"one fd, last real blocking join"
    );
    drop(handle);
    f.store.connection().close_by_ref().await.unwrap();
}
