use super::*;
use std::fs;
use tokio::sync::oneshot;

#[tokio::test]
async fn dropped_observer_and_close_wait_for_the_actual_disk_operation() {
    let directory = tempfile::tempdir().unwrap();
    let before = directory.path().join("before");
    let after = directory.path().join("after");
    fs::write(&before, b"owned publication work").unwrap();
    let queue = Queue::new();
    let (started, started_receive) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let destination = after.clone();
    let observer = queue
        .submit(move || {
            async move {
                started.send(()).unwrap();
                released.await.unwrap();
                tokio::task::spawn_blocking(move || fs::rename(before, destination)).await??;
                Ok(())
            }
            .boxed()
        })
        .unwrap();
    started_receive.await.unwrap();
    drop(observer);
    queue.begin_close();
    assert!(matches!(
        queue.submit(|| async { Ok(()) }.boxed()),
        Err(Error::Closed)
    ));
    let mut close = Box::pin(queue.close());
    assert!(futures::poll!(&mut close).is_pending());
    assert!(!after.exists());
    release.send(()).unwrap();
    close.await.unwrap();
    assert_eq!(fs::read(after).unwrap(), b"owned publication work");
    queue.close().await.unwrap();
}

#[tokio::test]
async fn admission_is_bounded_and_every_accepted_operation_is_drained() {
    let queue = Queue::new();
    let (started, started_receive) = oneshot::channel();
    let (release, released) = oneshot::channel();
    drop(
        queue
            .submit(move || {
                async move {
                    started.send(()).unwrap();
                    released.await.unwrap();
                    Ok(())
                }
                .boxed()
            })
            .unwrap(),
    );
    started_receive.await.unwrap();
    let directory = tempfile::tempdir().unwrap();
    for index in 0..QUEUE_CAPACITY {
        let path = directory.path().join(index.to_string());
        drop(
            queue
                .submit(move || {
                    async move {
                        tokio::task::spawn_blocking(move || fs::write(path, b"accepted")).await??;
                        Ok(())
                    }
                    .boxed()
                })
                .unwrap(),
        );
    }
    assert!(matches!(
        queue.submit(|| async { Ok(()) }.boxed()),
        Err(Error::Capacity)
    ));
    queue.begin_close();
    release.send(()).unwrap();
    queue.close().await.unwrap();
    for index in 0..QUEUE_CAPACITY {
        assert_eq!(
            fs::read(directory.path().join(index.to_string())).unwrap(),
            b"accepted"
        );
    }
}

#[tokio::test]
async fn close_keeps_the_first_typed_error_and_still_runs_accepted_cleanup() {
    let queue = Queue::new();
    let first = queue
        .submit(|| async { Err::<(), _>(Error::ReconciliationRequired) }.boxed())
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("cleanup");
    fs::write(&file, b"cleanup must run").unwrap();
    let cleanup_file = file.clone();
    let cleanup = queue
        .submit(move || {
            async move {
                tokio::task::spawn_blocking(move || fs::remove_file(cleanup_file)).await??;
                Ok(())
            }
            .boxed()
        })
        .unwrap();
    assert!(matches!(
        first.wait().await,
        Err(Error::ReconciliationRequired)
    ));
    cleanup.wait().await.unwrap();
    assert!(!file.exists());
    for _ in 0..2 {
        assert!(matches!(
            queue.close().await,
            Err(Error::ReconciliationRequired)
        ));
    }
}
