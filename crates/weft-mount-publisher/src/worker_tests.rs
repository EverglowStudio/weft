use super::*;
use futures::FutureExt;
use std::fs;
use tokio::sync::oneshot;

#[tokio::test]
async fn close_keeps_the_callback_lane_open_until_accepted_calls_finish() {
    let worker = Worker::new();
    let directory = tempfile::tempdir().unwrap();
    let first = directory.path().join("before");
    let last = directory.path().join("after");
    fs::write(&first, b"owned disk operation").unwrap();
    let destination = last.clone();
    let (started, started_receive) = oneshot::channel();
    let (replied, reply_receive) = oneshot::channel();
    drop(
        worker
            .submit(move || {
                async move {
                    started.send(()).unwrap();
                    reply_receive.await.unwrap();
                    tokio::task::spawn_blocking(move || fs::rename(first, destination)).await??;
                    Ok(())
                }
                .boxed()
            })
            .unwrap(),
    );
    started_receive.await.unwrap();
    worker.begin_close();
    assert!(matches!(
        worker.submit(|| async { Ok(()) }.boxed()),
        Err(Error::Closed)
    ));
    let mut close = Box::pin(worker.close());
    assert!(futures::poll!(&mut close).is_pending());
    // Cancelling the observer does not cancel the owned two-lane close.
    drop(close);
    worker
        .callback(move || {
            async move {
                replied.send(()).unwrap();
                Ok(())
            }
            .boxed()
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    worker.close().await.unwrap();
    assert_eq!(fs::read(last).unwrap(), b"owned disk operation");
    assert!(matches!(
        worker.callback(|| async { Ok(()) }.boxed()),
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn syscall_and_callback_errors_are_both_retained_by_repeated_close() {
    let worker = Worker::new();
    let call = worker
        .submit(|| async { Err::<(), _>(Error::ReconciliationRequired) }.boxed())
        .unwrap();
    let callback = worker
        .callback(|| async { Err::<(), _>(Error::CallbackMismatch) }.boxed())
        .unwrap();
    assert!(matches!(
        call.wait().await,
        Err(Error::ReconciliationRequired)
    ));
    assert!(matches!(
        callback.wait().await,
        Err(Error::CallbackMismatch)
    ));
    for _ in 0..2 {
        match worker.close().await {
            Err(Error::Cleanup { cause, cleanup }) => {
                assert!(matches!(*cause, Error::ReconciliationRequired));
                assert!(matches!(*cleanup, Error::CallbackMismatch));
            }
            result => panic!("both close errors must survive: {result:?}"),
        }
    }
}
