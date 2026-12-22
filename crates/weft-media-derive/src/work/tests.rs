use super::*;
use weft_plugin_sdk::{Invocation, ProgressReporter};

fn call(id: &str) -> Call {
    let invocation = Invocation {
        instance_id: "derive-work".into(),
        request_id: id.into(),
        attempt: 1,
        lease_id: 1,
        ..Default::default()
    };
    Call {
        progress: ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled: CancellationToken::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finish_joins_only_the_abandoned_call_and_preserves_the_other_caller() {
    let work = Arc::new(Work::new());
    let first = call("first");
    let (started, running) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let task_work = work.clone();
    let task_call = first.clone();
    let task = tokio::spawn(async move {
        task_work
            .run(&task_call, move |stop| {
                started.send(()).unwrap();
                wait.recv().unwrap();
                stop.check()
            })
            .await
    });
    running.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let second = call("second");
    let second_work = work.clone();
    let second_call = second.clone();
    let second_task = tokio::spawn(async move { second_work.run(&second_call, |_| Ok(42)).await });
    let finish = work.finish(&first);
    tokio::pin!(finish);
    assert!(
        futures::poll!(&mut finish).is_pending(),
        "finish must join the actual worker"
    );
    release.send(()).unwrap();
    finish.await.unwrap();
    assert_eq!(second_task.await.unwrap().unwrap(), 42);
    work.finish(&second).await.unwrap();
    work.close().await.unwrap();
}

fn assert_cancelled_cleanup(result: Result<()>) {
    let Error::Cleanup { primary, cleanup } = result.unwrap_err() else {
        panic!("the worker's typed cleanup failure must be retained");
    };
    assert!(matches!(primary.as_ref(), Error::Cancelled));
    let Error::Io(error) = cleanup.as_ref() else {
        panic!("the actual filesystem cleanup error must be retained");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finish_returns_dropped_calls_cleanup_error_after_join_and_keeps_other_calls_separate() {
    let work = Arc::new(Work::new());
    let first = call("cleanup");
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("tool.pid");
    let (started, running) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let task_work = work.clone();
    let task_call = first.clone();
    let task = tokio::spawn(async move {
        task_work
            .run(&task_call, move |stop| {
                started.send(()).unwrap();
                wait.recv().unwrap();
                crate::run::combine(
                    stop.check(),
                    std::fs::remove_file(marker).map_err(Error::from),
                )
            })
            .await
    });
    running.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    let second = call("other");
    let second_run = work.run(&second, |stop| {
        stop.check()?;
        Ok(42)
    });
    tokio::pin!(second_run);
    assert!(futures::poll!(&mut second_run).is_pending());
    let finish = work.finish(&first);
    tokio::pin!(finish);
    assert!(
        futures::poll!(&mut finish).is_pending(),
        "cleanup completion must wait for the actual worker"
    );
    release.send(()).unwrap();
    assert_cancelled_cleanup(finish.await);
    assert_eq!(second_run.await.unwrap(), 42);
    work.finish(&second).await.unwrap();
    assert_cancelled_cleanup(work.close().await);
    assert_cancelled_cleanup(work.close().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sent_but_unreceived_cleanup_error_is_still_returned_by_finish() {
    let work = Work::new();
    let call = call("unreceived");
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("tool.pid");
    let (started, running) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let mut run = Box::pin(work.run(&call, move |stop| {
        started.send(()).unwrap();
        wait.recv().unwrap();
        crate::run::combine(
            stop.check(),
            std::fs::remove_file(marker).map_err(Error::from),
        )
    }));
    assert!(futures::poll!(&mut run).is_pending());
    running.await.unwrap();
    call.cancelled.cancel();
    let done = work.jobs.lock().unwrap()[&key(&call).unwrap()].done.clone();
    release.send(()).unwrap();
    // The receiver is still alive, but is never polled again. Waiting on the
    // existing completion establishes that send and the actual join happened.
    let _ = done.await.unwrap();
    drop(run);
    assert_cancelled_cleanup(work.finish(&call).await);
    assert_cancelled_cleanup(work.close().await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_chunks_replace_one_join_and_close_retains_the_original_failure() {
    let work = Work::new();
    let call = call("chunks");
    for value in 0..16 {
        assert_eq!(work.run(&call, move |_| Ok(value)).await.unwrap(), value);
        assert_eq!(work.jobs.lock().unwrap().len(), 1);
    }
    assert!(matches!(
        work.run(&call, |_| Err::<(), _>(Error::Media("original")))
            .await,
        Err(Error::Media("original"))
    ));
    work.finish(&call).await.unwrap();
    assert!(matches!(work.close().await, Err(Error::Media("original"))));
    assert!(matches!(work.close().await, Err(Error::Media("original"))));
}

#[tokio::test]
async fn capacity_is_terminal_only_for_the_call_that_owns_the_failure() {
    let work = Work::new();
    let owner = call("derive");
    let mut other = owner.clone();
    other.invocation.lease_id += 1;
    let marked = |call: &Call| {
        work.wire_error(call, Error::Capacity)
            .details
            .iter()
            .any(|d| d.type_url == weft_plugin_sdk::PROVIDER_FAILURE_DETAIL)
    };
    assert!(!marked(&owner));
    let failure = work
        .run(&owner, |_| Err::<(), _>(Error::Capacity))
        .await
        .unwrap_err();
    assert!(matches!(failure, Error::Capacity));
    assert!(marked(&owner));
    assert!(!marked(&other));
    work.finish(&owner).await.unwrap();
    assert!(matches!(work.close().await, Err(Error::Capacity)));
    assert!(matches!(work.close().await, Err(Error::Capacity)));
}
