//! Bounded blocking I/O with joins owned by the provider, including abandoned calls.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::{
    sync::{Semaphore, oneshot},
    task::JoinSet,
};
use weft_plugin_sdk::{CancellationToken, ConnectError, PLUGIN_SLOTS};

pub(crate) type Result<T> = std::result::Result<T, ConnectError>;

#[derive(Clone)]
pub(crate) struct Stop {
    lifetime: CancellationToken,
    call: CancellationToken,
    abandoned: CancellationToken,
}

impl Stop {
    pub fn check(&self) -> Result<()> {
        if self.lifetime.is_cancelled() || self.call.is_cancelled() || self.abandoned.is_cancelled()
        {
            Err(ConnectError::canceled("local import cancelled"))
        } else {
            Ok(())
        }
    }
}

struct CancelOnDrop(CancellationToken);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

pub(crate) struct Work {
    jobs: Mutex<JoinSet<()>>,
    slots: Arc<Semaphore>,
    lifetime: CancellationToken,
    failed: AtomicBool,
    close: tokio::sync::Mutex<()>,
}

impl Work {
    pub fn new() -> Self {
        Self {
            jobs: Mutex::new(JoinSet::new()),
            slots: Arc::new(Semaphore::new(PLUGIN_SLOTS)),
            lifetime: CancellationToken::new(),
            failed: AtomicBool::new(false),
            close: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn run<T: Send + 'static>(
        &self,
        call: &CancellationToken,
        operation: impl FnOnce(&Stop) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let stop = Stop {
            lifetime: self.lifetime.clone(),
            call: call.clone(),
            abandoned: CancellationToken::new(),
        };
        stop.check()?;
        let _cancel = CancelOnDrop(stop.abandoned.clone());
        // SDK admission bounds waiting calls. A cancelled RPC can release its lease
        // before its blocking syscall returns, so wait for that worker's permit.
        let permit = tokio::select! {
            biased;
            _ = stop.lifetime.cancelled() => {
                return Err(ConnectError::canceled("local import cancelled"));
            }
            _ = stop.call.cancelled() => {
                return Err(ConnectError::canceled("local import cancelled"));
            }
            permit = self.slots.clone().acquire_owned() => {
                permit.map_err(|_| ConnectError::canceled("local import closed"))?
            }
        };
        let (send, receive) = oneshot::channel();
        {
            let mut jobs = self.jobs.lock().expect("local I/O jobs lock");
            stop.check()?;
            while let Some(result) = jobs.try_join_next() {
                if result.is_err() {
                    self.failed.store(true, Ordering::Release);
                }
            }
            if self.failed.load(Ordering::Acquire) {
                return Err(ConnectError::internal("local I/O worker failed"));
            }
            let worker_stop = stop.clone();
            jobs.spawn_blocking(move || {
                let result = worker_stop
                    .check()
                    .and_then(|_| operation(&worker_stop))
                    .and_then(|value| {
                        worker_stop.check()?;
                        Ok(value)
                    });
                drop(permit);
                let _ = send.send(result);
            });
        }
        // A dropped RPC cancels the job through _cancel; its join remains in self.jobs.
        // Explicit close drains it. No work is detached from the provider lifecycle.
        let result = receive
            .await
            .map_err(|_| ConnectError::internal("local I/O worker stopped"))?;
        stop.check()?;
        result
    }

    pub async fn close(&self) -> Result<()> {
        let _close = self.close.lock().await;
        self.lifetime.cancel();
        while let Some(result) = futures::future::poll_fn(|cx| {
            self.jobs
                .lock()
                .expect("local I/O jobs lock")
                .poll_join_next(cx)
        })
        .await
        {
            if result.is_err() {
                self.failed.store(true, Ordering::Release);
            }
        }
        if self.failed.load(Ordering::Acquire) {
            Err(ConnectError::internal("local I/O worker failed"))
        } else {
            Ok(())
        }
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        self.lifetime.cancel();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, time::Duration};
    use weft_plugin_sdk::ErrorCode;

    async fn gated_worker(
        work: &Arc<Work>,
    ) -> (tokio::task::JoinHandle<Result<()>>, mpsc::Sender<()>) {
        let worker = work.clone();
        let (started, ready) = oneshot::channel();
        let (release, gate) = mpsc::channel();
        let task = tokio::spawn(async move {
            worker
                .run(&CancellationToken::new(), move |stop| {
                    started.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(5)).unwrap();
                    stop.check()
                })
                .await
        });
        ready.await.unwrap();
        (task, release)
    }

    #[tokio::test]
    async fn a_new_call_waits_for_an_abandoned_worker_without_failing_a_healthy_call() {
        let work = Arc::new(Work::new());
        let (abandoned, release_abandoned) = gated_worker(&work).await;
        let (healthy, release_healthy) = gated_worker(&work).await;
        assert_eq!(work.slots.available_permits(), 0);
        // Match SDK cancellation: the provider future is gone while its OS work remains.
        abandoned.abort();
        assert!(abandoned.await.unwrap_err().is_cancelled());

        let call = CancellationToken::new();
        let (started, mut ready) = oneshot::channel();
        let mut waiting = Box::pin(work.run(&call, move |stop| {
            stop.check()?;
            started.send(()).unwrap();
            Ok(())
        }));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(ready.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        assert_eq!(work.jobs.lock().unwrap().len(), 2);
        assert!(!healthy.is_finished());

        release_abandoned.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap();
        ready.await.unwrap();
        assert!(!healthy.is_finished());
        assert_eq!(work.slots.available_permits(), 1);
        release_healthy.send(()).unwrap();
        healthy.await.unwrap().unwrap();
        assert_eq!(work.slots.available_permits(), PLUGIN_SLOTS);
        work.close().await.unwrap();
    }

    #[tokio::test]
    async fn cancelling_or_dropping_a_permit_waiter_does_not_start_work() {
        let work = Arc::new(Work::new());
        let (first, release_first) = gated_worker(&work).await;
        let (second, release_second) = gated_worker(&work).await;
        let call = CancellationToken::new();
        let entered = Arc::new(AtomicBool::new(false));
        let worker_entered = entered.clone();
        let mut waiting = Box::pin(work.run(&call, move |_| {
            worker_entered.store(true, Ordering::Release);
            Ok(())
        }));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        assert_eq!(work.jobs.lock().unwrap().len(), 2);
        call.cancel();
        let error = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Canceled);
        assert!(!entered.load(Ordering::Acquire));
        assert!(!first.is_finished() && !second.is_finished());

        let dropped_call = CancellationToken::new();
        let dropped_entered = entered.clone();
        let mut dropped = Box::pin(work.run(&dropped_call, move |_| {
            dropped_entered.store(true, Ordering::Release);
            Ok(())
        }));
        assert!(futures::poll!(dropped.as_mut()).is_pending());
        drop(dropped);
        assert_eq!(work.jobs.lock().unwrap().len(), 2);
        release_first.send(()).unwrap();
        release_second.send(()).unwrap();
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert!(!entered.load(Ordering::Acquire));
        assert_eq!(work.slots.available_permits(), PLUGIN_SLOTS);
        // Cancelled waiters must not consume future capacity or close the provider.
        work.run(&CancellationToken::new(), |_| Ok(()))
            .await
            .unwrap();
        work.close().await.unwrap();
    }

    #[tokio::test]
    async fn close_cancels_a_permit_waiter_before_blocking_workers_exit() {
        let work = Arc::new(Work::new());
        let (first, release_first) = gated_worker(&work).await;
        let (second, release_second) = gated_worker(&work).await;
        let call = CancellationToken::new();
        let entered = Arc::new(AtomicBool::new(false));
        let worker_entered = entered.clone();
        let mut waiting = Box::pin(work.run(&call, move |_| {
            worker_entered.store(true, Ordering::Release);
            Ok(())
        }));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        let mut closing = Box::pin(work.close());
        assert!(futures::poll!(closing.as_mut()).is_pending());
        let error = tokio::time::timeout(Duration::from_secs(5), waiting)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Canceled);
        assert!(!entered.load(Ordering::Acquire));
        assert!(!first.is_finished() && !second.is_finished());
        assert_eq!(work.jobs.lock().unwrap().len(), 2);

        release_first.send(()).unwrap();
        release_second.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), closing)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.await.unwrap().unwrap_err().code, ErrorCode::Canceled);
        assert_eq!(second.await.unwrap().unwrap_err().code, ErrorCode::Canceled);
        assert!(!entered.load(Ordering::Acquire));
        assert_eq!(work.slots.available_permits(), PLUGIN_SLOTS);
        assert!(work.jobs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn dropped_call_stops_owned_work_before_its_next_io() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("must-not-exist");
        let worker_output = output.clone();
        let work = Arc::new(Work::new());
        let worker = work.clone();
        let (started, ready) = oneshot::channel();
        let (release, gate) = mpsc::channel();
        let (observed, result) = oneshot::channel();
        let task = tokio::spawn(async move {
            worker
                .run(&CancellationToken::new(), move |stop| {
                    started.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(5)).unwrap();
                    let check = stop.check();
                    observed
                        .send(check.as_ref().err().map(|error| error.code))
                        .unwrap();
                    check?;
                    std::fs::write(worker_output, b"unexpected").map_err(crate::source::io_error)
                })
                .await
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        assert_eq!(result.await.unwrap(), Some(ErrorCode::Canceled));
        work.close().await.unwrap();
        assert!(!output.exists());
        assert!(work.jobs.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelling_close_preserves_the_join_for_the_next_close() {
        let work = Arc::new(Work::new());
        let worker = work.clone();
        let (started, ready) = oneshot::channel();
        let (release, gate) = mpsc::channel();
        let task = tokio::spawn(async move {
            worker
                .run(&CancellationToken::new(), move |stop| {
                    started.send(()).unwrap();
                    gate.recv_timeout(Duration::from_secs(5)).unwrap();
                    stop.check()
                })
                .await
        });
        ready.await.unwrap();
        let mut closing = Box::pin(work.close());
        assert!(futures::poll!(closing.as_mut()).is_pending());
        drop(closing);
        assert_eq!(work.jobs.lock().unwrap().len(), 1);
        assert_eq!(
            work.run(&CancellationToken::new(), |_| Ok(()))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Canceled
        );
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), work.close())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.await.unwrap().unwrap_err().code, ErrorCode::Canceled);
        assert!(work.jobs.lock().unwrap().is_empty());
        work.close().await.unwrap();
    }
}
