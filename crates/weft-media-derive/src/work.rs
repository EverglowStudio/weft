use crate::{Error, Result};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Semaphore, oneshot},
    task::JoinSet,
};
use weft_plugin_sdk::CancellationToken;

#[derive(Clone)]
pub(crate) struct Stop {
    lifetime: CancellationToken,
    call: CancellationToken,
    abandoned: CancellationToken,
    deadline: Instant,
}

impl Stop {
    pub fn standalone(timeout: Duration) -> Self {
        Self {
            lifetime: CancellationToken::new(),
            call: CancellationToken::new(),
            abandoned: CancellationToken::new(),
            deadline: Instant::now() + timeout,
        }
    }

    pub fn check(&self) -> Result<()> {
        if self.lifetime.is_cancelled() || self.call.is_cancelled() || self.abandoned.is_cancelled()
        {
            Err(Error::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(Error::Timeout)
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

/// One actual disk/tool operation and two admitted callers. Cancelled SDK calls
/// keep their worker's permit until its children, readers and cleanup have joined.
pub(crate) struct Work {
    jobs: Mutex<JoinSet<()>>,
    failure: Arc<Mutex<Option<Error>>>,
    slots: Arc<Semaphore>,
    callers: Semaphore,
    stop: CancellationToken,
    close: tokio::sync::Mutex<()>,
}

impl Work {
    pub fn new() -> Self {
        Self {
            jobs: Mutex::new(JoinSet::new()),
            failure: Arc::new(Mutex::new(None)),
            slots: Arc::new(Semaphore::new(1)),
            callers: Semaphore::new(2),
            stop: CancellationToken::new(),
            close: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn run<T: Send + 'static>(
        &self,
        call: &CancellationToken,
        operation: impl FnOnce(&Stop) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let _caller = self.callers.try_acquire().map_err(|_| Error::Capacity)?;
        let stop = Stop {
            lifetime: self.stop.clone(),
            call: call.clone(),
            abandoned: CancellationToken::new(),
            deadline: Instant::now() + Duration::from_secs(180),
        };
        let _cancel = CancelOnDrop(stop.abandoned.clone());
        stop.check()?;
        let permit = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::Closed),
            _ = call.cancelled() => return Err(Error::Cancelled),
            value = tokio::time::timeout_at(tokio::time::Instant::from_std(stop.deadline), self.slots.clone().acquire_owned()) =>
                value.map_err(|_| Error::Timeout)?.map_err(|_| Error::Closed)?,
        };
        let (send, receive) = oneshot::channel();
        {
            let mut jobs = self.jobs.lock().expect("media jobs lock");
            stop.check()?;
            while let Some(result) = jobs.try_join_next() {
                if result.is_err() {
                    self.failure
                        .lock()
                        .expect("media failure lock")
                        .get_or_insert(Error::Worker);
                }
            }
            let failure = self.failure.clone();
            jobs.spawn_blocking(move || {
                let result = stop
                    .check()
                    .and_then(|_| operation(&stop))
                    .and_then(|value| {
                        stop.check()?;
                        Ok(value)
                    });
                if let Err(error) = &result
                    && !matches!(error, Error::Cancelled)
                {
                    failure
                        .lock()
                        .expect("media failure lock")
                        .get_or_insert_with(|| error.clone());
                }
                drop(permit);
                let _ = send.send(result);
            });
        }
        receive.await.map_err(|_| Error::Worker)?
    }

    pub async fn close(&self) -> Result<()> {
        let _close = self.close.lock().await;
        {
            let _admission = self.jobs.lock().expect("media jobs lock");
            self.stop.cancel();
        }
        while let Some(joined) = futures::future::poll_fn(|cx| {
            self.jobs
                .lock()
                .expect("media jobs lock")
                .poll_join_next(cx)
        })
        .await
        {
            if joined.is_err() {
                self.failure
                    .lock()
                    .expect("media failure lock")
                    .get_or_insert(Error::Worker);
            }
        }
        self.failure
            .lock()
            .expect("media failure lock")
            .clone()
            .map_or(Ok(()), Err)
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
