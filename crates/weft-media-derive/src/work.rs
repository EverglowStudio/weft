use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, oneshot};
use weft_core::files::FileUse;
use weft_core::task::Owned;
use weft_plugin_sdk::{Call, CancellationToken, ProgressReporter};

#[derive(Clone)]
pub(crate) struct Stop {
    lifetime: CancellationToken,
    call: CancellationToken,
    abandoned: CancellationToken,
    deadline: Instant,
    pub progress: Option<ProgressReporter>,
    pub file_use: Option<Arc<FileUse>>,
}

impl Stop {
    pub fn standalone(timeout: Duration) -> Self {
        Self {
            lifetime: CancellationToken::new(),
            call: CancellationToken::new(),
            abandoned: CancellationToken::new(),
            deadline: Instant::now() + timeout,
            progress: None,
            file_use: None,
        }
    }

    pub fn cancellable(timeout: Duration, cancel: CancellationToken) -> Self {
        Self {
            call: cancel,
            ..Self::standalone(timeout)
        }
    }

    pub fn with_file_use(mut self, file_use: Arc<FileUse>) -> Self {
        self.file_use = Some(file_use);
        self
    }

    pub fn child(&self) -> (Self, CancellationToken) {
        let token = self.abandoned.child_token();
        let mut child = self.clone();
        child.abandoned = token.clone();
        (child, token)
    }

    /// Both operations must drain before the caller can drop their locks or scratch.
    pub fn parallel<T, U: Send>(
        &self,
        first: impl FnOnce(&Self) -> Result<T>,
        second: impl FnOnce(&Self) -> Result<U> + Send,
    ) -> Result<(T, U)> {
        let (group, _) = self.child();
        std::thread::scope(|scope| {
            let sibling = scope.spawn(|| group.cancel_group_on_error(second));
            let primary = group.cancel_group_on_error(first);
            Error::combine_sibling(primary, sibling.join().map_err(|_| Error::Worker))
        })
    }

    fn cancel_group_on_error<T>(&self, operation: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| operation(self)))
            .unwrap_or(Err(Error::Worker));
        if result.is_err() {
            self.abandoned.cancel();
        }
        result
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

type Key = (String, String, u64, u64);
type Done = Owned<Result<Option<Error>>>;
#[derive(Clone)]
struct Job {
    abandoned: CancellationToken,
    done: Done,
    delivered: Arc<AtomicBool>,
}

impl Job {
    async fn finish(&self) -> Result<()> {
        let failure = self.done.wait().await?;
        if self.delivered.load(Ordering::Acquire) {
            Ok(())
        } else {
            failure.map_or(Ok(()), Err)
        }
    }
}

fn key(call: &Call) -> Result<Key> {
    let value = &call.invocation;
    if value.instance_id.is_empty()
        || value.instance_id.len() > 256
        || value.request_id.is_empty()
        || value.request_id.len() > 256
        || value.attempt == 0
        || value.lease_id == 0
    {
        return Err(Error::Invalid("complete SDK invocation required"));
    }
    Ok((
        value.instance_id.clone(),
        value.request_id.clone(),
        value.attempt,
        value.lease_id,
    ))
}

struct RetainedFailure {
    owner: Key,
    cause: Error,
}

/// One actual disk/tool operation and two admitted callers. Cancelled SDK calls
/// keep their worker's permit until its children, readers and cleanup have joined.
pub(crate) struct Work {
    jobs: Mutex<BTreeMap<Key, Job>>,
    failure: Arc<Mutex<Option<RetainedFailure>>>,
    slots: Arc<Semaphore>,
    callers: Semaphore,
    stop: CancellationToken,
    close: tokio::sync::Mutex<()>,
}

impl Work {
    const MAX_CALLERS: usize = 2;

    pub fn new() -> Self {
        Self {
            jobs: Mutex::new(BTreeMap::new()),
            failure: Arc::new(Mutex::new(None)),
            slots: Arc::new(Semaphore::new(1)),
            callers: Semaphore::new(Self::MAX_CALLERS),
            stop: CancellationToken::new(),
            close: tokio::sync::Mutex::new(()),
        }
    }

    pub async fn run<T: Send + 'static>(
        &self,
        call: &Call,
        operation: impl FnOnce(&Stop) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let _caller = self.callers.try_acquire().map_err(|_| Error::Capacity)?;
        let key = key(call)?;
        let stop = Stop {
            lifetime: self.stop.clone(),
            call: call.cancelled.clone(),
            progress: Some(call.progress.clone()),
            file_use: None,
            abandoned: CancellationToken::new(),
            deadline: Instant::now() + Duration::from_secs(180),
        };
        let _cancel = stop.abandoned.clone().drop_guard();
        stop.check()?;
        let permit = tokio::select! { biased;
            _ = self.stop.cancelled() => return Err(Error::Closed),
            _ = call.cancelled.cancelled() => return Err(Error::Cancelled),
            value = tokio::time::timeout_at(tokio::time::Instant::from_std(stop.deadline), self.slots.clone().acquire_owned()) =>
                value.map_err(|_| Error::Timeout)?.map_err(|_| Error::Closed)?,
        };
        // The same lease may perform many bounded Read chunks. Join the prior
        // operation before replacing its one retained completion, never a history.
        let previous = self
            .jobs
            .lock()
            .expect("media jobs lock")
            .get(&key)
            .cloned();
        if let Some(previous) = previous {
            previous.finish().await?;
        }
        let (send, receive) = oneshot::channel();
        let delivered = Arc::new(AtomicBool::new(false));
        let done = {
            let mut jobs = self.jobs.lock().expect("media jobs lock");
            stop.check()?;
            if !jobs.contains_key(&key) && jobs.len() >= Self::MAX_CALLERS {
                return Err(Error::Capacity);
            }
            let failure = self.failure.clone();
            let abandoned = stop.abandoned.clone();
            let owner = key.clone();
            let task = tokio::task::spawn_blocking(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    stop.check()?;
                    let value = operation(&stop)?;
                    stop.check()?;
                    Ok(value)
                }))
                .unwrap_or(Err(Error::Worker));
                let completion = result
                    .as_ref()
                    .err()
                    .filter(|error| !matches!(error, Error::Cancelled))
                    .cloned();
                if let Some(error) = &completion {
                    failure
                        .lock()
                        .expect("media failure lock")
                        .get_or_insert_with(|| RetainedFailure {
                            owner,
                            cause: error.clone(),
                        });
                }
                drop(permit);
                let _ = send.send(result);
                completion
            });
            let failure = self.failure.clone();
            let owner = key.clone();
            let done = Owned::observe(
                async move {
                    task.await.map_err(|_| {
                        failure.lock().expect("media failure lock").get_or_insert(
                            RetainedFailure {
                                owner,
                                cause: Error::Worker,
                            },
                        );
                        Error::Worker
                    })
                },
                || Err(Error::Worker),
            );
            jobs.insert(
                key,
                Job {
                    abandoned,
                    done: done.clone(),
                    delivered: delivered.clone(),
                },
            );
            done
        };
        let result = receive.await.map_err(|_| Error::Worker)?;
        let result = crate::run::combine(result, done.await.map(|_| ()));
        // Sending alone is not delivery: this future may be dropped before
        // receiving the value or while awaiting the actual worker join.
        delivered.store(true, Ordering::Release);
        result
    }

    /// A quota rejection at admission has the same RPC code as a retained
    /// worker failure. Only the owning invocation can attest to the latter.
    pub fn wire_error(&self, call: &Call, error: Error) -> weft_plugin_sdk::ConnectError {
        use weft_plugin_sdk::{ErrorDetail, PROVIDER_FAILURE_DETAIL, ProviderFailure};
        let owner = key(call).ok();
        let retained = self
            .failure
            .lock()
            .expect("media failure lock")
            .as_ref()
            .is_some_and(|failure| owner.as_ref() == Some(&failure.owner));
        let rpc = error.wire();
        if retained {
            rpc.with_detail(ErrorDetail::from_message(
                PROVIDER_FAILURE_DETAIL,
                &ProviderFailure::default(),
            ))
        } else {
            rpc
        }
    }

    /// SDK finalization joins this lease's worker and returns undelivered failures.
    /// Progress observers never enter this cancellation/drain path.
    pub async fn finish(&self, call: &Call) -> Result<()> {
        let key = key(call)?;
        let job = {
            let jobs = self.jobs.lock().expect("media jobs lock");
            jobs.get(&key).map(|job| {
                job.abandoned.cancel();
                job.clone()
            })
        };
        if let Some(job) = job {
            let result = job.finish().await;
            self.jobs.lock().expect("media jobs lock").remove(&key);
            result?;
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<()> {
        let _close = self.close.lock().await;
        let jobs = {
            let jobs = self.jobs.lock().expect("media jobs lock");
            self.stop.cancel();
            jobs.values()
                .map(|job| job.done.clone())
                .collect::<Vec<_>>()
        };
        for done in jobs {
            let _ = done.await;
        }
        self.jobs.lock().expect("media jobs lock").clear();
        self.failure
            .lock()
            .expect("media failure lock")
            .as_ref()
            .map_or(Ok(()), |failure| Err(failure.cause.clone()))
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[cfg(test)]
mod tests;
