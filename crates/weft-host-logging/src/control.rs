use crate::{
    MAX_FILTER_BYTES, QUEUE_CAPACITY,
    file::{
        DEFAULT_FILE_PREFIX, DEFAULT_LOCK_FILE, FileSink, OutputError, Sink, validate_sink_names,
    },
    record::{Encoded, EventLayer, Record, Rejection},
};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    time::Instant,
};
use tokio::{sync::watch, task::JoinSet};
use tracing::Dispatch;
use tracing_subscriber::{
    Registry,
    filter::{LevelFilter, Targets},
    prelude::*,
    reload,
};

/// Attempt/loss counters. These are neither an fsync receipt nor business success.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub dropped: u64,
    pub oversized: u64,
    pub io_errors: u64,
}

#[derive(Debug, Clone, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Output(#[from] OutputError),
    #[error("logging worker stopped unexpectedly")]
    WorkerStopped,
}

#[derive(Debug, thiserror::Error)]
pub enum InitError {
    #[error(transparent)]
    Output(#[from] OutputError),
    #[error("the logging directory already has a writer")]
    AlreadyOwned,
    #[error("logging requires a running native Tokio runtime")]
    RuntimeRequired,
    #[error("invalid log filter: use bounded level or target=level directives")]
    InvalidFilter,
    #[error("the logging subscriber is no longer available")]
    SubscriberGone,
    #[error("a global tracing subscriber is already installed")]
    GlobalSubscriberInstalled,
    #[error(transparent)]
    InstallCleanup(Box<InstallCleanup>),
    #[error("logging is closing or failed")]
    Closed,
}

/// Both causes remain available to the host. The writer's private path and
/// I/O details must not enter startup diagnostics through Display or Debug.
#[derive(thiserror::Error)]
#[error("global logging installation and writer cleanup failed")]
pub struct InstallCleanup {
    #[source]
    pub install: InitError,
    pub cleanup: Failure,
}

impl std::fmt::Debug for InstallCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

#[derive(Debug, Clone)]
pub enum Status {
    Running,
    Closing,
    Closed(Counts),
    Failed(Failure),
}

#[derive(Default)]
struct Counters {
    dropped: AtomicU64,
    oversized: AtomicU64,
    io_errors: AtomicU64,
}

fn increment(value: &AtomicU64) {
    let _ = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        Some(n.saturating_add(1))
    });
}

pub(crate) struct Shared {
    run_id: uuid::Uuid,
    started: Instant,
    sender: Mutex<Option<Admission>>,
    counters: Counters,
    status: watch::Sender<Status>,
}

struct Admission {
    sender: SyncSender<Record>,
    sequence: u64,
}

impl Shared {
    pub fn counts(&self) -> Counts {
        Counts {
            dropped: self.counters.dropped.load(Ordering::Relaxed),
            oversized: self.counters.oversized.load(Ordering::Relaxed),
            io_errors: self.counters.io_errors.load(Ordering::Relaxed),
        }
    }

    pub fn rejected(&self, reason: Rejection) {
        increment(match reason {
            Rejection::Oversized => &self.counters.oversized,
            Rejection::Restricted | Rejection::Formatting => &self.counters.dropped,
        });
    }

    pub fn enqueue(&self, encoded: Encoded) {
        // Admission is an in-memory try_send; never wait for the writer or its disk.
        let Ok(mut sender) = self.sender.try_lock() else {
            increment(&self.counters.dropped);
            return;
        };
        let Some(admission) = sender.as_mut() else {
            increment(&self.counters.dropped);
            return;
        };
        // Serialize only the fixed frame metadata here. User formatters run
        // before admission and can neither block nor reorder this sequence.
        let Some(sequence) = admission.sequence.checked_add(1) else {
            increment(&self.counters.dropped);
            return;
        };
        let record = match encoded.stamp(self.run_id, self.started, sequence, self.counts()) {
            Ok(record) => record,
            Err(reason) => return self.rejected(reason),
        };
        if admission.sender.try_send(record).is_ok() {
            admission.sequence = sequence;
        } else {
            increment(&self.counters.dropped);
        }
    }

    fn stop_admission(&self) {
        // Closing the only sender is the control signal; shutdown needs no queue slot.
        self.sender.lock().expect("logging admission lock").take();
        self.status.send_if_modified(|status| {
            if matches!(status, Status::Running) {
                *status = Status::Closing;
                true
            } else {
                false
            }
        });
    }
}

struct Runner {
    shared: Arc<Shared>,
    jobs: Mutex<JoinSet<Result<(), Failure>>>,
    outcome: Mutex<Option<Result<Counts, Failure>>>,
    close: tokio::sync::Mutex<()>,
}

/// The host owns this handle until it has awaited close, after producers stop.
#[must_use = "hold Logging until producers stop, then await close"]
pub struct Logging {
    runner: Arc<Runner>,
    dispatch: Dispatch,
    filter: reload::Handle<Targets, Registry>,
}

impl Logging {
    /// Startup performs bounded filesystem opens/metadata reads on this thread.
    /// A running Tokio runtime owns the single long-lived blocking writer task.
    pub fn open(directory: impl AsRef<Path>, filter: &str) -> Result<Self, InitError> {
        Self::open_named(directory, filter, DEFAULT_LOCK_FILE, DEFAULT_FILE_PREFIX)
    }

    /// Open a slot-scoped log sink using explicit `lock_name` and `file_prefix`
    /// so multiple host generations can coexist in one log directory without lock
    /// or file collisions. `file_prefix` must be 1..=64 ASCII alphanumeric, `-`,
    /// or `_` bytes (never containing `.`), and `lock_name` must equal
    /// `"{file_prefix}.lock"`.
    pub fn open_named(
        directory: impl AsRef<Path>,
        filter: &str,
        lock_name: &str,
        file_prefix: &str,
    ) -> Result<Self, InitError> {
        let filter = parse_filter(filter)?;
        tokio::runtime::Handle::try_current().map_err(|_| InitError::RuntimeRequired)?;
        validate_sink_names(directory.as_ref(), lock_name, file_prefix)?;
        let sink = FileSink::open_named(directory.as_ref(), lock_name, file_prefix)?;
        Ok(Self::start(sink, filter))
    }

    pub(crate) fn start(sink: impl Sink, filter: Targets) -> Self {
        let (sender, receiver) = mpsc::sync_channel(QUEUE_CAPACITY);
        let (status, _) = watch::channel(Status::Running);
        let shared = Arc::new(Shared {
            run_id: uuid::Uuid::now_v7(),
            started: Instant::now(),
            sender: Mutex::new(Some(Admission {
                sender,
                sequence: 0,
            })),
            counters: Counters::default(),
            status,
        });
        let mut jobs = JoinSet::new();
        let worker = shared.clone();
        jobs.spawn_blocking(move || {
            // Preserve a terminal signal even if a writer panics; never log recursively.
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let mut sink = sink;
                let result = run(&worker, receiver, &mut sink);
                drop(sink);
                result
            }))
            .unwrap_or(Err(Failure::WorkerStopped));
            worker.stop_admission();
            worker.status.send_replace(match &result {
                Ok(()) => Status::Closed(worker.counts()),
                Err(error) => Status::Failed(error.clone()),
            });
            result
        });
        let (filter_layer, filter) = reload::Layer::<Targets, Registry>::new(filter);
        let dispatch = Dispatch::new(
            tracing_subscriber::registry()
                .with(filter_layer)
                .with(EventLayer(shared.clone())),
        );
        let runner = Arc::new(Runner {
            shared,
            jobs: Mutex::new(jobs),
            outcome: Mutex::new(None),
            close: tokio::sync::Mutex::new(()),
        });
        Self {
            runner,
            dispatch,
            filter,
        }
    }

    pub fn dispatch(&self) -> Dispatch {
        self.dispatch.clone()
    }

    /// Anonymous identifier for this writer lifetime, including all rotations.
    pub fn run_id(&self) -> uuid::Uuid {
        self.runner.shared.run_id
    }

    /// Installs just this output. It adds no console layer or log-to-tracing bridge.
    pub fn install_global(&self) -> Result<(), InitError> {
        if !matches!(*self.runner.shared.status.borrow(), Status::Running) {
            return Err(InitError::Closed);
        }
        tracing::dispatcher::set_global_default(self.dispatch.clone())
            .map_err(|_| InitError::GlobalSubscriberInstalled)
    }

    pub fn set_filter(&self, value: &str) -> Result<(), InitError> {
        let filter = parse_filter(value)?;
        if !matches!(*self.runner.shared.status.borrow(), Status::Running) {
            return Err(InitError::Closed);
        }
        // tracing-core's single-dispatch cache rebuild uses the current default.
        // Bind this owner even when the caller is outside its tracing scope.
        tracing::dispatcher::with_default(&self.dispatch, || {
            self.filter
                .reload(filter)
                .map_err(|_| InitError::SubscriberGone)
        })
    }

    pub fn counts(&self) -> Counts {
        self.runner.shared.counts()
    }

    pub fn observer(&self) -> Observer {
        Observer {
            runner: self.runner.clone(),
        }
    }

    /// Stops admission, drains accepted records, syncs files and joins the writer.
    /// Dropping this future loses no join/result; another close resumes the same work.
    pub async fn close(&self) -> Result<Counts, Failure> {
        self.runner.close().await
    }
}

impl Drop for Logging {
    fn drop(&mut self) {
        self.runner.shared.stop_admission();
    }
}

impl Runner {
    async fn close(&self) -> Result<Counts, Failure> {
        self.shared.stop_admission();
        let _close = self.close.lock().await;
        if let Some(result) = self.outcome.lock().expect("logging outcome lock").clone() {
            return result;
        }
        // Keep the join and the saved result inside the owner across every await.
        std::future::poll_fn(|cx| {
            let mut jobs = self.jobs.lock().expect("logging worker lock");
            match jobs.poll_join_next(cx) {
                std::task::Poll::Pending => std::task::Poll::Pending,
                std::task::Poll::Ready(result) => {
                    let result = match result {
                        Some(Ok(Ok(()))) => Ok(self.shared.counts()),
                        Some(Ok(Err(error))) => Err(error),
                        _ => Err(Failure::WorkerStopped),
                    };
                    if let Err(error) = &result {
                        self.shared
                            .status
                            .send_replace(Status::Failed(error.clone()));
                    }
                    *self.outcome.lock().expect("logging outcome lock") = Some(result);
                    std::task::Poll::Ready(())
                }
            }
        })
        .await;
        self.outcome
            .lock()
            .expect("logging outcome lock")
            .clone()
            .expect("joined logging result")
    }
}

/// Observation never controls the writer. Dropping a wait future cannot cancel logging.
#[derive(Clone)]
pub struct Observer {
    runner: Arc<Runner>,
}

impl Observer {
    pub fn run_id(&self) -> uuid::Uuid {
        self.runner.shared.run_id
    }

    pub fn counts(&self) -> Counts {
        self.runner.shared.counts()
    }
    pub fn status(&self) -> Status {
        self.runner.shared.status.borrow().clone()
    }

    pub async fn wait_stopped(&self) -> Result<Counts, Failure> {
        let mut status = self.runner.shared.status.subscribe();
        loop {
            match status.borrow_and_update().clone() {
                Status::Closed(counts) => return Ok(counts),
                Status::Failed(error) => return Err(error),
                Status::Running | Status::Closing => {}
            }
            status.changed().await.map_err(|_| Failure::WorkerStopped)?;
        }
    }
}

pub(crate) fn parse_filter(value: &str) -> Result<Targets, InitError> {
    if value.len() > MAX_FILTER_BYTES || value.split(',').count() > 64 {
        return Err(InitError::InvalidFilter);
    }
    if value.trim().is_empty() {
        return Ok(Targets::new().with_default(LevelFilter::INFO));
    }
    let mut targets = Targets::new();
    for directive in value.split(',').map(str::trim) {
        // LevelFilter accepts an empty level as ERROR; a missing directive or
        // right-hand side is invalid in the host's explicit update contract.
        if directive.is_empty() || directive.ends_with('=') {
            return Err(InitError::InvalidFilter);
        }
        match directive.split_once('=') {
            Some((target, level)) => {
                if target.is_empty()
                    || target.len() > 256
                    || !target
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_:.-".contains(&byte))
                {
                    return Err(InitError::InvalidFilter);
                }
                let level = level
                    .parse::<LevelFilter>()
                    .map_err(|_| InitError::InvalidFilter)?;
                targets = targets.with_target(target, level);
            }
            None => {
                let level = directive
                    .parse::<LevelFilter>()
                    .map_err(|_| InitError::InvalidFilter)?;
                targets = targets.with_default(level);
            }
        }
    }
    Ok(targets)
}

fn run(shared: &Shared, receiver: Receiver<Record>, sink: &mut impl Sink) -> Result<(), Failure> {
    for record in &receiver {
        if let Err(error) = sink.append(record) {
            increment(&shared.counters.io_errors);
            if error.rollback.is_some() {
                increment(&shared.counters.io_errors);
            }
            increment(&shared.counters.dropped);
            shared.stop_admission();
            // No retry or recursive log storm. Every accepted unwritten record is lost visibly.
            for _ in &receiver {
                increment(&shared.counters.dropped);
            }
            return Err(error.into());
        }
    }
    sink.finish().map_err(|error| {
        increment(&shared.counters.io_errors);
        Failure::Output(error)
    })
}
