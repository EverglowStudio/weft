//! Owner-scoped native CAS work, independent of the database actor.
//!
//! One operation runs at a time, with at most sixteen queued operations. All filesystem work
//! runs on blocking workers; downloads retain the existing Transfer protocol and writer lock.
//! Dropping a request handle only detaches its observer. Explicit cancellation or runtime close
//! stops downloads and scans at chunk boundaries; started I/O is drained before close returns.

#![cfg(not(target_arch = "wasm32"))]

use crate::files::{
    FileError, FileReader, FileRemote, FileResult, FileStore, Manifest, Transfer, TransferPhase,
    TransferState, validate_hash,
};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot, watch};
use uniffi_core::async_runtime::{CancellationToken, TaskError};

pub const MANAGED_FILE_QUEUE_CAPACITY: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum ManagedFileError {
    #[error("managed file runtime is closing or closed")]
    Closed,
    #[error("managed file queue is full")]
    Capacity,
    #[error(transparent)]
    File(#[from] FileError),
    #[error("managed file worker: {0}")]
    Worker(#[from] TaskError),
}

pub type ManagedFileResult<T> = Result<T, ManagedFileError>;

/// Owns the file queue and its shutdown barrier, without retaining an Owner or an Arc to itself.
/// The caller must exclusively own the CAS directory; clones used by HTTP may read it, but must
/// not start independent writers. No database work or local availability records are performed here.
pub struct ManagedFiles {
    // Admission and begin_close share this short lock, so no request is accepted after close starts.
    tx: Mutex<mpsc::Sender<Command>>,
    stop: CancellationToken,
    done: Shared<BoxFuture<'static, Result<(), TaskError>>>,
}

impl ManagedFiles {
    /// Attach an already-open store. Opening FileStore itself belongs on a native blocking worker.
    pub fn new(store: FileStore) -> Self {
        let (tx, rx) = mpsc::channel(MANAGED_FILE_QUEUE_CAPACITY);
        let stop = CancellationToken::new();
        let task = crate::spawn(run(store, rx, stop.clone()));
        Self {
            tx: Mutex::new(tx),
            stop,
            // Shared preserves the join even when a close caller drops its future; the worker runs
            // independently and subsequent close calls receive the same terminal result.
            done: async move { task.wait().await? }.boxed().shared(),
        }
    }

    /// Copy, validate and durably publish an immutable blob before returning its manifest.
    /// Once queued, dropping this future does not cancel the owned work. Close cancels queued work
    /// and interrupts started scans, then waits for blocking I/O cleanup to finish.
    pub async fn import_file(&self, source: impl AsRef<Path>) -> ManagedFileResult<Manifest> {
        self.import_file_cancellable(source, CancellationToken::new())
            .await
    }

    /// External cancellation and Owner close both stop scanning at chunk boundaries. Returning
    /// confirms the blocking task has finished cleanup; dropping this future only detaches it.
    pub async fn import_file_cancellable(
        &self,
        source: impl AsRef<Path>,
        stop: CancellationToken,
    ) -> ManagedFileResult<Manifest> {
        let (reply, receive) = oneshot::channel();
        self.submit(Command::Import {
            source: source.as_ref().to_owned(),
            stop,
            reply,
        })?;
        receive_result(receive).await
    }

    /// Reverify the complete blob and durable publication, including after restart.
    /// A missing, partial or corrupt file never produces a successful path.
    pub async fn ready_path(&self, hash: &str) -> ManagedFileResult<PathBuf> {
        validate_hash(hash)?;
        let (reply, receive) = oneshot::channel();
        self.submit(Command::ReadyPath {
            hash: hash.to_owned(),
            reply,
        })?;
        receive_result(receive).await
    }

    /// Open a fixed hash/size with a scoped descriptor pin, without scanning the entire object.
    /// The returned reader outlives the queue and must be used on a native blocking worker.
    /// Closing this runtime stops admission; already-returned readers remain valid until dropped.
    pub async fn open_reader(&self, hash: &str) -> ManagedFileResult<FileReader> {
        validate_hash(hash)?;
        let (reply, receive) = oneshot::channel();
        self.submit(Command::OpenReader {
            hash: hash.to_owned(),
            reply,
        })?;
        receive_result(receive).await
    }

    /// Queue a resumable download. Pending includes time waiting for the single writer.
    pub fn download(
        &self,
        remote: Arc<dyn FileRemote>,
        hash: &str,
    ) -> ManagedFileResult<ManagedTransfer> {
        validate_hash(hash)?;
        let (states, observed) = watch::channel(TransferState {
            hash: hash.to_owned(),
            total_bytes: 0,
            verified_bytes: 0,
            phase: TransferPhase::Pending,
            error: None,
        });
        let stop = CancellationToken::new();
        let (reply, receive) = oneshot::channel();
        self.submit(Command::Download(Download {
            remote,
            hash: hash.to_owned(),
            stop: stop.clone(),
            states,
            reply,
        }))?;
        Ok(ManagedTransfer {
            states: observed,
            stop,
            receive,
        })
    }

    /// Stop admission immediately and request cancellation. Call close to confirm all I/O is drained.
    /// Owner should call this before awaiting any of its other shutdown hooks.
    pub fn begin_close(&self) {
        let _admission = self.tx.lock().unwrap();
        self.stop.cancel();
    }

    /// Idempotent, cancellation-safe shutdown. Business failures belong to individual requests;
    /// a failed worker also stops the runtime and is retained in this result.
    pub async fn close(&self) -> ManagedFileResult<()> {
        self.begin_close();
        self.done.clone().await.map_err(Into::into)
    }

    fn submit(&self, command: Command) -> ManagedFileResult<()> {
        let result = {
            let tx = self.tx.lock().unwrap();
            if self.stop.is_cancelled() {
                return Err(ManagedFileError::Closed);
            }
            tx.try_send(command)
        };
        result.map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => ManagedFileError::Capacity,
            mpsc::error::TrySendError::Closed(_) => ManagedFileError::Closed,
        })
    }
}

impl Drop for ManagedFiles {
    fn drop(&mut self) {
        // The detached worker still owns its receiver/store and drains already-started I/O.
        // Only explicit close lets the caller observe that draining has finished.
        self.stop.cancel();
    }
}

/// An observer and explicit cancellation control, not the owner of the underlying Transfer.
/// Dropping this handle or its wait future never cancels runtime-owned work.
pub struct ManagedTransfer {
    states: watch::Receiver<TransferState>,
    stop: CancellationToken,
    receive: oneshot::Receiver<FileResult<PathBuf>>,
}

impl ManagedTransfer {
    pub fn states(&self) -> watch::Receiver<TransferState> {
        self.states.clone()
    }

    /// Request cancellation; wait confirms completion. Queued requests are skipped when dequeued.
    pub fn cancel(&self) {
        self.stop.cancel();
    }

    pub fn cancellation_token(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Wait for the actual transfer and blocking worker to finish, including cancellation cleanup.
    pub async fn wait(self) -> ManagedFileResult<PathBuf> {
        receive_result(self.receive).await
    }
}

async fn receive_result<T>(receive: oneshot::Receiver<FileResult<T>>) -> ManagedFileResult<T> {
    receive
        .await
        .map_err(|_| ManagedFileError::Worker(TaskError::ExecutorStopped))?
        .map_err(Into::into)
}

enum Command {
    Import {
        source: PathBuf,
        stop: CancellationToken,
        reply: oneshot::Sender<FileResult<Manifest>>,
    },
    ReadyPath {
        hash: String,
        reply: oneshot::Sender<FileResult<PathBuf>>,
    },
    OpenReader {
        hash: String,
        reply: oneshot::Sender<FileResult<FileReader>>,
    },
    Download(Download),
}

impl Command {
    fn cancel(self) {
        match self {
            Self::Import { reply, .. } => {
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::ReadyPath { reply, .. } => {
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::OpenReader { reply, .. } => {
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::Download(download) => {
                let _ = download.finish(Err(FileError::Cancelled), None);
            }
        }
    }
}

async fn run(
    store: FileStore,
    mut rx: mpsc::Receiver<Command>,
    stop: CancellationToken,
) -> Result<(), TaskError> {
    let mut result = Ok(());
    loop {
        let command = tokio::select! { biased;
            _ = stop.cancelled() => break,
            command = rx.recv() => match command {
                Some(command) => command,
                None => break,
            },
        };
        let failure = match command {
            Command::Import {
                source,
                stop: external,
                reply,
            } => {
                blocking(store.clone(), &stop, external, reply, move |store, stop| {
                    store.import_file_cancellable(source, &stop)
                })
                .await
            }
            Command::ReadyPath { hash, reply } => {
                blocking(
                    store.clone(),
                    &stop,
                    CancellationToken::new(),
                    reply,
                    move |store, stop| store.ready_path_cancellable(&hash, &stop),
                )
                .await
            }
            Command::OpenReader { hash, reply } => {
                blocking(
                    store.clone(),
                    &stop,
                    CancellationToken::new(),
                    reply,
                    move |store, _stop| store.open_reader(&hash),
                )
                .await
            }
            Command::Download(download) => download.run(store.clone(), &stop).await,
        };
        if let Some(error) = failure {
            result = Err(error);
            break;
        }
    }
    stop.cancel();
    rx.close();
    while let Some(command) = rx.recv().await {
        command.cancel();
    }
    result
}

async fn blocking<T: Send + 'static>(
    store: FileStore,
    stop: &CancellationToken,
    external: CancellationToken,
    reply: oneshot::Sender<FileResult<T>>,
    operation: impl FnOnce(FileStore, CancellationToken) -> FileResult<T> + Send + 'static,
) -> Option<TaskError> {
    if stop.is_cancelled() || external.is_cancelled() {
        let _ = reply.send(Err(FileError::Cancelled));
        return None;
    }
    // Do not cancel the caller's token when the Owner closes. A private token carries either
    // cancellation cause into the scanner while the actor retains ownership of the worker join.
    let cancellation = CancellationToken::new();
    let worker_stop = cancellation.clone();
    let mut worker = tokio::task::spawn_blocking(move || operation(store, worker_stop));
    let joined = tokio::select! { biased;
        _ = stop.cancelled() => {
            cancellation.cancel();
            worker.await
        },
        _ = external.cancelled() => {
            cancellation.cancel();
            worker.await
        },
        result = &mut worker => result,
    };
    let mut result = joined.map_err(FileError::from).and_then(|result| result);
    let failure = result.as_ref().err().and_then(worker_failure);
    // Never abandon an in-flight blocking worker. A successful import racing close can leave an
    // unreferenced blob, but does not instruct the caller to publish a new local Ready fact.
    if result.is_ok() && (stop.is_cancelled() || external.is_cancelled()) {
        result = Err(FileError::Cancelled);
    }
    let _ = reply.send(result);
    failure
}

struct Download {
    remote: Arc<dyn FileRemote>,
    hash: String,
    stop: CancellationToken,
    states: watch::Sender<TransferState>,
    reply: oneshot::Sender<FileResult<PathBuf>>,
}

impl Download {
    async fn run(self, store: FileStore, lifetime: &CancellationToken) -> Option<TaskError> {
        if lifetime.is_cancelled() || self.stop.is_cancelled() {
            return self.finish(Err(FileError::Cancelled), None);
        }
        let transfer = match Transfer::download(store, self.remote.clone(), &self.hash) {
            Ok(transfer) => transfer,
            Err(error) => return self.finish(Err(error), None),
        };
        let mut progress = transfer.states();
        let cancellation = transfer.cancellation_token();
        let waiting = transfer.wait();
        tokio::pin!(waiting);
        let mut cancelling = false;
        let mut observing = true;
        let mut result = loop {
            tokio::select! { biased;
                _ = lifetime.cancelled(), if !cancelling => {
                    cancellation.cancel();
                    cancelling = true;
                },
                _ = self.stop.cancelled(), if !cancelling => {
                    cancellation.cancel();
                    cancelling = true;
                },
                result = &mut waiting => break result,
                changed = progress.changed(), if observing => {
                    observing = changed.is_ok();
                    if observing {
                        let state = progress.borrow_and_update().clone();
                        // Publish terminal state only after Transfer::wait has joined its worker.
                        if matches!(state.phase, TransferPhase::Pending | TransferPhase::Downloading | TransferPhase::Verifying) {
                            self.states.send_replace(state);
                        }
                    }
                },
            }
        };
        let state = progress.borrow().clone();
        if result.is_ok() && (lifetime.is_cancelled() || self.stop.is_cancelled()) {
            result = Err(FileError::Cancelled);
        }
        self.finish(result, Some(state))
    }

    fn finish(
        self,
        result: FileResult<PathBuf>,
        progress: Option<TransferState>,
    ) -> Option<TaskError> {
        let failure = result.as_ref().err().and_then(worker_failure);
        let mut state = progress.unwrap_or_else(|| self.states.borrow().clone());
        state.phase = match &result {
            Ok(_) => TransferPhase::Ready,
            Err(FileError::Cancelled) => TransferPhase::Cancelled,
            Err(_) => TransferPhase::Failed,
        };
        state.error = result.as_ref().err().map(ToString::to_string);
        self.states.send_replace(state);
        let _ = self.reply.send(result);
        failure
    }
}

fn worker_failure(error: &FileError) -> Option<TaskError> {
    match error {
        FileError::Task(error) => Some(*error),
        FileError::Worker(error) => Some(if error.is_panic() {
            TaskError::Panicked
        } else {
            TaskError::ExecutorStopped
        }),
        _ => None,
    }
}
