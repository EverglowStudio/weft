//! Owner-scoped native CAS work, independent of the database actor.
//!
//! Shared reads have a separate bounded queue so writers cannot delay new reader admission. I/O
//! runs on blocking workers; downloads retain the existing Transfer protocol and per-object exclusion.
//! Exclusive stream writers, like readers, are handed to a caller-owned blocking worker;
//! only their stopped candidates enter this runtime's publication queue.
//! Dropping a request handle only detaches its observer. Explicit cancellation or runtime close
//! stops downloads and scans at chunk boundaries; started I/O is drained before close returns.

#![cfg(not(target_arch = "wasm32"))]

use crate::diagnostics::{
    Outcome,
    file_io::{self, Context, Phase, PhaseGuard, WaitReason},
};
use crate::files::{
    FileError, FileReader, FileRemote, FileResult, FileStore, FileUse, Manifest, OwnedFile,
    OwnedFileWriter, Transfer, TransferPhase, TransferState, validate_hash,
};
use crate::task::Owned;
use rust_runtime::{CancellationToken, TaskError};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};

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
    reads: mpsc::Sender<Command>,
    stop: CancellationToken,
    done: Owned<Result<(), TaskError>>,
    writer_store: FileStore,
}

impl ManagedFiles {
    /// Clone the attached store, including its foreground activity.
    pub fn store(&self) -> FileStore {
        self.writer_store.clone()
    }

    /// Requests waiting to acquire a native read or writer worker.
    pub fn queued_work(&self) -> usize {
        let write = self.tx.lock().expect("managed files queue");
        write.max_capacity() - write.capacity() + self.reads.max_capacity() - self.reads.capacity()
    }

    /// Attach an already-open store. Opening FileStore itself belongs on a native blocking worker.
    pub fn new(store: FileStore) -> Self {
        let (tx, rx) = mpsc::channel(MANAGED_FILE_QUEUE_CAPACITY);
        let (reads, read_rx) = mpsc::channel(MANAGED_FILE_QUEUE_CAPACITY);
        let stop = CancellationToken::new();
        let task = crate::spawn(run(store.clone(), rx, read_rx, stop.clone()));
        Self {
            tx: Mutex::new(tx),
            reads,
            stop,
            done: Owned::observe(async move { task.wait().await? }, || {
                Err(TaskError::ExecutorStopped)
            }),
            writer_store: store,
        }
    }

    /// Acquire shared CAS use on the existing blocking worker before object admission.
    /// A returned guard may outlive this runtime; its caller must keep it through actual
    /// I/O/metadata/child completion. Close joins acquisition but does not revoke handed-off guards.
    pub async fn acquire_use(&self) -> ManagedFileResult<FileUse> {
        let (reply, receive) = oneshot::channel();
        self.submit(Command::AcquireUse { reply })?;
        receive_result(receive).await
    }

    /// Acquire and fully verify before the caller enters its final metadata tx.
    /// The caller must have dropped its own shared guards/readers. The original
    /// worker joins the real blocking operation and hands off the live guard.
    pub async fn try_release_exact(
        &self,
        manifest: &Manifest,
    ) -> ManagedFileResult<crate::files::ExactReleaseGuard> {
        let (reply, receive) = oneshot::channel();
        self.submit(Command::ReleaseExact {
            manifest: manifest.clone(),
            reply,
        })?;
        receive_result(receive).await
    }

    /// Observe one expected object under exclusive use then writer, on the original worker.
    /// Drop detaches the observer; explicit cancellation/close still joins real I/O.
    /// The recipient must retain the returned guard through metadata settlement.
    pub async fn try_recover_exact(
        &self,
        expected: &Manifest,
        stop: CancellationToken,
    ) -> ManagedFileResult<crate::files::HeldRecoveryGuard> {
        let (reply, receive) = oneshot::channel();
        self.submit(Command::RecoverExact {
            expected: expected.clone(),
            stop,
            reply,
        })?;
        receive_result(receive).await
    }

    /// Copy, validate and durably publish an immutable blob before returning its manifest.
    /// Once the object command is queued, dropping this future does not cancel the owned work.
    /// Close cancels queued work and interrupts started scans, then joins blocking I/O cleanup.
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
        let file_use = self.acquire_use().await?;
        let (reply, receive) = oneshot::channel();
        self.submit(Command::Import {
            file_use,
            source: source.as_ref().to_owned(),
            stop,
            reply,
            observation: file_io::phase(Phase::CasQueue, WaitReason::FileQueue),
        })?;
        receive_result(receive).await
    }

    /// Construct an exclusive CAS writer on the caller's blocking worker. As with
    /// open_reader, ownership leaves the actor: the caller must stop/join writing
    /// before closing this runtime. Ingest already supplies that shutdown order.
    /// Runtime close also rejects subsequent writes/finish on this writer.
    pub fn create_owned_file(
        &self,
        path: impl AsRef<Path>,
        size: u64,
    ) -> ManagedFileResult<OwnedFileWriter> {
        if self.stop.is_cancelled() {
            return Err(ManagedFileError::Closed);
        }
        let writer = self.writer_store.create_owned_file(path, size)?;
        let _admission = self.tx.lock().unwrap();
        if self.stop.is_cancelled() {
            return Err(ManagedFileError::Closed);
        }
        Ok(writer.with_lifetime(self.stop.clone()))
    }

    /// Targeted recovery cleanup on the caller's blocking worker, after all
    /// writers/sealing requests for this name have joined. It remains available
    /// during shutdown so cleanup never depends on renewed queue admission.
    pub fn discard_owned_file(&self, recovery: impl AsRef<Path>) -> ManagedFileResult<()> {
        self.writer_store
            .discard_owned_file(recovery)
            .map_err(Into::into)
    }

    /// Queue an opaque stopped candidate, after the caller's durable intent.
    /// The actor owns and joins publication even if its reply observer is dropped.
    pub async fn seal_owned_stream_cancellable(
        &self,
        owned: OwnedFile,
        stop: CancellationToken,
    ) -> ManagedFileResult<Manifest> {
        let (reply, receive) = oneshot::channel();
        self.submit(Command::SealOwned {
            owned: Box::new(owned),
            stop,
            reply,
            observation: file_io::phase(Phase::CasQueue, WaitReason::FileQueue),
        })?;
        receive_result(receive).await
    }

    /// Reverify the complete blob and durable publication, including after restart.
    /// A missing, partial or corrupt file never produces a successful path. The returned path
    /// is not a lease: subsequent path use needs a caller-held FileUse or a FileReader instead.
    pub async fn ready_path(&self, hash: &str) -> ManagedFileResult<PathBuf> {
        validate_hash(hash)?;
        let file_use = self.acquire_use().await?;
        let (reply, receive) = oneshot::channel();
        self.submit(Command::ReadyPath {
            file_use,
            hash: hash.to_owned(),
            reply,
            observation: file_io::phase(Phase::CasQueue, WaitReason::FileQueue),
        })?;
        receive_result(receive).await
    }

    /// Open a fixed hash/size with a scoped descriptor pin, without scanning the entire object.
    /// The returned reader outlives the queue and must be used on a native blocking worker.
    /// Closing this runtime stops admission; already-returned readers remain valid until dropped.
    pub async fn open_reader(&self, hash: &str) -> ManagedFileResult<FileReader> {
        validate_hash(hash)?;
        let file_use = self.acquire_use().await?;
        let (reply, receive) = oneshot::channel();
        self.submit(Command::OpenReader {
            file_use,
            hash: hash.to_owned(),
            reply,
        })?;
        receive_result(receive).await
    }

    /// Acquire shared use, then queue a resumable download. Pending already owns its guard;
    /// waiting for acquisition is not object admission. No filesystem work runs in this future.
    pub async fn download(
        &self,
        remote: Arc<dyn FileRemote>,
        hash: &str,
    ) -> ManagedFileResult<ManagedTransfer> {
        validate_hash(hash)?;
        let file_use = self.acquire_use().await?;
        self.submit_download(remote, hash, file_use, false)
    }

    /// Queue a download that always requires remote `manifest(hash)` authorization even when
    /// `hash` already exists in the shared local CAS (e.g. imported by another workspace).
    pub(crate) async fn download_requiring_remote_auth(
        &self,
        remote: Arc<dyn FileRemote>,
        hash: &str,
    ) -> ManagedFileResult<ManagedTransfer> {
        validate_hash(hash)?;
        let file_use = self.acquire_use().await?;
        self.submit_download(remote, hash, file_use, true)
    }

    fn submit_download(
        &self,
        remote: Arc<dyn FileRemote>,
        hash: &str,
        file_use: FileUse,
        verify_remote_before_local_hit: bool,
    ) -> ManagedFileResult<ManagedTransfer> {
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
            file_use,
            remote,
            hash: hash.to_owned(),
            verify_remote_before_local_hit,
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
        self.done.wait().await.map_err(Into::into)
    }

    fn submit(&self, command: Command) -> ManagedFileResult<()> {
        let result = {
            let tx = self.tx.lock().unwrap();
            if self.stop.is_cancelled() {
                return Err(ManagedFileError::Closed);
            }
            match command {
                Command::AcquireUse { .. }
                | Command::OpenReader { .. }
                | Command::ReadyPath { .. } => self.reads.try_send(command),
                _ => tx.try_send(command),
            }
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
    RecoverExact {
        expected: Manifest,
        stop: CancellationToken,
        reply: oneshot::Sender<FileResult<crate::files::HeldRecoveryGuard>>,
    },
    ReleaseExact {
        manifest: Manifest,
        reply: oneshot::Sender<FileResult<crate::files::ExactReleaseGuard>>,
    },
    AcquireUse {
        reply: oneshot::Sender<FileResult<FileUse>>,
    },
    SealOwned {
        owned: Box<OwnedFile>,
        stop: CancellationToken,
        reply: oneshot::Sender<FileResult<Manifest>>,
        observation: PhaseGuard,
    },
    Import {
        file_use: FileUse,
        source: PathBuf,
        stop: CancellationToken,
        reply: oneshot::Sender<FileResult<Manifest>>,
        observation: PhaseGuard,
    },
    ReadyPath {
        file_use: FileUse,
        hash: String,
        reply: oneshot::Sender<FileResult<PathBuf>>,
        observation: PhaseGuard,
    },
    OpenReader {
        file_use: FileUse,
        hash: String,
        reply: oneshot::Sender<FileResult<FileReader>>,
    },
    Download(Download),
}

impl Command {
    fn cancel(self) {
        match self {
            Self::RecoverExact { reply, .. } => {
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::ReleaseExact { reply, .. } => {
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::AcquireUse { reply } => {
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::SealOwned {
                owned,
                reply,
                observation,
                ..
            } => {
                // Private scratch must be released before the observer wakes.
                drop(owned);
                observation.finish(Outcome::Interrupted);
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::Import {
                file_use,
                reply,
                observation,
                ..
            } => {
                drop(file_use);
                observation.finish(Outcome::Interrupted);
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::ReadyPath {
                file_use,
                reply,
                observation,
                ..
            } => {
                drop(file_use);
                observation.finish(Outcome::Interrupted);
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::OpenReader {
                file_use, reply, ..
            } => {
                drop(file_use);
                let _ = reply.send(Err(FileError::Cancelled));
            }
            Self::Download(download) => {
                let _ = download.cancel();
            }
        }
    }
}

async fn run(
    store: FileStore,
    writes: mpsc::Receiver<Command>,
    reads: mpsc::Receiver<Command>,
    stop: CancellationToken,
) -> Result<(), TaskError> {
    let (writers, readers) = tokio::join!(
        run_queue(store.clone(), writes, stop.clone(), 4),
        run_queue(store, reads, stop, 4),
    );
    writers.and(readers)
}

async fn run_queue(
    store: FileStore,
    mut rx: mpsc::Receiver<Command>,
    stop: CancellationToken,
    concurrency: usize,
) -> Result<(), TaskError> {
    let mut workers = JoinSet::new();
    let mut failure = None;
    loop {
        tokio::select! { biased;
            _ = stop.cancelled() => break,
            Some(joined) = workers.join_next(), if !workers.is_empty() => {
                if let Some(error) = task_failure(joined) {
                    failure = Some(error);
                    break;
                }
            }
            command = rx.recv(), if workers.len() < concurrency => {
                let Some(command) = command else { break };
                workers.spawn(execute(store.clone(), command, stop.clone()));
            }
        }
    }
    stop.cancel();
    rx.close();
    while let Some(command) = rx.recv().await {
        command.cancel();
    }
    while let Some(joined) = workers.join_next().await {
        if let Some(error) = task_failure(joined) {
            failure.get_or_insert(error);
        }
    }
    failure.map_or(Ok(()), Err)
}

fn task_failure(joined: Result<Option<TaskError>, tokio::task::JoinError>) -> Option<TaskError> {
    match joined {
        Ok(failure) => failure,
        Err(error) if error.is_panic() => Some(TaskError::Panicked),
        Err(_) => Some(TaskError::ExecutorStopped),
    }
}

async fn execute(store: FileStore, command: Command, stop: CancellationToken) -> Option<TaskError> {
    match command {
        Command::RecoverExact {
            expected,
            stop: external,
            reply,
        } => {
            blocking(
                store.clone(),
                &stop,
                external,
                reply,
                Context::default().phase(Phase::CasReady, WaitReason::BlockingIo),
                move |store, stop| store.try_recover_exact(&expected, &stop),
            )
            .await
        }
        Command::ReleaseExact { manifest, reply } => {
            blocking(
                store.clone(),
                &stop,
                CancellationToken::new(),
                reply,
                Context::default().phase(Phase::CasReady, WaitReason::BlockingIo),
                move |store, _stop| store.try_release_exact(&manifest),
            )
            .await
        }
        Command::AcquireUse { reply } => {
            blocking(
                store.clone(),
                &stop,
                CancellationToken::new(),
                reply,
                Context::default().phase(Phase::CasReady, WaitReason::BlockingIo),
                move |store, _stop| store.acquire_use(),
            )
            .await
        }
        Command::SealOwned {
            owned,
            stop: external,
            reply,
            observation,
        } => {
            let context = observation.context();
            observation.finish(Outcome::Succeeded);
            blocking(
                store.clone(),
                &stop,
                external,
                reply,
                context.phase(Phase::CasImport, WaitReason::BlockingIo),
                move |store, stop| store.seal_owned_stream_cancellable(*owned, &stop),
            )
            .await
        }
        Command::Import {
            file_use,
            source,
            stop: external,
            reply,
            observation,
        } => {
            let context = observation.context();
            observation.finish(Outcome::Succeeded);
            blocking(
                store.clone(),
                &stop,
                external,
                reply,
                context.phase(Phase::CasImport, WaitReason::BlockingIo),
                move |store, stop| {
                    let _file_use = file_use;
                    store.import_file_cancellable(source, &stop)
                },
            )
            .await
        }
        Command::ReadyPath {
            file_use,
            hash,
            reply,
            observation,
        } => {
            let context = observation.context();
            observation.finish(Outcome::Succeeded);
            blocking(
                store.clone(),
                &stop,
                CancellationToken::new(),
                reply,
                context.phase(Phase::CasReady, WaitReason::BlockingIo),
                move |store, stop| {
                    let _file_use = file_use;
                    store.ready_path_cancellable(&hash, &stop)
                },
            )
            .await
        }
        Command::OpenReader {
            file_use,
            hash,
            reply,
        } => {
            blocking(
                store.clone(),
                &stop,
                CancellationToken::new(),
                reply,
                Context::default().phase(Phase::CasReady, WaitReason::BlockingIo),
                move |store, _stop| {
                    let _file_use = file_use;
                    store.open_reader(&hash)
                },
            )
            .await
        }
        Command::Download(download) => download.run(store.clone(), &stop).await,
    }
}

async fn blocking<T: Send + 'static>(
    store: FileStore,
    stop: &CancellationToken,
    external: CancellationToken,
    reply: oneshot::Sender<FileResult<T>>,
    observation: PhaseGuard,
    operation: impl FnOnce(FileStore, CancellationToken) -> FileResult<T> + Send + 'static,
) -> Option<TaskError> {
    if stop.is_cancelled() || external.is_cancelled() {
        // A stopped owned candidate may be captured by this closure.
        drop(operation);
        observation.finish(Outcome::Interrupted);
        let _ = reply.send(Err(FileError::Cancelled));
        return None;
    }
    // Do not cancel the caller's token when the Owner closes. A private token carries either
    // cancellation cause into the scanner while the actor retains ownership of the worker join.
    let cancellation = CancellationToken::new();
    let worker_stop = cancellation.clone();
    let observed = observation.context();
    let mut worker =
        tokio::task::spawn_blocking(move || observed.scope_sync(|| operation(store, worker_stop)));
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
    observation.finish(match &result {
        Ok(_) => Outcome::Succeeded,
        Err(FileError::Cancelled) => Outcome::Interrupted,
        Err(_) => Outcome::Failed,
    });
    let _ = reply.send(result);
    failure
}

struct Download {
    file_use: FileUse,
    remote: Arc<dyn FileRemote>,
    hash: String,
    verify_remote_before_local_hit: bool,
    stop: CancellationToken,
    states: watch::Sender<TransferState>,
    reply: oneshot::Sender<FileResult<PathBuf>>,
}

impl Download {
    async fn run(self, store: FileStore, lifetime: &CancellationToken) -> Option<TaskError> {
        if lifetime.is_cancelled() || self.stop.is_cancelled() {
            return self.cancel();
        }
        let Self {
            file_use,
            remote,
            hash,
            verify_remote_before_local_hit,
            stop,
            states,
            reply,
        } = self;
        // This is the guard acquired from this runtime's store before queue admission.
        // Move it into the existing transfer worker; never reopen the lock on this async task.
        let transfer = match Transfer::download_with_use(
            store,
            remote,
            &hash,
            file_use,
            true,
            verify_remote_before_local_hit,
        ) {
            Ok(transfer) => transfer,
            Err(error) => return Self::finish(states, reply, Err(error), None),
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
                _ = stop.cancelled(), if !cancelling => {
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
                            states.send_replace(state);
                        }
                    }
                },
            }
        };
        let state = progress.borrow().clone();
        if result.is_ok() && (lifetime.is_cancelled() || stop.is_cancelled()) {
            result = Err(FileError::Cancelled);
        }
        Self::finish(states, reply, result, Some(state))
    }

    fn cancel(self) -> Option<TaskError> {
        let Self {
            file_use,
            states,
            reply,
            ..
        } = self;
        drop(file_use);
        Self::finish(states, reply, Err(FileError::Cancelled), None)
    }

    fn finish(
        states: watch::Sender<TransferState>,
        reply: oneshot::Sender<FileResult<PathBuf>>,
        result: FileResult<PathBuf>,
        progress: Option<TransferState>,
    ) -> Option<TaskError> {
        let failure = result.as_ref().err().and_then(worker_failure);
        let mut state = progress.unwrap_or_else(|| states.borrow().clone());
        state.phase = match &result {
            Ok(_) => TransferPhase::Ready,
            Err(FileError::Cancelled) => TransferPhase::Cancelled,
            Err(_) => TransferPhase::Failed,
        };
        state.error = result.as_ref().err().map(ToString::to_string);
        states.send_replace(state);
        let _ = reply.send(result);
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

#[cfg(test)]
mod recovery_tests;
#[cfg(test)]
mod use_tests;
