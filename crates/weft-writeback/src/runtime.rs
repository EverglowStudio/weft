use crate::{
    DirtyPin, Error, Limits, MutationReceipt, OpenWrite, Phase, Progress, Result, Snapshot, Source,
    disk::Disk,
    journal::Journal,
    pins::Pins,
    types::{MAX_WRITE_BYTES, Mutation, QUEUE_CAPACITY, decode, uuid},
    worker::{Worker, blocking},
};
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::sync::{mpsc, oneshot, watch};
use weft_core::task::Owned;
use weft_core::{
    CancellationToken,
    files::{FileStore, FileUse},
};
use weft_mount_catalog::FileReceipt;
use weft_storage::Store;

#[derive(Clone)]
pub struct Writeback {
    inner: Arc<Inner>,
}
struct Inner {
    admission: Mutex<Option<mpsc::Sender<Job>>>,
    done: Owned<Result<()>>,
}

#[derive(Clone, Copy)]
enum Kind {
    Normal,
    Inspect,
    Recover,
}
type Work = Box<dyn for<'a> FnOnce(&'a Worker, Result<()>) -> BoxFuture<'a, Result<()>> + Send>;
struct Job {
    kind: Kind,
    run: Work,
    // Same acquired fd as the outer operation. Keep last so rejected work
    // drops before its strong reference; Task observers never own this guard.
    file_use: Arc<FileUse>,
}

/// A dropped observer never cancels an accepted write/close. Explicit tokens
/// cancel hydration/sealing at safe boundaries; durable redo is always drained.
pub struct Task<T> {
    receive: oneshot::Receiver<Result<T>>,
    progress: watch::Receiver<Progress>,
}

impl<T> Task<T> {
    pub async fn wait(self) -> Result<T> {
        self.receive.await.map_err(|_| Error::WorkerLost)?
    }
    pub fn progress(&self) -> watch::Receiver<Progress> {
        self.progress.clone()
    }
}

/// A fixed canonical object, independent of later namespace lookup/replace.
/// Clone shares its retirement pin. Closing seals this session; reads keep
/// seeing that same work file until the handle/runtime is explicitly released.
#[derive(Clone)]
pub struct WriteHandle {
    runtime: Writeback,
    request: OpenWrite,
    _pin: Arc<DirtyPin>,
}

impl Writeback {
    /// The host explicitly creates `weft-writeback`/`weft-mount-catalog` tables before open. This method
    /// rejects non-SQLite before touching disk; it never installs schema.
    /// Initialization/recovery is owned even when the awaiting caller drops.
    /// Supply a use acquired from `files` outside admission/SQL locks, on the
    /// caller's blocking file path or through ManagedFiles::acquire_use.
    /// It protects only initialization. Later Tasks require an Arc from their
    /// enclosing operation; cloning that Arc neither opens nor relocks the fd.
    pub async fn open(
        store: Arc<Store>,
        files: FileStore,
        root: PathBuf,
        limits: Limits,
        file_use: Arc<FileUse>,
    ) -> Result<Self> {
        Self::open_owned(
            store,
            files,
            root,
            limits,
            file_use,
            #[cfg(test)]
            crate::fault::Faults::default(),
        )
        .await
    }

    // Private initialization fault controls are per open/owned disk. Production
    // and contracts otherwise use the same admission and recovery path.
    pub(crate) async fn open_owned(
        store: Arc<Store>,
        files: FileStore,
        root: PathBuf,
        limits: Limits,
        file_use: Arc<FileUse>,
        #[cfg(test)] sync_faults: crate::fault::Faults,
    ) -> Result<Self> {
        tokio::spawn(async move {
            // The original owned initializer retains the guard on observer drop
            // and every error path, through recovery and all blocking joins.
            let _file_use = file_use;
            limits.validate()?;
            crate::schema::local_backend(store.connection())?;
            crate::validate_schema(store.connection()).await?;
            weft_mount_catalog::CatalogStore::open(&store).await?;
            let node = store.identity().await?;
            let disk_node = node.clone();
            let (disk, has_payloads) = blocking(move || {
                let disk = Disk::open(
                    &root,
                    &disk_node,
                    #[cfg(test)]
                    sync_faults,
                )?;
                let has_payloads = disk.has_payloads()?;
                Ok((Arc::new(disk), has_payloads))
            })
            .await?;
            let journal =
                Journal::open(store, disk.root_id.clone(), node, limits, has_payloads).await?;
            let worker = Worker {
                journal,
                disk,
                files,
                pins: Pins::default(),
            };
            worker.recover().await?;
            let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
            let task = tokio::spawn(run(worker, receiver));
            let done = Owned::observe(async move { task.await? }, || Err(Error::WorkerLost));
            Ok(Self {
                inner: Arc::new(Inner {
                    admission: Mutex::new(Some(sender)),
                    done,
                }),
            })
        })
        .await?
    }

    fn submit<T: Send + 'static, F>(
        &self,
        kind: Kind,
        file_use: Arc<FileUse>,
        work: F,
    ) -> Result<Task<T>>
    where
        F: for<'a> FnOnce(&'a Worker, watch::Sender<Progress>) -> BoxFuture<'a, Result<T>>
            + Send
            + 'static,
    {
        let (send, receive) = oneshot::channel();
        let (progress, observation) = watch::channel(Progress::Queued);
        let job = Job {
            file_use,
            kind,
            run: Box::new(move |worker, admitted| {
                async move {
                    let result = match admitted {
                        Ok(()) => work(worker, progress.clone()).await,
                        Err(error) => Err(error),
                    };
                    if result.is_ok() {
                        progress.send_replace(Progress::Complete);
                    }
                    let status = result.as_ref().map(|_| ()).map_err(Clone::clone);
                    let _ = send.send(result);
                    status
                }
                .boxed()
            }),
        };
        // Admission + close are serialized only for a nonblocking try_send.
        // This lock is never held over SQL, disk I/O, callbacks, or await.
        let gate = self
            .inner
            .admission
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        gate.as_ref()
            .ok_or(Error::Closed)?
            .try_send(job)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Capacity,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })?;
        Ok(Task {
            receive,
            progress: observation,
        })
    }

    /// Every Task consumes a required Arc of this runtime's CAS use.
    /// Acquire once outside admission/SQL locks for the enclosing operation;
    /// retain that Arc through outer cleanup and pass a clone to each Job.
    /// Rejection drops only that reference; acceptance moves it to the worker.
    pub fn open_write(
        &self,
        request: OpenWrite,
        source: Source,
        stop: CancellationToken,
        file_use: Arc<FileUse>,
    ) -> Result<Task<WriteHandle>> {
        request.validate()?;
        let runtime = self.clone();
        self.submit(Kind::Normal, file_use, move |worker, progress| {
            async move {
                worker.open(&request, source, &stop, &progress).await?;
                let pin = worker.pins.acquire(&request.session_id)?;
                Ok(WriteHandle {
                    runtime,
                    request,
                    _pin: pin,
                })
            }
            .boxed()
        })
    }

    pub fn snapshot(&self, session_id: String, file_use: Arc<FileUse>) -> Result<Task<Snapshot>> {
        uuid(&session_id)?;
        self.submit(Kind::Inspect, file_use, move |worker, _| {
            async move { worker.journal.snapshot(&session_id).await }.boxed()
        })
    }

    /// Reattach to an already hydrated local session without reopening its
    /// remote base. Recovery of accepted edits does not require NAS access.
    /// Initializing sessions still need open_write with the original Source.
    pub fn resume(&self, session_id: String, file_use: Arc<FileUse>) -> Result<Task<WriteHandle>> {
        uuid(&session_id)?;
        let runtime = self.clone();
        self.submit(Kind::Normal, file_use, move |worker, _| {
            async move {
                let snapshot = worker.journal.snapshot(&session_id).await?;
                if matches!(
                    snapshot.phase,
                    Phase::Initializing | Phase::Applying | Phase::Retiring
                ) {
                    return Err(Error::RecoveryRequired);
                }
                let pin = worker.pins.acquire(&session_id)?;
                Ok(WriteHandle {
                    runtime,
                    request: snapshot.request,
                    _pin: pin,
                })
            }
            .boxed()
        })
    }

    pub fn list(
        &self,
        after: String,
        limit: u32,
        file_use: Arc<FileUse>,
    ) -> Result<Task<Vec<Snapshot>>> {
        self.submit(Kind::Inspect, file_use, move |worker, _| {
            async move { worker.journal.list(&after, limit).await }.boxed()
        })
    }

    /// Reconcile durable bytes and catalog receipts before retrying an unknown
    /// outcome. Recovery does not silently retry publication or contact a NAS.
    pub fn recover(&self, file_use: Arc<FileUse>) -> Result<Task<()>> {
        self.submit(Kind::Recover, file_use, move |worker, _| {
            async move { worker.recover().await }.boxed()
        })
    }

    /// Query after recovery. Pending returns RecoveryRequired; an aborted
    /// Preparing operation returns Cancelled; no row returns None.
    pub fn mutation_receipt(
        &self,
        session_id: String,
        operation_id: String,
        file_use: Arc<FileUse>,
    ) -> Result<Task<Option<MutationReceipt>>> {
        uuid(&session_id)?;
        uuid(&operation_id)?;
        self.submit(Kind::Inspect, file_use, move |worker, _| {
            async move {
                match worker
                    .journal
                    .operation(
                        worker.journal.store.connection(),
                        &session_id,
                        &operation_id,
                    )
                    .await?
                {
                    None => Ok(None),
                    Some(row) => match row.state.as_str() {
                        "applied" => {
                            Ok(Some(decode(row.receipt.as_deref().ok_or(Error::Schema)?)?))
                        }
                        "aborted" => Err(Error::Cancelled),
                        "preparing" | "ready" => Err(Error::RecoveryRequired),
                        _ => Err(Error::Schema),
                    },
                }
            }
            .boxed()
        })
    }

    pub fn pin(&self, session_id: String, file_use: Arc<FileUse>) -> Result<Task<Arc<DirtyPin>>> {
        uuid(&session_id)?;
        self.submit(Kind::Normal, file_use, move |worker, _| {
            async move {
                if worker.journal.snapshot(&session_id).await?.phase == Phase::Retiring {
                    return Err(Error::Closed);
                }
                worker.pins.acquire(&session_id)
            }
            .boxed()
        })
    }

    /// Removes only fsynced Applied redo payloads. It preserves the dirty work
    /// file, pending-sync facts and all per-session idempotency receipts.
    pub fn checkpoint(&self, session_id: String, file_use: Arc<FileUse>) -> Result<Task<()>> {
        uuid(&session_id)?;
        self.submit(Kind::Normal, file_use, move |worker, _| {
            async move { worker.checkpoint(&session_id).await }.boxed()
        })
    }

    pub fn acknowledge(
        &self,
        session_id: String,
        receipt: FileReceipt,
        file_use: Arc<FileUse>,
    ) -> Result<Task<()>> {
        uuid(&session_id)?;
        self.submit(Kind::Normal, file_use, move |worker, _| {
            async move { worker.journal.acknowledge(&session_id, &receipt).await }.boxed()
        })
    }

    /// Ends the session's idempotency window after actual sync ACK and zero
    /// pins. Never reuse a retired session UUID. CAS objects are not removed.
    pub fn retire(&self, session_id: String, file_use: Arc<FileUse>) -> Result<Task<()>> {
        uuid(&session_id)?;
        self.submit(Kind::Normal, file_use, move |worker, _| {
            async move { worker.retire(&session_id).await }.boxed()
        })
    }

    pub fn begin_close(&self) {
        self.inner
            .admission
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
    }

    #[cfg(test)]
    pub(crate) fn inject(
        &self,
        fault: crate::fault::Fault,
        file_use: Arc<FileUse>,
    ) -> Result<Task<()>> {
        self.submit(Kind::Inspect, file_use, move |worker, _| {
            async move {
                worker.journal.faults.arm(fault);
                Ok(())
            }
            .boxed()
        })
    }

    /// Stops admission, drains accepted work and releases the root lock. It
    /// does not seal all sessions or claim a remote ACK. Repeated/cancelled
    /// close observers share the same completion and retained worker error.
    pub async fn close(&self) -> Result<()> {
        self.begin_close();
        self.inner.done.clone().await
    }
}

impl WriteHandle {
    pub fn request(&self) -> &OpenWrite {
        &self.request
    }

    pub fn write_at(
        &self,
        operation_id: String,
        offset: u64,
        bytes: Bytes,
        stop: CancellationToken,
        file_use: Arc<FileUse>,
    ) -> Result<Task<MutationReceipt>> {
        uuid(&operation_id)?;
        if bytes.len() > MAX_WRITE_BYTES || offset > i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        // A tiny Bytes slice may retain an arbitrarily large caller allocation.
        // Queue ownership retains only the bounded payload admitted here.
        let bytes = Bytes::copy_from_slice(&bytes);
        let id = self.request.session_id.clone();
        self.runtime
            .submit(Kind::Normal, file_use, move |worker, _| {
                async move {
                    let mutation = Mutation::Write {
                        offset,
                        bytes: bytes.len() as u32,
                        hash: blake3::hash(&bytes).to_hex().to_string(),
                    };
                    worker
                        .mutate(&id, &operation_id, mutation, Some(bytes), &stop)
                        .await
                }
                .boxed()
            })
    }

    pub fn truncate(
        &self,
        operation_id: String,
        size: u64,
        stop: CancellationToken,
        file_use: Arc<FileUse>,
    ) -> Result<Task<MutationReceipt>> {
        uuid(&operation_id)?;
        if size > i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        let id = self.request.session_id.clone();
        self.runtime
            .submit(Kind::Normal, file_use, move |worker, _| {
                async move {
                    worker
                        .mutate(&id, &operation_id, Mutation::Truncate { size }, None, &stop)
                        .await
                }
                .boxed()
            })
    }

    pub fn read_at(
        &self,
        start: u64,
        length: usize,
        file_use: Arc<FileUse>,
    ) -> Result<Task<Bytes>> {
        if length > MAX_WRITE_BYTES {
            return Err(Error::Capacity);
        }
        let id = self.request.session_id.clone();
        self.runtime
            .submit(Kind::Normal, file_use, move |worker, _| {
                async move { worker.read(&id, start, length).await }.boxed()
            })
    }

    /// Seals once, publishes the same canonical object through `weft-storage`/`weft-mount-catalog` and
    /// leaves a durable unacknowledged sync fact. A namespace replacement never
    /// retargets this handle. Retry with this exact close UUID after recovery.
    pub fn close(
        &self,
        operation_id: String,
        stop: CancellationToken,
        file_use: Arc<FileUse>,
    ) -> Result<Task<FileReceipt>> {
        uuid(&operation_id)?;
        let id = self.request.session_id.clone();
        self.runtime
            .submit(Kind::Normal, file_use, move |worker, progress| {
                async move { worker.seal(&id, &operation_id, &stop, &progress).await }.boxed()
            })
    }
}

async fn run(worker: Worker, mut receiver: mpsc::Receiver<Job>) -> Result<()> {
    let mut poisoned = false;
    let mut failure = None;
    while let Some(Job {
        kind,
        run,
        file_use,
    }) = receiver.recv().await
    {
        let allowed = if poisoned && matches!(kind, Kind::Normal) {
            Err(Error::RecoveryRequired)
        } else {
            Ok(())
        };
        let result = run(&worker, allowed).await;
        if result.is_ok() && matches!(kind, Kind::Recover) {
            poisoned = false;
        }
        if let Err(error) = result
            && fatal(&error)
        {
            poisoned = true;
            if failure.is_none() {
                failure = Some(error);
            }
        }
        // Work includes SQL, SourceClose, blocking joins and the reply. Retain
        // exclusion through poison/first-error bookkeeping as well.
        drop(file_use);
    }
    // Each successful mutation already synced its bytes. Drop releases only
    // runtime resources; it cannot erase recoverable dirty/pending state.
    failure.map_or(Ok(()), Err)
}

fn fatal(error: &Error) -> bool {
    if let Error::Cache(cache) = error
        && (cache.remote_file_missing()
            || cache.remote_file_denied()
            || cache.remote_unavailable()
            || cache.peer_identity_failure().is_some())
    {
        return false;
    }
    !matches!(
        error,
        Error::Cancelled
            | Error::Capacity
            | Error::Invalid(_)
            | Error::NotFound
            | Error::Conflict
            | Error::Busy
            | Error::Closed
            | Error::Catalog(weft_mount_catalog::CatalogError::Conflict)
    )
}

#[cfg(test)]
#[path = "runtime/admission_contracts.rs"]
mod admission_contracts;
