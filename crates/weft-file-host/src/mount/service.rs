use super::{Inner, MountHost, NativeSession, OperationLane, process, refresh, snapshot};
use crate::{Error, Result};
use futures::{FutureExt, future::BoxFuture};
use std::{
    fs::{File, OpenOptions},
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    sync::Arc,
    time::Instant,
};
use tracing::instrument::WithSubscriber;
use weft_mount_bridge::{self as wire, MountFuture, MountService};
use weft_mount_catalog as catalog;
use weft_storage::{DatabaseBackend, DatabaseCategory, DatabaseError};

enum NativeOperation {
    ReadOnly(&'static str),
    Other(&'static str),
}

impl From<&'static str> for NativeOperation {
    fn from(name: &'static str) -> Self {
        Self::Other(name)
    }
}

fn retry_catalog_acquire(op: &'static str, started: Instant, error: Error) -> Error {
    if matches!(
        &error,
        Error::Catalog(catalog::CatalogError::Database(cause))
            if DatabaseError::from(cause.as_ref().clone()).category() == DatabaseCategory::PoolTimeout
    ) {
        super::database_failure("native", op, "native_work", started.elapsed(), &error);
        Error::Capacity
    } else {
        error
    }
}

fn page_catalog_error(
    started: Instant,
    first_observation: bool,
    error: catalog::DirectoryPageError,
) -> Error {
    const SQLITE_BUSY: i32 = 5;
    if first_observation && let catalog::DirectoryPageError::BeginImmediate(cause) = &error {
        let diagnostic = DatabaseError::from(cause.clone());
        if diagnostic.category() == DatabaseCategory::Query
            && diagnostic.code().is_some_and(|code| {
                code.backend() == DatabaseBackend::Sqlite
                    && code.value().parse::<i32>() == Ok(SQLITE_BUSY)
            })
        {
            let error = catalog::CatalogError::from(error).into();
            super::database_failure("native", "page", "native_work", started.elapsed(), &error);
            return Error::Capacity;
        }
    }
    catalog::CatalogError::from(error).into()
}

fn observe_result<T>(
    op: &'static str,
    read_only: bool,
    started: Instant,
    result: Result<T>,
) -> Result<T> {
    let result = result.map_err(|error| {
        if read_only {
            retry_catalog_acquire(op, started, error)
        } else {
            error
        }
    });
    if let Err(error) = &result {
        if matches!(
            error,
            Error::Cache(weft_file_cache::CacheError::Busy)
                | Error::Writeback(weft_writeback::Error::Capacity | weft_writeback::Error::Busy)
                | Error::Publisher(weft_mount_publisher::Error::Capacity)
                | Error::Catalog(
                    catalog::CatalogError::Capacity
                        | catalog::CatalogError::Item(weft_storage::items::ItemError::Capacity)
                )
        ) {
            super::resource_failure(op, error, 0, 0);
        }
        super::database_failure("native", op, "native_work", started.elapsed(), error);
    }
    result
}

fn call<T, F>(
    inner: Arc<Inner>,
    session: Option<wire::MountSession>,
    operation: impl Into<NativeOperation>,
    work: F,
) -> MountFuture<'static, T>
where
    T: Send + 'static,
    F: FnOnce(Arc<Inner>) -> BoxFuture<'static, Result<T>> + Send + 'static,
{
    let (op, read_only) = match operation.into() {
        NativeOperation::ReadOnly(name) => (name, true),
        NativeOperation::Other(name) => (name, false),
    };
    async move {
        inner
            .owned(session, move |inner| {
                async move {
                    // Start inside the owned worker, before snapshot/CAS gates.
                    let started = Instant::now();
                    // `owned` retains fatal errors only after this future returns.
                    observe_result(op, read_only, started, work(inner).await)
                }
                .boxed()
            })
            .await
            .map_err(snapshot::error)
    }
    .boxed()
}

fn call_cancellable<T, F>(
    inner: Arc<Inner>,
    session: Option<wire::MountSession>,
    lane: OperationLane,
    operation: impl Into<NativeOperation>,
    work: F,
) -> MountFuture<'static, T>
where
    T: Send + 'static,
    F: FnOnce(Arc<Inner>, weft_core::CancellationToken) -> BoxFuture<'static, Result<T>>
        + Send
        + 'static,
{
    let (op, read_only) = match operation.into() {
        NativeOperation::ReadOnly(name) => (name, true),
        NativeOperation::Other(name) => (name, false),
    };
    async move {
        inner
            .owned_cancellable(session, lane, move |inner, cancel| {
                async move {
                    let started = Instant::now();
                    observe_result(op, read_only, started, work(inner, cancel).await)
                }
                .boxed()
            })
            .await
            .map_err(snapshot::error)
    }
    .boxed()
}

fn call_cleanup<T, F>(
    inner: Arc<Inner>,
    session: wire::MountSession,
    op: &'static str,
    work: F,
) -> MountFuture<'static, T>
where
    T: Send + 'static,
    F: FnOnce(Arc<Inner>) -> BoxFuture<'static, Result<T>> + Send + 'static,
{
    async move {
        inner
            .owned_cleanup(session, move |inner| {
                async move {
                    let started = Instant::now();
                    observe_result(op, false, started, work(inner).await)
                }
                .boxed()
            })
            .await
            .map_err(snapshot::error)
    }
    .boxed()
}

impl MountHost {
    /// Attach after the caller's OS mount command and mount-table check succeed.
    /// Reuse the ready native process registered by Bootstrap and the strict
    /// Attach path, returning the same public native session in MountInfo.
    pub async fn attach_mounted(&self, path: PathBuf) -> Result<wire::MountInfo> {
        self.inner
            .owned(None, move |inner| {
                async move {
                    let request = {
                        let admission = inner.admission.lock().expect("mount admission");
                        if admission.closing {
                            return Err(Error::Closed);
                        }
                        let native = admission.session.as_ref().ok_or(Error::Conflict)?;
                        if !native.ready || native.drained || native.detaching {
                            return Err(Error::Conflict);
                        }
                        wire::AttachRequest {
                            mount_id: native.session.mount_id.clone(),
                            path: path
                                .into_os_string()
                                .into_string()
                                .map_err(|_| Error::Invalid("UTF-8 mount path required"))?,
                            process: native.process.clone(),
                        }
                    };
                    inner.attach(request).await
                }
                .boxed()
            })
            .await
    }
}

impl Inner {
    async fn directory_dots(
        &self,
        target: &wire::ItemRequest,
        barrier: &impl snapshot::SnapshotBarrier,
    ) -> Result<wire::DirectoryDots> {
        let observed = self.native_attributes(target).await?;
        let current = self.directory_snapshot(observed, barrier)?;
        let parent = if current.entry.occurrence_id == catalog::OccurrenceId::ROOT.0 {
            current.clone()
        } else {
            // The catalog reads the native incarnation at this physical parent
            // occurrence. Its public FileId may also name other generations.
            let parent = self
                .catalog
                .attributes(
                    &self.options.catalog.mount_id,
                    catalog::OccurrenceId(current.entry.parent),
                )
                .await?;
            self.directory_snapshot(parent, barrier)?
        };
        let dots = wire::DirectoryDots { current, parent };
        if !dots.has_exact_parent() {
            return Err(Error::Stale);
        }
        Ok(dots)
    }

    async fn info(&self, session: wire::MountSession) -> Result<wire::MountInfo> {
        let root = self.root_snapshot(false).await?;
        let path = self.root.clone();
        let statistics = tokio::task::spawn_blocking(move || process::statistics(&path)).await??;
        Ok(wire::MountInfo {
            session,
            root,
            volume_uuid: self.options.catalog.mount_id.clone(),
            volume_name: self.options.volume_name.clone(),
            statistics,
        })
    }

    async fn root_snapshot(&self, native_delivery: bool) -> Result<wire::Snapshot> {
        if native_delivery {
            let admission = self.admission.lock().expect("mount admission");
            if admission
                .session
                .as_ref()
                .is_none_or(|native| native.drained)
            {
                return Err(Error::Stale);
            }
        }
        let order = self.snapshots.read().await;
        let observed = self
            .catalog
            .attributes(&self.options.catalog.mount_id, catalog::OccurrenceId::ROOT)
            .await?;
        let root = observed.entry.clone();
        let mut snapshot = self.directory_snapshot(observed, &order)?;
        {
            let mut pin = self.root_pin.lock().expect("session root");
            if pin.is_none() {
                *pin = Some(self.active.retain(root.clone())?);
            }
        }
        if native_delivery {
            snapshot.retain_id = Some(self.retain_item(root)?);
        }
        Ok(snapshot)
    }

    async fn bootstrap(
        self: Arc<Self>,
        request: wire::BootstrapRequest,
    ) -> Result<wire::MountInfo> {
        if request.mount_id != self.options.catalog.mount_id {
            return Err(Error::Conflict);
        }
        let _lifecycle = self.lifecycle.lock().await;
        let existing = {
            let admission = self.admission.lock().expect("mount admission");
            match &admission.session {
                Some(native) if native.process == request.process && !native.drained => {
                    Some(native.session.clone())
                }
                Some(_) => return Err(Error::Conflict),
                None => None,
            }
        };
        if let Some(session) = existing {
            return self.info(session).await;
        }
        let identity = request.process.clone();
        let watcher =
            tokio::task::spawn_blocking(move || process::ProcessWatch::register(&identity))
                .await??;
        let session = wire::MountSession {
            mount_id: request.mount_id,
            session_id: uuid::Uuid::now_v7().to_string(),
        };
        {
            let mut admission = self.admission.lock().expect("mount admission");
            if admission.closing {
                return Err(Error::Closed);
            }
            admission.session = Some(NativeSession {
                session: session.clone(),
                process: request.process,
                ready: false,
                attached: None,
                path: None,
                drained: false,
                detaching: false,
            });
        }
        let inner = self.clone();
        let observed = session.clone();
        self.supervisor.spawn(async move {
            tokio::select! {
                biased;
                _ = inner.process_stop.cancelled() => {},
                result = watcher.wait_exited() => {
                    match result {
                        Ok(()) => {
                            let lost = {
                                let mut admission = inner.admission.lock().expect("mount admission");
                                if let Some(native) = admission.session.as_mut().filter(|native| native.session == observed) {
                                    let lost = !native.detaching || inner.callbacks.pending();
                                    native.drained = true;
                                    // Hold the same admission gate used by Begin so no
                                    // callback can enter after all pending senders fail.
                                    inner.callbacks.process_exited(&observed);
                                    lost
                                } else { false }
                            };
                            if lost { inner.fail(weft_mount_publisher::Error::ReplyLost.into()); }
                            inner.native_changed.notify_waiters();
                        }
                        Err(error) => inner.fail(error),
                    }
                }
            }
        });
        self.info(session).await
    }

    async fn attach(self: Arc<Self>, request: wire::AttachRequest) -> Result<wire::MountInfo> {
        if request.mount_id != self.options.catalog.mount_id {
            return Err(Error::Conflict);
        }
        let _lifecycle = self.lifecycle.lock().await;
        if self
            .preparing_unmount
            .lock()
            .expect("prepare unmount")
            .is_some()
        {
            return Err(Error::Closed);
        }
        let path = PathBuf::from(request.path);
        let (session, attached) = {
            let gate = self.admission.lock().expect("mount admission");
            let native = gate.session.as_ref().ok_or(Error::Conflict)?;
            if native.process != request.process || !native.ready || native.drained {
                return Err(Error::Conflict);
            }
            if native.path.as_ref().is_some_and(|old| old != &path) {
                return Err(Error::Conflict);
            }
            (native.session.clone(), native.attached.is_some())
        };
        if !attached {
            let mount_path = path.clone();
            let filesystem_type = self.options.filesystem_type.clone();
            tokio::task::spawn_blocking(move || {
                process::verify_mount(&mount_path, &filesystem_type)
            })
            .await??;
            // No catalog/snapshot/admission mutex is held over actual mounted I/O.
            let mounted = self.publisher.attach(path.clone())?.wait().await?;
            {
                let mut gate = self.admission.lock().expect("mount admission");
                let native = gate.session.as_mut().ok_or(Error::Conflict)?;
                if native.session != session || native.drained {
                    return Err(Error::Conflict);
                }
                native.attached = Some(mounted);
                native.path = Some(path);
            }
            self.wake.notify_one();
        }
        self.info(session).await
    }

    async fn empty_file(&self) -> Result<weft_storage::items::ItemFile> {
        let root = self.root.clone();
        let files = self.files.clone();
        tokio::task::spawn_blocking(move || {
            let source = root.join(format!("empty-{}", uuid::Uuid::now_v7()));
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&source)?;
            let result = file
                .sync_all()
                .map_err(Error::from)
                .and_then(|()| files.import_file(&source).map_err(Error::from));
            drop(file);
            let cleanup = std::fs::remove_file(&source)
                .and_then(|()| File::open(&root)?.sync_all())
                .map_err(Error::from);
            let manifest = Error::combine(result, cleanup)?;
            Ok(weft_storage::items::ItemFile {
                hash: manifest.hash,
                size: manifest.size,
                media_type: "application/octet-stream".into(),
            })
        })
        .await?
    }

    async fn checked(&self, target: &wire::ItemRequest) -> Result<catalog::Entry> {
        Ok(self.native_attributes(target).await?.entry)
    }
}

impl MountService for MountHost {
    fn get_root(&self, mount_id: String) -> MountFuture<'_, wire::Snapshot> {
        call(self.inner.clone(), None, "get_root", |inner| {
            async move {
                if mount_id != inner.options.catalog.mount_id {
                    return Err(Error::Conflict);
                }
                inner.root_snapshot(true).await
            }
            .boxed()
        })
    }

    fn bootstrap(&self, request: wire::BootstrapRequest) -> MountFuture<'_, wire::MountInfo> {
        call(self.inner.clone(), None, "bootstrap", |inner| {
            inner.bootstrap(request).boxed()
        })
    }

    fn native_ready(&self, session: wire::MountSession) -> MountFuture<'_, ()> {
        call(self.inner.clone(), Some(session), "native_ready", |inner| {
            async move {
                inner
                    .admission
                    .lock()
                    .expect("mount admission")
                    .session
                    .as_mut()
                    .ok_or(Error::Conflict)?
                    .ready = true;
                Ok(())
            }
            .boxed()
        })
    }

    fn attach(&self, request: wire::AttachRequest) -> MountFuture<'_, wire::MountInfo> {
        call(self.inner.clone(), None, "attach", |inner| {
            inner.attach(request).boxed()
        })
    }

    fn detach(&self, session: wire::MountSession) -> MountFuture<'_, ()> {
        let inner = self.inner.clone();
        async move {
            {
                let mut admission = inner.admission.lock().expect("mount admission");
                let native = admission
                    .session
                    .as_mut()
                    .ok_or(Error::Stale)
                    .map_err(snapshot::error)?;
                if native.session != session {
                    return Err(snapshot::error(Error::Stale));
                }
                // This endpoint is called only after actual native handler/reply
                // quiescence. A transport close never calls it implicitly.
                native.detaching = true;
            }
            inner.native_changed.notify_waiters();
            inner.begin_close().await.map_err(snapshot::error)
        }
        .boxed()
    }

    fn disconnect(&self, session: wire::MountSession) -> MountFuture<'_, ()> {
        async move {
            self.inner
                .check_session(&session, false)
                .map_err(snapshot::error)?;
            self.inner.fail(Error::Disconnected);
            Err(snapshot::error(Error::Disconnected))
        }
        .boxed()
    }

    fn synchronize(&self, session: wire::MountSession) -> MountFuture<'_, ()> {
        call(self.inner.clone(), Some(session), "synchronize", |inner| {
            async move {
                let file_use = inner.acquire_writeback_use().await?;
                let _order = inner.snapshots.write().await;
                // Inspection is queued behind every accepted `weft-writeback` durable mutation.
                inner
                    .writeback
                    .list(String::new(), 1, file_use.clone())?
                    .wait()
                    .await?;
                Ok(())
            }
            .boxed()
        })
    }

    fn statistics(&self, session: wire::MountSession) -> MountFuture<'_, wire::VolumeStatistics> {
        call(self.inner.clone(), Some(session), "statistics", |inner| {
            async move {
                let root = inner.root.clone();
                tokio::task::spawn_blocking(move || process::statistics(&root)).await?
            }
            .boxed()
        })
    }

    fn watch_live_directories(
        &self,
        request: wire::WatchLiveDirectoriesRequest,
    ) -> MountFuture<'_, wire::LiveDirectoryChanges> {
        call_cancellable(
            self.inner.clone(),
            Some(request.session),
            OperationLane::Metadata,
            "watch_live_directories",
            move |inner, cancel| {
                async move {
                    let mut changes = inner.directory_changes.subscribe();
                    if changes.borrow_and_update().revision == request.after {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return Err(Error::Cancelled),
                            _ = inner.scheduler_stop.cancelled() => return Err(Error::Closed),
                            _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                            _ = changes.changed() => {}
                        }
                    }
                    let observed = changes.borrow().clone();
                    Ok(observed.since(request.after, &inner))
                }
                .boxed()
            },
        )
    }

    fn lookup(&self, request: wire::LookupRequest) -> MountFuture<'_, wire::Snapshot> {
        let op = "lookup";
        call_cancellable(
            self.inner.clone(),
            Some(request.target.session.clone()),
            OperationLane::Metadata,
            op,
            move |inner, cancel| {
                async move {
                    let started = Instant::now();
                    let retry = |error| retry_catalog_acquire(op, started, error);
                    let inner = inner.as_ref();
                    let request = &request;
                    let stale_guard = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(Error::Cancelled),
                        result = inner.authorize_directory(&request.target) => match result {
                            Err(Error::Catalog(catalog::CatalogError::StaleDirectory)) => true,
                            result => {
                                result.map_err(retry)?;
                                false
                            }
                        },
                    };
                    let snapshot = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(Error::Cancelled),
                        result = inner.read_snapshot(None, |order, file_use| {
                            let cancel = cancel.clone();
                            async move {
                                let staged = inner
                                    .live_publications
                                    .staged_lookup(&request.target, &request.name);
                                let observed = if let Some(staged) = staged {
                                    let parent = inner
                                        .native_attributes(&request.target)
                                        .await
                                        .map_err(retry)?;
                                    if parent.entry.kind != catalog::EntryKind::Directory
                                        || !inner.holds_native(&request.target, &parent.entry)
                                    {
                                        return Err(Error::Stale);
                                    }
                                    staged
                                } else {
                                    inner
                                        .catalog
                                        .lookup_native(
                                            &inner.options.catalog.mount_id,
                                            Inner::native_occurrence(&request.target)?,
                                            request.target.native_incarnation,
                                            &request.name,
                                            |entry| {
                                                inner.admit_native(&request.target, entry)?;
                                                Ok(entry.kind == catalog::EntryKind::Directory
                                                    && inner.holds_native(&request.target, entry))
                                            },
                                        )
                                        .await
                                        .map_err(|error| retry(error.into()))?
                                };
                                let entry = observed.entry.clone();
                                let Some(mut snapshot) = inner
                                    .try_read_snapshot(observed, &order, file_use.as_ref())
                                    .await?
                                else {
                                    return Ok(None);
                                };
                                if cancel.is_cancelled() {
                                    return Err(Error::Cancelled);
                                }
                                snapshot.retain_id = Some(inner.retain_item(entry)?);
                                Ok(Some(snapshot))
                            }
                        }) => result?,
                    };
                    // A refresh of another recovery item can obsolete the directory
                    // revision while this selected file is still recoverable.
                    if stale_guard {
                        let guarded = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(Error::Cancelled),
                            result = inner.authorize_guarded_lookup(&snapshot) => result,
                        };
                        if let Err(error) = guarded {
                            let target = wire::ItemRequest {
                                session: request.target.session.clone(),
                                item: snapshot.entry.identity(),
                                native_incarnation: snapshot.native_incarnation,
                            };
                            let retain_id = snapshot.retain_id.ok_or(Error::Conflict)?;
                            // Retry this read only once reclaim has settled the retain.
                            return Error::combine(
                                Err(error),
                                inner.reclaim(wire::ReclaimRequest { target, retain_id }),
                            )
                            .map_err(retry);
                        }
                    }
                    Ok(snapshot)
                }
                .boxed()
            },
        )
    }

    fn get(&self, request: wire::ItemRequest) -> MountFuture<'_, wire::Snapshot> {
        call_cancellable(
            self.inner.clone(),
            Some(request.session.clone()),
            OperationLane::Metadata,
            NativeOperation::ReadOnly("get"),
            |inner, cancel| {
                async move {
                    let inner = inner.as_ref();
                    let request = &request;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(Error::Cancelled),
                        result = inner.read_snapshot(Some(request), |order, file_use| async move {
                            let observed = inner.native_attributes(request).await?;
                            inner
                                .try_read_snapshot(observed, &order, file_use.as_ref())
                                .await
                        }) => result,
                    }
                }
                .boxed()
            },
        )
    }

    fn page(&self, request: wire::PageRequest) -> MountFuture<'_, wire::DirectoryPage> {
        let op = "page";
        call_cancellable(
            self.inner.clone(),
            Some(request.target.session.clone()),
            OperationLane::Metadata,
            op,
            move |inner, cancel| {
                async move {
                    let started = Instant::now();
                    let retry = |error| retry_catalog_acquire(op, started, error);
                    let limit = request
                        .child_limit()
                        .ok_or(Error::Invalid("directory page limit"))?;
                    let inner = inner.as_ref();
                    let request = &request;
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return Err(Error::Cancelled),
                        result = inner.authorize_directory(&request.target) => {
                            result.map_err(retry)?;
                        }
                    }
                    // Page observations leave FSItem retains and the caller's
                    // existing directory lease untouched.
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(Error::Cancelled),
                        result = inner.read_snapshot(None, |order, file_use| async move {
                            let directory = Inner::native_occurrence(&request.target)?;
                            let mount = &inner.options.catalog.mount_id;
                            let mut wake_publisher = false;
                            let (observed, through, has_more, dots) = if inner
                                .catalog
                                .is_live_derived_directory(mount, directory)
                            {
                                let lease = inner.page_lease(request)?;
                                let (page, dots) = inner
                                    .catalog
                                    .live_directory_page(
                                        mount,
                                        catalog::NativePageRequest {
                                            directory,
                                            native_incarnation: request.target.native_incarnation,
                                            after: &request.through,
                                            limit,
                                            has_lease: lease.is_some(),
                                        },
                                        lease.as_deref(),
                                        request.include_dots,
                                        catalog::FileId(request.target.item.file_id),
                                    )
                                    .await?;
                                let dots = dots
                                    .map(|(current, parent)| -> Result<_> {
                                        Ok(wire::DirectoryDots {
                                            current: inner.directory_snapshot(current, &order)?,
                                            parent: inner.directory_snapshot(parent, &order)?,
                                        })
                                    })
                                    .transpose()?;
                                (page.entries, page.through, page.has_more, dots)
                            } else if let Some(page) =
                                inner.materialized_page(request, limit).await?
                            {
                                (page.entries, page.through, page.has_more, None)
                            } else {
                                let generation = inner
                                    .directory_page_target(request)
                                    .await
                                    .inspect_err(|e| {
                                        super::resource_failure("host_page_target", e, 0, 0);
                                    })?;
                                let ordinary = generation.as_deref().is_none_or(str::is_empty);
                                wake_publisher = ordinary;
                                let page = inner
                                    .catalog
                                    .page_for_mount(
                                        &inner.options.catalog.mount_id,
                                        catalog::OccurrenceId(request.target.item.occurrence_id),
                                        &request.through,
                                        limit,
                                        generation.as_deref(),
                                    )
                                    .await
                                    // A second observation under CAS use follows an
                                    // already committed page. Preserve its failures.
                                    .map_err(|error| {
                                        page_catalog_error(started, ordinary && file_use.is_none(), error)
                                    })
                                    .inspect_err(|e| {
                                        super::resource_failure("host_page_catalog", e, 0, 0)
                                    })?;
                                let dots = if request.include_dots {
                                    Some(
                                        inner
                                            .directory_dots(&request.target, &order)
                                            .await
                                            .inspect_err(|e| {
                                                super::resource_failure("host_page_dots", e, 0, 0)
                                            })?,
                                    )
                                } else {
                                    None
                                };
                                // Enumeration observes these exact identities without retaining FSItems.
                                let requested: Vec<_> = page
                                    .entries
                                    .into_iter()
                                    .map(|entry| (entry.occurrence_id, entry.native_incarnation))
                                    .collect();
                                let observed = inner
                                    .catalog
                                    .attributes_native_page(
                                        &inner.options.catalog.mount_id,
                                        &requested,
                                    )
                                    .await
                                    .inspect_err(|e| {
                                        super::resource_failure(
                                            "host_page_attributes",
                                            &Error::Catalog(e.clone()),
                                            requested.len(),
                                            0,
                                        )
                                    })?;
                                (observed, page.through, page.has_more, dots)
                            };
                            let count = observed.len();
                            let mut entries = Vec::with_capacity(observed.len());
                            for snapshot in observed {
                                let Some(snapshot) = inner
                                    .try_read_snapshot(snapshot, &order, file_use.as_ref())
                                    .await
                                    .inspect_err(|e| {
                                        super::resource_failure("host_page_convert", e, count, 0)
                                    })?
                                else {
                                    return Ok(None);
                                };
                                entries.push(request.child_snapshot(snapshot));
                            }
                            if wake_publisher {
                                inner.wake.notify_one();
                            }
                            Ok(Some(wire::DirectoryPage {
                                entries,
                                through,
                                has_more,
                                dots,
                            }))
                        }) => result.map_err(retry),
                    }
                }
                .boxed()
            },
        )
    }

    fn begin_directory(
        &self,
        request: wire::BeginDirectoryRequest,
    ) -> MountFuture<'_, wire::DirectoryLease> {
        call(
            self.inner.clone(),
            Some(request.target.session.clone()),
            NativeOperation::ReadOnly("begin_directory"),
            move |inner| {
                async move {
                    inner.begin_directory(request).await.inspect_err(|e| {
                        let leases = inner
                            .directory_leases
                            .lock()
                            .expect("directory leases")
                            .len();
                        super::resource_failure(
                            "host_begin_directory",
                            e,
                            leases,
                            inner.active.stats().leases,
                        );
                    })
                }
                .boxed()
            },
        )
    }
    fn end_directory(&self, request: wire::EndDirectoryRequest) -> MountFuture<'_, ()> {
        async move { self.inner.end_directory(request).map_err(snapshot::error) }.boxed()
    }

    fn readlink(&self, request: wire::ItemRequest) -> MountFuture<'_, String> {
        call_cancellable(
            self.inner.clone(),
            Some(request.session.clone()),
            OperationLane::Metadata,
            NativeOperation::ReadOnly("readlink"),
            |inner, cancel| {
                async move {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(Error::Cancelled),
                        result = inner.checked(&request) => result?
                            .link_target
                            .ok_or(Error::Invalid("not a symbolic link")),
                    }
                }
                .boxed()
            },
        )
    }

    fn set_attributes(
        &self,
        request: wire::SetAttributesRequest,
    ) -> MountFuture<'_, wire::Snapshot> {
        let op = "set_attributes";
        call(
            self.inner.clone(),
            Some(request.target.session.clone()),
            op,
            move |inner| {
                async move {
                    let started = Instant::now();
                    let retry = |error| retry_catalog_acquire(op, started, error);
                    let file_use = inner.acquire_writeback_use().await?;
                    let order = inner.snapshots.write().await;
                    inner.checked(&request.target).await.map_err(retry)?;
                    let size = request.update.size;
                    if let Some(size) = size {
                        inner
                            .resize(
                                &request.target,
                                request.operation_id.clone(),
                                size,
                                &file_use,
                                retry,
                            )
                            .await?;
                    }
                    let result = inner
                        .catalog
                        .set_attributes(&catalog::SetAttributes {
                            operation_id: request.operation_id,
                            mount_id: inner.options.catalog.mount_id.clone(),
                            occurrence_id: catalog::OccurrenceId(request.target.item.occurrence_id),
                            native_incarnation: request.target.native_incarnation,
                            update: snapshot::update(request.update),
                        })
                        .await
                        .map_err(|error| match size {
                            // The catalog only checks out a connection at begin().
                            // A prior resize may already have changed the file.
                            None => retry(error.into()),
                            Some(_) => error.into(),
                        });
                    if matches!(result, Err(Error::Capacity)) {
                        return Err(Error::Capacity);
                    }
                    Error::combine(result, refresh(&inner.owner).await)?;
                    // An idempotent metadata receipt can be old. Never attach a fresh
                    // native sequence to that old snapshot; query the current transaction.
                    inner
                        .snapshot_at(
                            request.target.item.occurrence_id,
                            request.target.native_incarnation,
                            &order,
                            &file_use,
                        )
                        .await
                }
                .boxed()
            },
        )
    }

    fn get_xattr(&self, request: wire::XattrRequest) -> MountFuture<'_, Vec<u8>> {
        call_cancellable(
            self.inner.clone(),
            Some(request.target.session.clone()),
            OperationLane::Metadata,
            NativeOperation::ReadOnly("get_xattr"),
            |inner, cancel| {
                async move {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(Error::Cancelled),
                        result = inner.catalog.get_xattr_native_admitted(
                            &inner.options.catalog.mount_id,
                            Inner::native_occurrence(&request.target)?,
                            request.target.native_incarnation,
                            &request.name,
                            |entry| inner.admit_native(&request.target, entry),
                        ) => Ok(result?),
                    }
                }
                .boxed()
            },
        )
    }

    fn list_xattrs(&self, request: wire::ItemRequest) -> MountFuture<'_, Vec<String>> {
        call_cancellable(
            self.inner.clone(),
            Some(request.session.clone()),
            OperationLane::Metadata,
            NativeOperation::ReadOnly("list_xattrs"),
            |inner, cancel| {
                async move {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(Error::Cancelled),
                        result = inner.catalog.list_xattrs_native_admitted(
                            &inner.options.catalog.mount_id,
                            Inner::native_occurrence(&request)?,
                            request.native_incarnation,
                            |entry| inner.admit_native(&request, entry),
                        ) => Ok(result?),
                    }
                }
                .boxed()
            },
        )
    }

    fn set_xattr(&self, request: wire::SetXattrRequest) -> MountFuture<'_, wire::Snapshot> {
        let op = "set_xattr";
        call(
            self.inner.clone(),
            Some(request.target.session.clone()),
            op,
            move |inner| {
                async move {
                    let started = Instant::now();
                    let retry = |error| retry_catalog_acquire(op, started, error);
                    let file_use = inner.acquire_writeback_use().await?;
                    let order = inner.snapshots.write().await;
                    inner.checked(&request.target).await.map_err(retry)?;
                    let result = inner
                        .catalog
                        .set_xattr(&catalog::SetXattr {
                            operation_id: request.operation_id,
                            mount_id: inner.options.catalog.mount_id.clone(),
                            occurrence_id: catalog::OccurrenceId(request.target.item.occurrence_id),
                            native_incarnation: request.target.native_incarnation,
                            name: request.name,
                            value: request.value,
                            policy: match request.policy {
                                wire::XattrPolicy::Upsert => catalog::XattrPolicy::Upsert,
                                wire::XattrPolicy::Create => catalog::XattrPolicy::Create,
                                wire::XattrPolicy::Replace => catalog::XattrPolicy::Replace,
                                wire::XattrPolicy::Delete => catalog::XattrPolicy::Delete,
                            },
                        })
                        .await
                        // The only checkout in the catalog mutation is begin().
                        // Never classify refresh or snapshot errors after a commit as busy.
                        .map_err(|error| retry(error.into()));
                    if matches!(result, Err(Error::Capacity)) {
                        return Err(Error::Capacity);
                    }
                    Error::combine(result, refresh(&inner.owner).await)?;
                    inner
                        .snapshot_at(
                            request.target.item.occurrence_id,
                            request.target.native_incarnation,
                            &order,
                            &file_use,
                        )
                        .await
                }
                .boxed()
            },
        )
    }

    fn open(&self, request: wire::OpenRequest) -> MountFuture<'_, wire::OpenedHandle> {
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        call(
            self.inner.clone(),
            Some(request.target.session.clone()),
            "open",
            move |inner| {
                async move { inner.open_handle(request).await }
                    .with_subscriber(dispatch)
                    .boxed()
            },
        )
    }
    fn read(&self, request: wire::ReadRequest) -> MountFuture<'_, wire::ReadResult> {
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let submitted = Instant::now();
        call_cancellable(
            self.inner.clone(),
            Some(request.handle.session.clone()),
            OperationLane::Read,
            "read",
            move |inner, cancel| {
                async move { inner.read_handle(request, cancel, submitted).await }
                    .with_subscriber(dispatch)
                    .boxed()
            },
        )
    }
    fn write(&self, request: wire::WriteRequest) -> MountFuture<'_, wire::WriteResult> {
        call(
            self.inner.clone(),
            Some(request.handle.session.clone()),
            "write",
            |inner| async move { inner.write_handle(request).await }.boxed(),
        )
    }
    fn truncate(&self, request: wire::TruncateRequest) -> MountFuture<'_, wire::Snapshot> {
        call(
            self.inner.clone(),
            Some(request.handle.session.clone()),
            "truncate",
            |inner| async move { inner.truncate_handle(request).await }.boxed(),
        )
    }
    fn flush(&self, request: wire::HandleRequest) -> MountFuture<'_, wire::Snapshot> {
        call(
            self.inner.clone(),
            Some(request.session.clone()),
            "flush",
            |inner| async move { inner.flush_handle(request).await }.boxed(),
        )
    }
    fn close(&self, request: wire::HandleRequest) -> MountFuture<'_, ()> {
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        call_cleanup(
            self.inner.clone(),
            request.session.clone(),
            "close",
            move |inner| {
                async move { inner.close_handle(request).await }
                    .with_subscriber(dispatch)
                    .boxed()
            },
        )
    }

    fn reclaim(&self, request: wire::ReclaimRequest) -> MountFuture<'_, ()> {
        async move { self.inner.reclaim(request).map_err(snapshot::error) }.boxed()
    }

    fn create(&self, request: wire::CreateRequest) -> MountFuture<'_, wire::MutationResult> {
        call(
            self.inner.clone(),
            Some(request.session),
            "create",
            move |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let order = inner.snapshots.write().await;
                    if request.attributes.size.is_some_and(|size| size != 0) {
                        return Err(Error::Invalid("creation requires empty bytes"));
                    }
                    let kind = snapshot::kind(&request.kind);
                    let file = if kind == catalog::EntryKind::File {
                        Some(inner.empty_file().await?)
                    } else {
                        None
                    };
                    let result = inner
                        .catalog
                        .create(
                            &inner.store,
                            &catalog::CreateEntry {
                                operation_id: request.operation_id,
                                mount_id: inner.options.catalog.mount_id.clone(),
                                parent: catalog::OccurrenceId(request.parent),
                                name: request.name,
                                kind,
                                file,
                                attributes: snapshot::update(request.attributes),
                            },
                        )
                        .await
                        .map_err(Error::from);
                    let receipt = Error::combine(result, refresh(&inner.owner).await)?;
                    inner
                        .mutation(receipt.entry, request.parent, None, None, &order, &file_use)
                        .await
                }
                .boxed()
            },
        )
    }

    fn rename(&self, request: wire::RenameRequest) -> MountFuture<'_, wire::MutationResult> {
        call(
            self.inner.clone(),
            Some(request.session),
            "rename",
            move |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let order = inner.snapshots.write().await;
                    let old = inner
                        .catalog
                        .get(
                            &inner.options.catalog.mount_id,
                            catalog::OccurrenceId(request.source.occurrence_id),
                        )
                        .await?;
                    let over = match request.replace.as_ref() {
                        Some(stamp) => {
                            let entry = inner
                                .catalog
                                .get(
                                    &inner.options.catalog.mount_id,
                                    catalog::OccurrenceId(stamp.occurrence_id),
                                )
                                .await?;
                            Some((entry.occurrence_id.0, entry.native_incarnation))
                        }
                        None => None,
                    };
                    let destination = request.destination_parent;
                    let result = inner
                        .catalog
                        .rename(
                            &inner.store,
                            &catalog::RenameEntry {
                                operation_id: request.operation_id,
                                mount_id: inner.options.catalog.mount_id.clone(),
                                source: snapshot::stamp(request.source),
                                destination_parent: catalog::OccurrenceId(destination),
                                name: request.name,
                                replace: request.replace.map(snapshot::stamp),
                            },
                        )
                        .await
                        .map_err(Error::from);
                    let receipt = Error::combine(result, refresh(&inner.owner).await)?;
                    inner
                        .mutation(
                            receipt.entry,
                            old.parent.0,
                            Some(destination),
                            over,
                            &order,
                            &file_use,
                        )
                        .await
                }
                .boxed()
            },
        )
    }

    fn remove(&self, request: wire::RemoveRequest) -> MountFuture<'_, wire::MutationResult> {
        call(
            self.inner.clone(),
            Some(request.session.clone()),
            "remove",
            move |inner| {
                async move {
                    let file_use = inner.acquire_writeback_use().await?;
                    let order = inner.snapshots.write().await;
                    let mount = &inner.options.catalog.mount_id;
                    let expected = snapshot::stamp(request.expected);
                    if let Some(selection) =
                        inner.catalog.selected_derived_file(mount, expected).await?
                    {
                        let namespace = inner
                            .options
                            .derived_namespace
                            .as_ref()
                            .ok_or(catalog::CatalogError::PermissionDenied)?;
                        // Pin the selected incarnation before publication can replace it. A NAS
                        // command must never hold up unrelated local snapshots or CAS writers.
                        let mut reply = inner
                            .mutation(
                                selection.entry.clone(),
                                selection.entry.parent.0,
                                None,
                                None,
                                &order,
                                &file_use,
                            )
                            .await?;
                        drop(order);
                        drop(file_use);
                        let removal = async {
                            let command = namespace
                                .remove_file(&request.operation_id, &selection)
                                .await?;
                            let _order = inner.snapshots.write().await;
                            inner
                                .catalog
                                .record_live_unlink(
                                    mount,
                                    &request.operation_id,
                                    &selection,
                                    command,
                                )
                                .await
                        }
                        .await;
                        if let Err(error) = removal {
                            let target = wire::ItemRequest {
                                session: request.session,
                                item: reply.item.entry.identity(),
                                native_incarnation: reply.item.native_incarnation,
                            };
                            let retain_id = reply.item.retain_id.ok_or(Error::Conflict)?;
                            return Error::combine(
                                Err(error.into()),
                                inner.reclaim(wire::ReclaimRequest { target, retain_id }),
                            );
                        }
                        reply.item.entry.present = false;
                        return Ok(reply);
                    }
                    let result = inner
                        .catalog
                        .unlink(
                            &inner.store,
                            &catalog::UnlinkEntry {
                                operation_id: request.operation_id,
                                mount_id: mount.clone(),
                                expected,
                            },
                        )
                        .await
                        .map_err(Error::from);
                    let receipt = Error::combine(result, refresh(&inner.owner).await)?;
                    let parent = receipt.entry.parent.0;
                    inner
                        .mutation(receipt.entry, parent, None, None, &order, &file_use)
                        .await
                }
                .boxed()
            },
        )
    }

    fn capture_callback(
        &self,
        request: wire::CaptureCallbackRequest,
    ) -> MountFuture<'_, Option<wire::CallbackTicket>> {
        async move { self.inner.capture(request).map_err(snapshot::error) }.boxed()
    }
    fn callback_ticket(
        &self,
        request: wire::CallbackTicketRequest,
    ) -> MountFuture<'_, wire::CallbackTicket> {
        async move { self.inner.ticket(request).map_err(snapshot::error) }.boxed()
    }
    fn begin_callback(
        &self,
        request: wire::BeginCallbackRequest,
    ) -> MountFuture<'_, wire::CallbackDelivery> {
        async move {
            self.inner
                .begin_callback(request)
                .await
                .map_err(snapshot::error)
        }
        .boxed()
    }
    fn complete_callback(&self, request: wire::CompleteCallbackRequest) -> MountFuture<'_, ()> {
        async move {
            self.inner
                .complete_callback(request)
                .await
                .map_err(snapshot::error)
        }
        .boxed()
    }
}

#[cfg(test)]
#[tokio::test]
async fn db_failure_page_busy_requires_the_initial_writer_reservation() {
    use catalog::{CatalogError, CatalogStore, DirectoryPageError};
    use weft_storage::Store;

    let directory = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}/page.sqlite", directory.path().display());
    let owner = Store::open(&url).await.unwrap();
    let platform = Store::open_existing(&url).await.unwrap();
    let writer = CatalogStore::new(&owner).begin().await.unwrap();
    let Err(CatalogError::Database(cause)) = CatalogStore::new(&platform).begin().await else {
        panic!("an ordinary catalog writer must retain its database failure");
    };
    writer.rollback().await.unwrap();
    platform.close().await.unwrap();
    owner.close().await.unwrap();
    let diagnostic = DatabaseError::from(cause.as_ref().clone());
    assert_eq!(diagnostic.category(), DatabaseCategory::Query);
    let code = diagnostic.code().unwrap();
    assert_eq!(code.backend(), DatabaseBackend::Sqlite);
    assert_eq!(code.value(), "5");

    // Reuse the real driver cause to isolate the phase check. A commit
    // failure reaches the service through the ordinary Catalog variant.
    let started = Instant::now();
    let direct = CatalogError::Database(cause.clone());
    let begin = DirectoryPageError::BeginImmediate(cause.as_ref().clone());
    for error in [
        page_catalog_error(started, false, begin),
        page_catalog_error(started, true, direct.clone().into()),
        retry_catalog_acquire("set_xattr", started, direct.clone().into()),
    ] {
        let Error::Catalog(CatalogError::Database(retained)) = error else {
            panic!("only the first page reservation may return capacity");
        };
        assert_eq!(DatabaseError::from(retained.as_ref().clone()), diagnostic);
    }
    let rollback = CatalogError::Rollback {
        primary: Box::new(direct),
        rollback: cause,
    };
    assert!(matches!(
        page_catalog_error(started, true, rollback.into()),
        Error::Catalog(CatalogError::Rollback { .. })
    ));
}
