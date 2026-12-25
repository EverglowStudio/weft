mod observation;
#[cfg(all(test, target_os = "macos"))]
mod tests;

use super::{Inner, MAX_HANDLES, refresh, snapshot};
use crate::{Error, Result};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Instant,
};
use weft_core::{
    CancellationToken,
    files::{CHUNK_SIZE, FileError, FileUse, Manifest},
};
use weft_file_cache::{CacheError, CacheReader, Priority};
use weft_mount_bridge as wire;
use weft_mount_catalog::{OccurrenceId, OpenFile};
use weft_writeback::{OpenWrite, Source, WriteHandle};

const MAX_CONCURRENT_REQUEST_BLOCKS: usize = 2;

#[derive(Clone, Copy, Debug)]
struct BlockSpan {
    offset: u64,
    end: u64,
    dest: usize,
    len: usize,
}

#[derive(Clone)]
enum Resource {
    Read(Arc<CacheReader>),
    Write(WriteHandle),
}

pub(super) struct PendingOpen {
    request: wire::OpenRequest,
    done: tokio::sync::watch::Sender<bool>,
}

struct PendingOpenGuard<'a> {
    inner: &'a Inner,
    handle_id: String,
}

impl Drop for PendingOpenGuard<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self
            .inner
            .pending_opens
            .lock()
            .expect("pending opens")
            .remove(&self.handle_id)
        {
            entry.done.send_replace(true);
        }
    }
}

pub(super) struct Handle {
    pub(super) request: wire::OpenRequest,
    opened: wire::OpenedHandle,
    is_writer: bool,
    observation: observation::Reader,
    close_lock: tokio::sync::Mutex<()>,
    resource: Mutex<Option<Resource>>,
    lease: Mutex<Option<OpenFile>>,
    closed: Mutex<Option<Result<()>>>,
}

impl Handle {
    fn resource(&self) -> Result<Resource> {
        self.resource
            .lock()
            .expect("handle resource")
            .clone()
            .ok_or(Error::Closed)
    }
    fn is_closing_or_closed(&self) -> bool {
        self.resource.lock().expect("handle resource").is_none()
            || self.closed.lock().expect("handle close").is_some()
    }
    fn writer(&self) -> Option<WriteHandle> {
        match self.resource.lock().expect("handle resource").as_ref() {
            Some(Resource::Write(writer)) => Some(writer.clone()),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(super) fn test_reader(&self) -> Option<Arc<CacheReader>> {
        match self.resource.lock().expect("handle resource").as_ref() {
            Some(Resource::Read(reader)) => Some(reader.clone()),
            _ => None,
        }
    }
}

// Reads can prepare a handle concurrently. Check the exact idempotency key and
// both bounds again under the registry mutex immediately before installing it.
fn admit_handle(
    handles: &mut std::collections::BTreeMap<String, Arc<Handle>>,
    pending_count: usize,
    request: &wire::OpenRequest,
) -> Result<Option<wire::OpenedHandle>> {
    if let Some(handle) = handles.get(&request.handle_id) {
        if &handle.request != request {
            return Err(Error::Conflict);
        }
        return Ok(Some(handle.opened.clone()));
    }
    let open = handles
        .values()
        .filter(|handle| handle.closed.lock().expect("handle close").is_none())
        .count();
    let active = open.saturating_add(pending_count);
    if active >= MAX_HANDLES {
        return Err(super::capacity("host_open_handles", active, MAX_HANDLES));
    }
    if handles.len() - open >= MAX_HANDLES {
        let key = handles
            .iter()
            .filter(|(_, handle)| handle.closed.lock().expect("handle close").is_some())
            .min_by_key(|(_, handle)| handle.opened.snapshot.sequence)
            .map(|(key, _)| key.clone())
            .ok_or_else(|| {
                super::capacity("host_handle_replays", handles.len() - open, MAX_HANDLES)
            })?;
        handles.remove(&key);
    }
    Ok(None)
}

impl Inner {
    pub(super) fn handle(&self, request: &wire::HandleRequest) -> Result<Arc<Handle>> {
        let handle = self
            .handles
            .lock()
            .expect("mount handles")
            .get(&request.handle_id)
            .cloned()
            .ok_or(Error::Conflict)?;
        if handle.request.target.session != request.session {
            return Err(Error::Conflict);
        }
        Ok(handle)
    }

    pub(super) fn writer_for(&self, file_id: u64, native_incarnation: u64) -> Option<WriteHandle> {
        self.handles
            .lock()
            .expect("mount handles")
            .values()
            .filter(|handle| {
                handle.request.target.item.file_id == file_id
                    && handle.request.target.native_incarnation == native_incarnation
            })
            .find_map(|handle| handle.writer())
    }

    pub(super) async fn reader(&self, file: weft_storage::items::ItemFile) -> Result<CacheReader> {
        let files = self.files.clone();
        let cache = self.cache.clone();
        let remote = self.options.remote.clone();
        let result = tokio::task::spawn_blocking(move || match files.open_reader(&file.hash) {
            Ok(reader) => {
                if reader.manifest().size != file.size {
                    return Err(Error::Conflict);
                }
                Ok(cache.open_local(reader)?)
            }
            Err(FileError::Io(error))
                if error.kind() == std::io::ErrorKind::NotFound && remote.is_some() =>
            {
                Ok(cache.open_remote(
                    Manifest {
                        hash: file.hash,
                        size: file.size,
                    },
                    remote.expect("explicit remote"),
                    60,
                )?)
            }
            Err(FileError::Busy) => {
                let error = Error::Writeback(weft_writeback::Error::Busy);
                super::resource_failure("reader_cas_lock", &error, 0, 0);
                Err(error)
            }
            Err(error) => Err(error.into()),
        })
        .await?;
        if let Err(Error::Files(error)) = &result
            && let weft_core::managed_files::ManagedFileError::File(cause) = error.as_ref()
        {
            let (category, raw_os_error) = match cause {
                FileError::Io(cause) => ("io", cause.raw_os_error()),
                FileError::Integrity(_) => ("integrity", None),
                FileError::Invalid(_) => ("invalid", None),
                FileError::Cancelled => ("cancelled", None),
                FileError::Busy => ("busy", None),
                _ => ("other", None),
            };
            tracing::warn!(target: "weft::mount_resource", source = "reader_open", category, raw_os_error);
        }
        result
    }

    pub(super) fn held_handle_occurrences(&self) -> Vec<OccurrenceId> {
        self.handles
            .lock()
            .expect("mount handles")
            .values()
            .filter(|handle| handle.lease.lock().expect("handle lease").is_some())
            .map(|handle| OccurrenceId(handle.request.target.item.occurrence_id))
            .collect()
    }

    pub(super) async fn open_handle(
        &self,
        request: wire::OpenRequest,
    ) -> Result<wire::OpenedHandle> {
        let started = Instant::now();
        let read = request.mode == wire::OpenMode::Read;
        let result = self.open_registered_handle(request).await;
        if read && tracing::enabled!(target: "weft::mount_read", tracing::Level::INFO) {
            let reader = result.as_ref().ok().and_then(|opened| {
                self.handles
                    .lock()
                    .expect("mount handles")
                    .get(&opened.handle_id)
                    .map(|handle| handle.observation.id)
            });
            observation::opened(reader, started, result.as_ref().err());
        }
        result
    }

    async fn open_registered_handle(
        &self,
        request: wire::OpenRequest,
    ) -> Result<wire::OpenedHandle> {
        snapshot::uuid(&request.handle_id)?;
        // Register this UUID in `pending_opens` under lock order `handles -> pending_opens`
        // so a racing `Close` or duplicate `Open` for the same UUID fences against it.
        let _pending = loop {
            let mut wait = {
                let mut handles = self.handles.lock().expect("mount handles");
                let mut pending = self.pending_opens.lock().expect("pending opens");
                if let Some(opened) = admit_handle(&mut handles, pending.len(), &request)? {
                    return Ok(opened);
                }
                if let Some(in_flight) = pending.get(&request.handle_id) {
                    if in_flight.request != request {
                        return Err(Error::Conflict);
                    }
                    in_flight.done.subscribe()
                } else {
                    let (done, _) = tokio::sync::watch::channel(false);
                    pending.insert(
                        request.handle_id.clone(),
                        PendingOpen {
                            request: request.clone(),
                            done,
                        },
                    );
                    break PendingOpenGuard {
                        inner: self,
                        handle_id: request.handle_id.clone(),
                    };
                }
            };
            let _ = wait.wait_for(|done| *done).await;
        };
        if request.mode == wire::OpenMode::Read
            && let Some(key) = self
                .catalog
                .derived_access_key(
                    &self.options.catalog.mount_id,
                    weft_mount_catalog::FileId(request.target.item.file_id),
                )
                .await?
        {
            let value = self.native_attributes(&request.target).await?;
            let file = value
                .entry
                .file
                .as_ref()
                .ok_or(weft_mount_catalog::CatalogError::NotFile)?;
            let namespace = self
                .options
                .derived_namespace
                .as_ref()
                .ok_or(weft_mount_catalog::CatalogError::PermissionDenied)?;
            // The authority may be remote. The snapshot below revalidates the
            // retained incarnation after admission, outside the network wait.
            namespace
                .authorize_open(&self.options.catalog.space, &key, file)
                .await?;
        }
        match request.mode {
            wire::OpenMode::Read => {
                let request = &request;
                self.read_snapshot(Some(&request.target), |barrier, file_use| async move {
                    self.open_handle_in_snapshot(request, &barrier, file_use.as_ref())
                        .await
                })
                .await
            }
            wire::OpenMode::Write => {
                let file_use = self.acquire_writeback_use().await?;
                let barrier = self.snapshots.write().await;
                Ok(self
                    .open_handle_in_snapshot(&request, &barrier, Some(&file_use))
                    .await?
                    .expect("writeback use supplied"))
            }
        }
    }

    async fn open_handle_in_snapshot(
        &self,
        request: &wire::OpenRequest,
        barrier: &impl snapshot::SnapshotBarrier,
        file_use: Option<&Arc<FileUse>>,
    ) -> Result<Option<wire::OpenedHandle>> {
        {
            let mut handles = self.handles.lock().expect("mount handles");
            let pending = self.pending_opens.lock().expect("pending opens");
            if let Some(opened) =
                admit_handle(&mut handles, pending.len().saturating_sub(1), request)?
            {
                return Ok(Some(opened));
            }
        }
        let value = self.native_attributes(&request.target).await?;
        if request.mode == wire::OpenMode::Write {
            self.current_entry(&request.target).await?;
        }
        // native_attributes proved a real retain for this exact incarnation.
        // Its original temporary occurrence may already be a tombstone.
        let entry = value.entry.clone();
        let Some(snapshot) = self.try_read_snapshot(value, barrier, file_use).await? else {
            return Ok(None);
        };
        let lease = self.active.retain(entry)?.open_retained_file()?;
        let resource = match request.mode {
            wire::OpenMode::Read => match self.writer_for(
                request.target.item.file_id,
                request.target.native_incarnation,
            ) {
                Some(writer) => Resource::Write(writer),
                None => Resource::Read(Arc::new(self.reader(lease.file().clone()).await?)),
            },
            wire::OpenMode::Write => {
                if let Some(writer) = self.writer_for(
                    request.target.item.file_id,
                    request.target.native_incarnation,
                ) {
                    Resource::Write(writer)
                } else {
                    let source = self.reader(lease.file().clone()).await?;
                    let opened = self
                        .writeback
                        .open_write(
                            OpenWrite {
                                session_id: request.handle_id.clone(),
                                space: self.options.catalog.space.clone(),
                                canonical_item_id: lease.entry().canonical_item_id.clone(),
                                initial_file: lease.file().clone(),
                            },
                            Source::cached(source),
                            CancellationToken::new(),
                            file_use
                                .expect("write handles acquire writeback use")
                                .clone(),
                        )?
                        .wait()
                        .await;
                    let opened =
                        Error::combine(opened.map_err(Error::from), refresh(&self.owner).await)?;
                    Resource::Write(opened)
                }
            }
        };
        let opened = wire::OpenedHandle {
            immutable_reader: matches!(resource, Resource::Read(_)),
            handle_id: request.handle_id.clone(),
            snapshot,
        };
        let mut handles = self.handles.lock().expect("mount handles");
        let mut pending = self.pending_opens.lock().expect("pending opens");
        if let Some(existing) =
            admit_handle(&mut handles, pending.len().saturating_sub(1), request)?
        {
            return Ok(Some(existing));
        }
        let is_writer = matches!(resource, Resource::Write(_));
        handles.insert(
            request.handle_id.clone(),
            Arc::new(Handle {
                request: request.clone(),
                opened: opened.clone(),
                is_writer,
                observation: observation::Reader::new(is_writer),
                close_lock: tokio::sync::Mutex::new(()),
                resource: Mutex::new(Some(resource)),
                lease: Mutex::new(Some(lease)),
                closed: Mutex::new(None),
            }),
        );
        if let Some(entry) = pending.remove(&request.handle_id) {
            entry.done.send_replace(true);
        }
        Ok(Some(opened))
    }

    /// A read-mode handle can share a writer. Inspect the resource, not the
    /// requested mode, then bind the answer to the exact handle under the gate.
    /// Close also needs the gate and handle when acquiring CAS use fails.
    async fn ordered_handle<G, F: Future<Output = G>>(
        &self,
        request: &wire::HandleRequest,
        lock: impl Fn() -> F,
    ) -> (G, Option<Arc<Handle>>, Result<Option<Arc<FileUse>>>) {
        let find = || {
            self.handles
                .lock()
                .expect("mount handles")
                .get(&request.handle_id)
                .cloned()
        };
        let needs_use = |handle: Option<&Arc<Handle>>| {
            handle.is_some_and(|handle| {
                handle.request.target.session == request.session && handle.writer().is_some()
            })
        };
        let mut file_use = if needs_use(find().as_ref()) {
            self.acquire_writeback_use().await.map(Some)
        } else {
            Ok(None)
        };
        let mut order = lock().await;
        let mut handle = find();
        if matches!(file_use, Ok(None)) && needs_use(handle.as_ref()) {
            drop(order);
            file_use = self.acquire_writeback_use().await.map(Some);
            order = lock().await;
            handle = find();
        }
        (order, handle, file_use)
    }

    pub(super) fn map_reader_error(
        &self,
        handle: &Handle,
        error: weft_file_cache::CacheError,
    ) -> Error {
        // A racing per-handle close drains only that handle's CacheReader while
        // the mount cache remains open; treat it as handle-local, never fatal.
        if matches!(error, weft_file_cache::CacheError::Closed)
            && handle.is_closing_or_closed()
            && !self.cache.snapshot().closing
        {
            return Error::Closed;
        }
        Error::from(error)
    }

    pub(super) async fn read_handle(
        &self,
        request: wire::ReadRequest,
        cancel: CancellationToken,
        submitted: Instant,
    ) -> Result<wire::ReadResult> {
        let started = Instant::now();
        let handle = if request.length as usize > wire::MAX_BLOCK_BYTES {
            Err(Error::Invalid("read bound"))
        } else if cancel.is_cancelled() {
            Err(Error::Cache(weft_file_cache::CacheError::Cancelled))
        } else {
            self.handle(&request.handle)
        }
        .inspect_err(|error| observation::rejected(submitted, error))?;
        let read = handle.observation.begin();
        let result = self.read_opened(&request, &handle, read, cancel).await;
        handle
            .observation
            .delivered(read, &request, submitted, started, &result);
        result
    }

    async fn read_opened(
        &self,
        request: &wire::ReadRequest,
        handle: &Handle,
        read: u64,
        cancel: CancellationToken,
    ) -> Result<wire::ReadResult> {
        if !handle.is_writer {
            // Pure read-only handles return their immutable opening snapshot
            // without taking the volume snapshot lock.
            let Resource::Read(reader) = handle.resource()? else {
                return Err(Error::Closed);
            };
            let size = reader.manifest().size;
            let start = request.offset.min(size);
            let end = start.saturating_add(u64::from(request.length)).min(size);
            let data = self
                .read_cached_range(&reader, handle, read, start, end, &cancel)
                .await?;
            // An old FD must never publish old file size under a newer sequence.
            return Ok(wire::ReadResult {
                data,
                snapshot: handle.opened.snapshot.clone(),
            });
        }
        let (order, handle, file_use) = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Error::Cache(weft_file_cache::CacheError::Cancelled));
            }
            acquired = self.ordered_handle(&request.handle, || self.snapshots.read()) => acquired,
        };
        let file_use = file_use?;
        let handle = handle
            .filter(|handle| handle.request.target.session == request.handle.session)
            .ok_or(Error::Conflict)?;
        match handle.resource()? {
            Resource::Read(_) => Err(Error::Closed),
            Resource::Write(writer) => {
                let file_use = file_use.expect("active writer acquired writeback use");
                let snapshot_task = self
                    .writeback
                    .snapshot(writer.request().session_id.clone(), file_use.clone())?;
                let status = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return Err(Error::Cache(weft_file_cache::CacheError::Cancelled));
                    }
                    result = snapshot_task.wait() => result?,
                };
                let start = request.offset.min(status.size);
                let length = u64::from(request.length).min(status.size - start) as usize;
                let read_task = writer.read_at(start, length, file_use.clone())?;
                let data = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return Err(Error::Cache(weft_file_cache::CacheError::Cancelled));
                    }
                    result = read_task.wait() => result?.to_vec(),
                };
                let snapshot = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => {
                        return Err(Error::Cache(weft_file_cache::CacheError::Cancelled));
                    }
                    result = self.snapshot_at(
                        handle.request.target.item.occurrence_id,
                        handle.request.target.native_incarnation,
                        &order,
                        &file_use,
                    ) => result?,
                };
                Ok(wire::ReadResult { data, snapshot })
            }
        }
    }

    async fn read_cached_range(
        &self,
        reader: &CacheReader,
        handle: &Handle,
        read: u64,
        start: u64,
        end: u64,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let chunk_size = CHUNK_SIZE as u64;
        let first_len = (end - start).min(chunk_size - (start % chunk_size));
        let first_end = start + first_len;

        // Zero-overhead fast path when the read lies within a single cache block.
        if first_end == end {
            if cancel.is_cancelled() {
                return Err(Error::Cache(CacheError::Cancelled));
            }
            let task = reader
                .read_at(start, end, Priority::Foreground, cancel.clone())
                .map_err(|error| self.map_reader_error(handle, error))?;
            let (result, report) = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    tracing::info!(
                        target: "weft::mount_read",
                        event = "mount.read.cancel",
                        reader = handle.observation.id,
                        read,
                        active = reader.active_requests(),
                    );
                    return Err(Error::Cache(CacheError::Cancelled));
                }
                result = task.wait_observed() => result,
            };
            let result = result.map_err(|error| self.map_reader_error(handle, error));
            handle
                .observation
                .block(read, start, report, result.as_ref().err());
            let buffer = result?;
            let expected = (end - start) as usize;
            if buffer.is_empty() {
                return Err(Error::Invalid("reader made no progress"));
            }
            if buffer.len() != expected {
                return Err(Error::Invalid("reader returned short block"));
            }
            let data = buffer.as_slice().to_vec();
            drop(buffer);
            return Ok(data);
        }

        // Cross-block read: pre-allocate the destination slice and issue up to
        // MAX_CONCURRENT_REQUEST_BLOCKS cache requests concurrently, copying and
        // immediately dropping each ReadBuffer as soon as it completes so its
        // resident reservation is released for any waiting sibling block.
        let total_len = usize::try_from(end - start).map_err(|_| Error::Invalid("read bound"))?;
        let mut data = vec![0u8; total_len];
        let mut pending = VecDeque::new();
        let mut at = start;
        while at < end {
            let len = (end - at).min(chunk_size - (at % chunk_size));
            let block_end = at + len;
            pending.push_back(BlockSpan {
                offset: at,
                end: block_end,
                dest: (at - start) as usize,
                len: len as usize,
            });
            at = block_end;
        }

        let mut concurrency = MAX_CONCURRENT_REQUEST_BLOCKS;
        let mut in_flight = FuturesUnordered::new();
        let mut deferred_busy = Vec::new();
        let mut made_progress = false;

        while !pending.is_empty() || !in_flight.is_empty() || !deferred_busy.is_empty() {
            if in_flight.is_empty() && !deferred_busy.is_empty() {
                if made_progress {
                    made_progress = false;
                    for (span, _, _) in deferred_busy.drain(..).rev() {
                        pending.push_front(span);
                    }
                } else {
                    let (span, report, error) = deferred_busy.remove(0);
                    let error = self.map_reader_error(handle, error);
                    handle
                        .observation
                        .block(read, span.offset, report, Some(&error));
                    return Err(error);
                }
            }

            while in_flight.len() < concurrency {
                let Some(span) = pending.pop_front() else {
                    break;
                };
                if cancel.is_cancelled() {
                    return Err(Error::Cache(CacheError::Cancelled));
                }
                match reader.read_at(span.offset, span.end, Priority::Foreground, cancel.clone()) {
                    Ok(task) => {
                        let can_retry_busy = concurrency > 1;
                        in_flight.push(async move {
                            (span, can_retry_busy, task.wait_observed().await)
                        });
                    }
                    Err(CacheError::Busy) if !in_flight.is_empty() => {
                        // At least one sibling block is already in flight; drain it
                        // and release its request slot before retrying sequentially.
                        pending.push_front(span);
                        concurrency = 1;
                        break;
                    }
                    Err(error) => {
                        return Err(self.map_reader_error(handle, error));
                    }
                }
            }

            let (span, can_retry_busy, (result, report)) = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    tracing::info!(
                        target: "weft::mount_read",
                        event = "mount.read.cancel",
                        reader = handle.observation.id,
                        read,
                        active = reader.active_requests(),
                    );
                    return Err(Error::Cache(CacheError::Cancelled));
                }
                Some(completed) = in_flight.next() => completed,
            };

            match result {
                Ok(buffer) => {
                    handle.observation.block(read, span.offset, report, None);
                    if buffer.is_empty() {
                        return Err(Error::Invalid("reader made no progress"));
                    }
                    if buffer.len() != span.len {
                        return Err(Error::Invalid("reader returned short block"));
                    }
                    data[span.dest..span.dest + span.len].copy_from_slice(buffer.as_slice());
                    drop(buffer);
                    made_progress = true;
                }
                Err(CacheError::Busy)
                    if can_retry_busy
                        && report.block_id.is_none()
                        && (made_progress || !in_flight.is_empty()) =>
                {
                    // Scheduler rejected a queued sibling at resident-memory admission
                    // before starting work; retry sequentially after in-flight buffers drop.
                    deferred_busy.push((span, report, CacheError::Busy));
                    concurrency = 1;
                }
                Err(error) => {
                    let error = self.map_reader_error(handle, error);
                    handle
                        .observation
                        .block(read, span.offset, report, Some(&error));
                    return Err(error);
                }
            }
        }

        Ok(data)
    }

    pub(super) async fn write_handle(
        &self,
        request: wire::WriteRequest,
    ) -> Result<wire::WriteResult> {
        if request.data.len() > wire::MAX_BLOCK_BYTES {
            return Err(Error::Invalid("write bound"));
        }
        snapshot::uuid(&request.operation_id)?;
        let file_use = self.acquire_writeback_use().await?;
        let order = self.snapshots.write().await;
        let handle = self.handle(&request.handle)?;
        if handle.request.mode != wire::OpenMode::Write {
            return Err(Error::Invalid("read-only handle"));
        }
        let Resource::Write(writer) = handle.resource()? else {
            return Err(Error::Invalid("read-only handle"));
        };
        if request.operation_id == writer.request().session_id {
            return Err(Error::Invalid("reserved close operation"));
        }
        self.current_entry(&handle.request.target).await?;
        let written = request.data.len() as u32;
        let result = writer
            .write_at(
                request.operation_id.clone(),
                request.offset,
                Bytes::from(request.data),
                CancellationToken::new(),
                file_use.clone(),
            )?
            .wait()
            .await;
        self.finish_data(
            result.map(|_| ()).map_err(Error::from),
            &handle.request.target,
            &request.operation_id,
        )
        .await?;
        let snapshot = self
            .snapshot_at(
                handle.request.target.item.occurrence_id,
                handle.request.target.native_incarnation,
                &order,
                &file_use,
            )
            .await?;
        Ok(wire::WriteResult { written, snapshot })
    }

    pub(super) async fn truncate_handle(
        &self,
        request: wire::TruncateRequest,
    ) -> Result<wire::Snapshot> {
        snapshot::uuid(&request.operation_id)?;
        let file_use = self.acquire_writeback_use().await?;
        let order = self.snapshots.write().await;
        let handle = self.handle(&request.handle)?;
        if handle.request.mode != wire::OpenMode::Write {
            return Err(Error::Invalid("read-only handle"));
        }
        let Resource::Write(writer) = handle.resource()? else {
            return Err(Error::Invalid("read-only handle"));
        };
        if request.operation_id == writer.request().session_id {
            return Err(Error::Invalid("reserved close operation"));
        }
        self.current_entry(&handle.request.target).await?;
        let result = writer
            .truncate(
                request.operation_id.clone(),
                request.size,
                CancellationToken::new(),
                file_use.clone(),
            )?
            .wait()
            .await;
        self.finish_data(
            result.map(|_| ()).map_err(Error::from),
            &handle.request.target,
            &request.operation_id,
        )
        .await?;
        self.snapshot_at(
            handle.request.target.item.occurrence_id,
            handle.request.target.native_incarnation,
            &order,
            &file_use,
        )
        .await
    }

    pub(super) async fn flush_handle(
        &self,
        request: wire::HandleRequest,
    ) -> Result<wire::Snapshot> {
        let handle = self.handle(&request)?;
        if !handle.is_writer {
            let _ = handle.resource()?;
            return Ok(handle.opened.snapshot.clone());
        }
        let (order, handle, file_use) = self
            .ordered_handle(&request, || self.snapshots.write())
            .await;
        let file_use = file_use?;
        let handle = handle
            .filter(|handle| handle.request.target.session == request.session)
            .ok_or(Error::Conflict)?;
        match handle.resource()? {
            Resource::Read(_) => Ok(handle.opened.snapshot.clone()),
            Resource::Write(writer) => {
                let file_use = file_use.expect("active writer acquired writeback use");
                // `weft-writeback` acknowledges every write/truncate only after local durable
                // redo and work data. Its inspection is ordered behind those jobs.
                self.writeback
                    .snapshot(writer.request().session_id.clone(), file_use.clone())?
                    .wait()
                    .await?;
                self.snapshot_at(
                    handle.request.target.item.occurrence_id,
                    handle.request.target.native_incarnation,
                    &order,
                    &file_use,
                )
                .await
            }
        }
    }

    pub(super) async fn close_handle(&self, request: wire::HandleRequest) -> Result<()> {
        snapshot::uuid(&request.handle_id)?;
        // Fence against any in-flight Open for the same UUID so Close never
        // returns Ok(()) before the worker installs its handle.
        let handle = loop {
            let mut wait = {
                let handles = self.handles.lock().expect("mount handles");
                let pending = self.pending_opens.lock().expect("pending opens");
                if let Some(handle) = handles.get(&request.handle_id).cloned() {
                    break handle;
                }
                if let Some(in_flight) = pending.get(&request.handle_id) {
                    if in_flight.request.target.session != request.session {
                        return Err(Error::Stale);
                    }
                    in_flight.done.subscribe()
                } else {
                    // An uncertain Open keeps its client UUID even when no resource was made.
                    return Ok(());
                }
            };
            let _ = wait.wait_for(|done| *done).await;
        };
        if handle.request.target.session != request.session {
            return Err(Error::Stale);
        }
        // Pure read-only handles never acquire the volume snapshot write lock
        // or writeback CAS use, so draining a slow reader never stalls the mount.
        if !handle.is_writer {
            let _close = handle.close_lock.lock().await;
            let result = self.finish_read_handle(&handle).await;
            self.wake.notify_one();
            return result;
        }
        if let Some(result) = handle.closed.lock().expect("handle close").clone() {
            return result;
        }
        // Write-capable handles preserve publication ordering under snapshots.write().
        // Keep a failed CAS use acquisition so lease cleanup and failure recording still run.
        let file_use = self.acquire_writeback_use().await.map(Some);
        let _order = self.snapshots.write().await;
        let _close = handle.close_lock.lock().await;
        let result = self.finish_write_handle(&handle, file_use).await;
        self.wake.notify_one();
        result
    }

    async fn finish_data(
        &self,
        result: Result<()>,
        target: &wire::ItemRequest,
        operation: &str,
    ) -> Result<()> {
        let result = match result {
            Ok(()) => self
                .catalog
                .touch_file_native(
                    &self.options.catalog.mount_id,
                    OccurrenceId(target.item.occurrence_id),
                    target.native_incarnation,
                    operation,
                )
                .await
                .map(|_| ())
                .map_err(Error::from),
            Err(error) => Err(error),
        };
        // Wake Owner even after a failed metadata touch: `weft-writeback` may already have
        // committed durable bytes. Touch's payload never contains a retry clock.
        Error::combine(result, refresh(&self.owner).await)
    }

    async fn finish_read_handle(&self, handle: &Handle) -> Result<()> {
        if let Some(result) = handle.closed.lock().expect("handle close").clone() {
            return result;
        }
        let started = Instant::now();
        let resource = handle.resource.lock().expect("handle resource").take();
        let mut active = 0;
        let result = match resource {
            Some(Resource::Read(reader)) => {
                active = reader.active_requests();
                if active != 0 {
                    tracing::info!(target: "weft::mount_read", event = "mount.read.drain",
                        reader = handle.observation.id, active);
                }
                reader.close().await.map_err(Error::from)
            }
            Some(Resource::Write(_)) => unreachable!("read handle owns a read resource"),
            None => Err(Error::Closed),
        };
        self.release_handle(handle, started, Some(active), result)
    }

    async fn finish_write_handle(
        &self,
        handle: &Handle,
        file_use: Result<Option<Arc<FileUse>>>,
    ) -> Result<()> {
        let acquired = file_use.as_ref().map(|_| ()).map_err(Clone::clone);
        if let Some(result) = handle.closed.lock().expect("handle close").clone() {
            return Error::combine(result, acquired);
        }
        let started = Instant::now();
        let resource = handle.resource.lock().expect("handle resource").take();
        let result = match resource {
            Some(Resource::Write(writer)) => {
                let shared = self
                    .handles
                    .lock()
                    .expect("mount handles")
                    .values()
                    .filter_map(|value| value.writer())
                    .any(|other| other.request().session_id == writer.request().session_id);
                if shared {
                    acquired
                } else {
                    let result = match file_use {
                        Ok(Some(file_use)) => match writer.close(
                            writer.request().session_id.clone(),
                            CancellationToken::new(),
                            file_use,
                        ) {
                            Ok(task) => task.wait().await.map(|_| ()).map_err(Error::from),
                            Err(error) => Err(error.into()),
                        },
                        // No unguarded Job and no successful seal: the journal
                        // remains recoverable, and this close records failure.
                        Err(error) => Err(error),
                        Ok(None) => unreachable!("active writer requires writeback use"),
                    };
                    // Writes/truncates own their durable timestamp changes.
                    // Sealing must preserve an untouched file or explicit mtime.
                    Error::combine(result, refresh(&self.owner).await)
                }
            }
            Some(Resource::Read(_)) => unreachable!("write handle owns a write resource"),
            None => Error::combine(acquired, Err(Error::Closed)),
        };
        self.release_handle(handle, started, None, result)
    }

    // Both resource types reach this point once under close_lock, including
    // failed acquisition or seal. Replay returns the stored result upstream.
    fn release_handle(
        &self,
        handle: &Handle,
        started: Instant,
        active_cache_requests: Option<usize>,
        result: Result<()>,
    ) -> Result<()> {
        // Synchronize clearing the lease and firing file_released under
        // self.items so trim_retired cannot install a watch after notification.
        let released_lease = {
            let mut items = self.items.lock().expect("native items");
            let lease = handle.lease.lock().expect("handle lease").take();
            items.file_released(OccurrenceId(handle.request.target.item.occurrence_id));
            lease
        };
        drop(released_lease);
        // Native reads may also reuse an explicitly writable handle.
        if handle.request.mode == wire::OpenMode::Read || handle.observation.has_reads() {
            handle
                .observation
                .released(started, active_cache_requests, &result);
        }
        *handle.closed.lock().expect("handle close") = Some(result.clone());
        if let Err(error) = &result {
            self.retain_if_fatal(error);
        }
        self.wake.notify_one();
        result
    }

    pub(super) async fn close_handles(&self, file_use: &Result<Arc<FileUse>>) -> Result<()> {
        let handles: Vec<_> = self
            .handles
            .lock()
            .expect("mount handles")
            .values()
            .cloned()
            .collect();
        let (writers, readers): (Vec<_>, Vec<_>) =
            handles.into_iter().partition(|handle| handle.is_writer);
        let mut result = Ok(());
        for handle in readers {
            let _close = handle.close_lock.lock().await;
            result = Error::combine(result, self.finish_read_handle(&handle).await);
        }
        let mut propagated_file_use = false;
        if !writers.is_empty() {
            let _order = self.snapshots.write().await;
            for handle in writers {
                let _close = handle.close_lock.lock().await;
                propagated_file_use = true;
                result = Error::combine(
                    result,
                    self.finish_write_handle(&handle, file_use.clone().map(Some))
                        .await,
                );
            }
        }
        if !propagated_file_use {
            result = Error::combine(result, file_use.as_ref().map(|_| ()).map_err(Clone::clone));
        }
        self.handles.lock().expect("mount handles").clear();
        result
    }

    pub(super) async fn resize(
        &self,
        target: &wire::ItemRequest,
        operation: String,
        size: u64,
        file_use: &Arc<FileUse>,
        retry_preflight: impl FnOnce(Error) -> Error,
    ) -> Result<()> {
        let entry = self.current_entry(target).await.map_err(retry_preflight)?;
        let item = &target.item;
        // FSKit specifies that size on a non-file is ignored.
        if entry.kind != weft_mount_catalog::EntryKind::File {
            return Ok(());
        }
        let mut temporary = false;
        let writer = if let Some(writer) = self.writer_for(item.file_id, target.native_incarnation)
        {
            writer
        } else {
            let operation_id = snapshot::uuid(&operation)?;
            if operation_id.get_version() != Some(uuid::Version::SortRand) {
                return Err(Error::Invalid("UUIDv7 resize operation"));
            }
            // Keep the implicit session stable across retries and preserve the creation time.
            let mut id = operation_id.into_bytes();
            id[15] ^= 0x80;
            let session_id = uuid::Uuid::from_bytes(id).to_string();
            temporary = true;
            match self
                .writeback
                .snapshot(session_id.clone(), file_use.clone())?
                .wait()
                .await
            {
                Ok(saved) => {
                    if saved.request.canonical_item_id != entry.canonical_item_id {
                        return Err(Error::Conflict);
                    }
                    self.writeback
                        .resume(session_id, file_use.clone())?
                        .wait()
                        .await?
                }
                Err(weft_writeback::Error::NotFound) => {
                    let file = entry.file.ok_or(Error::Conflict)?;
                    let source = Source::cached(self.reader(file.clone()).await?);
                    self.writeback
                        .open_write(
                            OpenWrite {
                                session_id,
                                space: self.options.catalog.space.clone(),
                                canonical_item_id: entry.canonical_item_id,
                                initial_file: file,
                            },
                            source,
                            CancellationToken::new(),
                            file_use.clone(),
                        )?
                        .wait()
                        .await?
                }
                Err(error) => return Err(error.into()),
            }
        };
        if operation == writer.request().session_id {
            return Err(Error::Invalid("reserved close operation"));
        }
        let result = writer
            .truncate(
                operation.clone(),
                size,
                CancellationToken::new(),
                file_use.clone(),
            )?
            .wait()
            .await
            .map(|_| ())
            .map_err(Error::from);
        self.finish_data(result, target, &operation).await?;
        if temporary {
            let result = writer
                .close(
                    writer.request().session_id.clone(),
                    CancellationToken::new(),
                    file_use.clone(),
                )?
                .wait()
                .await
                .map(|_| ())
                .map_err(Error::from);
            // The durable truncate already touched metadata before this seal.
            Error::combine(result, refresh(&self.owner).await)?;
        }
        Ok(())
    }
}
