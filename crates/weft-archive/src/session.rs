use crate::{
    index::{Index, archive_key},
    page::PageData,
    *,
};
use futures::FutureExt;
use std::{
    collections::{BTreeMap, VecDeque},
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::{oneshot, watch};
use weft_media::{
    BoxStream, BudgetUsage, CancellationToken, MediaError, MediaSession, ReadBuffer, ResourceKind,
    SourceDescriptor, WorkPriority,
};

pub(crate) struct Core {
    pub index: Option<Arc<Index>>,
    pub reader: ReaderState,
    pub turn: Turn,
    pub strip_count: usize,
    pub jobs: BTreeMap<u64, CancellationToken>,
    pub next_job: u64,
    pub cache: VecDeque<Arc<PageData>>,
    pub cleanup_error: Option<ArchiveError>,
}

pub(crate) struct Shared {
    pub media: Arc<MediaSession>,
    pub source: SourceDescriptor,
    pub source_generation: u64,
    pub core: Mutex<Core>,
    pub states: watch::Sender<ReaderState>,
}

/// Owns the supplied media session's lifetime. Do not attach a playback backend
/// or issue `weft-media` Seek to that session; reader navigation has its own generation.
pub struct ArchiveSession {
    pub(crate) shared: Arc<Shared>,
}

impl ArchiveSession {
    pub fn open(
        media: Arc<MediaSession>,
        format: ArchiveFormat,
    ) -> ArchiveResult<ArchiveTask<Arc<Self>>> {
        if format != ArchiveFormat::Zip && !cfg!(all(feature = "native-libarchive", unix)) {
            return Err(ArchiveError::Unsupported);
        }
        let snapshot = media.snapshot();
        let lease = media.reserve_resource(
            snapshot.generation,
            ResourceKind::Compressed,
            crate::types::INDEX_RESERVATION,
            WorkPriority::Visible,
        )?;
        let reader = ReaderState {
            generation: 1,
            ..Default::default()
        };
        let (states, _) = watch::channel(reader.clone());
        let shared = Arc::new(Shared {
            media,
            source: snapshot.source,
            source_generation: snapshot.generation,
            states,
            core: Mutex::new(Core {
                index: None,
                reader,
                turn: Turn::Forward,
                strip_count: 1,
                jobs: BTreeMap::new(),
                next_job: 1,
                cache: VecDeque::new(),
                cleanup_error: None,
            }),
        });
        let session = Arc::new(Self { shared });
        let cancel = lease.cancellation();
        let worker_cancel = cancel.clone();
        let (reply, receive) = oneshot::channel();
        drop(weft_core::spawn(async move {
            let result = AssertUnwindSafe(async {
                let index = match format {
                    ArchiveFormat::Zip => {
                        crate::zip::open(session.shared.clone(), worker_cancel.clone(), lease)
                            .await?
                    }
                    #[cfg(all(feature = "native-libarchive", unix))]
                    _ => {
                        crate::native::open(
                            session.shared.clone(),
                            worker_cancel.clone(),
                            lease,
                            format,
                        )
                        .await?
                    }
                    #[cfg(not(all(feature = "native-libarchive", unix)))]
                    _ => return Err(ArchiveError::Unsupported),
                };
                session.shared.check(1, &worker_cancel)?;
                let mut core = session.shared.lock();
                core.reader.page_count = index.info.page_count;
                core.index = Some(Arc::new(index));
                core.update_window();
                session.shared.publish(&core);
                Ok(())
            })
            .catch_unwind()
            .await
            .unwrap_or(Err(ArchiveError::Worker));
            let result = match result {
                Ok(()) => Ok(session),
                Err(error) => {
                    // Failed/abandoned initialization still drains the owned source.
                    match session.close().await {
                        Ok(()) => Err(error),
                        Err(cleanup) => Err(cleanup),
                    }
                }
            };
            let _ = reply.send(result);
        }));
        Ok(ArchiveTask {
            receive: Some(receive),
            cancel,
            cancel_on_drop: true,
        })
    }

    pub fn info(&self) -> ArchiveResult<ArchiveInfo> {
        let core = self.shared.lock();
        core.ensure_open()?;
        self.shared.ensure_source()?;
        Ok(core
            .index
            .as_ref()
            .ok_or(ArchiveError::InvalidInput)?
            .info
            .clone())
    }

    pub fn index_page(&self, cursor: Option<PageCursor>, limit: usize) -> ArchiveResult<IndexPage> {
        let core = self.shared.lock();
        core.ensure_open()?;
        self.shared.ensure_source()?;
        core.index
            .as_ref()
            .ok_or(ArchiveError::InvalidInput)?
            .page(cursor, limit)
    }

    pub fn page_info(&self, rank: u32) -> ArchiveResult<PageInfo> {
        let core = self.shared.lock();
        core.ensure_open()?;
        self.shared.ensure_source()?;
        core.index
            .as_ref()
            .and_then(|index| index.pages.get(rank as usize))
            .map(|page| page.info.clone())
            .ok_or(ArchiveError::InvalidInput)
    }

    pub fn budget(&self) -> BudgetUsage {
        self.shared.media.snapshot().budget
    }
    pub fn reader_state(&self) -> ReaderState {
        self.shared.lock().reader.clone()
    }

    pub fn states(&self) -> BoxStream<'static, ReaderState> {
        let mut receive = self.shared.states.subscribe();
        Box::pin(async_stream::stream! {
            loop {
                let state = receive.borrow_and_update().clone();
                let closed = state.closed;
                yield state;
                if closed || receive.changed().await.is_err() { break; }
            }
        })
    }

    /// Immediate admission, with at most two archive page jobs and no hidden queue.
    pub fn read_page(
        &self,
        id: PageId,
        priority: WorkPriority,
    ) -> ArchiveResult<ArchiveTask<PageBuffer>> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        self.shared.ensure_source()?;
        let generation = core.reader.generation;
        let index = core.index.clone().ok_or(ArchiveError::InvalidInput)?;
        if id.archive_key != index.info.archive_key {
            return Err(ArchiveError::InvalidInput);
        }
        let rank = index
            .pages
            .iter()
            .position(|page| page.info.id == id)
            .ok_or(ArchiveError::InvalidInput)?;
        let page = &index.pages[rank];
        match page.info.availability {
            PageAvailability::Readable => {}
            PageAvailability::Encrypted => return Err(ArchiveError::Encrypted),
            PageAvailability::UnsupportedCompression => return Err(ArchiveError::Unsupported),
            PageAvailability::TooLarge => return Err(ArchiveError::Limit(Limit::PageBytes)),
        }
        let cancel = CancellationToken::new();
        let (reply, receive) = oneshot::channel();
        if let Some(position) = core.cache.iter().position(|data| data.info.id == id) {
            let data = core.cache.remove(position).ok_or(ArchiveError::Worker)?;
            match data.lease.ensure_current() {
                Ok(()) => {
                    core.cache.push_back(data.clone());
                    let buffer = PageBuffer {
                        data,
                        owner: Arc::downgrade(&self.shared),
                        generation,
                        cost: ReadCost {
                            access: index.info.access,
                            cache_hit: true,
                            source_bytes: 0,
                            discarded_bytes: 0,
                            entries_visited: 0,
                        },
                    };
                    let _ = reply.send(Ok(buffer));
                    return Ok(ArchiveTask {
                        receive: Some(receive),
                        cancel,
                        cancel_on_drop: true,
                    });
                }
                // A completed-but-abandoned task may have cancelled this page
                // lease after publication. Evict it and admit a fresh read.
                Err(MediaError::Cancelled) => {}
                Err(error) => return Err(error.into()),
            }
        }
        if core.jobs.len() >= MAX_PAGE_JOBS {
            return Err(MediaError::Busy.into());
        }
        // A prefetch page owns one `weft-media` slot and needs another for its source
        // read. Admit only one speculative decoder at a time.
        if priority == WorkPriority::AdjacentPrefetch && !core.jobs.is_empty() {
            return Err(MediaError::Busy.into());
        }
        // Cache-only references are evictable; externally retained bytes stay
        // charged in `weft-media` and can legitimately make the subsequent reservation Busy.
        while core.cache.len() >= MAX_CACHE_PAGES
            || core.cache.iter().map(|p| p.bytes.len() as u64).sum::<u64>() + page.info.encoded_size
                > MAX_CACHE_BYTES
        {
            core.cache.pop_front();
        }
        let lease = match self.shared.media.reserve_resource(
            self.shared.source_generation,
            ResourceKind::Compressed,
            page.info.encoded_size.max(1) + crate::types::PAGE_SCRATCH,
            priority,
        ) {
            Ok(lease) => lease,
            Err(MediaError::Busy) => {
                core.cache.clear();
                self.shared.media.reserve_resource(
                    self.shared.source_generation,
                    ResourceKind::Compressed,
                    page.info.encoded_size.max(1) + crate::types::PAGE_SCRATCH,
                    priority,
                )?
            }
            Err(error) => return Err(error.into()),
        };
        let job = core.next_job;
        // `weft-media` visible admission can cancel this prefetch lease. Use the same
        // token for the worker, explicit cancel and navigation invalidation.
        let cancel = lease.cancellation();
        core.next_job = job.checked_add(1).ok_or(ArchiveError::Worker)?;
        core.jobs.insert(job, cancel.clone());
        drop(core);
        let shared = self.shared.clone();
        let worker_cancel = cancel.clone();
        drop(weft_core::spawn(async move {
            let active = Active {
                shared: shared.clone(),
                job,
            };
            let result = AssertUnwindSafe(async {
                let (bytes, cost) = match &index.pages[rank].locator {
                    crate::index::Locator::Zip(entry) => {
                        crate::zip::read_page(
                            shared.clone(),
                            generation,
                            worker_cancel.clone(),
                            priority,
                            entry.clone(),
                        )
                        .await?
                    }
                    #[cfg(all(feature = "native-libarchive", unix))]
                    crate::index::Locator::Native => {
                        crate::native::read_page(
                            shared.clone(),
                            generation,
                            worker_cancel.clone(),
                            priority,
                            index.info.format,
                            index.pages[rank].info.clone(),
                        )
                        .await?
                    }
                };
                shared.check(generation, &worker_cancel)?;
                if bytes.len() as u64 != index.pages[rank].info.encoded_size {
                    return Err(ArchiveError::Integrity);
                }
                let mut lease = lease;
                lease.finish()?;
                let data = Arc::new(PageData {
                    bytes: bytes.into(),
                    info: index.pages[rank].info.clone(),
                    lease,
                });
                let mut core = shared.lock();
                core.ensure_generation(generation)?;
                if worker_cancel.is_cancelled() {
                    return Err(MediaError::Cancelled.into());
                }
                while core.cache.len() >= MAX_CACHE_PAGES
                    || core.cache.iter().map(|p| p.bytes.len() as u64).sum::<u64>()
                        + data.bytes.len() as u64
                        > MAX_CACHE_BYTES
                {
                    core.cache.pop_front();
                }
                core.cache.push_back(data.clone());
                Ok(PageBuffer {
                    data,
                    owner: Arc::downgrade(&shared),
                    generation,
                    cost,
                })
            })
            .catch_unwind()
            .await
            .unwrap_or(Err(ArchiveError::Worker));
            if matches!(&result, Err(ArchiveError::Worker)) {
                shared.record_cleanup();
            }
            // The single page lease includes scratch, conservatively retained
            // until the page itself drops. One prefetch slot remains for I/O.
            drop(index);
            drop(active);
            let _ = reply.send(result);
        }));
        Ok(ArchiveTask {
            receive: Some(receive),
            cancel,
            cancel_on_drop: true,
        })
    }

    pub fn clear_cache(&self) {
        self.shared.lock().cache.clear();
    }

    /// Waits for actual source I/O, index/page workers and all externally held
    /// page sources/buffers. Close image sessions and release those handles first.
    pub async fn close(&self) -> ArchiveResult<()> {
        self.shared.begin_close();
        // Archive close remains a scalar projection; media retains the full report.
        let report = self.shared.media.close().await?;
        if let Some(error) = report.first_error {
            return Err(error.into());
        }
        match self.shared.lock().cleanup_error.clone() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

impl Drop for ArchiveSession {
    fn drop(&mut self) {
        self.shared.begin_close();
        let media = self.shared.media.clone();
        drop(weft_core::spawn(async move {
            let _ = media.close().await;
        }));
    }
}

impl Core {
    pub fn ensure_open(&self) -> ArchiveResult<()> {
        if self.reader.closed {
            Err(MediaError::Closed.into())
        } else if let Some(error) = &self.cleanup_error {
            Err(error.clone())
        } else {
            Ok(())
        }
    }
    pub fn ensure_generation(&self, generation: u64) -> ArchiveResult<()> {
        self.ensure_open()?;
        if self.reader.generation != generation {
            return Err(MediaError::Stale.into());
        }
        Ok(())
    }
}

impl Shared {
    pub fn lock(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn ensure(&self, generation: u64) -> ArchiveResult<()> {
        self.lock().ensure_generation(generation)?;
        self.ensure_source()
    }
    pub fn ensure_source(&self) -> ArchiveResult<()> {
        let state = self.media.snapshot();
        if matches!(
            state.phase,
            weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
        ) {
            return Err(MediaError::Closed.into());
        }
        if state.source != self.source {
            return Err(MediaError::SourceChanged.into());
        }
        if let Some(error) = state.error {
            return Err(error.into());
        }
        if state.generation != self.source_generation {
            return Err(MediaError::Stale.into());
        }
        Ok(())
    }
    pub fn check(&self, generation: u64, cancel: &CancellationToken) -> ArchiveResult<()> {
        self.ensure(generation)?;
        if cancel.is_cancelled() {
            return Err(MediaError::Cancelled.into());
        }
        Ok(())
    }
    pub fn publish(&self, core: &Core) {
        self.states.send_replace(core.reader.clone());
    }
    pub fn record_cleanup(&self) {
        let mut core = self.lock();
        core.cleanup_error.get_or_insert(ArchiveError::Worker);
        for cancel in core.jobs.values() {
            cancel.cancel();
        }
    }
    fn begin_close(&self) {
        let mut core = self.lock();
        if core.reader.closed {
            return;
        }
        core.reader.closed = true;
        for cancel in core.jobs.values() {
            cancel.cancel();
        }
        core.cache.clear();
        core.index.take();
        self.publish(&core);
    }

    pub async fn read(
        &self,
        offset: u64,
        count: usize,
        generation: u64,
        cancel: &CancellationToken,
        priority: WorkPriority,
    ) -> ArchiveResult<ReadBuffer> {
        self.check(generation, cancel)?;
        let task = self
            .media
            .read_at(self.source_generation, offset, count, priority)?;
        let result = tokio::select! {
            result = task.wait() => result?,
            _ = cancel.cancelled() => {
                // A source failure cancels this page lease before delivering its read result.
                // Preserve the recorded first error; ordinary cancellation stays Cancelled.
                let error = self.media.snapshot().error.unwrap_or(MediaError::Cancelled);
                return Err(error.into());
            },
        };
        self.check(generation, cancel)?;
        Ok(result)
    }

    pub fn base_info(
        &self,
        format: ArchiveFormat,
        access: ArchiveAccess,
        backend: String,
    ) -> ArchiveInfo {
        ArchiveInfo {
            source: self.source.clone(),
            archive_key: archive_key(&self.source),
            format,
            access,
            backend,
            page_count: 0,
            entry_count: 0,
            skipped_entries: 0,
            index_source_bytes: 0,
            decoder_scratch_bytes: None,
        }
    }
}

struct Active {
    shared: Arc<Shared>,
    job: u64,
}
impl Drop for Active {
    fn drop(&mut self) {
        self.shared.lock().jobs.remove(&self.job);
    }
}
