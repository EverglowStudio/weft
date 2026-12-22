use crate::{
    index::{Index, archive_key},
    page::PageData,
    rules::{Fact, Intent, Read, Reader, Reply},
    *,
};
use futures::FutureExt;
use rust_state::{Admission, Clock, Effect, Hub, Input, MonotonicClock, TaskId};
use std::{
    collections::BTreeMap,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex, MutexGuard},
};
use tokio::sync::{oneshot, watch};
use weft_media::{
    BoxStream, BudgetUsage, CancellationToken, MediaError, MediaSession, MediaState, ReadBuffer,
    ResourceKind, SourceDescriptor, WorkPriority,
};

struct Core {
    index: Option<Arc<Index>>,
    hub: Hub<Reader>,
    clock: MonotonicClock,
    workers: BTreeMap<TaskId, CancellationToken>,
    cache: BTreeMap<u32, Arc<PageData>>,
}

// Declare before the owner lock. A wakeup or the final lease's destructor
// may enter another driver, and must run after the archive commit.
#[derive(Default)]
struct Retired {
    pages: Vec<Arc<PageData>>,
    index: Option<Arc<Index>>,
    workers: Vec<CancellationToken>,
}

impl Drop for Retired {
    fn drop(&mut self) {
        for worker in &self.workers {
            worker.cancel();
        }
    }
}

#[derive(Default)]
struct Decision {
    job: Option<(TaskId, Read)>,
    hit: Option<Arc<PageData>>,
}

pub(crate) struct Shared {
    pub media: Arc<MediaSession>,
    pub source: SourceDescriptor,
    pub source_generation: u64,
    core: Mutex<Core>,
    drained: watch::Sender<bool>,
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
        let shared = Shared::unindexed(media, snapshot);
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
                let mut retired = Retired::default();
                let mut core = session.shared.lock();
                let count = index.info.page_count;
                core.index = Some(Arc::new(index));
                session.shared.commit(
                    &mut core,
                    Input::Send(Intent::Indexed(count)),
                    &mut retired,
                )?;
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
        core.hub.state().ensure_open()?;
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
        core.hub.state().ensure_open()?;
        self.shared.ensure_source()?;
        core.index
            .as_ref()
            .ok_or(ArchiveError::InvalidInput)?
            .page(cursor, limit)
    }

    pub fn page_info(&self, rank: u32) -> ArchiveResult<PageInfo> {
        let core = self.shared.lock();
        core.hub.state().ensure_open()?;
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
        self.shared.states.borrow().clone()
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
        let mut retired = Retired::default();
        let mut core = self.shared.lock();
        core.hub.state().ensure_open()?;
        self.shared.ensure_source()?;
        let generation = core.hub.view().generation;
        let index = core.index.clone().ok_or(ArchiveError::InvalidInput)?;
        if id.archive_key != index.info.archive_key {
            return Err(ArchiveError::InvalidInput);
        }
        let rank = index
            .pages
            .iter()
            .position(|page| page.info.id == id)
            .ok_or(ArchiveError::InvalidInput)?;
        let info = &index.pages[rank].info;
        let valid_cache = match core
            .cache
            .get(&id.entry)
            .map(|data| data.lease.ensure_current())
        {
            Some(Ok(())) => true,
            None | Some(Err(MediaError::Cancelled)) => false,
            Some(Err(error)) => return Err(error.into()),
        };
        let decision = self.shared.commit(
            &mut core,
            Input::Send(Intent::Read {
                availability: info.availability,
                bytes: info.encoded_size,
                priority,
                entry: id.entry,
                valid_cache,
            }),
            &mut retired,
        )?;
        drop(core);
        drop(retired);

        let (reply, receive) = oneshot::channel();
        if let Some(data) = decision.hit {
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
                cancel: CancellationToken::new(),
                cancel_on_drop: true,
            });
        }
        let (job, read) = decision.job.ok_or(ArchiveError::Worker)?;
        let mut active = Active {
            shared: self.shared.clone(),
            job: Some(job),
            read,
        };
        let reserve = || {
            self.shared.media.reserve_resource(
                read.source_generation,
                ResourceKind::Compressed,
                read.bytes.max(1) + crate::types::PAGE_SCRATCH,
                read.priority,
            )
        };
        let lease = match reserve() {
            Ok(lease) => lease,
            Err(MediaError::Busy) => {
                // The media budget still charges pages retained by consumers.
                self.clear_cache();
                reserve()?
            }
            Err(error) => return Err(error.into()),
        };
        let cancel = lease.cancellation();
        {
            let mut core = self.shared.lock();
            // Navigation or close may have retired the task before reservation.
            core.hub.state().ensure_generation(generation)?;
            if !core.hub.pending().contains(&job) {
                return Err(MediaError::Cancelled.into());
            }
            core.workers.insert(job, cancel.clone());
        }
        let shared = self.shared.clone();
        let worker_cancel = cancel.clone();
        drop(weft_core::spawn(async move {
            let mut reply = Some(reply);
            let result = {
                let work = AssertUnwindSafe(async {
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
                    if worker_cancel.is_cancelled() {
                        return Err(MediaError::Cancelled.into());
                    }
                    Ok(PageBuffer {
                        data,
                        owner: Arc::downgrade(&shared),
                        generation,
                        cost,
                    })
                })
                .catch_unwind();
                tokio::pin!(work);
                tokio::select! {
                    biased;
                    result = &mut work => result,
                    _ = worker_cancel.cancelled() => {
                        // The caller can stop waiting before an uncooperative source
                        // exits. The worker still owns Active and the very same read.
                        let error = shared.media.snapshot().error.unwrap_or(MediaError::Cancelled);
                        let _ = reply.take().unwrap().send(Err(error.into()));
                        work.await
                    }
                }
            }
            .unwrap_or(Err(ArchiveError::Worker));
            if matches!(&result, Err(ArchiveError::Worker)) {
                shared.record_cleanup();
            }
            // The single page lease includes scratch, conservatively retained
            // until the page itself drops. One prefetch slot remains for I/O.
            drop(index);
            let committed = active.finish(result.as_ref().ok().map(|page| &page.data));
            if let Some(reply) = reply {
                let _ = reply.send(result.and_then(|page| committed.map(|()| page)));
            }
        }));
        Ok(ArchiveTask {
            receive: Some(receive),
            cancel,
            cancel_on_drop: true,
        })
    }

    pub fn clear_cache(&self) {
        let _ = self.shared.send(Intent::Clear);
    }

    /// Waits for actual source I/O, index/page workers and all externally held
    /// page sources/buffers. Close image sessions and release those handles first.
    pub async fn close(&self) -> ArchiveResult<()> {
        self.shared.begin_close();
        // Archive close remains a scalar projection; media retains the full report.
        let report = self.shared.media.close().await?;
        // A reservation can race closure before the worker receives its lease.
        // Wait for the archive slot as well as physical media resources.
        let _ = self
            .shared
            .drained
            .subscribe()
            .wait_for(|done| *done)
            .await
            .map_err(|_| ArchiveError::Worker)?;
        if let Some(error) = report.first_error {
            return Err(error.into());
        }
        self.shared.cleanup_result()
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

impl Shared {
    pub(crate) fn unindexed(media: Arc<MediaSession>, snapshot: MediaState) -> Arc<Self> {
        let hub = Hub::new(Reader::new(snapshot.generation));
        let (states, _) = watch::channel(hub.view().clone());
        Arc::new(Self {
            media,
            source: snapshot.source,
            source_generation: snapshot.generation,
            states,
            drained: watch::channel(false).0,
            core: Mutex::new(Core {
                index: None,
                hub,
                clock: MonotonicClock::default(),
                workers: BTreeMap::new(),
                cache: BTreeMap::new(),
            }),
        })
    }

    pub(crate) fn cleanup_result(&self) -> ArchiveResult<()> {
        self.lock()
            .hub
            .state()
            .cleanup_error
            .clone()
            .map_or(Ok(()), Err)
    }

    fn lock(&self) -> MutexGuard<'_, Core> {
        self.core.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn commit(
        &self,
        core: &mut Core,
        input: Input<Intent, Reply>,
        retired: &mut Retired,
    ) -> ArchiveResult<Decision> {
        let now = core.clock.now_ms();
        let batch = core.hub.apply(input, now);
        if batch.step.admission != Admission::Applied {
            return Err(ArchiveError::Worker);
        }
        let mut decision = Decision::default();
        for effect in batch.step.effects {
            match effect {
                Effect::Run { id, work } => decision.job = Some((id, work)),
                Effect::Cancel { id } => {
                    if let Some(token) = core.workers.remove(&id) {
                        retired.workers.push(token);
                    }
                }
                Effect::Notify { .. } => unreachable!("page operations require completion"),
            }
        }
        for fact in batch.step.facts {
            match fact {
                Fact::Hit(entry) => {
                    decision.hit = Some(core.cache.get(&entry).ok_or(ArchiveError::Worker)?.clone())
                }
                Fact::Evict(entry) => {
                    if let Some(page) = core.cache.remove(&entry) {
                        retired.pages.push(page);
                    }
                }
                Fact::Rejected(error) => return Err(error),
            }
        }
        if batch.changed {
            self.states.send_replace(batch.view);
        }
        if core.hub.state().drained() {
            self.drained.send_replace(true);
        }
        Ok(decision)
    }

    pub(crate) fn send(&self, intent: Intent) -> ArchiveResult<ReaderState> {
        let mut retired = Retired::default();
        let mut core = self.lock();
        self.commit(&mut core, Input::Send(intent), &mut retired)?;
        Ok(core.hub.view().clone())
    }

    pub fn ensure(&self, generation: u64) -> ArchiveResult<()> {
        self.lock().hub.state().ensure_generation(generation)?;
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
    pub fn record_cleanup(&self) {
        let _ = self.send(Intent::CleanupFailed);
    }

    fn begin_close(&self) {
        let mut retired = Retired::default();
        let mut core = self.lock();
        if core.hub.view().closed {
            return;
        }
        let _ = self.commit(&mut core, Input::Send(Intent::Close), &mut retired);
        retired.index = core.index.take();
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
        let result = task.wait_drained(cancel).await?;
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

// Own the slot before allocating a media resource. Early return, failed
// reservation and a task dropped before its first poll all finish it once.
struct Active {
    shared: Arc<Shared>,
    job: Option<TaskId>,
    read: Read,
}

impl Active {
    fn finish(&mut self, page: Option<&Arc<PageData>>) -> ArchiveResult<()> {
        let Some(id) = self.job.take() else {
            return Ok(());
        };
        let mut retired = Retired::default();
        let mut core = self.shared.lock();
        core.workers.remove(&id);
        let current = core
            .hub
            .state()
            .ensure_generation(self.read.generation)
            .and_then(|()| {
                page.map_or(Ok(()), |data| {
                    data.lease.ensure_current().map_err(ArchiveError::from)
                })
            });
        let input = if core.hub.draining().contains(&id) {
            Input::Send(Intent::Drained(id))
        } else {
            Input::Receive {
                id,
                reply: Reply {
                    read: self.read,
                    cache: page.is_some() && current.is_ok(),
                },
            }
        };
        self.shared.commit(&mut core, input, &mut retired)?;
        current?;
        if let Some(data) = page {
            core.cache.insert(self.read.entry, data.clone());
        }
        Ok(())
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        let _ = self.finish(None);
    }
}
