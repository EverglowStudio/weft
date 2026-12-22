use crate::{
    CacheCoverage, CacheError, CacheLimits, CachePin, CacheResult, CacheSnapshot,
    CancellationToken, ExactEviction, MAX_READERS, MAX_REQUESTS, Manifest, Priority,
    ReadObservation, ReadPeer,
    disk::{DiskCache, eviction::MAX_BATCH},
    lifetime::{Gate, Memory, Operation, ReaderCore, ReaderLife, Shared, lock},
    remote::Remote,
    scheduler::{self, Request},
};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use tokio::sync::{Notify, mpsc, oneshot};
use weft_core::files::{CHUNK_SIZE, FileReader};
use weft_core::task::Owned;

pub(crate) enum Source {
    Remote(Arc<Remote>),
    Local(Mutex<FileReader>),
}

/// One owner per private cache root. open/pin/open_reader/coverage/eviction belong on a
/// blocking worker; read_at admission, snapshot, cancellation and close are nonblocking.
pub struct FileCache {
    pub(crate) shared: Arc<Shared>,
    tx: mpsc::Sender<Request>,
    done: Owned<CacheResult<()>>,
}

impl FileCache {
    pub fn open(root: impl AsRef<Path>, limits: CacheLimits) -> CacheResult<Self> {
        let disk = DiskCache::open(root.as_ref(), limits)?;
        let (disk_bytes, blocks) = {
            let guard = disk.lock();
            (guard.bytes, guard.blocks())
        };
        let shared = Arc::new(Shared {
            gate: Mutex::new(Gate {
                closing: false,
                requests: [0; 3],
                readers: Vec::new(),
                next_id: 0,
                error: None,
            }),
            disk: Arc::new(disk),
            limits,
            stop: CancellationToken::new(),
            wake: Notify::new(),
            resident: AtomicU64::new(0),
            low_resident: AtomicU64::new(0),
            pins: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            maintenance: AtomicUsize::new(0),
            disk_bytes: AtomicU64::new(disk_bytes),
            blocks: AtomicUsize::new(blocks),
        });
        let (tx, rx) = mpsc::channel(MAX_REQUESTS);
        let state = shared.clone();
        let done = Owned::spawn(state.stop.clone(), scheduler::run(state, rx), || {
            Err(CacheError::Worker)
        });
        Ok(Self { shared, tx, done })
    }

    /// Uses the caller's immutable published snapshot. No object bytes, manifest table, or
    /// ticket are fetched on open; a cache miss validates the remote summary/page before GET.
    pub fn open_remote(
        &self,
        expected: Manifest,
        peer: impl Into<ReadPeer>,
        ttl_seconds: u32,
    ) -> CacheResult<CacheReader> {
        let source = Source::Remote(Remote::new(expected.clone(), peer.into(), ttl_seconds)?);
        self.open_reader(expected, source)
    }

    /// Reuse the existing independently pinned FileReader; do not copy local CAS into cache.
    pub fn open_local(&self, reader: FileReader) -> CacheResult<CacheReader> {
        self.open_reader(reader.manifest().clone(), Source::Local(Mutex::new(reader)))
    }

    fn open_reader(&self, manifest: Manifest, source: Source) -> CacheResult<CacheReader> {
        let pin = self.pin(&manifest)?;
        let mut gate = lock(&self.shared.gate);
        if gate.closing {
            return Err(CacheError::Closed);
        }
        gate.readers.retain(|reader| {
            reader.upgrade().is_some_and(|reader| {
                let core = lock(&reader.core);
                !core.closing || core.active != 0
            })
        });
        if gate.readers.len() >= MAX_READERS {
            return Err(CacheError::Busy);
        }
        let life = Arc::new(ReaderLife {
            manifest,
            core: Mutex::new(ReaderCore {
                source: Some(Arc::new(source)),
                pin: Some(pin),
                closing: false,
                active: 0,
                prefetch: CancellationToken::new(),
                error: None,
            }),
            stop: CancellationToken::new(),
            wake: Notify::new(),
        });
        gate.readers.push(Arc::downgrade(&life));
        Ok(CacheReader {
            shared: self.shared.clone(),
            life,
            tx: self.tx.clone(),
        })
    }

    pub fn pin(&self, manifest: &Manifest) -> CacheResult<CachePin> {
        self.shared.pin(manifest)
    }
    pub fn snapshot(&self) -> CacheSnapshot {
        self.shared.snapshot()
    }

    /// Bounded metadata only; an all-blocks-cached result is not a root verification or CAS Ready.
    pub fn coverage(&self, manifest: &Manifest) -> CacheResult<CacheCoverage> {
        let _operation = self.maintenance()?;
        self.shared.disk.lock().coverage(manifest)
    }

    /// Remove up to a whole-record rounding of target_bytes from the least recently read,
    /// unpinned cache records. Never inspects CAS, catalog, dirty or publication roots.
    pub fn evict_unpinned(&self, target_bytes: u64) -> CacheResult<u64> {
        let _operation = self.maintenance()?;
        let result = self.shared.disk.evict(target_bytes, |bytes, blocks| {
            self.shared.update_disk_stats(bytes, blocks);
        });
        if let Err(error) = &result {
            self.shared.record_error(error);
        }
        result
    }

    /// Remove a bounded batch, or replay its durable record if the caller did not
    /// yet commit it. Use a stable operation ID and the previously committed block
    /// count. A new reader or explicit pin can defer eviction.
    pub fn evict_exact(
        &self,
        manifest: &Manifest,
        operation: [u8; 32],
        committed_blocks: u64,
        limit: u32,
    ) -> CacheResult<ExactEviction> {
        if !(1..=MAX_BATCH).contains(&limit) {
            return Err(CacheError::Invalid("invalid exact eviction batch"));
        }
        let _operation = self.maintenance()?;
        let result = {
            let mut disk = self.shared.disk.lock();
            let result = disk.evict_exact(manifest, operation, committed_blocks, limit);
            self.shared.disk_stats(&disk);
            result
        };
        if let Err(error) = &result {
            self.shared.record_error(error);
        }
        result
    }

    /// Recover the current operation's already detached records. This can compact
    /// detached payloads and leaves active cache records untouched, including
    /// new copies of the same keys. Returns None when this batch has no receipt.
    pub fn replay_exact(
        &self,
        manifest: &Manifest,
        operation: [u8; 32],
        committed_blocks: u64,
    ) -> CacheResult<Option<ExactEviction>> {
        let _operation = self.maintenance()?;
        let mut disk = self.shared.disk.lock();
        let result = disk.replay_exact(manifest, operation, committed_blocks);
        self.shared.disk_stats(&disk);
        result
    }

    /// Delete eviction receipts after durable caller accounting.
    pub fn acknowledge_exact(&self, operation: [u8; 32], committed_blocks: u64) -> CacheResult<()> {
        let _operation = self.maintenance()?;
        self.shared
            .disk
            .lock()
            .acknowledge_exact(operation, committed_blocks)
    }

    fn maintenance(&self) -> CacheResult<Maintenance> {
        let gate = lock(&self.shared.gate);
        if gate.closing {
            return Err(CacheError::Closed);
        }
        // Only bounded synchronous maintenance is admitted, never an unbounded waiter pool.
        if self.shared.maintenance.load(Ordering::Acquire) >= 4 {
            return Err(CacheError::Busy);
        }
        self.shared.maintenance.fetch_add(1, Ordering::AcqRel);
        Ok(Maintenance(self.shared.clone()))
    }

    pub fn begin_close(&self) {
        self.shared.begin_close();
    }

    /// Cancellation-safe, repeated close observes the same result. Drop buffers and independent
    /// CachePins before awaiting this barrier. Disk errors are retained even during cancellation.
    pub async fn close(&self) -> CacheResult<()> {
        self.begin_close();
        self.done.wait().await
    }
}

impl Drop for FileCache {
    fn drop(&mut self) {
        self.begin_close();
    }
}
struct Maintenance(Arc<Shared>);
impl Drop for Maintenance {
    fn drop(&mut self) {
        self.0.maintenance.fetch_sub(1, Ordering::AcqRel);
        self.0.wake.notify_one();
    }
}

pub struct CacheReader {
    shared: Arc<Shared>,
    life: Arc<ReaderLife>,
    tx: mpsc::Sender<Request>,
}

impl CacheReader {
    pub fn manifest(&self) -> &Manifest {
        &self.life.manifest
    }

    /// Includes queued work and delivered buffers that still own a reservation.
    pub fn active_requests(&self) -> usize {
        lock(&self.life.core).active
    }

    /// First complete verified block's slice within [start,end), like `weft-core` CAS FileReader. A positive
    /// range never returns zero bytes. Empty ranges (including EOF) return an empty buffer.
    /// Admission is immediate/Busy. A dropped observer requests cancellation; owned I/O drains.
    pub fn read_at(
        &self,
        start: u64,
        end: u64,
        priority: Priority,
        cancel: CancellationToken,
    ) -> CacheResult<ReadTask> {
        if start > end || end > self.manifest().size {
            return Err(CacheError::Invalid("read bounds"));
        }
        if cancel.is_cancelled() {
            return Err(CacheError::Cancelled);
        }
        let local = CancellationToken::new();
        let finished = CancellationToken::new();
        let (reply, receive) = oneshot::channel();
        let (id, source, operation, prefetch) = {
            let mut gate = lock(&self.shared.gate);
            let mut core = lock(&self.life.core);
            if gate.closing || core.closing {
                return Err(CacheError::Closed);
            }
            if gate.requests.iter().sum::<usize>() >= MAX_REQUESTS
                || gate.requests[priority.index()] >= priority.capacity()
            {
                return Err(CacheError::Busy);
            }
            let source = core.source.clone().ok_or(CacheError::Closed)?;
            let id = gate.next_id.checked_add(1).ok_or(CacheError::Busy)?;
            gate.next_id = id;
            gate.requests[priority.index()] += 1;
            core.active += 1;
            let prefetch = (priority == Priority::Prefetch).then(|| core.prefetch.clone());
            (
                id,
                source,
                Operation {
                    shared: self.shared.clone(),
                    reader: self.life.clone(),
                    priority,
                },
                prefetch,
            )
        };
        let task = ReadTask {
            receive: Some(receive),
            cancel: local.clone(),
        };
        let from = (start % CHUNK_SIZE as u64) as usize;
        let len = (end - start).min((CHUNK_SIZE - from) as u64) as usize;
        if start == end {
            let buffer = ReadBuffer {
                chunk: Arc::new(Chunk {
                    bytes: Vec::new(),
                    _memory: None,
                }),
                from: 0,
                len: 0,
                _operation: operation,
            };
            drop(source);
            let _ = reply.send((
                Ok(buffer),
                ReadObservation {
                    request_id: id,
                    ..Default::default()
                },
            ));
            return Ok(task);
        }
        let request = Request {
            id,
            admitted: std::time::Instant::now(),
            source,
            manifest: self.manifest().clone(),
            index: start / CHUNK_SIZE as u64,
            from,
            len,
            priority,
            cancel: local,
            external: cancel,
            prefetch,
            finished,
            reply,
            operation,
        };
        self.tx.try_send(request).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => CacheError::Busy,
            mpsc::error::TrySendError::Closed(_) => CacheError::Closed,
        })?;
        Ok(task)
    }

    /// Seek/replacement invalidates only this reader's previous prefetch window. Explicit reads
    /// and another reader sharing a chunk remain live; the next prefetch uses a new token.
    pub fn cancel_prefetch(&self) {
        let mut core = lock(&self.life.core);
        core.prefetch.cancel();
        core.prefetch = CancellationToken::new();
    }
    pub fn begin_close(&self) {
        self.life.begin_close();
    }
    pub async fn close(&self) -> CacheResult<()> {
        self.life.close().await
    }
}

impl Drop for CacheReader {
    fn drop(&mut self) {
        self.begin_close();
    }
}

pub struct ReadTask {
    receive: Option<oneshot::Receiver<(CacheResult<ReadBuffer>, ReadObservation)>>,
    cancel: CancellationToken,
}

impl ReadTask {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancel.clone()
    }
    pub async fn wait(self) -> CacheResult<ReadBuffer> {
        self.wait_observed().await.0
    }

    /// Preserve measurements on error. No bytes, paths, hashes or tickets are
    /// retained by the observation, and only the buffer carries the read pin.
    pub async fn wait_observed(mut self) -> (CacheResult<ReadBuffer>, ReadObservation) {
        let Some(receive) = self.receive.take() else {
            return (Err(CacheError::Closed), ReadObservation::default());
        };
        let Ok((result, observation)) = receive.await else {
            return (Err(CacheError::Worker), ReadObservation::default());
        };
        match result {
            Ok(_) if self.cancel.is_cancelled() => (Err(CacheError::Cancelled), observation),
            Ok(buffer) => {
                // A shared job can have observers from different peers. Check
                // the individual reader after dequeue, including queued hits.
                let access = buffer.check_access();
                (access.map(|()| buffer), observation)
            }
            result => (result, observation),
        }
    }
}
impl Drop for ReadTask {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

pub(crate) struct Chunk {
    pub bytes: Vec<u8>,
    pub _memory: Option<Arc<Memory>>,
}

/// The returned slice owns its resident reservation and reader pin. Copy/write it into the
/// caller's separately budgeted destination, then drop it before awaiting reader.close().
pub struct ReadBuffer {
    pub(crate) chunk: Arc<Chunk>,
    pub(crate) from: usize,
    pub(crate) len: usize,
    pub(crate) _operation: Operation,
}
impl ReadBuffer {
    fn check_access(&self) -> CacheResult<()> {
        let core = lock(&self._operation.reader.core);
        if let Some(Source::Remote(remote)) = core.source.as_deref()
            && !remote.cache_allowed()?
        {
            return Err(crate::peer::revoked().into());
        }
        Ok(())
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.chunk.bytes[self.from..self.from + self.len]
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}
impl AsRef<[u8]> for ReadBuffer {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}
