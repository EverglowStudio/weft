use crate::{
    CacheError, CacheLimits, CacheResult, CacheSnapshot, CancellationToken, MAX_PINS, Manifest,
    Priority, READ_RESERVATION,
    disk::{Disk, DiskCache, PinEntry},
    reader::Source,
};
use std::sync::{
    Arc, Mutex, MutexGuard, Weak,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use tokio::sync::Notify;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}

pub(crate) struct Gate {
    pub closing: bool,
    pub requests: [usize; 3],
    pub readers: Vec<Weak<ReaderLife>>,
    pub next_id: u64,
    pub error: Option<CacheError>,
}

pub(crate) struct Shared {
    pub gate: Mutex<Gate>,
    pub disk: Arc<DiskCache>,
    pub limits: CacheLimits,
    pub stop: CancellationToken,
    pub wake: Notify,
    pub resident: AtomicU64,
    pub low_resident: AtomicU64,
    pub pending_delivery: AtomicUsize,
    pub pending_low_delivery: AtomicUsize,
    pub pins: AtomicUsize,
    pub in_flight: AtomicUsize,
    pub maintenance: AtomicUsize,
    pub disk_bytes: AtomicU64,
    pub blocks: AtomicUsize,
}

impl Shared {
    pub fn snapshot(&self) -> CacheSnapshot {
        let gate = lock(&self.gate);
        CacheSnapshot {
            closing: gate.closing,
            requests: gate.requests.iter().sum(),
            in_flight: self.in_flight.load(Ordering::Acquire),
            resident_bytes: self.resident.load(Ordering::Acquire),
            pins: self.pins.load(Ordering::Acquire),
            disk_bytes: self.disk_bytes.load(Ordering::Acquire),
            cached_blocks: self.blocks.load(Ordering::Acquire),
            error: gate.error.clone(),
        }
    }

    pub fn record_error(&self, error: &CacheError) {
        if error.retained() {
            lock(&self.gate).error.get_or_insert_with(|| error.clone());
        }
    }

    pub fn begin_close(&self) {
        let mut gate = lock(&self.gate);
        gate.closing = true;
        self.stop.cancel();
        for reader in gate.readers.iter().filter_map(Weak::upgrade) {
            reader.begin_close();
        }
        self.wake.notify_one();
    }

    pub fn disk_stats(&self, disk: &Disk) {
        self.update_disk_stats(disk.bytes, disk.blocks());
    }

    pub fn update_disk_stats(&self, bytes: u64, blocks: usize) {
        self.disk_bytes.store(bytes, Ordering::Release);
        self.blocks.store(blocks, Ordering::Release);
    }

    /// Admission and pin acquisition are serialized with close and eviction.
    pub fn pin(self: &Arc<Self>, manifest: &Manifest) -> CacheResult<CachePin> {
        // This method belongs on a blocking worker. Never hold the admission gate while
        // waiting behind filesystem I/O; read_at/cancel/close need that gate immediately.
        let mut disk = self.disk.lock();
        let gate = lock(&self.gate);
        if gate.closing {
            return Err(CacheError::Closed);
        }
        if self.pins.load(Ordering::Acquire) >= MAX_PINS {
            return Err(CacheError::Busy);
        }
        let entry = disk.pin_entry(manifest)?;
        entry.count.fetch_add(1, Ordering::AcqRel);
        self.pins.fetch_add(1, Ordering::AcqRel);
        Ok(CachePin {
            inner: Arc::new(Pin {
                entry,
                shared: self.clone(),
            }),
        })
    }

    pub fn mark_undelivered(&self, priority: Priority) {
        self.pending_delivery.fetch_add(1, Ordering::AcqRel);
        if priority != Priority::Foreground {
            self.pending_low_delivery.fetch_add(1, Ordering::AcqRel);
        }
    }

    pub fn mark_delivered(&self, priority: Priority) {
        self.pending_delivery.fetch_sub(1, Ordering::AcqRel);
        if priority != Priority::Foreground {
            self.pending_low_delivery.fetch_sub(1, Ordering::AcqRel);
        }
        self.wake.notify_one();
    }

    pub fn try_reserve(
        self: &Arc<Self>,
        priority: Priority,
        running_total: usize,
        running_low: usize,
    ) -> ReserveOutcome {
        let _gate = lock(&self.gate);
        let resident = self.resident.load(Ordering::Acquire);
        let low = self.low_resident.load(Ordering::Acquire);
        let pending_total = self.pending_delivery.load(Ordering::Acquire);
        let pending_low = self.pending_low_delivery.load(Ordering::Acquire);
        let total_full = resident.saturating_add(READ_RESERVATION) > self.limits.resident_bytes;
        let low_full = priority != Priority::Foreground
            && low.saturating_add(READ_RESERVATION) > self.limits.resident_bytes / 2;
        if total_full {
            return if running_total > 0 || pending_total > 0 {
                ReserveOutcome::Wait
            } else {
                ReserveOutcome::Busy
            };
        }
        if low_full {
            return if running_low > 0 || pending_low > 0 {
                ReserveOutcome::Wait
            } else {
                ReserveOutcome::Busy
            };
        }
        self.resident.fetch_add(READ_RESERVATION, Ordering::AcqRel);
        if priority != Priority::Foreground {
            self.low_resident
                .fetch_add(READ_RESERVATION, Ordering::AcqRel);
        }
        ReserveOutcome::Reserved(Memory {
            shared: self.clone(),
            priority,
        })
    }
}

pub(crate) enum ReserveOutcome {
    Reserved(Memory),
    Wait,
    Busy,
}

/// A scoped retention claim on rebuildable bytes, never a durable dirty/publish record.
/// Clones share one claim; cache.close waits for the last clone to be dropped.
#[derive(Clone)]
pub struct CachePin {
    inner: Arc<Pin>,
}
struct Pin {
    entry: Arc<PinEntry>,
    shared: Arc<Shared>,
}

impl CachePin {
    pub fn manifest(&self) -> &Manifest {
        &self.inner.entry.manifest
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        self.entry.count.fetch_sub(1, Ordering::AcqRel);
        self.shared.pins.fetch_sub(1, Ordering::AcqRel);
        self.shared.wake.notify_one();
    }
}

pub(crate) struct ReaderCore {
    pub source: Option<Arc<Source>>,
    pub pin: Option<CachePin>,
    pub closing: bool,
    pub active: usize,
    pub prefetch: CancellationToken,
    pub error: Option<CacheError>,
}

pub(crate) struct ReaderLife {
    pub manifest: Manifest,
    pub core: Mutex<ReaderCore>,
    pub stop: CancellationToken,
    pub wake: Notify,
}

impl ReaderLife {
    pub fn begin_close(&self) {
        let mut core = lock(&self.core);
        core.closing = true;
        core.prefetch.cancel();
        self.stop.cancel();
        release(&mut core);
        self.wake.notify_waiters();
    }

    pub async fn close(&self) -> CacheResult<()> {
        self.begin_close();
        loop {
            let notified = self.wake.notified();
            {
                let core = lock(&self.core);
                if core.active == 0 && core.source.is_none() {
                    return core.error.clone().map_or(Ok(()), Err);
                }
            }
            notified.await;
        }
    }

    pub fn error(&self, error: &CacheError) {
        if error.retained() {
            lock(&self.core).error.get_or_insert_with(|| error.clone());
        }
    }
}

fn release(core: &mut ReaderCore) {
    if core.closing && core.active == 0 {
        // The final FileReader descriptor closes before its cache retention claim is released.
        core.source.take();
        core.pin.take();
    }
}

/// Retained by the queued/running request and then by its returned ReadBuffer.
pub(crate) struct Operation {
    pub shared: Arc<Shared>,
    pub reader: Arc<ReaderLife>,
    pub priority: Priority,
}

impl Operation {
    pub fn error(&self, error: &CacheError) {
        self.shared.record_error(error);
        self.reader.error(error);
    }
}

impl Drop for Operation {
    fn drop(&mut self) {
        {
            let mut gate = lock(&self.shared.gate);
            gate.requests[self.priority.index()] -= 1;
        }
        {
            let mut core = lock(&self.reader.core);
            core.active -= 1;
            release(&mut core);
        }
        self.reader.wake.notify_waiters();
        self.shared.wake.notify_one();
    }
}

pub(crate) struct Memory {
    shared: Arc<Shared>,
    pub(crate) priority: Priority,
}

impl Drop for Memory {
    fn drop(&mut self) {
        self.shared
            .resident
            .fetch_sub(READ_RESERVATION, Ordering::AcqRel);
        if self.priority != Priority::Foreground {
            self.shared
                .low_resident
                .fetch_sub(READ_RESERVATION, Ordering::AcqRel);
        }
        self.shared.wake.notify_one();
    }
}
