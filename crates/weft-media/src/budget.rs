use crate::{
    COMPRESSED_BUDGET_BYTES, CancellationToken, DECODED_BUDGET_BYTES, Generation, MAX_IN_FLIGHT,
    MAX_PREFETCH_IN_FLIGHT, MAX_RESOURCES, MediaError, MediaResult, MediaSession, ResourceKind,
    WorkPriority,
    session::{ActiveWork, Core, Shared},
};
use bytes::Bytes;
use std::sync::Arc;
use tokio::sync::oneshot;

/// Reserve before allocating a candidate. Cancel requests disposal; it does not
/// return capacity. Call `finish` when the operation has drained, and drop this
/// lease only after the retained bytes/surface/GPU handle has actually been freed.
pub struct ResourceLease {
    pub(crate) shared: Arc<Shared>,
    pub(crate) id: u64,
    pub(crate) generation: Generation,
    pub(crate) kind: ResourceKind,
    pub(crate) bytes: u64,
    pub(crate) priority: WorkPriority,
    pub(crate) cancel: CancellationToken,
}

impl ResourceLease {
    pub fn generation(&self) -> Generation {
        self.generation
    }
    pub fn reserved_bytes(&self) -> u64 {
        self.bytes
    }
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }

    pub fn ensure_current(&self) -> MediaResult<()> {
        self.shared.ensure_current(self.generation)?;
        if self.cancel.is_cancelled() {
            Err(MediaError::Cancelled)
        } else {
            Ok(())
        }
    }

    /// Acknowledges actual operation completion, retaining its resident allocation.
    /// Even a stale/cancelled completion frees its work slot, never its byte budget.
    pub fn finish(&mut self) -> MediaResult<()> {
        let result = self.ensure_current();
        self.shared.finish_work(self);
        result
    }

    pub(crate) fn reduce_to(&mut self, bytes: u64) {
        assert!(bytes <= self.bytes);
        self.shared
            .release_bytes(self.kind, self.priority, self.bytes - bytes);
        self.bytes = bytes;
    }
}

impl Drop for ResourceLease {
    fn drop(&mut self) {
        self.shared.release(self);
    }
}

/// Bytes stay charged until this object is dropped. They may be retained as a
/// caller-owned compressed cache entry; no generation-stale bytes are exposed.
/// FFI adapters must retain the lease until their copied bytes have been disposed.
pub struct ReadBuffer {
    // Fields drop in declaration order: free the allocation before its accounting.
    pub(crate) bytes: Bytes,
    pub(crate) lease: ResourceLease,
}

impl ReadBuffer {
    pub fn generation(&self) -> Generation {
        self.lease.generation
    }
    pub fn bytes(&self) -> MediaResult<&[u8]> {
        self.lease.ensure_current()?;
        Ok(&self.bytes)
    }
    pub fn len(&self) -> usize {
        self.bytes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

/// Dropping the request cancels it. Its runner retains the reservation until
/// actual I/O finishes, even if the wait future or request has been abandoned.
pub struct ReadTask {
    pub(crate) receive: Option<oneshot::Receiver<MediaResult<ReadBuffer>>>,
    pub(crate) cancel: CancellationToken,
    pub(crate) cancel_on_drop: bool,
}

impl ReadTask {
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub async fn wait(mut self) -> MediaResult<ReadBuffer> {
        let buffer = self
            .receive
            .take()
            .ok_or(MediaError::Worker)?
            .await
            .map_err(|_| MediaError::Worker)??;
        buffer.lease.ensure_current()?;
        self.cancel_on_drop = false;
        Ok(buffer)
    }
}

impl Drop for ReadTask {
    fn drop(&mut self) {
        if self.cancel_on_drop {
            self.cancel.cancel();
        }
    }
}

impl MediaSession {
    pub fn reserve_resource(
        &self,
        generation: Generation,
        kind: ResourceKind,
        bytes: u64,
        priority: WorkPriority,
    ) -> MediaResult<ResourceLease> {
        self.shared.reserve(generation, kind, bytes, priority)
    }
}

impl Shared {
    pub(crate) fn reserve(
        self: &Arc<Self>,
        generation: Generation,
        kind: ResourceKind,
        bytes: u64,
        priority: WorkPriority,
    ) -> MediaResult<ResourceLease> {
        if bytes == 0 {
            return Err(MediaError::InvalidInput);
        }
        let mut core = self.lock();
        core.ensure_open()?;
        if generation != core.state.generation {
            return Err(MediaError::Stale);
        }
        let limit = match kind {
            ResourceKind::Compressed => COMPRESSED_BUDGET_BYTES,
            ResourceKind::Decoded => DECODED_BUDGET_BYTES,
        };
        let (used, prefetched) = usage(&core, kind);
        let no_capacity = bytes > limit
            || used > limit - bytes.min(limit)
            || core.active.len() >= MAX_IN_FLIGHT
            || core.state.budget.resources as usize >= MAX_RESOURCES;
        let prefetch_blocked = priority == WorkPriority::AdjacentPrefetch
            && (core.state.budget.prefetch_in_flight as usize >= MAX_PREFETCH_IN_FLIGHT
                || bytes > limit / 2
                || prefetched > limit / 2 - bytes.min(limit / 2));
        if no_capacity || prefetch_blocked {
            if priority == WorkPriority::Visible {
                // Cancel prefetch but do not reuse its slots/bytes before drain.
                for work in core.active.values() {
                    if work.priority == WorkPriority::AdjacentPrefetch {
                        work.cancel.cancel();
                    }
                }
            }
            return Err(MediaError::Busy);
        }
        let id = core.next_work;
        core.next_work = id.checked_add(1).ok_or(MediaError::Worker)?;
        let cancel = CancellationToken::new();
        core.active.insert(
            id,
            ActiveWork {
                cancel: cancel.clone(),
                priority,
            },
        );
        core.state.budget.in_flight += 1;
        core.state.budget.resources += 1;
        add_bytes(&mut core, kind, priority, bytes);
        if priority == WorkPriority::AdjacentPrefetch {
            core.state.budget.prefetch_in_flight += 1;
        }
        self.publish(&mut core);
        Ok(ResourceLease {
            shared: self.clone(),
            id,
            generation,
            kind,
            bytes,
            priority,
            cancel,
        })
    }

    pub(crate) fn finish_work(&self, resource: &ResourceLease) {
        let mut core = self.lock();
        if remove_work(&mut core, resource.id) {
            self.publish(&mut core);
        }
    }

    pub(crate) fn release_bytes(&self, kind: ResourceKind, priority: WorkPriority, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut core = self.lock();
        subtract_bytes(&mut core, kind, priority, bytes);
        self.publish(&mut core);
    }

    pub(crate) fn release(&self, resource: &ResourceLease) {
        let mut core = self.lock();
        remove_work(&mut core, resource.id);
        subtract_bytes(&mut core, resource.kind, resource.priority, resource.bytes);
        core.state.budget.resources -= 1;
        self.publish(&mut core);
    }
}

fn remove_work(core: &mut Core, id: u64) -> bool {
    let Some(work) = core.active.remove(&id) else {
        return false;
    };
    core.state.budget.in_flight -= 1;
    if work.priority == WorkPriority::AdjacentPrefetch {
        core.state.budget.prefetch_in_flight -= 1;
    }
    true
}

fn usage(core: &Core, kind: ResourceKind) -> (u64, u64) {
    match kind {
        ResourceKind::Compressed => (core.state.budget.compressed_bytes, core.prefetch_compressed),
        ResourceKind::Decoded => (core.state.budget.decoded_bytes, core.prefetch_decoded),
    }
}

fn add_bytes(core: &mut Core, kind: ResourceKind, priority: WorkPriority, bytes: u64) {
    let (used, prefetched) = counters(core, kind);
    *used += bytes;
    if priority == WorkPriority::AdjacentPrefetch {
        *prefetched += bytes;
    }
}

fn subtract_bytes(core: &mut Core, kind: ResourceKind, priority: WorkPriority, bytes: u64) {
    let (used, prefetched) = counters(core, kind);
    *used -= bytes;
    if priority == WorkPriority::AdjacentPrefetch {
        *prefetched -= bytes;
    }
}

fn counters(core: &mut Core, kind: ResourceKind) -> (&mut u64, &mut u64) {
    match kind {
        ResourceKind::Compressed => (
            &mut core.state.budget.compressed_bytes,
            &mut core.prefetch_compressed,
        ),
        ResourceKind::Decoded => (
            &mut core.state.budget.decoded_bytes,
            &mut core.prefetch_decoded,
        ),
    }
}
