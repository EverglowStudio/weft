use crate::{
    CancellationToken, Generation, MediaError, MediaResult, MediaSession, ResourceKind,
    WorkPriority, rules::Intent, session::Shared,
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
    pub(crate) bytes: u64,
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
        self.shared.finish(self, false)
    }

    pub(crate) fn reduce_to(&mut self, bytes: u64) {
        assert!(bytes <= self.bytes);
        let _ = self.shared.send(Intent::Shrink(self.id, bytes));
        self.bytes = bytes;
    }
}

impl Drop for ResourceLease {
    fn drop(&mut self) {
        let _ = self.shared.finish(self, true);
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

    /// Forward cancellation to the source, but keep waiting for its real I/O
    /// receipt. A parent retaining its own work slot can safely release it then.
    pub async fn wait_drained(self, stop: &CancellationToken) -> MediaResult<ReadBuffer> {
        let cancel = self.cancel.clone();
        let wait = self.wait();
        tokio::pin!(wait);
        tokio::select! {
            biased;
            result = &mut wait => result,
            _ = stop.cancelled() => {
                cancel.cancel();
                wait.await
            }
        }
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
