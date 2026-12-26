use crate::{
    CancellationToken, Generation, MediaError, MediaResult, MediaSession, READ_BLOCK_BYTES,
    WorkPriority,
};
use std::sync::Arc;

/// Synchronous reader for dedicated native decoder threads. Clones share a
/// permanent interrupt. Create a fresh reader for an independently opened
/// decoder. Only the session owner commands seeks and closes the source.
#[derive(Clone)]
pub struct BlockingMediaReader {
    session: Arc<MediaSession>,
    stop: CancellationToken,
}

impl BlockingMediaReader {
    pub fn new(session: Arc<MediaSession>) -> Self {
        Self {
            session,
            stop: CancellationToken::new(),
        }
    }

    /// Wake all callers immediately, even if a transport is still draining.
    pub fn cancel(&self) {
        self.stop.cancel();
    }

    pub fn size(&self) -> u64 {
        self.session.snapshot().source.size
    }

    fn check(&self, generation: Generation) -> MediaResult<()> {
        self.session.shared.ensure_current(generation)?;
        if self.stop.is_cancelled() {
            return Err(MediaError::Cancelled);
        }
        Ok(())
    }

    /// Read up to the pinned EOF. On error discard the entire destination,
    /// including bytes copied before an interrupt. Never call on an executor
    /// thread. Entered Tokio contexts are rejected before any work is admitted.
    pub fn read_range(
        &self,
        generation: Generation,
        offset: u64,
        output: &mut [u8],
    ) -> MediaResult<usize> {
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(MediaError::InvalidInput);
        }
        self.check(generation)?;
        let remaining = self
            .size()
            .checked_sub(offset)
            .ok_or(MediaError::InvalidInput)?;
        let length = remaining.min(output.len() as u64) as usize;
        let mut filled = 0;
        while filled < length {
            self.check(generation)?;
            let start = offset + filled as u64;
            // Align with the session so an unaligned callback does not
            // produce an extra transport round trip per full block.
            let available = READ_BLOCK_BYTES - (start % READ_BLOCK_BYTES as u64) as usize;
            let count = available.min(length - filled);
            let task = self
                .session
                .read_at(generation, start, count, WorkPriority::Visible)?;
            let invalidated = task.cancel.clone();
            // Poll only the receipt and interrupts here. The session owns
            // asynchronous I/O and keeps its lease after this waiter drops.
            let buffer = futures::executor::block_on(async {
                tokio::select! {
                    biased;
                    _ = self.stop.cancelled() => Err(MediaError::Cancelled),
                    _ = invalidated.cancelled() => {
                        self.check(generation)?;
                        Err(MediaError::Cancelled)
                    }
                    result = task.wait() => result,
                }
            })?;
            output[filled..filled + count].copy_from_slice(buffer.bytes()?);
            filled += count;
        }
        self.check(generation)?;
        Ok(length)
    }
}
