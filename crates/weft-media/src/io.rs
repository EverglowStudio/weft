use crate::*;
use futures::FutureExt;
use std::{panic::AssertUnwindSafe, sync::Arc};
use tokio::sync::oneshot;

impl MediaSession {
    /// Admit immediately or return Busy; no unbounded queue of waiting callers.
    /// The detached runner keeps its budget until real source I/O has drained.
    pub fn read_at(
        &self,
        generation: Generation,
        offset: u64,
        length: usize,
        priority: WorkPriority,
    ) -> MediaResult<ReadTask> {
        self.start_read(generation, offset, length, priority, false)
    }

    /// Native sequential import. Uses a prefetch slot and the same session
    /// budget, cancellation and close barrier as a presentation read.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn read_for_download(
        &self,
        generation: Generation,
        offset: u64,
        length: usize,
    ) -> MediaResult<ReadTask> {
        self.start_read(
            generation,
            offset,
            length,
            WorkPriority::AdjacentPrefetch,
            true,
        )
    }

    fn start_read(
        &self,
        generation: Generation,
        offset: u64,
        length: usize,
        priority: WorkPriority,
        download: bool,
    ) -> MediaResult<ReadTask> {
        let descriptor = self.snapshot().source;
        let end = offset
            .checked_add(length as u64)
            .ok_or(MediaError::InvalidInput)?;
        let limit = if download {
            DOWNLOAD_WINDOW_BYTES
        } else {
            MAX_READ_BYTES
        };
        if length > limit || end > descriptor.size {
            return Err(MediaError::InvalidInput);
        }
        // Destination + one full source block, including an unaligned short slice.
        let assembly = if self.shared.source.assembles_segments() {
            length.min(READ_BLOCK_BYTES)
        } else {
            0
        };
        let reservation = (length + READ_BLOCK_BYTES + assembly) as u64;
        let mut lease =
            self.shared
                .reserve(generation, ResourceKind::Compressed, reservation, priority)?;
        let cancel = lease.cancel.clone();
        let source = self.shared.source.clone();
        let shared = self.shared.clone();
        let (reply, receive) = oneshot::channel();
        drop(weft_core::spawn(async move {
            let read_result = AssertUnwindSafe(read(
                source, descriptor, offset, length, download, &mut lease,
            ))
            .catch_unwind()
            .await
            .unwrap_or(Err(MediaError::Worker));
            let result = match read_result {
                Ok(bytes) => Ok(ReadBuffer { bytes, lease }),
                Err(error) => {
                    // Isolate superseded operations while retaining real drain
                    // failures before close can observe the last lease released.
                    shared.fail_operation(generation, error.clone());
                    drop(lease);
                    Err(error)
                }
            };
            // If abandoned, dropping this result frees bytes before their lease.
            let _ = reply.send(result);
        }));
        Ok(ReadTask {
            receive: Some(receive),
            cancel,
            cancel_on_drop: true,
        })
    }

    /// Renew the adapter's stable channel. This records transport renewal only;
    /// seamless presentation remains a separate backend capability/evidence.
    pub async fn renew_source(&self) -> MediaResult<()> {
        let state = self.snapshot();
        self.shared.ensure_current(state.generation)?;
        if !matches!(state.source.channel, ReadChannel::Renewable { .. }) {
            return Err(MediaError::Unsupported);
        }
        let mut lease = self.shared.reserve(
            state.generation,
            ResourceKind::Compressed,
            1,
            WorkPriority::Visible,
        )?;
        let guard = lease.cancellation().drop_guard();
        let shared = self.shared.clone();
        let source = self.shared.source.clone();
        let (reply, receive) = oneshot::channel();
        drop(weft_core::spawn(async move {
            let result = AssertUnwindSafe(async {
                lease.ensure_current()?;
                let descriptor = source.renew(lease.cancellation()).await?;
                if descriptor != state.source {
                    return Err(MediaError::SourceChanged);
                }
                lease.finish()?;
                shared.send(rules::Intent::Renewed(state.generation))
            })
            .catch_unwind()
            .await
            .unwrap_or(Err(MediaError::Worker));
            if let Err(error) = &result
                && !matches!(error, MediaError::Unsupported)
            {
                shared.fail_operation(state.generation, error.clone());
            }
            // Drop after actual renewal completion, not when the outer wait drops.
            drop(lease);
            let _ = reply.send(result);
        }));
        let result = receive.await.map_err(|_| MediaError::Worker)?;
        drop(guard);
        result
    }
}

async fn read(
    source: Arc<dyn MediaSource>,
    descriptor: SourceDescriptor,
    offset: u64,
    length: usize,
    download: bool,
    lease: &mut ResourceLease,
) -> MediaResult<bytes::Bytes> {
    lease.ensure_current()?;
    if download && let Some(read) = source.read_contiguous(offset, length, lease.cancellation()) {
        let chunk = read.await?;
        if chunk.source != descriptor {
            return Err(MediaError::SourceChanged);
        }
        if chunk.bytes.len() != length {
            return Err(MediaError::Integrity);
        }
        lease.ensure_current()?;
        lease.reduce_to(length as u64);
        lease.finish()?;
        return Ok(chunk.bytes);
    }
    let mut output = vec![0; length];
    let mut filled = 0;
    while filled < length {
        lease.ensure_current()?;
        let start = offset + filled as u64;
        let block_remaining = READ_BLOCK_BYTES - (start % READ_BLOCK_BYTES as u64) as usize;
        let count = (length - filled).min(block_remaining);
        // Deliberately do not select/drop this future on cancellation: the adapter
        // confirms actual I/O completion before the work slot can be reused.
        let chunk = source.read_at(start, count, lease.cancellation()).await?;
        if chunk.source != descriptor {
            return Err(MediaError::SourceChanged);
        }
        if chunk.bytes.len() != count {
            return Err(MediaError::Integrity);
        }
        lease.ensure_current()?;
        output[filled..filled + count].copy_from_slice(&chunk.bytes);
        filled += count;
    }
    lease.reduce_to(length as u64);
    lease.finish()?;
    Ok(output.into())
}
