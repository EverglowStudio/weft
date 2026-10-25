use crate::{session::Shared, *};
use bytes::Bytes;
use std::sync::{Arc, Mutex, Weak};
use weft_media::{
    BoxFuture, CancellationToken, MediaError, MediaResult, MediaSource, READ_BLOCK_BYTES,
    ReadChannel, Representation, ResourceLease, SourceDescriptor, SourceIdentity, SourceRead,
};

pub(crate) struct PageData {
    // Keep encoded bytes charged until the last consumer/cache reference drops.
    pub bytes: Bytes,
    pub info: PageInfo,
    pub lease: ResourceLease,
}

/// A generation-checked handle to the encoded image, never decoded page pixels.
#[derive(Clone)]
pub struct PageBuffer {
    pub(crate) data: Arc<PageData>,
    pub(crate) owner: Weak<Shared>,
    pub(crate) generation: u64,
    pub(crate) cost: ReadCost,
}

impl PageBuffer {
    pub fn info(&self) -> &PageInfo {
        &self.data.info
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn cost(&self) -> &ReadCost {
        &self.cost
    }
    pub fn len(&self) -> usize {
        self.data.bytes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.data.bytes.is_empty()
    }

    pub fn bytes(&self) -> ArchiveResult<&[u8]> {
        self.owner
            .upgrade()
            .ok_or(MediaError::Closed)?
            .ensure(self.generation)?;
        self.data.lease.ensure_current()?;
        Ok(&self.data.bytes)
    }

    /// The resulting source retains this handle and its original compressed
    /// lease. Platform/FFI copies are separately charged by the image consumer.
    pub fn into_source(self) -> ArchiveResult<Arc<ArchivePageSource>> {
        self.bytes()?;
        let descriptor = SourceDescriptor {
            identity: SourceIdentity::Versioned {
                source_id: format!(
                    "archive-entry:{}:{}",
                    self.info().id.archive_key,
                    self.info().id.entry
                ),
                version: self.info().id.archive_key.clone(),
            },
            size: self.len() as u64,
            representation: Representation::Original,
            channel: ReadChannel::Pinned,
        };
        Ok(Arc::new(ArchivePageSource {
            descriptor,
            buffer: Mutex::new(Some(self)),
        }))
    }
}

/// Open with `MediaSession::open(page_source)`, then `weft_media::images` `ImageSession::open`.
/// Closing this source releases only its page handle, never the parent archive.
pub struct ArchivePageSource {
    descriptor: SourceDescriptor,
    buffer: Mutex<Option<PageBuffer>>,
}

impl MediaSource for ArchivePageSource {
    fn descriptor(&self) -> SourceDescriptor {
        self.descriptor.clone()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            let end = offset
                .checked_add(length as u64)
                .ok_or(MediaError::InvalidInput)?;
            if length > READ_BLOCK_BYTES
                || end > self.descriptor.size
                || (length > 0
                    && offset / READ_BLOCK_BYTES as u64 != (end - 1) / READ_BLOCK_BYTES as u64)
            {
                return Err(MediaError::InvalidInput);
            }
            let guard = self.buffer.lock().unwrap_or_else(|e| e.into_inner());
            let buffer = guard.as_ref().ok_or(MediaError::Closed)?;
            let bytes = buffer.bytes().map_err(|error| match error {
                ArchiveError::Media(error) => error,
                _ => MediaError::Integrity,
            })?;
            let bytes = Bytes::copy_from_slice(&bytes[offset as usize..end as usize]);
            // Navigation or parent close may race the copy on another thread.
            buffer.bytes().map_err(|error| match error {
                ArchiveError::Media(error) => error,
                _ => MediaError::Integrity,
            })?;
            if cancel.is_cancelled() {
                return Err(MediaError::Cancelled);
            }
            Ok(SourceRead {
                source: self.descriptor.clone(),
                bytes,
            })
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.buffer.lock().unwrap_or_else(|e| e.into_inner()).take();
            Ok(())
        })
    }
}
