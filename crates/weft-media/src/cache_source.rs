use crate::{
    BoxFuture, CancellationToken, MediaError, MediaResult, MediaSource, READ_BLOCK_BYTES,
    ReadChannel, Representation, SourceDescriptor, SourceIdentity, SourceRead,
};
use weft_core::files::FileError;
use weft_file_cache::{CacheError, CacheReader, Priority};

/// Owns one real `weft-file-cache` reader, including its fixed manifest and retention claim.
/// The host still owns the shared FileCache and closes it after its consumers.
pub struct CacheSource {
    reader: CacheReader,
    descriptor: SourceDescriptor,
}

impl CacheSource {
    /// Adopt an already-open local or remote reader without reading content.
    /// Derived content must explicitly preserve its original source identity.
    pub fn new(reader: CacheReader, representation: Representation) -> MediaResult<Self> {
        let manifest = reader.manifest();
        let descriptor = SourceDescriptor {
            identity: SourceIdentity::Cas {
                hash: manifest.hash.clone(),
            },
            size: manifest.size,
            representation,
            channel: ReadChannel::Pinned,
        };
        descriptor.validate()?;
        Ok(Self { reader, descriptor })
    }
}

impl MediaSource for CacheSource {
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
            let end = offset
                .checked_add(length as u64)
                .ok_or(MediaError::InvalidInput)?;
            if length > READ_BLOCK_BYTES || end > self.descriptor.size {
                return Err(MediaError::InvalidInput);
            }

            let mut output = Vec::with_capacity(length);
            loop {
                // `weft-file-cache` returns only the first verified block's intersecting slice.
                // Its owned scheduler drains even if this wait future is dropped.
                // Do not select/drop the wait just because cancellation was requested.
                let buffer = self
                    .reader
                    .read_at(
                        offset + output.len() as u64,
                        end,
                        Priority::Foreground,
                        cancel.clone(),
                    )
                    .map_err(cache_error)?
                    .wait()
                    .await
                    .map_err(cache_error)?;
                if cancel.is_cancelled() {
                    return Err(MediaError::Cancelled);
                }
                let remaining = length - output.len();
                if buffer.len() > remaining || (remaining > 0 && buffer.is_empty()) {
                    return Err(MediaError::Integrity);
                }
                output.extend_from_slice(buffer.as_slice());
                // Return `weft-file-cache`'s resident budget and operation before requesting another
                // block. The separately bounded output belongs to the media caller.
                drop(buffer);
                if cancel.is_cancelled() {
                    return Err(MediaError::Cancelled);
                }
                if output.len() == length {
                    return Ok(SourceRead {
                        source: self.descriptor.clone(),
                        bytes: output.into(),
                    });
                }
            }
        })
    }

    // `weft-file-cache` renews tickets internally on a miss. It has no explicit renewal API;
    // retain MediaSource's default Unsupported and the descriptor's Pinned channel.

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        // `weft-file-cache` stops admission, drains owned work and retains its first real error.
        // Dropping this waiter does not abandon reader shutdown or close the cache.
        Box::pin(async move { self.reader.close().await.map_err(cache_error) })
    }
}

fn cache_error(error: CacheError) -> MediaError {
    match error {
        CacheError::Closed => MediaError::Closed,
        CacheError::Busy => MediaError::Busy,
        CacheError::Cancelled => MediaError::Cancelled,
        CacheError::Invalid(_) => MediaError::InvalidInput,
        CacheError::Integrity(_) => MediaError::Integrity,
        CacheError::Worker => MediaError::Worker,
        CacheError::Source(error)
            if matches!(error.as_ref(), FileError::Task(_) | FileError::Worker(_)) =>
        {
            MediaError::Worker
        }
        CacheError::Io(_) | CacheError::Source(_) | CacheError::Http(_) => MediaError::Io,
    }
}
