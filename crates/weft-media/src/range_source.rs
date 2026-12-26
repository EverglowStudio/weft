use crate::{
    BoxFuture, CancellationToken, DOWNLOAD_WINDOW_BYTES, MediaError, MediaResult, MediaSource,
    READ_BLOCK_BYTES, ReadChannel, SourceDescriptor, SourceIdentity, SourceRead,
};
use bytes::Bytes;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::{Mutex, OnceCell};

/// A single identity-encoded response. The revision must come from the
/// response (e.g. a strong ETag), never from the requested version.
pub struct RangeResponse {
    pub status: u16,
    pub content_range: Option<String>,
    pub content_length: Option<u64>,
    pub revision: Option<String>,
    pub bytes: Bytes,
}

/// One controlled native channel, scoped to a single resource. The host owns
/// authorization, redirects, credentials and expiring URLs. Send conditional
/// requests where possible. Reject encoded bodies, ambiguous headers and
/// oversize bodies before buffering. Return only the status for non-206 errors
/// (leave other fields empty). Observe cancellation and drain I/O before return.
pub trait RangeUpstream: Send + Sync + 'static {
    fn read_range(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<RangeResponse>>;

    /// Replace transport access and report the newly resolved descriptor.
    /// Reads can overlap renewal. Never publish access to a different resource
    /// to concurrent readers, even transiently or after a failed renewal.
    fn renew(&self, _cancel: CancellationToken) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async { Err(MediaError::Unsupported) })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>>;
}

/// Native, non-CAS range source pinned to one validated version and length.
pub struct VersionedRangeSource {
    descriptor: SourceDescriptor,
    upstream: Arc<dyn RangeUpstream>,
    renewal: Mutex<()>,
    epoch: AtomicU64,
    closed: OnceCell<MediaResult<()>>,
}

impl VersionedRangeSource {
    pub fn new(
        descriptor: SourceDescriptor,
        upstream: Arc<dyn RangeUpstream>,
    ) -> MediaResult<Self> {
        descriptor.validate()?;
        let SourceIdentity::Versioned { source_id, version } = &descriptor.identity else {
            return Err(MediaError::InvalidInput);
        };
        if source_id.trim().is_empty()
            || version.trim().is_empty()
            || version.trim() != version
            || version.starts_with("W/")
            || version == "*"
        {
            return Err(MediaError::InvalidInput);
        }
        Ok(Self {
            descriptor,
            upstream,
            renewal: Mutex::new(()),
            epoch: AtomicU64::new(0),
            closed: OnceCell::new(),
        })
    }

    fn check(&self, cancel: &CancellationToken) -> MediaResult<()> {
        if self.closed.initialized() {
            Err(MediaError::Closed)
        } else if cancel.is_cancelled() {
            Err(MediaError::Cancelled)
        } else {
            Ok(())
        }
    }

    async fn refresh(&self, epoch: u64, cancel: CancellationToken) -> MediaResult<()> {
        self.check(&cancel)?;
        if !matches!(self.descriptor.channel, ReadChannel::Renewable { .. }) {
            return Err(MediaError::Unsupported);
        }
        // Only waiters may abandon the queue. The renewing owner must drain.
        let _guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(MediaError::Cancelled),
            guard = self.renewal.lock() => guard,
        };
        if self.epoch.load(Ordering::Acquire) == epoch {
            let renewed = self.upstream.renew(cancel.clone()).await?;
            if renewed != self.descriptor {
                return Err(MediaError::SourceChanged);
            }
            self.epoch.fetch_add(1, Ordering::Release);
        }
        self.check(&cancel)
    }

    async fn fetch(
        &self,
        offset: u64,
        length: usize,
        limit: usize,
        cancel: CancellationToken,
    ) -> MediaResult<Bytes> {
        self.check(&cancel)?;
        let end = offset
            .checked_add(length as u64)
            .ok_or(MediaError::InvalidInput)?;
        if end > self.descriptor.size || length > limit {
            return Err(MediaError::InvalidInput);
        }
        if length == 0 {
            return Ok(Bytes::new());
        }

        let epoch = self.epoch.load(Ordering::Acquire);
        let mut response = self
            .upstream
            .read_range(offset, length, cancel.clone())
            .await?;
        if matches!(response.status, 401 | 403)
            && matches!(self.descriptor.channel, ReadChannel::Renewable { .. })
        {
            drop(response);
            self.refresh(epoch, cancel.clone()).await?;
            response = self
                .upstream
                .read_range(offset, length, cancel.clone())
                .await?;
        }

        match response.status {
            206 => {}
            412 | 416 => return Err(MediaError::SourceChanged),
            200 => return Err(MediaError::Integrity),
            _ => return Err(MediaError::Io),
        }
        let SourceIdentity::Versioned { version, .. } = &self.descriptor.identity else {
            unreachable!("validated at construction")
        };
        if response.revision.as_ref() != Some(version) {
            return Err(MediaError::SourceChanged);
        }
        let expected = format!("bytes {offset}-{}/{}", end - 1, self.descriptor.size);
        if response.content_range.as_ref() != Some(&expected)
            || response.content_length != Some(length as u64)
            || response.bytes.len() != length
        {
            return Err(MediaError::Integrity);
        }
        self.check(&cancel)?;
        Ok(response.bytes)
    }
}

impl MediaSource for VersionedRangeSource {
    fn reuse_decoder_blocks(&self) -> bool {
        true
    }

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
            Ok(SourceRead {
                bytes: self.fetch(offset, length, READ_BLOCK_BYTES, cancel).await?,
                source: self.descriptor(),
            })
        })
    }

    fn read_contiguous(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> Option<BoxFuture<'_, MediaResult<SourceRead>>> {
        Some(Box::pin(async move {
            Ok(SourceRead {
                bytes: self
                    .fetch(offset, length, DOWNLOAD_WINDOW_BYTES, cancel)
                    .await?,
                source: self.descriptor(),
            })
        }))
    }

    fn renew(&self, cancel: CancellationToken) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async move {
            self.refresh(self.epoch.load(Ordering::Acquire), cancel)
                .await?;
            Ok(self.descriptor())
        })
    }

    fn close(&self) -> BoxFuture<'_, MediaResult<()>> {
        Box::pin(async move {
            self.closed
                .get_or_init(|| self.upstream.close())
                .await
                .clone()
        })
    }
}
