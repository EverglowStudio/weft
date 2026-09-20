use crate::{BoxFuture, CancellationToken, MediaError, MediaResult, SourceDescriptor};
use bytes::Bytes;
use uniffi_core::async_runtime::{SendOutsideWasm, SyncOutsideWasm};

pub struct SourceRead {
    pub source: SourceDescriptor,
    pub bytes: Bytes,
}

/// Byte-only host adaptation. WASM implementations may retain realm-local JS
/// objects. Rust owns admission, generations and cancellation. Every read checks
/// the pinned version before and after I/O and returns exactly `length` bytes.
///
/// Implementations must drain their actual I/O before resolving, including after
/// cancellation. They may allocate at most one 256 KiB source block per call;
/// copying across FFI/WASM and decoder-owned buffers require separate accounting.
pub trait MediaSource: SendOutsideWasm + SyncOutsideWasm + 'static {
    fn descriptor(&self) -> SourceDescriptor;

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>>;

    /// Resolve only once the same stable channel has renewed access to exactly
    /// the pinned source. The session validates the returned descriptor.
    fn renew(&self, _cancel: CancellationToken) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async { Err(MediaError::Unsupported) })
    }

    /// Idempotent; resolve after the source's descriptors/host handles are closed.
    /// No session reads remain when this is called. Preserve cleanup errors.
    fn close(&self) -> BoxFuture<'_, MediaResult<()>>;
}
