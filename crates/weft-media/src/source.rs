use crate::{BoxFuture, CancellationToken, MediaError, MediaResult, SourceDescriptor};
use bytes::Bytes;
use rust_runtime::{SendOutsideWasm, SyncOutsideWasm};

pub struct SourceRead {
    pub source: SourceDescriptor,
    pub bytes: Bytes,
}

/// Byte-only host adaptation. WASM implementations may retain realm-local JS
/// objects. Rust owns admission, generations and cancellation. Every read checks
/// the pinned version before and after I/O and returns exactly `length` bytes.
///
/// Implementations must drain their actual I/O before resolving, including after
/// cancellation. A random read may allocate at most one 256 KiB source block
/// plus an explicitly reserved assembly buffer for segmented inputs.
/// copying across FFI/WASM and decoder-owned buffers require separate accounting.
pub trait MediaSource: SendOutsideWasm + SyncOutsideWasm + 'static {
    fn descriptor(&self) -> SourceDescriptor;

    /// A segmented source can hold a response and a contiguous result at
    /// once. Reserve the extra result before admitting any physical reads.
    fn assembles_segments(&self) -> bool {
        false
    }

    /// Permit a decoder to reuse already validated, budgeted blocks within
    /// one generation. Local paths and access-controlled readers that must
    /// recheck each access keep this disabled.
    fn reuse_decoder_blocks(&self) -> bool {
        false
    }

    /// Byte offsets of fragment headers for a seekable, indexed source.
    /// A decoder may look ahead at these offsets under the normal prefetch
    /// budget. Offsets carry no media bytes or authorization.
    fn fragment_starts(&self) -> Vec<u64> {
        Vec::new()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, MediaResult<SourceRead>>;

    /// Contiguous sources can fill the reserved download window directly.
    /// Block-oriented sources are assembled by the session through read_at.
    /// Keep the same identity, cancellation and exact length contract.
    fn read_contiguous(
        &self,
        _offset: u64,
        _length: usize,
        _cancel: CancellationToken,
    ) -> Option<BoxFuture<'_, MediaResult<SourceRead>>> {
        None
    }

    /// Resolve only once the same stable channel has renewed access to exactly
    /// the pinned source. The session validates the returned descriptor.
    fn renew(&self, _cancel: CancellationToken) -> BoxFuture<'_, MediaResult<SourceDescriptor>> {
        Box::pin(async { Err(MediaError::Unsupported) })
    }

    /// Idempotent; resolve after the source's descriptors/host handles are closed.
    /// No session reads remain when this is called. Preserve cleanup errors.
    fn close(&self) -> BoxFuture<'_, MediaResult<()>>;
}
