//! Shared media source, control, generation and resource ownership.
//! Platform backends own their decoder, clock and surfaces; reports are observations,
//! never proof of playback produced by this crate itself.

mod backend;
mod budget;
pub mod images;
mod io;
mod session;
mod source;
mod types;

#[cfg(not(target_arch = "wasm32"))]
mod cache_source;
#[cfg(not(target_arch = "wasm32"))]
mod native;

pub use budget::{ReadBuffer, ReadTask, ResourceLease};
#[cfg(not(target_arch = "wasm32"))]
pub use cache_source::CacheSource;
#[cfg(unix)]
pub use native::LocalFileSource;
#[cfg(not(target_arch = "wasm32"))]
pub use native::PinnedFileSource;
pub use session::MediaSession;
pub use source::{MediaSource, SourceRead};
pub use types::*;
pub use uniffi_core::async_runtime::{BoxFuture, BoxStream, CancellationToken};
