//! Bounded comic archive pages over `weft-media`'s pinned, versioned byte sources.
//! Archive validation is separate from image decoding and presentation.

mod index;
mod page;
mod reader;
mod rules;
mod session;
mod task;
mod types;
mod zip;

#[cfg(all(feature = "native-libarchive", unix))]
mod native;

pub use page::{ArchivePageSource, PageBuffer};
pub use session::ArchiveSession;
pub use task::ArchiveTask;
pub use types::*;

#[cfg(all(feature = "native-libarchive", unix))]
pub use native::libarchive_version;

#[cfg(all(test, feature = "native-libarchive", unix))]
#[path = "../tests/native/rar5_directories.rs"]
mod rar5_directories;
