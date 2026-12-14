//! Bounded native random reads of immutable Weft files, with a rebuildable disk cache.
//! The integration owner supplies the published hash/size and the existing authenticated Client.
//! This crate never writes dirty files, publishes CAS objects, or changes Item availability.
#![cfg(not(target_arch = "wasm32"))]

mod disk;
mod lifetime;
mod observation;
mod peer;
mod reader;
mod remote;
mod scheduler;
mod types;

pub use lifetime::CachePin;
pub use observation::{BlockObservation, ReadObservation};
pub use peer::ReadPeer;
pub use reader::{CacheReader, FileCache, ReadBuffer, ReadTask};
pub use types::{
    CacheCoverage, CacheError, CacheLimits, CacheResult, CacheSnapshot, ExactEviction, Priority,
};
pub use weft_core::{CancellationToken, files::Manifest};

pub const MAX_REQUESTS: usize = 256;
pub const MAX_FOREGROUND_REQUESTS: usize = 192;
pub const MAX_PREFETCH_REQUESTS: usize = 32;
pub const MAX_BACKGROUND_REQUESTS: usize = 32;
pub const MAX_READERS: usize = 1024;
pub const MAX_PINS: usize = 2048;
pub const MAX_IN_FLIGHT: usize = 16;
pub const MAX_BACKGROUND_IN_FLIGHT: usize = 2;
pub const MAX_PREFETCH_IN_FLIGHT: usize = 1;
/// One payload, a possible source/transport copy, and one bounded manifest page.
pub const READ_RESERVATION: u64 = 2 * weft_core::files::CHUNK_SIZE as u64 + 16 * 1024;
