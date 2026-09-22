//! The public plugin protocol and bounded Unix transport. No product storage.

// Match the platform's lint boundary for generated Connect/buffa code.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub use connectrpc::{ConnectError, ErrorCode};
pub use proto::weft::plugin::v1::*;

pub const PROTOCOL_VERSION: u32 = 1;
pub const MAX_PAGE_RECORDS: usize = 128;
pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
pub const MAX_ACTION_NAME_BYTES: usize = 128;
pub const MAX_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_IN_FLIGHT: usize = 8;
pub const PLUGIN_SLOTS: usize = 2;
pub const HOST_SLOTS: usize = 8;
pub const MAX_QUEUED: usize = 128;

mod validate;
pub use validate::*;

#[cfg(unix)]
mod runtime;
#[cfg(unix)]
pub use runtime::{Call, Plugin, PluginStream, Server, UnixClient, connect};
#[cfg(unix)]
pub use tokio_util::sync::CancellationToken;
