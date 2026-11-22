//! The public plugin protocol and bounded Unix transport. No product storage.

// Match the platform's lint boundary for generated Connect/buffa code.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
pub use proto::weft::plugin::v1::*;

/// Single-version bootstrap value understood by pre-negotiation plugins.
pub const PROTOCOL_VERSION: u32 = 2;
pub const MIN_PROTOCOL_VERSION: u32 = 2;
pub const MAX_PROTOCOL_VERSION: u32 = 3;
/// Host-only Connect metadata on Open and on Cancel when an Open reply is lost.
/// It distinguishes sibling operations before the SDK has assigned a lease ID.
pub const OPERATION_HEADER: &str = "weft-plugin-operation";
pub const MAX_PROGRESS_BYTES: usize = 4096;
pub const MAX_PROGRESS_STAGES: u64 = 256;
pub const PROGRESS_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);
pub const MAX_PAGE_RECORDS: usize = 128;
pub const MAX_MANIFEST_METADATA_BYTES: usize = 16 * 1024;
pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
pub const MAX_ACTION_NAME_BYTES: usize = 128;
pub const MAX_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_IN_FLIGHT: usize = 8;
pub const PLUGIN_SLOTS: usize = 2;
pub const HOST_SLOTS: usize = 8;
pub const MAX_QUEUED: usize = 128;

mod validate;
pub use validate::*;

mod progress;
#[cfg(unix)]
pub use progress::ProgressReporter;
pub use progress::{ProgressValidator, check_progress, check_progress_frame};

#[cfg(feature = "route")]
pub mod route;

#[cfg(unix)]
mod runtime;
#[cfg(unix)]
pub use runtime::{
    Call, DiscoveryStream, Plugin, PluginStream, Server, UnixClient, UnixDiscoveryClient, connect,
    connect_services,
};
#[cfg(unix)]
pub use tokio_util::sync::CancellationToken;
