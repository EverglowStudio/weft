//! The public plugin protocol and bounded Unix transport. No product storage.

// Match the platform's lint boundary for generated Connect/buffa code.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub use connectrpc::{ConnectError, ErrorCode, ErrorDetail};
pub use proto::weft::plugin::v1::*;

pub const PROTOCOL_VERSION: u32 = 4;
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
pub const MAX_QUEUED: usize = 128;

/// Connect error detail identifying a request-scoped capacity refusal.
pub const REQUEST_CAPACITY_DETAIL: &str = <RequestCapacity as buffa::MessageName>::FULL_NAME;
pub const REQUEST_DATA_LOSS_DETAIL: &str = <RequestDataLoss as buffa::MessageName>::FULL_NAME;
/// The provider recorded a terminal error for the serving instance.
pub const PROVIDER_FAILURE_DETAIL: &str = <ProviderFailure as buffa::MessageName>::FULL_NAME;
const TARGET_PERMISSION_DENIED_DETAIL: &str =
    <TargetPermissionDenied as buffa::MessageName>::FULL_NAME;

/// Report a confirmed denial for one target while the account is still authorized.
pub fn target_permission_denied(message: impl Into<String>) -> ConnectError {
    ConnectError::permission_denied(message).with_detail(ErrorDetail::from_message(
        TARGET_PERMISSION_DENIED_DETAIL,
        &TargetPermissionDenied::default(),
    ))
}

/// Whether the provider explicitly attributed a denial to this target.
pub fn is_target_permission_denied(error: &ConnectError) -> bool {
    error.code == ErrorCode::PermissionDenied
        && error
            .details
            .iter()
            .any(|d| d.type_url == TARGET_PERMISSION_DENIED_DETAIL)
}

/// The host sets this on every owned plugin executable. Independently started
/// development servers use the same setting for their process-wide admission.
pub const PLUGIN_SLOTS_ENV: &str = "WEFT_PLUGIN_SLOTS";

/// Concurrent provider work across a host and within one provider process.
/// File operations and directory listings each have a separate pool of this size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProviderCapacity {
    global: usize,
    per_provider: usize,
}

impl ProviderCapacity {
    pub const MAX: usize = 128;
    pub const DEFAULT: Self = Self {
        global: 12,
        per_provider: 4,
    };

    pub fn new(global: usize, per_provider: usize) -> Result<Self, ConnectError> {
        if !(1..=Self::MAX).contains(&global) || !(1..=global).contains(&per_provider) {
            return Err(ConnectError::invalid_argument(
                "provider capacity requires 1 <= per_provider <= global <= 128",
            ));
        }
        Ok(Self {
            global,
            per_provider,
        })
    }

    pub const fn global(self) -> usize {
        self.global
    }

    pub const fn per_provider(self) -> usize {
        self.per_provider
    }
}

impl Default for ProviderCapacity {
    fn default() -> Self {
        Self::DEFAULT
    }
}

mod skips;
pub use skips::SkipCounts;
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
    Call, DiscoveryStream, Plugin, PluginStream, ReadCredit, Server, UnixClient, connect,
    process_slots,
};
#[cfg(unix)]
pub use tokio_util::sync::CancellationToken;
