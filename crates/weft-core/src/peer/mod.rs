//! Authenticated workspace discovery and bounded route ownership.
//!
//! Hosts persist `RouteConfig` alongside their existing deployment configuration.
//! Credentials and configured origins remain in the existing pairing store.
//! Discovery never writes trust, changes execution ownership, or replays calls.
mod config;
mod discovery;
mod runtime;
mod service;

pub use config::{CloudRoute, PeerScope, RouteConfig};
pub use discovery::{
    BONJOUR_SERVICE_TYPE, DiscoveryEvent, DiscoveryKind, MAX_ADDRESSES, MAX_CANDIDATES,
    MAX_DISCOVERY_QUEUE, MAX_ORIGIN_BYTES, MAX_SERVICE_ID_BYTES, MAX_TXT_BYTES,
};
pub use runtime::{
    ATTEMPT_TIMEOUT, HEALTH_INTERVAL, MAX_BACKOFF, RouteLease, RouteSession, SWITCHBACK_INTERVAL,
};
pub use service::PeerService;

/// All errors are finite categories, without addresses, credentials, or input text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RouteError {
    #[error("invalid peer configuration or discovery event")]
    InvalidInput,
    #[error("peer resource capacity reached")]
    Capacity,
    #[error("pairing is missing, disabled, or outside this scope")]
    PairingUnavailable,
    #[error("peer authentication failed")]
    Unauthenticated,
    #[error("peer scope was rejected")]
    ScopeMismatch,
    #[error("peer node identity does not match configuration")]
    NodeMismatch,
    #[error("peer service generation changed")]
    GenerationMismatch,
    #[error("peer attempt timed out")]
    Timeout,
    #[error("peer transport is unavailable")]
    Unavailable,
    #[error("route session is closed")]
    Closed,
    #[error("route worker stopped before cleanup completed")]
    WorkerStopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteKind {
    Lan,
    Cloud,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutePhase {
    Connecting,
    Connected,
    Reconnecting,
    Closed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteStatus {
    pub phase: RoutePhase,
    /// Changes when a verified route is installed or retired; never reused.
    pub generation: u64,
    /// The execution destination remains the configured LAN node on cloud routes.
    pub target_node_id: String,
    pub route: Option<RouteKind>,
    pub connected_node_id: Option<String>,
    pub service_generation: Option<String>,
    pub last_error: Option<RouteError>,
    pub candidates: u32,
    pub attempt_in_flight: bool,
}

fn component(value: &str) -> Result<(), RouteError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        Err(RouteError::InvalidInput)
    } else {
        Ok(())
    }
}

fn transport_error(error: crate::ConnectError) -> RouteError {
    match error.code {
        crate::ErrorCode::Unauthenticated => RouteError::Unauthenticated,
        crate::ErrorCode::PermissionDenied => RouteError::ScopeMismatch,
        crate::ErrorCode::DeadlineExceeded => RouteError::Timeout,
        _ => RouteError::Unavailable,
    }
}
