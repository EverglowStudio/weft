//! Persistent, fail-closed outbound routes owned by the native platform host.
mod config;
mod controller;
mod engine;
mod rpc;
mod runtime;
mod subscription;

pub use engine::{
    MIHOMO_ARCHIVE_SHA256, MIHOMO_ASSET, MIHOMO_VERSION, MihomoArtifact, RouteEngineConfig,
};
pub use runtime::{
    AcquireRoute, MAX_ACTIVE_LEASES, MAX_NODE_LEASES, MAX_PLUGIN_LEASES, MAX_QUEUED_LEASES,
    RoutePermit, RouteRuntime, RouteSelection, RouteStatus,
};
pub use subscription::{MAX_SUBSCRIPTION_BYTES, parse_subscription, refresh_subscription};
pub use weft_route_client::{CancellationToken, RouteClient, RouteEndpoint, RouteLease};
pub use weft_storage::routes::{
    RouteCatalog, RouteCatalogState, RouteNode, RoutePool, RouteSubscription, TrojanNode,
};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RouteError {
    #[error("invalid or unsupported route configuration")]
    Invalid,
    #[error("route or node is unavailable")]
    Unavailable,
    #[error("route request was cancelled")]
    Cancelled,
    #[error("route capacity reached")]
    Capacity,
    #[error("route attempt is stale")]
    StaleAttempt,
    #[error("route persistence failed")]
    Storage,
    #[error("route controller failed")]
    Controller,
    #[error("route engine artifact or version did not match the pinned release")]
    Artifact,
    #[error("route engine failed")]
    Engine,
    #[error("route engine shutdown failed")]
    Shutdown,
    #[error("route subscription refresh failed")]
    Subscription,
}

impl From<weft_storage::routes::RouteStoreError> for RouteError {
    fn from(error: weft_storage::routes::RouteStoreError) -> Self {
        use weft_storage::routes::RouteStoreError::*;
        match error {
            Invalid => Self::Invalid,
            Capacity => Self::Capacity,
            StaleAttempt => Self::StaleAttempt,
            NotFound => Self::Unavailable,
            Database | Schema => Self::Storage,
        }
    }
}

pub(super) fn connect_error(error: RouteError) -> crate::ConnectError {
    use RouteError::*;
    match error {
        Invalid => crate::ConnectError::invalid_argument(error.to_string()),
        Capacity => crate::ConnectError::resource_exhausted(error.to_string()),
        StaleAttempt => crate::ConnectError::aborted(error.to_string()),
        Cancelled => crate::ConnectError::canceled(error.to_string()),
        _ => crate::ConnectError::unavailable(error.to_string()),
    }
}

#[cfg(test)]
mod tests;
