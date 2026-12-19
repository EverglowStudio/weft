//! Persistent, fail-closed outbound routes owned by the native platform host.
mod config;
mod controller;
mod engine;
mod rpc;
mod runtime;
mod subscription;

use crate::storage::{
    RouteCatalog, RouteCatalogState, RouteNode, RoutePool, RouteSubscription, TrojanNode,
};
pub use engine::{
    LaunchEngineRequest, LaunchedEngine, MIHOMO_ARCHIVE_SHA256, MIHOMO_ASSET, MIHOMO_VERSION,
    MihomoArtifact, RemoteRouteEngineHandle, RouteEngineConfig, RouteEngineLauncher,
};
pub use rpc::register;
pub use runtime::{
    AcquireRoute, DetachedRouteLease, MAX_QUEUED_LEASES, RoutePermit, RouteRuntime, RouteSelection,
    RouteStatus, StandbyRoutes, attach_routes, attach_routes_standby,
    attach_routes_standby_with_launcher, attach_routes_with_launcher, route_catalog,
    route_worker_failure, routes,
};
pub use subscription::{
    MAX_SUBSCRIPTION_BYTES, parse_subscription, public_name as public_route_name,
};
pub use weft_route_client::{
    CancellationToken, ProviderCapacity, RouteClient, RouteEndpoint, RouteLease,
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

impl From<crate::storage::RouteStoreError> for RouteError {
    fn from(error: crate::storage::RouteStoreError) -> Self {
        use crate::storage::RouteStoreError::*;
        match error {
            Invalid => Self::Invalid,
            Capacity => Self::Capacity,
            StaleAttempt => Self::StaleAttempt,
            NotFound => Self::Unavailable,
            Database | Schema => Self::Storage,
        }
    }
}

pub(super) fn connect_error(error: RouteError) -> weft_core::ConnectError {
    use RouteError::*;
    match error {
        Invalid => weft_core::ConnectError::invalid_argument(error.to_string()),
        Capacity => weft_core::ConnectError::resource_exhausted(error.to_string()),
        StaleAttempt => weft_core::ConnectError::aborted(error.to_string()),
        Cancelled => weft_core::ConnectError::canceled(error.to_string()),
        _ => weft_core::ConnectError::unavailable(error.to_string()),
    }
}

#[cfg(test)]
mod tests;
