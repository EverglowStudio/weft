//! Provider transport bound to one host-issued attempt and route lease.
//! The caller must cancel the token on task cancellation or lease revocation.
//! Keep the host lease alive until every response and TCP stream has closed.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteLease {
    pub plugin_id: String,
    pub request_id: String,
    pub attempt: u64,
    pub lease_id: String,
    pub node_id: String,
    pub node_revision: String,
    pub engine_generation: u64,
    pub endpoint: RouteEndpoint,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteEndpoint {
    Direct,
    Mixed { address: std::net::SocketAddr },
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RouteClientError {
    #[error("invalid route lease or transport request")]
    Invalid,
    #[error("route lease was cancelled or revoked")]
    Cancelled,
    #[error("route transport failed")]
    Transport,
    #[error("route transport deadline exceeded")]
    Deadline,
    #[error("route response exceeds the requested byte limit")]
    TooLarge,
}

impl RouteLease {
    pub fn validate(&self) -> Result<(), RouteClientError> {
        for id in [
            &self.plugin_id,
            &self.request_id,
            &self.lease_id,
            &self.node_id,
            &self.node_revision,
        ] {
            if id.is_empty()
                || id.len() > 128
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
            {
                return Err(RouteClientError::Invalid);
            }
        }
        if self.attempt == 0 || self.engine_generation == 0 {
            return Err(RouteClientError::Invalid);
        }
        match self.endpoint {
            RouteEndpoint::Direct
                if self.node_id != "direct" || self.node_revision != "direct-v1" =>
            {
                return Err(RouteClientError::Invalid);
            }
            RouteEndpoint::Mixed { address }
                if !address.ip().is_loopback()
                    || address.port() == 0
                    || self.node_id == "direct" =>
            {
                return Err(RouteClientError::Invalid);
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod transport;
#[cfg(not(target_arch = "wasm32"))]
pub use transport::*;
