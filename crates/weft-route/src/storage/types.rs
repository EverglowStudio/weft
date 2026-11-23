use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const MAX_ROUTE_NODES: usize = 256;
pub const MAX_ROUTE_POOLS: usize = 128;
pub const MAX_ROUTE_SUBSCRIPTIONS: usize = 32;
pub const MAX_ROUTE_REQUESTS: u64 = 4096;
pub const MAX_CATALOG_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum RouteStoreError {
    #[error("invalid route catalog or request")]
    Invalid,
    #[error("route attempt is stale or was already issued")]
    StaleAttempt,
    #[error("route catalog or attempt capacity reached")]
    Capacity,
    #[error("route node or pool not found")]
    NotFound,
    #[error("route database operation failed")]
    Database,
    #[error("route schema is unavailable or unsupported")]
    Schema,
}
impl From<sea_orm::DbErr> for RouteStoreError {
    fn from(_: sea_orm::DbErr) -> Self {
        Self::Database
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteSubscription {
    pub id: String,
    pub url: String,
    pub revision: String,
}

/// Only the verified Trojan TCP profile is representable. No dialer, transport or executable fields.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrojanNode {
    pub server: String,
    pub port: u16,
    pub password: String,
    pub sni: Option<String>,
    pub skip_cert_verify: bool,
    pub udp: bool,
    pub alpn: Vec<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteNode {
    pub id: String,
    pub subscription_id: String,
    pub name: String,
    pub revision: String,
    /// Stable listener used for catalog readiness; issued leases have isolated endpoints.
    pub mixed_port: u16,
    pub enabled: bool,
    pub trojan: TrojanNode,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoutePool {
    pub id: String,
    pub node_ids: Vec<String>,
    /// A fixed selection; changing it applies only after existing leases drain.
    pub selected_node: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteCatalog {
    pub direct_enabled: bool,
    pub subscriptions: Vec<RouteSubscription>,
    pub nodes: Vec<RouteNode>,
    pub pools: Vec<RoutePool>,
}
impl Default for RouteCatalog {
    fn default() -> Self {
        Self {
            direct_enabled: true,
            subscriptions: Vec::new(),
            nodes: Vec::new(),
            pools: Vec::new(),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct RouteCatalogState {
    /// The last configuration that passed engine readiness, not a liveness claim.
    pub active: RouteCatalog,
    pub candidate: Option<RouteCatalog>,
    /// Durable high-water mark of process and direct-epoch reservations.
    pub generation: u64,
}

pub fn validate_route_id(value: &str) -> Result<(), RouteStoreError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
    {
        Err(RouteStoreError::Invalid)
    } else {
        Ok(())
    }
}

impl RouteCatalog {
    pub fn validate(&self) -> Result<(), RouteStoreError> {
        if self.nodes.len() > MAX_ROUTE_NODES
            || self.pools.len() > MAX_ROUTE_POOLS
            || self.subscriptions.len() > MAX_ROUTE_SUBSCRIPTIONS
        {
            return Err(RouteStoreError::Capacity);
        }
        let mut subscriptions = BTreeSet::new();
        for subscription in &self.subscriptions {
            validate_route_id(&subscription.id)?;
            validate_route_id(&subscription.revision)?;
            if !subscription.url.starts_with("https://")
                || subscription.url.len() > 8192
                || !subscriptions.insert(&subscription.id)
            {
                return Err(RouteStoreError::Invalid);
            }
        }
        let mut nodes = BTreeSet::new();
        let mut ports = BTreeSet::new();
        for node in &self.nodes {
            validate_route_id(&node.id)?;
            validate_route_id(&node.revision)?;
            if node.id == "direct"
                || !subscriptions.contains(&node.subscription_id)
                || !nodes.insert(&node.id)
                || node.mixed_port == 0
                || !ports.insert(node.mixed_port)
                || node.name.is_empty()
                || node.name.len() > 256
                || node.name.chars().any(char::is_control)
            {
                return Err(RouteStoreError::Invalid);
            }
            let profile = &node.trojan;
            if !valid_host(&profile.server)
                || profile.port == 0
                || profile.password.is_empty()
                || profile.password.len() > 4096
                || profile.password.chars().any(char::is_control)
                || profile.sni.as_ref().is_some_and(|sni| !valid_host(sni))
                || profile.alpn.len() > 8
                || profile.alpn.iter().any(|value| {
                    value.is_empty()
                        || value.len() > 255
                        || !value.bytes().all(|b| b.is_ascii_graphic())
                })
            {
                return Err(RouteStoreError::Invalid);
            }
        }
        let mut pools = BTreeSet::new();
        for pool in &self.pools {
            validate_route_id(&pool.id)?;
            let members: BTreeSet<_> = pool.node_ids.iter().collect();
            if !pools.insert(&pool.id)
                || members.is_empty()
                || members.len() != pool.node_ids.len()
                || !members.contains(&pool.selected_node)
                || members.iter().any(|id| !nodes.contains(*id))
            {
                return Err(RouteStoreError::Invalid);
            }
        }
        Ok(())
    }
}

fn valid_host(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 253
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-.:".contains(&b))
}

// Secrets and subscription URLs deliberately have no Debug/Display implementation.
