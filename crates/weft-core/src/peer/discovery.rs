use super::{PeerScope, RouteError, component, config::origin_shape};
use crate::proto::weft::peers::v1::PeerIdentity;
use std::collections::BTreeMap;

pub const BONJOUR_SERVICE_TYPE: &str = "_weft-peer._tcp";
pub const MAX_CANDIDATES: usize = 32;
pub const MAX_ADDRESSES: usize = 8;
pub const MAX_DISCOVERY_QUEUE: usize = 32;
pub const MAX_ORIGIN_BYTES: usize = 2048;
pub const MAX_SERVICE_ID_BYTES: usize = 512;
pub const MAX_TXT_BYTES: usize = 1024;

#[derive(Clone, Debug, PartialEq)]
pub struct DiscoveryEvent {
    /// Issued by RouteSession::begin_discovery, not by the platform bridge.
    pub generation: u64,
    /// Strictly increasing in a single browser generation, including removals.
    pub sequence: u64,
    pub kind: DiscoveryKind,
}

#[derive(Clone, Debug, PartialEq)]
pub enum DiscoveryKind {
    Resolved {
        /// Full service identity including domain/interface; never a display name.
        service_id: String,
        identity: PeerIdentity,
        origins: Vec<String>,
    },
    Removed {
        service_id: String,
    },
    /// A wakeup, not evidence that any particular route is reachable or failed.
    NetworkChanged,
    Failed,
}

impl DiscoveryEvent {
    pub fn validate(&self) -> Result<(), RouteError> {
        if self.generation == 0 || self.sequence == 0 {
            return Err(RouteError::InvalidInput);
        }
        match &self.kind {
            DiscoveryKind::Resolved {
                service_id,
                identity,
                origins,
            } => {
                service_key(service_id)?;
                validate_identity(identity)?;
                if origins.is_empty() || origins.len() > MAX_ADDRESSES {
                    return Err(RouteError::Capacity);
                }
                for origin in origins {
                    origin_shape(origin)?;
                    if !origin.starts_with("https://") {
                        return Err(RouteError::InvalidInput);
                    }
                }
            }
            DiscoveryKind::Removed { service_id } => service_key(service_id)?,
            DiscoveryKind::NetworkChanged | DiscoveryKind::Failed => {}
        }
        Ok(())
    }

    /// Decode bounded system DNS-SD bytes in Rust. Apple only copies the TXT,
    /// SRV hostname/port, browser generation, sequence, and service identity.
    pub fn bonjour_resolved(
        generation: u64,
        sequence: u64,
        service_id: String,
        txt: &[u8],
        hostname: &str,
        port: u16,
    ) -> Result<Self, RouteError> {
        if txt.len() > MAX_TXT_BYTES || hostname.len() > 254 {
            return Err(RouteError::Capacity);
        }
        if port == 0 {
            return Err(RouteError::InvalidInput);
        }
        let mut fields = BTreeMap::new();
        let mut remaining = txt;
        while let Some((&length, tail)) = remaining.split_first() {
            if length == 0 || tail.len() < length as usize {
                return Err(RouteError::InvalidInput);
            }
            let (field, rest) = tail.split_at(length as usize);
            let field = std::str::from_utf8(field).map_err(|_| RouteError::InvalidInput)?;
            let (key, value) = field.split_once('=').ok_or(RouteError::InvalidInput)?;
            let key = key.to_ascii_lowercase();
            if !matches!(key.as_str(), "app" | "workspace" | "node" | "generation")
                || fields.insert(key, value.to_owned()).is_some()
            {
                return Err(RouteError::InvalidInput);
            }
            remaining = rest;
        }
        let mut field = |key| fields.remove(key).ok_or(RouteError::InvalidInput);
        let identity = PeerIdentity {
            app_id: field("app")?,
            workspace_id: field("workspace")?,
            node_id: field("node")?,
            service_generation: field("generation")?,
            ..Default::default()
        };
        let hostname = hostname.strip_suffix('.').unwrap_or(hostname);
        // SRV supplies a DNS name, not an arbitrary URL or user information.
        if hostname.is_empty()
            || hostname.split('.').any(|label| {
                label.is_empty()
                    || label.len() > 63
                    || label.starts_with('-')
                    || label.ends_with('-')
                    || !label
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
        {
            return Err(RouteError::InvalidInput);
        }
        let event = Self {
            generation,
            sequence,
            kind: DiscoveryKind::Resolved {
                service_id,
                identity,
                origins: vec![format!("https://{hostname}:{port}")],
            },
        };
        event.validate()?;
        Ok(event)
    }
}

fn service_key(value: &str) -> Result<(), RouteError> {
    if value.len() > MAX_SERVICE_ID_BYTES {
        return Err(RouteError::Capacity);
    }
    if value.is_empty() || value.chars().any(char::is_control) {
        return Err(RouteError::InvalidInput);
    }
    Ok(())
}

pub(super) fn validate_identity(identity: &PeerIdentity) -> Result<(), RouteError> {
    PeerScope {
        app_id: identity.app_id.clone(),
        workspace_id: identity.workspace_id.clone(),
    }
    .validate()?;
    component(&identity.node_id)?;
    component(&identity.service_generation)
}

pub(super) fn matches_scope(identity: &PeerIdentity, scope: &PeerScope) -> bool {
    identity.app_id == scope.app_id && identity.workspace_id == scope.workspace_id
}
