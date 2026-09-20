use super::{MAX_ADDRESSES, MAX_ORIGIN_BYTES, RouteError, component};
use crate::service::Owner;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use weft_storage::pairings::{PairingRecord, PairingRoute};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PeerScope {
    pub app_id: String,
    pub workspace_id: String,
}

impl PeerScope {
    pub fn validate(&self) -> Result<(), RouteError> {
        component(&self.app_id)?;
        component(&self.workspace_id)
    }
}

/// Explicit operator configuration, including stable identities. Persist this in
/// the host's private configuration; discovering a node never trusts it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    pub scope: PeerScope,
    pub target_node_id: String,
    pub lan_pairing_id: String,
    pub cloud: Option<CloudRoute>,
    /// Optional previously configured LAN origins, in addition to the pairing's
    /// origin. They use exactly the LAN pairing's TLS and bearer credentials.
    pub cached_lan_origins: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloudRoute {
    pub pairing_id: String,
    pub node_id: String,
}

pub(super) struct Credentials {
    pub lan: PairingRecord,
    pub cloud: Option<PairingRecord>,
}

impl Owner {
    /// Reserve this route's pairing IDs before restoring any fixed-address sync
    /// loops. Supply the same explicit configuration to RouteSession::open.
    pub async fn open_with_route(
        database_url: &str,
        config: &RouteConfig,
    ) -> Result<Arc<Self>, crate::ConnectError> {
        let keys = config
            .pairing_keys()
            .map_err(|_| crate::ConnectError::invalid_argument("invalid route configuration"))?;
        Self::open_with_route_pairings(database_url, keys).await
    }
}

impl RouteConfig {
    pub(super) fn pairing_keys(&self) -> Result<Vec<String>, RouteError> {
        self.validate()?;
        std::iter::once(&self.lan_pairing_id)
            .chain(self.cloud.as_ref().map(|v| &v.pairing_id))
            .map(|id| {
                crate::pairing::map_key(&self.scope.app_id, &self.scope.workspace_id, id)
                    .map_err(|_| RouteError::InvalidInput)
            })
            .collect()
    }
    pub fn validate(&self) -> Result<(), RouteError> {
        self.scope.validate()?;
        component(&self.target_node_id)?;
        component(&self.lan_pairing_id)?;
        if self.cached_lan_origins.len() >= MAX_ADDRESSES {
            return Err(RouteError::Capacity);
        }
        for origin in &self.cached_lan_origins {
            origin_shape(origin)?;
        }
        if let Some(cloud) = &self.cloud {
            component(&cloud.pairing_id)?;
            component(&cloud.node_id)?;
            if cloud.pairing_id == self.lan_pairing_id {
                return Err(RouteError::InvalidInput);
            }
        }
        Ok(())
    }

    pub(super) async fn credentials(&self, owner: &Owner) -> Result<Credentials, RouteError> {
        self.validate()?;
        let config = self.clone();
        let records = owner
            .storage(move |store| {
                Box::pin(async move {
                    let lan = store
                        .pairing_get(
                            &config.scope.app_id,
                            &config.scope.workspace_id,
                            &config.lan_pairing_id,
                        )
                        .await
                        .map_err(|_| crate::ConnectError::unavailable("pairing unavailable"))?;
                    let cloud = match &config.cloud {
                        Some(cloud) => store
                            .pairing_get(
                                &config.scope.app_id,
                                &config.scope.workspace_id,
                                &cloud.pairing_id,
                            )
                            .await
                            .map_err(|_| crate::ConnectError::unavailable("pairing unavailable"))?,
                        None => None,
                    };
                    Ok((lan, cloud))
                })
            })
            .await
            .map_err(|_| RouteError::PairingUnavailable)?;
        let lan = records.0.ok_or(RouteError::PairingUnavailable)?;
        let cloud = records.1;
        if self.cloud.is_some() && cloud.is_none() {
            return Err(RouteError::PairingUnavailable);
        }
        for record in std::iter::once(&lan).chain(cloud.iter()) {
            if !record.enabled {
                return Err(RouteError::PairingUnavailable);
            }
            record.validate().map_err(|_| RouteError::InvalidInput)?;
            // Validate TLS material using the actual Client, before spawning.
            let probe = crate::pairing::client(record).map_err(|_| RouteError::InvalidInput)?;
            probe.close().await;
        }
        // Bonjour never weakens a pairing to unauthenticated or plaintext LAN.
        // An explicitly configured SSH loopback can still be used as its seed.
        for origin in &self.cached_lan_origins {
            validate_origin(origin, &lan)?;
        }
        Ok(Credentials { lan, cloud })
    }
}

pub(super) fn origin_shape(origin: &str) -> Result<(), RouteError> {
    if origin.len() > MAX_ORIGIN_BYTES {
        return Err(RouteError::Capacity);
    }
    let uri: http::Uri = origin.parse().map_err(|_| RouteError::InvalidInput)?;
    if !matches!(uri.scheme_str(), Some("https" | "http"))
        || uri.authority().is_none()
        || uri.authority().is_some_and(|v| v.as_str().contains('@'))
        || uri.path() != "/"
        || uri.query().is_some()
        || origin.contains('#')
    {
        return Err(RouteError::InvalidInput);
    }
    Ok(())
}

pub(super) fn validate_origin(origin: &str, credentials: &PairingRecord) -> Result<(), RouteError> {
    origin_shape(origin)?;
    let mut record = credentials.clone();
    record.base_url = origin.to_owned();
    record.validate().map_err(|_| RouteError::InvalidInput)
}

pub(super) fn discovery_allowed(record: &PairingRecord) -> bool {
    record.route == PairingRoute::Https
}
