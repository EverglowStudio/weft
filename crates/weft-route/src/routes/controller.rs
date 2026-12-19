use super::{
    MIHOMO_VERSION, RouteCatalog, RouteError,
    config::{self, ControllerEndpoint},
};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const MAX_CONTROL_BYTES: usize = 1024 * 1024;

pub(super) struct Controller {
    base_url: String,
    secret: String,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct Connections {
    #[serde(deserialize_with = "connection_list")]
    connections: Vec<Connection>,
}

fn connection_list<'de, D>(deserializer: D) -> Result<Vec<Connection>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    // Mihomo v1.19.31 serializes the empty tracker slice as JSON null.
    Option::<Vec<Connection>>::deserialize(deserializer).map(Option::unwrap_or_default)
}
#[derive(Deserialize)]
struct Connection {
    id: String,
    metadata: Metadata,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    inbound_name: String,
    inbound_port: String,
}

impl Controller {
    pub(super) fn from_endpoint(
        endpoint: &ControllerEndpoint,
        secret: String,
    ) -> Result<Self, RouteError> {
        match endpoint {
            ControllerEndpoint::Tcp(address) => {
                if !address.ip().is_loopback() || address.port() == 0 {
                    return Err(RouteError::Invalid);
                }
                Ok(Self {
                    base_url: format!("http://{address}"),
                    secret,
                    client: reqwest::Client::builder()
                        .no_proxy()
                        // Only loopback HTTP is used; platform certificate roots are unnecessary.
                        .tls_certs_only([])
                        .retry(reqwest::retry::never())
                        .redirect(reqwest::redirect::Policy::none())
                        .timeout(Duration::from_secs(2))
                        .build()
                        .map_err(|_| RouteError::Controller)?,
                })
            }
            #[cfg(unix)]
            ControllerEndpoint::Unix(path) => {
                if std::os::unix::net::SocketAddr::from_pathname(path).is_err() {
                    return Err(RouteError::Invalid);
                }
                Ok(Self {
                    base_url: "http://localhost".to_owned(),
                    secret,
                    client: reqwest::Client::builder()
                        .no_proxy()
                        .unix_socket(path.as_path())
                        .tls_certs_only([])
                        .retry(reqwest::retry::never())
                        .redirect(reqwest::redirect::Policy::none())
                        .timeout(Duration::from_secs(2))
                        .build()
                        .map_err(|_| RouteError::Controller)?,
                })
            }
        }
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Option<Value>, RouteError> {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.base_url))
            .bearer_auth(&self.secret);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let mut response = request.send().await.map_err(|_| RouteError::Controller)?;
        if !response.status().is_success() {
            return Err(RouteError::Controller);
        }
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(None);
        }
        if response
            .content_length()
            .is_some_and(|length| length > MAX_CONTROL_BYTES as u64)
        {
            return Err(RouteError::Controller);
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| RouteError::Controller)? {
            if chunk.len() > MAX_CONTROL_BYTES - bytes.len() {
                return Err(RouteError::Controller);
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|_| RouteError::Controller)
    }

    pub(super) async fn ready(&self, catalog: &RouteCatalog) -> Result<(), RouteError> {
        let version = self
            .request(Method::GET, "/version", None)
            .await?
            .ok_or(RouteError::Controller)?;
        if version.get("version").and_then(Value::as_str) != Some(MIHOMO_VERSION) {
            return Err(RouteError::Artifact);
        }
        for node in &catalog.nodes {
            self.check_group(&node.id, false).await?;
            let handshake = async {
                let mut stream = tokio::net::TcpStream::connect((
                    std::net::Ipv4Addr::LOCALHOST,
                    node.mixed_port,
                ))
                .await
                .map_err(|_| RouteError::Controller)?;
                stream
                    .write_all(&[5, 1, 0])
                    .await
                    .map_err(|_| RouteError::Controller)?;
                let mut reply = [0; 2];
                stream
                    .read_exact(&mut reply)
                    .await
                    .map_err(|_| RouteError::Controller)?;
                if reply != [5, 0] {
                    return Err(RouteError::Controller);
                }
                Ok(())
            };
            tokio::time::timeout(Duration::from_secs(2), handshake)
                .await
                .map_err(|_| RouteError::Controller)??;
        }
        Ok(())
    }

    async fn check_group(&self, node_id: &str, enabled: bool) -> Result<(), RouteError> {
        let group = self
            .request(
                Method::GET,
                &format!("/proxies/{}", config::group_name(node_id)),
                None,
            )
            .await?
            .ok_or(RouteError::Controller)?;
        let selected = if enabled {
            config::proxy_name(node_id)
        } else {
            "REJECT".to_owned()
        };
        if group.get("type").and_then(Value::as_str) != Some("Selector")
            || group.get("now").and_then(Value::as_str) != Some(selected.as_str())
            || group.get("all") != Some(&json!(["REJECT", config::proxy_name(node_id)]))
        {
            return Err(RouteError::Controller);
        }
        Ok(())
    }

    pub(super) async fn select(&self, node_id: &str, enabled: bool) -> Result<(), RouteError> {
        let selected = if enabled {
            config::proxy_name(node_id)
        } else {
            "REJECT".to_owned()
        };
        self.request(
            Method::PUT,
            &format!("/proxies/{}", config::group_name(node_id)),
            Some(json!({"name": selected})),
        )
        .await?;
        self.check_group(node_id, enabled).await
    }

    /// Best-effort tracker cleanup, never proof that an outbound dial has ended.
    /// The caller must terminate and reap the lease's process after this returns.
    pub(super) async fn reject_tracked(
        &self,
        node_id: &str,
        mixed_port: u16,
    ) -> Result<(), RouteError> {
        self.select(node_id, false).await?;
        let drain = async {
            let snapshot = self
                .request(Method::GET, "/connections", None)
                .await?
                .ok_or(RouteError::Controller)?;
            let snapshot: Connections =
                serde_json::from_value(snapshot).map_err(|_| RouteError::Controller)?;
            let matching: Vec<_> = snapshot
                .connections
                .into_iter()
                .filter(|connection| {
                    connection.metadata.inbound_name == config::inbound_name(node_id)
                        || connection.metadata.inbound_port == mixed_port.to_string()
                })
                .collect();
            for connection in matching {
                let id =
                    uuid::Uuid::parse_str(&connection.id).map_err(|_| RouteError::Controller)?;
                self.request(Method::DELETE, &format!("/connections/{id}"), None)
                    .await?;
            }
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(5), drain)
            .await
            .map_err(|_| RouteError::Controller)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_connections_response_accepts_null_and_empty_list() {
        for value in [json!({"connections": null}), json!({"connections": []})] {
            assert!(
                serde_json::from_value::<Connections>(value)
                    .unwrap()
                    .connections
                    .is_empty()
            );
        }
        for value in [
            json!({}),
            json!({"connections": {}}),
            json!({"connections": [null]}),
        ] {
            assert!(serde_json::from_value::<Connections>(value).is_err());
        }
    }
}
