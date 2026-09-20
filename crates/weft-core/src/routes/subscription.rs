use super::{RouteCatalog, RouteError, RouteNode, RouteSubscription, TrojanNode};
use serde::Deserialize;
use std::{collections::BTreeSet, time::Duration};
use weft_storage::routes::{MAX_ROUTE_NODES, validate_route_id};

pub const MAX_SUBSCRIPTION_BYTES: usize = 1024 * 1024;

#[derive(Deserialize)]
struct Document {
    proxies: Vec<ClashNode>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct ClashNode {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    server: String,
    port: u16,
    password: String,
    sni: Option<String>,
    network: Option<String>,
    #[serde(default)]
    skip_cert_verify: bool,
    #[serde(default)]
    udp: bool,
    #[serde(default)]
    alpn: Vec<String>,
}

/// Parses only the supported node fields; all subscription-level policy is discarded.
/// Existing IDs retain their loopback port and enabled state across refreshes.
pub fn parse_subscription(
    existing: &RouteCatalog,
    subscription_id: &str,
    url: &str,
    bytes: &[u8],
    first_port: u16,
) -> Result<RouteCatalog, RouteError> {
    validate_route_id(subscription_id)?;
    validate_url(url)?;
    if bytes.len() > MAX_SUBSCRIPTION_BYTES || first_port == 0 {
        return Err(RouteError::Invalid);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| RouteError::Invalid)?;
    let options = serde_saphyr::options! {
        with_snippet: false,
        duplicate_keys: serde_saphyr::options::DuplicateKeyPolicy::Error,
        budget: serde_saphyr::budget! {
            max_reader_input_bytes: Some(MAX_SUBSCRIPTION_BYTES),
            max_depth: 24,
            max_documents: 1,
            max_nodes: 100_000,
            max_events: 200_000,
            max_total_scalar_bytes: 2 * MAX_SUBSCRIPTION_BYTES,
        },
    };
    let document: Document =
        serde_saphyr::from_str_with_options(text, options).map_err(|_| RouteError::Invalid)?;
    if document.proxies.is_empty() || document.proxies.len() > MAX_ROUTE_NODES {
        return Err(RouteError::Invalid);
    }
    let mut catalog = existing.clone();
    catalog
        .nodes
        .retain(|node| node.subscription_id != subscription_id);
    let mut ports: BTreeSet<_> = existing.nodes.iter().map(|node| node.mixed_port).collect();
    let mut names = BTreeSet::new();
    for node in document.proxies {
        if node.kind != "trojan"
            || node
                .network
                .as_deref()
                .is_some_and(|network| network != "tcp")
            || !names.insert(node.name.clone())
        {
            return Err(RouteError::Invalid);
        }
        let id = format!(
            "node-{}",
            blake3::hash(format!("{subscription_id}\0{}", node.name).as_bytes()).to_hex()
        );
        let prior = existing.nodes.iter().find(|node| node.id == id);
        let mixed_port = match prior {
            Some(node) => node.mixed_port,
            None => {
                let port = (first_port..=u16::MAX)
                    .find(|port| !ports.contains(port))
                    .ok_or(RouteError::Capacity)?;
                ports.insert(port);
                port
            }
        };
        let profile = TrojanNode {
            server: node.server,
            port: node.port,
            password: node.password,
            sni: node.sni,
            skip_cert_verify: node.skip_cert_verify,
            udp: node.udp,
            alpn: node.alpn,
        };
        let profile_bytes = serde_json::to_vec(&profile).map_err(|_| RouteError::Invalid)?;
        catalog.nodes.push(RouteNode {
            id,
            subscription_id: subscription_id.to_owned(),
            name: node.name,
            revision: blake3::hash(&profile_bytes).to_hex().to_string(),
            mixed_port,
            enabled: prior.is_none_or(|node| node.enabled),
            trojan: profile,
        });
    }
    catalog.nodes.sort_by(|a, b| a.id.cmp(&b.id));
    catalog
        .subscriptions
        .retain(|subscription| subscription.id != subscription_id);
    catalog.subscriptions.push(RouteSubscription {
        id: subscription_id.to_owned(),
        url: url.to_owned(),
        revision: blake3::hash(bytes).to_hex().to_string(),
    });
    // A removed selected node cannot silently select another exit.
    let remaining: BTreeSet<_> = catalog.nodes.iter().map(|node| &node.id).collect();
    catalog
        .pools
        .retain(|pool| remaining.contains(&pool.selected_node));
    for pool in &mut catalog.pools {
        pool.node_ids.retain(|id| remaining.contains(id));
    }
    catalog.validate()?;
    Ok(catalog)
}

fn validate_url(value: &str) -> Result<reqwest::Url, RouteError> {
    let url = reqwest::Url::parse(value).map_err(|_| RouteError::Invalid)?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || value.len() > 8192
    {
        return Err(RouteError::Invalid);
    }
    Ok(url)
}

/// Explicit direct refresh, regardless of HTTP_PROXY/HTTPS_PROXY/NO_PROXY.
/// The total deadline covers redirects and the bounded body, regardless of Content-Type.
pub async fn refresh_subscription(
    url: &str,
    cancellation: &super::CancellationToken,
) -> Result<Vec<u8>, RouteError> {
    let url = validate_url(url)?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(20))
        .build()
        .map_err(|_| RouteError::Subscription)?;
    let fetch = async {
        let mut url = url;
        for redirects in 0..=2 {
            let mut response = client
                .get(url.clone())
                .send()
                .await
                .map_err(|_| RouteError::Subscription)?;
            if response.status().is_redirection() {
                if redirects == 2 {
                    return Err(RouteError::Subscription);
                }
                let location = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .ok_or(RouteError::Subscription)?;
                url = validate_url(
                    url.join(location)
                        .map_err(|_| RouteError::Subscription)?
                        .as_str(),
                )?;
                continue;
            }
            if !response.status().is_success()
                || response
                    .content_length()
                    .is_some_and(|length| length > MAX_SUBSCRIPTION_BYTES as u64)
            {
                return Err(RouteError::Subscription);
            }
            let mut bytes = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| RouteError::Subscription)?
            {
                if chunk.len() > MAX_SUBSCRIPTION_BYTES - bytes.len() {
                    return Err(RouteError::Subscription);
                }
                bytes.extend_from_slice(&chunk);
            }
            return Ok(bytes);
        }
        Err(RouteError::Subscription)
    };
    tokio::select! { biased;
        _ = cancellation.cancelled() => Err(RouteError::Cancelled),
        result = tokio::time::timeout(Duration::from_secs(20), fetch) => result.map_err(|_| RouteError::Subscription)?,
    }
}
