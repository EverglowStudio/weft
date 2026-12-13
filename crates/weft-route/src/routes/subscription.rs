use super::{RouteCatalog, RouteError, RouteNode, RouteSubscription, TrojanNode};
use crate::storage::{MAX_ROUTE_NODES, validate_route_id};
use serde::Deserialize;
use std::collections::BTreeSet;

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
    // Identity is derived from the original label above. Keep a nonempty, safe
    // label in storage without changing the ID, pool references or listener.
    for node in &mut catalog.nodes {
        if node.subscription_id == subscription_id
            && public_name(node, &catalog.subscriptions).is_none()
        {
            node.name.clone_from(&node.id);
        }
    }
    Ok(catalog)
}

/// Apply the same check to previously stored labels before listing them.
pub fn public_name<'a>(
    node: &'a RouteNode,
    subscriptions: &[RouteSubscription],
) -> Option<&'a str> {
    let name = &node.name;
    if name == &node.id
        || name.contains("://")
        || name.contains(&node.trojan.password)
        || name.contains(&node.trojan.server)
        || name.to_ascii_lowercase().contains("token=")
    {
        return None;
    }
    let feed = subscriptions
        .iter()
        .find(|feed| feed.id == node.subscription_id)?;
    let url = reqwest::Url::parse(&feed.url).ok()?;
    if url.query_pairs().any(|(key, value)| {
        key.to_ascii_lowercase().contains("token")
            && !value.is_empty()
            && name.contains(value.as_ref())
    }) {
        return None;
    }
    Some(name)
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
