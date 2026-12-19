use super::{RouteCatalog, RouteError};
use serde_json::{Value, json};
use std::net::SocketAddr;
#[cfg(unix)]
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub(super) enum ControllerEndpoint {
    Tcp(SocketAddr),
    #[cfg(unix)]
    Unix(PathBuf),
}

pub(super) fn group_name(node_id: &str) -> String {
    format!("weft-group-{node_id}")
}
pub(super) fn proxy_name(node_id: &str) -> String {
    format!("weft-proxy-{node_id}")
}
pub(super) fn inbound_name(node_id: &str) -> String {
    format!("weft-in-{node_id}")
}

pub(super) fn generate(
    catalog: &RouteCatalog,
    controller: &ControllerEndpoint,
    secret: &str,
) -> Result<Vec<u8>, RouteError> {
    catalog.validate()?;
    match controller {
        ControllerEndpoint::Tcp(address) => {
            if !address.ip().is_loopback()
                || address.port() == 0
                || catalog
                    .nodes
                    .iter()
                    .any(|node| node.mixed_port == address.port())
            {
                return Err(RouteError::Invalid);
            }
        }
        #[cfg(unix)]
        ControllerEndpoint::Unix(path) => {
            let path_str = path.to_str().ok_or(RouteError::Invalid)?;
            if path_str.is_empty()
                || path_str.contains('\0')
                || std::os::unix::net::SocketAddr::from_pathname(path).is_err()
            {
                return Err(RouteError::Invalid);
            }
        }
    }
    let mut proxies = Vec::new();
    let mut groups = Vec::new();
    let mut listeners = Vec::new();
    for node in &catalog.nodes {
        let profile = &node.trojan;
        let mut proxy = json!({
            "name": proxy_name(&node.id), "type": "trojan", "network": "tcp",
            "server": profile.server, "port": profile.port, "password": profile.password,
            "skip-cert-verify": profile.skip_cert_verify, "udp": false,
        });
        if let Some(sni) = &profile.sni {
            proxy["sni"] = Value::String(sni.clone());
        }
        if !profile.alpn.is_empty() {
            proxy["alpn"] = json!(profile.alpn);
        }
        proxies.push(proxy);
        groups.push(json!({ "name": group_name(&node.id), "type": "select", "proxies": ["REJECT", proxy_name(&node.id)] }));
        listeners.push(json!({
            "name": inbound_name(&node.id), "type": "mixed", "listen": "127.0.0.1",
            "port": node.mixed_port, "udp": false, "users": [], "proxy": group_name(&node.id),
        }));
    }
    // JSON is a YAML subset. Serializing only these fields cannot import subscription policy.
    let mut document = json!({
        "mode": "rule", "log-level": "silent", "ipv6": false, "allow-lan": false,
        "bind-address": "127.0.0.1", "secret": secret,
        "profile": {"store-selected": false, "store-fake-ip": false},
        "dns": {"enable": false}, "tun": {"enable": false}, "sniffer": {"enable": false},
        "geo-auto-update": false, "find-process-mode": "off",
        "proxies": proxies, "proxy-groups": groups, "listeners": listeners, "rules": ["MATCH,REJECT"],
    });
    match controller {
        ControllerEndpoint::Tcp(address) => {
            document["external-controller"] = Value::String(address.to_string());
        }
        #[cfg(unix)]
        ControllerEndpoint::Unix(path) => {
            let path_str = path.to_str().ok_or(RouteError::Invalid)?;
            document["external-controller-unix"] = Value::String(path_str.to_owned());
        }
    }
    serde_json::to_vec(&document).map_err(|_| RouteError::Invalid)
}
