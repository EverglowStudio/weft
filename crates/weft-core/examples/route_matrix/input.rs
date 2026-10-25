use super::Result;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    io::Read,
    net::IpAddr,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};
use weft_route_client::Url;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Plan {
    pub version: u32,
    pub node_id: String,
    pub comparison_node_id: String,
    pub exit: Exit,
    pub api: Probe,
    pub auth_fixture: Probe,
    pub auth_provider: Probe,
    pub ranges: Ranges,
    pub hls: Hls,
    pub mtproto: Mtproto,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exit {
    pub url: String,
    #[serde(default)]
    pub baseline: bool,
    pub expected_ip: Option<IpAddr>,
    pub comparison_expected_ip: Option<IpAddr>,
    pub json_pointer: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Probe {
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub expect: Expect,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Expect {
    Blake3 {
        hash: String,
    },
    Json {
        pointer: String,
        equals: serde_json::Value,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ranges {
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub first: Slice,
    pub second: Slice,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Slice {
    pub start: u64,
    pub length: u64,
    pub blake3: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hls {
    pub manifest_url: String,
    #[serde(default)]
    pub manifest_headers: BTreeMap<String, String>,
    pub segment_url: String,
    #[serde(default)]
    pub segment_headers: BTreeMap<String, String>,
    pub segment: Slice,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mtproto {
    pub host: String,
    pub port: u16,
}

pub fn env_path(name: &str) -> Result<PathBuf> {
    std::env::var_os(name)
        .map(PathBuf::from)
        .ok_or("required_path_missing")
}
pub fn private_bytes(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let file = std::fs::File::open(path).map_err(|_| "input_open")?;
    let metadata = file.metadata().map_err(|_| "input_metadata")?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
        return Err("input_requires_private_regular_file");
    }
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "input_read")?;
    if bytes.len() > limit {
        return Err("input_size");
    }
    Ok(bytes)
}
pub fn url(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| "url_invalid")?;
    if value.len() > 8192
        || url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("https_url_required");
    }
    Ok(url)
}
fn headers(values: &BTreeMap<String, String>) -> Result<()> {
    if values.len() > 32 || values.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() > 16 * 1024
    {
        return Err("header_budget");
    }
    for (key, value) in values {
        let key =
            http::header::HeaderName::from_bytes(key.as_bytes()).map_err(|_| "header_invalid")?;
        http::header::HeaderValue::from_str(value).map_err(|_| "header_invalid")?;
        if [
            "host",
            "range",
            "connection",
            "content-length",
            "transfer-encoding",
            "proxy-authorization",
            "proxy-connection",
            "accept-encoding",
        ]
        .contains(&key.as_str())
        {
            return Err("reserved_header");
        }
    }
    Ok(())
}
pub fn hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
impl Slice {
    pub fn end(&self) -> Result<u64> {
        self.start
            .checked_add(self.length)
            .and_then(|n| n.checked_sub(1))
            .ok_or("range_overflow")
    }
    fn validate(&self) -> Result<()> {
        if self.length == 0 || self.length > 64 * 1024 || !hash(&self.blake3) {
            return Err("range_invalid");
        }
        self.end().map(|_| ())
    }
}
impl Plan {
    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            return Err("plan_version");
        }
        for id in [&self.node_id, &self.comparison_node_id] {
            weft_storage::routes::validate_route_id(id).map_err(|_| "node_id_invalid")?;
            if id == "direct" {
                return Err("proxy_node_required");
            }
        }
        url(&self.exit.url)?;
        if self.exit.baseline {
            if self.node_id != self.comparison_node_id
                || self.exit.expected_ip.is_some()
                || self.exit.comparison_expected_ip.is_some()
            {
                return Err("baseline_requires_same_node_without_expected_ips");
            }
        } else if self.exit.expected_ip.is_none() {
            return Err("expected_exit_required");
        }
        if self.node_id != self.comparison_node_id && self.exit.comparison_expected_ip.is_none() {
            return Err("comparison_exit_required");
        }
        if self
            .exit
            .json_pointer
            .as_ref()
            .is_some_and(|pointer| !pointer.starts_with('/'))
        {
            return Err("exit_json_pointer_invalid");
        }
        for probe in [&self.api, &self.auth_fixture, &self.auth_provider] {
            url(&probe.url)?;
            headers(&probe.headers)?;
            match &probe.expect {
                Expect::Blake3 { hash: value } if !hash(value) => {
                    return Err("expected_hash_invalid");
                }
                Expect::Json { pointer, .. } if !pointer.starts_with('/') => {
                    return Err("json_pointer_invalid");
                }
                _ => {}
            }
        }
        if self.auth_fixture.headers.is_empty() || self.auth_provider.headers.is_empty() {
            return Err("explicit_auth_headers_required");
        }
        url(&self.ranges.url)?;
        headers(&self.ranges.headers)?;
        self.ranges.first.validate()?;
        self.ranges.second.validate()?;
        if self
            .ranges
            .first
            .end()?
            .checked_add(1)
            .is_none_or(|end| end >= self.ranges.second.start)
        {
            return Err("ranges_must_be_noncontiguous");
        }
        url(&self.hls.manifest_url)?;
        url(&self.hls.segment_url)?;
        headers(&self.hls.manifest_headers)?;
        headers(&self.hls.segment_headers)?;
        self.hls.segment.validate()?;
        if self.hls.segment.start != 0 {
            return Err("segment_must_start_at_zero");
        }
        if self.mtproto.host.is_empty()
            || self.mtproto.host.len() > 253
            || !self
                .mtproto
                .host
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-.:".contains(&c))
            || self.mtproto.port == 0
        {
            return Err("mtproto_endpoint_invalid");
        }
        Ok(())
    }
}
