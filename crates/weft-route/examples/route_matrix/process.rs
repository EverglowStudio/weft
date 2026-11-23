//! Read only the controller/configuration and /proc entries owned by this run.
use super::{Result, emit};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Mutex,
    time::Duration,
};
use weft_route_client::{RouteEndpoint, RouteLease};

#[derive(Deserialize)]
struct Config {
    #[serde(rename = "external-controller")]
    controller: SocketAddr,
    secret: String,
    listeners: Vec<Listener>,
}
#[derive(Deserialize)]
struct Listener {
    port: u16,
}

pub struct Process {
    pub lease: RouteLease,
    pid: u32,
    start: u64,
    executable: PathBuf,
    controller: SocketAddr,
    secret: String,
    client: reqwest::Client,
    seen: Mutex<BTreeSet<String>>,
}

fn identity(pid: u32) -> Result<(u32, u64)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).map_err(|_| "process_stat")?;
    let fields: Vec<_> = stat
        .rsplit_once(')')
        .ok_or("process_stat")?
        .1
        .split_whitespace()
        .collect();
    let parent = fields
        .get(1)
        .ok_or("process_stat")?
        .parse()
        .map_err(|_| "process_stat")?;
    let start = fields
        .get(19)
        .ok_or("process_stat")?
        .parse()
        .map_err(|_| "process_stat")?;
    Ok((parent, start))
}

impl Process {
    pub fn discover(directory: &Path, lease: &RouteLease) -> Result<Self> {
        let RouteEndpoint::Mixed { address } = &lease.endpoint else {
            return Err("proxy_required");
        };
        let mut found = None;
        for entry in std::fs::read_dir(directory).map_err(|_| "owned_directory")? {
            let entry = entry.map_err(|_| "owned_directory")?;
            if !entry
                .file_name()
                .to_string_lossy()
                .starts_with("generation-")
            {
                continue;
            }
            let Ok(bytes) = std::fs::read(entry.path().join("config.yaml")) else {
                continue;
            };
            let config: Config = serde_json::from_slice(&bytes).map_err(|_| "owned_config")?;
            if config.listeners.len() != 1 || config.listeners[0].port != address.port() {
                continue;
            }
            if !config.controller.ip().is_loopback()
                || config.controller.port() == 0
                || config.secret.is_empty()
            {
                return Err("owned_controller");
            }
            let executable = entry
                .path()
                .join("mihomo")
                .canonicalize()
                .map_err(|_| "owned_executable")?;
            for process in std::fs::read_dir("/proc").map_err(|_| "proc_unavailable")? {
                let process = process.map_err(|_| "proc_unavailable")?;
                let Some(pid) = process
                    .file_name()
                    .to_str()
                    .and_then(|v| v.parse::<u32>().ok())
                else {
                    continue;
                };
                if std::fs::read_link(process.path().join("exe")).ok().as_ref() != Some(&executable)
                {
                    continue;
                }
                let (parent, start) = identity(pid)?;
                if parent != std::process::id() || found.is_some() {
                    return Err("owned_process_identity");
                }
                found = Some((
                    pid,
                    start,
                    executable.clone(),
                    config.controller,
                    config.secret.clone(),
                ));
            }
        }
        let (pid, start, executable, controller, secret) = found.ok_or("owned_process_missing")?;
        let client = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .map_err(|_| "controller_client")?;
        Ok(Self {
            lease: lease.clone(),
            pid,
            start,
            executable,
            controller,
            secret,
            client,
            seen: Mutex::new(BTreeSet::new()),
        })
    }

    pub fn sample(&self, phase: &'static str) -> Result<()> {
        if identity(self.pid)? != (std::process::id(), self.start) {
            return Err("owned_process_identity");
        }
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.pid))
            .map_err(|_| "process_status")?;
        let kib = |key: &str| -> Result<u64> {
            status
                .lines()
                .find_map(|line| line.strip_prefix(key))
                .and_then(|line| line.split_whitespace().next())
                .and_then(|value| value.parse().ok())
                .ok_or("process_rss")
        };
        emit(
            json!({"event":"engine_memory", "phase":phase, "lease_id":self.lease.lease_id,
            "generation":self.lease.engine_generation, "rss_kib":kib("VmRSS:")?, "high_water_kib":kib("VmHWM:")?}),
        );
        Ok(())
    }

    /// A live, positive chain witness; an empty snapshot is always a failure here.
    pub async fn chain(&self, host: &str, port: u16, expected: Option<&str>) -> Result<String> {
        let mut response = self
            .client
            .get(format!("http://{}/connections", self.controller))
            .bearer_auth(&self.secret)
            .send()
            .await
            .map_err(|_| "chain_controller")?;
        if !response.status().is_success() {
            return Err("chain_controller");
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| "chain_controller")? {
            if chunk.len() > (64 * 1024_usize).saturating_sub(bytes.len()) {
                return Err("chain_size");
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| "chain_json")?;
        let connections = value
            .get("connections")
            .and_then(Value::as_array)
            .ok_or("live_chain_missing")?;
        let RouteEndpoint::Mixed { address } = &self.lease.endpoint else {
            return Err("proxy_required");
        };
        let inlet = address.port().to_string();
        let destination_port = port.to_string();
        let inbound = format!("weft-in-{}", self.lease.node_id);
        let proxy = format!("weft-proxy-{}", self.lease.node_id);
        let matching: Vec<_> = connections
            .iter()
            .filter(|connection| {
                let metadata = &connection["metadata"];
                let destination = metadata["host"]
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .or_else(|| metadata["destinationIP"].as_str());
                metadata["inboundPort"].as_str() == Some(inlet.as_str())
                    && metadata["inboundName"].as_str() == Some(inbound.as_str())
                    && metadata["destinationPort"].as_str() == Some(destination_port.as_str())
                    && destination.is_some_and(|value| value.eq_ignore_ascii_case(host))
                    && connection["chains"].as_array().is_some_and(|chain| {
                        chain.iter().any(|v| v.as_str() == Some(proxy.as_str()))
                    })
            })
            .collect();
        if matching.len() != 1 {
            return Err("live_chain_mismatch");
        }
        let id = matching[0]["id"].as_str().ok_or("live_chain_id")?;
        uuid::Uuid::parse_str(id).map_err(|_| "live_chain_id")?;
        if let Some(expected) = expected {
            if id != expected {
                return Err("original_tracker_replaced");
            }
        } else if !self
            .seen
            .lock()
            .map_err(|_| "tracker_lock")?
            .insert(id.to_owned())
        {
            return Err("new_request_requires_new_tracker");
        }
        Ok(id.to_owned())
    }

    pub fn assert_reaped(&self, cause: &'static str) -> Result<()> {
        // A zombie still has the same /proc start time and is not accepted as reaped.
        match identity(self.pid) {
            Ok((_, start)) if start == self.start => return Err("owned_process_not_reaped"),
            Err(_) if Path::new(&format!("/proc/{}", self.pid)).exists() => {
                return Err("process_reap_unobservable");
            }
            _ => {}
        }
        emit(
            json!({"event":"engine_reaped", "cause":cause, "lease_id":self.lease.lease_id,
            "generation":self.lease.engine_generation, "reaped":true}),
        );
        Ok(())
    }

    pub fn crash_owned(&self) -> Result<()> {
        if identity(self.pid)? != (std::process::id(), self.start)
            || std::fs::read_link(format!("/proc/{}/exe", self.pid))
                .ok()
                .as_ref()
                != Some(&self.executable)
        {
            return Err("owned_process_identity");
        }
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(self.pid as i32),
            nix::sys::signal::Signal::SIGKILL,
        )
        .map_err(|_| "owned_crash_signal")
    }
}
