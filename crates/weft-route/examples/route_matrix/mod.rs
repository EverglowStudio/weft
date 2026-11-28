mod budget;
mod http;
mod input;
mod mtproto;
mod process;
#[cfg(test)]
mod tests;

use budget::Budget;
use input::Plan;
use process::Process;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    future::Future,
    net::{IpAddr, Ipv4Addr, TcpListener},
    os::unix::fs::PermissionsExt,
    path::Path,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;
use weft_core::service::Owner;
use weft_route::{
    AcquireRoute, CancellationToken, MihomoArtifact, RouteCatalog, RouteEngineConfig, RouteError,
    RoutePermit, RouteRuntime, RouteSelection, RouteStore, parse_subscription,
};
use weft_route_client::{Method, RouteClient, RouteLease, Url};

type Result<T> = std::result::Result<T, &'static str>;

fn emit(value: Value) {
    println!("{value}");
}

async fn step<T>(name: &'static str, operation: impl Future<Output = Result<T>>) -> Result<T> {
    let start = Instant::now();
    emit(json!({"event":"step_start", "name":name}));
    let result = operation.await;
    emit(json!({"event":"step", "name":name, "passed":result.is_ok(),
        "elapsed_ms":start.elapsed().as_millis(), "error":result.as_ref().err()}));
    result
}

fn subscription() -> Result<RouteCatalog> {
    let bytes = input::private_bytes(
        &input::env_path("WEFT_P06_SUBSCRIPTION_FILE")?,
        weft_route::MAX_SUBSCRIPTION_BYTES,
    )?;
    parse_subscription(
        &RouteCatalog::default(),
        "p06-acceptance",
        "https://subscription.invalid/p06",
        &bytes,
        18000,
    )
    .map_err(|_| "subscription_invalid")
}

pub async fn main() -> ExitCode {
    // No logger subscriber: dependency errors, credentials and URLs are not output.
    let result = if std::env::args().skip(1).eq(["--inventory"]) {
        subscription().map(|catalog| {
            for node in catalog.nodes {
                emit(json!({"event":"node", "node_id":node.id, "revision":node.revision}));
            }
        })
    } else if std::env::args().len() == 1 {
        execute().await
    } else {
        Err("usage_inventory_or_no_arguments")
    };
    if let Err(error) = result {
        emit(json!({"event":"result", "passed":false, "error":error}));
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

async fn execute() -> Result<()> {
    if std::env::var("NO_PROXY").as_deref() != Ok("*")
        || std::env::var("no_proxy").as_deref() != Ok("*")
    {
        return Err("no_proxy_lure_required");
    }
    // Set only by run-isolated.py after installing the namespace's shared quota.
    if std::env::var("WEFT_P06_QUOTA_BYTES").as_deref() != Ok("2097152") {
        return Err("isolated_launcher_required");
    }
    let source_id = std::env::var("WEFT_P06_SOURCE_ID").map_err(|_| "source_identity_required")?;
    if !input::hash(&source_id) {
        return Err("source_identity_requires_bundle_sha256");
    }
    let plan: Plan = serde_json::from_slice(&input::private_bytes(
        &input::env_path("WEFT_P06_MATRIX_PLAN")?,
        64 * 1024,
    )?)
    .map_err(|_| "plan_json")?;
    plan.validate()?;
    let mut catalog = subscription()?;
    catalog.direct_enabled = false;
    catalog
        .nodes
        .retain(|node| node.id == plan.node_id || node.id == plan.comparison_node_id);
    for id in [&plan.node_id, &plan.comparison_node_id] {
        if !catalog.nodes.iter().any(|node| &node.id == id) {
            return Err("explicit_node_missing");
        }
    }
    let root = input::env_path("WEFT_P06_RUN_ROOT")?
        .canonicalize()
        .map_err(|_| "run_root_missing")?;
    if !root.is_dir()
        || std::fs::metadata(&root)
            .map_err(|_| "run_root_metadata")?
            .permissions()
            .mode()
            & 0o077
            != 0
    {
        return Err("run_root_requires_private_existing_directory");
    }
    let directory = tempfile::Builder::new()
        .prefix("run-")
        .tempdir_in(root)
        .map_err(|_| "run_directory")?;
    let engines = directory.path().join("engines");
    let mut reservations = Vec::new();
    for node in &mut catalog.nodes {
        let port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|_| "port_reservation")?;
        node.mixed_port = port.local_addr().map_err(|_| "port_reservation")?.port();
        reservations.push(port);
    }
    let controller = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).map_err(|_| "port_reservation")?;
    let address = controller.local_addr().map_err(|_| "port_reservation")?;
    let budget = Budget::new();
    emit(json!({"event":"start", "source_bundle_sha256":source_id,
        "mihomo_version":weft_route::MIHOMO_VERSION, "mihomo_archive_sha256":weft_route::MIHOMO_ARCHIVE_SHA256,
        "max_requests":budget::MAX_REQUESTS, "max_bytes":budget::MAX_BYTES, "max_seconds":budget::MAX_SECONDS,
        "exit_baseline":plan.exit.baseline,
        "same_node_comparison":plan.node_id == plan.comparison_node_id}));
    let artifact = tokio::time::timeout_at(
        budget.deadline(),
        MihomoArtifact::verify(input::env_path("WEFT_P06_MIHOMO_ARCHIVE")?),
    )
    .await
    .map_err(|_| "artifact_deadline")?
    .map_err(|_| "pinned_artifact")?;
    let owner = Owner::open("sqlite::memory:")
        .await
        .map_err(|_| "isolated_store")?;
    let mut processes = Vec::new();
    let operation = async {
        owner
            .storage_write(move |store| {
                Box::pin(async move {
                    weft_route::ensure_schema(store.connection())
                        .await
                        .map_err(Owner::storage_error)?;
                    store
                        .route_stage_catalog(catalog)
                        .await
                        .map_err(|_| weft_core::ConnectError::internal("acceptance catalog"))
                })
            })
            .await
            .map_err(|_| "stage_catalog")?;
        drop((reservations, controller));
        let runtime = weft_route::attach_routes(
            &owner,
            Some(RouteEngineConfig {
                artifact,
                directory: engines.clone(),
                controller: address,
            }),
            Default::default(),
        )
        .await
        .map_err(|_| "attach_runtime")?;
        matrix(&runtime, &engines, &plan, budget.clone(), &mut processes).await
    };
    let result = tokio::time::timeout_at(budget.deadline(), operation)
        .await
        .map_err(|_| "probe_deadline")
        .and_then(|v| v);
    let runtime = weft_route::routes(&owner).ok();
    let expected_crash = result.is_ok();
    let cleanup = async {
        let runtime_ok = if let Some(runtime) = &runtime {
            match runtime.close().await {
                Err(RouteError::Engine) if expected_crash => true,
                Ok(()) if !expected_crash => true,
                _ => false,
            }
        } else {
            !expected_crash
        };
        // Always drain Owner, even when the route close outcome is unexpected.
        let closed = owner.close().await;
        for process in &processes {
            process.assert_reaped("owner_close")?;
        }
        if !runtime_ok {
            return Err("runtime_close_outcome");
        }
        let owner_ok = match closed {
            Ok(()) => !expected_crash,
            Err(error) => {
                expected_crash
                    && error.code == weft_core::ErrorCode::Unavailable
                    && error.message.as_deref() == Some("route engine failed")
            }
        };
        if !owner_ok {
            return Err("owner_close_outcome");
        }
        Ok(())
    };
    let cleanup = tokio::time::timeout_at(budget.cleanup_deadline(), cleanup)
        .await
        .map_err(|_| "cleanup_deadline")
        .and_then(|v| v);
    let (requests, bytes) = budget.snapshot();
    emit(
        json!({"event":"summary", "requests":requests, "target_stream_bytes":bytes,
        "elapsed_ms":budget.started.elapsed().as_millis(), "matrix_passed":result.is_ok(),
        "cleanup_passed":cleanup.is_ok(), "expected_crash_retained_by_close":expected_crash && cleanup.is_ok(),
        "matrix_error":result.as_ref().err(), "cleanup_error":cleanup.as_ref().err()}),
    );
    // Keep the owned directory on incomplete cleanup for the parent to inspect.
    if cleanup.is_err() {
        let _ = directory.keep();
    }
    cleanup?;
    result
}

fn request(node: &str, name: &str) -> AcquireRoute {
    AcquireRoute {
        plugin_id: "p06-matrix".into(),
        request_id: name.into(),
        attempt: 1,
        selection: RouteSelection::Node(node.into()),
    }
}

async fn acquire(
    runtime: &RouteRuntime,
    directory: &Path,
    node: &str,
    name: &'static str,
    processes: &mut Vec<Process>,
) -> Result<(RoutePermit, usize)> {
    let started = Instant::now();
    let result = runtime
        .acquire(request(node, name), CancellationToken::new())
        .await;
    emit(
        json!({"event":"lease_start", "role":name, "node_id":node, "cold_start_ms":started.elapsed().as_millis(), "ready":result.is_ok(),
        "lease_id":result.as_ref().ok().map(|p| &p.lease().lease_id), "generation":result.as_ref().ok().map(|p|p.lease().engine_generation)}),
    );
    let permit = result.map_err(|_| "acquire")?;
    let process = Process::discover(directory, permit.lease())?;
    process.sample("ready")?;
    let index = processes.len();
    processes.push(process);
    Ok((permit, index))
}

async fn expected_exit_ip(
    exit: &input::Exit,
    observation: impl Future<Output = Result<IpAddr>>,
) -> Result<IpAddr> {
    if exit.baseline {
        observation.await
    } else {
        // A missing fixed expectation never implicitly enables discovery.
        exit.expected_ip.ok_or("expected_exit_required")
    }
}

async fn observe_exit(
    http: &http::Http,
    process: &Process,
    permit: &RoutePermit,
    exit: &input::Exit,
    role: &'static str,
) -> Result<IpAddr> {
    let response = http
        .get(
            process,
            &permit.cancellation(),
            http::Get {
                role,
                target: &exit.url,
                headers: &BTreeMap::new(),
                range: None,
                exit_ref: "pending",
            },
        )
        .await?;
    exit_address(&response, exit)
}

fn exit_address(response: &http::Response, exit: &input::Exit) -> Result<IpAddr> {
    if response.status != ::http::StatusCode::OK {
        return Err("exit_status");
    }
    if let Some(pointer) = &exit.json_pointer {
        let value: Value = serde_json::from_slice(&response.bytes).map_err(|_| "exit_json")?;
        value
            .pointer(pointer)
            .and_then(Value::as_str)
            .ok_or("exit_json_pointer")?
            .parse::<IpAddr>()
            .map_err(|_| "exit_ip")
    } else {
        std::str::from_utf8(&response.bytes)
            .map_err(|_| "exit_text")?
            .trim()
            .parse::<IpAddr>()
            .map_err(|_| "exit_ip")
    }
}

fn exit_reference(address: IpAddr, key: &[u8; 32]) -> String {
    blake3::keyed_hash(key, address.to_string().as_bytes())
        .to_hex()
        .to_string()
}

fn verify_exit(address: IpAddr, expected: IpAddr, key: &[u8; 32]) -> Result<String> {
    if address != expected {
        return Err("exit_mismatch");
    }
    Ok(exit_reference(address, key))
}

async fn exit_probe(
    http: &http::Http,
    process: &Process,
    permit: &RoutePermit,
    exit: &input::Exit,
    expected: IpAddr,
    key: &[u8; 32],
) -> Result<String> {
    let address = observe_exit(http, process, permit, exit, "exit").await?;
    let reference = verify_exit(address, expected, key)?;
    emit(json!({"event":"exit_verified", "lease_id":process.lease.lease_id, "exit_ref":reference}));
    Ok(reference)
}

async fn matrix(
    runtime: &RouteRuntime,
    directory: &Path,
    plan: &Plan,
    budget: Arc<Budget>,
    processes: &mut Vec<Process>,
) -> Result<()> {
    let http = http::Http::new(budget.clone())?;
    let mut key = [0; 32];
    getrandom::getrandom(&mut key).map_err(|_| "random")?;
    let (a, ai) = acquire(runtime, directory, &plan.node_id, "lease-a", processes).await?;
    // The optional observation uses A's existing lease, Http and Budget. Keep the
    // resulting expectation only in this invocation; all three checks still run.
    let expected_ip = expected_exit_ip(
        &plan.exit,
        step("exit_baseline_a", async {
            let address =
                observe_exit(&http, &processes[ai], &a, &plan.exit, "exit_baseline").await?;
            emit(
                json!({"event":"exit_baseline", "lease_id":processes[ai].lease.lease_id,
                "exit_ref":exit_reference(address, &key), "independently_known":false}),
            );
            Ok(address)
        }),
    )
    .await?;
    let comparison_expected_ip = plan.exit.comparison_expected_ip.unwrap_or(expected_ip);
    let a_exit = step(
        "exit_a",
        exit_probe(&http, &processes[ai], &a, &plan.exit, expected_ip, &key),
    )
    .await?;
    for (role, probe) in [
        ("api", &plan.api),
        ("auth_fixture", &plan.auth_fixture),
        ("auth_provider", &plan.auth_provider),
    ] {
        step(role, async {
            let response = http
                .get(
                    &processes[ai],
                    &a.cancellation(),
                    http::Get {
                        role,
                        target: &probe.url,
                        headers: &probe.headers,
                        range: None,
                        exit_ref: &a_exit,
                    },
                )
                .await?;
            http::expect(&response, &probe.expect)
        })
        .await?;
    }
    step("redirect_noncontiguous_ranges", async {
        let mut redirects = 0;
        for slice in [&plan.ranges.first, &plan.ranges.second] {
            let response = http
                .get(
                    &processes[ai],
                    &a.cancellation(),
                    http::Get {
                        role: "range",
                        target: &plan.ranges.url,
                        headers: &plan.ranges.headers,
                        range: Some(slice),
                        exit_ref: &a_exit,
                    },
                )
                .await?;
            http::range(&response, slice)?;
            redirects += response.redirects;
        }
        if redirects == 0 {
            return Err("cdn_redirect_required");
        }
        Ok(())
    })
    .await?;
    step("hls_manifest_first_segment", async {
        let manifest = http
            .get(
                &processes[ai],
                &a.cancellation(),
                http::Get {
                    role: "manifest",
                    target: &plan.hls.manifest_url,
                    headers: &plan.hls.manifest_headers,
                    range: None,
                    exit_ref: &a_exit,
                },
            )
            .await?;
        if manifest.status != ::http::StatusCode::OK {
            return Err("manifest_status");
        }
        let text = std::str::from_utf8(&manifest.bytes).map_err(|_| "manifest_utf8")?;
        if !text.trim_start().starts_with("#EXTM3U") {
            return Err("manifest_header");
        }
        let segment = input::url(&plan.hls.segment_url)?;
        let first = text
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty() && !line.starts_with('#'))
            .ok_or("manifest_segment")?;
        if manifest.url.join(first).map_err(|_| "manifest_segment")? != segment {
            return Err("explicit_first_segment_mismatch");
        }
        let response = http
            .get(
                &processes[ai],
                &a.cancellation(),
                http::Get {
                    role: "segment",
                    target: &plan.hls.segment_url,
                    headers: &plan.hls.segment_headers,
                    range: Some(&plan.hls.segment),
                    exit_ref: &a_exit,
                },
            )
            .await?;
        http::range(&response, &plan.hls.segment)
    })
    .await?;
    let mut a_socket = step(
        "mtproto_a",
        mtproto::Session::open(&processes[ai], &plan.mtproto, budget.clone(), &a_exit),
    )
    .await?;
    let (b, bi) = acquire(
        runtime,
        directory,
        &plan.comparison_node_id,
        "lease-b",
        processes,
    )
    .await?;
    let b_exit = step(
        "exit_b",
        exit_probe(
            &http,
            &processes[bi],
            &b,
            &plan.exit,
            comparison_expected_ip,
            &key,
        ),
    )
    .await?;
    let mut b_socket = step(
        "mtproto_b",
        mtproto::Session::open(&processes[bi], &plan.mtproto, budget.clone(), &b_exit),
    )
    .await?;
    processes[ai].sample("before_release")?;
    let old_a = a.lease().clone();
    step("release_a_keeps_original_b_socket", async {
        a.release().await.map_err(|_| "release_a")?;
        processes[ai].assert_reaped("release")?;
        a_socket.assert_closed().await?;
        if b.cancellation().is_cancelled() {
            return Err("b_revoked_by_a_release");
        }
        b_socket
            .exchange(&processes[bi], &plan.mtproto, &b_exit)
            .await
    })
    .await?;
    step(
        "released_http_no_proxy_no_fallback",
        no_fallback(&old_a, budget.clone()),
    )
    .await?;
    processes[bi].sample("before_disable")?;
    step("disable_node_reaps_and_rejects_new_lease", async {
        runtime
            .set_enabled(plan.comparison_node_id.clone(), false)
            .await
            .map_err(|_| "disable")?;
        if !b.cancellation().is_cancelled() {
            return Err("disabled_lease_not_revoked");
        }
        processes[bi].assert_reaped("disable")?;
        b_socket.assert_closed().await?;
        if !matches!(
            runtime
                .acquire(
                    request(&plan.comparison_node_id, "disabled-probe"),
                    CancellationToken::new()
                )
                .await,
            Err(RouteError::Unavailable)
        ) {
            return Err("disabled_new_lease_outcome");
        }
        Ok(())
    })
    .await?;
    b.release().await.map_err(|_| "disabled_release")?;
    // An explicit new scenario/request, never an automatic replay of A or B.
    runtime
        .set_enabled(plan.comparison_node_id.clone(), true)
        .await
        .map_err(|_| "enable_crash_fixture")?;
    let (c, ci) = acquire(
        runtime,
        directory,
        &plan.comparison_node_id,
        "lease-c-crash",
        processes,
    )
    .await?;
    let c_exit = step(
        "exit_c",
        exit_probe(
            &http,
            &processes[ci],
            &c,
            &plan.exit,
            comparison_expected_ip,
            &key,
        ),
    )
    .await?;
    let mut c_socket = step(
        "mtproto_c",
        mtproto::Session::open(&processes[ci], &plan.mtproto, budget.clone(), &c_exit),
    )
    .await?;
    processes[ci].sample("before_crash")?;
    step("owned_engine_crash", async {
        processes[ci].crash_owned()?;
        if tokio::time::timeout(Duration::from_secs(5), runtime.failure())
            .await
            .map_err(|_| "crash_signal_deadline")?
            != RouteError::Engine
        {
            return Err("crash_signal_outcome");
        }
        if !c.cancellation().is_cancelled() {
            return Err("crash_lease_not_revoked");
        }
        processes[ci].assert_reaped("crash")?;
        c_socket.assert_closed().await
    })
    .await?;
    step(
        "crashed_http_no_proxy_no_fallback",
        no_fallback(c.lease(), budget),
    )
    .await?;
    drop(c);
    Ok(())
}

async fn no_fallback(lease: &RouteLease, budget: Arc<Budget>) -> Result<()> {
    budget.admit()?;
    let origin = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(|_| "trap_bind")?;
    if matches!(&lease.endpoint, weft_route_client::RouteEndpoint::Mixed { address }
        if origin.local_addr().ok().as_ref() == Some(address))
    {
        return Err("trap_reused_proxy_port");
    }
    let url = Url::parse(&format!(
        "http://{}/must-not-connect",
        origin.local_addr().map_err(|_| "trap_address")?
    ))
    .map_err(|_| "trap_url")?;
    let token = CancellationToken::new();
    let _guard = token.clone().drop_guard();
    let client = RouteClient::new(lease.clone(), token).map_err(|_| "sdk_client")?;
    let request = client
        .request(Method::GET, url)
        .map_err(|_| "sdk_request")?
        .timeout(Duration::from_secs(3))
        .map_err(|_| "sdk_timeout")?;
    tokio::select! { biased;
        _ = origin.accept() => Err("direct_fallback_observed"),
        result = request.send() => match result {
            Err(weft_route_client::RouteClientError::Transport) => Ok(()),
            _ => Err("closed_proxy_request_outcome"),
        },
    }
}
