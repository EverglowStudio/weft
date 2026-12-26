use super::*;
use crate::fixture_store;
use crate::storage::RouteStore;
use std::{net::Ipv4Addr, sync::Arc, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::service::Owner;
mod bounds;
#[cfg(target_os = "linux")]
mod controller;
mod import;
#[cfg(all(unix, not(target_os = "tvos")))]
mod isolation;
#[cfg(all(unix, not(target_os = "tvos")))]
mod lifecycle;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
mod mihomo;

const SUBSCRIPTION: &str = r#"
proxies:
  - name: fixture-node
    type: trojan
    server: exit.invalid
    port: 443
    password: synthetic-secret
    sni: exit.invalid
    skip-cert-verify: true
rules: [MATCH,DIRECT]
external-controller: 0.0.0.0:9090
listeners: [{name: injected, type: mixed, port: 1}]
dns: {enable: true}
tun: {enable: true}
"#;

fn parsed(port: u16) -> RouteCatalog {
    parse_subscription(
        &RouteCatalog::default(),
        "fixture",
        "https://subscription.invalid/feed",
        SUBSCRIPTION.as_bytes(),
        port,
    )
    .unwrap()
}
fn request(
    plugin: &str,
    request_id: &str,
    attempt: u64,
    selection: RouteSelection,
) -> AcquireRoute {
    AcquireRoute {
        plugin_id: plugin.into(),
        request_id: request_id.into(),
        attempt,
        selection,
    }
}

#[test]
fn generated_config_discards_subscription_policy_and_keeps_reject_as_default() {
    use config::ControllerEndpoint;
    let catalog = parsed(18001);
    let config: serde_json::Value = serde_json::from_slice(
        &config::generate(
            &catalog,
            &ControllerEndpoint::Tcp("127.0.0.1:18000".parse().unwrap()),
            "controller-test-token",
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(config["rules"], serde_json::json!(["MATCH,REJECT"]));
    assert_eq!(config["dns"]["enable"], false);
    assert_eq!(config["tun"]["enable"], false);
    assert_eq!(config["listeners"].as_array().unwrap().len(), 1);
    assert_eq!(config["listeners"][0]["listen"], "127.0.0.1");
    assert_eq!(
        config["proxy-groups"][0]["proxies"],
        serde_json::json!(["REJECT", config::proxy_name(&catalog.nodes[0].id)])
    );
    assert_eq!(config["proxies"][0]["skip-cert-verify"], true);
    assert_eq!(config["profile"]["store-selected"], false);
    assert_eq!(config["external-controller"], "127.0.0.1:18000");
    assert!(config.get("external-controller-unix").is_none());
    assert!(
        config::generate(
            &catalog,
            &ControllerEndpoint::Tcp("0.0.0.0:18000".parse().unwrap()),
            "token",
        )
        .is_err()
    );
    assert!(
        config::generate(
            &catalog,
            &ControllerEndpoint::Tcp("127.0.0.1:18001".parse().unwrap()),
            "token",
        )
        .is_err()
    );

    #[cfg(unix)]
    {
        let uds: serde_json::Value = serde_json::from_slice(
            &config::generate(
                &catalog,
                &ControllerEndpoint::Unix(std::path::PathBuf::from("/tmp/weft-ctrl.sock")),
                "controller-uds-token",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(uds["external-controller-unix"], "/tmp/weft-ctrl.sock");
        assert!(uds.get("external-controller").is_none());
        assert_eq!(uds["secret"], "controller-uds-token");
        assert!(
            config::generate(
                &catalog,
                &ControllerEndpoint::Unix(std::path::PathBuf::new()),
                "token",
            )
            .is_err()
        );
    }
}

#[test]
fn subscription_refresh_has_stable_identity_but_new_revision_and_no_silent_pool_fallback() {
    let mut old = parsed(18001);
    old.nodes[0].enabled = false;
    old.pools.push(RoutePool {
        id: "pool".into(),
        node_ids: vec![old.nodes[0].id.clone()],
        selected_node: old.nodes[0].id.clone(),
    });
    let changed = SUBSCRIPTION.replace("synthetic-secret", "rotated-secret");
    let next = parse_subscription(
        &old,
        "fixture",
        "https://subscription.invalid/feed",
        changed.as_bytes(),
        20000,
    )
    .unwrap();
    assert_eq!(next.nodes[0].id, old.nodes[0].id);
    assert_eq!(next.nodes[0].mixed_port, old.nodes[0].mixed_port);
    assert_ne!(next.nodes[0].revision, old.nodes[0].revision);
    assert!(!next.nodes[0].enabled);
    assert_eq!(next.pools[0].selected_node, old.nodes[0].id);
    let replaced = SUBSCRIPTION.replace("fixture-node", "replacement-node");
    let next = parse_subscription(
        &old,
        "fixture",
        "https://subscription.invalid/feed",
        replaced.as_bytes(),
        18001,
    )
    .unwrap();
    assert!(next.pools.is_empty());
    assert_ne!(next.nodes[0].id, old.nodes[0].id);
}

#[test]
fn unsupported_node_fields_protocols_and_oversized_subscriptions_fail_closed() {
    for bad in [
        SUBSCRIPTION.replace("type: trojan", "type: ss"),
        SUBSCRIPTION.replace("type: trojan", "type: trojan\n    network: ws"),
        SUBSCRIPTION.replace("type: trojan", "type: trojan\n    dialer-proxy: DIRECT"),
        SUBSCRIPTION.replace("type: trojan", "type: trojan\n    type: trojan"),
        SUBSCRIPTION.replace("port: 443", "port: 0"),
    ] {
        assert!(
            parse_subscription(
                &RouteCatalog::default(),
                "fixture",
                "https://subscription.invalid/",
                bad.as_bytes(),
                18001
            )
            .is_err()
        );
    }
    assert!(
        parse_subscription(
            &RouteCatalog::default(),
            "fixture",
            "http://subscription.invalid/",
            SUBSCRIPTION.as_bytes(),
            18001
        )
        .is_err()
    );
    assert!(
        parse_subscription(
            &RouteCatalog::default(),
            "fixture",
            "https://subscription.invalid/",
            &vec![b' '; MAX_SUBSCRIPTION_BYTES + 1],
            18001
        )
        .is_err()
    );
}

#[tokio::test]
async fn direct_leases_fence_attempts_drain_candidate_and_revoke_on_owner_close() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = crate::routes::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let old = runtime
        .acquire(
            request("provider", "request", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let old_stop = old.cancellation();
    let next = runtime
        .acquire(
            request("provider", "request", 2, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(old_stop.is_cancelled());
    assert!(matches!(
        runtime
            .acquire(
                request("provider", "request", 1, RouteSelection::Direct),
                CancellationToken::new()
            )
            .await,
        Err(RouteError::StaleAttempt)
    ));
    let generation = next.lease().engine_generation;
    runtime
        .stage_catalog(RouteCatalog::default())
        .await
        .unwrap();
    assert!(
        crate::routes::route_catalog(&owner)
            .await
            .unwrap()
            .candidate
            .is_some()
    );
    assert!(!next.cancellation().is_cancelled());
    let pending_runtime = runtime.clone();
    let waiting = tokio::spawn(async move {
        pending_runtime
            .acquire(
                request("provider-b", "wait", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await
    });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    next.release().await.unwrap();
    let granted = tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(granted.lease().engine_generation > generation);
    let stop = granted.cancellation();
    owner.close().await.unwrap();
    assert!(stop.is_cancelled());
    runtime.close().await.unwrap();
}

#[tokio::test]
async fn per_plugin_slots_and_cancelled_queue_do_not_consume_an_attempt() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = crate::routes::attach_routes(&owner, None, ProviderCapacity::new(8, 2).unwrap())
        .await
        .unwrap();
    let first = runtime
        .acquire(
            request("provider", "one", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let second = runtime
        .acquire(
            request("provider", "two", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let queued_runtime = runtime.clone();
    let queued_stop = stop.clone();
    let waiting = tokio::spawn(async move {
        queued_runtime
            .acquire(
                request("provider", "three", 1, RouteSelection::Direct),
                queued_stop,
            )
            .await
    });
    let mut status = runtime.status();
    tokio::time::timeout(Duration::from_secs(2), async {
        while status.borrow_and_update().queued_leases != 1 {
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let other = runtime
        .acquire(
            request("another", "one", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    stop.cancel();
    assert!(matches!(waiting.await.unwrap(), Err(RouteError::Cancelled)));
    first.release().await.unwrap();
    let retry = runtime
        .acquire(
            request("provider", "three", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    drop((second, other, retry));
    owner.close().await.unwrap();
}

#[tokio::test]
async fn direct_stop_rejects_new_leases_and_revokes_existing() {
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    let runtime = crate::routes::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let lease = runtime
        .acquire(
            request("provider", "request", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    runtime.set_enabled("direct".into(), false).await.unwrap();
    assert!(lease.cancellation().is_cancelled());
    assert!(
        !crate::routes::route_catalog(&owner)
            .await
            .unwrap()
            .active
            .direct_enabled
    );
    assert!(matches!(
        runtime
            .acquire(
                request("provider", "next", 1, RouteSelection::Direct),
                CancellationToken::new()
            )
            .await,
        Err(RouteError::Unavailable)
    ));
    owner.close().await.unwrap();
}

#[tokio::test]
async fn direct_disable_waits_for_other_sqlite_pool_writer_and_persists() {
    use sea_orm::{SqliteTransactionMode, TransactionOptions, TransactionTrait};
    use weft_storage::Store;

    let directory = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        directory.path().join("routes.sqlite").display()
    );
    let writer = fixture_store::open(&url).await.unwrap();
    // Owner opens a second pool against the same existing file, as the product
    // Harness does for Route and `weft-ingest`. This is not a separate in-memory database.
    let owner = Owner::open_existing(&url).await.unwrap();
    let runtime = crate::routes::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    let permit = runtime
        .acquire(
            request("provider", "held-writer", 1, RouteSelection::Direct),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let revoked = permit.cancellation();
    let before = writer.route_catalog().await.unwrap();
    assert!(before.active.direct_enabled);
    let mut expected = before.clone();
    expected.active.direct_enabled = false;

    // The other pool already owns SQLite's real writer reservation. Keep this
    // transaction alive until after the command's blocked observation window.
    let held = writer
        .connection()
        .begin_with_options(TransactionOptions {
            sqlite_transaction_mode: Some(SqliteTransactionMode::Immediate),
            ..Default::default()
        })
        .await
        .unwrap();
    let disabling_runtime = runtime.clone();
    let mut disabling =
        tokio::spawn(async move { disabling_runtime.set_enabled("direct".into(), false).await });
    // Original Runtime ordering cancels the actual permit before persistence.
    // This is the dispatch barrier; no production hook or scheduler sleep.
    let revoked_while_held = tokio::time::timeout(Duration::from_secs(2), revoked.cancelled())
        .await
        .is_ok();
    let early = tokio::time::timeout(Duration::from_millis(100), &mut disabling)
        .await
        .ok();
    let waited_for_release = early.is_none();

    // Do not panic on an early error while retaining the writer transaction or
    // an owned task. Release for real, then join and drain before assertions.
    let committed = held.commit().await;
    let disabled = match early {
        Some(result) => result,
        None => disabling.await,
    };
    let persisted = writer.route_catalog().await;
    let mut admission_error = None;
    let mut unexpected_release = Ok(());
    if matches!(&disabled, Ok(Ok(()))) {
        match runtime
            .acquire(
                request("provider", "after-disable", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await
        {
            Err(error) => admission_error = Some(error),
            Ok(unexpected) => unexpected_release = unexpected.release().await,
        }
    }
    let released = permit.release().await;
    let route_closed = runtime.close().await;
    let owner_closed = owner.close().await;
    let writer_closed = writer.close().await;

    assert!(
        revoked_while_held,
        "disable must revoke before its SQL commit"
    );
    assert!(
        waited_for_release,
        "disable completed before the other pool released its writer transaction: {disabled:?}"
    );
    committed.unwrap();
    disabled.unwrap().unwrap();
    assert!(persisted.unwrap() == expected);
    assert_eq!(admission_error, Some(RouteError::Unavailable));
    unexpected_release.unwrap();
    released.unwrap();
    route_closed.unwrap();
    owner_closed.unwrap();
    writer_closed.unwrap();

    let reopened = Store::open_existing(&url).await.unwrap();
    let durable = reopened.route_catalog().await;
    reopened.close().await.unwrap();
    assert!(durable.unwrap() == expected);
}

#[tokio::test]
async fn untrusted_engine_archive_is_rejected_before_execution() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("bad.gz");
    std::fs::write(&path, b"not the release").unwrap();
    assert!(matches!(
        MihomoArtifact::verify(path).await,
        Err(RouteError::Artifact)
    ));
}

#[cfg(all(unix, not(target_os = "tvos")))]
async fn fixture(mode: &str) -> (tempfile::TempDir, Arc<Owner>, Arc<RouteRuntime>, String) {
    let (directory, owner, runtime, nodes) = fixture_nodes(mode, 1).await;
    (directory, owner, runtime, nodes[0].clone())
}

#[cfg(all(unix, not(target_os = "tvos")))]
async fn fixture_nodes(
    mode: &str,
    count: usize,
) -> (
    tempfile::TempDir,
    Arc<Owner>,
    Arc<RouteRuntime>,
    Vec<String>,
) {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("tests/fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let controller = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = controller.local_addr().unwrap();
    let mut catalog = parsed(inlet.local_addr().unwrap().port());
    let mut inlets = vec![inlet];
    for index in 1..count {
        let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let mut node = catalog.nodes[0].clone();
        node.id = format!("node-fixture-{index}");
        node.name = format!("Fixture node {index}");
        node.mixed_port = inlet.local_addr().unwrap().port();
        catalog.nodes.push(node);
        inlets.push(inlet);
    }
    let nodes = catalog.nodes.iter().map(|node| node.id.clone()).collect();
    let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .route_stage_catalog(catalog)
                    .await
                    .map_err(|error| connect_error(error.into()))
            })
        })
        .await
        .unwrap();
    drop((controller, inlets));
    let runtime = crate::routes::runtime::attach_route_source(
        &owner,
        Some(engine::EngineSource::Fixture {
            executable,
            directory: directory.path().to_path_buf(),
            controller: address,
            mode: mode.to_owned(),
        }),
        Default::default(),
    )
    .await
    .unwrap();
    (directory, owner, runtime, nodes)
}

#[cfg(all(unix, not(target_os = "tvos")))]
fn generation_directory(directory: &std::path::Path) -> std::path::PathBuf {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .unwrap()
}

#[cfg(all(unix, not(target_os = "tvos")))]
#[tokio::test]
async fn supervised_fixture_stop_closes_connections_and_rejects_new_leases() {
    let (_directory, owner, runtime, node) = fixture("normal").await;
    let permit = runtime
        .acquire(
            request("provider", "request", 1, RouteSelection::Node(node.clone())),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    // Keep the transport token alive to verify controller-side disconnect independently of SDK cancellation.
    let client = RouteClient::new(permit.lease().clone(), CancellationToken::new()).unwrap();
    let mut socket = client.connect_tcp("fixture.invalid", 443).await.unwrap();
    socket.write_all(b"fixture nonce").await.unwrap();
    let mut reply = [0; 13];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"fixture nonce");
    runtime.set_enabled(node.clone(), false).await.unwrap();
    assert!(permit.cancellation().is_cancelled());
    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), socket.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(matches!(
        runtime
            .acquire(
                request("provider", "second", 1, RouteSelection::Node(node)),
                CancellationToken::new()
            )
            .await,
        Err(RouteError::Unavailable)
    ));
    owner.close().await.unwrap();
}

#[cfg(all(unix, not(target_os = "tvos")))]
#[tokio::test]
async fn controller_failure_reaps_owned_child_before_stop_returns_error() {
    let (directory, owner, runtime, node) = fixture("normal").await;
    let permit = runtime
        .acquire(
            request("provider", "request", 1, RouteSelection::Node(node.clone())),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let generation = generation_directory(directory.path());
    let pid: i32 = std::fs::read_to_string(generation.join("pid"))
        .unwrap()
        .parse()
        .unwrap();
    std::fs::write(generation.join("control-failure"), b"").unwrap();
    assert_eq!(
        runtime.set_enabled(node, false).await,
        Err(RouteError::Controller)
    );
    assert!(permit.cancellation().is_cancelled());
    assert_eq!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
        Err(nix::errno::Errno::ESRCH)
    );
    assert_eq!(runtime.close().await, Err(RouteError::Controller));
    assert!(owner.close().await.is_err());
}

#[cfg(all(unix, not(target_os = "tvos")))]
#[tokio::test]
async fn child_crash_revokes_lease_and_retains_failure_through_close() {
    let (directory, owner, runtime, node) = fixture("normal").await;
    let permit = runtime
        .acquire(
            request("provider", "request", 1, RouteSelection::Node(node)),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    std::fs::write(
        generation_directory(directory.path()).join("crash-now"),
        b"",
    )
    .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), runtime.failure())
            .await
            .unwrap(),
        RouteError::Engine
    );
    assert!(permit.cancellation().is_cancelled());
    assert_eq!(runtime.close().await, Err(RouteError::Engine));
    assert!(owner.close().await.is_err());
}

#[cfg(all(unix, not(target_os = "tvos")))]
#[tokio::test]
async fn close_kills_and_reaps_child_that_ignores_sigterm() {
    let (directory, owner, runtime, node) = fixture("ignore-term").await;
    let _permit = runtime
        .acquire(
            request("provider", "ignore-term", 1, RouteSelection::Node(node)),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let pid: i32 = std::fs::read_to_string(generation_directory(directory.path()).join("pid"))
        .unwrap()
        .parse()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(8), runtime.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
        Err(nix::errno::Errno::ESRCH)
    );
    owner.close().await.unwrap();
}
