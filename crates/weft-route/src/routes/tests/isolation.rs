use super::*;
use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

fn lease_directory(root: &Path, permit: &RoutePermit) -> PathBuf {
    let RouteEndpoint::Mixed { address } = permit.lease().endpoint else {
        panic!("proxy lease")
    };
    std::fs::read_dir(root)
        .unwrap()
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            let bytes = std::fs::read(path.join("config.yaml")).ok()?;
            let config: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            (config["listeners"][0]["port"].as_u64() == Some(u64::from(address.port())))
                .then_some(path)
        })
        .next()
        .expect("lease-owned generation")
}

fn pid(directory: &Path) -> i32 {
    std::fs::read_to_string(directory.join("pid"))
        .unwrap()
        .parse()
        .unwrap()
}

fn assert_reaped(pid: i32) {
    assert_eq!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None),
        Err(nix::errno::Errno::ESRCH)
    );
}

async fn wait_marker(path: &Path) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn untracked_handshake(directory: &Path, permit: &RoutePermit) -> tokio::net::TcpStream {
    let RouteEndpoint::Mixed { address } = permit.lease().endpoint else {
        panic!("proxy lease")
    };
    // This raw socket deliberately does not observe the lease cancellation token.
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(&[5, 1, 0]).await.unwrap();
    let mut greeting = [0; 2];
    socket.read_exact(&mut greeting).await.unwrap();
    assert_eq!(greeting, [5, 0]);
    let host = b"pending-handshake.invalid";
    socket
        .write_all(&[5, 1, 0, 3, host.len() as u8])
        .await
        .unwrap();
    socket.write_all(host).await.unwrap();
    socket.write_all(&443_u16.to_be_bytes()).await.unwrap();
    wait_marker(&directory.join("handshake-started")).await;
    let config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(directory.join("config.yaml")).unwrap()).unwrap();
    let snapshot: serde_json::Value = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!(
            "http://{}/connections",
            config["external-controller"].as_str().unwrap()
        ))
        .bearer_auth(config["secret"].as_str().unwrap())
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(snapshot["connections"].is_null());
    socket
}

async fn echo(socket: &mut tokio::io::DuplexStream, bytes: &[u8]) {
    tokio::time::timeout(Duration::from_secs(2), async {
        socket.write_all(bytes).await.unwrap();
        let mut response = vec![0; bytes.len()];
        socket.read_exact(&mut response).await.unwrap();
        assert_eq!(response, bytes);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn untracked_release_and_node_stop_reap_only_target_lease_engines() {
    // Same-node release, other-node release, management disable, controller failure.
    for (same_node, disable, control_failure) in [
        (true, false, false),
        (false, false, false),
        (false, true, false),
        (true, false, true),
    ] {
        let (directory, owner, runtime, nodes) = fixture_nodes("normal", 2).await;
        let first = runtime
            .acquire(
                request("provider-a", "a", 1, RouteSelection::Node(nodes[0].clone())),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let second = runtime
            .acquire(
                request(
                    "provider-b",
                    "b",
                    1,
                    RouteSelection::Node(nodes[usize::from(!same_node)].clone()),
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let first_directory = lease_directory(directory.path(), &first);
        let second_directory = lease_directory(directory.path(), &second);
        let first_pid = pid(&first_directory);
        let second_pid = pid(&second_directory);
        assert_ne!(first_pid, second_pid);
        assert_ne!(first.lease().endpoint, second.lease().endpoint);
        assert_ne!(
            first.lease().engine_generation,
            second.lease().engine_generation
        );
        let second_identity = second.lease().clone();
        let mut ongoing = second
            .client()
            .unwrap()
            .connect_tcp("ongoing.invalid", 443)
            .await
            .unwrap();
        echo(&mut ongoing, b"before release").await;
        let mut pending = untracked_handshake(&first_directory, &first).await;
        if control_failure {
            std::fs::write(first_directory.join("control-failure"), b"").unwrap();
        }
        let first_cancel = first.cancellation();
        let result = if disable {
            runtime.set_enabled(nodes[0].clone(), false).await
        } else {
            first.release().await
        };
        assert_eq!(
            result,
            if control_failure {
                Err(RouteError::Controller)
            } else {
                Ok(())
            }
        );
        assert!(first_cancel.is_cancelled());
        assert_reaped(first_pid);
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), pending.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
        assert!(!second.cancellation().is_cancelled());
        assert_eq!(second.lease(), &second_identity);
        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(second_pid), None),
            Ok(())
        );
        echo(&mut ongoing, b"same original connection after release").await;
        second.release().await.unwrap();
        assert_reaped(second_pid);
        assert_eq!(owner.close().await.is_err(), control_failure);
    }
}

#[tokio::test]
async fn node_limit_bounds_independent_engines_and_waiting_does_not_consume_attempt() {
    let (directory, owner, runtime, node) = fixture("normal").await;
    let mut permits = Vec::new();
    for index in 0..ProviderCapacity::DEFAULT.per_provider() {
        permits.push(
            runtime
                .acquire(
                    request(
                        &format!("provider-{index}"),
                        "node-slot",
                        1,
                        RouteSelection::Node(node.clone()),
                    ),
                    CancellationToken::new(),
                )
                .await
                .unwrap(),
        );
    }
    let waiting_runtime = runtime.clone();
    let waiting_node = node.clone();
    let waiting = tokio::spawn(async move {
        waiting_runtime
            .acquire(
                request(
                    "provider-third",
                    "node-slot",
                    1,
                    RouteSelection::Node(waiting_node),
                ),
                CancellationToken::new(),
            )
            .await
    });
    let mut status = runtime.status();
    tokio::time::timeout(Duration::from_secs(3), async {
        while status.borrow_and_update().queued_leases != 1 {
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let retired = permits.pop().unwrap();
    let old_generation = retired.lease().engine_generation;
    let old_pid = pid(&lease_directory(directory.path(), &retired));
    retired.release().await.unwrap();
    assert_reaped(old_pid);
    let replacement = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(replacement.lease().engine_generation > old_generation);
    assert!(!permits[0].cancellation().is_cancelled());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn three_providers_hold_four_proxy_processes_each_without_an_idle_validation_engine() {
    let (directory, owner, runtime, nodes) = fixture_nodes("normal", 3).await;
    let mut leases = Vec::new();
    let mut pids = BTreeSet::new();
    let mut generations = BTreeSet::new();
    for (index, node) in nodes.into_iter().enumerate() {
        for task in 0..4 {
            let permit = runtime
                .acquire(
                    request(
                        &format!("provider-{index}"),
                        &format!("request-{task}"),
                        1,
                        RouteSelection::Node(node.clone()),
                    ),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert!(pids.insert(pid(&lease_directory(directory.path(), &permit))));
            assert!(generations.insert(permit.lease().engine_generation));
            leases.push(permit);
        }
    }
    assert_eq!(pids.len(), 12);
    assert_eq!(
        std::fs::read_dir(directory.path())
            .unwrap()
            .filter(|entry| entry.as_ref().unwrap().path().is_dir())
            .count(),
        12
    );
    owner.close().await.unwrap();
    for pid in pids {
        assert_reaped(pid);
    }
    assert!(
        leases
            .iter()
            .all(|lease| lease.cancellation().is_cancelled())
    );
}

#[tokio::test]
async fn detached_handoff_lease_survives_runtime_close_and_cleans_up_once() {
    let (directory, owner, runtime, node) = fixture("normal").await;
    let permit = runtime
        .acquire(
            request(
                "provider-handoff",
                "transfer-1",
                1,
                RouteSelection::Node(node.clone()),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let sibling = runtime
        .acquire(
            request("provider-sibling", "transfer-2", 1, RouteSelection::Node(node)),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    assert!(matches!(
        permit.lease().endpoint,
        RouteEndpoint::Mixed { .. }
    ));
    let generation_dir = lease_directory(directory.path(), &permit);
    let sibling_dir = lease_directory(directory.path(), &sibling);
    let engine_pid = pid(&generation_dir);
    let sibling_pid = pid(&sibling_dir);
    assert_ne!(engine_pid, sibling_pid);

    // Use an independent transport token, matching a detached worker connection.
    let client = RouteClient::new(permit.lease().clone(), CancellationToken::new()).unwrap();
    let mut socket = client.connect_tcp("handoff.invalid", 443).await.unwrap();
    echo(&mut socket, b"before detach").await;

    let permit_cancel = permit.cancellation();
    let expected_lease = permit.lease().clone();
    let detached = permit.detach_for_handoff().await.unwrap();

    assert!(
        !permit_cancel.is_cancelled(),
        "detach_for_handoff must not cancel active.cancellation"
    );
    assert_eq!(detached.lease, expected_lease);
    assert_eq!(detached.engine_pid, Some(engine_pid as u32));
    assert_eq!(detached.engine_pgid, Some(engine_pid as u32));
    assert_eq!(detached.directory.as_deref(), Some(generation_dir.as_path()));
    assert_eq!(
        nix::unistd::getpgid(Some(nix::unistd::Pid::from_raw(engine_pid))),
        Ok(nix::unistd::Pid::from_raw(engine_pid))
    );
    assert_ne!(engine_pid, nix::unistd::getpgrp().as_raw());

    let encoded = serde_json::to_string(&detached).unwrap();
    let decoded: DetachedRouteLease = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, detached);

    echo(&mut socket, b"after detach before close").await;

    runtime.close().await.unwrap();
    owner.close().await.unwrap();

    // Non-detached sibling engine is still reaped normally on runtime close.
    assert_reaped(sibling_pid);
    assert!(!sibling_dir.exists());

    // Detached proxy engine and its TCP connection survive runtime close intact.
    assert_eq!(
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(engine_pid), None),
        Ok(())
    );
    assert!(generation_dir.exists());
    echo(&mut socket, b"after runtime close").await;

    // Settlement cleanup terminates the proxy engine cleanly and removes its directory.
    tokio::time::timeout(Duration::from_secs(5), decoded.cleanup())
        .await
        .unwrap();
    assert_reaped(engine_pid);
    assert!(!generation_dir.exists());

    let mut byte = [0];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), socket.read(&mut byte))
            .await
            .unwrap()
            .unwrap(),
        0
    );

    // Cleanup must be idempotent when invoked again after exit/removal.
    decoded.cleanup().await;
}

#[tokio::test]
async fn detached_handoff_cleanup_handles_sigkill_fallback_direct_lease_and_unsafe_pids() {
    // 1. Proxy engine ignoring SIGTERM is still terminated via SIGKILL fallback.
    {
        let (directory, owner, runtime, node) = fixture("ignore-term").await;
        let permit = runtime
            .acquire(
                request(
                    "provider-ignore-term",
                    "transfer-kill",
                    1,
                    RouteSelection::Node(node),
                ),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let generation_dir = lease_directory(directory.path(), &permit);
        let engine_pid = pid(&generation_dir);
        let client = RouteClient::new(permit.lease().clone(), CancellationToken::new()).unwrap();
        let mut socket = client.connect_tcp("handoff-kill.invalid", 443).await.unwrap();
        echo(&mut socket, b"ignore-term before close").await;

        let detached = permit.detach_for_handoff().await.unwrap();
        runtime.close().await.unwrap();
        owner.close().await.unwrap();

        assert_eq!(
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(engine_pid), None),
            Ok(())
        );
        echo(&mut socket, b"ignore-term after close").await;

        tokio::time::timeout(Duration::from_secs(8), detached.cleanup())
            .await
            .unwrap();
        assert_reaped(engine_pid);
        assert!(!generation_dir.exists());
        let mut byte = [0];
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), socket.read(&mut byte))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }

    // 2. Direct leases detach with no engine PID or directories.
    let direct_lease = {
        let owner = fixture_store::owner("sqlite::memory:").await.unwrap();
        let runtime = crate::routes::attach_routes(&owner, None, Default::default())
            .await
            .unwrap();
        let permit = runtime
            .acquire(
                request("provider-direct", "direct-1", 1, RouteSelection::Direct),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let expected_lease = permit.lease().clone();
        let detached = permit.detach_for_handoff().await.unwrap();
        assert_eq!(detached.lease, expected_lease);
        assert_eq!(detached.engine_pid, None);
        assert_eq!(detached.engine_pgid, None);
        assert_eq!(detached.directory, None);
        assert_eq!(detached.extra_socket_dir, None);
        runtime.close().await.unwrap();
        owner.close().await.unwrap();
        detached.cleanup().await;
        expected_lease
    };

    // 3. Unsafe PIDs/PGIDs (0, 1, self, self PGID, out-of-range) are ignored while
    //    directories and extra_socket_dir are still cleaned up safely.
    let temp = tempfile::tempdir().unwrap();
    let dir_a = temp.path().join("gen-a");
    let extra_a = temp.path().join("extra-a");
    let extra_b = temp.path().join("extra-b");
    std::fs::create_dir(&dir_a).unwrap();
    std::fs::create_dir(&extra_a).unwrap();
    std::fs::create_dir(&extra_b).unwrap();

    let self_pid = std::process::id();
    let self_pgid = u32::try_from(nix::unistd::getpgrp().as_raw()).unwrap();

    let unsafe_async = DetachedRouteLease {
        lease: direct_lease.clone(),
        engine_pid: Some(self_pid),
        engine_pgid: Some(self_pgid),
        directory: Some(dir_a.clone()),
        extra_socket_dir: Some(extra_a.clone()),
    };
    unsafe_async.cleanup().await;
    assert!(!dir_a.exists());
    assert!(!extra_a.exists());

    for (engine_pid, engine_pgid) in [(Some(0), Some(1)), (Some(1), Some(u32::MAX))] {
        let unsafe_sync = DetachedRouteLease {
            lease: direct_lease.clone(),
            engine_pid,
            engine_pgid,
            directory: None,
            extra_socket_dir: Some(extra_b.clone()),
        };
        unsafe_sync.cleanup_blocking();
    }
    assert!(!extra_b.exists());
}
