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
            request(
                "provider-sibling",
                "transfer-2",
                1,
                RouteSelection::Node(node),
            ),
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
    assert_eq!(
        detached.directory.as_deref(),
        Some(generation_dir.as_path())
    );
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
        let mut socket = client
            .connect_tcp("handoff-kill.invalid", 443)
            .await
            .unwrap();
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
        assert_eq!(detached.trusted_root, None);
        assert_eq!(detached.marker_token, None);
        assert_eq!(detached.process_start_id, None);
        assert_eq!(detached.remote_engine, None);
        runtime.close().await.unwrap();
        owner.close().await.unwrap();
        detached.cleanup().await;
        expected_lease
    };

    // 3. Unsafe PIDs/PGIDs (0, 1, self, self PGID, out-of-range) and unverified/forged
    //    directories must fail closed: never signal and never delete arbitrary directories.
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
        trusted_root: None,
        marker_token: None,
        process_start_id: None,
        remote_engine: None,
    };
    unsafe_async.cleanup().await;
    assert!(dir_a.exists());
    assert!(extra_a.exists());

    for (engine_pid, engine_pgid) in [(Some(0), Some(1)), (Some(1), Some(u32::MAX))] {
        let unsafe_sync = DetachedRouteLease {
            lease: direct_lease.clone(),
            engine_pid,
            engine_pgid,
            directory: None,
            extra_socket_dir: Some(extra_b.clone()),
            trusted_root: None,
            marker_token: None,
            process_start_id: None,
            remote_engine: None,
        };
        unsafe_sync.cleanup_blocking();
    }
    assert!(extra_b.exists());
}

#[tokio::test]
async fn forged_detached_lease_cannot_delete_arbitrary_directories() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("trusted-root");
    let victim_outside = temp.path().join("victim-outside");
    let victim_wrong_prefix = root.join("not-a-generation");
    let victim_unmarked = root.join("generation-unmarked");
    let victim_bad_token = root.join("generation-bad-token");
    let victim_symlink_target = temp.path().join("symlink-target");
    let victim_symlink = root.join("generation-symlink");
    let victim_symlink_marker_dir = root.join("generation-symlink-marker");
    let outside_marker = temp.path().join("outside-marker.json");

    for dir in [
        &root,
        &victim_outside,
        &victim_wrong_prefix,
        &victim_unmarked,
        &victim_bad_token,
        &victim_symlink_target,
        &victim_symlink_marker_dir,
    ] {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("keep.txt"), b"important").unwrap();
    }
    symlink(&victim_symlink_target, &victim_symlink).unwrap();

    let canonical_root = std::fs::canonicalize(&root).unwrap();
    let canonical_bad = std::fs::canonicalize(&victim_bad_token).unwrap();
    std::fs::write(
        victim_bad_token.join(".weft-route-generation.json"),
        serde_json::to_vec(&serde_json::json!({
            "marker_token": "actual-secret-token",
            "trusted_root": canonical_root,
            "directory": canonical_bad,
        }))
        .unwrap(),
    )
    .unwrap();

    let canonical_sym_marker_dir = std::fs::canonicalize(&victim_symlink_marker_dir).unwrap();
    std::fs::write(
        &outside_marker,
        serde_json::to_vec(&serde_json::json!({
            "marker_token": "forged-token",
            "trusted_root": canonical_root,
            "directory": canonical_sym_marker_dir,
        }))
        .unwrap(),
    )
    .unwrap();
    symlink(
        &outside_marker,
        victim_symlink_marker_dir.join(".weft-route-generation.json"),
    )
    .unwrap();

    let base_lease = RouteLease {
        plugin_id: "forged".into(),
        request_id: "req".into(),
        attempt: 1,
        lease_id: "lease-forged".into(),
        node_id: "node-1".into(),
        node_revision: "rev-1".into(),
        engine_generation: 1,
        endpoint: RouteEndpoint::Direct,
    };

    // Deserialized forged leases covering missing metadata, outside root, path traversal,
    // wrong prefix, missing marker, wrong marker token, symlinked dir, and symlinked marker.
    let forged_cases = vec![
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": victim_outside,
            "extra_socket_dir": null,
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": 999_999,
            "engine_pgid": 999_999,
            "directory": victim_outside,
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "forged-token",
            "process_start_id": "fake:1:2",
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": root.join("generation-a").join("..").join("..").join("victim-outside"),
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "forged-token",
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": victim_wrong_prefix,
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "forged-token",
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": victim_unmarked,
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "forged-token",
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": victim_bad_token,
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "wrong-token",
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": victim_symlink,
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "forged-token",
        }),
        serde_json::json!({
            "lease": base_lease,
            "engine_pid": null,
            "engine_pgid": null,
            "directory": victim_symlink_marker_dir,
            "extra_socket_dir": null,
            "trusted_root": root,
            "marker_token": "forged-token",
        }),
    ];

    for raw in forged_cases {
        let lease: DetachedRouteLease = serde_json::from_value(raw).unwrap();
        lease.cleanup().await;
        lease.cleanup_blocking();
    }

    for dir in [
        &victim_outside,
        &victim_wrong_prefix,
        &victim_unmarked,
        &victim_bad_token,
        &victim_symlink_target,
        &victim_symlink_marker_dir,
    ] {
        assert!(
            dir.join("keep.txt").exists(),
            "forged lease must never delete {}",
            dir.display()
        );
    }
    assert!(
        std::fs::symlink_metadata(&victim_symlink).is_ok(),
        "forged lease must never remove symlinked generation dir"
    );
}

#[tokio::test]
async fn detached_cleanup_never_signals_unrelated_or_recycled_process() {
    use std::os::unix::process::CommandExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("trusted-root");
    let gen_dir = root.join("generation-valid");
    std::fs::create_dir_all(&gen_dir).unwrap();
    let canonical_root = std::fs::canonicalize(&root).unwrap();
    let canonical_gen = std::fs::canonicalize(&gen_dir).unwrap();
    let marker_token = "verified-token-1234";
    std::fs::write(
        gen_dir.join(".weft-route-generation.json"),
        serde_json::to_vec(&serde_json::json!({
            "marker_token": marker_token,
            "trusted_root": canonical_root,
            "directory": canonical_gen,
        }))
        .unwrap(),
    )
    .unwrap();

    // Spawn a real unrelated process in its own process group.
    let mut unrelated = std::process::Command::new("/bin/sleep");
    unrelated.arg("60");
    // SAFETY: `setpgid(0, 0)` is async-signal-safe.
    unsafe {
        unrelated.pre_exec(|| {
            if nix::libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = unrelated.spawn().unwrap();
    let child_pid = child.id();
    let live_start_id = crate::routes::engine::capture_process_start_id(child_pid)
        .expect("must capture OS birth identity for live child");

    let base_lease = RouteLease {
        plugin_id: "provider".into(),
        request_id: "req".into(),
        attempt: 1,
        lease_id: "lease-1".into(),
        node_id: "node-1".into(),
        node_revision: "rev-1".into(),
        engine_generation: 1,
        endpoint: RouteEndpoint::Direct,
    };

    // 1. Missing process_start_id -> must refuse to signal AND refuse to delete directory.
    let missing_start_id = DetachedRouteLease {
        lease: base_lease.clone(),
        engine_pid: Some(child_pid),
        engine_pgid: Some(child_pid),
        directory: Some(gen_dir.clone()),
        extra_socket_dir: None,
        trusted_root: Some(canonical_root.clone()),
        marker_token: Some(marker_token.into()),
        process_start_id: None,
        remote_engine: None,
    };
    missing_start_id.cleanup().await;
    assert!(
        child.try_wait().unwrap().is_none(),
        "unrelated child must stay alive"
    );
    assert!(
        gen_dir.exists(),
        "dir must not be removed when process validation fails"
    );

    // 2. PGID-only lease (no verifiable PID) -> must never call killpg and never delete dir.
    let pgid_only = DetachedRouteLease {
        lease: base_lease.clone(),
        engine_pid: None,
        engine_pgid: Some(child_pid),
        directory: Some(gen_dir.clone()),
        extra_socket_dir: None,
        trusted_root: Some(canonical_root.clone()),
        marker_token: Some(marker_token.into()),
        process_start_id: Some(live_start_id.clone()),
        remote_engine: None,
    };
    pgid_only.cleanup().await;
    assert!(
        child.try_wait().unwrap().is_none(),
        "PGID-only must never signal"
    );
    assert!(gen_dir.exists());

    // 3. Matching birth identity of an unrelated process whose cmdline does NOT match `gen_dir`
    //    -> must refuse to signal AND refuse to delete directory.
    let cmdline_mismatch = DetachedRouteLease {
        lease: base_lease.clone(),
        engine_pid: Some(child_pid),
        engine_pgid: Some(child_pid),
        directory: Some(gen_dir.clone()),
        extra_socket_dir: None,
        trusted_root: Some(canonical_root.clone()),
        marker_token: Some(marker_token.into()),
        process_start_id: Some(live_start_id),
        remote_engine: None,
    };
    cmdline_mismatch.cleanup().await;
    cmdline_mismatch.cleanup_blocking();
    assert!(
        child.try_wait().unwrap().is_none(),
        "process with non-matching cmdline must never be signalled"
    );
    assert!(gen_dir.exists());

    // 3b. Matching birth identity AND argv containing an unmarked directory (no verified
    //     generation marker) -> must still refuse to signal the unrelated process.
    let unmarked_dir = root.join("generation-unmarked-proc");
    std::fs::create_dir_all(&unmarked_dir).unwrap();
    let mut arg_matching = std::process::Command::new("/bin/sh");
    arg_matching
        .args(["-c", "sleep 60", "--"])
        .arg(&unmarked_dir);
    let mut arg_child = arg_matching.spawn().unwrap();
    let arg_child_pid = arg_child.id();
    let arg_start_id = crate::routes::engine::capture_process_start_id(arg_child_pid)
        .expect("must capture OS birth identity for arg_child");
    let unmarked_proc_lease = DetachedRouteLease {
        lease: base_lease.clone(),
        engine_pid: Some(arg_child_pid),
        engine_pgid: Some(arg_child_pid),
        directory: Some(unmarked_dir.clone()),
        extra_socket_dir: None,
        trusted_root: Some(canonical_root.clone()),
        marker_token: Some("nonexistent-token".into()),
        process_start_id: Some(arg_start_id),
        remote_engine: None,
    };
    unmarked_proc_lease.cleanup().await;
    unmarked_proc_lease.cleanup_blocking();
    assert!(
        arg_child.try_wait().unwrap().is_none(),
        "process without verified generation ownership marker must never be signalled"
    );
    assert!(unmarked_dir.exists());
    let _ = arg_child.kill();
    let _ = arg_child.wait();

    // 4. Recycled PID (mismatched process_start_id): must NEVER signal the unrelated process,
    //    while the verified generation directory belonging to the gone original engine is removed.
    let recycled_pid = DetachedRouteLease {
        lease: base_lease,
        engine_pid: Some(child_pid),
        engine_pgid: Some(child_pid),
        directory: Some(gen_dir.clone()),
        extra_socket_dir: None,
        trusted_root: Some(canonical_root),
        marker_token: Some(marker_token.into()),
        process_start_id: Some("recycled:0:0".into()),
        remote_engine: None,
    };
    recycled_pid.cleanup().await;
    assert!(
        child.try_wait().unwrap().is_none(),
        "recycled PID must never be signalled"
    );
    assert!(
        !gen_dir.exists(),
        "verified generation directory of already-gone engine should be cleaned up"
    );

    let _ = child.kill();
    let _ = child.wait();
}

#[tokio::test]
async fn cancelling_detach_for_handoff_cleans_up_detached_proxy_instead_of_orphaning() {
    use std::task::{Context, Poll, Waker};

    let (directory, owner, runtime, node) = fixture("normal").await;
    let permit = runtime
        .acquire(
            request(
                "provider-cancel",
                "cancel-detach-1",
                1,
                RouteSelection::Node(node),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let generation_dir = lease_directory(directory.path(), &permit);
    let engine_pid = pid(&generation_dir);

    // Poll `detach_for_handoff` once so `Command::DetachForHandoff` is enqueued and
    // the future suspends on the oneshot receiver without consuming the reply.
    let mut detach_fut = Box::pin(permit.detach_for_handoff());
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(
        matches!(detach_fut.as_mut().poll(&mut cx), Poll::Pending),
        "first poll should suspend waiting for actor reply"
    );

    // Wait until the actor has processed `Command::DetachForHandoff`, removed the active
    // lease, and sent `Ok(PendingDetachedLease)` into the oneshot channel buffer.
    let mut status = runtime.status();
    tokio::time::timeout(Duration::from_secs(3), async {
        while status.borrow_and_update().active_leases != 0 {
            status.changed().await.unwrap();
        }
    })
    .await
    .expect("actor should detach lease and reply");

    // Cancel the caller future BEFORE it consumes the oneshot reply.
    drop(detach_fut);

    // Armed `PendingDetachedLease::drop` must terminate the proxy engine and remove its dir.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let dead = matches!(
                nix::sys::signal::kill(nix::unistd::Pid::from_raw(engine_pid), None),
                Err(nix::errno::Errno::ESRCH)
            );
            if dead && !generation_dir.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("cancelled detach_for_handoff must not orphan detached proxy");

    runtime.close().await.unwrap();
    owner.close().await.unwrap();
}

#[tokio::test]
async fn route_engine_launcher_drives_remote_lifecycle_and_detached_cleanup() {
    use crate::routes::{
        LaunchEngineRequest, LaunchedEngine, RemoteRouteEngineHandle, RouteEngineLauncher,
    };
    use std::{
        future::Future,
        pin::Pin,
        sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    struct FixtureLauncher {
        check_calls: AtomicUsize,
        start_calls: AtomicUsize,
        stop_calls: AtomicUsize,
        children: Mutex<std::collections::HashMap<String, std::process::Child>>,
    }

    impl FixtureLauncher {
        fn new() -> Self {
            Self {
                check_calls: AtomicUsize::new(0),
                start_calls: AtomicUsize::new(0),
                stop_calls: AtomicUsize::new(0),
                children: Mutex::new(std::collections::HashMap::new()),
            }
        }
    }

    impl RouteEngineLauncher for FixtureLauncher {
        fn check_config<'a>(
            &'a self,
            request: &'a LaunchEngineRequest,
            _stop: &'a CancellationToken,
        ) -> Pin<Box<dyn Future<Output = Result<(), RouteError>> + Send + 'a>> {
            Box::pin(async move {
                self.check_calls.fetch_add(1, Ordering::SeqCst);
                let status = tokio::process::Command::new(&request.executable)
                    .arg("-d")
                    .arg(&request.directory)
                    .arg("-f")
                    .arg(request.directory.join("config.yaml"))
                    .arg("-t")
                    .status()
                    .await
                    .map_err(|_| RouteError::Engine)?;
                if status.success() {
                    Ok(())
                } else {
                    Err(RouteError::Engine)
                }
            })
        }

        fn start_engine<'a>(
            &'a self,
            request: &'a LaunchEngineRequest,
            _stop: &'a CancellationToken,
        ) -> Pin<Box<dyn Future<Output = Result<LaunchedEngine, RouteError>> + Send + 'a>> {
            Box::pin(async move {
                let n = self.start_calls.fetch_add(1, Ordering::SeqCst) + 1;
                let engine_id = format!("remote-eng-{n}");
                let child = std::process::Command::new(&request.executable)
                    .arg("-d")
                    .arg(&request.directory)
                    .arg("-f")
                    .arg(request.directory.join("config.yaml"))
                    .stdin(std::process::Stdio::null())
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .spawn()
                    .map_err(|_| RouteError::Engine)?;
                let pid = child.id();
                self.children
                    .lock()
                    .unwrap()
                    .insert(engine_id.clone(), child);
                Ok(LaunchedEngine {
                    remote: RemoteRouteEngineHandle {
                        supervisor_socket: PathBuf::from("/tmp/supervisor.sock"),
                        engine_id,
                    },
                    // Pure remote handle (no local PID) to test remote-only fail-closed cleanup.
                    engine_pid: None,
                    engine_pgid: None,
                    process_start_id: crate::routes::engine::capture_process_start_id(pid),
                })
            })
        }

        fn is_exited<'a>(
            &'a self,
            handle: &'a RemoteRouteEngineHandle,
        ) -> Pin<Box<dyn Future<Output = Result<bool, RouteError>> + Send + 'a>> {
            Box::pin(async move {
                let mut guard = self.children.lock().unwrap();
                match guard.get_mut(&handle.engine_id) {
                    Some(child) => Ok(child.try_wait().map_err(|_| RouteError::Engine)?.is_some()),
                    None => Ok(true),
                }
            })
        }

        fn stop_engine<'a>(
            &'a self,
            handle: &'a RemoteRouteEngineHandle,
        ) -> Pin<Box<dyn Future<Output = Result<(), RouteError>> + Send + 'a>> {
            Box::pin(async move {
                self.stop_calls.fetch_add(1, Ordering::SeqCst);
                let child = self.children.lock().unwrap().remove(&handle.engine_id);
                if let Some(mut child) = child {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                Ok(())
            })
        }

        fn start_stop(&self, handle: &RemoteRouteEngineHandle) {
            if let Some(mut child) = self.children.lock().unwrap().remove(&handle.engine_id) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let executable = directory.path().join("fixture-engine.py");
    std::fs::write(&executable, include_str!("fixture_engine.py")).unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let inlet = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let catalog = parsed(inlet.local_addr().unwrap().port());
    let node_id = catalog.nodes[0].id.clone();
    drop(inlet);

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

    let launcher = Arc::new(FixtureLauncher::new());
    let launcher_trait: Arc<dyn RouteEngineLauncher> = launcher.clone();
    let runtime = crate::routes::runtime::attach_route_source_with_launcher(
        &owner,
        Some(engine::EngineSource::Fixture {
            executable,
            directory: directory.path().to_path_buf(),
            controller: "127.0.0.1:0".parse().unwrap(),
            mode: "normal".into(),
        }),
        Some(launcher_trait),
        Default::default(),
    )
    .await
    .unwrap();

    let permit = runtime
        .acquire(
            request(
                "provider-remote",
                "remote-1",
                1,
                RouteSelection::Node(node_id),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let generation_dir = lease_directory(directory.path(), &permit);
    let detached = permit.detach_for_handoff().await.unwrap();
    assert!(detached.remote_engine.is_some());
    assert!(detached.trusted_root.is_some());
    assert!(detached.marker_token.is_some());

    runtime.close().await.unwrap();
    owner.close().await.unwrap();

    // Pure remote lease without launcher fails closed and does NOT delete generation_dir.
    detached.cleanup().await;
    assert!(generation_dir.exists());

    // Cleanup WITH launcher stops remote engine and removes verified generation_dir.
    detached
        .cleanup_with_launcher(Some(launcher.as_ref()))
        .await;
    assert!(!generation_dir.exists());
    assert!(launcher.check_calls.load(Ordering::SeqCst) >= 2);
    assert!(launcher.start_calls.load(Ordering::SeqCst) >= 2);
    assert!(launcher.stop_calls.load(Ordering::SeqCst) >= 2);
}
