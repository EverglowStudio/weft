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
