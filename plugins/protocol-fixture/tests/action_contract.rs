#![cfg(unix)]

use connectrpc::client::CallOptions;
use std::{
    future::Future,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    task::JoinHandle,
};
use weft_plugin_host::{Attempt, Endpoint, Error, Host, PluginHandle, Registration};
use weft_plugin_sdk::*;

const DEADLINE: Duration = Duration::from_secs(5);
const PENDING: Duration = Duration::from_millis(40);

fn options() -> CallOptions {
    CallOptions::default().with_timeout(DEADLINE)
}

fn events(marker: &Path) -> Vec<String> {
    std::fs::read_to_string(marker)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

async fn wait_for(marker: &Path, condition: impl Fn(&[String]) -> bool) -> Vec<String> {
    within(async {
        loop {
            let lines = events(marker);
            if condition(&lines) {
                return lines;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(DEADLINE, future)
        .await
        .expect("action contract deadline")
}

fn marked<'a>(lines: &'a [String], prefix: &str) -> &'a str {
    lines
        .iter()
        .find_map(|line| line.strip_prefix(prefix))
        .expect("fixture marker")
}

struct Resources {
    invocation: Invocation,
    scratch: PathBuf,
    gate: PathBuf,
}

async fn started(marker: &Path) -> Resources {
    let lines = wait_for(marker, |lines| {
        lines.iter().any(|line| line.starts_with("gate:"))
    })
    .await;
    let fields: Vec<_> = marked(&lines, "action:").split(':').collect();
    assert_eq!(fields.len(), 4);
    Resources {
        invocation: Invocation {
            instance_id: fields[0].into(),
            request_id: fields[1].into(),
            attempt: fields[2].parse().unwrap(),
            lease_id: fields[3].parse().unwrap(),
            ..Default::default()
        },
        scratch: marked(&lines, "scratch:").into(),
        gate: marked(&lines, "gate:").into(),
    }
}

async fn dropped(marker: &Path, resources: &Resources) {
    let expected = format!("action-dropped:{}", resources.invocation.lease_id);
    wait_for(marker, |lines| lines.contains(&expected)).await;
}

async fn release(resources: &Resources) {
    assert!(resources.scratch.exists());
    let mut gate = UnixStream::connect(&resources.gate).await.unwrap();
    gate.write_all(b"x").await.unwrap();
    let mut joined = Vec::new();
    within(gate.read_to_end(&mut joined)).await.unwrap();
    assert_eq!(joined, b"joined");
}

fn cleaned(marker: &Path, resources: &Resources) {
    assert!(!resources.scratch.exists());
    assert!(!resources.gate.exists());
    let lines = events(marker);
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("action:"))
            .count(),
        1,
        "no Action replay"
    );
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.starts_with("action-finished:"))
            .count(),
        1,
        "one exact finish hook"
    );
}

fn reaped(marker: &Path) {
    let lines = events(marker);
    let alive = Command::new("/bin/kill")
        .args(["-0", marked(&lines, "pid:")])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap()
        .success();
    assert!(!alive, "owned plugin process was not reaped");
    let socket = Path::new(marked(&lines, "socket:"));
    assert!(!socket.exists());
    assert!(!socket.parent().unwrap().exists());
    assert_eq!(
        lines.iter().filter(|line| line.starts_with("pid:")).count(),
        1,
        "no automatic process restart"
    );
}

async fn start(host: &Host, marker: &Path, mode: &str) -> PluginHandle {
    let mut registration = Registration::executable(
        "fixture",
        "fixture-v1",
        env!("CARGO_BIN_EXE_weft-plugin-fixture"),
    );
    let Endpoint::Executable(executable) = &mut registration.endpoint else {
        unreachable!()
    };
    executable
        .env
        .insert("WEFT_FIXTURE_MODE".into(), mode.into());
    executable
        .env
        .insert("WEFT_FIXTURE_MARKER".into(), marker.as_os_str().to_owned());
    host.register(registration).await.unwrap()
}

fn request(name: &str, payload: Vec<u8>) -> ActionRequest {
    ActionRequest {
        // Host admission must replace every part of this untrusted identity.
        invocation: Some(Invocation {
            instance_id: "wrong-instance".into(),
            request_id: "wrong-request".into(),
            attempt: 99,
            lease_id: 99,
            ..Default::default()
        })
        .into(),
        action: name.into(),
        payload,
        context: b"opaque\0context\xff".to_vec(),
        ..Default::default()
    }
}

fn launch(
    plugin: &PluginHandle,
    attempt: &Attempt,
    name: &str,
    payload: Vec<u8>,
    timeout: Duration,
) -> JoinHandle<Result<ActionResponse, Error>> {
    let plugin = plugin.clone();
    let attempt = attempt.clone();
    let request = request(name, payload);
    tokio::spawn(async move { plugin.action(&attempt, request, timeout).await })
}

async fn pending(future: &mut (impl Future + Unpin)) {
    assert!(
        tokio::time::timeout(PENDING, future).await.is_err(),
        "result returned before real cleanup"
    );
}

#[tokio::test]
async fn opaque_action_echo_uses_exact_lease_and_waits_for_pipe_and_scratch_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("events");
    let host = Host::new();
    let plugin = start(&host, &marker, "action-ok").await;
    assert!(
        plugin
            .manifest()
            .capabilities
            .iter()
            .any(|value| value == "action")
    );
    let attempt = Attempt::new("action-echo", 7).unwrap();
    let oversized = plugin
        .action(
            &attempt,
            request("fixture.echo.v1", vec![0; MAX_CONTROL_BYTES]),
            DEADLINE,
        )
        .await
        .unwrap_err();
    assert!(matches!(oversized, Error::Rpc(error) if error.code == ErrorCode::ResourceExhausted));
    let payload: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
    let mut call = launch(
        &plugin,
        &attempt,
        "fixture.echo.v1",
        payload.clone(),
        DEADLINE,
    );
    let resources = started(&marker).await;
    assert_eq!(
        resources.invocation.instance_id,
        plugin.manifest().instance_id
    );
    assert_eq!(resources.invocation.request_id, "action-echo");
    assert_eq!(resources.invocation.attempt, 7);
    assert_ne!(resources.invocation.lease_id, 0);
    dropped(&marker, &resources).await;
    pending(&mut call).await;
    release(&resources).await;
    let response = within(call).await.unwrap().unwrap();
    check_echo(response.invocation.as_option(), &resources.invocation).unwrap();
    assert_eq!(response.payload, payload);
    cleaned(&marker, &resources);
    let lines = events(&marker);
    let client = connect(marked(&lines, "socket:")).await.unwrap();
    let mut replay = request("fixture.echo.v1", Vec::new());
    replay.invocation = Some(resources.invocation.clone()).into();
    assert_eq!(
        client
            .action_with_options(replay, options())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    client
        .cancel_with_options(resources.invocation.clone(), options())
        .await
        .unwrap();
    drop(client);
    cleaned(&marker, &resources);
    host.close().await.unwrap();
    reaped(&marker);
}

#[tokio::test]
async fn accepted_action_business_error_is_not_replayed_or_a_cleanup_failure() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("events");
    let host = Host::new();
    let plugin = start(&host, &marker, "action-ok").await;
    let mut call = launch(
        &plugin,
        &Attempt::new("action-error", 1).unwrap(),
        "fixture.error.v1",
        Vec::new(),
        DEADLINE,
    );
    let resources = started(&marker).await;
    dropped(&marker, &resources).await;
    pending(&mut call).await;
    release(&resources).await;
    assert!(
        matches!(within(call).await.unwrap(), Err(Error::Rpc(error)) if error.code == ErrorCode::Unavailable)
    );
    cleaned(&marker, &resources);
    host.close().await.unwrap();
    reaped(&marker);
}

#[tokio::test]
async fn dropped_action_observer_does_not_drop_owned_cleanup_and_close_joins_it() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("events");
    let host = Host::new();
    let plugin = start(&host, &marker, "action-ok").await;
    let call = launch(
        &plugin,
        &Attempt::new("action-drop", 1).unwrap(),
        "fixture.pending.v1",
        Vec::new(),
        DEADLINE,
    );
    let resources = started(&marker).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    dropped(&marker, &resources).await;
    let mut close = tokio::spawn(async move { host.close().await });
    pending(&mut close).await;
    release(&resources).await;
    within(close).await.unwrap().unwrap();
    cleaned(&marker, &resources);
    reaped(&marker);
}

#[tokio::test]
async fn action_cancel_supersede_and_timeout_each_drain_without_replay() {
    for mode in ["cancel", "supersede", "timeout"] {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("events");
        let host = Host::new();
        let plugin = start(&host, &marker, "action-ok").await;
        let attempt = Attempt::new("action-stop", 1).unwrap();
        let timeout = if mode == "timeout" {
            Duration::from_millis(500)
        } else {
            DEADLINE
        };
        let mut call = launch(&plugin, &attempt, "fixture.pending.v1", Vec::new(), timeout);
        let resources = started(&marker).await;
        match mode {
            "cancel" => attempt.cancel(),
            "supersede" => {
                attempt.supersede(2).unwrap();
            }
            _ => {}
        }
        dropped(&marker, &resources).await;
        pending(&mut call).await;
        release(&resources).await;
        let error = within(call).await.unwrap().unwrap_err();
        match mode {
            "cancel" => assert!(matches!(error, Error::Cancelled)),
            "supersede" => assert!(matches!(error, Error::StaleAttempt)),
            _ => assert!(matches!(error, Error::Timeout), "{error:?}"),
        }
        cleaned(&marker, &resources);
        host.close().await.unwrap();
        reaped(&marker);
    }
}

#[tokio::test]
async fn action_cleanup_error_is_retained_after_owned_process_reaping() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("events");
    let host = Host::new();
    let plugin = start(&host, &marker, "action-cleanup-error").await;
    let mut call = launch(
        &plugin,
        &Attempt::new("action-cleanup", 1).unwrap(),
        "fixture.echo.v1",
        Vec::new(),
        DEADLINE,
    );
    let resources = started(&marker).await;
    dropped(&marker, &resources).await;
    pending(&mut call).await;
    release(&resources).await;
    let error = within(call).await.unwrap().unwrap_err();
    assert!(
        matches!(&error, Error::Cleanup(source) if matches!(source.as_ref(), Error::Rpc(rpc) if rpc.code == ErrorCode::Unavailable && rpc.message.as_deref() == Some("action scratch cleanup failed")))
    );
    // The process-owned directory is gone only after supervisor reaping;
    // the unsuccessful per-call unlink remains a typed failure, never an ACK.
    reaped(&marker);
    cleaned(&marker, &resources);
    assert_eq!(
        host.close().await.unwrap_err().to_string(),
        error.to_string()
    );
}

#[tokio::test]
async fn action_call_and_finish_errors_keep_both_typed_causes_after_reaping() {
    for name in ["fixture.denied.v1", "fixture.pending.v1"] {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("events");
        let host = Host::new();
        let plugin = start(&host, &marker, "action-cleanup-error").await;
        let attempt = Attempt::new("action-dual-error", 1).unwrap();
        let mut call = launch(&plugin, &attempt, name, Vec::new(), DEADLINE);
        let resources = started(&marker).await;
        if name == "fixture.pending.v1" {
            attempt.cancel();
        }
        dropped(&marker, &resources).await;
        pending(&mut call).await;
        release(&resources).await;
        let error = within(call).await.unwrap().unwrap_err();
        let Error::CallCleanup { cause, cleanup } = &error else {
            panic!("both Action and finish failures must be retained: {error:?}");
        };
        if name == "fixture.pending.v1" {
            assert!(matches!(cause.as_ref(), Error::Cancelled));
        } else {
            assert!(
                matches!(cause.as_ref(), Error::Rpc(rpc) if rpc.code == ErrorCode::PermissionDenied)
            );
        }
        assert!(matches!(cleanup.as_ref(), Error::Rpc(rpc) if rpc.code == ErrorCode::Unavailable));
        // The failing unlink follows real pipe EOF and worker join. Neither
        // cause may be delivered until the owned process and directory drain.
        reaped(&marker);
        cleaned(&marker, &resources);
        let same = |actual: Error| {
            let Error::CallCleanup {
                cause: actual_cause,
                cleanup: actual_cleanup,
            } = &actual
            else {
                panic!("sticky close/admission lost the two causes: {actual:?}");
            };
            assert!(Arc::ptr_eq(actual_cause, cause));
            assert!(Arc::ptr_eq(actual_cleanup, cleanup));
        };
        for _ in 0..2 {
            same(host.close().await.unwrap_err());
            same(plugin.close().await.unwrap_err());
        }
        same(plugin.wait_exit().await.unwrap_err());
        same(
            plugin
                .action(
                    &Attempt::new("after-dual-error", 1).unwrap(),
                    request("fixture.denied.v1", Vec::new()),
                    DEADLINE,
                )
                .await
                .unwrap_err(),
        );
        cleaned(&marker, &resources);
    }
}

#[tokio::test]
async fn action_wrong_echo_and_oversize_response_are_rejected_after_cleanup() {
    for (name, code) in [
        ("fixture.stale.v1", ErrorCode::Aborted),
        ("fixture.oversize.v1", ErrorCode::ResourceExhausted),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join("events");
        let host = Host::new();
        let plugin = start(&host, &marker, "action-ok").await;
        let mut call = launch(
            &plugin,
            &Attempt::new("action-invalid", 1).unwrap(),
            name,
            Vec::new(),
            DEADLINE,
        );
        let resources = started(&marker).await;
        dropped(&marker, &resources).await;
        pending(&mut call).await;
        release(&resources).await;
        assert!(
            matches!(within(call).await.unwrap(), Err(Error::Rpc(error)) if error.code == code)
        );
        cleaned(&marker, &resources);
        let close = host.close().await;
        if code == ErrorCode::Aborted {
            close.unwrap();
        } else {
            assert!(close.is_err());
        }
        reaped(&marker);
    }
}

#[tokio::test]
async fn unsupported_action_is_unimplemented_without_resolve_fallback() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("events");
    let host = Host::new();
    let plugin = start(&host, &marker, "").await;
    let attempt = Attempt::new("unsupported", 1).unwrap();
    let error = plugin
        .action(&attempt, request("fixture.echo.v1", Vec::new()), DEADLINE)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Rpc(error) if error.code == ErrorCode::Unimplemented));
    // Exercise the SDK's capability check over the real UDS as well.
    let lines = events(&marker);
    let client = connect(marked(&lines, "socket:")).await.unwrap();
    let lease = client
        .open_with_options(
            Invocation {
                instance_id: plugin.manifest().instance_id.clone(),
                request_id: "wire-unsupported".into(),
                attempt: 1,
                ..Default::default()
            },
            options(),
        )
        .await
        .unwrap()
        .into_owned();
    let mut request = request("fixture.echo.v1", Vec::new());
    request.invocation = Some(lease.clone()).into();
    assert_eq!(
        client
            .action_with_options(request, options())
            .await
            .unwrap_err()
            .code,
        ErrorCode::Unimplemented
    );
    client.cancel_with_options(lease, options()).await.unwrap();
    drop(client);
    assert!(
        !events(&marker)
            .iter()
            .any(|line| line.starts_with("action:") || line == "read")
    );
    // The unsupported method has not poisoned ordinary resolve calls.
    plugin
        .describe(
            &attempt,
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            DEADLINE,
        )
        .await
        .unwrap();
    host.close().await.unwrap();
    reaped(&marker);
}

#[tokio::test]
async fn accepted_action_process_exit_never_restarts_or_replays_the_call() {
    let directory = tempfile::tempdir().unwrap();
    let marker = directory.path().join("events");
    let host = Host::new();
    let plugin = start(&host, &marker, "action-ok").await;
    let call = launch(
        &plugin,
        &Attempt::new("action-crash", 1).unwrap(),
        "fixture.crash.v1",
        Vec::new(),
        DEADLINE,
    );
    assert!(within(call).await.unwrap().is_err());
    assert!(host.close().await.is_err());
    reaped(&marker);
    assert_eq!(
        events(&marker)
            .iter()
            .filter(|line| line.starts_with("action:"))
            .count(),
        1
    );
}
