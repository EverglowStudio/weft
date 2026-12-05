#![cfg(unix)]
#[path = "process_contract/progress.rs"]
mod progress;
use std::{
    collections::HashSet,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    process::{Command, Stdio},
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};
use weft_plugin_host::{Attempt, Endpoint, Error, Host, PluginHandle, Registration};
use weft_plugin_sdk::*;

const CALL_TIMEOUT: Duration = Duration::from_secs(5);
// Reaping a hung Cancel + Shutdown uses up to 2 * CONTROL_TIMEOUT + shutdown_timeout.
const CONTROL_REAP_TIMEOUT: Duration = Duration::from_secs(15);
fn registration(mode: &str, marker: &Path, id: &str) -> Registration {
    let mut value =
        Registration::executable(id, "fixture-v1", env!("CARGO_BIN_EXE_weft-plugin-fixture"));
    let Endpoint::Executable(executable) = &mut value.endpoint else {
        unreachable!()
    };
    executable
        .env
        .insert("WEFT_FIXTURE_MODE".into(), mode.into());
    executable
        .env
        .insert("WEFT_FIXTURE_MARKER".into(), marker.as_os_str().to_owned());
    executable.env.insert("WEFT_FIXTURE_ID".into(), id.into());
    value.shutdown_timeout = Duration::from_millis(100);
    value
}
fn events(marker: &Path) -> Vec<String> {
    std::fs::read_to_string(marker)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}
fn pid(marker: &Path) -> u32 {
    events(marker)
        .into_iter()
        .find_map(|line| {
            line.strip_prefix("pid:")
                .and_then(|value| value.parse().ok())
        })
        .expect("child PID marker")
}
fn socket(marker: &Path) -> PathBuf {
    events(marker)
        .into_iter()
        .find_map(|line| line.strip_prefix("socket:").map(PathBuf::from))
        .expect("socket marker")
}
fn assert_reaped(marker: &Path) {
    let alive = Command::new("/bin/kill")
        .args(["-0", &pid(marker).to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("probe child PID")
        .success();
    assert!(!alive, "owned child must have been reaped");
    let path = socket(marker);
    assert!(!path.exists(), "owned socket must be removed");
    assert!(
        !path.parent().expect("owned socket directory").exists(),
        "owned socket directory must be removed"
    );
}
async fn wait_for(marker: &Path, condition: impl Fn(&[String]) -> bool) {
    tokio::time::timeout(CALL_TIMEOUT, async {
        loop {
            if condition(&events(marker)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|error| {
        panic!(
            "fixture condition deadline: {error}; events: {:?}",
            events(marker)
        );
    });
}
async fn start(host: &Host, dir: &Path, mode: &str, id: &str) -> (PluginHandle, PathBuf) {
    let marker = dir.join(format!("{id}.events"));
    let plugin = host
        .register(registration(mode, &marker, id))
        .await
        .expect("register child");
    (plugin, marker)
}
fn discover(cursor: Vec<u8>) -> DiscoverRequest {
    DiscoverRequest {
        target: "root".into(),
        page_size: 128,
        cursor,
        ..Default::default()
    }
}
async fn list(
    plugin: &PluginHandle,
    attempt: &Attempt,
    request: DiscoverRequest,
    timeout: Duration,
) -> Result<(), Error> {
    let mut stream = plugin.discover_stream(attempt, request, timeout)?;
    let business = async {
        while stream.message().await?.is_some() {}
        Ok(())
    }
    .await;
    if let Err(cause) = business {
        return match stream.cancel_and_wait().await {
            Ok(()) | Err(Error::Cancelled) => Err(cause),
            Err(error) => Err(error),
        };
    }
    Ok(())
}

fn read_request() -> ReadRequest {
    ReadRequest {
        target: Some(Target {
            id: "file-0".into(),
            version: "synthetic-v1".into(),
            size: Some(20 * MAX_CHUNK_BYTES as u64 + 37),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

fn call_cleanup(error: &Error) -> (&Arc<Error>, &Arc<Error>) {
    let Error::CallCleanup { cause, cleanup } = error else {
        panic!("call and cleanup failures must both remain typed: {error:?}");
    };
    (cause, cleanup)
}

fn same_call_cleanup(actual: &Error, expected: &Error) {
    let (cause, cleanup) = call_cleanup(actual);
    let (expected_cause, expected_cleanup) = call_cleanup(expected);
    assert!(Arc::ptr_eq(cause, expected_cause));
    assert!(Arc::ptr_eq(cleanup, expected_cleanup));
}

struct SuspendedCaller(tokio::sync::Notify);
impl Wake for SuspendedCaller {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.notify_one();
    }
}
async fn buffer_without_delivery<F: Future>(mut call: Pin<&mut F>) {
    let ready = Arc::new(SuspendedCaller(tokio::sync::Notify::new()));
    let waker = Waker::from(ready.clone());
    {
        let mut context = Context::from_waker(&waker);
        assert!(matches!(call.as_mut().poll(&mut context), Poll::Pending));
    }
    // The call is now suspended at its worker's oneshot. Wait for the send to
    // wake it, without polling the call again or consuming its buffered result.
    tokio::time::timeout(CALL_TIMEOUT, ready.0.notified())
        .await
        .expect("worker must buffer a result before replacement");
}

#[tokio::test]
async fn replacement_rejects_buffered_discover_and_resolve_results() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "", "fixture").await;
    let discover_attempt = Attempt::new("buffered-discover", 1).unwrap();
    let resolve_attempt = Attempt::new("buffered-resolve", 1).unwrap();
    let mut listing = plugin
        .discover_stream(&discover_attempt, discover(Vec::new()), CALL_TIMEOUT)
        .unwrap();
    let mut old_discover = Box::pin(listing.message());
    let mut old_resolve = Box::pin(plugin.describe(
        &resolve_attempt,
        DiscoverRequest {
            target: "file-0".into(),
            ..Default::default()
        },
        CALL_TIMEOUT,
    ));
    buffer_without_delivery(old_discover.as_mut()).await;
    buffer_without_delivery(old_resolve.as_mut()).await;

    host.remove("fixture").await.unwrap();
    assert_reaped(&marker);
    let replacement_marker = dir.path().join("replacement.events");
    let replacement = host
        .register(registration("", &replacement_marker, "fixture"))
        .await
        .unwrap();
    assert_ne!(
        plugin.manifest().instance_id,
        replacement.manifest().instance_id
    );
    discover_attempt.ensure_current().unwrap();
    resolve_attempt.ensure_current().unwrap();
    assert!(matches!(old_discover.await, Err(Error::Closed)));
    assert!(matches!(old_resolve.await, Err(Error::Closed)));
    list(
        &replacement,
        &discover_attempt,
        discover(Vec::new()),
        CALL_TIMEOUT,
    )
    .await
    .unwrap();
    host.close().await.unwrap();
    assert_reaped(&replacement_marker);
}

#[tokio::test]
async fn remote_read_deadline_retains_origin_and_does_not_poison_the_host() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "wire-read-timeout", "fixture").await;
    let mut stream = plugin
        .read(
            &Attempt::new("remote-read-deadline", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let error = tokio::time::timeout(CALL_TIMEOUT, stream.message())
        .await
        .expect("original call deadline bounds the remote failure")
        .unwrap_err();
    let Error::RemoteTimeout(rpc) = &error else {
        panic!("wire DeadlineExceeded must not become a local Host timeout");
    };
    assert_eq!(rpc.code, ErrorCode::DeadlineExceeded);
    assert_eq!(
        rpc.message.as_deref(),
        Some("fixture upstream read deadline")
    );
    assert_eq!(error.to_string(), "remote plugin call deadline exceeded");
    let Error::RemoteTimeout(repeated) = stream.cancel_and_wait().await.unwrap_err() else {
        panic!("the completed read must keep its original terminal error");
    };
    assert!(Arc::ptr_eq(rpc, &repeated));
    // A successful independent call on the same instance proves this did not
    // take the fatal RPC path. It does not retry the failed Read.
    list(
        &plugin,
        &Attempt::new("after-remote-read-deadline", 1).unwrap(),
        discover(Vec::new()),
        CALL_TIMEOUT,
    )
    .await
    .unwrap();
    let lines = events(&marker);
    assert_eq!(
        lines.iter().filter(|line| line.as_str() == "read").count(),
        1
    );
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.as_str() == "read-timeout")
            .count(),
        1
    );
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.as_str() == "cancel")
            .count(),
        2
    );
    assert!(!lines.iter().any(|line| line == "shutdown"));
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn remote_read_observation_and_cleanup_deadlines_survive_actual_reaping() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "wire-read-timeout-tail", "fixture").await;
    let mut stream = plugin
        .read(
            &Attempt::new("remote-read-deadline-tail", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let error = tokio::time::timeout(CALL_TIMEOUT, stream.message())
        .await
        .expect("original cleanup/reap budget remains in force")
        .unwrap_err();
    let (primary, cleanup) = call_cleanup(&error);
    let Error::CallObservation { cause, observation } = primary.as_ref() else {
        panic!("business and observation origins must both remain typed");
    };
    for (branch, message) in [
        (cause, "fixture upstream read deadline"),
        (observation, "fixture observation deadline"),
        (cleanup, "fixture cancellation deadline"),
    ] {
        let Error::RemoteTimeout(rpc) = branch.as_ref() else {
            panic!("all three wire deadlines must retain their origin");
        };
        assert_eq!(rpc.code, ErrorCode::DeadlineExceeded);
        assert_eq!(rpc.message.as_deref(), Some(message));
    }
    same_call_cleanup(&stream.cancel_and_wait().await.unwrap_err(), &error);
    assert_reaped(&marker);
    same_call_cleanup(&stream.message().await.unwrap_err(), &error);
    same_call_cleanup(&host.close().await.unwrap_err(), &error);
    let lines = events(&marker);
    assert_eq!(
        lines.iter().filter(|line| line.as_str() == "read").count(),
        1
    );
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.as_str() == "cancel")
            .count(),
        1
    );
    assert!(lines.iter().any(|line| line == "shutdown"));
}

#[tokio::test]
async fn cancel_rpc_failures_are_reported_after_process_reaping() {
    for mode in [
        "wire-cancel-error",
        "wire-cancel-canceled",
        "wire-cancel-timeout",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let mut stream = plugin
            .read(
                &Attempt::new("failed-cancel", 1).unwrap(),
                read_request(),
                CALL_TIMEOUT,
            )
            .unwrap();
        assert!(stream.message().await.unwrap().is_some());
        let error = tokio::time::timeout(CONTROL_REAP_TIMEOUT, stream.cancel_and_wait())
            .await
            .expect("cleanup must not wait on its own tracked worker")
            .unwrap_err();
        let (cause, source) = call_cleanup(&error);
        assert!(matches!(cause.as_ref(), Error::Cancelled));
        match mode {
            "wire-cancel-error" => {
                assert!(
                    matches!(source.as_ref(), Error::Rpc(rpc) if rpc.code == ErrorCode::Unavailable)
                );
            }
            "wire-cancel-canceled" => assert!(matches!(source.as_ref(), Error::Cancelled)),
            _ => match source.as_ref() {
                // The Host and Connect client enforce the same control deadline.
                Error::Timeout => {}
                Error::RemoteTimeout(rpc) => assert_eq!(rpc.code, ErrorCode::DeadlineExceeded),
                _ => panic!("cancellation cleanup must retain a deadline error"),
            },
        }
        // No close/wait_exit call may be needed to make this assertion pass.
        assert_reaped(&marker);
        let lines = events(&marker);
        assert!(lines.iter().any(|line| line == "cancel"));
        assert!(lines.iter().any(|line| line == "shutdown"));
        assert!(!lines.iter().any(|line| line == "closed"));
        same_call_cleanup(&stream.cancel_and_wait().await.unwrap_err(), &error);
        same_call_cleanup(&stream.message().await.unwrap_err(), &error);
        same_call_cleanup(&host.close().await.unwrap_err(), &error);
        same_call_cleanup(&host.close().await.unwrap_err(), &error);
    }
}

#[tokio::test]
async fn discovery_cleanup_failure_is_reported_after_process_reaping() {
    for method in ["discover", "resolve"] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), "wire-cancel-error", "fixture").await;
        let attempt = Attempt::new("unary-cleanup", 1).unwrap();
        let result = tokio::time::timeout(CALL_TIMEOUT, async {
            if method == "discover" {
                list(&plugin, &attempt, discover(Vec::new()), CALL_TIMEOUT)
                    .await
                    .map(|_| ())
            } else {
                plugin
                    .describe(
                        &attempt,
                        DiscoverRequest {
                            target: "file-0".into(),
                            ..Default::default()
                        },
                        CALL_TIMEOUT,
                    )
                    .await
                    .map(|_| ())
            }
        })
        .await
        .expect("discovery cleanup must not wait on its own tracked worker");
        assert!(matches!(result, Err(Error::Cleanup(_))), "{method}");
        assert_reaped(&marker);
        assert!(matches!(host.close().await, Err(Error::Cleanup(_))));
    }
}

#[tokio::test]
async fn interrupted_cancel_wait_still_joins_process_reaping() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let marker = dir.path().join("fixture.events");
    let mut spec = registration("wire-cancel-error", &marker, "fixture");
    spec.shutdown_timeout = Duration::from_secs(1);
    let plugin = host.register(spec).await.unwrap();
    let mut stream = plugin
        .read(
            &Attempt::new("interrupted-cleanup", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let mut cleanup = Box::pin(stream.cancel_and_wait());
    tokio::select! {
        biased;
        result = &mut cleanup => panic!("cleanup returned before process grace elapsed: {result:?}"),
        _ = wait_for(&marker, |lines| lines.iter().any(|line| line == "shutdown")) => {},
    }
    drop(cleanup);
    let error = tokio::time::timeout(CALL_TIMEOUT, stream.cancel_and_wait())
        .await
        .expect("retry must finish waiting for process reaping")
        .unwrap_err();
    let (cause, cleanup) = call_cleanup(&error);
    assert!(matches!(cause.as_ref(), Error::Cancelled));
    assert!(matches!(cleanup.as_ref(), Error::Rpc(rpc) if rpc.code == ErrorCode::Unavailable));
    assert_reaped(&marker);
    same_call_cleanup(&stream.cancel_and_wait().await.unwrap_err(), &error);
    same_call_cleanup(&host.close().await.unwrap_err(), &error);
    same_call_cleanup(&host.close().await.unwrap_err(), &error);
}

#[tokio::test]
async fn independent_process_pages_resolves_and_streams_a_pinned_range() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "", "fixture").await;
    assert_ne!(pid(&marker), std::process::id());
    let attempt = Attempt::new("paged-discovery", 1).unwrap();
    let mut ids = HashSet::new();
    let mut pages = Vec::new();
    let mut listing = plugin
        .discover_stream(&attempt, discover(Vec::new()), CALL_TIMEOUT)
        .unwrap();
    while let Some(page) = listing.message().await.unwrap() {
        pages.push(page.targets.len());
        for target in page.targets {
            assert!(ids.insert(target.id));
        }
    }
    assert_eq!(pages, [128, 128, 1]);
    assert_eq!(ids.len(), 257);
    let resolved = plugin
        .describe(
            &attempt,
            DiscoverRequest {
                target: "file-7".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    let offset = 233;
    let length = 2 * MAX_CHUNK_BYTES as u64 + 47;
    let request = ReadRequest {
        target: Some(resolved).into(),
        offset,
        length: Some(length),
        ..Default::default()
    };
    let mut stream = plugin.read(&attempt, request, CALL_TIMEOUT).unwrap();
    let mut received = 0;
    let mut progress = false;
    let mut complete = false;
    while let Some(frame) = stream.message().await.unwrap() {
        assert_eq!(frame.invocation.request_id, "paged-discovery");
        assert_eq!(frame.invocation.instance_id, plugin.manifest().instance_id);
        assert_ne!(frame.invocation.lease_id, 0);
        assert_eq!(frame.offset, offset + received);
        assert!(
            frame
                .data
                .iter()
                .enumerate()
                .all(|(index, byte)| *byte == ((frame.offset + index as u64) % 251) as u8)
        );
        received += frame.data.len() as u64;
        progress |= frame.progress.is_set();
        complete |= frame.complete;
    }
    assert_eq!(received, length);
    assert!(progress && complete);
    assert!(stream.message().await.unwrap().is_none());
    let report = plugin.close().await.unwrap();
    assert!(!report.forced && report.status.unwrap().success());
    host.close().await.unwrap();
    assert!(events(&marker).iter().any(|line| line == "closed"));
    assert_reaped(&marker);
}

#[tokio::test]
async fn incremental_listing_separates_page_cursors_ranges_and_checkpoints() {
    use incremental_discovery::Start;
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, _) = start(&host, dir.path(), "incremental", "bounded").await;
    let attempt = Attempt::new("backfill", 1).unwrap();
    let request = |start| DiscoverRequest {
        incremental: Some(IncrementalDiscovery {
            start: Some(start),
            ..Default::default()
        })
        .into(),
        page_size: 2,
        ..discover(Vec::new())
    };
    let backfill = request(Start::Backfill(Box::new(DiscoveryRange {
        after: 252u64.to_le_bytes().to_vec(),
        through: 255u64.to_le_bytes().to_vec(),
        ..Default::default()
    })));
    let (unsupported, _) = start(&host, dir.path(), "", "ordinary").await;
    assert!(
        matches!(unsupported.discover_stream(&attempt, backfill.clone(), CALL_TIMEOUT), Err(Error::Rpc(e)) if e.code == ErrorCode::Unimplemented)
    );
    let mut listing = plugin
        .discover_stream(&attempt, backfill, CALL_TIMEOUT)
        .unwrap();
    let page = listing.message().await.unwrap().unwrap();
    assert_eq!(page.targets.len(), 2);
    assert_eq!(page.targets[0].id, "file-252");
    assert_eq!(page.targets[0].public_metadata, 252u64.to_le_bytes());
    assert!(!page.cursor.is_empty() && page.candidate_checkpoint.is_empty());
    let last = listing.message().await.unwrap().unwrap();
    assert_eq!(last.targets.len(), 1);
    assert_eq!(last.targets[0].id, "file-254");
    assert_eq!(last.candidate_checkpoint, 255u64.to_le_bytes());
    assert!(listing.message().await.unwrap().is_none());
    let mut next = plugin
        .discover_stream(
            &attempt,
            request(Start::Checkpoint(last.candidate_checkpoint)),
            CALL_TIMEOUT,
        )
        .unwrap();
    let last = next.message().await.unwrap().unwrap();
    assert_eq!(last.targets.len(), 2);
    assert_eq!(last.targets[1].id, "file-256");
    assert_eq!(last.candidate_checkpoint, 257u64.to_le_bytes());
    assert!(next.message().await.unwrap().is_none());
    host.close().await.unwrap();
}

#[tokio::test]
async fn streaming_catalog_requires_current_protocol_and_resumes_the_exact_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "", "catalog").await;
    assert_eq!(plugin.manifest().protocol_version, PROTOCOL_VERSION);
    let attempt = Attempt::new("stream-contract", 1).unwrap();
    let mut stream = plugin
        .discover_stream(&attempt, discover(Vec::new()), CALL_TIMEOUT)
        .unwrap();
    let first = stream.message().await.unwrap().unwrap();
    assert_eq!(
        (first.entry.id.as_str(), first.targets.len(), first.r#final),
        ("root", 128, false)
    );
    stream.cancel_and_wait().await.unwrap();
    let mut resumed = plugin
        .discover_stream(&attempt, discover(first.cursor), CALL_TIMEOUT)
        .unwrap();
    let second = resumed.message().await.unwrap().unwrap();
    assert_eq!(second.targets[0].id, "file-128");
    let last = resumed.message().await.unwrap().unwrap();
    assert!(last.r#final);
    assert_eq!(last.targets[0].id, "file-256");
    assert!(resumed.message().await.unwrap().is_none());
    let client = connect(socket(&marker)).await.unwrap();
    for version in [0, PROTOCOL_VERSION - 1, PROTOCOL_VERSION + 1] {
        let error = client
            .handshake(Hello {
                protocol_version: version,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::FailedPrecondition);
    }
    let root = plugin
        .describe(&attempt, discover(Vec::new()), CALL_TIMEOUT)
        .await
        .unwrap();
    assert!(root.directory);
    host.close().await.unwrap();
}

async fn raw_lease(client: &UnixClient, request_id: &str, attempt: u64) -> Invocation {
    let manifest = client
        .handshake(Hello {
            protocol_version: PROTOCOL_VERSION,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    client
        .open(Invocation {
            request_id: request_id.into(),
            attempt,
            instance_id: manifest.instance_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
}

#[tokio::test]
async fn account_reference_is_validated_and_bound_to_the_open_lease() {
    const ACCOUNT: &str = "ba680d2a-4141-4aec-baac-000000000001";
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "", "fixture").await;
    let client = connect(socket(&marker)).await.unwrap();
    let mut invocation = Invocation {
        request_id: "account-bound".into(),
        attempt: 1,
        instance_id: plugin.manifest().instance_id.clone(),
        ..Default::default()
    };
    for invalid in [
        "",
        "not-a-uuid",
        "00000000-0000-0000-0000-000000000000",
        &ACCOUNT.to_uppercase(),
    ] {
        invocation.account_ref = Some(invalid.into());
        assert_eq!(
            client.open(invocation.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    invocation.account_ref = Some(ACCOUNT.into());
    let lease = client.open(invocation).await.unwrap().into_owned();
    let mut changed = lease.clone();
    changed.account_ref = None;
    let describe = |invocation| DiscoverRequest {
        invocation: Some(invocation).into(),
        describe_only: true,
        ..discover(Vec::new())
    };
    let error = client
        .discover_stream(describe(changed))
        .await
        .unwrap()
        .message()
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    let mut stream = client.discover_stream(describe(lease)).await.unwrap();
    let frame = stream.message().await.unwrap().unwrap().to_owned_message();
    assert_eq!(frame.invocation.account_ref.as_deref(), Some(ACCOUNT));
    assert!(stream.message().await.unwrap().is_none());
    host.close().await.unwrap();
}

#[tokio::test]
async fn sdk_rejects_versions_retired_leases_and_old_in_flight_attempts() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (_, marker) = start(&host, dir.path(), "", "fixture").await;
    let client = connect(socket(&marker)).await.unwrap();
    let error = client
        .handshake(Hello {
            protocol_version: 1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    let old = raw_lease(&client, "same-request", 1).await;
    let new = raw_lease(&client, "same-request", 2).await;
    let error = client
        .discover_stream(DiscoverRequest {
            describe_only: true,
            invocation: Some(old).into(),
            ..discover(Vec::new())
        })
        .await
        .unwrap()
        .message()
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    let page = client
        .discover_stream(DiscoverRequest {
            invocation: Some(new.clone()).into(),
            describe_only: true,
            ..discover(Vec::new())
        })
        .await;
    let frame = page
        .unwrap()
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert!(frame.r#final && frame.targets.is_empty());
    let error = client
        .discover_stream(DiscoverRequest {
            describe_only: true,
            page_size: 1,
            invocation: Some(new).into(),
            target: "file-0".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .message()
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn listing_requires_credit_from_its_own_lease() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "", "fixture").await;
    let client = connect(socket(&marker)).await.unwrap();
    let invocation = client
        .open(Invocation {
            request_id: "listing-credit".into(),
            attempt: 1,
            instance_id: plugin.manifest().instance_id.clone(),
            discovery_listing: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let mut frames = client
        .discover_stream(DiscoverRequest {
            invocation: Some(invocation.clone()).into(),
            page_size: 1,
            ..discover(Vec::new())
        })
        .await
        .unwrap();
    let first = frames.message().await.unwrap().unwrap().to_owned_message();
    assert_eq!(first.sequence, 1);
    let mut next = Box::pin(frames.message());
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    client
        .acknowledge(AcknowledgeRequest {
            invocation: Some(invocation.clone()).into(),
            sequence: first.sequence,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(next.await.unwrap().unwrap().to_owned_message().sequence, 2);
    client.cancel(invocation).await.unwrap();
    assert_eq!(
        frames.message().await.unwrap_err().code,
        ErrorCode::Canceled
    );
    host.close().await.unwrap();
}

#[tokio::test]
async fn eight_frame_credit_stops_production_until_cumulative_ack() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (_, marker) = start(&host, dir.path(), "", "fixture").await;
    let client = connect(socket(&marker)).await.unwrap();
    let invocation = raw_lease(&client, "credit", 1).await;
    let mut stream = client
        .read(ReadRequest {
            invocation: Some(invocation.clone()).into(),
            ..read_request()
        })
        .await
        .unwrap();
    for expected in 1..=8 {
        assert_eq!(
            stream
                .message()
                .await
                .unwrap()
                .unwrap()
                .to_owned_message()
                .sequence,
            expected
        );
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), stream.message())
            .await
            .is_err()
    );
    assert_eq!(
        events(&marker)
            .iter()
            .filter(|line| line.starts_with("frame:"))
            .count(),
        8
    );
    let invalid = client
        .acknowledge(AcknowledgeRequest {
            invocation: Some(invocation.clone()).into(),
            sequence: 9,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(invalid.code, ErrorCode::OutOfRange);
    client
        .acknowledge(AcknowledgeRequest {
            invocation: Some(invocation.clone()).into(),
            sequence: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        stream
            .message()
            .await
            .unwrap()
            .unwrap()
            .to_owned_message()
            .sequence,
        9
    );
    client.cancel(invocation.clone()).await.unwrap();
    assert_eq!(
        stream.message().await.unwrap_err().code,
        ErrorCode::Canceled
    );
    let error = match client
        .read(ReadRequest {
            invocation: Some(invocation).into(),
            ..read_request()
        })
        .await
    {
        Err(error) => error,
        Ok(mut stream) => stream.message().await.unwrap_err(),
    };
    assert_eq!(error.code, ErrorCode::Aborted);
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn superseding_an_attempt_rejects_buffered_output_and_cancels_provider() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "stream-stall", "fixture").await;
    let old = Attempt::new("retry", 1).unwrap();
    let mut stream = plugin.read(&old, read_request(), CALL_TIMEOUT).unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let new = old.supersede(2).unwrap();
    assert!(matches!(stream.message().await, Err(Error::StaleAttempt)));
    assert!(matches!(
        stream.cancel_and_wait().await,
        Err(Error::StaleAttempt)
    ));
    assert!(
        events(&marker).iter().any(|line| line == "read-dropped"),
        "superseded provider resources must be dropped before cleanup returns"
    );
    assert!(matches!(
        plugin
            .describe(&old, DiscoverRequest::default(), CALL_TIMEOUT)
            .await,
        Err(Error::StaleAttempt)
    ));
    plugin
        .describe(
            &new,
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    wait_for(&marker, |lines| {
        lines.iter().any(|line| line == "read-cancelled")
    })
    .await;
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn deadlines_and_dropped_call_futures_release_real_remote_work() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "stall", "fixture").await;
    let attempt = Attempt::new("deadline", 1).unwrap();
    assert!(matches!(
        list(
            &plugin,
            &attempt,
            discover(Vec::new()),
            Duration::from_millis(100)
        )
        .await,
        Err(Error::Timeout)
    ));
    let task_plugin = plugin.clone();
    let task = tokio::spawn(async move {
        list(
            &task_plugin,
            &Attempt::new("dropped", 1).unwrap(),
            discover(Vec::new()),
            CALL_TIMEOUT,
        )
        .await
    });
    wait_for(&marker, |lines| {
        lines
            .iter()
            .filter(|line| line.as_str() == "discover")
            .count()
            == 2
    })
    .await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    // The independent request exercises the unaffected slot after cancellation.
    plugin
        .describe(
            &Attempt::new("after-cancel", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn host_enforces_global_plugin_and_queue_bounds_and_drains_held_streams() {
    let dir = tempfile::tempdir().unwrap();
    let capacity = ProviderCapacity::new(8, 2).unwrap();
    let host = Host::with_capacity(capacity);
    let mut plugins = Vec::new();
    let mut markers = Vec::new();
    for index in 0..5 {
        let (plugin, marker) = start(
            &host,
            dir.path(),
            "stream-stall",
            &format!("fixture-{index}"),
        )
        .await;
        plugins.push(plugin);
        markers.push(marker);
    }
    let mut streams = Vec::new();
    // No await in this loop: all admissions initially hold a queue permit.
    for index in 0..MAX_QUEUED {
        streams.push(
            plugins[index % 4]
                .read(
                    &Attempt::new(format!("queued-{index}"), 1).unwrap(),
                    read_request(),
                    CALL_TIMEOUT,
                )
                .unwrap(),
        );
    }
    assert!(matches!(
        plugins[4].read(
            &Attempt::new("overflow", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT
        ),
        Err(Error::Capacity)
    ));
    for marker in &markers[..4] {
        wait_for(marker, |lines| {
            lines.iter().filter(|line| line.as_str() == "read").count() == 2
        })
        .await;
    }
    for index in 0..capacity.global() {
        streams.push(
            plugins[4]
                .read(
                    &Attempt::new(format!("extra-{index}"), 1).unwrap(),
                    read_request(),
                    CALL_TIMEOUT,
                )
                .unwrap(),
        );
    }
    assert!(matches!(
        plugins[4].read(
            &Attempt::new("overflow-again", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT
        ),
        Err(Error::Capacity)
    ));
    list(
        &plugins[0],
        &Attempt::new("listing-while-reads-full", 1).unwrap(),
        discover(Vec::new()),
        CALL_TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(
        markers
            .iter()
            .map(|marker| events(marker)
                .iter()
                .filter(|line| line.as_str() == "read")
                .count())
            .sum::<usize>(),
        capacity.global()
    );
    assert!(!events(&markers[4]).iter().any(|line| line == "read"));
    host.close().await.unwrap();
    assert!(matches!(streams[0].message().await, Err(Error::Closed)));
    for marker in &markers {
        assert_reaped(marker);
    }
}

#[tokio::test]
async fn crash_isolated_from_other_plugins_and_restart_fences_old_instance() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (failed, failed_marker) = start(&host, dir.path(), "crash", "crashing").await;
    let (healthy, healthy_marker) = start(&host, dir.path(), "", "healthy").await;
    let raw = connect(socket(&failed_marker)).await.unwrap();
    let old_lease = raw_lease(&raw, "before-restart", 1).await;
    raw.cancel(old_lease.clone()).await.unwrap();
    let mut stream = failed
        .read(
            &Attempt::new("crash", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    loop {
        match stream.message().await {
            Ok(Some(_)) => {}
            Err(_) => break,
            Ok(None) => panic!("crash is not a clean EOF"),
        }
    }
    assert!(
        matches!(failed.wait_exit().await, Err(Error::Crashed(status)) if status.code() == Some(23))
    );
    healthy
        .describe(
            &Attempt::new("healthy", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert!(host.remove("crashing").await.is_err());
    assert_reaped(&failed_marker);
    let new_marker = dir.path().join("replacement.events");
    let replacement = host
        .register(registration("", &new_marker, "crashing"))
        .await
        .unwrap();
    assert_ne!(
        failed.manifest().instance_id,
        replacement.manifest().instance_id
    );
    let new_client = connect(socket(&new_marker)).await.unwrap();
    let error = new_client
        .discover_stream(DiscoverRequest {
            describe_only: true,
            invocation: Some(old_lease).into(),
            ..discover(Vec::new())
        })
        .await
        .unwrap()
        .message()
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    assert!(
        failed
            .describe(
                &Attempt::new("cannot-revive-old-handle", 1).unwrap(),
                DiscoverRequest::default(),
                CALL_TIMEOUT
            )
            .await
            .is_err()
    );
    host.close().await.unwrap();
    assert_reaped(&new_marker);
    assert_reaped(&healthy_marker);
}

#[tokio::test]
async fn host_rejects_untrusted_wire_frames_and_pages_before_delivery() {
    for mode in [
        "wire-stale",
        "wire-sequence",
        "wire-oversize",
        "wire-huge",
        "wire-page",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let (plugin, marker) = start(&host, dir.path(), mode, "fixture").await;
        let attempt = Attempt::new("invalid-output", 1).unwrap();
        if mode == "wire-page" {
            let result = list(&plugin, &attempt, discover(Vec::new()), CALL_TIMEOUT).await;
            assert!(matches!(result, Err(Error::Protocol(_))), "{result:?}");
        } else {
            let mut stream = plugin.read(&attempt, read_request(), CALL_TIMEOUT).unwrap();
            assert!(
                stream.message().await.is_err(),
                "{mode} must not deliver bytes"
            );
        }
        assert!(
            host.close().await.is_err(),
            "protocol failure must remain visible at close"
        );
        assert_reaped(&marker);
    }
}

#[tokio::test]
async fn startup_version_identity_and_timeout_failures_reap_children() {
    for mode in ["wire-version", "startup-stall", "wrong-identity"] {
        let dir = tempfile::tempdir().unwrap();
        let host = Host::new();
        let marker = dir.path().join("startup.events");
        let mut spec = registration(mode, &marker, "fixture");
        if mode == "wrong-identity" {
            spec.artifact = "different-artifact".into();
        }
        if mode == "startup-stall" {
            spec.startup_timeout = Duration::from_millis(100);
        }
        let error = match host.register(spec).await {
            Err(error) => error,
            Ok(_) => panic!("invalid startup succeeded"),
        };
        match mode {
            "wire-version" => assert!(matches!(error, Error::Protocol(_))),
            "startup-stall" => assert!(matches!(error, Error::Timeout)),
            _ => assert!(matches!(error, Error::Identity)),
        }
        host.close().await.unwrap();
        assert_reaped(&marker);
    }
}

#[tokio::test]
async fn cancelled_close_can_be_awaited_again_and_forces_a_stuck_process() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "wire-stubborn", "fixture").await;
    assert!(
        tokio::time::timeout(Duration::from_millis(10), plugin.close())
            .await
            .is_err()
    );
    let report = plugin.close().await.unwrap();
    assert!(report.forced);
    assert!(!report.status.unwrap().success());
    assert!(plugin.close().await.unwrap().forced);
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn abandoned_registration_is_joined_by_host_close() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let marker = dir.path().join("abandoned.events");
    tokio::select! {
        _ = host.register(registration("startup-stall", &marker, "fixture")) => {
            panic!("stalled registration completed before the caller dropped it");
        }
        () = wait_for(&marker, |events| events.iter().any(|e| e.starts_with("socket:"))) => {}
    }
    assert!(matches!(host.close().await, Err(Error::Closed)));
    assert_reaped(&marker);
}

#[tokio::test]
async fn development_socket_close_leaves_the_external_process_running() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("dev.sock");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_weft-plugin-fixture"))
        .env_clear()
        .env("WEFT_PLUGIN_SOCKET", &socket)
        .env("WEFT_PLUGIN_PROTOCOL_VERSION", PROTOCOL_VERSION.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let host = Host::new();
    let mut spec = Registration::executable("fixture", "fixture-v1", "unused");
    spec.endpoint = Endpoint::DevelopmentSocket(socket.clone());
    let plugin = host.register(spec).await.unwrap();
    plugin
        .describe(
            &Attempt::new("external", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert!(plugin.close().await.unwrap().status.is_none());
    host.close().await.unwrap();
    assert!(child.try_wait().unwrap().is_none());
    let client = connect(&socket).await.unwrap();
    client
        .handshake(Hello {
            protocol_version: PROTOCOL_VERSION,
            ..Default::default()
        })
        .await
        .unwrap();
    let _ = client.shutdown(Empty::default()).await;
    assert!(
        tokio::time::timeout(CALL_TIMEOUT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn read_cancel_wait_and_consumer_pause_deadline_release_slots() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "", "fixture").await;
    let attempt = Attempt::new("cancel-read", 1).unwrap();
    let mut stream = plugin.read(&attempt, read_request(), CALL_TIMEOUT).unwrap();
    stream.message().await.unwrap().unwrap();
    stream.cancel_and_wait().await.unwrap();
    assert!(
        events(&marker).iter().any(|line| line == "read-dropped"),
        "provider resources must be dropped before cancellation returns"
    );
    wait_for(&marker, |lines| {
        lines.iter().any(|line| line == "read-cancelled")
    })
    .await;
    let mut paused = plugin
        .read(
            &Attempt::new("paused-read", 1).unwrap(),
            read_request(),
            Duration::from_millis(150),
        )
        .unwrap();
    paused.message().await.unwrap().unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(matches!(paused.message().await, Err(Error::Timeout)));
    assert!(matches!(
        paused.cancel_and_wait().await,
        Err(Error::Timeout)
    ));
    let mut empty = plugin
        .read(
            &attempt,
            ReadRequest {
                length: Some(0),
                ..read_request()
            },
            CALL_TIMEOUT,
        )
        .unwrap();
    let mut completed = false;
    while let Some(frame) = empty.message().await.unwrap() {
        assert!(frame.data.is_empty());
        completed |= frame.complete;
    }
    assert!(completed);
    host.close().await.unwrap();
    assert_reaped(&marker);
}

#[tokio::test]
async fn clean_connect_eof_without_a_complete_frame_is_not_success() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::new();
    let (plugin, marker) = start(&host, dir.path(), "wire-truncated", "fixture").await;
    let mut stream = plugin
        .read(
            &Attempt::new("truncated", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    assert!(!stream.message().await.unwrap().unwrap().data.is_empty());
    assert!(stream.message().await.is_err());
    assert!(host.close().await.is_err());
    assert_reaped(&marker);
}

#[tokio::test]
async fn a_queued_deadline_expires_without_invoking_the_provider() {
    let dir = tempfile::tempdir().unwrap();
    let host = Host::with_capacity(ProviderCapacity::new(3, 2).unwrap());
    let (plugin, marker) = start(&host, dir.path(), "stream-stall", "fixture").await;
    let mut first = plugin
        .read(
            &Attempt::new("occupied-one", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    let mut second = plugin
        .read(
            &Attempt::new("occupied-two", 1).unwrap(),
            read_request(),
            CALL_TIMEOUT,
        )
        .unwrap();
    first.message().await.unwrap().unwrap();
    second.message().await.unwrap().unwrap();
    assert!(matches!(
        plugin
            .describe(
                &Attempt::new("queue-timeout", 1).unwrap(),
                discover(Vec::new()),
                Duration::from_millis(50)
            )
            .await,
        Err(Error::Timeout)
    ));
    assert!(!events(&marker).iter().any(|line| line == "resolve"));
    first.cancel_and_wait().await.unwrap();
    second.cancel_and_wait().await.unwrap();
    plugin
        .describe(
            &Attempt::new("slots-released", 1).unwrap(),
            DiscoverRequest {
                target: "file-0".into(),
                ..Default::default()
            },
            CALL_TIMEOUT,
        )
        .await
        .unwrap();
    assert_eq!(
        events(&marker)
            .iter()
            .filter(|line| *line == "resolve")
            .count(),
        1
    );
    host.close().await.unwrap();
    assert_reaped(&marker);
}
