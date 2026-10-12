#![cfg(unix)]

#[path = "call_drain/resources.rs"]
mod resources;

use buffa::{Message, view::HasMessageView};
use connectrpc::{ServiceRequest, client::CallOptions};
use resources::*;
use std::{future::Future, io, sync::Arc, time::Duration};
use tokio::{net::UnixListener, task::JoinHandle};
use weft_plugin_sdk::*;

struct Harness {
    _directory: tempfile::TempDir,
    client: Arc<UnixClient>,
    instance: String,
    stop: CancellationToken,
    server: JoinHandle<io::Result<()>>,
    plugin: ToolPlugin,
    observers: Observers,
}

impl Harness {
    async fn new(finish: Finish) -> Self {
        // Keep the real Unix socket path within the macOS sockaddr_un limit.
        let directory = tempfile::Builder::new()
            .prefix("weft-drain-")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = directory.path().join("plugin.sock");
        let (plugin, observers) = ToolPlugin::new(directory.path(), finish);
        let listener = UnixListener::bind(&socket).unwrap();
        let stop = CancellationToken::new();
        let server = tokio::spawn(
            Server::new(plugin.clone())
                .unwrap()
                .serve(listener, stop.clone()),
        );
        let client = Arc::new(connect(&socket).await.unwrap());
        let manifest = client
            .handshake_with_options(
                Hello {
                    protocol_version: PROTOCOL_VERSION,
                    ..Default::default()
                },
                options(),
            )
            .await
            .unwrap()
            .into_owned();
        Self {
            _directory: directory,
            client,
            instance: manifest.instance_id,
            stop,
            server,
            plugin,
            observers,
        }
    }

    fn invocation(&self, request_id: &str, attempt: u64) -> Invocation {
        Invocation {
            request_id: request_id.into(),
            attempt,
            instance_id: self.instance.clone(),
            ..Default::default()
        }
    }

    async fn open(&self, request_id: &str, attempt: u64) -> Invocation {
        self.client
            .open_with_options(self.invocation(request_id, attempt), options())
            .await
            .unwrap()
            .into_owned()
    }

    async fn close(self) -> io::Result<()> {
        self.stop.cancel();
        tokio::time::timeout(DEADLINE, self.server)
            .await
            .unwrap()
            .unwrap()
    }
}

fn options() -> CallOptions {
    CallOptions::default().with_timeout(DEADLINE)
}

#[tokio::test]
async fn progress_binds_once_before_unary_reply_and_does_not_own_child_cleanup() {
    for read_future in [false, true] {
        let mut h = Harness::new(Finish::Ok).await;
        let lease = h.open("progress", 1).await;
        let wrong_instance = Invocation {
            instance_id: "old-process".into(),
            ..lease.clone()
        };
        let error = h
            .client
            .observe_progress_with_options(wrong_instance, options())
            .await
            .unwrap()
            .message()
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Aborted);
        let mut observer = h
            .client
            .observe_progress_with_options(lease.clone(), options())
            .await
            .unwrap();
        let binding = observer
            .message()
            .await
            .unwrap()
            .unwrap()
            .to_owned_message();
        assert_eq!(binding.sequence, 0);
        assert!(!binding.progress.is_set());
        check_echo(binding.invocation.as_option(), &lease).unwrap();
        // Observe did not consume started or another business slot.
        let error = h
            .client
            .observe_progress_with_options(lease.clone(), options())
            .await
            .unwrap()
            .message()
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::AlreadyExists);
        let spare = h.open("spare", 1).await;
        assert_eq!(
            h.client
                .open_with_options(h.invocation("full", 1), options())
                .await
                .unwrap_err()
                .code,
            ErrorCode::ResourceExhausted
        );
        let client = h.client.clone();
        let invocation = lease.clone();
        let call = tokio::spawn(async move {
            if read_future {
                let mut response = client
                    .read_with_options(read(&invocation, "future-pending"), options())
                    .await?;
                response.message().await.map(|_| ())
            } else {
                client
                    .resolve_with_options(
                        ResolveRequest {
                            invocation: Some(invocation).into(),
                            target: "progress-pending".into(),
                            ..Default::default()
                        },
                        options(),
                    )
                    .await
                    .map(|_| ())
            }
        });
        let mut tool = started(&mut h.observers).await;
        let frame = tokio::time::timeout(DEADLINE, observer.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .to_owned_message();
        check_progress_frame(&frame, &lease).unwrap();
        assert_eq!(frame.progress.completed, 1);
        assert_eq!(frame.progress.total, Some(2));
        assert!(
            !call.is_finished(),
            "progress must precede unary/Read future response"
        );
        // A slow consumer cannot backpressure a synchronous reporter.
        for _ in 0..1_000 {
            tool.progress
                .report(tool.progress.latest().unwrap())
                .unwrap();
        }
        drop(observer);
        let error = h
            .client
            .observe_progress_with_options(lease.clone(), options())
            .await
            .unwrap()
            .message()
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.code,
            ErrorCode::AlreadyExists,
            "drop cannot admit another observer"
        );
        assert_live(&tool);
        assert!(!call.is_finished());
        let cancelled = cancel(&h.client, &lease);
        assert_eq!(receive(&mut h.observers.finishing).await, lease);
        assert_live(&tool);
        release(&mut tool).await;
        cancelled.await.unwrap().unwrap();
        assert_eq!(call.await.unwrap().unwrap_err().code, ErrorCode::Canceled);
        assert_reaped(&mut h.observers, &tool).await;
        let error = h
            .client
            .observe_progress_with_options(lease.clone(), options())
            .await
            .unwrap()
            .message()
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.code,
            ErrorCode::Aborted,
            "retired leases cannot be observed"
        );
        assert_eq!(
            tool.progress
                .report(tool.progress.latest().unwrap())
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
        cancel(&h.client, &spare).await.unwrap().unwrap();
        h.plugin.assert_hooks(1);
        h.close().await.unwrap();
    }
}

fn discover(invocation: &Invocation, target: &str) -> DiscoverRequest {
    DiscoverRequest {
        invocation: Some(invocation.clone()).into(),
        target: target.into(),
        page_size: 1,
        ..Default::default()
    }
}

fn read(invocation: &Invocation, context: &str) -> ReadRequest {
    ReadRequest {
        invocation: Some(invocation.clone()).into(),
        target: Some(target()).into(),
        context: context.as_bytes().to_vec(),
        ..Default::default()
    }
}

fn cancel(
    client: &Arc<UnixClient>,
    invocation: &Invocation,
) -> JoinHandle<Result<(), ConnectError>> {
    let client = client.clone();
    let invocation = invocation.clone();
    tokio::spawn(async move {
        client
            .cancel_with_options(invocation, options())
            .await
            .map(|_| ())
    })
}

fn open(
    client: &Arc<UnixClient>,
    invocation: Invocation,
) -> JoinHandle<Result<Invocation, ConnectError>> {
    let client = client.clone();
    tokio::spawn(async move {
        client
            .open_with_options(invocation, options())
            .await
            .map(|response| response.into_owned())
    })
}

async fn pending<F: Future + Unpin>(future: &mut F) {
    assert!(
        tokio::time::timeout(PENDING, future).await.is_err(),
        "cleanup observer returned while real resources remained live"
    );
}

#[tokio::test]
async fn repeated_cancel_and_open_wait_for_real_cleanup_after_observer_loss() {
    let mut h = Harness::new(Finish::Ok).await;
    let lease = h.open("read", 1).await;
    let mut stream = h
        .client
        .read_with_options(read(&lease, "pending"), options())
        .await
        .unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let mut tool = started(&mut h.observers).await;
    let mut abandoned = cancel(&h.client, &lease);
    assert_eq!(receive(&mut h.observers.finishing).await, lease);
    pending(&mut abandoned).await;
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());

    let mut repeated = cancel(&h.client, &lease);
    let mut lease_zero = cancel(&h.client, &h.invocation("read", 1));
    let mut duplicate = open(&h.client, h.invocation("read", 1));
    let mut newer = open(&h.client, h.invocation("read", 2));
    // A finalizing call continues to occupy its original slot.
    let unused = h.open("unused", 1).await;
    assert_eq!(
        h.client
            .open_with_options(h.invocation("full", 1), options())
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    pending(&mut repeated).await;
    pending(&mut lease_zero).await;
    pending(&mut duplicate).await;
    pending(&mut newer).await;
    assert_live(&tool);
    release(&mut tool).await;
    repeated.await.unwrap().unwrap();
    lease_zero.await.unwrap().unwrap();
    assert_eq!(
        duplicate.await.unwrap().unwrap_err().code,
        ErrorCode::Aborted
    );
    let replacement = newer.await.unwrap().unwrap();
    assert_ne!(replacement.lease_id, lease.lease_id);
    assert_reaped(&mut h.observers, &tool).await;
    h.plugin.assert_hooks(1);
    // Late old-lease cancellation cannot cancel the replacement.
    cancel(&h.client, &lease).await.unwrap().unwrap();
    h.client
        .discover_with_options(discover(&replacement, "no-resource"), options())
        .await
        .unwrap();
    cancel(&h.client, &replacement).await.unwrap().unwrap();
    cancel(&h.client, &unused).await.unwrap().unwrap();
    h.plugin.assert_hooks(2);
    drop(stream);
    h.close().await.unwrap();
}

#[tokio::test]
async fn dropped_read_and_superseding_open_observers_do_not_own_cleanup() {
    let mut h = Harness::new(Finish::Ok).await;
    let lease = h.open("drop-read", 1).await;
    let mut stream = h
        .client
        .read_with_options(read(&lease, "pending"), options())
        .await
        .unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let mut tool = started(&mut h.observers).await;
    drop(stream);
    assert_eq!(receive(&mut h.observers.finishing).await, lease);
    let mut next = open(&h.client, h.invocation("drop-read", 2));
    pending(&mut next).await;
    next.abort();
    assert!(next.await.unwrap_err().is_cancelled());
    assert_live(&tool);
    release(&mut tool).await;
    assert_reaped(&mut h.observers, &tool).await;
    cancel(&h.client, &lease).await.unwrap().unwrap();
    // A lost Open response may have admitted an unstarted lease.
    cancel(&h.client, &h.invocation("drop-read", 2))
        .await
        .unwrap()
        .unwrap();
    h.plugin.assert_hooks(1);
    h.close().await.unwrap();
}

#[tokio::test]
async fn unary_success_business_error_and_cancelled_read_future_all_finish_once() {
    for operation in ["discover", "error", "resolve", "future-pending"] {
        let mut h = Harness::new(Finish::Ok).await;
        let lease = h.open(operation, 1).await;
        let business = {
            let client = h.client.clone();
            let lease = lease.clone();
            tokio::spawn(async move {
                match operation {
                    "resolve" => client
                        .resolve_with_options(
                            ResolveRequest {
                                invocation: Some(lease).into(),
                                target: "tool".into(),
                                ..Default::default()
                            },
                            options(),
                        )
                        .await
                        .map(|_| ()),
                    "future-pending" => {
                        let mut stream = client
                            .read_with_options(read(&lease, operation), options())
                            .await?;
                        // Stream construction does not consume the RPC error.
                        // Observe Cancel through the body under the same deadline.
                        stream.message().await.map(|_| ())
                    }
                    _ => client
                        .discover_with_options(discover(&lease, operation), options())
                        .await
                        .map(|_| ()),
                }
            })
        };
        let mut tool = started(&mut h.observers).await;
        let mut cancelled = cancel(&h.client, &lease);
        assert_eq!(receive(&mut h.observers.finishing).await, lease);
        let result = business.await.unwrap();
        match operation {
            "error" => assert_eq!(result.unwrap_err().code, ErrorCode::DataLoss),
            "future-pending" => assert_eq!(result.unwrap_err().code, ErrorCode::Canceled),
            _ => result.unwrap(),
        }
        pending(&mut cancelled).await;
        assert_live(&tool);
        release(&mut tool).await;
        cancelled.await.unwrap().unwrap();
        assert_reaped(&mut h.observers, &tool).await;
        h.plugin.assert_hooks(1);
        let next = h.open("still-healthy", 1).await;
        cancel(&h.client, &next).await.unwrap().unwrap();
        h.close().await.unwrap();
    }
}

#[tokio::test]
async fn clean_eof_and_provider_stream_error_both_require_finish() {
    for context in ["success", "error"] {
        let mut h = Harness::new(Finish::Ok).await;
        let lease = h.open(context, 1).await;
        let mut stream = h
            .client
            .read_with_options(read(&lease, context), options())
            .await
            .unwrap();
        assert!(stream.message().await.unwrap().is_some());
        if context == "success" {
            assert!(
                stream
                    .message()
                    .await
                    .unwrap()
                    .unwrap()
                    .to_owned_message()
                    .complete
            );
            assert!(stream.message().await.unwrap().is_none());
        } else {
            assert_eq!(
                stream.message().await.unwrap_err().code,
                ErrorCode::DataLoss
            );
        }
        let mut tool = started(&mut h.observers).await;
        assert_eq!(receive(&mut h.observers.finishing).await, lease);
        let mut cancelled = cancel(&h.client, &lease);
        pending(&mut cancelled).await;
        release(&mut tool).await;
        cancelled.await.unwrap().unwrap();
        assert_reaped(&mut h.observers, &tool).await;
        h.plugin.assert_hooks(1);
        drop(stream);
        h.close().await.unwrap();
    }
}

#[tokio::test]
async fn cleanup_error_and_poll_panic_remain_typed_after_active_removal_and_close() {
    for finish in [Finish::UnlinkError, Finish::PanicDuringPoll] {
        let mut h = Harness::new(finish).await;
        let lease = h.open("failed-finish", 1).await;
        let reserved = h.open("not-started", 1).await;
        h.client
            .discover_with_options(discover(&lease, "success"), options())
            .await
            .unwrap();
        let mut tool = started(&mut h.observers).await;
        assert_eq!(receive(&mut h.observers.finishing).await, lease);
        release(&mut tool).await;
        let failure = cancel(&h.client, &lease).await.unwrap().unwrap_err();
        assert_eq!(failure.code, ErrorCode::Internal);
        let message = match finish {
            Finish::UnlinkError => "scratch unlink failed",
            _ => "plugin call cleanup panicked",
        };
        assert_eq!(failure.message.as_deref(), Some(message));
        assert_reaped(&mut h.observers, &tool).await;
        // These RPCs happen strictly after finish removed the active lease.
        let late = cancel(&h.client, &lease).await.unwrap().unwrap_err();
        assert_eq!(
            (late.code, late.message),
            (failure.code, failure.message.clone())
        );
        let fresh = h
            .client
            .open_with_options(h.invocation("after-failure", 1), options())
            .await
            .unwrap_err();
        assert_eq!(
            (fresh.code, fresh.message),
            (failure.code, failure.message.clone())
        );
        let business = h
            .client
            .discover_with_options(discover(&reserved, "no-resource"), options())
            .await
            .unwrap_err();
        assert_eq!(
            (business.code, business.message),
            (failure.code, failure.message.clone())
        );
        h.plugin.assert_hooks(1);
        let closed = h.close().await.unwrap_err();
        let source = closed
            .get_ref()
            .unwrap()
            .downcast_ref::<ConnectError>()
            .unwrap();
        assert_eq!(
            (source.code, &source.message),
            (failure.code, &failure.message)
        );
    }
}

#[tokio::test]
async fn cleanup_future_construction_panic_is_sticky_and_does_not_strand_close() {
    let h = Harness::new(Finish::PanicDuringConstruction).await;
    let lease = h.open("constructor-panic", 1).await;
    h.client
        .discover_with_options(discover(&lease, "no-resource"), options())
        .await
        .unwrap();
    for _ in 0..2 {
        let error = cancel(&h.client, &lease).await.unwrap().unwrap_err();
        assert_eq!(error.code, ErrorCode::Internal);
        assert_eq!(
            error.message.as_deref(),
            Some("plugin call cleanup panicked")
        );
    }
    let closed = h.close().await.unwrap_err();
    assert_eq!(
        closed
            .get_ref()
            .unwrap()
            .downcast_ref::<ConnectError>()
            .unwrap()
            .code,
        ErrorCode::Internal
    );
}

#[tokio::test]
async fn serve_joins_cleanup_after_the_transport_abort_deadline() {
    let mut h = Harness::new(Finish::Ok).await;
    let lease = h.open("close", 1).await;
    let mut stream = h
        .client
        .read_with_options(read(&lease, "pending"), options())
        .await
        .unwrap();
    assert!(stream.message().await.unwrap().is_some());
    let mut tool = started(&mut h.observers).await;
    let shutdown = {
        let client = h.client.clone();
        tokio::spawn(async move {
            client
                .shutdown_with_options(Empty::default(), options())
                .await
                .map(|_| ())
        })
    };
    assert_eq!(receive(&mut h.observers.finishing).await, lease);
    // Shutdown itself waits for cleanup, so its transport remains outstanding
    // until the existing two-second connection deadline aborts it.
    assert!(
        tokio::time::timeout(Duration::from_millis(2100), &mut h.server)
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(DEADLINE, shutdown)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_live(&tool);
    release(&mut tool).await;
    tokio::time::timeout(DEADLINE, &mut h.server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_reaped(&mut h.observers, &tool).await;
    h.plugin.assert_hooks(1);
    drop(stream);
}

macro_rules! direct {
    ($server:expr, $method:ident, $ty:ty, $message:expr) => {{
        let message: $ty = $message;
        let bytes = bytes::Bytes::from(message.encode_to_vec());
        let view = <$ty>::decode_view(&bytes).unwrap();
        $server
            .$method(
                Default::default(),
                ServiceRequest::from_parts(&view, &bytes),
            )
            .await
    }};
}

#[tokio::test]
async fn never_polled_response_drops_provider_before_owned_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let (plugin, mut observers) = ToolPlugin::new(directory.path(), Finish::Ok);
    let server = Server::new(plugin.clone()).unwrap();
    let manifest = direct!(
        server,
        handshake,
        Hello,
        Hello {
            protocol_version: PROTOCOL_VERSION,
            ..Default::default()
        }
    )
    .unwrap()
    .body;
    let lease = direct!(
        server,
        open,
        Invocation,
        Invocation {
            request_id: "never-polled".into(),
            attempt: 1,
            instance_id: manifest.instance_id,
            ..Default::default()
        }
    )
    .unwrap()
    .body;
    let response = direct!(server, read, ReadRequest, read(&lease, "pending")).unwrap();
    let mut tool = started(&mut observers).await;
    // Drop the unpolled body outside the Tokio thread. Cleanup uses the runtime
    // captured at admission and remains owned after the response disappears.
    std::thread::spawn(move || drop(response)).join().unwrap();
    assert_eq!(receive(&mut observers.finishing).await, lease);
    let mut cancelled = Box::pin(async { direct!(server, cancel, Invocation, lease.clone()) });
    pending(&mut cancelled).await;
    assert_live(&tool);
    release(&mut tool).await;
    cancelled.await.unwrap();
    assert_reaped(&mut observers, &tool).await;
    plugin.assert_hooks(1);
    direct!(server, shutdown, Empty, Empty::default()).unwrap();
}

#[tokio::test]
async fn unstarted_open_has_no_finish_hook_and_duplicate_open_does_not_revoke() {
    let h = Harness::new(Finish::Ok).await;
    let lease = h.open("unstarted", 2).await;
    for attempt in [1, 2] {
        assert_eq!(
            h.client
                .open_with_options(h.invocation("unstarted", attempt), options())
                .await
                .unwrap_err()
                .code,
            ErrorCode::Aborted
        );
    }
    h.client
        .discover_with_options(discover(&lease, "no-resource"), options())
        .await
        .unwrap();
    cancel(&h.client, &lease).await.unwrap().unwrap();
    let unused = h.open("unused", 1).await;
    cancel(&h.client, &unused).await.unwrap().unwrap();
    cancel(&h.client, &unused).await.unwrap().unwrap();
    h.plugin.assert_hooks(1);
    h.close().await.unwrap();
}
