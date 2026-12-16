#![cfg(unix)]

use buffa::{Message, view::HasMessageView};
use connectrpc::{ServiceRequest, client::CallOptions};
use futures::{Stream, StreamExt};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::UnixListener,
    sync::{mpsc, oneshot},
};
use weft_plugin_sdk::*;

const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
enum Mode {
    Pending,
    Stream,
    Error,
}

struct Dropped {
    invocation: Invocation,
    cancelled: bool,
}

struct Events {
    started: mpsc::Receiver<Call>,
    dropped: mpsc::Receiver<Dropped>,
    finishing: mpsc::Receiver<Call>,
    release: oneshot::Sender<()>,
}

struct State {
    mode: Mode,
    fail_cleanup: bool,
    started: mpsc::Sender<Call>,
    dropped: mpsc::Sender<Dropped>,
    finishing: mpsc::Sender<Call>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    drops: AtomicUsize,
    hooks: AtomicUsize,
    completed: AtomicUsize,
}

#[derive(Clone)]
struct ProbePlugin(Arc<State>);

impl ProbePlugin {
    fn new(mode: Mode, fail_cleanup: bool) -> (Self, Events) {
        let (started, started_rx) = mpsc::channel(1);
        let (dropped, dropped_rx) = mpsc::channel(1);
        let (finishing, finishing_rx) = mpsc::channel(1);
        let (release, release_rx) = oneshot::channel();
        (
            Self(Arc::new(State {
                mode,
                fail_cleanup,
                started,
                dropped,
                finishing,
                release: Mutex::new(Some(release_rx)),
                drops: AtomicUsize::new(0),
                hooks: AtomicUsize::new(0),
                completed: AtomicUsize::new(0),
            })),
            Events {
                started: started_rx,
                dropped: dropped_rx,
                finishing: finishing_rx,
                release,
            },
        )
    }

    fn assert_finished_once(&self) {
        assert_eq!(self.0.drops.load(Ordering::SeqCst), 1);
        assert_eq!(self.0.hooks.load(Ordering::SeqCst), 1);
        assert_eq!(self.0.completed.load(Ordering::SeqCst), 1);
    }
}

struct Probe {
    call: Call,
    state: Arc<State>,
}

impl Drop for Probe {
    fn drop(&mut self) {
        // Observe the provider's original token; never cancel it in the fixture.
        let cancelled = self.call.cancelled.is_cancelled();
        assert_eq!(self.state.drops.fetch_add(1, Ordering::SeqCst), 0);
        assert!(
            self.state
                .dropped
                .try_send(Dropped {
                    invocation: self.call.invocation.clone(),
                    cancelled,
                })
                .is_ok()
        );
    }
}

// Keep the probe in the actual future until its destructor, including Ready(Err).
struct InitialRead {
    probe: Option<Probe>,
    polled: bool,
}

impl Future for InitialRead {
    type Output = Result<PluginStream, ConnectError>;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let probe = this
            .probe
            .as_ref()
            .expect("initial future polled after handoff");
        if !this.polled {
            assert!(probe.state.started.try_send(probe.call.clone()).is_ok());
            this.polled = true;
        }
        match probe.state.mode {
            Mode::Pending => Poll::Pending,
            Mode::Error => Poll::Ready(Err(ConnectError::data_loss("read primary failure"))),
            Mode::Stream => {
                let probe = this.probe.take().unwrap();
                let frame = ReadFrame {
                    invocation: Some(probe.call.invocation.clone()).into(),
                    sequence: 1,
                    complete: true,
                    ..Default::default()
                };
                Poll::Ready(Ok(Box::pin(ReadOutput {
                    _probe: probe,
                    frame: Some(frame),
                })))
            }
        }
    }
}

struct ReadOutput {
    _probe: Probe,
    frame: Option<ReadFrame>,
}

impl Stream for ReadOutput {
    type Item = Result<ReadFrame, ConnectError>;

    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.get_mut().frame.take().map(Ok))
    }
}

impl Plugin for ProbePlugin {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "read-drop-contract".into(),
            artifact: "source-contract".into(),
            capabilities: vec!["read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        unreachable!("read-only contract")
    }

    fn read(
        &self,
        call: Call,
        _: ReadRequest,
    ) -> impl Future<Output = Result<PluginStream, ConnectError>> + Send {
        InitialRead {
            probe: Some(Probe {
                call,
                state: self.0.clone(),
            }),
            polled: false,
        }
    }

    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        assert!(call.cancelled.is_cancelled());
        assert_eq!(self.0.drops.load(Ordering::SeqCst), 1);
        assert_eq!(self.0.hooks.fetch_add(1, Ordering::SeqCst), 0);
        assert!(self.0.finishing.try_send(call).is_ok());
        let release = self.0.release.lock().unwrap().take().unwrap();
        release.await.expect("explicit finalizer release");
        self.0.completed.store(1, Ordering::SeqCst);
        if self.0.fail_cleanup {
            Err(ConnectError::internal("read cleanup failure"))
        } else {
            Ok(())
        }
    }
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

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(DEADLINE, future)
        .await
        .expect("contract deadline")
}

async fn receive<T>(receiver: &mut mpsc::Receiver<T>) -> T {
    bounded(receiver.recv()).await.expect("contract event")
}

fn options() -> CallOptions {
    CallOptions::default().with_timeout(DEADLINE)
}

fn request(lease: &Invocation) -> ReadRequest {
    ReadRequest {
        invocation: Some(lease.clone()).into(),
        target: Some(Target {
            id: "file".into(),
            version: "v1".into(),
            size: Some(0),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

async fn open(server: &Server<impl Plugin>) -> Invocation {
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
    direct!(
        server,
        open,
        Invocation,
        Invocation {
            request_id: "read-drop".into(),
            attempt: 1,
            instance_id: manifest.instance_id,
            ..Default::default()
        }
    )
    .unwrap()
    .body
}

struct CreditProbe(mpsc::Sender<ReadCredit>);

impl Plugin for CreditProbe {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "read-credit".into(),
            artifact: "source-contract".into(),
            capabilities: vec!["read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        _: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        unreachable!()
    }

    async fn read(&self, call: Call, _: ReadRequest) -> Result<PluginStream, ConnectError> {
        let frames = (1..=16).map(move |sequence| {
            Ok(ReadFrame {
                invocation: call.invocation.clone().into(),
                sequence,
                offset: sequence - 1,
                data: vec![1],
                ..Default::default()
            })
        });
        Ok(Box::pin(futures::stream::iter(frames)))
    }

    async fn read_with_credit(
        &self,
        call: Call,
        request: ReadRequest,
        credit: ReadCredit,
    ) -> Result<PluginStream, ConnectError> {
        assert!(self.0.try_send(credit).is_ok());
        self.read(call, request).await
    }
}

fn ack(lease: &Invocation, sequence: u64) -> AcknowledgeRequest {
    AcknowledgeRequest {
        invocation: lease.clone().into(),
        sequence,
        ..Default::default()
    }
}

#[tokio::test]
async fn read_credit_tracks_only_valid_advances_without_taking_the_transport_wakeup() {
    let (send, mut receive_credit) = mpsc::channel(1);
    let server = Server::new(CreditProbe(send)).unwrap();
    let mut retired = None;
    for _ in 0..2 {
        let lease = open(&server).await;
        let request = ReadRequest {
            target: Target {
                id: "file".into(),
                version: "v1".into(),
                size: Some(16),
                ..Default::default()
            }
            .into(),
            ..request(&lease)
        };
        let mut stream = direct!(server, read, ReadRequest, request).unwrap().body;
        let mut credit = receive(&mut receive_credit).await;
        for sequence in 1..=8 {
            assert_eq!(
                bounded(stream.next()).await.unwrap().unwrap().sequence,
                sequence
            );
        }
        if let Some(old) = retired.take() {
            direct!(server, acknowledge, AcknowledgeRequest, ack(&old, 8)).unwrap();
        }
        assert_eq!(credit.consumed(), 0);
        let mut observer = Box::pin(credit.wait_after(0));
        let mut ninth = Box::pin(stream.next());
        assert!(futures::poll!(observer.as_mut()).is_pending());
        assert!(futures::poll!(ninth.as_mut()).is_pending());
        let error = direct!(server, acknowledge, AcknowledgeRequest, ack(&lease, 9)).unwrap_err();
        assert_eq!(error.code, ErrorCode::OutOfRange);
        direct!(server, acknowledge, AcknowledgeRequest, ack(&lease, 0)).unwrap();
        assert!(futures::poll!(observer.as_mut()).is_pending());
        assert!(futures::poll!(ninth.as_mut()).is_pending());
        direct!(server, acknowledge, AcknowledgeRequest, ack(&lease, 1)).unwrap();
        assert_eq!(bounded(observer).await.unwrap(), 1);
        assert_eq!(bounded(ninth).await.unwrap().unwrap().sequence, 9);

        // The update precedes registration. A duplicate or regression cannot
        // advance the next wait, and Cancel must interrupt it before cleanup.
        direct!(server, acknowledge, AcknowledgeRequest, ack(&lease, 3)).unwrap();
        assert_eq!(bounded(credit.wait_after(1)).await.unwrap(), 3);
        let error = direct!(server, acknowledge, AcknowledgeRequest, ack(&lease, 2)).unwrap_err();
        assert_eq!(error.code, ErrorCode::OutOfRange);
        assert_eq!(credit.consumed(), 3);
        let mut observer = Box::pin(credit.wait_after(3));
        assert!(futures::poll!(observer.as_mut()).is_pending());
        direct!(server, acknowledge, AcknowledgeRequest, ack(&lease, 3)).unwrap();
        assert!(futures::poll!(observer.as_mut()).is_pending());
        let mut cancel = Box::pin(async { direct!(server, cancel, Invocation, lease.clone()) });
        assert!(futures::poll!(cancel.as_mut()).is_pending());
        assert_eq!(
            bounded(observer).await.unwrap_err().code,
            ErrorCode::Canceled
        );
        drop(stream);
        bounded(cancel).await.unwrap();
        assert_eq!(
            credit.wait_after(0).await.unwrap_err().code,
            ErrorCode::Canceled
        );
        retired = Some(lease);
    }
}

async fn assert_drop_and_finish(events: &mut Events, lease: &Invocation) {
    let dropped = receive(&mut events.dropped).await;
    assert_eq!(dropped.invocation, *lease);
    assert!(
        dropped.cancelled,
        "same Active token must precede provider destructor"
    );
    let finishing = receive(&mut events.finishing).await;
    assert_eq!(finishing.invocation, *lease);
    assert!(finishing.cancelled.is_cancelled());
}

#[tokio::test]
async fn pending_read_drop_and_explicit_cancel_preserve_owned_finish_after_observer_loss() {
    for explicit_cancel in [false, true] {
        let (plugin, mut events) = ProbePlugin::new(Mode::Pending, false);
        let server = Server::new(plugin.clone()).unwrap();
        let lease = open(&server).await;
        let mut observer = direct!(server, observe_progress, Invocation, lease.clone())
            .unwrap()
            .body;
        let binding = bounded(observer.next()).await.unwrap().unwrap();
        assert_eq!(binding.sequence, 0);
        check_echo(binding.invocation.as_option(), &lease).unwrap();

        let mut read = Box::pin(async { direct!(server, read, ReadRequest, request(&lease)) });
        assert!(futures::poll!(read.as_mut()).is_pending());
        let started = receive(&mut events.started).await;
        assert_eq!(started.invocation, lease);
        drop(observer);
        assert!(!started.cancelled.is_cancelled());
        assert!(matches!(
            events.dropped.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(plugin.0.hooks.load(Ordering::SeqCst), 0);

        if explicit_cancel {
            let mut cancel = Box::pin(async { direct!(server, cancel, Invocation, lease.clone()) });
            assert!(futures::poll!(cancel.as_mut()).is_pending());
            let error = bounded(read).await.err().expect("cancelled initial Read");
            assert_eq!(error.code, ErrorCode::Canceled);
            assert_eq!(error.message.as_deref(), Some("plugin call cancelled"));
            drop(cancel);
        } else {
            // No Cancel RPC or fixture cancellation may mask the destructor order.
            drop(read);
        }
        assert_drop_and_finish(&mut events, &lease).await;

        let mut lost = Box::pin(async { direct!(server, cancel, Invocation, lease.clone()) });
        assert!(futures::poll!(lost.as_mut()).is_pending());
        drop(lost);
        let mut cancel = Box::pin(async { direct!(server, cancel, Invocation, lease.clone()) });
        let mut close = Box::pin(async { direct!(server, shutdown, Empty, Empty::default()) });
        assert!(futures::poll!(cancel.as_mut()).is_pending());
        assert!(futures::poll!(close.as_mut()).is_pending());
        assert_eq!(plugin.0.completed.load(Ordering::SeqCst), 0);
        events.release.send(()).unwrap();
        bounded(cancel).await.unwrap();
        bounded(close).await.unwrap();
        plugin.assert_finished_once();
    }
}

#[tokio::test]
async fn successful_read_handoff_keeps_token_live_until_original_read_lease_drops() {
    for poll_stream in [false, true] {
        let (plugin, mut events) = ProbePlugin::new(Mode::Stream, false);
        let server = Server::new(plugin.clone()).unwrap();
        let lease = open(&server).await;
        let mut stream = direct!(server, read, ReadRequest, request(&lease))
            .unwrap()
            .body;
        let started = receive(&mut events.started).await;
        assert_eq!(started.invocation, lease);
        assert!(!started.cancelled.is_cancelled());
        assert_eq!(plugin.0.drops.load(Ordering::SeqCst), 0);
        if poll_stream {
            let frame = bounded(stream.next()).await.unwrap().unwrap();
            assert!(frame.complete);
            assert_eq!(frame.sequence, 1);
            check_echo(frame.invocation.as_option(), &lease).unwrap();
            assert!(!started.cancelled.is_cancelled());
        }
        drop(stream);
        assert_drop_and_finish(&mut events, &lease).await;
        events.release.send(()).unwrap();
        bounded(async { direct!(server, cancel, Invocation, lease.clone()) })
            .await
            .unwrap();
        direct!(server, shutdown, Empty, Empty::default()).unwrap();
        plugin.assert_finished_once();
    }
}

#[tokio::test]
async fn initial_read_error_remains_primary_and_cleanup_error_remains_sticky() {
    let (plugin, mut events) = ProbePlugin::new(Mode::Error, true);
    let server = Server::new(plugin.clone()).unwrap();
    let lease = open(&server).await;
    let error = direct!(server, read, ReadRequest, request(&lease))
        .err()
        .expect("primary Read error");
    assert_eq!(error.code, ErrorCode::DataLoss);
    assert_eq!(error.message.as_deref(), Some("read primary failure"));
    let started = receive(&mut events.started).await;
    assert_eq!(started.invocation, lease);
    assert_drop_and_finish(&mut events, &lease).await;
    let mut cancel = Box::pin(async { direct!(server, cancel, Invocation, lease.clone()) });
    assert!(futures::poll!(cancel.as_mut()).is_pending());
    assert_eq!(plugin.0.completed.load(Ordering::SeqCst), 0);
    events.release.send(()).unwrap();
    let cleanup = bounded(cancel).await.unwrap_err();
    assert_eq!(cleanup.code, ErrorCode::Internal);
    assert_eq!(cleanup.message.as_deref(), Some("read cleanup failure"));
    let late = direct!(server, cancel, Invocation, lease.clone()).unwrap_err();
    assert_eq!(
        (late.code, late.message),
        (cleanup.code, cleanup.message.clone())
    );
    let closed = direct!(server, shutdown, Empty, Empty::default()).unwrap_err();
    assert_eq!(
        (closed.code, closed.message),
        (cleanup.code, cleanup.message)
    );
    plugin.assert_finished_once();
}

#[tokio::test]
async fn real_uds_read_request_drop_cancels_before_provider_without_cancel_rpc() {
    let (plugin, mut events) = ProbePlugin::new(Mode::Pending, false);
    let directory = tempfile::Builder::new()
        .prefix("weft-read-")
        .tempdir_in("/tmp")
        .unwrap();
    let socket = directory.path().join("p.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let serving = tokio::spawn(
        Server::new(plugin.clone())
            .unwrap()
            .serve(listener, stop.clone()),
    );
    let client = connect(&socket).await.unwrap();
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
    let lease = client
        .open_with_options(
            Invocation {
                request_id: "uds-read-drop".into(),
                attempt: 1,
                instance_id: manifest.instance_id,
                ..Default::default()
            },
            options(),
        )
        .await
        .unwrap()
        .into_owned();
    let mut observer = client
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
    check_echo(binding.invocation.as_option(), &lease).unwrap();

    let mut read = Box::pin(async {
        let mut response = client.read_with_options(request(&lease), options()).await?;
        response.message().await.map(|_| ())
    });
    let started = tokio::select! {
        started = receive(&mut events.started) => started,
        _ = &mut read => panic!("initial Read must remain pending"),
    };
    assert_eq!(started.invocation, lease);
    drop(observer);
    assert!(!started.cancelled.is_cancelled());
    assert_eq!(plugin.0.drops.load(Ordering::SeqCst), 0);
    drop(read);
    // No Cancel RPC or server-stop token has fired before this assertion.
    assert_drop_and_finish(&mut events, &lease).await;
    assert_eq!(plugin.0.completed.load(Ordering::SeqCst), 0);
    events.release.send(()).unwrap();
    client.cancel_with_options(lease, options()).await.unwrap();
    plugin.assert_finished_once();
    stop.cancel();
    bounded(serving).await.unwrap().unwrap();
}
