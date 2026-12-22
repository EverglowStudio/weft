pub mod peer;

use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use http::{Request, Response, StatusCode, header};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    collections::HashMap,
    convert::Infallible,
    fs::{self, File},
    io::{self, Write},
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use tower::ServiceExt;
use weft_core::{
    CancellationToken,
    client::Client,
    file_http::{FILE_HTTP_PREFIX, FileHttp, FileHttpBody, connect_body},
    files::{self, CHUNK_SIZE, FileError, FileStore, Manifest},
};

pub const DEADLINE: Duration = Duration::from_secs(10);
const PAIRING: &str = "p14-test-pairing-token-only-00000000";

/// Fixed per-block pattern; fixture construction and `weft-core` CAS import are outside measurement phases.
pub struct Fixture {
    pub directory: tempfile::TempDir,
    pub store: FileStore,
    pub manifest: Manifest,
}

impl Fixture {
    pub fn new(size: usize) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("input");
        let mut file = File::create(&source).unwrap();
        for start in (0..size).step_by(CHUNK_SIZE) {
            let end = (start + CHUNK_SIZE).min(size);
            file.write_all(&pattern(start, end)).unwrap();
        }
        file.sync_all().unwrap();
        drop(file);
        let store = FileStore::open(directory.path().join("cas")).unwrap();
        let manifest = store.import_file(source).unwrap();
        Self {
            directory,
            store,
            manifest,
        }
    }

    pub fn cache_root(&self) -> PathBuf {
        self.directory.path().join("cache")
    }
    pub fn object(&self) -> PathBuf {
        self.store.ready_path(&self.manifest.hash).unwrap()
    }
    pub fn block(&self, index: u64) -> PathBuf {
        self.cache_root()
            .join("blocks")
            .join(format!("{}-{index:016x}.block", self.manifest.hash))
    }
    pub fn record_count(&self) -> usize {
        fs::read_dir(self.cache_root().join("blocks"))
            .unwrap()
            .count()
    }
}

pub fn pattern(start: usize, end: usize) -> Vec<u8> {
    (start..end)
        .map(|i| ((i % 251 + (i / CHUNK_SIZE) * 17) % 251) as u8)
        .collect()
}

#[derive(Clone, Copy)]
pub enum Fault {
    Corrupt,
    Short,
    Disconnect,
    Etag,
    Range,
    Length,
    Status(StatusCode),
}

#[derive(Clone, Copy)]
pub enum RpcFault {
    BodyDisconnect,
    PlainHttp(StatusCode),
    ConnectError(StatusCode, &'static str),
    OversizedOk,
}

#[derive(Default)]
pub struct BodyGate {
    pub entered: CancellationToken,
    pub release: CancellationToken,
    pub dropped: CancellationToken,
}

impl BodyGate {
    pub async fn entered(&self) {
        tokio::time::timeout(DEADLINE, self.entered.cancelled())
            .await
            .unwrap();
    }
    pub async fn dropped(&self) {
        tokio::time::timeout(DEADLINE, self.dropped.cancelled())
            .await
            .unwrap();
    }
}

#[derive(Default)]
pub struct Probe {
    pub gets: AtomicUsize,
    pub controls: AtomicUsize,
    pub manifests: AtomicUsize,
    pub manifest_pages: AtomicUsize,
    pub tickets: AtomicUsize,
    pub page_ticket_barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
    pub chunk_rpcs: AtomicUsize,
    pub bytes: AtomicU64,
    pub active: AtomicUsize,
    pub peak: AtomicUsize,
    pub ranges: Mutex<Vec<(String, u64, u64)>>,
    pub statuses: Mutex<Vec<u16>>,
    faults: Mutex<HashMap<u64, Fault>>,
    rpc_faults: Mutex<HashMap<String, RpcFault>>,
    next_rpc_fault_gate: Mutex<Option<Arc<BodyGate>>>,
    gates: Mutex<HashMap<u64, Arc<BodyGate>>>,
}

impl Probe {
    pub fn count(&self) -> usize {
        self.gets.load(Ordering::Acquire)
    }
    pub fn gate(&self, index: u64) -> Arc<BodyGate> {
        let gate = Arc::new(BodyGate::default());
        self.gates.lock().unwrap().insert(index, gate.clone());
        gate
    }
    pub fn clear_gate(&self, index: u64) {
        self.gates.lock().unwrap().remove(&index);
    }
    pub fn fault(&self, index: u64, fault: Fault) {
        self.faults.lock().unwrap().insert(index, fault);
    }
    pub fn clear_fault(&self, index: u64) {
        self.faults.lock().unwrap().remove(&index);
    }
    pub fn gate_next_rpc_fault(&self) -> Arc<BodyGate> {
        let gate = Arc::new(BodyGate::default());
        let old = self
            .next_rpc_fault_gate
            .lock()
            .unwrap()
            .replace(gate.clone());
        assert!(old.is_none(), "an RPC fault gate was already installed");
        gate
    }
    pub fn rpc_fault(&self, method_suffix: &str, fault: RpcFault) {
        self.rpc_faults
            .lock()
            .unwrap()
            .insert(method_suffix.to_owned(), fault);
    }
    pub fn clear_rpc_fault(&self, method_suffix: &str) {
        self.rpc_faults.lock().unwrap().remove(method_suffix);
    }
}

/// Real TCP + the existing authenticated FileService/FileHttp; only response delivery is faulty.
pub struct Server {
    pub addr: std::net::SocketAddr,
    pub client: Client,
    pub probe: Arc<Probe>,
    stop: CancellationToken,
    worker: Option<JoinHandle<()>>,
}

impl Server {
    pub async fn start(store: FileStore) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        let client = Client::authenticated_loopback(&origin, PAIRING).unwrap();
        Self::serve(store, listener, client, None)
    }

    pub async fn restart(store: FileStore, addr: std::net::SocketAddr, client: Client) -> Self {
        let listener = TcpListener::bind(addr).await.unwrap();
        Self::serve(store, listener, client, None)
    }

    fn serve(
        store: FileStore,
        listener: TcpListener,
        client: Client,
        peer: Option<peer::TlsPeer>,
    ) -> Self {
        let addr = listener.local_addr().unwrap();
        let probe = Arc::new(Probe::default());
        let state = probe.clone();
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let http = FileHttp::new(store.clone());
        let rpc = files::service_with_http(store, http.clone());
        let worker = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    Some(result) = connections.join_next(), if !connections.is_empty() => { result.unwrap(); },
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        let (http, rpc, probe, stop) = (http.clone(), rpc.clone(), state.clone(), shutdown.clone());
                        let peer = peer.clone();
                        connections.spawn(async move {
                            let acceptor = peer.as_ref().map(|peer| peer.acceptor.clone());
                            let service = service_fn(move |request: Request<Incoming>| {
                                let (http, rpc, probe, peer) = (http.clone(), rpc.clone(), probe.clone(), peer.clone());
                                async move {
                                    let path = request.uri().path();
                                    if let Some(peer) = &peer { peer.record(path); }
                                    let authorization = format!("Bearer {PAIRING}");
                                    if request.headers().get(header::AUTHORIZATION).and_then(|value| value.to_str().ok()) != Some(authorization.as_str()) {
                                        return Ok::<_, Infallible>(empty(StatusCode::UNAUTHORIZED));
                                    }
                                    let response = if let Some(peer) = peer && path == peer::IDENTIFY {
                                        peer.service.oneshot(request).await.unwrap().map(connect_body)
                                    } else if path.starts_with(FILE_HTTP_PREFIX) {
                                        range_response(&http, request, probe).await
                                    } else {
                                        probe.controls.fetch_add(1, Ordering::AcqRel);
                                        if request.uri().path().ends_with("/Manifest") { probe.manifests.fetch_add(1, Ordering::AcqRel); }
                                        if request.uri().path().ends_with("/ManifestPage") { probe.manifest_pages.fetch_add(1, Ordering::AcqRel); }
                                        if request.uri().path().ends_with("/OpenRead") { probe.tickets.fetch_add(1, Ordering::AcqRel); }
                                        if request.uri().path().ends_with("/DownloadChunk") { probe.chunk_rpcs.fetch_add(1, Ordering::AcqRel); }
                                        if path.ends_with("/ManifestPage") || path.ends_with("/OpenRead") {
                                            let barrier = probe.page_ticket_barrier.lock().unwrap().clone();
                                            if let Some(barrier) = barrier {
                                                barrier.wait().await;
                                            }
                                        }
                                        let rpc_fault = probe
                                            .rpc_faults
                                            .lock()
                                            .unwrap()
                                            .iter()
                                            .find(|(suffix, _)| path.ends_with(suffix.as_str()))
                                            .map(|(_, fault)| *fault);
                                        if let Some(fault) = rpc_fault {
                                            let gate = probe.next_rpc_fault_gate.lock().unwrap().take();
                                            if let Some(gate) = gate {
                                                gate.entered.cancel();
                                                gate.release.cancelled().await;
                                            }
                                            rpc_fault_response(fault)
                                        } else {
                                            rpc.oneshot(request).await.unwrap().map(connect_body)
                                        }
                                    };
                                    Ok::<_, Infallible>(response)
                                }
                            });
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let connection = async {
                                if let Some(acceptor) = acceptor {
                                    let stream = acceptor.accept(socket).await.unwrap();
                                    let _ = builder.serve_connection(TokioIo::new(stream), service).await;
                                } else {
                                    let _ = builder.serve_connection(TokioIo::new(socket), service).await;
                                }
                            };
                            tokio::select! {
                                // Body faults intentionally break a connection. Both arms drop the
                                // concrete hyper connection/body, not just a test observation flag.
                                _ = connection => {},
                                _ = stop.cancelled() => {},
                            }
                        });
                    }
                }
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        });
        Self {
            addr,
            client,
            probe,
            stop,
            worker: Some(worker),
        }
    }

    pub async fn stop_listener(mut self) -> (std::net::SocketAddr, Client) {
        self.stop.cancel();
        tokio::time::timeout(DEADLINE, self.worker.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(self.probe.active.load(Ordering::Acquire), 0);
        (self.addr, self.client.clone())
    }

    pub async fn close(mut self) {
        self.client.close().await;
        self.stop.cancel();
        tokio::time::timeout(DEADLINE, self.worker.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(self.probe.active.load(Ordering::Acquire), 0);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn empty(status: StatusCode) -> Response<FileHttpBody> {
    let mut response = Response::new(
        Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response
}

struct DisconnectingRpcBody {
    sent: bool,
}

impl Body for DisconnectingRpcBody {
    type Data = Bytes;
    type Error = FileError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, FileError>>> {
        if !self.sent {
            self.sent = true;
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"\x0a")))));
        }
        Poll::Ready(Some(Err(io::Error::new(
            io::ErrorKind::ConnectionReset,
            "injected RPC body disconnect",
        )
        .into())))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(64)
    }
}

fn rpc_fault_response(fault: RpcFault) -> Response<FileHttpBody> {
    match fault {
        RpcFault::BodyDisconnect => {
            let mut response = Response::new(DisconnectingRpcBody { sent: false }.boxed_unsync());
            *response.status_mut() = StatusCode::OK;
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, "application/proto".parse().unwrap());
            response
                .headers_mut()
                .insert(header::CONTENT_LENGTH, "64".parse().unwrap());
            response
        }
        RpcFault::PlainHttp(status) => {
            let mut response = Response::new(
                Full::new(Bytes::from_static(b"proxy error"))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            );
            *response.status_mut() = status;
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, "text/plain".parse().unwrap());
            response
        }
        RpcFault::ConnectError(status, code) => {
            let payload = format!(r#"{{"code":"{code}","message":"synthetic rpc error"}}"#);
            let mut response = Response::new(
                Full::new(Bytes::from(payload))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            );
            *response.status_mut() = status;
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, "application/json".parse().unwrap());
            response
        }
        RpcFault::OversizedOk => {
            let payload = vec![0x42; files::MAX_MESSAGE_SIZE + 1024];
            let len = payload.len();
            let mut response = Response::new(
                Full::new(Bytes::from(payload))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            );
            *response.status_mut() = StatusCode::OK;
            response
                .headers_mut()
                .insert(header::CONTENT_TYPE, "application/proto".parse().unwrap());
            response
                .headers_mut()
                .insert(header::CONTENT_LENGTH, len.to_string().parse().unwrap());
            response
        }
    }
}

async fn range_response(
    http: &FileHttp,
    request: Request<Incoming>,
    probe: Arc<Probe>,
) -> Response<FileHttpBody> {
    let range = request
        .headers()
        .get(header::RANGE)
        .unwrap()
        .to_str()
        .unwrap();
    let (start, end) = range
        .strip_prefix("bytes=")
        .unwrap()
        .split_once('-')
        .unwrap();
    let (start, end): (u64, u64) = (start.parse().unwrap(), end.parse().unwrap());
    assert_eq!(request.headers()[header::ACCEPT_ENCODING], "identity");
    let hash = request
        .uri()
        .path()
        .strip_prefix(FILE_HTTP_PREFIX)
        .unwrap()
        .to_owned();
    assert_eq!(request.headers()[header::IF_MATCH], format!("\"{hash}\""));
    probe.ranges.lock().unwrap().push((hash, start, end)); // Never record the capability query.
    probe.gets.fetch_add(1, Ordering::AcqRel);
    let index = start / CHUNK_SIZE as u64;
    let fault = probe.faults.lock().unwrap().get(&index).copied();
    if let Some(Fault::Status(status)) = fault {
        probe.statuses.lock().unwrap().push(status.as_u16());
        return empty(status);
    }
    let mut response = http.handle(request).await;
    probe
        .statuses
        .lock()
        .unwrap()
        .push(response.status().as_u16());
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return response;
    }
    let gate = probe.gates.lock().unwrap().get(&index).cloned();
    match fault {
        Some(Fault::Etag) => {
            response
                .headers_mut()
                .insert(header::ETAG, "\"wrong\"".parse().unwrap());
        }
        Some(Fault::Range) => {
            response
                .headers_mut()
                .insert(header::CONTENT_RANGE, "bytes 0-1/2".parse().unwrap());
        }
        Some(Fault::Length) => {
            response.headers_mut().insert(
                header::CONTENT_LENGTH,
                (end - start).to_string().parse().unwrap(),
            );
        }
        _ => {}
    }
    let active = probe.active.fetch_add(1, Ordering::AcqRel) + 1;
    probe.peak.fetch_max(active, Ordering::AcqRel);
    // The length-mismatch case remains well-framed HTTP so rejection specifically
    // exercises the pinned Range/length check, not hyper's oversized-body handling.
    let remaining = if matches!(fault, Some(Fault::Length)) {
        end - start
    } else {
        end - start + 1
    };
    response.map(|body| {
        WireBody {
            body,
            probe,
            fault,
            gate,
            waiting: None,
            remainder: None,
            remaining,
            started: false,
            done: false,
        }
        .boxed_unsync()
    })
}

struct WireBody {
    body: FileHttpBody,
    probe: Arc<Probe>,
    fault: Option<Fault>,
    gate: Option<Arc<BodyGate>>,
    waiting: Option<BoxFuture<'static, ()>>,
    remainder: Option<Bytes>,
    remaining: u64,
    started: bool,
    done: bool,
}

impl Body for WireBody {
    type Data = Bytes;
    type Error = FileError;
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, FileError>>> {
        let this = self.get_mut();
        if this.done {
            return Poll::Ready(None);
        }
        if let Some(waiting) = &mut this.waiting {
            if std::future::Future::poll(waiting.as_mut(), cx).is_pending() {
                return Poll::Pending;
            }
            this.waiting = None;
        }
        if this.started && matches!(this.fault, Some(Fault::Short | Fault::Disconnect)) {
            this.done = true;
            return if matches!(this.fault, Some(Fault::Disconnect)) {
                Poll::Ready(Some(Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    "injected TCP body failure",
                )
                .into())))
            } else {
                Poll::Ready(None)
            };
        }
        let mut data = if let Some(bytes) = this.remainder.take() {
            bytes
        } else {
            match Pin::new(&mut this.body).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(data) => data,
                    Err(frame) => return Poll::Ready(Some(Ok(frame))),
                },
                other => return other,
            }
        };
        if !this.started {
            this.started = true;
            if matches!(this.fault, Some(Fault::Length)) {
                data.truncate(this.remaining as usize);
            }
            if matches!(this.fault, Some(Fault::Corrupt)) {
                let mut bytes = data.to_vec();
                bytes[0] ^= 0x80;
                data = bytes.into();
            }
            if this.gate.is_some() || matches!(this.fault, Some(Fault::Short | Fault::Disconnect)) {
                let prefix = data.split_to(1);
                this.remainder = Some(data);
                data = prefix;
                if let Some(gate) = &this.gate {
                    gate.entered.cancel();
                    let release = gate.release.clone();
                    this.waiting = Some(async move { release.cancelled().await }.boxed());
                }
            }
        }
        this.remaining -= data.len() as u64;
        this.probe
            .bytes
            .fetch_add(data.len() as u64, Ordering::AcqRel);
        if this.remaining == 0 {
            this.done = true;
        }
        Poll::Ready(Some(Ok(Frame::data(data))))
    }
    fn is_end_stream(&self) -> bool {
        self.done
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.remaining)
    }
}

impl Drop for WireBody {
    fn drop(&mut self) {
        if let Some(gate) = &self.gate {
            gate.dropped.cancel();
        }
        self.probe.active.fetch_sub(1, Ordering::AcqRel);
    }
}
