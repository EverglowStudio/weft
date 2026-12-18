//! Faults wrap real authenticated HTTP and real SQL, never substitute persistence.
use bytes::Bytes;
use connectrpc::client::{ClientTransport, HttpClient, full_body};
use http_body_util::{BodyExt, Limited, combinators::UnsyncBoxBody};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::Notify,
    task::{JoinHandle, JoinSet},
};
use weft_core::{
    CancellationToken,
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    proto::weft::items::v1 as pb,
    service::Owner,
};

pub const TOKEN: &str = "organization-test-token-0123456789abcdef";
pub const WAIT: Duration = Duration::from_secs(30);

pub struct Node {
    pub owner: Arc<Owner>,
    pub url: String,
    stop: CancellationToken,
    task: Option<JoinHandle<io::Result<()>>>,
}
impl Node {
    pub async fn open(database: &str) -> Self {
        let owner = Owner::open(database).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner.clone(),
            Arc::new(|_, _| Ok(())),
            stop.clone(),
            AccessConfig::new(TOKEN).unwrap(),
        ));
        Self {
            owner,
            url,
            stop,
            task: Some(task),
        }
    }
    pub fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }
    pub async fn close(mut self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.owner.close().await.unwrap();
        assert_eq!(self.owner.stats.watches.load(Ordering::Relaxed), 0);
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

pub fn pair(url: &str, space: &ItemSpaceKey) -> pb::PairRequest {
    pb::PairRequest {
        pairing_id: "shards".into(),
        scope: Some(wire_space(space)).into(),
        base_url: url.into(),
        bearer_token: TOKEN.into(),
        ssh_loopback: true,
        enabled: true,
        ..Default::default()
    }
}
pub fn wire_space(space: &ItemSpaceKey) -> pb::ItemSpaceKey {
    pb::ItemSpaceKey {
        app_id: space.app_id.clone(),
        workspace_id: space.workspace_id.clone(),
        ..Default::default()
    }
}

pub struct Faults {
    pub drop_ack: Mutex<Option<&'static str>>,
    /// Number of Fragment reads allowed before severing their HTTP streams.
    pub remaining_fragments: AtomicUsize,
    pub blocked: AtomicUsize,
    pub dropped: AtomicUsize,
    pub body_header_calls: AtomicUsize,
    pub body_payload_calls: AtomicUsize,
    pub max_request: AtomicUsize,
    pub paused: Notify,
    pub release: Notify,
    pub pause_ack: AtomicUsize,
}
impl Default for Faults {
    fn default() -> Self {
        Self {
            drop_ack: Mutex::new(None),
            remaining_fragments: AtomicUsize::new(usize::MAX),
            blocked: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
            body_header_calls: AtomicUsize::new(0),
            body_payload_calls: AtomicUsize::new(0),
            max_request: AtomicUsize::new(0),
            paused: Notify::new(),
            release: Notify::new(),
            pause_ack: AtomicUsize::new(0),
        }
    }
}
pub struct Proxy {
    pub url: String,
    pub faults: Arc<Faults>,
    stop: CancellationToken,
    task: Option<JoinHandle<()>>,
}
impl Proxy {
    pub async fn open(upstream: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let faults = Arc::new(Faults::default());
        let stop = CancellationToken::new();
        let task_stop = stop.clone();
        let fault_state = faults.clone();
        let upstream = upstream.to_owned();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let transport = HttpClient::plaintext();
            loop {
                tokio::select! { biased;
                    _ = task_stop.cancelled() => break,
                    Some(_) = connections.join_next() => {},
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        let upstream = upstream.clone();
                        let faults = fault_state.clone();
                        let transport = transport.clone();
                        let service = tower::service_fn(move |request| forward(request, upstream.clone(), faults.clone(), transport.clone()));
                        connections.spawn(async move {
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let _ = builder.serve_connection(TokioIo::new(socket), TowerToHyperService::new(service)).await;
                        });
                    }
                }
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        Self {
            url,
            faults,
            stop,
            task: Some(task),
        }
    }
    pub fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }
    pub async fn close(mut self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap();
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn forward(
    request: http::Request<hyper::body::Incoming>,
    upstream: String,
    faults: Arc<Faults>,
    transport: HttpClient,
) -> io::Result<http::Response<UnsyncBoxBody<Bytes, io::Error>>> {
    let path = request.uri().path().to_owned();
    match path.rsplit('/').next() {
        Some("BodyState" | "BodyStates" | "BodyChanges") => {
            faults.body_header_calls.fetch_add(1, Ordering::Relaxed);
        }
        Some("BodyGet" | "BodyPage" | "BodyImportMany" | "BodyWatch") => {
            faults.body_payload_calls.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    }
    if path.ends_with("/Fragment")
        && faults
            .remaining_fragments
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
            .is_err()
    {
        faults.blocked.fetch_add(1, Ordering::SeqCst);
        return Err(io::Error::other("fixture interrupts fragment HTTP"));
    }
    let (mut parts, body) = request.into_parts();
    let bytes = Limited::new(body, MAX_ITEM_MESSAGE)
        .collect()
        .await
        .map_err(io::Error::other)?
        .to_bytes();
    faults.max_request.fetch_max(bytes.len(), Ordering::Relaxed);
    parts.uri = format!("{upstream}{}", parts.uri.path_and_query().unwrap())
        .parse()
        .unwrap();
    parts.headers.insert(
        http::header::HOST,
        parts.uri.authority().unwrap().as_str().parse().unwrap(),
    );
    let response = transport
        .send(http::Request::from_parts(parts, full_body(bytes)))
        .await
        .map_err(io::Error::other)?;
    let drop_ack = {
        let mut method = faults.drop_ack.lock().unwrap();
        if response.status().is_success() && method.is_some_and(|method| path.ends_with(method)) {
            method.take().is_some()
        } else {
            false
        }
    };
    if drop_ack {
        // Drain the real server result before withholding its ACK from the caller.
        response
            .into_body()
            .collect()
            .await
            .map_err(io::Error::other)?;
        faults.dropped.fetch_add(1, Ordering::SeqCst);
        return Err(io::Error::other("fixture loses HTTP ACK after SQL commit"));
    }
    if (path.ends_with("/ReceiveFragment") || path.ends_with("/PrivateReceive"))
        && faults.pause_ack.swap(0, Ordering::SeqCst) != 0
    {
        faults.paused.notify_one();
        faults.release.notified().await;
    }
    Ok(response.map(|body| body.map_err(io::Error::other).boxed_unsync()))
}

pub async fn converged(
    left: &Owner,
    right: &Owner,
    space: &ItemSpaceKey,
    items: u64,
) -> ItemSpaceState {
    tokio::time::timeout(WAIT, async {
        loop {
            let a = left.item_state(space.clone()).await.unwrap();
            let b = right.item_state(space.clone()).await.unwrap();
            if a.item_count == items
                && a.pending == 0
                && b.pending == 0
                && a.applied_version == b.applied_version
                && a.item_count == b.item_count
                && a.edge_count == b.edge_count
            {
                return a;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("organization pair did not converge")
}
