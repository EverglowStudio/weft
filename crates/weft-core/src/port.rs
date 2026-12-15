//! MessagePort carries HTTP transport semantics with bounded resources; Connect handles all business codecs.
use crate::{client::Client, rpc::Handler, service::Owner, stats::Stats, transport::Body};
use bytes::Bytes;
use connectrpc::{ConnectError, client::ClientBody};
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, Full};
use rust_runtime::{self as rt, CancellationToken};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{Arc, Mutex, atomic::Ordering},
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tower::ServiceExt;

const MAX_CALLS: usize = 8;
const CHUNK: usize = 16_384;
const CREDITS: usize = 2;
// Item import pages carry bounded raw CRDT batches. Requests remain admitted by
// the existing eight-call limit; streamed responses retain 16 KiB data frames.
const MAX_REQUEST: usize = crate::items::MAX_ITEM_BODY_JSON_MESSAGE;
const MAX_FRAME: usize = MAX_REQUEST + 24 * 1024;
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize)]
struct Packet {
    generation: u32,
    id: u32,
    frame: Wire,
}
#[derive(Serialize, Deserialize)]
enum Wire {
    Request {
        method: String,
        uri: String,
        headers: Vec<(String, Vec<u8>)>,
        body: Vec<u8>,
    },
    Response {
        status: u16,
        headers: Vec<(String, Vec<u8>)>,
    },
    Data(Vec<u8>),
    End,
    Credit,
    Cancel,
    Cancelled,
    Close,
    Closed,
    Fault(String),
}
struct ClientSlot {
    head: Option<oneshot::Sender<Result<http::Response<()>, ConnectError>>>,
    body: mpsc::Sender<Result<Vec<u8>, ConnectError>>,
    done: watch::Sender<bool>,
    streaming: bool,
    cancelling: bool,
    available_credit: usize,
}
struct ServerSlot {
    stop: CancellationToken,
    credit: Arc<Semaphore>,
    streaming: bool,
}
// Both peers can initiate close. Each direction must drain independently.
#[derive(PartialEq, Eq)]
enum CloseStatus {
    Open,
    Pending,
    Acknowledged,
}
struct State {
    next: u32,
    clients: HashMap<u32, ClientSlot>,
    servers: HashMap<u32, ServerSlot>,
    local_close: CloseStatus,
    peer_close: CloseStatus,
    lost: bool,
}
impl State {
    fn closing(&self) -> bool {
        self.lost || self.local_close != CloseStatus::Open || self.peer_close != CloseStatus::Open
    }

    fn cancel_servers(&self) {
        for slot in self.servers.values() {
            slot.stop.cancel();
        }
    }
}
pub struct Endpoint {
    pub generation: u32,
    pub stats: Arc<Stats>,
    state: Mutex<State>,
    outgoing: Mutex<Option<mpsc::Sender<Vec<u8>>>>,
    service: Option<crate::rpc::Service>,
    streaming_methods: &'static [&'static str],
}
impl Endpoint {
    pub fn new(
        owner: Option<Arc<Owner>>,
        generation: u32,
    ) -> Result<(Arc<Self>, mpsc::Receiver<Vec<u8>>), ConnectError> {
        Self::with_service(
            owner.map(|owner| {
                crate::rpc::service(Handler::Owner {
                    owner,
                    allow_proxy: true,
                })
            }),
            generation,
            crate::rpc::STREAMING_METHODS,
        )
    }
    /// Create a server endpoint for a system bridge without a database; forward all calls through the existing Rust Client.
    pub fn proxy(
        client: Client,
        generation: u32,
    ) -> Result<(Arc<Self>, mpsc::Receiver<Vec<u8>>), ConnectError> {
        Self::with_service(
            Some(crate::rpc::service(Handler::Client(client))),
            generation,
            crate::rpc::STREAMING_METHODS,
        )
    }
    pub fn with_service(
        service: Option<crate::rpc::Service>,
        generation: u32,
        streaming_methods: &'static [&'static str],
    ) -> Result<(Arc<Self>, mpsc::Receiver<Vec<u8>>), ConnectError> {
        if generation == 0 {
            return Err(ConnectError::invalid_argument("generation must be nonzero"));
        }
        let (outgoing, receiver) = mpsc::channel(128);
        Ok((
            Arc::new(Self {
                generation,
                stats: Arc::new(Stats::default()),
                state: Mutex::new(State {
                    next: 1,
                    clients: HashMap::new(),
                    servers: HashMap::new(),
                    local_close: CloseStatus::Open,
                    peer_close: CloseStatus::Open,
                    lost: false,
                }),
                outgoing: Mutex::new(Some(outgoing)),
                service,
                streaming_methods,
            }),
            receiver,
        ))
    }
    pub fn is_client(&self) -> bool {
        self.service.is_none()
    }
    fn send(&self, id: u32, frame: Wire) -> Result<(), ConnectError> {
        let bytes = postcard::to_allocvec(&Packet {
            generation: self.generation,
            id,
            frame,
        })
        .map_err(|e| ConnectError::internal(e.to_string()))?;
        if bytes.len() > MAX_FRAME {
            return Err(ConnectError::resource_exhausted("port frame exceeds bound"));
        }
        let result = self
            .outgoing
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(disconnected)?
            .try_send(bytes)
            .map_err(|_| disconnected());
        if result.is_ok() {
            self.stats.sent.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    pub fn receive(self: &Arc<Self>, bytes: Vec<u8>) -> Result<(), ConnectError> {
        if bytes.len() > MAX_FRAME {
            self.peer_lost();
            return Err(ConnectError::resource_exhausted("port frame exceeds bound"));
        }
        let packet: Packet = postcard::from_bytes(&bytes)
            .map_err(|_| ConnectError::invalid_argument("invalid port envelope"))?;
        self.stats.received.fetch_add(1, Ordering::Relaxed);
        if packet.generation != self.generation {
            self.stats.stale.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let id = packet.id;
        match packet.frame {
            Wire::Request {
                method,
                uri,
                headers,
                body,
            } => {
                let Some(service) = self.service.clone() else {
                    return Err(ConnectError::invalid_argument(
                        "request sent to client-only endpoint",
                    ));
                };
                if body.len() > MAX_REQUEST
                    || headers
                        .iter()
                        .map(|(k, v)| k.len() + v.len())
                        .sum::<usize>()
                        > 16_384
                {
                    return Err(ConnectError::resource_exhausted(
                        "request exceeds port bounds",
                    ));
                }
                let mut request = http::Request::builder()
                    .method(method.as_str())
                    .uri(uri.as_str());
                for (key, value) in headers {
                    request = request.header(key, value);
                }
                let request = request
                    .body(Full::new(Bytes::from(body)))
                    .map_err(|_| ConnectError::invalid_argument("invalid HTTP request envelope"))?;
                if request.body().size_hint().upper().unwrap_or(u64::MAX)
                    > crate::rpc::message_limit(request.uri(), request.headers()) as u64
                {
                    return Err(ConnectError::resource_exhausted(
                        "request exceeds method bounds",
                    ));
                }
                let stop = CancellationToken::new();
                let credit = Arc::new(Semaphore::new(CREDITS));
                {
                    let mut state = self.state.lock().unwrap();
                    if state.closing()
                        || state.servers.len() >= MAX_CALLS
                        || state.servers.contains_key(&id)
                        || id == 0
                    {
                        drop(state);
                        self.send(id, Wire::Fault("port admission rejected".into()))?;
                        return Ok(());
                    }
                    state.servers.insert(
                        id,
                        ServerSlot {
                            stop: stop.clone(),
                            credit: credit.clone(),
                            streaming: self.streaming_methods.contains(&request.uri().path()),
                        },
                    );
                }
                let endpoint = self.clone();
                drop(crate::spawn(async move {
                    let work = async {
                        let response = service.oneshot(request).await.unwrap();
                        let (parts, mut body) = response.into_parts();
                        endpoint.send(
                            id,
                            Wire::Response {
                                status: parts.status.as_u16(),
                                headers: encode_headers(&parts.headers),
                            },
                        )?;
                        // Acquire consumer credit before polling the Connect body; without credit from the bounded allowance,
                        // do not pull service items or HTTP data chunks.
                        loop {
                            let permit = credit.acquire().await.map_err(|_| disconnected())?;
                            permit.forget();
                            let Some(frame) = body.frame().await else {
                                break;
                            };
                            let frame = frame.unwrap();
                            if let Ok(bytes) = frame.into_data() {
                                if bytes.is_empty() {
                                    credit.add_permits(1);
                                    continue;
                                }
                                for (index, chunk) in bytes.chunks(CHUNK).enumerate() {
                                    if index > 0 {
                                        credit
                                            .acquire()
                                            .await
                                            .map_err(|_| disconnected())?
                                            .forget();
                                    }
                                    endpoint.send(id, Wire::Data(chunk.to_vec()))?;
                                }
                            } else {
                                credit.add_permits(1);
                            }
                        }
                        drop(body); // Clean up the producer before sending the terminal frame.
                        Ok::<_, ConnectError>(())
                    };
                    let context = rt::CallContext::new(stop);
                    let result = context.run(work).await.ok();
                    if context.wait_cleanup().await.is_err() {
                        // Invalidate the transport before releasing the final slot:
                        // a concurrent Close must not acknowledge a failed drain.
                        endpoint.peer_lost();
                        endpoint.state.lock().unwrap().servers.remove(&id);
                        return;
                    }
                    endpoint.state.lock().unwrap().servers.remove(&id);
                    match result {
                        None => {
                            let _ = endpoint.send(id, Wire::Cancelled);
                        }
                        Some(Ok(())) => {
                            let _ = endpoint.send(id, Wire::End);
                        }
                        Some(Err(error)) => {
                            let _ = endpoint.send(id, Wire::Fault(error.to_string()));
                        }
                    }
                }));
            }
            Wire::Response { status, headers } => {
                let head = self
                    .state
                    .lock()
                    .unwrap()
                    .clients
                    .get_mut(&id)
                    .and_then(|s| s.head.take());
                if let Some(head) = head {
                    let mut response = http::Response::builder().status(status);
                    for (key, value) in headers {
                        response = response.header(key, value);
                    }
                    let _ = head.send(response.body(()).map_err(|_| {
                        ConnectError::invalid_argument("invalid HTTP response envelope")
                    }));
                }
            }
            Wire::Data(data) => {
                if data.len() > CHUNK {
                    self.peer_lost();
                    return Err(ConnectError::resource_exhausted(
                        "response chunk exceeds bound",
                    ));
                }
                let mut state = self.state.lock().unwrap();
                if let Some(slot) = state.clients.get_mut(&id) {
                    if slot.cancelling {
                        return Ok(());
                    }
                    if slot.available_credit == 0 {
                        drop(state);
                        self.peer_lost();
                        return Err(ConnectError::resource_exhausted(
                            "peer exceeded response credit",
                        ));
                    }
                    slot.available_credit -= 1;
                    let len = data.len() as u64;
                    self.stats.buffered.fetch_add(len, Ordering::Relaxed);
                    if slot.body.try_send(Ok(data)).is_err() {
                        self.stats.buffered.fetch_sub(len, Ordering::Relaxed);
                        drop(state);
                        self.peer_lost();
                        return Err(ConnectError::resource_exhausted(
                            "peer exceeded response credit",
                        ));
                    }
                }
            }
            Wire::Credit => {
                let state = self.state.lock().unwrap();
                if let Some(slot) = state.servers.get(&id) {
                    if slot.credit.available_permits() >= CREDITS {
                        return Err(ConnectError::invalid_argument("excess credit"));
                    }
                    slot.credit.add_permits(1);
                }
            }
            Wire::Cancel => {
                let state = self.state.lock().unwrap();
                if let Some(slot) = state.servers.get(&id) {
                    slot.stop.cancel();
                } else {
                    drop(state);
                    self.send(id, Wire::Cancelled)?;
                }
            }
            Wire::End | Wire::Cancelled => {
                self.finish(id, None);
            }
            Wire::Fault(message) => {
                self.finish(id, Some(ConnectError::unavailable(message)));
            }
            Wire::Close => {
                {
                    let mut state = self.state.lock().unwrap();
                    if state.lost || state.peer_close != CloseStatus::Open {
                        return Ok(());
                    }
                    state.peer_close = CloseStatus::Pending;
                    state.cancel_servers();
                }
                let endpoint = self.clone();
                drop(crate::spawn(async move {
                    while !endpoint.state.lock().unwrap().servers.is_empty() {
                        crate::sleep(Duration::from_millis(1)).await;
                    }
                    let mut state = endpoint.state.lock().unwrap();
                    if state.lost {
                        return;
                    }
                    if endpoint.send(0, Wire::Closed).is_err() {
                        drop(state);
                        endpoint.peer_lost();
                        return;
                    }
                    endpoint.stats.closed.store(true, Ordering::Relaxed);
                    endpoint.outgoing.lock().unwrap().take();
                    state.peer_close = CloseStatus::Acknowledged;
                }));
            }
            Wire::Closed => {
                let mut state = self.state.lock().unwrap();
                if !state.lost && state.local_close == CloseStatus::Pending {
                    state.local_close = CloseStatus::Acknowledged;
                    self.stats.closed.store(true, Ordering::Relaxed);
                }
            }
        }
        Ok(())
    }
    fn finish(&self, id: u32, error: Option<ConnectError>) {
        let slot = self.state.lock().unwrap().clients.remove(&id);
        if let Some(mut slot) = slot {
            if let Some(error) = error {
                if let Some(head) = slot.head.take() {
                    let _ = head.send(Err(error));
                } else {
                    let _ = slot.body.try_send(Err(error));
                }
            }
            slot.done.send_replace(true);
        }
    }
    pub fn peer_lost(&self) {
        let clients = {
            let mut state = self.state.lock().unwrap();
            state.lost = true;
            state.cancel_servers();
            std::mem::take(&mut state.clients)
        };
        for (_, mut slot) in clients {
            if let Some(head) = slot.head.take() {
                let _ = head.send(Err(disconnected()));
            } else {
                let _ = slot.body.try_send(Err(disconnected()));
            }
            // Do not set done=true: port loss does not mean the owner acknowledged cleanup.
        }
        self.stats.closed.store(true, Ordering::Relaxed);
        self.outgoing.lock().unwrap().take();
    }
    pub async fn send_request(
        self: &Arc<Self>,
        request: http::Request<ClientBody>,
    ) -> Result<http::Response<Body>, ConnectError> {
        let (parts, body) = request.into_parts();
        let limit = crate::rpc::message_limit(&parts.uri, &parts.headers);
        let body = http_body_util::Limited::new(body, limit)
            .collect()
            .await
            .map_err(|_| ConnectError::resource_exhausted("request exceeds port body bound"))?
            .to_bytes();
        let (head_tx, head_rx) = oneshot::channel();
        let (body_tx, body_rx) = mpsc::channel(CREDITS + 1);
        let (done_tx, done) = watch::channel(false);
        let id = {
            let mut state = self.state.lock().unwrap();
            if state.closing() {
                return Err(disconnected());
            }
            if state.clients.len() >= MAX_CALLS {
                return Err(ConnectError::resource_exhausted(
                    "8 port calls already active",
                ));
            }
            let id = state.next;
            state.next = id.checked_add(1).ok_or_else(|| {
                ConnectError::resource_exhausted("port IDs exhausted; open a new generation")
            })?;
            state.clients.insert(
                id,
                ClientSlot {
                    head: Some(head_tx),
                    body: body_tx,
                    done: done_tx,
                    streaming: self.streaming_methods.contains(&parts.uri.path()),
                    cancelling: false,
                    available_credit: CREDITS,
                },
            );
            id
        };
        let pending = Pending {
            endpoint: self.clone(),
            id,
            done,
        };
        self.send(
            id,
            Wire::Request {
                method: parts.method.to_string(),
                uri: parts.uri.to_string(),
                headers: encode_headers(&parts.headers),
                body: body.to_vec(),
            },
        )?;
        let head = head_rx.await.map_err(|_| disconnected())??;
        Ok(head.map(|_| {
            PortBody {
                pending,
                receiver: body_rx,
            }
            .boxed_unsync()
        }))
    }
    pub async fn wait_idle(&self) -> bool {
        let wait = async {
            loop {
                {
                    let state = self.state.lock().unwrap();
                    if state.lost {
                        return false;
                    }
                    if state.clients.is_empty() && state.servers.is_empty() {
                        return true;
                    }
                }
                crate::sleep(Duration::from_millis(1)).await;
            }
        };
        crate::timeout(CLOSE_TIMEOUT, wait).await.unwrap_or(false)
    }
    pub async fn close(self: &Arc<Self>) -> bool {
        let acknowledged = crate::timeout(CLOSE_TIMEOUT, async {
            loop {
                {
                    let mut state = self.state.lock().unwrap();
                    // A retry may observe the ACK before its first poll. Keep the
                    // sender alive until any simultaneous peer Close is answered.
                    if state.local_close == CloseStatus::Acknowledged
                        && state.peer_close != CloseStatus::Pending
                    {
                        self.outgoing.lock().unwrap().take();
                        return true;
                    }
                    if state.lost {
                        return false;
                    }
                    if state.local_close == CloseStatus::Open {
                        state.local_close = CloseStatus::Pending;
                        state.cancel_servers();
                        if self.send(0, Wire::Close).is_err() {
                            return false;
                        }
                    }
                }
                crate::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or(false);
        if !acknowledged {
            self.peer_lost();
        }
        acknowledged
    }
    pub fn active_watches(&self) -> u32 {
        let state = self.state.lock().unwrap();
        (state.clients.values().filter(|v| v.streaming).count()
            + state.servers.values().filter(|v| v.streaming).count()) as u32
    }
    pub fn active_calls(&self) -> u32 {
        let state = self.state.lock().unwrap();
        (state.clients.len() + state.servers.len()) as u32
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        self.peer_lost();
    }
}
struct Pending {
    endpoint: Arc<Endpoint>,
    id: u32,
    done: watch::Receiver<bool>,
}
impl Drop for Pending {
    fn drop(&mut self) {
        if *self.done.borrow() {
            return;
        }
        if let Some(slot) = self
            .endpoint
            .state
            .lock()
            .unwrap()
            .clients
            .get_mut(&self.id)
        {
            slot.cancelling = true;
        }
        let _ = self.endpoint.send(self.id, Wire::Cancel);
        let mut done = self.done.clone();
        let endpoint = self.endpoint.clone();
        if let Some(context) = rt::current_context() {
            let _ = context.defer_cleanup_result(async move {
                let acknowledged = crate::timeout(CLOSE_TIMEOUT, async {
                    while !*done.borrow_and_update() {
                        if done.changed().await.is_err() {
                            return false;
                        }
                    }
                    true
                })
                .await
                .unwrap_or(false);
                if acknowledged {
                    return Ok(());
                }
                // A missing acknowledgement invalidates the endpoint and is
                // observable separately from the caller's business result.
                endpoint.peer_lost();
                Err(disconnected())
            });
        }
    }
}
struct PortBody {
    pending: Pending,
    receiver: mpsc::Receiver<Result<Vec<u8>, ConnectError>>,
}
impl HttpBody for PortBody {
    type Data = Bytes;
    type Error = ConnectError;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, ConnectError>>> {
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                self.pending
                    .endpoint
                    .stats
                    .buffered
                    .fetch_sub(bytes.len() as u64, Ordering::Relaxed);
                if let Some(slot) = self
                    .pending
                    .endpoint
                    .state
                    .lock()
                    .unwrap()
                    .clients
                    .get_mut(&self.pending.id)
                {
                    slot.available_credit += 1;
                }
                let _ = self.pending.endpoint.send(self.pending.id, Wire::Credit);
                Poll::Ready(Some(Ok(Frame::data(Bytes::from(bytes)))))
            }
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
impl Drop for PortBody {
    fn drop(&mut self) {
        while let Ok(Ok(data)) = self.receiver.try_recv() {
            self.pending
                .endpoint
                .stats
                .buffered
                .fetch_sub(data.len() as u64, Ordering::Relaxed);
        }
    }
}
fn encode_headers(headers: &http::HeaderMap) -> Vec<(String, Vec<u8>)> {
    headers
        .iter()
        .map(|(k, v)| (k.to_string(), v.as_bytes().to_vec()))
        .collect()
}
fn disconnected() -> ConnectError {
    ConnectError::unavailable("MessagePort disconnected or output queue full")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{client::Client, items::ItemSpaceKey, service::Owner};
    use futures::StreamExt;

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn three_streams_count_on_both_endpoints_and_cancel_to_zero() {
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let (caller, mut requests) = Endpoint::new(None, 81).unwrap();
        let (server, mut responses) = Endpoint::new(Some(owner.clone()), 81).unwrap();
        let server_weak = Arc::downgrade(&server);
        let caller_weak = Arc::downgrade(&caller);
        let requests = tokio::spawn(async move {
            while let Some(bytes) = requests.recv().await {
                let Some(server) = server_weak.upgrade() else {
                    break;
                };
                server.receive(bytes).unwrap();
            }
        });
        let responses = tokio::spawn(async move {
            while let Some(bytes) = responses.recv().await {
                let Some(caller) = caller_weak.upgrade() else {
                    break;
                };
                caller.receive(bytes).unwrap();
            }
        });
        let client = Client::port(caller.clone());
        let key = |id: &str| ItemSpaceKey {
            app_id: "port-tests".into(),
            workspace_id: id.into(),
        };
        let mut first = client.item_watch(key("first"));
        let mut second = client.item_watch(key("second"));
        let mut third = client.item_watch(key("third"));
        tokio::time::timeout(Duration::from_secs(3), async {
            first.next().await.unwrap().unwrap();
            second.next().await.unwrap().unwrap();
            third.next().await.unwrap().unwrap();
        })
        .await
        .unwrap();
        assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
        assert_eq!(client.stats.watches.load(Ordering::Relaxed), 3);
        for endpoint in [&caller, &server] {
            assert_eq!(endpoint.active_watches(), 3);
            // active_calls still counts all in-flight requests, including the three streams above.
            assert_eq!(endpoint.active_calls(), 3);
        }

        let (entered, waiting) = oneshot::channel();
        let (release, resumed) = oneshot::channel();
        let blocker_owner = owner.clone();
        let blocker = tokio::spawn(async move {
            blocker_owner
                .storage(move |store| {
                    Box::pin(async move {
                        entered.send(()).unwrap();
                        resumed.await.unwrap();
                        store
                            .item_state(&weft_storage::items::ItemSpaceKey {
                                app_id: "port-tests".into(),
                                workspace_id: "actor-barrier".into(),
                            })
                            .await
                            .map_err(crate::items::error)
                    })
                })
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), waiting)
            .await
            .unwrap()
            .unwrap();
        let query_client = client.clone();
        let query_key = key("queued-query");
        let query = tokio::spawn(async move { query_client.item_state(query_key).await });
        tokio::time::timeout(Duration::from_secs(3), async {
            while caller.active_calls() != 4 || server.active_calls() != 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(client.stats.calls.load(Ordering::Relaxed), 1);
        assert_eq!(client.stats.watches.load(Ordering::Relaxed), 3);
        assert_eq!(caller.active_watches(), 3);
        assert_eq!(server.active_watches(), 3);
        query.abort();
        assert!(query.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(3), async {
            while caller.active_calls() != 3 || server.active_calls() != 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), blocker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        // Retain all three consumer handles to verify that explicit close cancels every stream and awaits the peer's cleanup ACK.
        assert!(client.close().await);
        assert!(server.wait_idle().await);
        assert_eq!(client.stats.calls.load(Ordering::Relaxed), 0);
        assert_eq!(client.stats.watches.load(Ordering::Relaxed), 0);
        assert_eq!(owner.stats.calls.load(Ordering::Relaxed), 0);
        assert_eq!(owner.stats.watches.load(Ordering::Relaxed), 0);
        for endpoint in [&caller, &server] {
            assert_eq!(endpoint.active_calls(), 0);
            assert_eq!(endpoint.active_watches(), 0);
            assert_eq!(endpoint.stats.buffered.load(Ordering::Relaxed), 0);
        }
        assert!(first.next().await.is_none());
        assert!(second.next().await.is_none());
        assert!(third.next().await.is_none());
        assert!(caller.close().await);
        tokio::time::timeout(Duration::from_secs(3), async {
            requests.await.unwrap();
            responses.await.unwrap();
        })
        .await
        .unwrap();
        owner.close().await.unwrap();
    }
}
