use crate::{
    BlockObservation, CacheError, CacheResult, CancellationToken, Manifest, ReadPeer,
    lifetime::lock,
    observation::{micros, timed},
};
use bytes::Bytes;
use connectrpc::client::{ClientBody, ClientConfig, ClientTransport};
use futures::future::BoxFuture;
use http::{HeaderMap, Request, Response, StatusCode, Uri, header};
use http_body::{Body as HttpBody, Frame, SizeHint};
use http_body_util::{BodyExt, Empty};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{Arc, Mutex as StdMutex, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, OnceCell};
use weft_core::{
    ConnectError, ErrorCode,
    file_reads::{MAX_TICKET_MESSAGE, ReadTicket},
    files::{
        CHUNK_SIZE, FileClient, FileError, FileRemote, MAX_MANIFEST_PAGE_CHUNKS, MAX_MESSAGE_SIZE,
    },
    transport::{Body as TransportBody, Transport},
};

const MAX_CACHED_MANIFEST_PAGES: usize = 16;

type PageHashes = Arc<Vec<[u8; 32]>>;
type PageCell = OnceCell<PageHashes>;

struct PageEntry {
    hashes: PageHashes,
    touched: u64,
}

#[derive(Default)]
struct PageCache {
    clock: u64,
    pages: HashMap<u64, PageEntry>,
    in_flight: HashMap<u64, Weak<PageCell>>,
}

impl PageCache {
    fn get(&mut self, start_page: u64) -> Option<PageHashes> {
        let entry = self.pages.get_mut(&start_page)?;
        self.clock = self.clock.saturating_add(1);
        entry.touched = self.clock;
        Some(entry.hashes.clone())
    }

    fn coalesce(&mut self, start_page: u64) -> Arc<PageCell> {
        self.in_flight.retain(|_, weak| weak.strong_count() > 0);
        if let Some(cell) = self.in_flight.get(&start_page).and_then(Weak::upgrade) {
            return cell;
        }
        let cell = Arc::new(OnceCell::new());
        self.in_flight.insert(start_page, Arc::downgrade(&cell));
        cell
    }

    fn insert(&mut self, start_page: u64, hashes: PageHashes) {
        self.in_flight.remove(&start_page);
        self.clock = self.clock.saturating_add(1);
        if !self.pages.contains_key(&start_page)
            && self.pages.len() >= MAX_CACHED_MANIFEST_PAGES
            && let Some(evict) = self
                .pages
                .iter()
                .min_by_key(|(_, entry)| entry.touched)
                .map(|(&page, _)| page)
        {
            self.pages.remove(&evict);
        }
        self.pages.insert(
            start_page,
            PageEntry {
                hashes,
                touched: self.clock,
            },
        );
    }
}

/// Reuses the pairing's transport, TLS trust and authentication. No second HTTP client or routes.
pub(crate) struct Remote {
    manifest: Manifest,
    peer: ReadPeer,
    epoch: u64,
    transport: Transport,
    config: ClientConfig,
    ttl: u32,
    ticket: Mutex<Option<ReadTicket>>,
    manifest_verified: OnceCell<()>,
    pages: StdMutex<PageCache>,
}

#[derive(Default)]
struct RpcObservation {
    send_timed_out: bool,
    http_status: Option<StatusCode>,
    connect_error_response: bool,
    body_transport_error: bool,
    body_timed_out: bool,
    body_bytes: usize,
}

#[derive(Clone)]
struct ObservedTransport {
    inner: Transport,
    observation: Arc<StdMutex<RpcObservation>>,
}

struct ObservedBody {
    inner: TransportBody,
    observation: Arc<StdMutex<RpcObservation>>,
}

impl HttpBody for ObservedBody {
    type Data = Bytes;
    type Error = ConnectError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match Pin::new(&mut self.inner).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let mut state = lock(&self.observation);
                    state.body_bytes = state.body_bytes.saturating_add(data.len());
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                let timed_out =
                    error.code == ErrorCode::DeadlineExceeded || is_timeout_error(&error);
                {
                    let mut state = lock(&self.observation);
                    state.body_transport_error = true;
                    state.body_timed_out |= timed_out;
                }
                Poll::Ready(Some(Err(error)))
            }
            other => other,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl ClientTransport for ObservedTransport {
    type ResponseBody = ObservedBody;
    type Error = ConnectError;

    fn send(
        &self,
        request: Request<ClientBody>,
    ) -> BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>> {
        let inner = self.inner.clone();
        let observation = self.observation.clone();
        Box::pin(async move {
            match inner.send(request).await {
                Ok(response) => {
                    {
                        let mut state = lock(&observation);
                        state.http_status = Some(response.status());
                        state.connect_error_response =
                            is_connect_error_content_type(response.headers());
                    }
                    Ok(response.map(|body| ObservedBody {
                        inner: body,
                        observation,
                    }))
                }
                Err(error) => {
                    if error.code == ErrorCode::DeadlineExceeded || is_timeout_error(&error) {
                        lock(&observation).send_timed_out = true;
                        if error.code != ErrorCode::DeadlineExceeded {
                            return Err(ConnectError::deadline_exceeded(
                                "remote file RPC timed out",
                            )
                            .with_source(error));
                        }
                    }
                    Err(error)
                }
            }
        })
    }
}

fn is_connect_error_content_type(headers: &HeaderMap) -> bool {
    let Some(value) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let media_type = value.split(';').next().unwrap_or("").trim();
    media_type.eq_ignore_ascii_case("application/json")
        || media_type.eq_ignore_ascii_case("application/grpc")
        || media_type
            .to_ascii_lowercase()
            .starts_with("application/grpc+")
        || media_type
            .to_ascii_lowercase()
            .starts_with("application/connect+")
}

fn is_timeout_error(mut current: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if let Some(io) = current.downcast_ref::<std::io::Error>()
            && io.kind() == std::io::ErrorKind::TimedOut
        {
            return true;
        }
        if current.is::<tokio::time::error::Elapsed>() {
            return true;
        }
        let Some(next) = current.source() else {
            return false;
        };
        current = next;
    }
}

fn map_range_transport_error(error: ConnectError, timeout_message: &'static str) -> CacheError {
    if error.code != ErrorCode::DeadlineExceeded && is_timeout_error(&error) {
        return FileError::Remote(
            ConnectError::deadline_exceeded(timeout_message).with_source(error),
        )
        .into();
    }
    FileError::from(error).into()
}

fn classify_rpc_error(
    error: FileError,
    observation: &StdMutex<RpcObservation>,
    max_body_bytes: usize,
) -> CacheError {
    let obs = lock(observation);
    if let FileError::Remote(remote) = &error {
        if obs.body_transport_error {
            let normalized = if obs.body_timed_out || remote.code == ErrorCode::DeadlineExceeded {
                ConnectError::deadline_exceeded("remote file RPC body timed out")
            } else {
                ConnectError::unavailable("remote file RPC body interrupted")
            };
            return FileError::Remote(normalized).into();
        }
        if remote.code == ErrorCode::ResourceExhausted
            && (obs.http_status.is_some_and(|status| status.is_success())
                || obs.body_bytes > max_body_bytes)
        {
            return CacheError::Integrity("oversized remote file RPC response");
        }
        if !obs.connect_error_response
            && let Some(status) = obs.http_status
        {
            if status == StatusCode::INTERNAL_SERVER_ERROR && remote.code == ErrorCode::Unknown {
                return CacheError::Http(status.as_u16());
            }
            if matches!(
                status,
                StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT
            ) {
                return CacheError::Http(status.as_u16());
            }
        }
        if (obs.send_timed_out || is_timeout_error(remote))
            && remote.code != ErrorCode::DeadlineExceeded
        {
            return FileError::Remote(ConnectError::deadline_exceeded("remote file RPC timed out"))
                .into();
        }
    }
    CacheError::from(error)
}

impl Remote {
    pub fn new(manifest: Manifest, peer: ReadPeer, ttl: u32) -> CacheResult<Arc<Self>> {
        manifest.validate()?;
        if !(1..=300).contains(&ttl) {
            return Err(CacheError::Invalid("ticket TTL must be 1..=300 seconds"));
        }
        let (transport, config) = peer
            .client()
            .connection()
            .ok_or(CacheError::Invalid("remote HTTP or Unix client required"))?;
        let supported_transport = match &transport {
            Transport::Http(_) => true,
            #[cfg(unix)]
            Transport::Unix(_) => true,
            _ => false,
        };
        let authority_non_empty = config
            .base_uri()
            .authority()
            .is_some_and(|authority| !authority.as_str().is_empty());
        if !supported_transport
            || !matches!(config.base_uri().scheme_str(), Some("http" | "https"))
            || !authority_non_empty
        {
            return Err(CacheError::Invalid("remote HTTP or Unix origin required"));
        }
        #[cfg(unix)]
        if matches!(transport, Transport::Unix(_)) {
            let headers = config.default_headers();
            if headers.contains_key("x-weft-pair") || headers.contains_key("x-weft-remote") {
                return Err(CacheError::Invalid(
                    "Unix file cache reads must target the local daemon directly",
                ));
            }
        }
        Ok(Arc::new(Self {
            epoch: peer.file_epoch(&manifest.hash),
            manifest,
            peer,
            transport,
            config,
            ttl,
            ticket: Mutex::new(None),
            manifest_verified: OnceCell::new(),
            pages: StdMutex::new(PageCache::default()),
        }))
    }

    fn observed_rpc(&self) -> (FileClient<ObservedTransport>, Arc<StdMutex<RpcObservation>>) {
        let observation = Arc::new(StdMutex::new(RpcObservation::default()));
        let transport = ObservedTransport {
            inner: self.transport.clone(),
            observation: observation.clone(),
        };
        (FileClient::new(transport, self.config.clone()), observation)
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn cache_allowed(&self) -> CacheResult<bool> {
        Ok(self.peer.cache_allowed(&self.manifest.hash, self.epoch)?)
    }

    pub async fn read(
        &self,
        index: u64,
        stop: &CancellationToken,
        block: &mut BlockObservation,
    ) -> CacheResult<(Vec<u8>, [u8; 32])> {
        let lifetime = self.peer.client().lifetime();
        // Every request includes manifest-page and body work in one fixed deadline. Expiry alone
        // permits one same-hash renewal; no redirect, alternate origin, or new Item lookup occurs.
        let result = tokio::select! {
            biased;
            _ = lifetime.cancelled() => Err(CacheError::Closed),
            result = tokio::time::timeout(Duration::from_secs(30), self.fetch(index, block)) => {
                result.map_err(|_| CacheError::Source(Arc::new(FileError::Remote(
                    ConnectError::deadline_exceeded("cache read deadline")))))?
            },
            _ = stop.cancelled() => Err(CacheError::Cancelled),
        };
        let bytes = result.inspect_err(|error| {
            if error.remote_file_denied() {
                self.peer.deny(&self.manifest.hash, self.epoch);
            }
        })?;
        self.peer.authorize(&self.manifest.hash, self.epoch)?;
        Ok(bytes)
    }

    async fn ticket(&self, expired: Option<&str>, sent: &mut u8) -> CacheResult<ReadTicket> {
        let mut saved = self.ticket.lock().await;
        if let Some(ticket) = saved.as_ref()
            && expired != Some(ticket.path.as_str())
        {
            return Ok(ticket.clone());
        }
        let (rpc, observation) = self.observed_rpc();
        *sent += 1;
        let ticket = rpc
            .open_read(&self.manifest.hash, self.ttl)
            .await
            .map_err(|error| classify_rpc_error(error, &observation, MAX_TICKET_MESSAGE))?;
        if ticket.hash != self.manifest.hash
            || ticket.size != self.manifest.size
            || ticket.etag != format!("\"{}\"", self.manifest.hash)
        {
            return Err(CacheError::Integrity(
                "renewed ticket changed pinned identity",
            ));
        }
        *saved = Some(ticket.clone());
        Ok(ticket)
    }

    async fn verify_manifest(&self, sent: &mut bool) -> CacheResult<()> {
        self.manifest_verified
            .get_or_try_init(|| async {
                let (rpc, observation) = self.observed_rpc();
                *sent = true;
                let summary = rpc
                    .manifest(&self.manifest.hash)
                    .await
                    .map_err(|error| classify_rpc_error(error, &observation, MAX_MESSAGE_SIZE))?;
                if summary != self.manifest {
                    return Err(CacheError::Integrity("remote hash/size changed"));
                }
                Ok(())
            })
            .await
            .copied()
    }

    async fn chunk_digest(&self, index: u64, sent: &mut bool) -> CacheResult<[u8; 32]> {
        let start_page = index / MAX_MANIFEST_PAGE_CHUNKS as u64 * MAX_MANIFEST_PAGE_CHUNKS as u64;
        let cached = {
            let mut cache = lock(&self.pages);
            if let Some(hashes) = cache.get(start_page) {
                Ok(hashes)
            } else {
                Err(cache.coalesce(start_page))
            }
        };
        let hashes = match cached {
            Ok(hashes) => hashes,
            Err(cell) => cell
                .get_or_try_init(|| async {
                    let (rpc, observation) = self.observed_rpc();
                    *sent = true;
                    let page = rpc
                        .manifest_page(&self.manifest.hash, start_page)
                        .await
                        .map_err(|error| {
                            classify_rpc_error(error, &observation, MAX_MESSAGE_SIZE)
                        })?;
                    page.validate(&self.manifest, start_page)?;
                    let hashes = Arc::new(page.chunk_hashes);
                    lock(&self.pages).insert(start_page, hashes.clone());
                    Ok::<_, CacheError>(hashes)
                })
                .await?
                .clone(),
        };
        let offset = usize::try_from(index - start_page)
            .map_err(|_| CacheError::Integrity("manifest page offset"))?;
        hashes
            .get(offset)
            .copied()
            .ok_or(CacheError::Integrity("manifest page chunk missing"))
    }

    async fn fetch(
        &self,
        index: u64,
        block: &mut BlockObservation,
    ) -> CacheResult<(Vec<u8>, [u8; 32])> {
        let len = self.manifest.chunk_len(index)?;
        block.phase = Some("identity");
        timed(&mut block.identity_us, self.peer.verify()).await?;
        block.phase = Some("manifest");
        timed(
            &mut block.manifest_us,
            self.verify_manifest(&mut block.manifest_rpc),
        )
        .await?;
        // Both requests depend on the authenticated, pinned summary. Overlap
        // their independent round trips, never issuing GET until both validate.
        block.phase = Some("page_ticket");
        let (digest, mut ticket) = futures::try_join!(
            async {
                timed(
                    &mut block.page_us,
                    self.chunk_digest(index, &mut block.page_rpc),
                )
                .await
                .map_err(|error| ("page", error))
            },
            async {
                timed(
                    &mut block.ticket_us,
                    self.ticket(None, &mut block.ticket_rpcs),
                )
                .await
                .map_err(|error| ("ticket", error))
            },
        )
        .map_err(|(phase, error)| {
            block.phase = Some(phase);
            error
        })?;
        let start = index
            .checked_mul(CHUNK_SIZE as u64)
            .ok_or(CacheError::Invalid("chunk offset"))?;
        let end = start + len as u64 - 1;
        for attempt in 0..2 {
            block.phase = Some("range_headers");
            let base = self.config.base_uri();
            let uri = Uri::builder()
                .scheme(
                    base.scheme()
                        .cloned()
                        .ok_or(CacheError::Invalid("origin scheme"))?,
                )
                .authority(
                    base.authority()
                        .cloned()
                        .ok_or(CacheError::Invalid("origin authority"))?,
                )
                .path_and_query(ticket.path.as_str())
                .build()
                .map_err(|_| CacheError::Invalid("ticket path"))?;
            let mut request = Request::get(uri)
                .body(
                    Empty::<Bytes>::new()
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .map_err(|_| CacheError::Invalid("HTTP request"))?;
            *request.headers_mut() = self.config.default_headers().clone();
            request.headers_mut().insert(
                header::RANGE,
                format!("bytes={start}-{end}")
                    .parse()
                    .map_err(|_| CacheError::Worker)?,
            );
            request.headers_mut().insert(
                header::IF_MATCH,
                ticket
                    .etag
                    .parse()
                    .map_err(|_| CacheError::Integrity("ticket ETag"))?,
            );
            request.headers_mut().insert(
                header::ACCEPT_ENCODING,
                http::HeaderValue::from_static("identity"),
            );
            let sent = Instant::now();
            let response = timed(&mut block.headers_us, self.transport.send(request))
                .await
                .map_err(|error| {
                    map_range_transport_error(error, "remote range request timed out")
                })?;
            block.status = Some(response.status().as_u16());
            if matches!(
                response.status(),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
            ) && attempt == 0
            {
                // Release the failed response body before renewing under the same control plane.
                drop(response);
                block.expiry_status = block.status.take();
                block.phase = Some("ticket_renewal");
                ticket = timed(
                    &mut block.renewal_us,
                    self.ticket(Some(&ticket.path), &mut block.ticket_rpcs),
                )
                .await?;
                continue;
            }
            if response.status() != StatusCode::PARTIAL_CONTENT {
                return Err(CacheError::Http(response.status().as_u16()));
            }
            {
                // End the response borrow before awaiting its Send, non-Sync body.
                let expected_range = format!("bytes {start}-{end}/{}", self.manifest.size);
                let value = |name| response.headers().get(name).and_then(|v| v.to_str().ok());
                if value(header::ETAG) != Some(ticket.etag.as_str())
                    || value(header::CONTENT_RANGE) != Some(expected_range.as_str())
                    || value(header::CONTENT_LENGTH).and_then(|v| v.parse::<usize>().ok())
                        != Some(len)
                    || value(header::CONTENT_ENCODING).is_some_and(|v| v != "identity")
                {
                    return Err(CacheError::Integrity("HTTP Range identity or bounds"));
                }
            }
            block.phase = Some("range_body");
            let body_started = Instant::now();
            let mut body = response.into_body();
            let mut bytes = Vec::with_capacity(len);
            while let Some(frame) = body.frame().await {
                let frame = frame.map_err(|error| {
                    map_range_transport_error(error, "remote range body timed out")
                })?;
                if let Ok(data) = frame.into_data() {
                    if !data.is_empty() && block.first_byte_us.is_none() {
                        block.first_byte_us = Some(micros(sent.elapsed()));
                    }
                    block.received_bytes = block.received_bytes.saturating_add(data.len() as u64);
                    if data.len() > len - bytes.len() {
                        return Err(CacheError::Integrity("oversized HTTP chunk"));
                    }
                    bytes.extend_from_slice(&data);
                }
            }
            block.body_us = Some(micros(body_started.elapsed()));
            if bytes.len() != len {
                return Err(CacheError::Integrity("short HTTP chunk"));
            }
            block.phase = Some("verify");
            let verify_started = Instant::now();
            let valid = blake3::hash(&bytes).as_bytes() == &digest;
            block.verify_us = Some(micros(verify_started.elapsed()));
            if !valid {
                return Err(CacheError::Integrity("WEFTFL02 chunk hash"));
            }
            return Ok((bytes, digest));
        }
        Err(CacheError::Worker)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_error_classification_distinguishes_transport_proxy_and_oversized_faults() {
        // Mid-stream body disconnect (classified as Internal by Connect before deadline)
        // becomes transient Unavailable, while genuine server Internal stays retained.
        let body_drop = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::OK),
            body_transport_error: true,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::internal("body read failed")),
            &body_drop,
            MAX_MESSAGE_SIZE,
        );
        assert!(mapped.remote_unavailable());
        assert!(!mapped.remote_timed_out());
        assert!(!mapped.retained());

        let body_timeout = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::OK),
            body_transport_error: true,
            body_timed_out: true,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::internal("body read failed")),
            &body_timeout,
            MAX_MESSAGE_SIZE,
        );
        assert!(mapped.remote_unavailable());
        assert!(mapped.remote_timed_out());
        assert!(!mapped.retained());

        let server_internal = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            connect_error_response: true,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::internal("file storage failed")),
            &server_internal,
            MAX_MESSAGE_SIZE,
        );
        assert!(!mapped.remote_unavailable());
        assert!(mapped.retained());

        // Plain proxy HTTP 500 becomes Http(500); Connect JSON Unknown stays retained.
        let proxy_500 = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            connect_error_response: false,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::unknown("HTTP error 500")),
            &proxy_500,
            MAX_MESSAGE_SIZE,
        );
        assert!(matches!(mapped, CacheError::Http(500)));
        assert!(mapped.remote_unavailable());
        assert!(!mapped.remote_timed_out());
        assert!(!mapped.retained());

        let connect_unknown = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::INTERNAL_SERVER_ERROR),
            connect_error_response: true,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::unknown("server bug")),
            &connect_unknown,
            MAX_MESSAGE_SIZE,
        );
        assert!(!mapped.remote_unavailable());
        assert!(mapped.retained());

        // Plain proxy HTTP 504 preserves timeout semantics (remote_timed_out == true).
        let proxy_504 = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::GATEWAY_TIMEOUT),
            connect_error_response: false,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::unavailable("HTTP error 504")),
            &proxy_504,
            MAX_MESSAGE_SIZE,
        );
        assert!(matches!(mapped, CacheError::Http(504)));
        assert!(mapped.remote_unavailable());
        assert!(mapped.remote_timed_out());
        assert!(!mapped.retained());

        // Oversized HTTP 200 reply becomes retained Integrity; HTTP 429 peer refusal stays transient.
        let oversized_200 = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::OK),
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::resource_exhausted("message exceeds limit")),
            &oversized_200,
            MAX_MESSAGE_SIZE,
        );
        assert!(matches!(mapped, CacheError::Integrity(_)));
        assert!(!mapped.remote_unavailable());
        assert!(mapped.retained());

        let peer_429 = StdMutex::new(RpcObservation {
            http_status: Some(StatusCode::TOO_MANY_REQUESTS),
            connect_error_response: true,
            body_bytes: 64,
            ..Default::default()
        });
        let mapped = classify_rpc_error(
            FileError::Remote(ConnectError::resource_exhausted("file RPC capacity")),
            &peer_429,
            MAX_MESSAGE_SIZE,
        );
        assert!(mapped.remote_unavailable());
        assert!(!mapped.retained());
    }

    #[tokio::test]
    async fn transport_establishment_timeout_maps_to_deadline_exceeded() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept TCP without speaking TLS so establishment_timeout fires before any 30s deadline.
        let stall = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            futures::future::pending::<()>().await;
        });

        let rcgen::CertifiedKey { cert, .. } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
        let mut roots = tokio_rustls::rustls::RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let tls = tokio_rustls::rustls::ClientConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        let http = connectrpc::client::HttpClient::builder()
            .establishment_timeout(Duration::from_millis(50))
            .with_tls(Arc::new(tls));
        let transport = Transport::Http(Arc::new(http));
        let config = ClientConfig::new(format!("https://{addr}/").parse().unwrap());

        // Exercise ObservedTransport + FileClient RPC path.
        let observation = Arc::new(StdMutex::new(RpcObservation::default()));
        let rpc = FileClient::new(
            ObservedTransport {
                inner: transport.clone(),
                observation: observation.clone(),
            },
            config,
        );
        let hash = "a".repeat(64);
        let rpc_err = rpc
            .manifest(&hash)
            .await
            .map_err(|error| classify_rpc_error(error, &observation, MAX_MESSAGE_SIZE))
            .unwrap_err();
        assert!(rpc_err.remote_unavailable(), "{rpc_err:?}");
        assert!(rpc_err.remote_timed_out(), "{rpc_err:?}");
        assert!(!rpc_err.retained(), "{rpc_err:?}");

        // Exercise Range GET transport error normalization too.
        let timed_out = ConnectError::unavailable_from_transport(
            "HTTPS request failed",
            std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timed out"),
        );
        let range_err = map_range_transport_error(timed_out, "remote range request timed out");
        assert!(range_err.remote_unavailable(), "{range_err:?}");
        assert!(range_err.remote_timed_out(), "{range_err:?}");
        assert!(!range_err.retained(), "{range_err:?}");

        stall.abort();
    }

    #[test]
    fn manifest_page_cache_coalesces_and_evicts_lru_at_cap() {
        let mut cache = PageCache::default();
        let a = cache.coalesce(0);
        let b = cache.coalesce(0);
        assert!(Arc::ptr_eq(&a, &b));

        for page in 0..MAX_CACHED_MANIFEST_PAGES as u64 {
            let start = page * MAX_MANIFEST_PAGE_CHUNKS as u64;
            cache.insert(start, Arc::new(vec![[page as u8; 32]]));
        }
        assert_eq!(cache.pages.len(), MAX_CACHED_MANIFEST_PAGES);
        // Touch page 0 so page 1 becomes the least recently used entry.
        assert_eq!(cache.get(0).unwrap()[0], [0; 32]);
        let next_start = (MAX_CACHED_MANIFEST_PAGES as u64) * MAX_MANIFEST_PAGE_CHUNKS as u64;
        cache.insert(next_start, Arc::new(vec![[0xee; 32]]));
        assert_eq!(cache.pages.len(), MAX_CACHED_MANIFEST_PAGES);
        assert!(
            cache.get(0).is_some(),
            "recently touched page 0 stays cached"
        );
        assert!(
            cache.get(MAX_MANIFEST_PAGE_CHUNKS as u64).is_none(),
            "least recently used page 1 was evicted"
        );
        assert_eq!(cache.get(next_start).unwrap()[0], [0xee; 32]);
    }
}
