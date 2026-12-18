use crate::{service::Owner, stats::Stats, transport::Transport};
use connectrpc::{ConnectError, client::ClientConfig};
use futures::{StreamExt, stream::BoxStream};
use rust_runtime::CancellationToken;
use std::{
    sync::{Arc, Mutex, Weak, atomic::Ordering},
    time::Duration,
};
use tracing::Instrument;
#[derive(Clone)]
pub(crate) enum Backend {
    Direct(Arc<Owner>),
    Rpc(Arc<RpcBackend>),
}
/// Generated services share the same transport/config, keeping IPC and authenticated routing consistent.
#[derive(Clone)]
pub(crate) struct RpcBackend {
    config: ClientConfig,
    pub(crate) transport: Transport,
}
impl RpcBackend {
    fn new(transport: Transport, config: ClientConfig) -> Self {
        Self { config, transport }
    }
}
impl RpcBackend {
    pub(crate) fn config(&self) -> &ClientConfig {
        &self.config
    }
    pub(crate) fn config_mut(&mut self) -> &mut ClientConfig {
        &mut self.config
    }
}
#[derive(Clone)]
pub struct Client {
    pub(crate) backend: Backend,
    pub(crate) stop: CancellationToken,
    pub stats: Arc<Stats>,
    streams: Arc<Mutex<Vec<Weak<dyn WatchCleanup>>>>,
    sessions: Arc<Mutex<http::Extensions>>,
    children: tokio::sync::watch::Sender<()>,
    endpoint: Option<Arc<crate::port::Endpoint>>,
}
impl Client {
    /// Create an independently cancellable client on the same connection.
    pub fn independent(&self) -> Self {
        let mut client = Self::new(self.backend.clone());
        client.endpoint = self.endpoint.clone();
        client
    }

    /// Generated domain clients share transport and configuration with this client.
    pub fn connection(&self) -> Option<(Transport, ClientConfig)> {
        match &self.backend {
            Backend::Rpc(rpc) => Some((rpc.transport.clone(), rpc.config.clone())),
            Backend::Direct(_) => None,
        }
    }

    pub(crate) fn default_headers(&self) -> Option<&http::HeaderMap> {
        match &self.backend {
            Backend::Rpc(rpc) => Some(rpc.config.default_headers()),
            Backend::Direct(_) => None,
        }
    }

    /// Sessions borrowing this client must close with it and must not resubscribe to retired connections.
    pub fn lifetime(&self) -> CancellationToken {
        self.stop.clone()
    }

    /// Share typed state between sessions borrowing this client, never across routes.
    /// The initializer must not call back into this client.
    pub fn session_state<T>(&self, init: impl FnOnce() -> T) -> T
    where
        T: Clone + Send + Sync + 'static,
    {
        self.sessions
            .lock()
            .unwrap()
            .get_or_insert_with(init)
            .clone()
    }

    /// Keep this guard inside the session worker until it has observed client cancellation
    /// and drained its writes and subscriptions. Readers must not hold it.
    pub fn child_guard(&self) -> Result<impl Send + 'static + use<>, ConnectError> {
        let guard = self.children.subscribe();
        if self.stop.is_cancelled() {
            return Err(ConnectError::failed_precondition("client is closed"));
        }
        Ok(guard)
    }

    pub fn direct(owner: Arc<Owner>) -> Self {
        Self::new(Backend::Direct(owner))
    }
    fn new(backend: Backend) -> Self {
        Self {
            backend,
            stop: CancellationToken::new(),
            stats: Arc::new(Stats::default()),
            streams: Default::default(),
            sessions: Default::default(),
            children: tokio::sync::watch::channel(()).0,
            endpoint: None,
        }
    }
    pub fn port(endpoint: Arc<crate::port::Endpoint>) -> Self {
        let mut client = Self::new(Backend::Rpc(Arc::new(RpcBackend::new(
            Transport::Port(endpoint.clone()),
            config("http://weft.local").unwrap(),
        ))));
        client.endpoint = Some(endpoint);
        client
    }
    pub fn http(url: &str) -> Result<Self, ConnectError> {
        let config = config(url)?;
        #[cfg(not(target_arch = "wasm32"))]
        let transport = Transport::Http(Arc::new(connectrpc::client::HttpClient::plaintext()));
        #[cfg(target_arch = "wasm32")]
        let transport = Transport::Fetch;
        Ok(Self::new(Backend::Rpc(Arc::new(RpcBackend::new(
            transport, config,
        )))))
    }
    /// A manually paired LAN TLS peer; browser connections must validate certificates using the browser's trust store.
    pub fn peer(url: &str, trusted_cert_pem: &str, token: &str) -> Result<Self, ConnectError> {
        if !url.starts_with("https://") {
            return Err(ConnectError::invalid_argument("peer requires HTTPS"));
        }
        #[cfg(not(target_arch = "wasm32"))]
        let (transport, cfg) = {
            let (client, cfg) = crate::lan::client_config(url, trusted_cert_pem.as_bytes(), token)?;
            (Transport::Http(Arc::new(client)), cfg)
        };
        #[cfg(target_arch = "wasm32")]
        let (transport, cfg) = {
            if !trusted_cert_pem.is_empty() {
                return Err(ConnectError::invalid_argument(
                    "browser TLS trust must be configured in the browser",
                ));
            }
            if !(32..=512).contains(&token.len())
                || !token
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
            {
                return Err(ConnectError::invalid_argument(
                    "peer token must have 32..512 valid bytes",
                ));
            }
            let mut value = http::HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|_| ConnectError::invalid_argument("invalid peer token"))?;
            value.set_sensitive(true);
            (
                Transport::Fetch,
                config(url)?
                    .with_default_header(http::HeaderName::from_static("authorization"), value),
            )
        };
        Ok(Self::new(Backend::Rpc(Arc::new(RpcBackend::new(
            transport, cfg,
        )))))
    }
    /// Only for numeric loopback endpoints explicitly protected by SSH; HTTP is not an automatic fallback from HTTPS.
    pub fn authenticated_loopback(url: &str, token: &str) -> Result<Self, ConnectError> {
        let uri: http::Uri = url
            .parse()
            .map_err(|_| ConnectError::invalid_argument("invalid loopback URL"))?;
        let host = uri
            .host()
            .unwrap_or("")
            .trim_start_matches('[')
            .trim_end_matches(']');
        let loopback = host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback());
        if uri.scheme_str() != Some("http")
            || !loopback
            || uri.authority().is_some_and(|v| v.as_str().contains('@'))
            || uri.path() != "/"
            || uri.query().is_some()
        {
            return Err(ConnectError::invalid_argument(
                "SSH endpoint requires a numeric HTTP loopback origin",
            ));
        }
        if !(32..=512).contains(&token.len())
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-._~+/=".contains(&b))
        {
            return Err(ConnectError::invalid_argument("invalid pairing token"));
        }
        let mut value = http::HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| ConnectError::invalid_argument("invalid pairing token"))?;
        value.set_sensitive(true);
        let cfg =
            config(url)?.with_default_header(http::HeaderName::from_static("authorization"), value);
        #[cfg(not(target_arch = "wasm32"))]
        let transport = Transport::Http(Arc::new(connectrpc::client::HttpClient::plaintext()));
        #[cfg(target_arch = "wasm32")]
        let transport = Transport::Fetch;
        Ok(Self::new(Backend::Rpc(Arc::new(RpcBackend::new(
            transport, cfg,
        )))))
    }
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    pub fn unix(path: &str) -> Result<Self, ConnectError> {
        Self::unix_with_headers(path, Vec::new())
    }
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    pub fn unix_with_headers(
        path: &str,
        headers: Vec<(http::HeaderName, http::HeaderValue)>,
    ) -> Result<Self, ConnectError> {
        if path.is_empty() {
            return Err(ConnectError::invalid_argument("Unix socket path is empty"));
        }
        // Synchronous FFI calls may run outside Tokio; enter the same runtime as UniFFI when spawning the connection driver.
        let transport = rust_runtime::enter_runtime(|| {
            connectrpc::client::Http2Connection::lazy_unix(
                path,
                "http://weft.local".parse().unwrap(),
            )
            .shared(8)
        });
        let mut cfg = config("http://weft.local")?;
        for (name, value) in headers {
            cfg = cfg.with_default_header(name, value);
        }
        Ok(Self::new(Backend::Rpc(Arc::new(RpcBackend::new(
            Transport::Unix(transport),
            cfg,
        )))))
    }
    /// The local Owner resolves pairing credentials from persistent storage; Window/Renderer passes only the pairing identifier.
    pub async fn via_pair(
        &self,
        app: &str,
        workspace: &str,
        id: &str,
    ) -> Result<Self, ConnectError> {
        for part in [app, workspace, id] {
            if part.is_empty()
                || part.len() > 128
                || !part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            {
                return Err(ConnectError::invalid_argument("invalid pairing identity"));
            }
        }
        match &self.backend {
            Backend::Direct(owner) => owner.paired_client(app, workspace, id).await,
            Backend::Rpc(client) => {
                let value = http::HeaderValue::from_str(&format!("{app}/{workspace}/{id}"))
                    .map_err(|_| ConnectError::invalid_argument("invalid pairing identity"))?;
                let mut routed = client.clone();
                *Arc::make_mut(&mut routed).config_mut() = client
                    .config()
                    .clone()
                    .with_default_header(http::HeaderName::from_static("x-weft-pair"), value);
                let mut result = Self::new(Backend::Rpc(routed));
                result.endpoint = self.endpoint.clone();
                Ok(result)
            }
        }
    }
    pub fn via_remote(&self, url: &str) -> Result<Self, ConnectError> {
        config(url)?;
        match &self.backend {
            Backend::Direct(_) => Self::http(url),
            Backend::Rpc(client) => {
                let mut routed = client.clone();
                let value = http::HeaderValue::from_str(url)
                    .map_err(|_| ConnectError::invalid_argument("invalid remote URL"))?;
                *Arc::make_mut(&mut routed).config_mut() = client
                    .config()
                    .clone()
                    .with_default_header(http::HeaderName::from_static("x-weft-remote"), value);
                let mut client = Self::new(Backend::Rpc(routed));
                client.endpoint = self.endpoint.clone();
                Ok(client)
            }
        }
    }
    pub async fn run<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, ConnectError>>,
    ) -> Result<T, ConnectError> {
        if self.stop.is_cancelled() {
            return Err(ConnectError::failed_precondition("client is closed"));
        }
        let _guard = self.stats.call();
        tokio::select! { biased; _ = self.stop.cancelled() => Err(ConnectError::canceled("client closed")), result = future => result }
    }
    pub fn shared_watch<T: Send + 'static>(
        &self,
        future: impl std::future::Future<
            Output = Result<BoxStream<'static, Result<T, ConnectError>>, ConnectError>,
        > + Send
        + 'static,
    ) -> BoxStream<'static, Result<T, ConnectError>> {
        let client = self.clone();
        let guard = self.stats.watch();
        self.managed_watch(Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let result = tokio::select! { biased;
                _ = client.stop.cancelled() => return,
                result = future => result,
            };
            let mut inner = result?;
            loop {
                let item = tokio::select! { biased;
                    _ = client.stop.cancelled() => break,
                    item = inner.next() => item,
                };
                match item { Some(value) => yield value?, None => break }
            }
        }))
    }
    pub fn managed_watch<T: Send + 'static>(
        &self,
        inner: BoxStream<'static, Result<T, ConnectError>>,
    ) -> BoxStream<'static, Result<T, ConnectError>> {
        let state = Arc::new(Mutex::new(WatchState {
            inner: Some(inner),
            waker: None,
        }));
        let cleanup: Arc<dyn WatchCleanup> = state.clone();
        let mut streams = self.streams.lock().unwrap();
        // Serialize with close's registry swap; new readers after closure must not establish any RPC.
        if self.stop.is_cancelled() {
            return Box::pin(futures::stream::empty());
        }
        streams.retain(|s| s.strong_count() > 0);
        streams.push(Arc::downgrade(&cleanup));
        Box::pin(WatchHandle(state))
    }
    pub async fn close(&self) -> bool {
        let started = web_time::Instant::now();
        let backend = match &self.backend {
            Backend::Direct(_) => "direct",
            Backend::Rpc(rpc) => match &rpc.transport {
                Transport::Port(_) => "port",
                #[cfg(not(target_arch = "wasm32"))]
                Transport::Http(_) => "http",
                #[cfg(target_arch = "wasm32")]
                Transport::Fetch => "http",
                #[cfg(all(unix, not(target_arch = "wasm32")))]
                Transport::Unix(_) => "unix",
            },
        };
        async {
            self.stop.cancel();
            self.stats.closed.store(true, Ordering::Relaxed);
            let streams = std::mem::take(&mut *self.streams.lock().unwrap());
            for stream in streams.into_iter().filter_map(|v| v.upgrade()) {
                stream.close();
            }
            self.children.closed().await;
            let local_closed = crate::timeout(Duration::from_secs(2), async {
                while self.stats.calls.load(Ordering::Relaxed) != 0 {
                    crate::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .is_ok();
            let acknowledged = if !local_closed {
                false
            } else if let Some(endpoint) = &self.endpoint {
                endpoint.wait_idle().await
            } else {
                // HTTP/Unix provide no server cleanup acknowledgement. Direct cleanup is local.
                matches!(self.backend, Backend::Direct(_))
            };
            // Port idle observes request cleanup acknowledgements; it does not close the endpoint.
            let ack_supported = self.endpoint.is_some();
            tracing::info!(
                name: "client.close.completed",
                event = "client.close.completed",
                backend,
                local_cleanup_completed = local_closed,
                ack_supported,
                remote_acknowledged = ack_supported && acknowledged,
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                calls = self.stats.calls.load(Ordering::Relaxed),
                watches = self.stats.watches.load(Ordering::Relaxed),
                "client close completed"
            );
            acknowledged
        }
        .instrument(tracing::debug_span!("client.close", backend))
        .await
    }
}
fn config(url: &str) -> Result<ClientConfig, ConnectError> {
    let uri: http::Uri = url
        .parse()
        .map_err(|_| ConnectError::invalid_argument("invalid base URL"))?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.authority().is_none()
        || uri.query().is_some()
    {
        return Err(ConnectError::invalid_argument(
            "base URL must be HTTP(S) without a query",
        ));
    }
    Ok(ClientConfig::new(uri)
        .with_protocol(connectrpc::Protocol::Connect)
        .proto()
        .with_default_max_message_size(70_000))
}

struct WatchState<T> {
    inner: Option<BoxStream<'static, Result<T, ConnectError>>>,
    waker: Option<std::task::Waker>,
}
struct WatchHandle<T>(Arc<Mutex<WatchState<T>>>);
impl<T: Send + 'static> futures::Stream for WatchHandle<T> {
    type Item = Result<T, ConnectError>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut state = self.0.lock().unwrap();
        state.waker = Some(cx.waker().clone());
        let result = match state.inner.as_mut() {
            Some(inner) => inner.as_mut().poll_next(cx),
            None => return std::task::Poll::Ready(None),
        };
        if matches!(result, std::task::Poll::Ready(None | Some(Err(_)))) {
            state.inner.take();
        }
        result
    }
}
impl<T> Drop for WatchHandle<T> {
    fn drop(&mut self) {
        self.0.lock().unwrap().inner.take();
    }
}

trait WatchCleanup: Send + Sync {
    fn close(&self);
}
impl<T: Send + 'static> WatchCleanup for Mutex<WatchState<T>> {
    fn close(&self) {
        let mut state = self.lock().unwrap();
        state.inner.take();
        if let Some(waker) = state.waker.take() {
            waker.wake();
        }
    }
}
