use crate::{proto::weft::v1::*, service::Owner, stats::Stats, transport::Transport};
use connectrpc::{
    ConnectError,
    client::{CallOptions, ClientConfig},
};
use futures::{StreamExt, stream::BoxStream};
use std::{
    sync::{Arc, Mutex, Weak, atomic::Ordering},
    time::Duration,
};
use tracing::Instrument;
use uniffi_core::async_runtime::CancellationToken;
#[derive(Clone)]
pub(crate) enum Backend {
    Direct(Arc<Owner>),
    Rpc(RpcBackend),
}
/// Generated services share the same transport/config, keeping IPC and authenticated routing consistent.
#[derive(Clone)]
pub(crate) struct RpcBackend {
    counter: CounterServiceClient<Transport>,
    pub(crate) transport: Transport,
}
impl RpcBackend {
    fn new(transport: Transport, config: ClientConfig) -> Self {
        Self {
            counter: CounterServiceClient::new(transport.clone(), config),
            transport,
        }
    }
    pub(crate) fn documents(
        &self,
    ) -> crate::proto::weft::documents::v1::DocumentServiceClient<Transport> {
        crate::proto::weft::documents::v1::DocumentServiceClient::new(
            self.transport.clone(),
            self.config()
                .clone()
                .with_default_max_message_size(crate::documents::MAX_DOCUMENT_MESSAGE)
                .with_default_element_memory_limit(crate::documents::MAX_DOCUMENT_MEMORY),
        )
    }
    pub(crate) fn jobs(&self) -> crate::proto::weft::jobs::v1::JobServiceClient<Transport> {
        crate::proto::weft::jobs::v1::JobServiceClient::new(
            self.transport.clone(),
            self.config().clone(),
        )
    }
}
impl std::ops::Deref for RpcBackend {
    type Target = CounterServiceClient<Transport>;
    fn deref(&self) -> &Self::Target {
        &self.counter
    }
}
impl std::ops::DerefMut for RpcBackend {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.counter
    }
}
#[derive(Clone)]
pub struct Client {
    pub(crate) backend: Backend,
    pub(crate) stop: CancellationToken,
    pub stats: Arc<Stats>,
    streams: Arc<Mutex<Vec<Weak<dyn WatchCleanup>>>>,
    endpoint: Option<Arc<crate::port::Endpoint>>,
    pub(crate) shared_watches: Option<(String, Arc<crate::proxy_watch::ProxyWatches>)>,
}
impl Client {
    /// Sessions borrowing this client must close with it and must not resubscribe to retired connections.
    pub fn lifetime(&self) -> CancellationToken {
        self.stop.clone()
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
            endpoint: None,
            shared_watches: None,
        }
    }
    pub fn port(endpoint: Arc<crate::port::Endpoint>) -> Self {
        let mut client = Self::new(Backend::Rpc(RpcBackend::new(
            Transport::Port(endpoint.clone()),
            config("http://weft.local").unwrap(),
        )));
        client.endpoint = Some(endpoint);
        client
    }
    pub fn http(url: &str) -> Result<Self, ConnectError> {
        let config = config(url)?;
        #[cfg(not(target_arch = "wasm32"))]
        let transport = Transport::Http(connectrpc::client::HttpClient::plaintext());
        #[cfg(target_arch = "wasm32")]
        let transport = Transport::Fetch;
        Ok(Self::new(Backend::Rpc(RpcBackend::new(transport, config))))
    }
    /// A manually paired LAN TLS peer; browser connections must validate certificates using the browser's trust store.
    pub fn peer(url: &str, trusted_cert_pem: &str, token: &str) -> Result<Self, ConnectError> {
        if !url.starts_with("https://") {
            return Err(ConnectError::invalid_argument("peer requires HTTPS"));
        }
        #[cfg(not(target_arch = "wasm32"))]
        let (transport, cfg) = {
            let (client, cfg) = crate::lan::client_config(url, trusted_cert_pem.as_bytes(), token)?;
            (Transport::Http(client), cfg)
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
        Ok(Self::new(Backend::Rpc(RpcBackend::new(transport, cfg))))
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
        let transport = Transport::Http(connectrpc::client::HttpClient::plaintext());
        #[cfg(target_arch = "wasm32")]
        let transport = Transport::Fetch;
        Ok(Self::new(Backend::Rpc(RpcBackend::new(transport, cfg))))
    }
    #[cfg(all(unix, not(target_arch = "wasm32")))]
    pub fn unix(path: &str) -> Result<Self, ConnectError> {
        use futures::FutureExt;
        if path.is_empty() {
            return Err(ConnectError::invalid_argument("Unix socket path is empty"));
        }
        // Synchronous FFI calls may run outside Tokio; enter the same runtime as UniFFI when spawning the connection driver.
        let transport = uniffi_core::deps::async_compat::Compat::new(async {
            connectrpc::client::Http2Connection::lazy_unix(
                path,
                "http://weft.local".parse().unwrap(),
            )
            .shared(8)
        })
        .now_or_never()
        .expect("connection driver submission is synchronous");
        Ok(Self::new(Backend::Rpc(RpcBackend::new(
            Transport::Unix(transport),
            config("http://weft.local")?,
        ))))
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
                *routed.config_mut() = client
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
            Backend::Direct(owner) => {
                let mut client = Self::http(url)?;
                client.shared_watches = Some((url.to_owned(), owner.proxy_watches.clone()));
                Ok(client)
            }
            Backend::Rpc(client) => {
                let mut routed = client.clone();
                let value = http::HeaderValue::from_str(url)
                    .map_err(|_| ConnectError::invalid_argument("invalid remote URL"))?;
                *routed.config_mut() = client
                    .config()
                    .clone()
                    .with_default_header(http::HeaderName::from_static("x-weft-remote"), value);
                let mut client = Self::new(Backend::Rpc(routed));
                client.endpoint = self.endpoint.clone();
                Ok(client)
            }
        }
    }
    pub(crate) async fn run<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, ConnectError>>,
    ) -> Result<T, ConnectError> {
        if self.stop.is_cancelled() {
            return Err(ConnectError::failed_precondition("client is closed"));
        }
        let _guard = self.stats.call();
        tokio::select! { biased; _ = self.stop.cancelled() => Err(ConnectError::canceled("client closed")), result = future => result }
    }
    pub async fn query(
        &self,
        delay_ms: u32,
        deadline_ms: u32,
    ) -> Result<CounterSnapshot, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => {
                    if deadline_ms == 0 {
                        owner.query(delay_ms).await
                    } else {
                        crate::timeout(
                            Duration::from_millis(deadline_ms.into()),
                            owner.query(delay_ms),
                        )
                        .await?
                    }
                }
                Backend::Rpc(client) => Ok(client
                    .query_with_options(
                        QueryRequest {
                            delay_ms,
                            ..Default::default()
                        },
                        options(deadline_ms),
                    )
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn add(
        &self,
        command_id: String,
        delta: i64,
    ) -> Result<CounterSnapshot, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.add(command_id, delta).await,
                Backend::Rpc(client) => Ok(client
                    .add(AddRequest {
                        command_id,
                        delta,
                        ..Default::default()
                    })
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn echo(&self, data: Vec<u8>) -> Result<Vec<u8>, ConnectError> {
        self.run(async {
            if data.len() > crate::service::MAX_BYTES {
                return Err(ConnectError::resource_exhausted(
                    "echo limit is 65536 bytes",
                ));
            }
            match &self.backend {
                Backend::Direct(owner) => owner.echo(data),
                Backend::Rpc(client) => Ok(client
                    .echo(EchoRequest {
                        data: data.into(),
                        ..Default::default()
                    })
                    .await?
                    .into_owned()
                    .data
                    .to_vec()),
            }
        })
        .await
    }
    pub fn watch(
        &self,
        deadline_ms: u32,
        fail_after: u32,
    ) -> BoxStream<'static, Result<CounterSnapshot, ConnectError>> {
        if deadline_ms == 0 && fail_after == 0 {
            if let Some((url, shared)) = &self.shared_watches {
                let key = (url.clone(), String::new());
                let shared = shared.clone();
                // The upstream has its own cancellation identity; no single downstream client.close() may close it.
                let upstream = Self::new(self.backend.clone());
                return self.shared_watch(async move {
                    shared
                        .counter
                        .subscribe(key, shared.stop.clone(), move || upstream.watch(0, 0))
                        .await
                });
            }
        }
        let client = self.clone();
        let inner: BoxStream<'static, Result<CounterSnapshot, ConnectError>> = Box::pin(
            async_stream::stream! {
                if client.stop.is_cancelled() { return; }
                let _guard = client.stats.watch();
                let stream_result: Result<BoxStream<'static, Result<CounterSnapshot, ConnectError>>, ConnectError> = match &client.backend {
                    Backend::Direct(owner) => Ok(owner.watch(fail_after)),
                    Backend::Rpc(rpc) => match rpc.watch_with_options(WatchRequest { fail_after, ..Default::default() }, options(deadline_ms)).await {
                        Err(error) => Err(error),
                        Ok(mut rpc_stream) => Ok(Box::pin(async_stream::stream! {
                            loop {
                                match rpc_stream.message().await {
                                    Ok(Some(value)) => yield Ok(value.to_owned_message()),
                                    Ok(None) => break,
                                    Err(error) => { yield Err(error); break; }
                                }
                            }
                        })),
                    }
                };
                let mut stream = match stream_result { Ok(stream) => stream, Err(error) => { yield Err(error); return; } };
                let deadline = if deadline_ms == 0 { None } else { Some(web_time::Instant::now() + Duration::from_millis(deadline_ms.into())) };
                loop {
                    let next = async { tokio::select! { biased; _ = client.stop.cancelled() => None, next = stream.next() => next } };
                    let item = if let Some(deadline) = deadline {
                        match crate::timeout(deadline.saturating_duration_since(web_time::Instant::now()), next).await {
                            Ok(item) => item, Err(error) => Some(Err(error)),
                        }
                    } else { next.await };
                    match item { None => break, Some(Ok(value)) => yield Ok(value), Some(Err(error)) => { yield Err(error); break; } }
                }
            },
        );
        self.managed_watch(inner)
    }
    pub(crate) fn shared_watch<T: Send + 'static>(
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
    pub(crate) fn managed_watch<T: Send + 'static>(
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
    pub async fn replica_page(
        &self,
        request: ReplicaPageRequest,
    ) -> Result<ReplicaPage, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.replica_page(request).await,
                Backend::Rpc(client) => Ok(client
                    .replica_page_with_options(request, options(5000))
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn replica_cursor(
        &self,
        request: ReplicaCursorRequest,
    ) -> Result<ReplicaCursor, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.replica_cursor(request).await,
                Backend::Rpc(client) => Ok(client
                    .replica_cursor_with_options(request, options(5000))
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn replica_import(
        &self,
        request: ReplicaImportRequest,
    ) -> Result<ReplicaSnapshot, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.replica_import(request).await,
                Backend::Rpc(client) => Ok(client
                    .replica_import_with_options(request, options(5000))
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn sync_configure(
        &self,
        request: SyncConfigRequest,
    ) -> Result<SyncStatus, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.sync_configure(request).await,
                Backend::Rpc(client) => Ok(client
                    .sync_configure_with_options(request, options(5000))
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn replica_query(&self, workspace: &str) -> Result<ReplicaSnapshot, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.replica_query(workspace).await,
                Backend::Rpc(client) => Ok(client
                    .replica_query_with_options(
                        WorkspaceRequest {
                            workspace_id: workspace.into(),
                            ..Default::default()
                        },
                        options(5000),
                    )
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub async fn replica_add(
        &self,
        workspace: &str,
        operation_id: String,
        delta: i64,
    ) -> Result<ReplicaSnapshot, ConnectError> {
        let request = ReplicaAddRequest {
            workspace_id: workspace.into(),
            operation_id,
            delta,
            ..Default::default()
        };
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.replica_add(request).await,
                Backend::Rpc(client) => Ok(client
                    .replica_add_with_options(request, options(5000))
                    .await?
                    .into_owned()),
            }
        })
        .await
    }
    pub fn replica_watch(
        &self,
        workspace: &str,
    ) -> BoxStream<'static, Result<ReplicaSnapshot, ConnectError>> {
        if let Some((url, shared)) = &self.shared_watches {
            let key = (url.clone(), workspace.to_owned());
            let shared = shared.clone();
            let upstream = Self::new(self.backend.clone());
            let workspace = workspace.to_owned();
            return self.shared_watch(async move {
                shared
                    .replica
                    .subscribe(key, shared.stop.clone(), move || {
                        upstream.replica_watch(&workspace)
                    })
                    .await
            });
        }
        let client = self.clone();
        let workspace = workspace.to_owned();
        let guard = self.stats.watch();
        self.managed_watch(Box::pin(async_stream::try_stream!{
            let _guard=guard;
            let mut inner:BoxStream<'static,Result<ReplicaSnapshot,ConnectError>>=match &client.backend{
                Backend::Direct(owner)=>owner.replica_watch(&workspace),
                Backend::Rpc(rpc)=>{
                    let mut response=rpc.replica_watch(WorkspaceRequest{workspace_id:workspace.clone(),..Default::default()}).await?;
                    Box::pin(async_stream::try_stream!{while let Some(value)=response.message().await?{yield value.to_owned_message();}})
                },
            };
            loop{
                let item=tokio::select!{biased;_=client.stop.cancelled()=>break,item=inner.next()=>item};
                match item{Some(Ok(v))=>yield v,Some(Err(e))=>Err(e)?,None=>break}
            }
        }))
    }
    pub fn sync_watch(
        &self,
        workspace: &str,
    ) -> BoxStream<'static, Result<SyncStatus, ConnectError>> {
        if let Some((url, shared)) = &self.shared_watches {
            let key = (url.clone(), workspace.to_owned());
            let shared = shared.clone();
            let upstream = Self::new(self.backend.clone());
            let workspace = workspace.to_owned();
            return self.shared_watch(async move {
                shared
                    .sync
                    .subscribe(key, shared.stop.clone(), move || {
                        upstream.sync_watch(&workspace)
                    })
                    .await
            });
        }
        let client = self.clone();
        let workspace = workspace.to_owned();
        let guard = self.stats.watch();
        self.managed_watch(Box::pin(async_stream::try_stream!{
            let _guard=guard;
            let mut inner:BoxStream<'static,Result<SyncStatus,ConnectError>>=match &client.backend{
                Backend::Direct(owner)=>owner.sync_watch(&workspace).await?,
                Backend::Rpc(rpc)=>{
                    let mut response=rpc.sync_watch(WorkspaceRequest{workspace_id:workspace.clone(),..Default::default()}).await?;
                    Box::pin(async_stream::try_stream!{while let Some(value)=response.message().await?{yield value.to_owned_message();}})
                },
            };
            loop{
                let item=tokio::select!{biased;_=client.stop.cancelled()=>break,item=inner.next()=>item};
                match item{Some(Ok(v))=>yield v,Some(Err(e))=>Err(e)?,None=>break}
            }
        }))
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
fn options(ms: u32) -> CallOptions {
    if ms == 0 {
        CallOptions::default()
    } else {
        CallOptions::default().with_timeout(Duration::from_millis(ms.into()))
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
