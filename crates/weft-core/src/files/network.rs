use super::{
    CHUNK_SIZE, FileError, FileResult, FileStore, MAX_FILE_SIZE, MAX_MANIFEST_PAGE_CHUNKS,
    MAX_MESSAGE_SIZE, Manifest, ManifestPage, validate_hash,
};
use crate::{
    client::Client, file_http::FileHttp, file_reads::ReadTicket, proto::weft::files::v1 as wire,
    transport::Transport,
};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use futures::future::BoxFuture;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const MAX_FILE_RPCS: usize = 16;

/// Network implementations must bound response sizes before decoding. The receiver validates
/// every manifest page before any content request and verifies chunks before writing them.
pub trait FileRemote: Send + Sync + 'static {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>>;
    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>>;
    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>>;
}

impl FileRemote for FileStore {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { FileStore::manifest(self, hash) })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move { FileStore::manifest_page(self, hash, start) })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move { FileStore::chunk(self, hash, index) })
    }
}

#[derive(Clone)]
pub struct FileClient<T = Transport> {
    rpc: wire::FileServiceClient<T>,
}

impl<T> FileClient<T>
where
    T: connectrpc::client::ClientTransport,
    <T::ResponseBody as http_body::Body>::Error: std::fmt::Display,
{
    /// Pairing code supplies the transport/config, preserving certificates and authentication.
    pub fn new(transport: T, config: connectrpc::client::ClientConfig) -> Self {
        Self {
            rpc: wire::FileServiceClient::new(
                transport,
                config
                    .proto()
                    .with_default_max_message_size(MAX_MESSAGE_SIZE)
                    .with_default_element_memory_limit(MAX_MESSAGE_SIZE * 2),
            ),
        }
    }

    /// Obtain a short-lived player path through the authenticated transport. Append the path only
    /// to the trusted node origin associated with this client; no file content is read here.
    pub async fn open_read(&self, hash: &str, ttl_seconds: u32) -> FileResult<ReadTicket> {
        Ok(crate::file_reads::request_ticket(&self.rpc, hash, ttl_seconds).await?)
    }
}

/// Bind the existing authenticated file transport to one immutable hash/size.
/// Each RPC retains the existing 30-second bound and observes the Client lifetime.
/// Downloading, complete verification and durable publication remain ManagedFiles work.
pub fn fixed_file_remote(client: Client, expected: Manifest) -> FileResult<Arc<dyn FileRemote>> {
    expected.validate()?;
    let stop = client.lifetime();
    if stop.is_cancelled() {
        return Err(FileError::Cancelled);
    }
    let (transport, config) = client
        .connection()
        .ok_or(FileError::Invalid("fixed file remote requires a transport"))?;
    Ok(Arc::new(FixedRemote {
        inner: FileClient::new(transport, config),
        expected,
        stop,
    }))
}

struct FixedRemote {
    inner: FileClient,
    expected: Manifest,
    stop: crate::CancellationToken,
}

impl FixedRemote {
    async fn request<T>(
        &self,
        hash: &str,
        request: impl std::future::Future<Output = FileResult<T>>,
    ) -> FileResult<T> {
        if hash != self.expected.hash {
            return Err(FileError::Integrity("request differs from fixed file hash"));
        }
        tokio::select! { biased;
            _ = self.stop.cancelled() => Err(FileError::Cancelled),
            result = crate::timeout(Duration::from_secs(30), request) => result?,
        }
    }
}

impl FileRemote for FixedRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            let manifest = self.request(hash, self.inner.manifest(hash)).await?;
            if manifest != self.expected {
                return Err(FileError::Integrity(
                    "remote manifest differs from expected file",
                ));
            }
            Ok(manifest)
        })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            self.request(hash, self.inner.manifest_page(hash, start))
                .await
        })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move { self.request(hash, self.inner.chunk(hash, index)).await })
    }
}

impl<T> FileRemote for FileClient<T>
where
    T: connectrpc::client::ClientTransport,
    <T::ResponseBody as http_body::Body>::Error: std::fmt::Display,
{
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            validate_hash(hash)?;
            let value = self
                .rpc
                .manifest(wire::ManifestRequest {
                    hash: hash.to_owned(),
                    ..Default::default()
                })
                .await?
                .into_owned();
            let manifest = Manifest {
                hash: value.hash,
                size: value.size,
            };
            manifest.validate()?;
            if manifest.hash != hash {
                return Err(FileError::Integrity("remote manifest identity"));
            }
            Ok(manifest)
        })
    }

    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            validate_hash(hash)?;
            validate_chunk_index(start)?;
            let value = self
                .rpc
                .manifest_page(wire::ManifestPageRequest {
                    hash: hash.to_owned(),
                    start,
                    ..Default::default()
                })
                .await?
                .into_owned();
            if value.hash != hash || value.start != start {
                return Err(FileError::Integrity(
                    "remote manifest page identity or start",
                ));
            }
            if value.chunk_hashes.len() > MAX_MANIFEST_PAGE_CHUNKS {
                return Err(FileError::Invalid("remote manifest page bounds"));
            }
            let chunk_hashes = value
                .chunk_hashes
                .iter()
                .map(|bytes| {
                    bytes
                        .as_slice()
                        .try_into()
                        .map_err(|_| FileError::Invalid("chunk hash must have 32 bytes"))
                })
                .collect::<FileResult<Vec<[u8; 32]>>>()?;
            Ok(ManifestPage {
                hash: value.hash,
                start: value.start,
                chunk_hashes,
            })
        })
    }

    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            validate_hash(hash)?;
            validate_chunk_index(index)?;
            let value = self
                .rpc
                .download_chunk(wire::DownloadChunkRequest {
                    hash: hash.to_owned(),
                    index,
                    ..Default::default()
                })
                .await?
                .into_owned();
            if value.data.len() > CHUNK_SIZE {
                return Err(FileError::Invalid("remote chunk exceeds 256 KiB"));
            }
            Ok(value.data.to_vec())
        })
    }
}

fn validate_chunk_index(index: u64) -> FileResult<()> {
    if index >= MAX_FILE_SIZE.div_ceil(CHUNK_SIZE as u64) {
        return Err(FileError::Invalid("chunk index out of bounds"));
    }
    Ok(())
}

/// Mandatory per-blob authorization hook for direct local UDS `FileService` listeners.
/// Receives the RPC request context and requested BLAKE3 blob hash before touching CAS.
pub type FileAuthorizer = Arc<
    dyn Fn(&RequestContext, &str) -> BoxFuture<'static, Result<(), ConnectError>> + Send + Sync,
>;

/// Scoped per-blob authorization hook returning an optional scope string bound onto issued read tickets.
pub type FileScopeAuthorizer = Arc<
    dyn Fn(&RequestContext, &str) -> BoxFuture<'static, Result<Option<String>, ConnectError>>
        + Send
        + Sync,
>;

/// Resolve a server-issued scope to a fixed peer. None explicitly selects local CAS.
/// The provider must authenticate each request and verify chunks before returning them.
pub type ScopedFileSource = Arc<
    dyn Fn(&str, &str) -> BoxFuture<'static, FileResult<Option<Arc<dyn FileRemote>>>> + Send + Sync,
>;

#[derive(Clone)]
pub struct FileHandler {
    store: FileStore,
    http: Option<FileHttp>,
    authorize: Option<FileScopeAuthorizer>,
    admission: Arc<Semaphore>,
    closing: Arc<AtomicBool>,
}

impl FileHandler {
    fn admit(&self) -> Result<OwnedSemaphorePermit, ConnectError> {
        if self.closing.load(Ordering::Acquire) {
            return Err(ConnectError::unavailable("file service is closing"));
        }
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| ConnectError::resource_exhausted("file RPC capacity exhausted"))
    }

    async fn check_authorized(
        &self,
        ctx: &RequestContext,
        hash: &str,
    ) -> Result<Option<String>, ConnectError> {
        if let Some(authorize) = &self.authorize {
            return (authorize)(ctx, hash).await;
        }
        Ok(None)
    }

    async fn source(
        &self,
        hash: &str,
        scope: Option<&str>,
    ) -> Result<Option<Arc<dyn FileRemote>>, ConnectError> {
        match &self.http {
            Some(http) => http.source(hash, scope).await.map_err(rpc_error),
            None => Ok(None),
        }
    }

    pub fn begin_close(&self) {
        self.closing.store(true, Ordering::Release);
    }

    pub async fn drain(&self) {
        self.begin_close();
        let _all = self.admission.acquire_many(MAX_FILE_RPCS as u32).await;
    }
}

#[allow(refining_impl_trait)]
impl wire::FileService for FileHandler {
    async fn manifest(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestRequest>,
    ) -> ServiceResult<wire::FileManifest> {
        let scope = self.check_authorized(&ctx, request.hash).await?;
        let permit = self.admit()?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let manifest = if let Some(remote) = self.source(&hash, scope.as_deref()).await? {
            remote.manifest(&hash).await.map_err(rpc_error)?
        } else {
            tokio::task::spawn_blocking(move || {
                // Retain admission even if the RPC is dropped while synchronous I/O is running.
                let _permit = permit;
                store.manifest(&hash)
            })
            .await
            .map_err(|error| rpc_error(error.into()))?
            .map_err(rpc_error)?
        };
        Ok(Response::new(wire::FileManifest {
            hash: manifest.hash,
            size: manifest.size,
            ..Default::default()
        }))
    }

    async fn manifest_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestPageRequest>,
    ) -> ServiceResult<wire::FileManifestPage> {
        let scope = self.check_authorized(&ctx, request.hash).await?;
        let permit = self.admit()?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let start = request.start;
        let page = if let Some(remote) = self.source(&hash, scope.as_deref()).await? {
            remote
                .manifest_page(&hash, start)
                .await
                .map_err(rpc_error)?
        } else {
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                store.manifest_page(&hash, start)
            })
            .await
            .map_err(|error| rpc_error(error.into()))?
            .map_err(rpc_error)?
        };
        Ok(Response::new(wire::FileManifestPage {
            hash: page.hash,
            start: page.start,
            chunk_hashes: page
                .chunk_hashes
                .into_iter()
                .map(|hash| hash.to_vec())
                .collect(),
            ..Default::default()
        }))
    }

    async fn download_chunk(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::DownloadChunkRequest>,
    ) -> ServiceResult<wire::DownloadChunkResponse> {
        let scope = self.check_authorized(&ctx, request.hash).await?;
        let permit = self.admit()?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let index = request.index;
        let data = if let Some(remote) = self.source(&hash, scope.as_deref()).await? {
            remote.chunk(&hash, index).await.map_err(rpc_error)?
        } else {
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                store.chunk(&hash, index)
            })
            .await
            .map_err(|error| rpc_error(error.into()))?
            .map_err(rpc_error)?
        };
        Ok(Response::new(wire::DownloadChunkResponse {
            data,
            ..Default::default()
        }))
    }

    async fn open_read(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::OpenReadRequest>,
    ) -> ServiceResult<wire::ReadTicket> {
        let scope = self.check_authorized(&ctx, request.hash).await?;
        let _permit = self.admit()?;
        let http = self
            .http
            .as_ref()
            .ok_or_else(|| ConnectError::unimplemented("HTTP file reading is not enabled"))?;
        // FileHttp independently retains its own bounded reader permit in the blocking worker.
        let ticket = http
            .issue_read_scoped(
                request.hash,
                Duration::from_secs(u64::from(request.ttl_seconds)),
                scope,
            )
            .await
            .map_err(rpc_error)?;
        Ok(Response::new(wire::ReadTicket {
            path: ticket.path,
            hash: ticket.hash,
            size: ticket.size,
            etag: ticket.etag,
            expires_unix_ms: ticket.expires_unix_ms,
            ..Default::default()
        }))
    }
}

fn rpc_error(error: FileError) -> ConnectError {
    match error {
        FileError::Remote(error) => ConnectError::new(error.code, "peer file request failed"),
        FileError::Cancelled => ConnectError::canceled("file read cancelled"),
        FileError::Invalid(message) => ConnectError::invalid_argument(message),
        FileError::Integrity(message) => ConnectError::data_loss(message),
        FileError::Busy => ConnectError::resource_exhausted("file capacity exhausted"),
        FileError::Fenced => ConnectError::failed_precondition("CAS writer epoch is fenced"),
        FileError::Io(error) if error.kind() == std::io::ErrorKind::NotFound => {
            ConnectError::not_found("file not found")
        }
        // Do not expose filesystem paths or internal errors to a remote caller.
        _ => ConnectError::internal("file storage failed"),
    }
}

/// Callers must apply TLS and authenticate/authorize requests outside this service.
pub fn service(
    store: FileStore,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    file_service(store, None, None)
}

/// Mount only on an authenticated and authorized listener. The HTTP data plane must use this
/// same FileHttp instance and store; this function does not create a listener or authorize callers.
pub fn service_with_http(
    store: FileStore,
    http: FileHttp,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    file_service(store, Some(http), None)
}

/// Construct an authorized `FileHandler` whose `manifest`, `manifest_page`, `download_chunk`, and
/// `open_read` RPCs all enforce `authorize` before touching CAS, and whose in-flight blocking RPCs
/// can be explicitly drained during server shutdown.
pub fn handler_with_http_authorized(
    store: FileStore,
    http: FileHttp,
    authorize: FileAuthorizer,
) -> FileHandler {
    let scoped: FileScopeAuthorizer = Arc::new(move |ctx, hash| {
        let fut = (authorize)(ctx, hash);
        Box::pin(async move {
            fut.await?;
            Ok(None)
        })
    });
    handler_with_http_scoped_authorized(store, http, scoped)
}

/// Construct a scope-binding authorized `FileHandler` that attaches each authorized scope onto
/// issued HTTP read tickets so `FileHttp`'s `TicketAuthorizer` can revalidate on every read.
pub fn handler_with_http_scoped_authorized(
    store: FileStore,
    http: FileHttp,
    authorize: FileScopeAuthorizer,
) -> FileHandler {
    FileHandler {
        store,
        http: Some(http),
        authorize: Some(authorize),
        admission: Arc::new(Semaphore::new(MAX_FILE_RPCS)),
        closing: Arc::new(AtomicBool::new(false)),
    }
}

pub fn service_from_handler(
    handler: FileHandler,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    connectrpc::ConnectRpcService::new(wire::FileServiceServer::new(handler)).with_limits(
        connectrpc::Limits::default()
            .with_max_request_body_size(1024)
            .with_max_message_size(MAX_MESSAGE_SIZE)
            .with_element_memory_limit(MAX_MESSAGE_SIZE * 2),
    )
}

fn file_service(
    store: FileStore,
    http: Option<FileHttp>,
    authorize: Option<FileScopeAuthorizer>,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    let handler = FileHandler {
        store,
        http,
        authorize,
        admission: Arc::new(Semaphore::new(MAX_FILE_RPCS)),
        closing: Arc::new(AtomicBool::new(false)),
    };
    service_from_handler(handler)
}
