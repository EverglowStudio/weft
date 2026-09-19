use super::{
    CHUNK_SIZE, FileError, FileResult, FileStore, MAX_FILE_SIZE, MAX_MANIFEST_PAGE_CHUNKS,
    MAX_MESSAGE_SIZE, Manifest, ManifestPage, validate_hash,
};
use crate::{
    file_http::FileHttp, file_reads::ReadTicket, proto::weft::files::v1 as wire,
    transport::Transport,
};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use futures::future::BoxFuture;
use std::{sync::Arc, time::Duration};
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
pub struct FileClient {
    rpc: wire::FileServiceClient<Transport>,
}

impl FileClient {
    /// Pairing code supplies the transport/config, preserving certificates and authentication.
    pub fn new(transport: Transport, config: connectrpc::client::ClientConfig) -> Self {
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

impl FileRemote for FileClient {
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

#[derive(Clone)]
pub struct FileHandler {
    store: FileStore,
    http: Option<FileHttp>,
    admission: Arc<Semaphore>,
}

impl FileHandler {
    fn admit(&self) -> Result<OwnedSemaphorePermit, ConnectError> {
        self.admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| ConnectError::resource_exhausted("file RPC capacity exhausted"))
    }
}

#[allow(refining_impl_trait)]
impl wire::FileService for FileHandler {
    async fn manifest(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestRequest>,
    ) -> ServiceResult<wire::FileManifest> {
        let permit = self.admit()?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let manifest = tokio::task::spawn_blocking(move || {
            // Retain admission even if the RPC is dropped while synchronous I/O is running.
            let _permit = permit;
            store.manifest(&hash)
        })
        .await
        .map_err(|error| rpc_error(error.into()))?
        .map_err(rpc_error)?;
        Ok(Response::new(wire::FileManifest {
            hash: manifest.hash,
            size: manifest.size,
            ..Default::default()
        }))
    }

    async fn manifest_page(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestPageRequest>,
    ) -> ServiceResult<wire::FileManifestPage> {
        let permit = self.admit()?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let start = request.start;
        let page = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            store.manifest_page(&hash, start)
        })
        .await
        .map_err(|error| rpc_error(error.into()))?
        .map_err(rpc_error)?;
        Ok(Response::new(wire::FileManifestPage {
            hash: page.hash,
            start: page.start,
            chunk_hashes: page
                .chunk_hashes
                .into_iter()
                .map(|hash| hash.to_vec().into())
                .collect(),
            ..Default::default()
        }))
    }

    async fn download_chunk(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, wire::DownloadChunkRequest>,
    ) -> ServiceResult<wire::DownloadChunkResponse> {
        let permit = self.admit()?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let index = request.index;
        let data = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            store.chunk(&hash, index)
        })
        .await
        .map_err(|error| rpc_error(error.into()))?
        .map_err(rpc_error)?;
        Ok(Response::new(wire::DownloadChunkResponse {
            data: data.into(),
            ..Default::default()
        }))
    }

    async fn open_read(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, wire::OpenReadRequest>,
    ) -> ServiceResult<wire::ReadTicket> {
        // Authentication and blob authorization belong to the listener, not RequestContext.
        let _permit = self.admit()?;
        let http = self
            .http
            .as_ref()
            .ok_or_else(|| ConnectError::unimplemented("HTTP file reading is not enabled"))?;
        // FileHttp independently retains its own bounded reader permit in the blocking worker.
        let ticket = http
            .issue_read(
                &request.hash,
                Duration::from_secs(u64::from(request.ttl_seconds)),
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
        FileError::Invalid(message) => ConnectError::invalid_argument(message),
        FileError::Integrity(message) => ConnectError::data_loss(message),
        FileError::Busy => ConnectError::resource_exhausted("file capacity exhausted"),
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
    file_service(store, None)
}

/// Mount only on an authenticated and authorized listener. The HTTP data plane must use this
/// same FileHttp instance and store; this function does not create a listener or authorize callers.
pub fn service_with_http(
    store: FileStore,
    http: FileHttp,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    file_service(store, Some(http))
}

fn file_service(
    store: FileStore,
    http: Option<FileHttp>,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    let handler = FileHandler {
        store,
        http,
        admission: Arc::new(Semaphore::new(MAX_FILE_RPCS)),
    };
    connectrpc::ConnectRpcService::new(wire::FileServiceServer::new(handler)).with_limits(
        connectrpc::Limits::default()
            .with_max_request_body_size(1024)
            .with_max_message_size(MAX_MESSAGE_SIZE)
            .with_element_memory_limit(MAX_MESSAGE_SIZE * 2),
    )
}
