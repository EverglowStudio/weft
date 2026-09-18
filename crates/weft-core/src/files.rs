//! D08 native foreground file validation: bounded manifests, chunk verification, resumable transfers across restarts, and durable completion.
//! The caller exclusively owns the storage directory; public identifiers accept only BLAKE3 hashes, never remote filenames.
//! No SQL catalog or Loro integration. Call synchronous file methods on a native worker thread.

#![cfg(not(target_arch = "wasm32"))]

use crate::{
    file_http::FileHttp, file_reads::ReadTicket, proto::weft::files::v1 as wire,
    transport::Transport,
};
use connectrpc::{ConnectError, RequestContext, Response, ServiceRequest, ServiceResult};
use futures::future::BoxFuture;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;
use uniffi_core::async_runtime::{CancellationToken, TaskHandle};

pub const CHUNK_SIZE: usize = 32 * 1024;
pub const MAX_FILE_SIZE: u64 = crate::file_reads::MAX_FILE_SIZE;
pub const MAX_CHUNKS: usize = MAX_FILE_SIZE as usize / CHUNK_SIZE;
pub const MAX_MESSAGE_SIZE: usize = CHUNK_SIZE + 1024;
const MAGIC: &[u8; 8] = b"WEFTFL01";

#[derive(Debug, thiserror::Error)]
pub enum FileError {
    #[error("file I/O: {0}")]
    Io(#[from] io::Error),
    #[error("invalid file: {0}")]
    Invalid(&'static str),
    #[error("file integrity check failed: {0}")]
    Integrity(&'static str),
    #[error("the file store already has a writer")]
    Busy,
    #[error("transfer cancelled; verified partial bytes retained")]
    Cancelled,
    #[error("file RPC: {0}")]
    Remote(#[from] ConnectError),
    #[error("file task: {0}")]
    Task(#[from] uniffi_core::async_runtime::TaskError),
    #[error("file worker: {0}")]
    Worker(#[from] tokio::task::JoinError),
}
pub type FileResult<T> = Result<T, FileError>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub hash: String,
    pub size: u64,
    pub chunk_hashes: Vec<[u8; 32]>,
}
impl Manifest {
    pub fn validate(&self) -> FileResult<()> {
        validate_hash(&self.hash)?;
        if self.size > MAX_FILE_SIZE
            || self.chunk_hashes.len() > MAX_CHUNKS
            || self.chunk_hashes.len() != self.size.div_ceil(CHUNK_SIZE as u64) as usize
        {
            return Err(FileError::Invalid(
                "manifest exceeds bounds or has wrong chunk count",
            ));
        }
        if self.size == 0 && self.hash != blake3::hash(&[]).to_hex().as_str() {
            return Err(FileError::Integrity("empty file hash"));
        }
        Ok(())
    }
    fn chunk_len(&self, index: u32) -> FileResult<usize> {
        if index as usize >= self.chunk_hashes.len() {
            return Err(FileError::Invalid("chunk index out of bounds"));
        }
        Ok((self.size - u64::from(index) * CHUNK_SIZE as u64).min(CHUNK_SIZE as u64) as usize)
    }
    fn verify_chunk(&self, index: u32, bytes: &[u8]) -> FileResult<()> {
        if bytes.len() != self.chunk_len(index)? {
            return Err(FileError::Integrity("chunk length"));
        }
        if blake3::hash(bytes).as_bytes() != &self.chunk_hashes[index as usize] {
            return Err(FileError::Integrity("chunk hash"));
        }
        Ok(())
    }
}

pub(crate) fn validate_hash(hash: &str) -> FileResult<()> {
    if hash.len() != 64
        || !hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(FileError::Invalid(
            "hash must be 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

#[derive(Clone)]
pub struct FileStore {
    root: Arc<PathBuf>,
}
impl FileStore {
    pub fn open(path: impl AsRef<Path>) -> FileResult<Self> {
        fs::create_dir_all(path.as_ref())?;
        let root = fs::canonicalize(path)?;
        File::open(&root)?.sync_all()?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(Self {
            root: Arc::new(root),
        })
    }

    fn path(&self, hash: &str, suffix: &str) -> FileResult<PathBuf> {
        validate_hash(hash)?;
        let path = self.root.join(format!("{hash}.{suffix}"));
        regular_or_missing(&path)?;
        Ok(path)
    }

    // The OS releases the file lock on process exit; retain the lock file to avoid races across restarts or multiple handles.
    fn writer(&self) -> FileResult<File> {
        let path = self.root.join("writer.lock");
        regular_or_missing(&path)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(fs::TryLockError::WouldBlock) => Err(FileError::Busy),
            Err(fs::TryLockError::Error(error)) => Err(error.into()),
        }
    }

    fn sync_parent(&self) -> FileResult<()> {
        File::open(self.root.as_ref())?.sync_all()?;
        Ok(())
    }

    /// Import copies into the owned directory and rereads the source and copy; a changing source cannot be published as complete.
    pub fn import_file(&self, source: impl AsRef<Path>) -> FileResult<Manifest> {
        let _writer = self.writer()?;
        let source = source.as_ref();
        regular_or_missing(source)?;
        let mut input = File::open(source)?;
        let before = input.metadata()?;
        if !before.is_file() || before.len() > MAX_FILE_SIZE {
            return Err(FileError::Invalid(
                "source must be a regular file of at most 8 MiB",
            ));
        }
        let staging = self
            .root
            .join(format!("import-{}.tmp", uuid::Uuid::new_v4()));
        let result = (|| {
            let mut output = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&staging)?;
            let manifest = scan(&mut input, Some(&mut output))?;
            input.seek(SeekFrom::Start(0))?;
            let second = scan(&mut input, None)?;
            let after = input.metadata()?;
            let current = fs::symlink_metadata(source)?;
            if manifest != second
                || !same_source(&before, &after)?
                || !same_source(&before, &current)?
            {
                return Err(FileError::Integrity("source changed during import"));
            }
            output.seek(SeekFrom::Start(0))?;
            verify_file(&mut output, &manifest)?;
            output.sync_all()?;
            self.persist_manifest(&manifest)?;
            let destination = self.path(&manifest.hash, "blob")?;
            fs::rename(&staging, destination)?;
            self.sync_parent()?;
            Ok(manifest)
        })();
        if staging.try_exists()? {
            fs::remove_file(staging)?;
            self.sync_parent()?;
        }
        result
    }

    /// Return manifests only for published files; partial downloads are not shared.
    pub fn manifest(&self, hash: &str) -> FileResult<Manifest> {
        let manifest = self.load_manifest(hash)?;
        let blob = File::open(self.path(hash, "blob")?)?;
        if blob.metadata()?.len() != manifest.size {
            return Err(FileError::Integrity("completed file length"));
        }
        Ok(manifest)
    }

    /// Open and verify the same handle retained by the HTTP reader. Call only on a blocking worker.
    /// Replacing the path after publication does not change this reader; no deletion/GC API is provided at this stage.
    pub(crate) fn open_reader(&self, hash: &str) -> FileResult<FileReader> {
        let manifest = self.load_manifest(hash)?;
        let mut file = File::open(self.path(hash, "blob")?)?;
        verify_file(&mut file, &manifest)?;
        Ok(FileReader { file, manifest })
    }

    pub fn chunk(&self, hash: &str, index: u32) -> FileResult<Vec<u8>> {
        let manifest = self.manifest(hash)?;
        let mut bytes = vec![0; manifest.chunk_len(index)?];
        let mut blob = File::open(self.path(hash, "blob")?)?;
        blob.seek(SeekFrom::Start(u64::from(index) * CHUNK_SIZE as u64))?;
        blob.read_exact(&mut bytes)?;
        manifest.verify_chunk(index, &bytes)?;
        Ok(bytes)
    }

    /// Completion checks after restart still verify content rather than trusting the .blob filename or length.
    pub fn ready_path(&self, hash: &str) -> FileResult<PathBuf> {
        let manifest = self.load_manifest(hash)?;
        let path = self.path(hash, "blob")?;
        let mut file = File::open(&path)?;
        verify_file(&mut file, &manifest)?;
        file.sync_all()?;
        self.sync_parent()?;
        Ok(path)
    }

    fn load_manifest(&self, hash: &str) -> FileResult<Manifest> {
        let mut file = File::open(self.path(hash, "manifest")?)?;
        // Fixed header: 8 magic + 64 hex + 8 size + 4 count bytes; check bounds before allocating the hash list.
        let length = file.metadata()?.len();
        if !(84..=84 + 32 * MAX_CHUNKS as u64).contains(&length) {
            return Err(FileError::Invalid("persisted manifest length"));
        }
        let mut header = [0; 84];
        file.read_exact(&mut header)?;
        if &header[..8] != MAGIC || &header[8..72] != hash.as_bytes() {
            return Err(FileError::Integrity("persisted manifest identity"));
        }
        let size = u64::from_le_bytes(
            header[72..80]
                .try_into()
                .map_err(|_| FileError::Invalid("size"))?,
        );
        let count = u32::from_le_bytes(
            header[80..84]
                .try_into()
                .map_err(|_| FileError::Invalid("count"))?,
        ) as usize;
        if count > MAX_CHUNKS || length != 84 + count as u64 * 32 || size > MAX_FILE_SIZE {
            return Err(FileError::Invalid("persisted manifest bounds"));
        }
        let mut chunk_hashes = vec![[0; 32]; count];
        for hash in &mut chunk_hashes {
            file.read_exact(hash)?;
        }
        let manifest = Manifest {
            hash: hash.to_owned(),
            size,
            chunk_hashes,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    fn persist_manifest(&self, manifest: &Manifest) -> FileResult<()> {
        manifest.validate()?;
        let path = self.path(&manifest.hash, "manifest")?;
        if path.try_exists()? {
            if self.load_manifest(&manifest.hash)? != *manifest {
                return Err(FileError::Integrity("immutable manifest changed"));
            }
            return Ok(());
        }
        let temp = self.path(&manifest.hash, "manifest.tmp")?;
        let mut output = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)?;
        output.write_all(MAGIC)?;
        output.write_all(manifest.hash.as_bytes())?;
        output.write_all(&manifest.size.to_le_bytes())?;
        output.write_all(&(manifest.chunk_hashes.len() as u32).to_le_bytes())?;
        for hash in &manifest.chunk_hashes {
            output.write_all(hash)?;
        }
        output.sync_all()?;
        fs::rename(temp, path)?;
        self.sync_parent()
    }
}

pub(crate) struct FileReader {
    file: File,
    pub(crate) manifest: Manifest,
}

impl FileReader {
    /// Return the intersection of the requested range and one CAS chunk; verify the entire chunk before delivering bytes.
    pub(crate) fn read_at(&mut self, start: u64, end: u64) -> FileResult<bytes::Bytes> {
        if start >= end || end > self.manifest.size {
            return Err(FileError::Invalid("reader range out of bounds"));
        }
        let index = (start / CHUNK_SIZE as u64) as u32;
        let base = u64::from(index) * CHUNK_SIZE as u64;
        let mut bytes = vec![0; self.manifest.chunk_len(index)?];
        self.file.seek(SeekFrom::Start(base))?;
        self.file.read_exact(&mut bytes)?;
        self.manifest.verify_chunk(index, &bytes)?;
        let from = (start - base) as usize;
        let to = (end - base).min(bytes.len() as u64) as usize;
        Ok(bytes::Bytes::from(bytes).slice(from..to))
    }
}

fn regular_or_missing(path: &Path) -> FileResult<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() => {
            Err(FileError::Invalid("non-regular file or symlink"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn same_source(before: &fs::Metadata, after: &fs::Metadata) -> FileResult<bool> {
    if !after.is_file() || before.len() != after.len() || before.modified()? != after.modified()? {
        return Ok(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if before.dev() != after.dev()
            || before.ino() != after.ino()
            || before.ctime() != after.ctime()
            || before.ctime_nsec() != after.ctime_nsec()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

fn scan(input: &mut File, mut copy: Option<&mut File>) -> FileResult<Manifest> {
    let size = input.metadata()?.len();
    if size > MAX_FILE_SIZE {
        return Err(FileError::Invalid("file exceeds 8 MiB demo maximum"));
    }
    let mut whole = blake3::Hasher::new();
    let mut chunk_hashes = Vec::with_capacity(size.div_ceil(CHUNK_SIZE as u64) as usize);
    let mut buffer = [0; CHUNK_SIZE];
    let mut remaining = size;
    while remaining > 0 {
        let length = remaining.min(CHUNK_SIZE as u64) as usize;
        input.read_exact(&mut buffer[..length])?;
        whole.update(&buffer[..length]);
        chunk_hashes.push(*blake3::hash(&buffer[..length]).as_bytes());
        if let Some(output) = copy.as_mut() {
            output.write_all(&buffer[..length])?;
        }
        remaining -= length as u64;
    }
    if input.read(&mut buffer[..1])? != 0 || input.metadata()?.len() != size {
        return Err(FileError::Integrity("file grew during read"));
    }
    Ok(Manifest {
        hash: whole.finalize().to_hex().to_string(),
        size,
        chunk_hashes,
    })
}

fn verify_file(file: &mut File, manifest: &Manifest) -> FileResult<()> {
    manifest.validate()?;
    if file.metadata()?.len() != manifest.size || scan(file, None)? != *manifest {
        return Err(FileError::Integrity(
            "whole file hash, length or chunk hashes",
        ));
    }
    Ok(())
}

/// Fetch one chunk per request; network implementations must bound response sizes before decoding.
pub trait FileRemote: Send + Sync + 'static {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>>;
    fn chunk<'a>(&'a self, hash: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>>;
}
impl FileRemote for FileStore {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move { FileStore::manifest(self, hash) })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move { FileStore::chunk(self, hash, index) })
    }
}

#[derive(Clone)]
pub struct FileClient {
    rpc: wire::FileServiceClient<Transport>,
}
impl FileClient {
    /// LAN pairing code supplies the transport/config, preserving certificates and authentication headers.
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

    /// Use the authenticated Connect transport to obtain a short-lived player URL path without transferring file bytes.
    /// Callers may append the returned path only to the trusted node origin associated with this client.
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
            if value.chunk_size != CHUNK_SIZE as u32 || value.chunk_hashes.len() > MAX_CHUNKS {
                return Err(FileError::Invalid("remote manifest bounds"));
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
            let manifest = Manifest {
                hash: value.hash,
                size: value.size,
                chunk_hashes,
            };
            manifest.validate()?;
            if manifest.hash != hash {
                return Err(FileError::Integrity("remote manifest identity"));
            }
            Ok(manifest)
        })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            validate_hash(hash)?;
            if index as usize >= MAX_CHUNKS {
                return Err(FileError::Invalid("chunk index out of bounds"));
            }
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
                return Err(FileError::Invalid("remote chunk exceeds 32 KiB"));
            }
            Ok(value.data.to_vec())
        })
    }
}

#[derive(Clone)]
pub struct FileHandler {
    store: FileStore,
    http: Option<FileHttp>,
}
#[allow(refining_impl_trait)]
impl wire::FileService for FileHandler {
    async fn manifest(
        &self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestRequest>,
    ) -> ServiceResult<wire::FileManifest> {
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let manifest = tokio::task::spawn_blocking(move || store.manifest(&hash))
            .await
            .map_err(|error| rpc_error(error.into()))?
            .map_err(rpc_error)?;
        Ok(Response::new(wire::FileManifest {
            hash: manifest.hash,
            size: manifest.size,
            chunk_size: CHUNK_SIZE as u32,
            chunk_hashes: manifest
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
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let index = request.index;
        let data = tokio::task::spawn_blocking(move || store.chunk(&hash, index))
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
        // Authentication and blob authorization belong to the listener; this handler does not treat a bare RequestContext as authorization.
        let http = self
            .http
            .as_ref()
            .ok_or_else(|| ConnectError::unimplemented("HTTP file reading is not enabled"))?;
        let ticket = http
            .issue_read(
                &request.hash,
                Duration::from_secs(u64::from(request.ttl_seconds)),
            )
            .await
            .map_err(|error| match error {
                FileError::Busy => {
                    ConnectError::resource_exhausted("read ticket or reader capacity exhausted")
                }
                other => rpc_error(other),
            })?;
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
        FileError::Io(error) if error.kind() == io::ErrorKind::NotFound => {
            ConnectError::not_found("file not found")
        }
        // Do not expose absolute filesystem paths or internal errors over the network.
        _ => ConnectError::internal("file storage failed"),
    }
}
/// Callers must apply LAN TLS and the same authorization checks outside this service.
pub fn service(
    store: FileStore,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    file_service(FileHandler { store, http: None })
}

/// Mount only on a listener that authenticates and authorizes blob access. http must share its instance with the HTTP data plane
/// and be created from the same store; this function neither authenticates requests nor creates another listener.
pub fn service_with_http(
    store: FileStore,
    http: FileHttp,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    file_service(FileHandler {
        store,
        http: Some(http),
    })
}

fn file_service(
    handler: FileHandler,
) -> connectrpc::ConnectRpcService<wire::FileServiceServer<FileHandler>> {
    connectrpc::ConnectRpcService::new(wire::FileServiceServer::new(handler)).with_limits(
        connectrpc::Limits::default()
            .with_max_request_body_size(1024)
            .with_max_message_size(MAX_MESSAGE_SIZE)
            .with_element_memory_limit(MAX_MESSAGE_SIZE * 2),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferPhase {
    Pending,
    Downloading,
    Verifying,
    Ready,
    Cancelled,
    Failed,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferState {
    pub hash: String,
    pub total_bytes: u64,
    pub verified_bytes: u64,
    pub phase: TransferPhase,
    pub error: Option<String>,
}
pub struct Transfer {
    states: watch::Receiver<TransferState>,
    stop: CancellationToken,
    task: Option<TaskHandle<FileResult<PathBuf>>>,
}
impl Transfer {
    pub fn download(store: FileStore, remote: Arc<dyn FileRemote>, hash: &str) -> FileResult<Self> {
        validate_hash(hash)?;
        let initial = TransferState {
            hash: hash.to_owned(),
            total_bytes: 0,
            verified_bytes: 0,
            phase: TransferPhase::Pending,
            error: None,
        };
        let (sender, states) = watch::channel(initial);
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let hash = hash.to_owned();
        let task = crate::spawn(async move {
            // The entire foreground transfer occupies one blocking worker; fsync and full import scans do not block the async
            // executor. The native runtime drives network futures, and cancellation still interrupts in-flight requests.
            let runtime = tokio::runtime::Handle::current();
            let progress = sender.clone();
            let result = tokio::task::spawn_blocking(move || {
                use crate::diagnostics::{Observation, Operation, Outcome};
                let observation = Observation::begin(Operation::FileTransfer);
                let result =
                    runtime.block_on(download(store, remote, &hash, &cancelled, &progress));
                observation.finish(match &result {
                    Ok(_) => Outcome::Succeeded,
                    Err(FileError::Cancelled) => Outcome::Interrupted,
                    Err(_) => Outcome::Failed,
                });
                result
            })
            .await
            .map_err(FileError::from)
            .and_then(|result| result);
            if let Err(error) = &result {
                sender.send_modify(|state| {
                    state.phase = if matches!(error, FileError::Cancelled) {
                        TransferPhase::Cancelled
                    } else {
                        TransferPhase::Failed
                    };
                    state.error = Some(error.to_string());
                });
            }
            result
        });
        Ok(Self {
            states,
            stop,
            task: Some(task),
        })
    }
    pub fn states(&self) -> watch::Receiver<TransferState> {
        self.states.clone()
    }
    pub fn cancel(&self) {
        self.stop.cancel();
    }
    /// FFI wrappers can save this token before wait(self) consumes the handle.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.stop.clone()
    }
    pub async fn wait(mut self) -> FileResult<PathBuf> {
        let task = self
            .task
            .take()
            .ok_or(FileError::Invalid("transfer already awaited"))?;
        task.wait().await?
    }
}
impl Drop for Transfer {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn download(
    store: FileStore,
    remote: Arc<dyn FileRemote>,
    hash: &str,
    stop: &CancellationToken,
    states: &watch::Sender<TransferState>,
) -> FileResult<PathBuf> {
    let _writer = store.writer()?;
    if stop.is_cancelled() {
        return Err(FileError::Cancelled);
    }
    // Durable completion allows offline recovery; also reverify local content and sync the directory.
    if store.path(hash, "blob")?.try_exists()? {
        let path = store.ready_path(hash)?;
        let manifest = store.manifest(hash)?;
        states.send_modify(|state| {
            state.total_bytes = manifest.size;
            state.verified_bytes = manifest.size;
            state.phase = TransferPhase::Ready;
        });
        return Ok(path);
    }
    let manifest = tokio::select! {
        biased;
        _ = stop.cancelled() => return Err(FileError::Cancelled),
        value = remote.manifest(hash) => value?,
    };
    manifest.validate()?;
    if manifest.hash != hash {
        return Err(FileError::Integrity(
            "manifest does not match requested hash",
        ));
    }
    store.persist_manifest(&manifest)?;
    let partial_path = store.path(hash, "part")?;
    let mut partial = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&partial_path)?;
    // Accept only complete, verified chunks contiguous from offset zero. Truncate corrupt, incomplete, or excess trailing data.
    let mut buffer = [0; CHUNK_SIZE];
    let mut prefix = 0;
    let mut first_missing = 0;
    for index in 0..manifest.chunk_hashes.len() as u32 {
        if stop.is_cancelled() {
            return Err(FileError::Cancelled);
        }
        let length = manifest.chunk_len(index)?;
        match partial.read_exact(&mut buffer[..length]) {
            Ok(()) if manifest.verify_chunk(index, &buffer[..length]).is_ok() => {
                prefix += length as u64;
                first_missing = index + 1;
            }
            Ok(()) => break,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
    }
    partial.set_len(prefix)?;
    partial.seek(SeekFrom::Start(prefix))?;
    partial.sync_all()?;
    store.sync_parent()?;
    states.send_modify(|state| {
        state.total_bytes = manifest.size;
        state.verified_bytes = prefix;
        state.phase = TransferPhase::Downloading;
    });
    for index in first_missing..manifest.chunk_hashes.len() as u32 {
        let bytes = tokio::select! {
            biased;
            _ = stop.cancelled() => return Err(FileError::Cancelled),
            value = remote.chunk(hash, index) => value?,
        };
        manifest.verify_chunk(index, &bytes)?;
        partial.write_all(&bytes)?;
        partial.sync_all()?;
        prefix += bytes.len() as u64;
        states.send_modify(|state| state.verified_bytes = prefix);
    }
    if stop.is_cancelled() {
        return Err(FileError::Cancelled);
    }
    states.send_modify(|state| state.phase = TransferPhase::Verifying);
    partial.seek(SeekFrom::Start(0))?;
    verify_file(&mut partial, &manifest)?;
    partial.sync_all()?;
    if stop.is_cancelled() {
        return Err(FileError::Cancelled);
    }
    let destination = store.path(hash, "blob")?;
    fs::rename(partial_path, &destination)?;
    store.sync_parent()?;
    states.send_modify(|state| state.phase = TransferPhase::Ready);
    Ok(destination)
}
