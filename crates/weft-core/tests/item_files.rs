#![cfg(not(target_arch = "wasm32"))]
//! Item/CAS contracts over real SQLite, the managed writer and localhost Connect HTTP.
//! Range protocol assertions remain in file_http.rs; this fixture controls transfer boundaries.

use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult};
use futures::StreamExt;
use std::{
    fs,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
use weft_core::{
    CancellationToken, ConnectError, ErrorCode,
    client::Client,
    file_http::FileHttp,
    files::{CHECKPOINT_BYTES, CHUNK_SIZE, FileStore, Manifest},
    items::{
        ApplyItems, GetItem, ImportItems, ItemFile, ItemImport, ItemKind, ItemMutation, ItemRef,
        ItemSpaceKey, LocalFileState, LocalFileStatus, PageItems,
    },
    proto::weft::files::v1 as wire,
    rpc::{self, Handler},
    server,
    service::Owner,
};
use weft_storage::pairings::{PairingRecord, PairingRoute};

const WAIT: Duration = Duration::from_secs(15);
const TOKEN: &str = "item-file-fixture-token-0123456789abcdef";
const AUTHORIZATION: &str = "Bearer item-file-fixture-token-0123456789abcdef";

fn space() -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "item-files".into(),
    }
}

fn request(id: &str) -> GetItem {
    GetItem {
        space: space(),
        item_id: id.into(),
    }
}

fn metadata(manifest: &Manifest) -> ItemFile {
    ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    }
}

fn bytes(size: usize, salt: usize) -> Vec<u8> {
    (0..size)
        .map(|i| ((i * 17 + i / 251 + salt) % 256) as u8)
        .collect()
}

struct Gate {
    hash: String,
    index: u64,
    entered: CancellationToken,
    release: CancellationToken,
}

struct ControlledFiles {
    store: FileStore,
    http: FileHttp,
    gate: Mutex<Option<Arc<Gate>>>,
    manifests: AtomicUsize,
    pages: Mutex<Vec<(u64, usize)>>,
    active: AtomicUsize,
    peak: AtomicUsize,
    attempts: Mutex<Vec<Instant>>,
    chunks: Mutex<Vec<(String, u64)>>,
    corrupt: AtomicBool,
    wrong_ticket_size: AtomicU64,
}

impl ControlledFiles {
    fn pause(&self, hash: &str, index: u64) -> Arc<Gate> {
        let gate = Arc::new(Gate {
            hash: hash.into(),
            index,
            entered: CancellationToken::new(),
            release: CancellationToken::new(),
        });
        *self.gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    fn release(&self) {
        if let Some(gate) = self.gate.lock().unwrap().take() {
            gate.release.cancel();
        }
    }

    fn requested(&self) -> Vec<(String, u64)> {
        let mut requested = self.chunks.lock().unwrap().clone();
        // Concurrent HTTP requests can reach the service in any order; the exact multiset matters.
        requested.sort();
        requested
    }
}

struct ActiveChunk<'a>(&'a AtomicUsize);
impl Drop for ActiveChunk<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn authenticate(ctx: &RequestContext) -> Result<(), ConnectError> {
    if ctx
        .header("authorization")
        .is_some_and(|value| value.to_str().ok() == Some(AUTHORIZATION))
    {
        Ok(())
    } else {
        Err(ConnectError::unauthenticated(
            "test source requires its pairing token",
        ))
    }
}

#[allow(refining_impl_trait)]
impl wire::FileService for ControlledFiles {
    async fn manifest(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestRequest>,
    ) -> ServiceResult<wire::FileManifest> {
        authenticate(&ctx)?;
        self.manifests.fetch_add(1, Ordering::SeqCst);
        self.attempts.lock().unwrap().push(Instant::now());
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let value = tokio::task::spawn_blocking(move || store.manifest(&hash))
            .await
            .unwrap()
            .map_err(|_| ConnectError::not_found("fixture blob missing"))?;
        Ok(Response::new(wire::FileManifest {
            hash: value.hash,
            size: value.size,
            ..Default::default()
        }))
    }

    async fn manifest_page(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::ManifestPageRequest>,
    ) -> ServiceResult<wire::FileManifestPage> {
        authenticate(&ctx)?;
        let store = self.store.clone();
        let hash = request.hash.to_string();
        let start = request.start;
        let page = tokio::task::spawn_blocking(move || store.manifest_page(&hash, start))
            .await
            .unwrap()
            .map_err(|_| ConnectError::data_loss("fixture manifest page failed"))?;
        self.pages
            .lock()
            .unwrap()
            .push((start, page.chunk_hashes.len()));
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
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::DownloadChunkRequest>,
    ) -> ServiceResult<wire::DownloadChunkResponse> {
        authenticate(&ctx)?;
        let hash = request.hash.to_string();
        let index = request.index;
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        let _active = ActiveChunk(&self.active);
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.chunks.lock().unwrap().push((hash.clone(), index));
        let gate = self.gate.lock().unwrap().clone();
        if let Some(gate) = gate.filter(|gate| gate.hash == hash && gate.index == index) {
            gate.entered.cancel();
            gate.release.cancelled().await;
        }
        let store = self.store.clone();
        let mut data = tokio::task::spawn_blocking(move || store.chunk(&hash, index))
            .await
            .unwrap()
            .map_err(|_| ConnectError::data_loss("fixture chunk failed verification"))?;
        if self.corrupt.load(Ordering::SeqCst) && !data.is_empty() {
            data[0] ^= 1;
        }
        Ok(Response::new(wire::DownloadChunkResponse {
            data: data.into(),
            ..Default::default()
        }))
    }

    async fn open_read(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, wire::OpenReadRequest>,
    ) -> ServiceResult<wire::ReadTicket> {
        authenticate(&ctx)?;
        let ticket = self
            .http
            .issue_read(
                &request.hash,
                Duration::from_secs(u64::from(request.ttl_seconds)),
            )
            .await
            .map_err(|_| ConnectError::data_loss("fixture read verification failed"))?;
        Ok(Response::new(wire::ReadTicket {
            path: ticket.path,
            hash: ticket.hash,
            size: ticket.size + self.wrong_ticket_size.load(Ordering::SeqCst),
            etag: ticket.etag,
            expires_unix_ms: ticket.expires_unix_ms,
            ..Default::default()
        }))
    }
}

struct Source {
    directory: tempfile::TempDir,
    owner: Arc<Owner>,
    files: Arc<ControlledFiles>,
    url: String,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl Source {
    async fn open() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = FileStore::open(directory.path().join("cas")).unwrap();
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        let files = Arc::new(ControlledFiles {
            http: FileHttp::new(store.clone()),
            store,
            gate: Mutex::new(None),
            manifests: AtomicUsize::new(0),
            pages: Mutex::new(Vec::new()),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            attempts: Mutex::new(Vec::new()),
            chunks: Mutex::new(Vec::new()),
            corrupt: AtomicBool::new(false),
            wrong_ticket_size: AtomicU64::new(0),
        });
        let router = wire::FileServiceExt::register(
            files.clone(),
            rpc::router(Handler::Owner {
                owner: owner.clone(),
                allow_proxy: false,
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(server::serve_tcp_service(
            listener,
            rpc::configured_service(router),
            stop.clone(),
        ));
        Self {
            directory,
            owner,
            files,
            url,
            stop,
            task: Some(task),
        }
    }

    fn client(&self) -> Client {
        Client::authenticated_loopback(&self.url, TOKEN).unwrap()
    }

    async fn add_blob(&self, bytes: &[u8]) -> Manifest {
        let source = self.directory.path().join(uuid::Uuid::new_v4().to_string());
        fs::write(&source, bytes).unwrap();
        let store = self.files.store.clone();
        tokio::task::spawn_blocking(move || store.import_file(source))
            .await
            .unwrap()
            .unwrap()
    }

    async fn add_file(&self, bytes: &[u8]) -> (String, Manifest) {
        let manifest = self.add_blob(bytes).await;
        let id = create_file(&self.owner, metadata(&manifest)).await;
        (id, manifest)
    }

    async fn close(mut self) {
        self.files.release();
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        self.owner.close().await.unwrap();
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.files.release();
        self.stop.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn create_file(owner: &Owner, file: ItemFile) -> String {
    let result = owner
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemKind::File,
                title: "file".into(),
                properties: Default::default(),
                file: Some(file),
            }],
        })
        .await
        .unwrap();
    result.created_items["file"].clone()
}

async fn set_file(owner: &Owner, id: &str, file: ItemFile) {
    owner
        .item_apply(ApplyItems {
            space: space(),
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: None,
            mutations: vec![ItemMutation::SetFile {
                item: ItemRef::Id(id.into()),
                file,
            }],
        })
        .await
        .unwrap();
}

async fn pair(owner: &Owner, source: &Source, enabled: bool) {
    let record = PairingRecord {
        id: "source".into(),
        app_id: space().app_id,
        workspace_id: space().workspace_id,
        base_url: source.url.clone(),
        trusted_cert_pem: String::new(),
        bearer_token: TOKEN.into(),
        route: PairingRoute::SshLoopback,
        enabled,
    };
    owner
        .storage_write(move |store| {
            Box::pin(async move {
                store
                    .pairing_save(record)
                    .await
                    .map(|_| ())
                    .map_err(|_| ConnectError::unavailable("fixture pairing could not be saved"))
            })
        })
        .await
        .unwrap();
}

async fn synchronize(source: &Source, target: &Owner) {
    let client = source.client();
    let mut after = 0;
    loop {
        let page = client
            .item_page(PageItems {
                space: space(),
                after,
                limit: 64,
            })
            .await
            .unwrap();
        if !page.entries.is_empty() {
            target
                .item_import(ImportItems {
                    space: space(),
                    entries: page
                        .entries
                        .into_iter()
                        .map(|batch| ItemImport {
                            batch_id: batch.batch_id,
                            bytes: batch.bytes,
                        })
                        .collect(),
                })
                .await
                .unwrap();
        }
        after = page.through;
        if after == page.state.head {
            break;
        }
    }
    client.close().await;
}

async fn target(directory: &Path) -> Arc<Owner> {
    let owner = Owner::open(&format!("sqlite:{}", directory.join("local.db").display()))
        .await
        .unwrap();
    owner
        .attach_files(FileStore::open(directory.join("cas")).unwrap())
        .unwrap();
    owner
}

async fn local_row(owner: &Owner, id: &str) -> Option<LocalFileState> {
    let id = id.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .item_local_file(&space(), &id)
                    .await
                    .map_err(|_| ConnectError::unavailable("fixture local row"))
            })
        })
        .await
        .unwrap()
}

async fn state_where(
    owner: &Arc<Owner>,
    id: &str,
    accept: impl Fn(&LocalFileState) -> bool,
) -> LocalFileState {
    let mut states = owner.item_watch_file(space(), id.into());
    tokio::time::timeout(WAIT, async {
        loop {
            let state = states.next().await.expect("file watch ended").unwrap();
            if accept(&state) {
                return state;
            }
        }
    })
    .await
    .expect("file state did not reach the required boundary")
}

async fn ready(owner: &Arc<Owner>, id: &str, hash: &str) -> LocalFileState {
    state_where(owner, id, |state| {
        state.hash == hash && state.status == LocalFileStatus::Ready
    })
    .await
}

async fn paused(gate: &Gate) {
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .expect("chunk request did not reach gate");
}

#[tokio::test]
async fn metadata_sync_and_remote_read_do_not_select_or_download() {
    let source = Source::open().await;
    let data = bytes(17 * 1024 * 1024 + 23, 1);
    let (id, manifest) = source.add_file(&data).await;
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    let before = owner.item_state(space()).await.unwrap();
    let state = owner.item_file_state(space(), id.clone()).await.unwrap();
    assert_eq!(state.status, LocalFileStatus::Missing);
    assert!(!state.selected);
    assert!(local_row(&owner, &id).await.is_none());
    let ticket = source
        .client()
        .item_open_read(request(&id), 60)
        .await
        .unwrap();
    assert_eq!(ticket.hash, manifest.hash);
    assert_eq!(ticket.size, manifest.size);
    source.files.wrong_ticket_size.store(1, Ordering::SeqCst);
    assert_eq!(
        source
            .client()
            .item_open_read(request(&id), 60)
            .await
            .err()
            .unwrap()
            .code,
        ErrorCode::DataLoss
    );
    source.files.wrong_ticket_size.store(0, Ordering::SeqCst);
    // Leave time for the scheduler's startup and change coalescing, and for one cached heartbeat.
    let mut watch = owner.item_watch_file(space(), id.clone());
    watch.next().await.unwrap().unwrap();
    tokio::time::timeout(WAIT, watch.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    drop(watch);
    assert_eq!(source.files.manifests.load(Ordering::SeqCst), 0);
    assert!(source.files.requested().is_empty());
    assert!(source.files.pages.lock().unwrap().is_empty());
    assert!(
        !directory
            .path()
            .join("cas")
            .join("progress")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(format!("{}.part", manifest.hash))
            .exists()
    );

    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    let state = ready(&owner, &id, &manifest.hash).await;
    assert!(state.selected);
    assert_eq!(state.source_pairing_id.as_deref(), Some("source"));
    assert_eq!(state.verified_bytes, data.len() as u64);
    assert_eq!(*source.files.pages.lock().unwrap(), [(0, 69)]);
    assert_eq!(
        fs::read(owner.item_file_path(space(), id).await.unwrap()).unwrap(),
        data
    );
    assert_eq!(owner.item_state(space()).await.unwrap(), before);
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn local_import_marks_only_verified_bytes_and_preserves_choice() {
    let source = Source::open().await;
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    let data = bytes(701, 2);
    let input = directory.path().join("input");
    fs::write(&input, &data).unwrap();
    let manifest = owner.files().unwrap().import_file(&input).await.unwrap();
    let id = create_file(&owner, metadata(&manifest)).await;
    let initial = owner
        .item_mark_local_ready(space(), id.clone())
        .await
        .unwrap();
    assert_eq!(initial.status, LocalFileStatus::Ready);
    assert!(!initial.selected);
    assert!(initial.source_pairing_id.is_none());
    pair(&owner, &source, true).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    let state = owner
        .item_mark_local_ready(space(), id.clone())
        .await
        .unwrap();
    assert!(state.selected);
    assert_eq!(state.source_pairing_id.as_deref(), Some("source"));

    let mut wrong_size = metadata(&manifest);
    wrong_size.size += 1;
    let wrong_id = create_file(&owner, wrong_size).await;
    assert_eq!(
        owner
            .item_mark_local_ready(space(), wrong_id.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::DataLoss
    );
    assert_ne!(
        owner
            .item_file_state(space(), wrong_id)
            .await
            .unwrap()
            .status,
        LocalFileStatus::Ready
    );

    owner
        .item_select_file(space(), id.clone(), None, false)
        .await
        .unwrap();
    let path = owner.item_file_path(space(), id.clone()).await.unwrap();
    let mut damaged = data;
    damaged[0] ^= 1;
    fs::write(&path, damaged).unwrap();
    assert_eq!(
        owner
            .item_file_path(space(), id.clone())
            .await
            .unwrap_err()
            .code,
        ErrorCode::DataLoss
    );
    let invalid = owner.item_file_state(space(), id.clone()).await.unwrap();
    assert_eq!(invalid.status, LocalFileStatus::Failed);
    assert_eq!(invalid.verified_bytes, 0);
    assert!(!invalid.selected);
    assert_eq!(invalid.source_pairing_id.as_deref(), Some("source"));
    assert!(owner.item_mark_local_ready(space(), id).await.is_err());
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn selection_requires_an_explicit_enabled_source_and_deselection_survives_disable() {
    let source = Source::open().await;
    let (id, _) = source.add_file(b"source validation").await;
    // Selection can be persisted before native files are configured; configuration starts recovery.
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    synchronize(&source, &owner).await;
    assert_eq!(
        owner
            .item_select_file(space(), id.clone(), None, true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        owner
            .item_select_file(space(), id.clone(), Some("missing".into()), true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    pair(&owner, &source, false).await;
    assert_eq!(
        owner
            .item_select_file(space(), id.clone(), Some("source".into()), true)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(local_row(&owner, &id).await.is_none());
    pair(&owner, &source, true).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    pair(&owner, &source, false).await;
    let state = owner
        .item_select_file(space(), id, None, false)
        .await
        .unwrap();
    assert!(!state.selected);
    assert_eq!(state.source_pairing_id.as_deref(), Some("source"));
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn deselect_cancels_and_reselect_downloads_only_the_unverified_suffix() {
    let source = Source::open().await;
    let data = bytes(CHUNK_SIZE * 3 + 17, 3);
    let (id, manifest) = source.add_file(&data).await;
    let gate = source.files.pause(&manifest.hash, 1);
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    paused(&gate).await;
    state_where(&owner, &id, |state| {
        state.verified_bytes == CHUNK_SIZE as u64
    })
    .await;
    owner
        .item_select_file(space(), id.clone(), None, false)
        .await
        .unwrap();
    state_where(&owner, &id, |state| {
        !state.selected && state.status != LocalFileStatus::Downloading
    })
    .await;
    // This queued CAS check also waits behind the cancelled writer. It must not erase the prefix.
    assert!(owner.item_file_path(space(), id.clone()).await.is_err());
    assert_eq!(
        local_row(&owner, &id).await.unwrap().verified_bytes,
        CHUNK_SIZE as u64
    );
    assert_eq!(
        fs::metadata(
            directory
                .path()
                .join("cas")
                .join("progress")
                .join(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(format!("{}.part", manifest.hash))
        )
        .unwrap()
        .len(),
        CHUNK_SIZE as u64
    );
    source.files.release();
    source.files.chunks.lock().unwrap().clear();
    owner
        .item_select_file(space(), id.clone(), None, true)
        .await
        .unwrap();
    ready(&owner, &id, &manifest.hash).await;
    assert_eq!(
        source.files.requested(),
        vec![
            (manifest.hash.clone(), 1),
            (manifest.hash.clone(), 2),
            (manifest.hash.clone(), 3)
        ]
    );
    assert_eq!(
        fs::read(owner.item_file_path(space(), id).await.unwrap()).unwrap(),
        data
    );
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn close_drains_and_reopen_configuration_resumes_persisted_selection() {
    let source = Source::open().await;
    let data = bytes(CHUNK_SIZE * 3 + 29, 4);
    let (id, manifest) = source.add_file(&data).await;
    let gate = source.files.pause(&manifest.hash, 1);
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    paused(&gate).await;
    state_where(&owner, &id, |state| {
        state.verified_bytes == CHUNK_SIZE as u64
    })
    .await;
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    owner.close().await.unwrap();
    assert!(
        owner
            .item_mark_local_ready(space(), id.clone())
            .await
            .is_err()
    );
    let weak = Arc::downgrade(&owner);
    drop(owner);
    assert!(weak.upgrade().is_none());
    let spare = directory.path().join("spare");
    fs::write(&spare, b"the old CAS writer was drained").unwrap();
    FileStore::open(directory.path().join("cas"))
        .unwrap()
        .import_file(spare)
        .unwrap();
    source.files.release();
    source.files.chunks.lock().unwrap().clear();
    let reopened = target(directory.path()).await;
    let state = ready(&reopened, &id, &manifest.hash).await;
    assert!(state.selected);
    assert_eq!(state.source_pairing_id.as_deref(), Some("source"));
    assert_eq!(state.verified_bytes, data.len() as u64);
    assert!(source.files.requested().iter().all(|(_, index)| *index > 0));
    assert_eq!(
        fs::read(reopened.item_file_path(space(), id).await.unwrap()).unwrap(),
        data
    );
    reopened.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn old_hash_completion_cannot_overwrite_new_metadata_or_clear_selection() {
    let source = Source::open().await;
    let (id, old) = source.add_file(&bytes(CHUNK_SIZE + 13, 5)).await;
    let gate = source.files.pause(&old.hash, 1);
    let new_data = bytes(CHUNK_SIZE + 71, 6);
    let new = source.add_blob(&new_data).await;
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    paused(&gate).await;
    set_file(&source.owner, &id, metadata(&new)).await;
    synchronize(&source, &owner).await;
    let changed = owner.item_file_state(space(), id.clone()).await.unwrap();
    assert_eq!(changed.hash, new.hash);
    assert!(changed.selected);
    assert_eq!(changed.source_pairing_id.as_deref(), Some("source"));
    if changed.status == LocalFileStatus::Ready {
        assert_eq!(changed.verified_bytes, new.size);
    }
    source.files.release();
    let state = ready(&owner, &id, &new.hash).await;
    assert_eq!(state.verified_bytes, new.size);
    assert!(state.selected);
    assert_eq!(
        fs::read(owner.item_file_path(space(), id.clone()).await.unwrap()).unwrap(),
        new_data
    );

    // A later SetFile must invalidate the Ready cache and recover without another Select call.
    let third = source.add_blob(b"replacement after Ready").await;
    set_file(&source.owner, &id, metadata(&third)).await;
    synchronize(&source, &owner).await;
    assert!(ready(&owner, &id, &third.hash).await.selected);
    assert_eq!(local_row(&owner, &id).await.unwrap().hash, third.hash);
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn corrupt_network_data_stays_failed_and_retries_with_backoff() {
    let source = Source::open().await;
    let data = bytes(CHUNK_SIZE + 5, 7);
    let (id, manifest) = source.add_file(&data).await;
    source.files.corrupt.store(true, Ordering::SeqCst);
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    let failed = state_where(&owner, &id, |state| state.status == LocalFileStatus::Failed).await;
    assert_eq!(failed.verified_bytes, 0);
    assert!(failed.selected);
    tokio::time::timeout(WAIT, async {
        while source.files.manifests.load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let times = source.files.attempts.lock().unwrap().clone();
    assert!(times[1].duration_since(times[0]) >= Duration::from_secs(1));
    assert!(times[2].duration_since(times[1]) >= Duration::from_secs(2));
    assert!(
        !directory
            .path()
            .join("cas")
            .join("objects")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash)
            .exists()
    );
    source.files.corrupt.store(false, Ordering::SeqCst);
    ready(&owner, &id, &manifest.hash).await;
    assert_eq!(
        fs::read(owner.item_file_path(space(), id).await.unwrap()).unwrap(),
        data
    );
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn startup_revalidates_persisted_ready_and_detects_cas_corruption() {
    let source = Source::open().await;
    let data = bytes(421, 8);
    let (id, manifest) = source.add_file(&data).await;
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    ready(&owner, &id, &manifest.hash).await;
    owner.close().await.unwrap();
    drop(owner);
    let mut damaged = data;
    damaged[0] ^= 1;
    fs::write(
        directory
            .path()
            .join("cas")
            .join("objects")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash),
        damaged,
    )
    .unwrap();
    let owner = target(directory.path()).await;
    let invalid = state_where(&owner, &id, |state| state.status == LocalFileStatus::Failed).await;
    assert!(invalid.selected);
    assert_eq!(invalid.verified_bytes, 0);
    assert!(owner.item_file_path(space(), id).await.is_err());
    owner.close().await.unwrap();
    source.close().await;
}

#[tokio::test]
async fn unexpected_managed_runtime_close_is_fatal_and_retained_by_owner_close() {
    let source = Source::open().await;
    let (id, _) = source.add_file(b"fatal file runtime").await;
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    // Simulate an independently stopped managed worker while the Owner is still accepting work.
    owner.files().unwrap().close().await.unwrap();
    owner
        .item_select_file(space(), id, Some("source".into()), true)
        .await
        .unwrap();
    let failure = tokio::time::timeout(WAIT, owner.item_file_worker_failure())
        .await
        .unwrap();
    assert_eq!(failure.code, ErrorCode::FailedPrecondition);
    assert_eq!(source.files.manifests.load(Ordering::SeqCst), 0);
    for _ in 0..2 {
        assert_eq!(owner.close().await.unwrap_err().code, failure.code);
    }
    source.close().await;
}

#[tokio::test]
async fn remote_manifest_size_must_match_item_before_any_chunk_is_requested() {
    let source = Source::open().await;
    let manifest = source.add_blob(&bytes(CHUNK_SIZE + 3, 9)).await;
    let mut file = metadata(&manifest);
    file.size += 1;
    let id = create_file(&source.owner, file).await;
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    let failed = state_where(&owner, &id, |state| state.status == LocalFileStatus::Failed).await;
    assert_eq!(failed.verified_bytes, 0);
    assert!(source.files.requested().is_empty());
    assert!(
        !directory
            .path()
            .join("cas")
            .join("objects")
            .join(&manifest.hash[..2])
            .join(&manifest.hash[2..4])
            .join(&manifest.hash)
            .exists()
    );
    // Correcting metadata with the same hash must reset this attempt's size/backoff identity.
    set_file(&source.owner, &id, metadata(&manifest)).await;
    synchronize(&source, &owner).await;
    let state = ready(&owner, &id, &manifest.hash).await;
    assert_eq!(state.verified_bytes, manifest.size);
    assert!(state.selected);
    owner.close().await.unwrap();
    source.close().await;
}

fn write_paged_source(path: &Path) -> Manifest {
    let mut file = fs::File::create(path).unwrap();
    let mut digest = blake3::Hasher::new();
    let mut block = vec![0; CHUNK_SIZE];
    for index in 0..260 {
        block.fill((index % 251) as u8);
        file.write_all(&block).unwrap();
        digest.update(&block);
    }
    file.write_all(b"seventeen bytes!!").unwrap();
    digest.update(b"seventeen bytes!!");
    Manifest {
        hash: digest.finalize().to_hex().to_string(),
        size: 65 * 1024 * 1024 + 17,
    }
}

fn verify_large_file(path: &Path, manifest: &Manifest) {
    let mut file = fs::File::open(path).unwrap();
    let mut block = vec![0; CHUNK_SIZE];
    let mut digest = blake3::Hasher::new();
    loop {
        let read = file.read(&mut block).unwrap();
        if read == 0 {
            break;
        }
        digest.update(&block[..read]);
    }
    assert_eq!(file.metadata().unwrap().len(), manifest.size);
    assert_eq!(digest.finalize().to_hex().as_str(), manifest.hash);
}

#[tokio::test]
async fn paged_http_transfer_closes_then_revalidates_bad_prefix_and_resumes() {
    let source = Source::open().await;
    let input = source.directory.path().join("large-source");
    let expected = write_paged_source(&input);
    let store = source.files.store.clone();
    let manifest = tokio::task::spawn_blocking(move || store.import_file(input))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest, expected);
    let id = create_file(&source.owner, metadata(&manifest)).await;
    let gate = source.files.pause(&manifest.hash, 19);
    let directory = tempfile::tempdir().unwrap();
    let owner = target(directory.path()).await;
    pair(&owner, &source, true).await;
    synchronize(&source, &owner).await;
    owner
        .item_select_file(space(), id.clone(), Some("source".into()), true)
        .await
        .unwrap();
    paused(&gate).await;
    let prefix = state_where(&owner, &id, |state| {
        state.verified_bytes >= CHECKPOINT_BYTES
    })
    .await;
    assert_eq!(prefix.verified_bytes, CHUNK_SIZE as u64 + CHECKPOINT_BYTES);
    let partial = directory
        .path()
        .join("cas")
        .join("progress")
        .join(&manifest.hash[..2])
        .join(&manifest.hash[2..4])
        .join(format!("{}.part", manifest.hash));
    tokio::time::timeout(WAIT, async {
        while fs::metadata(&partial).unwrap().len() != (19 * CHUNK_SIZE) as u64 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT, owner.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        fs::metadata(&partial).unwrap().len(),
        (19 * CHUNK_SIZE) as u64
    );
    let closed = FileStore::open(directory.path().join("cas")).unwrap();
    assert!(closed.manifest(&manifest.hash).is_err());
    assert!(closed.manifest_page(&manifest.hash, 0).is_err());
    assert!(closed.chunk(&manifest.hash, 0).is_err());
    assert!(source.files.peak.load(Ordering::SeqCst) <= 8);
    assert_eq!(*source.files.pages.lock().unwrap(), [(0, 256), (256, 5)]);
    drop(owner);

    let mut damaged = fs::OpenOptions::new().write(true).open(&partial).unwrap();
    damaged
        .seek(SeekFrom::Start(CHUNK_SIZE as u64 + 11))
        .unwrap();
    damaged.write_all(&[255]).unwrap();
    damaged.sync_all().unwrap();
    drop(damaged);
    source.files.release();
    tokio::time::timeout(WAIT, async {
        while source.files.active.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    source.files.chunks.lock().unwrap().clear();
    source.files.pages.lock().unwrap().clear();
    source.files.peak.store(0, Ordering::SeqCst);
    let reopened = target(directory.path()).await;
    let state = ready(&reopened, &id, &manifest.hash).await;
    assert!(state.selected);
    assert_eq!(state.verified_bytes, manifest.size);
    assert_eq!(
        source.files.requested(),
        (1..manifest.chunk_count())
            .map(|index| (manifest.hash.clone(), index))
            .collect::<Vec<_>>()
    );
    assert!(source.files.peak.load(Ordering::SeqCst) <= 8);
    verify_large_file(
        &reopened.item_file_path(space(), id).await.unwrap(),
        &manifest,
    );
    reopened.close().await.unwrap();
    assert_eq!(source.files.active.load(Ordering::SeqCst), 0);
    let spare = directory.path().join("spare");
    fs::write(&spare, b"HTTP resume released its writer").unwrap();
    closed.import_file(spare).unwrap();
    source.close().await;
}
