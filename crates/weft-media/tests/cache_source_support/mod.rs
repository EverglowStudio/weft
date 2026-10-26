use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use http::{Request, Response, StatusCode, header};
use http_body::{Body, Frame, SizeHint};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    convert::Infallible,
    fs::{self, File},
    io::Write,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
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
    client::Client,
    file_http::{FILE_HTTP_PREFIX, FileHttp, FileHttpBody, connect_body},
    files::{self, CHUNK_SIZE, FileError, FileStore, Manifest},
};
use weft_file_cache::{CacheLimits, FileCache};
use weft_media::{CacheSource, CancellationToken, MediaResult, Representation};
use weft_storage::{
    Store,
    items::{
        ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey, LocalFileFact,
        LocalFileStatus,
    },
};

pub const DEADLINE: Duration = Duration::from_secs(10);
const PAIRING: &str = "m12-cache-contract-pairing-token-only";

/// Fresh disk SQLite contains actual imported CAS identities, not fabricated DTO hashes.
pub struct Fixture {
    pub root: tempfile::TempDir,
    pub database: Store,
    pub files: FileStore,
    pub manifest: Manifest,
    pub space: ItemSpaceKey,
    pub item: String,
}

impl Fixture {
    pub async fn new(size: usize) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().to_owned();
        let (files, manifest) = tokio::task::spawn_blocking(move || {
            let input = path.join("input");
            let mut writer = File::create(&input).unwrap();
            for start in (0..size).step_by(CHUNK_SIZE) {
                writer
                    .write_all(&pattern(start, (start + CHUNK_SIZE).min(size)))
                    .unwrap();
            }
            writer.sync_all().unwrap();
            drop(writer);
            let files = FileStore::open(path.join("cas")).unwrap();
            let manifest = files.import_file(&input).unwrap();
            (files, manifest)
        })
        .await
        .unwrap();
        let database = Store::open(&format!(
            "sqlite:{}",
            root.path().join("library.sqlite").display()
        ))
        .await
        .unwrap();
        let space = ItemSpaceKey {
            app_id: "media-contract".into(),
            workspace_id: "m12-cache-source".into(),
        };
        let created = database
            .item_mutate(
                &space,
                "import",
                None,
                &[ItemMutation::Create {
                    types: vec!["weft:file".into()],
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    title: "media".into(),
                    properties: Default::default(),
                    file: Some(item_file(&manifest)),
                }],
            )
            .await
            .unwrap();
        let item = created.created_items["file"].clone();
        let (ready, changed) = database
            .item_record_file_fact(
                &space,
                &item,
                &LocalFileFact {
                    hash: manifest.hash.clone(),
                    size: manifest.size,
                    status: LocalFileStatus::Ready,
                    verified_bytes: manifest.size,
                },
                false,
            )
            .await
            .unwrap();
        assert!(changed);
        assert_eq!(ready.unwrap().status, LocalFileStatus::Ready);
        Self {
            root,
            database,
            files,
            manifest,
            space,
            item,
        }
    }

    pub async fn snapshot(&self) -> Manifest {
        let file = self
            .database
            .item_get(&self.space, &self.item)
            .await
            .unwrap()
            .unwrap()
            .summary
            .file
            .unwrap();
        Manifest {
            hash: file.hash,
            size: file.size,
        }
    }

    pub async fn replace(&self) -> Manifest {
        let files = self.files.clone();
        let input = self.root.path().join("replacement");
        let next = tokio::task::spawn_blocking(move || {
            fs::write(&input, b"new independently imported content").unwrap();
            files.import_file(input).unwrap()
        })
        .await
        .unwrap();
        self.database
            .item_mutate(
                &self.space,
                "replace",
                None,
                &[ItemMutation::SetFile {
                    item: ItemRef::Id(self.item.clone()),
                    file: item_file(&next),
                }],
            )
            .await
            .unwrap();
        next
    }

    pub async fn cache(&self) -> Arc<FileCache> {
        let root = self.root.path().join("cache");
        Arc::new(
            tokio::task::spawn_blocking(move || {
                FileCache::open(root, CacheLimits::default()).unwrap()
            })
            .await
            .unwrap(),
        )
    }

    pub async fn local(
        &self,
        cache: &Arc<FileCache>,
        representation: Representation,
    ) -> MediaResult<CacheSource> {
        let (files, cache, manifest) = (self.files.clone(), cache.clone(), self.snapshot().await);
        tokio::task::spawn_blocking(move || {
            let reader = files.open_reader(&manifest.hash).unwrap();
            assert_eq!(reader.manifest(), &manifest);
            CacheSource::new(cache.open_local(reader).unwrap(), representation)
        })
        .await
        .unwrap()
    }

    pub async fn close(self) {
        self.database.close().await.unwrap();
    }
}

fn item_file(manifest: &Manifest) -> ItemFile {
    ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    }
}

pub fn pattern(start: usize, end: usize) -> Vec<u8> {
    (start..end)
        .map(|i| ((i % 251 + (i / CHUNK_SIZE) * 17) % 251) as u8)
        .collect()
}

pub async fn remote(
    cache: &Arc<FileCache>,
    manifest: Manifest,
    client: Client,
    representation: Representation,
    ttl: u32,
) -> CacheSource {
    let cache = cache.clone();
    tokio::task::spawn_blocking(move || {
        CacheSource::new(
            cache.open_remote(manifest, client, ttl).unwrap(),
            representation,
        )
        .unwrap()
    })
    .await
    .unwrap()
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
}

#[derive(Default)]
pub struct Probe {
    pub controls: AtomicUsize,
    pub tickets: AtomicUsize,
    pub unauthorized: AtomicUsize,
    pub active: AtomicUsize,
    pub ranges: Mutex<Vec<(String, u64, u64)>>,
    pub statuses: Mutex<Vec<u16>>,
    gate: Mutex<Option<(u64, Arc<BodyGate>)>>,
}

impl Probe {
    pub fn gate(&self, index: u64) -> Arc<BodyGate> {
        let gate = Arc::new(BodyGate::default());
        *self.gate.lock().unwrap() = Some((index, gate.clone()));
        gate
    }
}

/// The real FileService and FileHttp on authenticated TCP; no mock file RPC.
/// A gate can delay actual body delivery without replacing its bytes or headers.
pub struct Server {
    pub origin: String,
    pub client: Client,
    pub probe: Arc<Probe>,
    stop: CancellationToken,
    worker: Option<JoinHandle<()>>,
}

impl Server {
    pub async fn start(files: FileStore) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        let client = Client::authenticated_loopback(&origin, PAIRING).unwrap();
        let probe = Arc::new(Probe::default());
        let state = probe.clone();
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let http = FileHttp::new(files.clone());
        let rpc = files::service_with_http(files, http.clone());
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
                        connections.spawn(async move {
                            let service = service_fn(move |request: Request<Incoming>| {
                                let (http, rpc, probe) = (http.clone(), rpc.clone(), probe.clone());
                                async move {
                                    let authorization = format!("Bearer {PAIRING}");
                                    if request.headers().get(header::AUTHORIZATION).and_then(|value| value.to_str().ok()) != Some(authorization.as_str()) {
                                        probe.unauthorized.fetch_add(1, Ordering::AcqRel);
                                        return Ok::<_, Infallible>(unauthorized());
                                    }
                                    let response = if request.uri().path().starts_with(FILE_HTTP_PREFIX) {
                                        range_response(&http, request, probe).await
                                    } else {
                                        probe.controls.fetch_add(1, Ordering::AcqRel);
                                        if request.uri().path().ends_with("/OpenRead") {
                                            probe.tickets.fetch_add(1, Ordering::AcqRel);
                                        }
                                        rpc.oneshot(request).await.unwrap().map(connect_body)
                                    };
                                    Ok::<_, Infallible>(response)
                                }
                            });
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let connection = builder.serve_connection(TokioIo::new(socket), service);
                            tokio::pin!(connection);
                            tokio::select! {
                                _ = &mut connection => {},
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
            origin,
            client,
            probe,
            stop,
            worker: Some(worker),
        }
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

fn unauthorized() -> Response<FileHttpBody> {
    let mut response = Response::new(
        Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    response
}

async fn range_response(
    http: &FileHttp,
    request: Request<Incoming>,
    probe: Arc<Probe>,
) -> Response<FileHttpBody> {
    let range = request.headers()[header::RANGE].to_str().unwrap();
    let (start, end) = range
        .strip_prefix("bytes=")
        .unwrap()
        .split_once('-')
        .unwrap();
    let (start, end): (u64, u64) = (start.parse().unwrap(), end.parse().unwrap());
    let hash = request
        .uri()
        .path()
        .strip_prefix(FILE_HTTP_PREFIX)
        .unwrap()
        .to_owned();
    assert_eq!(request.headers()[header::IF_MATCH], format!("\"{hash}\""));
    assert_eq!(request.headers()[header::ACCEPT_ENCODING], "identity");
    // Never record capabilities, authorization, or request query strings.
    probe.ranges.lock().unwrap().push((hash, start, end));
    let response = http.handle(request).await;
    probe
        .statuses
        .lock()
        .unwrap()
        .push(response.status().as_u16());
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return response;
    }
    let gate = probe
        .gate
        .lock()
        .unwrap()
        .as_ref()
        .filter(|(index, _)| *index == start / CHUNK_SIZE as u64)
        .map(|(_, gate)| gate.clone());
    probe.active.fetch_add(1, Ordering::AcqRel);
    response.map(|body| {
        WireBody {
            body,
            probe,
            gate,
            waiting: None,
            remainder: None,
            remaining: end - start + 1,
            started: false,
        }
        .boxed_unsync()
    })
}

struct WireBody {
    body: FileHttpBody,
    probe: Arc<Probe>,
    gate: Option<Arc<BodyGate>>,
    waiting: Option<BoxFuture<'static, ()>>,
    remainder: Option<Bytes>,
    remaining: u64,
    started: bool,
}

impl Body for WireBody {
    type Data = Bytes;
    type Error = FileError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, FileError>>> {
        let this = self.get_mut();
        if this.remaining == 0 {
            return Poll::Ready(None);
        }
        if let Some(waiting) = &mut this.waiting {
            if std::future::Future::poll(waiting.as_mut(), cx).is_pending() {
                return Poll::Pending;
            }
            this.waiting = None;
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
            if let Some(gate) = &this.gate {
                let prefix = data.split_to(1);
                this.remainder = Some(data);
                data = prefix;
                gate.entered.cancel();
                let release = gate.release.clone();
                this.waiting = Some(async move { release.cancelled().await }.boxed());
            }
        }
        this.remaining -= data.len() as u64;
        Poll::Ready(Some(Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.remaining == 0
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
