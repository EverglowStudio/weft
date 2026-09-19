mod extended;
mod report;

pub use report::run;
use report::{Sample, Timer};

use futures::{StreamExt, future::BoxFuture, stream::BoxStream};
use serde_json::{Value, json};
use std::{
    error::Error,
    fs,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{
    ConnectError,
    client::Client,
    files::{
        CHUNK_SIZE, FileClient, FileError, FileRemote, FileResult, FileStore, Manifest,
        ManifestPage, Transfer, TransferPhase,
    },
    items::*,
    lan::{self, AccessConfig},
    proto::weft::{items::v1 as peer, jobs::v1 as job},
    service::Owner,
    transport::Transport,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const FILE_FIXTURE_BYTES: u64 = 8 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(30);
const TOKEN: &str = "quality-fixture-only-0123456789abcdef";

fn require(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

async fn matching<T>(
    states: &mut BoxStream<'static, std::result::Result<T, ConnectError>>,
    predicate: impl Fn(&T) -> bool,
) -> Result<T> {
    loop {
        let value = states
            .next()
            .await
            .ok_or_else(|| std::io::Error::other("state stream ended early"))??;
        if predicate(&value) {
            return Ok(value);
        }
    }
}

async fn idle(owner: &Owner) {
    while owner.stats.calls.load(Ordering::Relaxed) != 0
        || owner.stats.watches.load(Ordering::Relaxed) != 0
    {
        tokio::task::yield_now().await;
    }
}

fn owner_resources(owners: &[&Owner], clients: &[&Client]) -> Result<Value> {
    let owner_calls: u32 = owners
        .iter()
        .map(|o| o.stats.calls.load(Ordering::Relaxed))
        .sum();
    let owner_watches: u32 = owners
        .iter()
        .map(|o| o.stats.watches.load(Ordering::Relaxed))
        .sum();
    let client_calls: u32 = clients
        .iter()
        .map(|c| c.stats.calls.load(Ordering::Relaxed))
        .sum();
    let client_watches: u32 = clients
        .iter()
        .map(|c| c.stats.watches.load(Ordering::Relaxed))
        .sum();
    let buffered_bytes: u64 = owners
        .iter()
        .map(|o| o.stats.buffered.load(Ordering::Relaxed))
        .sum::<u64>()
        + clients
            .iter()
            .map(|c| c.stats.buffered.load(Ordering::Relaxed))
            .sum::<u64>();
    let closed = owners.iter().all(|o| o.lifetime().is_cancelled())
        && clients.iter().all(|c| c.lifetime().is_cancelled());
    let zero = owner_calls == 0
        && owner_watches == 0
        && client_calls == 0
        && client_watches == 0
        && buffered_bytes == 0;
    require(zero && closed, "owner/client resources did not close")?;
    Ok(
        json!({"resources_zero": zero, "lifetimes_closed": closed, "owner_calls": owner_calls,
        "owner_watches": owner_watches, "client_calls": client_calls, "client_watches": client_watches,
        "buffered_bytes": buffered_bytes}),
    )
}

fn item_key(key: &ItemBodyKey) -> GetItem {
    GetItem {
        space: key.space.clone(),
        item_id: key.item_id.clone(),
    }
}

async fn create_document(client: &Client, name: &str, title: &str) -> Result<ItemBodyKey> {
    let space = ItemSpaceKey {
        app_id: "aster".into(),
        workspace_id: "quality".into(),
    };
    let created = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: format!("create-{name}"),
            expected_version: None,
            mutations: vec![ItemMutation::Create {
                temp_id: name.into(),
                kind: ItemKind::Document,
                title: title.into(),
                properties: Default::default(),
                file: None,
            }],
        })
        .await?;
    require(
        created.receipt.durable
            && created.receipt.applied
            && !created.receipt.duplicate
            && created.state.pending == 0,
        "document Item creation was not durable",
    )?;
    let id = created
        .created_items
        .get(name)
        .ok_or("missing document Item ID")?
        .clone();
    Ok(ItemBodyKey { space, item_id: id })
}

fn body_text(snapshot: &ItemBodySnapshot) -> Result<&str> {
    require(
        snapshot.state.availability == ItemBodyAvailability::Ready && snapshot.state.pending == 0,
        "body is not ready",
    )?;
    snapshot
        .text
        .as_deref()
        .ok_or_else(|| "ready body is missing text".into())
}

fn require_title(item: &Item, key: &ItemBodyKey, title: &str) -> Result<()> {
    require(
        item.summary.id == key.item_id
            && item.summary.kind == ItemKind::Document
            && item.summary.alive
            && item.summary.title == title
            && item.body_ref.as_deref() == Some(key.item_id.as_str()),
        "document title or identity differs",
    )
}

async fn document_sample() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let database = format!("sqlite:{}", directory.path().join("document.db").display());
    let writer_owner = Owner::open(&database).await?;
    let reader_owner = Owner::open(&database).await?;
    let writer = Client::direct(writer_owner.clone());
    // Watches share the writer's invalidation stream; the second Owner checks SQL.
    let reader = Client::direct(writer_owner.clone());
    let key = create_document(&writer, "persistent", "Initial title").await?;
    let metadata = writer.item_snapshot(item_key(&key)).await?;
    let mut states = reader.item_body_watch(key.clone());
    let initial = matching(&mut states, |s| s.state.head == 1).await?;
    require(body_text(&initial)?.is_empty(), "new body was not empty")?;
    let mut timer = Timer::new();
    let title = writer
        .item_apply(ApplyItems {
            space: key.space.clone(),
            command_id: "edit-title".into(),
            expected_version: Some(metadata.state.applied_version),
            mutations: vec![ItemMutation::SetTitle {
                item: ItemRef::Id(key.item_id.clone()),
                title: "Persistent title".into(),
            }],
        })
        .await?;
    require(
        title.receipt.durable
            && title.receipt.applied
            && !title.receipt.duplicate
            && title.state.pending == 0
            && title.receipt.sequence == title.state.head,
        "title edit was not durable",
    )?;
    let ack = writer
        .item_body_edit(EditItemBody {
            key: key.clone(),
            command_id: "edit".into(),
            expected_version: Some(initial.state.applied_version),
            text: "SQLite document visible to another session 🦀\n".repeat(32),
        })
        .await?;
    require(
        ack.receipt.durable
            && ack.receipt.applied
            && !ack.receipt.duplicate
            && ack.snapshot.state.head == 2
            && ack.receipt.sequence == ack.snapshot.state.head
            && ack.snapshot.state.key == key
            && body_text(&ack.snapshot)?
                == "SQLite document visible to another session 🦀\n".repeat(32),
        "body edit was not durably acknowledged",
    )?;
    timer.mark("edit_durable")?;
    let visible = matching(&mut states, |s| s.state.head == 2).await?;
    require(
        ack.snapshot == visible,
        "another session did not observe body edit",
    )?;
    require_title(
        &reader.item_get(item_key(&key)).await?,
        &key,
        "Persistent title",
    )?;
    timer.mark("watch_visible")?;
    require(
        reader_owner.item_body_get(key.clone()).await? == visible,
        "independent SQLite body visibility failed",
    )?;
    require_title(
        &reader_owner.item_get(item_key(&key)).await?,
        &key,
        "Persistent title",
    )?;
    timer.mark("independent_sqlite_query")?;
    reader.close().await;
    require(
        states.next().await.is_none(),
        "body watch survived client close",
    )?;
    writer.close().await;
    idle(&reader_owner).await;
    idle(&writer_owner).await;
    reader_owner.close().await?;
    writer_owner.close().await?;
    timer.mark("client_owner_close")?;
    let reopened = Owner::open(&database).await?;
    require(
        reopened.item_body_get(key.clone()).await? == visible,
        "body edit did not survive reopen",
    )?;
    require_title(
        &reopened.item_get(item_key(&key)).await?,
        &key,
        "Persistent title",
    )?;
    reopened.close().await?;
    timer.mark("reopen_verify_close")?;
    let mut resources = owner_resources(
        &[&writer_owner, &reader_owner, &reopened],
        &[&writer, &reader],
    )?;
    resources["measurement_contract"] = json!({"id": "item-body-visible-v2",
        "before_timing": "explicit Item creation and empty independent body initialization",
        "edit_durable": "one organization title write plus one independent body write",
        "body_initial_head": 1, "body_final_head": 2,
        "historical_comparability": "different API, seed and two-write title/body boundary; do not directly compare old DocumentService percentages"});
    timer.finish(resources)
}

struct Node {
    owner: Arc<Owner>,
    client: Client,
    url: String,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}
impl Node {
    async fn open(database: &str, files: Option<FileStore>) -> Result<Self> {
        let owner = Owner::open(database).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let stop = CancellationToken::new();
        let mut access = AccessConfig::new(TOKEN)?;
        if let Some(files) = files {
            access = access.with_files(files);
        }
        let task = tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner.clone(),
            stop.clone(),
            access,
        ));
        let client = Client::authenticated_loopback(&url, TOKEN)?;
        let node = Self {
            owner,
            client,
            url,
            stop,
            task: Some(task),
        };
        node.client.job_node(job::NodeRequest::default()).await?;
        Ok(node)
    }
    async fn close(mut self) -> Result<Value> {
        self.client.close().await;
        idle(&self.owner).await;
        self.owner.close().await?;
        self.stop.cancel();
        self.task
            .take()
            .ok_or_else(|| std::io::Error::other("missing server task"))?
            .await??;
        let mut resources = owner_resources(&[&self.owner], &[&self.client])?;
        resources["server_joined"] = json!(true);
        Ok(resources)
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

async fn cancel_sample() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let node = Node::open(
        &format!("sqlite:{}", directory.path().join("jobs.db").display()),
        None,
    )
    .await?;
    node.owner.start_job_workers(1).await?;
    let target = node
        .client
        .job_node(job::NodeRequest::default())
        .await?
        .node_id;
    let key = job::JobKey {
        namespace: "quality".into(),
        command_id: "cancel".into(),
        ..Default::default()
    };
    node.client
        .job_submit(job::SubmitJobRequest {
            key: Some(key.clone()).into(),
            target_node: target,
            steps: 60,
            step_ms: 1000,
            ..Default::default()
        })
        .await?;
    let mut states = node.client.job_watch(key.clone());
    matching(&mut states, |s| s.state == "running").await?;
    let mut timer = Timer::new();
    node.client.job_cancel(key).await?;
    timer.mark("cancel_ack")?;
    let cancelled = matching(&mut states, |s| s.state == "cancelled").await?;
    require(
        cancelled.completed_steps < cancelled.steps && cancelled.result.is_empty(),
        "job completed instead of cancelling",
    )?;
    timer.mark("cancelled_observed")?;
    node.client.close().await;
    require(
        states.next().await.is_none(),
        "job watch survived client close",
    )?;
    timer.mark("client_watch_close")?;
    let resources = node.close().await?;
    timer.mark("owner_server_close")?;
    timer.finish(resources)
}

// Every manifest/chunk uses real Connect HTTP. The gate holds an already
// fetched second chunk before delivery to Transfer, making cancellation at
// a durable one-chunk prefix reproducible without scheduler-dependent sleeps.
struct ObservedRemote {
    inner: FileClient,
    pause: bool,
    reached: Notify,
    active: AtomicU32,
    bytes: AtomicU64,
    first_chunk: AtomicU64,
    first_chunk_roundtrip_us: AtomicU64,
}
impl ObservedRemote {
    fn new(inner: FileClient, pause: bool) -> Arc<Self> {
        Arc::new(Self {
            inner,
            pause,
            reached: Notify::new(),
            active: AtomicU32::new(0),
            bytes: AtomicU64::new(0),
            first_chunk: AtomicU64::new(u64::MAX),
            first_chunk_roundtrip_us: AtomicU64::new(u64::MAX),
        })
    }
}
struct Active<'a>(&'a AtomicU32);
impl<'a> Active<'a> {
    fn new(value: &'a AtomicU32) -> Self {
        value.fetch_add(1, Ordering::Relaxed);
        Self(value)
    }
}
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
impl FileRemote for ObservedRemote {
    fn manifest<'a>(&'a self, hash: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            let _active = Active::new(&self.active);
            self.inner.manifest(hash).await
        })
    }
    fn manifest_page<'a>(
        &'a self,
        hash: &'a str,
        start: u64,
    ) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async move {
            let _active = Active::new(&self.active);
            self.inner.manifest_page(hash, start).await
        })
    }
    fn chunk<'a>(&'a self, hash: &'a str, index: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async move {
            let _active = Active::new(&self.active);
            let first = self.first_chunk.compare_exchange(
                u64::MAX,
                index,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            let started = Instant::now();
            let bytes = self.inner.chunk(hash, index).await?;
            if first.is_ok() {
                self.first_chunk_roundtrip_us.store(
                    started.elapsed().as_micros().min(u128::from(u64::MAX - 1)) as u64,
                    Ordering::Relaxed,
                );
            }
            self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
            if self.pause && index == 1 {
                self.reached.notify_one();
                return futures::future::pending().await;
            }
            Ok(bytes)
        })
    }
}

async fn file_sample() -> Result<Sample> {
    let directory = tempfile::tempdir()?;
    let source_path = directory.path().join("source");
    let bytes: Vec<_> = (0..FILE_FIXTURE_BYTES)
        .map(|i| ((i * 13 + i / 251) % 256) as u8)
        .collect();
    fs::write(&source_path, &bytes)?;
    let source = FileStore::open(directory.path().join("source-cas"))?;
    let manifest = source.import_file(&source_path)?;
    require(
        manifest.size == FILE_FIXTURE_BYTES,
        "file scenario must use exactly eight MiB",
    )?;
    let node = Node::open(
        &format!("sqlite:{}", directory.path().join("files.db").display()),
        Some(source),
    )
    .await?;
    let config = connectrpc::client::ClientConfig::new(node.url.parse()?)
        .with_protocol(connectrpc::Protocol::Connect)
        .with_default_header(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {TOKEN}"))?,
        );
    let remote = FileClient::new(
        Transport::Http(connectrpc::client::HttpClient::plaintext()),
        config,
    );
    let full = ObservedRemote::new(remote.clone(), false);
    let partial = ObservedRemote::new(remote.clone(), true);
    let resumed = ObservedRemote::new(remote, false);
    let mut timer = Timer::new();
    let download_started = Instant::now();
    let full_transfer = Transfer::download(
        FileStore::open(directory.path().join("full"))?,
        full.clone(),
        &manifest.hash,
    )?;
    let full_states = full_transfer.states();
    let full_path = full_transfer.wait().await?;
    let download_ms = download_started.elapsed().as_secs_f64() * 1000.0;
    timer.mark("full_download_ready")?;
    require(
        full_states.borrow().phase == TransferPhase::Ready && full_states.has_changed().is_err(),
        "full transfer task is not finished",
    )?;
    require(
        fs::read(full_path)? == bytes,
        "full transfer content mismatch",
    )?;

    timer.mark("full_content_verify")?;
    let destination = directory.path().join("resumed");
    let transfer = Transfer::download(
        FileStore::open(&destination)?,
        partial.clone(),
        &manifest.hash,
    )?;
    let mut states = transfer.states();
    partial.reached.notified().await;
    while states.borrow_and_update().verified_bytes != CHUNK_SIZE as u64 {
        states.changed().await?;
    }
    require(
        states.borrow().verified_bytes == CHUNK_SIZE as u64,
        "cancellation gate did not retain one durable chunk",
    )?;
    timer.mark("partial_durable_prefix")?;
    transfer.cancel();
    require(
        matches!(transfer.wait().await, Err(FileError::Cancelled)),
        "transfer did not report cancellation",
    )?;
    require(
        states.borrow().phase == TransferPhase::Cancelled && states.has_changed().is_err(),
        "cancelled transfer task is still alive",
    )?;
    require(
        fs::metadata(
            destination
                .join("progress")
                .join(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(format!("{}.part", manifest.hash)),
        )?
        .len()
            == CHUNK_SIZE as u64,
        "cancelled prefix was not persisted",
    )?;
    require(
        partial.active.load(Ordering::Relaxed) == 0,
        "cancelled request was not released",
    )?;

    timer.mark("cancel_join_verify")?;
    let transfer = Transfer::download(
        FileStore::open(&destination)?,
        resumed.clone(),
        &manifest.hash,
    )?;
    let resumed_states = transfer.states();
    let path = transfer.wait().await?;
    require(
        resumed_states.borrow().phase == TransferPhase::Ready
            && resumed_states.has_changed().is_err(),
        "resumed transfer task is not finished",
    )?;
    require(fs::read(path)? == bytes, "resumed file content mismatch")?;
    require(
        resumed.first_chunk.load(Ordering::Relaxed) == 1,
        "resume fetched the durable prefix again",
    )?;
    require(
        resumed.bytes.load(Ordering::Relaxed) == FILE_FIXTURE_BYTES - CHUNK_SIZE as u64,
        "resume did not fetch exactly the missing suffix",
    )?;
    timer.mark("resume_suffix_verify")?;
    // A fresh completed transfer must reacquire/release the file writer lock
    // and use the verified on-disk result without another remote request.
    let bytes_before = resumed.bytes.load(Ordering::Relaxed);
    Transfer::download(
        FileStore::open(&destination)?,
        resumed.clone(),
        &manifest.hash,
    )?
    .wait()
    .await?;
    require(
        resumed.bytes.load(Ordering::Relaxed) == bytes_before,
        "completed transfer fetched remote chunks",
    )?;
    timer.mark("completed_reopen_verify")?;
    let active = full.active.load(Ordering::Relaxed)
        + partial.active.load(Ordering::Relaxed)
        + resumed.active.load(Ordering::Relaxed);
    require(active == 0, "file request resources did not return to zero")?;
    let payload_bytes = full.bytes.load(Ordering::Relaxed)
        + partial.bytes.load(Ordering::Relaxed)
        + resumed.bytes.load(Ordering::Relaxed);
    let first_chunk_us = full.first_chunk_roundtrip_us.load(Ordering::Relaxed);
    require(
        first_chunk_us != u64::MAX,
        "first HTTP chunk was not observed",
    )?;
    drop((full, partial, resumed));
    let mut resources = node.close().await?;
    resources["file_requests"] = json!(active);
    resources["transfer_tasks_joined"] = json!(true);
    resources["writer_lock_reacquired"] = json!(true);
    resources["file_bytes"] = json!(FILE_FIXTURE_BYTES);
    resources["http_chunk_payload_bytes"] = json!(payload_bytes);
    resources["resume_prefix_bytes"] = json!(CHUNK_SIZE);
    timer.mark("owner_server_close")?;
    let mut sample = timer.finish(resources)?;
    sample.metrics.insert(
        "full_first_chunk_roundtrip_ms".into(),
        first_chunk_us as f64 / 1000.0,
    );
    sample.metrics.insert(
        "full_download_mib_per_second".into(),
        (FILE_FIXTURE_BYTES as f64 / 1_048_576.0) / (download_ms / 1000.0),
    );
    Ok(sample)
}
