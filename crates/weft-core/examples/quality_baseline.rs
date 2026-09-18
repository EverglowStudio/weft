//! Optional bounded E2E measurements; no timing thresholds or benchmark harness.
//! Run: cargo run --example quality_baseline --profile profiling --locked -- 3

#[cfg(not(target_arch = "wasm32"))]
mod native {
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
            CHUNK_SIZE, FileClient, FileError, FileRemote, FileResult, FileStore, MAX_FILE_SIZE,
            Manifest, Transfer, TransferPhase,
        },
        lan::{self, AccessConfig},
        proto::weft::{documents::v1 as doc, jobs::v1 as job},
        service::Owner,
        transport::Transport,
    };

    type Result<T> = std::result::Result<T, Box<dyn Error>>;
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

    async fn document_sample() -> Result<(f64, Value)> {
        let directory = tempfile::tempdir()?;
        let database = format!("sqlite:{}", directory.path().join("document.db").display());
        let writer_owner = Owner::open(&database).await?;
        let reader_owner = Owner::open(&database).await?;
        let writer = Client::direct(writer_owner.clone());
        // SQLite sessions share one Owner's invalidation stream. A separate
        // read-only Owner below verifies committed visibility by explicit query;
        // SQLite does not promise cross-Owner document watch notifications.
        let reader = Client::direct(writer_owner.clone());
        let key = doc::DocumentKey {
            app_id: "aster".into(),
            workspace_id: "quality".into(),
            document_id: "persistent".into(),
            ..Default::default()
        };
        let mut states = reader.doc_watch(key.clone());
        let initial = matching(&mut states, |s| s.head == 0).await?;
        let started = Instant::now();
        let ack = writer
            .doc_edit(doc::EditRequest {
                key: Some(key.clone()).into(),
                command_id: "edit".into(),
                expected_version: initial.version,
                title: "Persistent title".into(),
                text: "SQLite document visible to another session 🦀\n".repeat(32),
                ..Default::default()
            })
            .await?;
        require(
            ack.durable && ack.applied && !ack.duplicate,
            "edit was not durably acknowledged",
        )?;
        let visible = matching(&mut states, |s| s.head == 1).await?;
        require(
            ack.snapshot.as_option() == Some(&visible),
            "another session did not observe the edit",
        )?;
        require(
            reader_owner.doc_query(key.clone()).await? == visible,
            "independent SQLite session did not observe the committed edit",
        )?;
        reader.close().await;
        require(
            states.next().await.is_none(),
            "document watch survived client close",
        )?;
        writer.close().await;
        idle(&reader_owner).await;
        idle(&writer_owner).await;
        reader_owner.close().await?;
        writer_owner.close().await?;
        let reopened = Owner::open(&database).await?;
        require(
            reopened.doc_query(key).await? == visible,
            "edit did not survive database reopen",
        )?;
        reopened.close().await?;
        let elapsed = started.elapsed().as_secs_f64() * 1000.0;
        let resources = owner_resources(
            &[&writer_owner, &reader_owner, &reopened],
            &[&writer, &reader],
        )?;
        Ok((elapsed, resources))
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

    async fn cancel_sample() -> Result<(f64, Value)> {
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
        let started = Instant::now();
        node.client.job_cancel(key).await?;
        let cancelled = matching(&mut states, |s| s.state == "cancelled").await?;
        require(
            cancelled.completed_steps < cancelled.steps && cancelled.result.is_empty(),
            "job completed instead of cancelling",
        )?;
        node.client.close().await;
        require(
            states.next().await.is_none(),
            "job watch survived client close",
        )?;
        let resources = node.close().await?;
        Ok((started.elapsed().as_secs_f64() * 1000.0, resources))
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
        first_chunk: AtomicU32,
    }
    impl ObservedRemote {
        fn new(inner: FileClient, pause: bool) -> Arc<Self> {
            Arc::new(Self {
                inner,
                pause,
                reached: Notify::new(),
                active: AtomicU32::new(0),
                bytes: AtomicU64::new(0),
                first_chunk: AtomicU32::new(u32::MAX),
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
        fn chunk<'a>(&'a self, hash: &'a str, index: u32) -> BoxFuture<'a, FileResult<Vec<u8>>> {
            Box::pin(async move {
                let _active = Active::new(&self.active);
                let _ = self.first_chunk.compare_exchange(
                    u32::MAX,
                    index,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
                let bytes = self.inner.chunk(hash, index).await?;
                self.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
                if self.pause && index == 1 {
                    self.reached.notify_one();
                    return futures::future::pending().await;
                }
                Ok(bytes)
            })
        }
    }

    async fn file_sample() -> Result<(f64, Value)> {
        let directory = tempfile::tempdir()?;
        let source_path = directory.path().join("source");
        let bytes: Vec<_> = (0..MAX_FILE_SIZE)
            .map(|i| ((i * 13 + i / 251) % 256) as u8)
            .collect();
        fs::write(&source_path, &bytes)?;
        let source = FileStore::open(directory.path().join("source-cas"))?;
        let manifest = source.import_file(&source_path)?;
        require(
            manifest.size == 8 * 1024 * 1024,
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
        let started = Instant::now();
        let full_transfer = Transfer::download(
            FileStore::open(directory.path().join("full"))?,
            full.clone(),
            &manifest.hash,
        )?;
        let full_states = full_transfer.states();
        let full_path = full_transfer.wait().await?;
        require(
            full_states.borrow().phase == TransferPhase::Ready
                && full_states.has_changed().is_err(),
            "full transfer task is not finished",
        )?;
        require(
            fs::read(full_path)? == bytes,
            "full transfer content mismatch",
        )?;

        let destination = directory.path().join("resumed");
        let transfer = Transfer::download(
            FileStore::open(&destination)?,
            partial.clone(),
            &manifest.hash,
        )?;
        let states = transfer.states();
        partial.reached.notified().await;
        require(
            states.borrow().verified_bytes == CHUNK_SIZE as u64,
            "cancellation gate did not retain one durable chunk",
        )?;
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
            fs::metadata(destination.join(format!("{}.part", manifest.hash)))?.len()
                == CHUNK_SIZE as u64,
            "cancelled prefix was not persisted",
        )?;
        require(
            partial.active.load(Ordering::Relaxed) == 0,
            "cancelled request was not released",
        )?;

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
            resumed.bytes.load(Ordering::Relaxed) == MAX_FILE_SIZE - CHUNK_SIZE as u64,
            "resume did not fetch exactly the missing suffix",
        )?;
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
        let active = full.active.load(Ordering::Relaxed)
            + partial.active.load(Ordering::Relaxed)
            + resumed.active.load(Ordering::Relaxed);
        require(active == 0, "file request resources did not return to zero")?;
        let payload_bytes = full.bytes.load(Ordering::Relaxed)
            + partial.bytes.load(Ordering::Relaxed)
            + resumed.bytes.load(Ordering::Relaxed);
        drop((full, partial, resumed));
        let mut resources = node.close().await?;
        resources["file_requests"] = json!(active);
        resources["transfer_tasks_joined"] = json!(true);
        resources["writer_lock_reacquired"] = json!(true);
        resources["file_bytes"] = json!(MAX_FILE_SIZE);
        resources["http_chunk_payload_bytes"] = json!(payload_bytes);
        resources["resume_prefix_bytes"] = json!(CHUNK_SIZE);
        Ok((started.elapsed().as_secs_f64() * 1000.0, resources))
    }

    pub async fn run() -> Result<()> {
        let mut args = std::env::args().skip(1);
        let samples: usize = match args.next() {
            Some(value) => value.parse()?,
            None => 3,
        };
        require(
            (1..=32).contains(&samples) && args.next().is_none(),
            "usage: quality_baseline [samples: 1..32]",
        )?;
        let mut scenarios = Vec::new();
        for name in [
            "sqlite_edit_persist_visible",
            "job_cancel_close",
            "file_8mib_transfer_cancel_resume",
        ] {
            let mut samples_ms = Vec::with_capacity(samples);
            let mut resources = Vec::with_capacity(samples);
            for _ in 0..samples {
                let (elapsed, resource) = tokio::time::timeout(WAIT, async {
                    match name {
                        "sqlite_edit_persist_visible" => document_sample().await,
                        "job_cancel_close" => cancel_sample().await,
                        _ => file_sample().await,
                    }
                })
                .await??;
                samples_ms.push(elapsed);
                resources.push(resource);
            }
            scenarios.push(json!({"name": name, "samples_ms": samples_ms, "resources": resources}));
        }
        println!(
            "{}",
            serde_json::to_string(&json!({
                "schema_version": 1, "samples": samples, "file_bytes": MAX_FILE_SIZE,
                "memory": {"status": "not measured", "reason": "No portable per-scenario peak resident-memory API; use a host profiler."},
                "measurement": "Fixture setup excluded; operation, validation and explicit resource cleanup included. Raw milliseconds, no thresholds or warm-up samples.",
                "resource_scope": "Public Owner/Client counters, lifetimes, joined fixture/transfer tasks and reacquired file writer lock; OS-wide descriptors and allocator memory are not measured.",
                "file_cancel_gate": "After HTTP chunk 1 arrives, before Transfer receives it; resume starts from the durable chunk 0 prefix.",
                "scenarios": scenarios
            }))?
        );
        Ok(())
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(native::run())
}

#[cfg(target_arch = "wasm32")]
fn main() {
    panic!("quality_baseline requires native SQLite and HTTP");
}
