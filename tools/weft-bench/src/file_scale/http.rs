use super::{Result, WAIT, fixture, remote::Counters, require};
use ::http::{Method, Request, StatusCode, header};
use bytes::Bytes;
use connectrpc::client::{ClientTransport, HttpClient};
use http_body_util::{BodyExt, Empty};
use serde_json::{Value, json};
use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use weft_core::CancellationToken;
use weft_core::{
    client::Client,
    file_reads::ReadTicket,
    files::{FileClient, FileRemote, FileStore, Manifest},
    lan::{self, AccessConfig},
    service::Owner,
    transport::Transport,
};

const TOKEN: &str = "file-scale-fixture-only-0123456789abcdef";

struct Server {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

#[derive(Default)]
pub(super) struct Resources {
    owners: Vec<Arc<Owner>>,
    clients: Vec<Client>,
    servers: Vec<Server>,
    roots: Vec<PathBuf>,
    counters: Vec<Arc<Counters>>,
}

impl Resources {
    pub async fn open(&mut self, directory: &Path, name: &str) -> Result<(Arc<Owner>, FileStore)> {
        let root = directory.join(format!("{name}-cas"));
        let path = root.clone();
        let store = tokio::task::spawn_blocking(move || FileStore::open(path)).await??;
        let database = format!("sqlite:{}", directory.join(format!("{name}.db")).display());
        let owner = Owner::open(&database).await?;
        self.owners.push(owner.clone());
        owner.attach_files(store.clone())?;
        if !self.roots.contains(&root) {
            self.roots.push(root);
        }
        Ok((owner, store))
    }

    pub async fn listen(
        &mut self,
        owner: Arc<Owner>,
        store: FileStore,
        expected: &Manifest,
    ) -> Result<Endpoint> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let access = AccessConfig::new(TOKEN)?.with_files(lan::LanFileAccess::with_authorizers(
            store,
            Arc::new(|_, _| Box::pin(async { Ok(None) })),
            Arc::new(|_, _| Box::pin(async { true })),
        ));
        let stop = CancellationToken::new();
        let task = tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner,
            Arc::new(|_, _| Ok(())),
            stop.clone(),
            access,
        ));
        self.servers.push(Server {
            stop,
            task: Some(task),
        });
        let client = Client::authenticated_loopback(&url, TOKEN)?;
        self.clients.push(client.clone());
        let (transport, config) = client
            .connection()
            .ok_or_else(|| std::io::Error::other("HTTP client has no connection"))?;
        let files = FileClient::new(transport.clone(), config);
        let Transport::Http(http) = transport else {
            return Err(std::io::Error::other("fixture needs native HTTP transport").into());
        };
        let actual = tokio::time::timeout(WAIT, files.manifest(&expected.hash)).await??;
        require(
            actual == *expected,
            "authenticated HTTP readiness returned another file",
        )?;
        Ok(Endpoint {
            client,
            files,
            http: (*http).clone(),
            url,
        })
    }

    pub fn track(&mut self, counters: Arc<Counters>) {
        self.counters.push(counters);
    }

    // Run all shutdown barriers on both success and failure. An HTTP Client's
    // close bool is not a server acknowledgement; the server join is separate.
    pub async fn close(&mut self) -> Result<()> {
        for owner in &self.owners {
            if let Ok(files) = owner.files() {
                files.begin_close();
            }
        }
        for client in &self.clients {
            client.close().await;
        }
        let mut failure = None;
        for owner in &self.owners {
            let result: Result<()> = async {
                tokio::time::timeout(WAIT, owner.close()).await??;
                Ok(())
            }
            .await;
            if let Err(error) = result {
                failure.get_or_insert(error);
            }
        }
        for server in &self.servers {
            server.stop.cancel();
        }
        for server in &mut self.servers {
            if let Some(mut task) = server.task.take() {
                let result: Result<()> = async {
                    match tokio::time::timeout(WAIT, &mut task).await {
                        Ok(result) => result??,
                        Err(error) => {
                            task.abort();
                            let _ = task.await;
                            return Err(error.into());
                        }
                    }
                    Ok(())
                }
                .await;
                if let Err(error) = result {
                    failure.get_or_insert(error);
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub async fn evidence(&self) -> Result<Value> {
        let owner_calls: u32 = self
            .owners
            .iter()
            .map(|o| o.stats.calls.load(Ordering::Relaxed))
            .sum();
        let owner_watches: u32 = self
            .owners
            .iter()
            .map(|o| o.stats.watches.load(Ordering::Relaxed))
            .sum();
        let client_calls: u32 = self
            .clients
            .iter()
            .map(|c| c.stats.calls.load(Ordering::Relaxed))
            .sum();
        let client_watches: u32 = self
            .clients
            .iter()
            .map(|c| c.stats.watches.load(Ordering::Relaxed))
            .sum();
        let buffered_bytes: u64 = self
            .owners
            .iter()
            .map(|o| o.stats.buffered.load(Ordering::Relaxed))
            .sum::<u64>()
            + self
                .clients
                .iter()
                .map(|c| c.stats.buffered.load(Ordering::Relaxed))
                .sum::<u64>();
        let (file_calls, chunk_calls) = self
            .counters
            .iter()
            .map(|c| c.active())
            .fold((0, 0), |(calls, chunks), (next_calls, next_chunks)| {
                (calls + next_calls, chunks + next_chunks)
            });
        let lifetimes_closed = self
            .owners
            .iter()
            .all(|o| o.lifetime().is_cancelled() && o.stats.closed.load(Ordering::Relaxed))
            && self
                .clients
                .iter()
                .all(|c| c.lifetime().is_cancelled() && c.stats.closed.load(Ordering::Relaxed));
        let managed_files_closed = self.owners.iter().all(|o| o.files().is_err());
        let resources_zero = owner_calls == 0
            && owner_watches == 0
            && client_calls == 0
            && client_watches == 0
            && buffered_bytes == 0
            && file_calls == 0
            && chunk_calls == 0;
        require(
            resources_zero
                && lifetimes_closed
                && managed_files_closed
                && self.servers.iter().all(|server| server.task.is_none()),
            "resources did not close",
        )?;
        let roots = self.roots.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            for root in roots {
                let lock = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(root.join("writer.lock"))?;
                lock.try_lock()
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
            }
            Ok(())
        })
        .await??;
        Ok(json!({
            "owner_instances": self.owners.len(), "clients": self.clients.len(),
            "servers_joined": self.servers.len(), "owner_calls": owner_calls,
            "owner_watches": owner_watches, "client_calls": client_calls,
            "client_watches": client_watches, "buffered_bytes": buffered_bytes,
            "file_calls": file_calls, "chunk_calls": chunk_calls,
            "resources_zero": resources_zero, "lifetimes_closed": lifetimes_closed,
            "managed_files_closed": managed_files_closed, "writer_locks_released": true
        }))
    }
}

impl Drop for Resources {
    fn drop(&mut self) {
        for server in &self.servers {
            server.stop.cancel();
            if let Some(task) = &server.task {
                task.abort();
            }
        }
        for owner in &self.owners {
            if let Ok(files) = owner.files() {
                files.begin_close();
            }
            owner.lifetime().cancel();
        }
    }
}

pub(super) struct Endpoint {
    pub client: Client,
    pub files: FileClient,
    http: HttpClient,
    url: String,
}

impl Endpoint {
    pub async fn range(
        &self,
        ticket: &ReadTicket,
        start: u64,
        end: u64,
        suffix: bool,
    ) -> Result<Value> {
        require(start < end && end <= ticket.size, "invalid fixture range")?;
        let range = if suffix {
            format!("bytes=-{}", end - start)
        } else {
            format!("bytes={start}-{}", end - 1)
        };
        let request = Request::builder()
            .method(Method::GET)
            .uri(format!("{}{}", self.url, ticket.path))
            .header(header::RANGE, &range)
            .header(header::IF_RANGE, &ticket.etag)
            .body(
                Empty::<Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed(),
            )?;
        let began = Instant::now();
        let response = tokio::time::timeout(WAIT, self.http.send(request)).await??;
        let headers_ms = began.elapsed().as_secs_f64() * 1000.0;
        require(
            response.status() == StatusCode::PARTIAL_CONTENT,
            "Range did not return HTTP 206",
        )?;
        let headers = response.headers();
        require(
            headers
                .get(header::ETAG)
                .and_then(|value| value.to_str().ok())
                == Some(ticket.etag.as_str()),
            "Range ETag mismatch",
        )?;
        let expected_range = format!("bytes {start}-{}/{}", end - 1, ticket.size);
        require(
            headers
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                == Some(expected_range.as_str()),
            "Content-Range mismatch",
        )?;
        let content_length = headers
            .get(header::CONTENT_LENGTH)
            .ok_or_else(|| std::io::Error::other("missing Content-Length"))?
            .to_str()?
            .parse::<u64>()?;
        require(
            content_length == end - start,
            "Range Content-Length mismatch",
        )?;
        let mut body = response.into_body();
        let mut received = 0;
        let mut frames = 0;
        let mut first_frame_ms = None;
        let mut digest = blake3::Hasher::new();
        while let Some(frame) = tokio::time::timeout(WAIT, body.frame()).await? {
            let bytes = frame?
                .into_data()
                .map_err(|_| std::io::Error::other("unexpected HTTP trailers"))?;
            require(
                bytes.len() as u64 <= end - start - received,
                "HTTP body exceeded requested range",
            )?;
            if !bytes.is_empty() && first_frame_ms.is_none() {
                first_frame_ms = Some(began.elapsed().as_secs_f64() * 1000.0);
            }
            require(
                fixture::matches(&bytes, start + received),
                "HTTP range payload differs from input",
            )?;
            digest.update(&bytes);
            received += bytes.len() as u64;
            frames += 1;
        }
        let complete_ms = began.elapsed().as_secs_f64() * 1000.0;
        require(
            received == end - start && first_frame_ms.is_some(),
            "HTTP range body was truncated",
        )?;
        Ok(json!({
            "start": start, "end_exclusive": end, "status": 206,
            "content_length": content_length, "payload_bytes": received, "frames": frames,
            "body_blake3": digest.finalize().to_hex().to_string(),
            "headers_ms": headers_ms, "first_frame_ms": first_frame_ms,
            "complete_ms": complete_ms,
            "io_counters": null
        }))
    }
}
