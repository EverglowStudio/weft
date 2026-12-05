//! A real separately built plugin. Synthetic provider bytes only; no fake ingest.
mod action;
mod raw;

use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use weft_plugin_sdk::*;

const SIZE: u64 = 20 * MAX_CHUNK_BYTES as u64 + 37;
const RECORDS: u64 = 257;

#[derive(Clone)]
struct Fixture {
    mode: String,
    marker: Option<Arc<Mutex<File>>>,
    plugin_id: String,
    records: u64,
    page_size: u64,
    page_delay: std::time::Duration,
    pause_page: Option<(u64, PathBuf)>,
    file_size: u64,
    chunk_bytes: usize,
    frame_gate: Option<PathBuf>,
    first_read: std::sync::Arc<std::sync::OnceLock<()>>,
    first_read_socket: Option<PathBuf>,
    cache_stats: Option<Arc<Mutex<CacheStats>>>,
}
struct ReadLifetime {
    fixture: Fixture,
    cancelled: CancellationToken,
}
impl Drop for ReadLifetime {
    fn drop(&mut self) {
        self.fixture.mark("read-dropped");
        if self.cancelled.is_cancelled() {
            self.fixture.mark("read-cancelled");
        }
    }
}
impl Fixture {
    fn describe(&self, id: &str) -> Result<Target, ConnectError> {
        if id == "root" {
            return Ok(Target {
                id: "root".into(),
                display_name: "Fixture catalog".into(),
                directory: true,
                version: "synthetic-v1".into(),
                ..Default::default()
            });
        }
        let index = id
            .strip_prefix("file-")
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value < self.records)
            .ok_or_else(|| ConnectError::not_found("fixture target not found"))?;
        Ok(target(index, self.file_size))
    }
    async fn page(
        &self,
        call: &Call,
        request: &DiscoverRequest,
        after: u64,
        through: u64,
    ) -> Result<(Vec<Target>, Vec<u8>), ConnectError> {
        self.mark("discover");
        if self.mode == "stall" {
            std::future::pending::<()>().await;
        }
        let start = if request.cursor.is_empty() {
            after
        } else {
            position(&request.cursor)?
        };
        if !(after..=through).contains(&start) {
            return Err(ConnectError::invalid_argument(
                "fixture cursor exceeds catalog",
            ));
        }
        if let Some((cursor, signal)) = &self.pause_page
            && *cursor == start
        {
            tokio::net::UnixDatagram::unbound()
                .map_err(|_| ConnectError::internal("fixture could not open page signal"))?
                .send_to(&start.to_le_bytes(), signal)
                .await
                .map_err(|_| ConnectError::internal("fixture could not signal paused page"))?;
            call.cancelled.cancelled().await;
            return Err(ConnectError::canceled("paused discovery cancelled"));
        }
        if !self.page_delay.is_zero() {
            tokio::select! {
                _ = call.cancelled.cancelled() => return Err(ConnectError::canceled("discovery cancelled")),
                _ = tokio::time::sleep(self.page_delay) => {}
            }
        }
        let end = start
            .saturating_add(u64::from(request.page_size).min(self.page_size))
            .min(through);
        self.mark(&format!("page:{start}:{end}"));
        Ok((
            (start..end)
                .map(|index| {
                    let mut target = target(index, self.file_size);
                    if request.incremental.is_set() {
                        target.public_metadata = index.to_le_bytes().to_vec();
                    }
                    target
                })
                .collect(),
            if end < through {
                end.to_le_bytes().to_vec()
            } else {
                Vec::new()
            },
        ))
    }
    fn mark(&self, event: &str) {
        if let Some(marker) = &self.marker {
            // The event is visible before this call (or stream destructor) returns.
            // Filesystem pressure must leave the RPC executor free to service Cancel.
            tokio::task::block_in_place(|| {
                marker
                    .lock()
                    .expect("fixture marker lock")
                    .write_all(format!("{event}\n").as_bytes())
                    .expect("fixture marker event");
            });
        }
    }
}
// Fixture positions count observed records. Position 1 describes file-0.
fn position(bytes: &[u8]) -> Result<u64, ConnectError> {
    Ok(u64::from_le_bytes(bytes.try_into().map_err(|_| {
        ConnectError::invalid_argument("invalid fixture position")
    })?))
}
fn target(index: u64, size: u64) -> Target {
    Target {
        id: format!("file-{index}"),
        display_name: format!("File {index}"),
        version: "synthetic-v1".into(),
        size: Some(size),
        ..Default::default()
    }
}
impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: "fixture-v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            incremental_discovery: self.mode == "incremental",
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        mut request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        self.mark("stream");
        if request.describe_only {
            self.mark("resolve");
            if matches!(
                self.mode.as_str(),
                "progress-resolve" | "progress-finish-stall"
            ) {
                let stage = call.progress.begin(
                    ProgressPhase::Resolve,
                    ProgressUnit::Items,
                    Some(2),
                    ProgressTotalKind::Exact,
                )?;
                call.progress.report(Progress {
                    stage_instance: stage,
                    completed: 1,
                    ..call.progress.latest().expect("started stage")
                })?;
                self.mark("progress-resolve");
                std::future::pending::<()>().await;
            }
        }
        let fixture = self.clone();
        let entry = fixture.describe(&request.target)?;
        use incremental_discovery::Start;
        let (after, through) = match request
            .incremental
            .as_option()
            .and_then(|incremental| incremental.start.as_ref())
        {
            Some(Start::Checkpoint(head)) => (position(head)?, self.records),
            Some(Start::Backfill(range)) => (
                position(&range.after)?,
                position(&range.through)?.min(self.records),
            ),
            None => (0, self.records),
        };
        Ok(Box::pin(async_stream::try_stream! {
            let mut sequence = 0;
            loop {
                let (targets, cursor) = if request.describe_only || !entry.directory {
                    (Vec::new(), Vec::new())
                } else {
                    fixture.page(&call, &request, after, through).await?
                };
                sequence += 1;
                let done = cursor.is_empty();
                request.cursor.clone_from(&cursor);
                yield DiscoveryFrame { invocation: Some(call.invocation.clone()).into(),
                    entry: Some(entry.clone()).into(), targets, cursor, r#final: done, sequence,
                    candidate_checkpoint: if done && request.incremental.is_set() { through.to_le_bytes().to_vec() } else { Vec::new() },
                    ..Default::default()
                };
                if done { break; }
            }
        }))
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        if self.mode == "progress-finish-stall" {
            self.mark("finish-start");
            // The real SDK keeps Active.finished unset and Cancel/Shutdown
            // pending until the existing Host supervisor forcibly reaps us.
            std::future::pending::<()>().await;
        }
        if self.mode == "slot-order" {
            self.mark(&format!("finish:{}", call.invocation.request_id));
        }
        Ok(())
    }
    fn cache_stats(&self) -> Option<CacheStats> {
        self.cache_stats
            .as_ref()
            .map(|stats| stats.lock().expect("fixture cache stats lock").clone())
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        let lifetime = ReadLifetime {
            fixture: self.clone(),
            cancelled: call.cancelled.clone(),
        };
        self.mark("read");
        if self.mode == "slot-order" {
            self.mark(&format!(
                "read-start:{}:{}",
                call.invocation.request_id, request.offset
            ));
        }
        if let Some(stats) = &self.cache_stats {
            let mut stats = stats.lock().expect("fixture cache stats lock");
            let length = request.length.unwrap_or(self.file_size - request.offset);
            if request.offset == 0 {
                stats.cache_misses += 1;
                stats.cache_entries += 1;
                stats.cache_bytes += length;
            } else {
                stats.cache_hits += 1;
            }
        }
        if let Some(socket) = &self.first_read_socket
            && self.first_read.set(()).is_ok()
        {
            std::os::unix::net::UnixDatagram::unbound()
                .and_then(|signal| signal.send_to(b"read", socket))
                .map_err(|_| ConnectError::internal("fixture could not signal first Read"))?;
        }
        if self.mode == "progress-read-future" {
            let stage = call.progress.begin(
                ProgressPhase::Probe,
                ProgressUnit::Items,
                Some(2),
                ProgressTotalKind::Exact,
            )?;
            call.progress.report(Progress {
                stage_instance: stage,
                completed: 1,
                ..call.progress.latest().expect("started stage")
            })?;
            std::future::pending::<()>().await;
        }
        if self.mode == "progress-reporter" {
            call.progress.begin(
                ProgressPhase::SourceDownload,
                ProgressUnit::Bytes,
                request.length.or(Some(self.file_size - request.offset)),
                ProgressTotalKind::Exact,
            )?;
        }
        if request.target.version != "synthetic-v1" {
            return Err(ConnectError::failed_precondition("fixture version changed"));
        }
        let fixture = self.clone();
        let stream: PluginStream = Box::pin(async_stream::try_stream! {
            // The admitted Read also owns its marker before the stream's first poll.
            let _lifetime = lifetime;
            let mut gate = match &fixture.frame_gate {
                Some(path) => Some(tokio::net::UnixStream::connect(path).await.map_err(|_| ConnectError::internal("fixture frame gate unavailable"))?),
                None => None,
            };
            let mut offset = request.offset;
            let end = request.length.map(|length| offset + length).unwrap_or(fixture.file_size);
            let mut sequence = 1;
            while offset < end {
                if fixture.mode == "truncated" && sequence == 2 { return; }
                if fixture.mode == "crash" && sequence == 2 { std::process::exit(23); }
                if fixture.mode == "stream-stall" && sequence == 2 { std::future::pending::<()>().await; }
                if call.cancelled.is_cancelled() { Err(ConnectError::canceled("fixture cancelled"))?; }
                let size = match fixture.mode.as_str() {
                    "oversize" => MAX_CHUNK_BYTES + 1,
                    "huge" => MAX_CONTROL_BYTES + 1,
                    _ => (end - offset).min(fixture.chunk_bytes as u64) as usize,
                };
                let data = (offset..offset + size as u64).map(|value| (value % 251) as u8).collect();
                let mut invocation = call.invocation.clone();
                if fixture.mode == "stale" { invocation.attempt += 1; }
                fixture.mark(&format!("frame:{sequence}"));
                if let Some(gate) = &mut gate {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    gate.write_u64(offset + size as u64).await.map_err(|_| ConnectError::internal("fixture frame notification failed"))?;
                    gate.read_u8().await.map_err(|_| ConnectError::internal("fixture frame release failed"))?;
                }
                if fixture.mode == "progress-reporter" {
                    call.progress.report(Progress { completed: offset + size as u64 - request.offset, ..call.progress.latest().expect("started stage") })?;
                }
                yield ReadFrame { invocation: Some(invocation).into(), sequence: if fixture.mode == "sequence" { sequence + 1 } else { sequence }, offset, data, ..Default::default() };
                offset += size as u64;
                sequence += 1;
            }
            yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset, progress: Some(Progress { completed: end - request.offset, total: Some(end - request.offset), phase: ProgressPhase::SourceDownload.into(), unit: ProgressUnit::Bytes.into(), total_kind: ProgressTotalKind::Exact.into(), stage_state: ProgressStageState::Finished.into(), stage_instance: if fixture.mode == "progress-reporter" { 2 } else { 1 }, ..Default::default() }).into(), ..Default::default() };
            fixture.mark("complete");
            yield ReadFrame { invocation: Some(call.invocation).into(), sequence: sequence + 1, offset, complete: true, ..Default::default() };
        });
        Ok(stream)
    }
}

fn setting(name: &str, default: u64, max: u64) -> std::io::Result<u64> {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<u64>()
            .ok()
            .filter(|value| *value <= max)
            .ok_or_else(|| std::io::Error::other(format!("invalid fixture value for {name}"))),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(std::io::Error::other(error)),
    }
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")?.parse::<u32>()? != PROTOCOL_VERSION {
        return Err("unsupported requested fixture protocol".into());
    }
    let socket =
        PathBuf::from(std::env::var_os("WEFT_PLUGIN_SOCKET").ok_or("WEFT_PLUGIN_SOCKET missing")?);
    let fixture = Fixture {
        mode: std::env::var("WEFT_FIXTURE_MODE").unwrap_or_default(),
        marker: std::env::var_os("WEFT_FIXTURE_MARKER")
            .map(|path| OpenOptions::new().create(true).append(true).open(path))
            .transpose()?
            .map(|file| Arc::new(Mutex::new(file))),
        plugin_id: std::env::var("WEFT_FIXTURE_ID").unwrap_or_else(|_| "fixture".into()),
        records: setting("WEFT_FIXTURE_RECORDS", RECORDS, 1_000_000)?,
        page_size: setting(
            "WEFT_FIXTURE_PAGE_SIZE",
            MAX_PAGE_RECORDS as u64,
            MAX_PAGE_RECORDS as u64,
        )?,
        page_delay: std::time::Duration::from_millis(setting(
            "WEFT_FIXTURE_PAGE_DELAY_MS",
            0,
            60_000,
        )?),
        pause_page: match std::env::var_os("WEFT_FIXTURE_PAUSE_SOCKET") {
            Some(signal) => Some((
                std::env::var("WEFT_FIXTURE_PAUSE_CURSOR")?.parse()?,
                signal.into(),
            )),
            None => None,
        },
        file_size: setting("WEFT_FIXTURE_FILE_BYTES", SIZE, 1 << 40)?,
        chunk_bytes: setting(
            "WEFT_FIXTURE_CHUNK_BYTES",
            MAX_CHUNK_BYTES as u64,
            MAX_CHUNK_BYTES as u64,
        )? as usize,
        frame_gate: std::env::var_os("WEFT_FIXTURE_FRAME_GATE").map(PathBuf::from),
        first_read: Default::default(),
        first_read_socket: std::env::var_os("WEFT_FIXTURE_FIRST_READ_SOCKET").map(PathBuf::from),
        cache_stats: (std::env::var("WEFT_FIXTURE_MODE").unwrap_or_default() == "cache-stats")
            .then(|| Arc::new(Mutex::new(CacheStats::default()))),
    };
    if fixture.page_size == 0 || fixture.chunk_bytes == 0 {
        return Err(std::io::Error::other("fixture page and chunk size must be positive").into());
    }
    fixture.mark(&format!("pid:{}", std::process::id()));
    fixture.mark(&format!("socket:{}", socket.display()));
    if fixture.mode == "startup-stall" {
        std::future::pending::<()>().await;
    }
    let listener = tokio::net::UnixListener::bind(&socket)?;
    let stop = CancellationToken::new();
    let marker = fixture.clone();
    if fixture.mode.starts_with("action-") {
        Server::new(action::ActionFixture::new(fixture, &socket))?
            .serve(listener, stop)
            .await?;
    } else if fixture.mode.starts_with("wire-") {
        raw::serve(listener, fixture, stop).await?;
    } else {
        Server::new(fixture)?.serve(listener, stop).await?;
    }
    marker.mark("closed");
    Ok(())
}
