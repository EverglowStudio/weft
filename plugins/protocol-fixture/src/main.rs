//! A real separately built plugin. Synthetic provider bytes only; no fake ingest.
mod action;
mod raw;

use std::{io::Write, path::PathBuf, sync::Mutex};
use weft_plugin_sdk::*;

const SIZE: u64 = 20 * MAX_CHUNK_BYTES as u64 + 37;
const RECORDS: u64 = 257;
static MARKER_LOCK: Mutex<()> = Mutex::new(());

#[derive(Clone)]
struct Fixture {
    mode: String,
    marker: Option<PathBuf>,
    plugin_id: String,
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
    fn mark(&self, event: &str) {
        if let Some(path) = &self.marker {
            // Concurrent provider calls must not interleave event text and its
            // newline into records such as "readread" that observers miss.
            let _guard = MARKER_LOCK.lock().expect("fixture marker lock");
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .expect("fixture marker");
            file.write_all(format!("{event}\n").as_bytes())
                .expect("fixture marker event");
        }
    }
}
fn target(index: u64) -> Target {
    Target {
        id: format!("file-{index}"),
        display_name: format!("File {index}"),
        version: "synthetic-v1".into(),
        size: Some(SIZE),
        ..Default::default()
    }
}
impl Plugin for Fixture {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: self.plugin_id.clone(),
            artifact: "fixture-v1".into(),
            capabilities: vec!["discover".into(), "resolve".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn discover(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        self.mark("discover");
        if self.mode == "stall" {
            std::future::pending::<()>().await;
        }
        let start = if request.cursor.is_empty() {
            0
        } else {
            u64::from_le_bytes(
                request
                    .cursor
                    .as_slice()
                    .try_into()
                    .map_err(|_| ConnectError::invalid_argument("invalid fixture cursor"))?,
            )
        };
        if start > RECORDS {
            return Err(ConnectError::invalid_argument(
                "fixture cursor exceeds catalog",
            ));
        }
        let end = (start + u64::from(request.page_size)).min(RECORDS);
        Ok(DiscoverResponse {
            invocation: Some(call.invocation).into(),
            targets: (start..end).map(target).collect(),
            next_cursor: if end < RECORDS {
                end.to_le_bytes().to_vec()
            } else {
                Vec::new()
            },
            ..Default::default()
        })
    }
    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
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
        let index = request
            .target
            .strip_prefix("file-")
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value < RECORDS)
            .ok_or_else(|| ConnectError::not_found("fixture target not found"))?;
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(target(index)).into(),
            ..Default::default()
        })
    }
    async fn finish_call(&self, _call: Call) -> Result<(), ConnectError> {
        if self.mode == "progress-finish-stall" {
            self.mark("finish-start");
            // The real SDK keeps Active.finished unset and Cancel/Shutdown
            // pending until the existing Host supervisor forcibly reaps us.
            std::future::pending::<()>().await;
        }
        Ok(())
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.mark("read");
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
                request.length.or(Some(SIZE - request.offset)),
                ProgressTotalKind::Exact,
            )?;
        }
        if request.target.version != "synthetic-v1" {
            return Err(ConnectError::failed_precondition("fixture version changed"));
        }
        let fixture = self.clone();
        let stream: PluginStream = Box::pin(async_stream::try_stream! {
            let _lifetime = ReadLifetime { fixture: fixture.clone(), cancelled: call.cancelled.clone() };
            let mut offset = request.offset;
            let end = request.length.map(|length| offset + length).unwrap_or(SIZE);
            let mut sequence = 1;
            while offset < end {
                if fixture.mode == "truncated" && sequence == 2 { return; }
                if fixture.mode == "crash" && sequence == 2 { std::process::exit(23); }
                if fixture.mode == "stream-stall" && sequence == 2 { std::future::pending::<()>().await; }
                if call.cancelled.is_cancelled() { Err(ConnectError::canceled("fixture cancelled"))?; }
                let size = match fixture.mode.as_str() {
                    "oversize" => MAX_CHUNK_BYTES + 1,
                    "huge" => MAX_CONTROL_BYTES + 1,
                    _ => (end - offset).min(MAX_CHUNK_BYTES as u64) as usize,
                };
                let data = (offset..offset + size as u64).map(|value| (value % 251) as u8).collect();
                let mut invocation = call.invocation.clone();
                if fixture.mode == "stale" { invocation.attempt += 1; }
                fixture.mark(&format!("frame:{sequence}"));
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

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::var("WEFT_PLUGIN_PROTOCOL_VERSION")?.parse::<u32>()? != PROTOCOL_VERSION {
        return Err("unsupported requested fixture protocol".into());
    }
    let socket =
        PathBuf::from(std::env::var_os("WEFT_PLUGIN_SOCKET").ok_or("WEFT_PLUGIN_SOCKET missing")?);
    let fixture = Fixture {
        mode: std::env::var("WEFT_FIXTURE_MODE").unwrap_or_default(),
        marker: std::env::var_os("WEFT_FIXTURE_MARKER").map(PathBuf::from),
        plugin_id: std::env::var("WEFT_FIXTURE_ID").unwrap_or_else(|_| "fixture".into()),
    };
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
