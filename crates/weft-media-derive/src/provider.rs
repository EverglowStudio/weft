use crate::{
    ARTIFACT, DerivationReport, DerivationRequest, Error, PLUGIN_ID, Result, ToolIdentities,
    ToolPaths,
    scratch::Scratch,
    work::{Stop, Work},
};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::Read,
    path::PathBuf,
    sync::{Arc, Mutex},
};
use weft_core::task::Owned;
use weft_plugin_sdk::*;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    pub cas_root: PathBuf,
    /// Exclusive, disjoint from CAS and `weft-ingest` staging. Only this worker's scratch.
    pub scratch_root: PathBuf,
    pub tools: ToolPaths,
}

type Closed = Owned<Result<()>>;
struct Inner {
    scratch: Arc<Scratch>,
    prepared_only: bool,
    work: Work,
    tools: ToolIdentities,
    closed: Mutex<Option<Closed>>,
}

/// Native `weft-plugin-sdk` provider. The bin owns Server then close; hosts can also embed it
/// with the same close barrier. No SQL, CAS writer or image scheduler is added.
#[derive(Clone)]
pub struct MediaDerive {
    inner: Arc<Inner>,
}

impl MediaDerive {
    /// Blocking filesystem/tool inspection before RPC admission. No background
    /// recovery runs: generation occurs only for an explicit canonical request.
    pub fn open(config: WorkerConfig) -> Result<Self> {
        Self::open_mode(config, false)
    }

    /// Serve only a previously received and verified result in this private scratch.
    pub fn open_prepared(config: WorkerConfig) -> Result<Self> {
        Self::open_mode(config, true)
    }

    fn open_mode(config: WorkerConfig, prepared_only: bool) -> Result<Self> {
        let scratch = Arc::new(Scratch::open(
            &config.scratch_root,
            &config.cas_root,
            config.tools,
        )?);
        let stop =
            Stop::standalone(std::time::Duration::from_secs(60)).with_file_use(scratch.file_use()?);
        let verified = crate::process::inspect_tools_verified(&scratch.tools, &stop)?;
        let tools = verified.identities.clone();
        scratch.seed_verified_tools(verified);
        Ok(Self {
            inner: Arc::new(Inner {
                scratch,
                prepared_only,
                work: Work::new(),
                tools,
                closed: Mutex::new(None),
            }),
        })
    }

    pub fn tools(&self) -> &ToolIdentities {
        &self.inner.tools
    }

    /// After Server stops: cancel/join children and file reads, clear owned
    /// scratch, then release its lock. Dropping a close observer retains the task
    /// and its sticky result. Source CAS and `weft-ingest` scratch are never reclaimed here.
    pub async fn close(&self) -> Result<()> {
        let done = {
            let mut closed = self.inner.closed.lock().expect("media close lock");
            closed
                .get_or_insert_with(|| {
                    let inner = self.inner.clone();
                    let task = tokio::spawn(async move {
                        let result = inner.work.close().await;
                        let scratch = inner.scratch.clone();
                        let cleanup =
                            tokio::task::spawn_blocking(move || scratch.clear_and_unlock())
                                .await
                                .map_err(|_| Error::Worker)
                                .and_then(|result| result);
                        match (result, cleanup) {
                            (Ok(()), cleanup) => cleanup,
                            (Err(error), Ok(())) => Err(error),
                            (Err(error), Err(cleanup)) => Err(Error::combine(error, cleanup)),
                        }
                    });
                    Owned::observe(
                        async move { task.await.map_err(|_| Error::Worker)? },
                        || Err(Error::Worker),
                    )
                })
                .clone()
        };
        done.await
    }

    async fn describe_target(
        &self,
        call: &Call,
        input: &DiscoverRequest,
    ) -> std::result::Result<Target, ConnectError> {
        if input.context.as_slice() == crate::video_probe::CONTEXT {
            let request =
                crate::video_probe::ProbeRequest::parse(&input.target).map_err(Error::wire)?;
            let scratch = self.inner.scratch.clone();
            let work_request = request.clone();
            let info = self
                .inner
                .work
                .run(call, move |stop| scratch.inspect_video(&work_request, stop))
                .await
                .map_err(|error| self.inner.work.wire_error(call, error))?;
            return request.target(&info).map_err(Error::wire);
        }
        if input.context.as_slice() == crate::image::IMAGE_INFO_CONTEXT {
            let request =
                crate::image::ImageInfoRequest::parse(&input.target).map_err(Error::wire)?;
            let scratch = self.inner.scratch.clone();
            let work_request = request.clone();
            let info = self
                .inner
                .work
                .run(call, move |stop| scratch.inspect(&work_request, stop))
                .await
                .map_err(|error| self.inner.work.wire_error(call, error))?;
            return request.target(&info).map_err(Error::wire);
        }
        let request = request(&input.target, &input.context).map_err(Error::wire)?;
        let report = self
            .prepare(request, call)
            .await
            .map_err(|error| self.inner.work.wire_error(call, error))?;
        target(&report).map_err(Error::wire)
    }

    async fn prepare(&self, request: DerivationRequest, call: &Call) -> Result<DerivationReport> {
        let scratch = self.inner.scratch.clone();
        let prepared = self.inner.prepared_only;
        self.inner
            .work
            .run(call, move |stop| {
                if prepared {
                    scratch.report(&request, stop)
                } else {
                    scratch.prepare(&request, stop)
                }
            })
            .await
    }
}

fn request(text: &str, context: &[u8]) -> Result<DerivationRequest> {
    if !context.is_empty() {
        return Err(Error::Invalid("media derivation has no per-call context"));
    }
    DerivationRequest::parse(text)
}

fn target(report: &DerivationReport) -> Result<Target> {
    Ok(Target {
        id: report.request.canonical()?,
        display_name: format!("{}.{}", report.key, report.request.operation.extension()),
        version: format!("{}:{}", report.key, report.output_hash),
        size: Some(report.output_size),
        directory: false,
        metadata: serde_json::to_vec(report).map_err(|_| Error::Invalid("report encoding"))?,
        ..Default::default()
    })
}

impl Plugin for MediaDerive {
    async fn finish_call(&self, call: Call) -> std::result::Result<(), ConnectError> {
        self.inner.work.finish(&call).await.map_err(Error::wire)
    }

    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PLUGIN_ID.into(),
            artifact: ARTIFACT.into(),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }

    async fn discover_stream(
        &self,
        call: Call,
        input: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        if !input.cursor.is_empty() {
            return Err(ConnectError::invalid_argument(
                "media targets have no continuation",
            ));
        }
        let entry = self.describe_target(&call, &input).await?;
        Ok(Box::pin(futures::stream::once(async move {
            Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(entry).into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            })
        })))
    }

    async fn read(
        &self,
        call: Call,
        input: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        let pinned = input
            .target
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("media read target required"))?;
        let request = request(&pinned.id, &input.context).map_err(Error::wire)?;
        let scratch = self.inner.scratch.clone();
        let mut state = self
            .inner
            .work
            .run(&call, move |stop| {
                let report = scratch.report(&request, stop)?;
                let expected = target(&report)?;
                if pinned.id != expected.id
                    || pinned.version != expected.version
                    || pinned.size != expected.size
                    || pinned.directory
                    || input.offset != 0
                    || input.length != Some(report.output_size)
                {
                    return Err(Error::Changed);
                }
                Ok(Reading {
                    file: File::open(scratch.output(&request)?)?,
                    report,
                    offset: 0,
                    hash: blake3::Hasher::new(),
                })
            })
            .await
            .map_err(|error| self.inner.work.wire_error(&call, error))?;
        let provider = self.clone();
        Ok(Box::pin(async_stream::try_stream! {
            let mut sequence = 1;
            loop {
                let offset = state.offset;
                let (next, bytes, complete) = provider.inner.work.run(&call, move |stop| {
                    stop.check()?;
                    let remaining = state.report.output_size.checked_sub(state.offset).ok_or(Error::Changed)?;
                    let mut bytes = vec![0; remaining.min(MAX_CHUNK_BYTES as u64) as usize];
                    if remaining != 0 {
                        state.file.read_exact(&mut bytes)?;
                        state.hash.update(&bytes);
                        state.offset += bytes.len() as u64;
                    } else {
                        let mut extra = [0];
                        if state.file.read(&mut extra)? != 0 || state.hash.finalize().to_hex().as_str() != state.report.output_hash { return Err(Error::Changed); }
                    }
                    Ok((state, bytes, remaining == 0))
                }).await.map_err(|error| provider.inner.work.wire_error(&call, error))?;
                state = next;
                yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence, offset, data: bytes, complete, ..Default::default() };
                if complete { break; }
                sequence += 1;
            }
        }))
    }
}

struct Reading {
    file: File,
    report: DerivationReport,
    offset: u64,
    hash: blake3::Hasher,
}
