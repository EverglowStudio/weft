use crate::{
    ARTIFACT, DerivationReport, DerivationRequest, Error, ImageFacts, PLUGIN_ID, Result,
    WorkerConfig,
};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    os::fd::{AsFd, OwnedFd},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Semaphore;
use weft_core::files::FileUse;
use weft_ingest::{
    CompletedJobReceipt, IngestRuntime, JobRecord, JobSnapshot, JobState, SubmitJob,
};
use weft_plugin_host::{Attempt, Endpoint, Executable, Host, PluginHandle, Registration};
use weft_plugin_sdk::CancellationToken;
use weft_storage::items::ItemFile;

/// Fixed native tool concurrency. Durable publication uses the host's local
/// processing pool for thumbnails, remuxes and received remote candidates.
pub(crate) static RUNNING: Semaphore = Semaphore::const_new(1);

// Original owned callers await this blocking check before any `weft-ingest`/Host work.
// The same admission guard survives the check; only its OFD is duplicated for exec.
pub(crate) async fn checked_file_use(
    file_use: FileUse,
    cas_root: PathBuf,
) -> Result<(FileUse, OwnedFd)> {
    tokio::task::spawn_blocking(move || {
        FileUse::validate_descriptor(&cas_root, file_use.as_fd())?;
        let inherited = file_use.as_fd().try_clone_to_owned()?;
        Ok((file_use, inherited))
    })
    .await
    .map_err(|_| Error::Worker)?
}

#[derive(Clone, Debug)]
pub struct ReadyDerivation {
    pub job: JobSnapshot,
    pub request: DerivationRequest,
    pub item_id: String,
    /// `weft-ingest` currently labels this application/octet-stream. Interpret MIME and
    /// preview/proxy lineage through request.operation, without replacing source.
    pub file: ItemFile,
    /// None on a durable Completed reuse; first-generation telemetry is not SQL authority.
    pub report: Option<DerivationReport>,
    /// Required by start_image, including reuse; ordinary start does not inspect images.
    pub image_facts: Option<ImageFacts>,
    pub reused: bool,
}

/// Retained details expose the original Ready result. Compaction retains only
/// the historical bounded receipt, without reconstructing deleted job details.
#[derive(Clone, Debug)]
pub enum DerivationOutcome {
    Ready(Box<ReadyDerivation>),
    Compacting(CompletedJobReceipt),
    Compacted(CompletedJobReceipt),
}

pub(crate) type Completion = Shared<BoxFuture<'static, Result<DerivationOutcome>>>;

#[derive(Clone)]
pub struct DerivationRun {
    progress: crate::progress::State,
    cancel: CancellationToken,
    done: Completion,
}

impl DerivationRun {
    pub fn progress(&self) -> crate::DerivationProgress {
        let _ = self.done.clone().now_or_never();
        self.progress.latest()
    }

    pub fn watch_progress(&self) -> crate::DerivationProgressStream {
        self.progress.subscribe(self.done.clone())
    }

    pub async fn wait(&self) -> Result<DerivationOutcome> {
        self.done.clone().await
    }
    /// `weft-ingest` withdrawal/join, then provider shutdown and successful process reap.
    /// Cancelling the wait observer retains the owned completion and cleanup.
    pub async fn cancel_and_wait(&self) -> Result<DerivationOutcome> {
        self.progress.draining();
        self.cancel.cancel();
        self.wait().await
    }
}

/// Own one independent plugin process through `weft-ingest` and the additional media
/// cleanup barrier. Dropping the observer detaches, matching `weft-ingest` RunHandle.
/// Keep/await this handle before closing shared ManagedFiles or Store.
/// Supply a use guard from config.cas_root acquired through the caller's existing
/// ManagedFiles queue before calling start. It is consumed even on admission failure.
pub fn start(
    runtime: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
    file_use: FileUse,
) -> Result<DerivationRun> {
    start_mode(
        runtime,
        submitted,
        config,
        executable,
        file_use,
        Mode::Generate,
    )
}

/// Run Thumbnail/Tile with real source and published-PNG facts, including reuse.
/// Shares start's one RUNNING permit, same-CAS guard and owned cleanup barrier.
pub fn start_image(
    runtime: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
    file_use: FileUse,
) -> Result<DerivationRun> {
    start_mode(
        runtime,
        submitted,
        config,
        executable,
        file_use,
        Mode::Image,
    )
}

/// Interactive image work: cancellation drains and pauses its exact `weft-ingest` attempt
/// instead of permanently cancelling the deterministic publication JobKey.
/// A later explicit start may resume that same job. This does not revive an
/// already Cancelled job, retry automatically or discard real cleanup failures.
/// file_use has the same config.cas_root precondition as start.
pub fn start_image_attempt(
    runtime: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
    file_use: FileUse,
) -> Result<DerivationRun> {
    start_mode(
        runtime,
        submitted,
        config,
        executable,
        file_use,
        Mode::ImageAttempt,
    )
}

/// Publish one authenticated remote result. The worker rehashes the prepared
/// output before exposing bytes and the normal ingest job owns CAS and Item publication.
pub fn publish_prepared(
    runtime: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
    file_use: FileUse,
) -> Result<DerivationRun> {
    start_mode(
        runtime,
        submitted,
        config,
        executable,
        file_use,
        Mode::Prepared,
    )
}

#[derive(Clone, Copy)]
enum Mode {
    Generate,
    Image,
    ImageAttempt,
    Prepared,
}

fn start_mode(
    runtime: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
    file_use: FileUse,
    mode: Mode,
) -> Result<DerivationRun> {
    let image = matches!(mode, Mode::Image | Mode::ImageAttempt);
    let pause_attempt = matches!(mode, Mode::ImageAttempt);
    let request = DerivationRequest::parse(&submitted.source)?;
    if image && !request.operation.is_image() {
        return Err(Error::Invalid("image operation required"));
    }
    if request.submit(
        submitted.target_node.clone(),
        submitted.space.clone(),
        submitted.parent_item_id.clone(),
    )? != submitted
        || !executable.is_absolute()
    {
        return Err(Error::Invalid("derivation publication identity/executable"));
    }
    let encoded =
        serde_json::to_string(&config).map_err(|_| Error::Invalid("worker configuration"))?;
    if encoded.len() > 16 * 1024 {
        return Err(Error::Capacity);
    }
    let permit = if matches!(mode, Mode::Prepared) {
        None
    } else {
        Some(RUNNING.try_acquire().map_err(|_| Error::Capacity)?)
    };
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let progress = crate::progress::State::new(submitted.key.clone());
    let observed = progress.clone();
    let task = tokio::spawn(async move {
        // The caller acquired this from config.cas_root before admission. Keep
        // it in the original owned task through `weft-ingest` and actual worker reap.
        let _permit = permit;
        let (_file_use, inherited_fd) = checked_file_use(file_use, config.cas_root.clone()).await?;
        let mut submitted_job = false;
        let mut cancelled_job = false;
        // Ordinary start retains its no-worker Completed/compacted fast path.
        // Image facts instead require one real worker before submit, even on reuse.
        let initial = if image {
            None
        } else {
            let state = runtime.submit(submitted.clone()).await?;
            submitted_job = true;
            if state.state() == JobState::Completed {
                return completed(&runtime, state, &submitted, request, true).await;
            }
            if stop.is_cancelled() {
                let state = runtime.cancel_and_wait(&submitted.key).await?;
                return if state.state() == JobState::Completed {
                    completed(&runtime, state, &submitted, request, false).await
                } else {
                    Err(Error::Cancelled)
                };
            }
            Some(state)
        };
        let host = Host::new();
        let mut program = Executable::new(executable);
        program.inherited_fd = Some(inherited_fd);
        if matches!(mode, Mode::Prepared) {
            program
                .env
                .insert("WEFT_MEDIA_DERIVE_PREPARED".into(), "1".into());
        }
        program
            .env
            .insert("WEFT_MEDIA_DERIVE_CONFIG".into(), encoded.into());
        let mut registered = false;
        let mut result: Result<DerivationOutcome> = async {
            let registration = Registration {
                plugin_id: PLUGIN_ID.into(), artifact: ARTIFACT.into(),
                endpoint: Endpoint::Executable(program),
                startup_timeout: Duration::from_secs(60), shutdown_timeout: Duration::from_secs(10),
            };
            let cancelled = async {
                if image { return Err(Error::Cancelled); }
                let state = runtime.cancel_and_wait(&submitted.key).await?;
                if state.state() == JobState::Completed {
                    completed(&runtime, state, &submitted, request.clone(), false).await
                } else { Err(Error::Cancelled) }
            };
            // Avoid starting a worker when cancellation is already observable.
            if stop.is_cancelled() { return cancelled.await; }
            let registering = host.register(registration);
            tokio::pin!(registering);
            let plugin = tokio::select! { biased;
                _ = stop.cancelled() => {
                    // Dropping registration would stop `weft-plugin-host` startup and retain
                    // Closed as a cleanup failure. Join this same registration
                    // before the ordinary remove/close barrier, preserving errors.
                    let registration = registering.await.map(|_| { registered = true; })
                        .map_err(Error::from);
                    return combine(cancelled.await, registration);
                },
                plugin = &mut registering => plugin?,
            };
            registered = true;
            let original = if image {
                let info = inspect_image(&plugin, &request.source, &request.tools,
                    crate::image::ImageInfoKind::OriginalFrame0, &stop, &observed).await?;
                let crate::image::ImageInfo::OriginalFrame0(original) = info else {
                    return Err(Error::Media("original image facts missing"));
                };
                crate::image::bounds(&request.operation, original.oriented_width, original.oriented_height)?;
                Some(original)
            } else { None };
            let state = match initial {
                Some(state) => state,
                None => {
                    if stop.is_cancelled() { return Err(Error::Cancelled); }
                    // Do not race/drop submit: once it succeeds, every later error
                    // must reach the `weft-ingest` cancel-and-wait barrier below.
                    let state = runtime.submit(submitted.clone()).await?;
                    submitted_job = true;
                    state
                }
            };
            let mut outcome = if state.state() == JobState::Completed {
                completed(&runtime, state, &submitted, request.clone(), true).await?
            } else {
                let job = if stop.is_cancelled() {
                    if pause_attempt { return Err(Error::Cancelled); }
                    cancelled_job = true;
                    let state = runtime.cancel_and_wait(&submitted.key).await?;
                    if state.state() != JobState::Completed { return Err(Error::Cancelled); }
                    state
                } else {
                    let run = runtime.start_processing(&submitted.key, plugin.clone()).await?;
                    observed.ingest(run.progress(), async {
                    Ok::<_, Error>(tokio::select! { biased;
                        _ = stop.cancelled() => {
                            observed.draining();
                            if pause_attempt {
                                // Keep polling the same owned completion through
                                // the existing pause transaction and all cleanup.
                                match run.pause_and_wait().await {
                                    Ok(job) if job.state == JobState::Completed => JobRecord::Full(Box::new(job)),
                                    Ok(_) | Err(weft_ingest::Error::Cancelled) => return Err(Error::Cancelled),
                                    Err(error) => return Err(error.into()),
                                }
                            } else {
                                cancelled_job = true;
                                let state = runtime.cancel_and_wait(&submitted.key).await?;
                                if state.state() != JobState::Completed { return Err(Error::Cancelled); }
                                state
                            }
                        },
                        result = run.wait() => JobRecord::Full(Box::new(result?)),
                    })
                    }).await?
                };
                match job {
                    JobRecord::Full(job) => {
                        let report = read_report(&config, &request).await?;
                        DerivationOutcome::Ready(Box::new(ready(&runtime, *job, request.clone(), report, false).await?))
                    }
                    receipt => completed(&runtime, receipt, &submitted, request.clone(), false).await?,
                }
            };
            if let (Some(original), DerivationOutcome::Ready(ready)) = (original, &mut outcome) {
                let output_source = crate::CasSource {
                    hash: ready.file.hash.clone(), size: ready.file.size, version: ready.file.hash.clone(),
                };
                let info = inspect_image(&plugin, &output_source, &request.tools,
                    crate::image::ImageInfoKind::PublishedPng, &stop, &observed).await?;
                let crate::image::ImageInfo::PublishedPng(output) = info else {
                    return Err(Error::Media("published image facts missing"));
                };
                let (bounds, edge) = crate::image::bounds(&request.operation,
                    original.oriented_width, original.oriented_height)?;
                if output.width > bounds.0 || output.height > bounds.1 || output.width.max(output.height) > edge {
                    return Err(Error::Media("published PNG exceeded requested fit bounds"));
                }
                if stop.is_cancelled() { return Err(Error::Cancelled); }
                ready.image_facts = Some(ImageFacts { original, output });
            }
            Ok(outcome)
        }.await;
        if image && !pause_attempt && submitted_job && result.is_err() && !cancelled_job {
            let settled = runtime
                .cancel_and_wait(&submitted.key)
                .await
                .map(|_| ())
                .map_err(Error::from);
            result = combine(result, settled);
        }
        combine(result, finish_worker(&host, registered).await)
    });
    let finished = progress.clone();
    let done = async move {
        let result = match task.await {
            Ok(result) => result,
            Err(_) => Err(Error::Worker),
        };
        finished.finish(&result);
        result
    }
    .boxed()
    .shared();
    Ok(DerivationRun {
        progress,
        cancel,
        done,
    })
}

pub(crate) async fn finish_worker(host: &Host, registered: bool) -> Result<()> {
    let reaped = if registered {
        match host.remove(PLUGIN_ID).await {
            Ok(report)
                if !report.forced && report.status.is_some_and(|status| status.success()) =>
            {
                Ok(())
            }
            Ok(_) => Err(Error::Media("provider did not confirm successful cleanup")),
            Err(error) => Err(error.into()),
        }
    } else {
        Ok(())
    };
    let closed = host.close().await.map_err(Error::from);
    combine(reaped, closed)
}

pub(crate) fn combine<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(cleanup)) => Err(Error::combine(error, cleanup)),
    }
}

async fn read_report(
    config: &WorkerConfig,
    request: &DerivationRequest,
) -> Result<Option<DerivationReport>> {
    let path = config.scratch_root.join(request.key()?).join("report.json");
    tokio::task::spawn_blocking(move || -> Result<Option<DerivationReport>> {
        use std::io::Read;
        let mut bytes = Vec::new();
        match std::fs::File::open(path) {
            Ok(file) => {
                file.take(16 * 1024 + 1).read_to_end(&mut bytes)?;
            }
            // Prepared intent/CAS recovery can complete without running the tools.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        if bytes.len() > 16 * 1024 {
            return Err(Error::Capacity);
        }
        Ok(Some(
            serde_json::from_slice(&bytes).map_err(|_| Error::Media("derivation report"))?,
        ))
    })
    .await
    .map_err(|_| Error::Worker)?
}

async fn inspect_image(
    plugin: &PluginHandle,
    source: &crate::CasSource,
    tools: &crate::ToolIdentity,
    kind: crate::image::ImageInfoKind,
    stop: &CancellationToken,
    progress: &crate::progress::State,
) -> Result<crate::image::ImageInfo> {
    if stop.is_cancelled() {
        return Err(Error::Cancelled);
    }
    let request = crate::image::ImageInfoRequest {
        source: crate::CasSource {
            hash: source.hash.clone(),
            size: source.size,
            version: source.hash.clone(),
        },
        tools: tools.clone(),
        kind,
    };
    let (sink, receiver) = weft_plugin_host::ProgressSink::channel();
    let attempt = Attempt::new(
        match kind {
            crate::image::ImageInfoKind::OriginalFrame0 => "image-info-original",
            crate::image::ImageInfoKind::PublishedPng => "image-info-published",
        },
        1,
    )?
    .with_progress(sink);
    let resolving = plugin.resolve(
        &attempt,
        weft_plugin_sdk::ResolveRequest {
            target: request.canonical()?,
            context: crate::image::IMAGE_INFO_CONTEXT.to_vec(),
            ..Default::default()
        },
        Duration::from_secs(180),
    );
    tokio::pin!(resolving);
    let response = progress
        .inspection(receiver, async {
            tokio::select! { biased;
                _ = stop.cancelled() => {
                    attempt.cancel();
                    // Retain the SDK call through its Cancel/finish acknowledgment. The
                    // provider close below additionally joins Work and its actual tools.
                    match resolving.await {
                        Ok(_) | Err(weft_plugin_host::Error::Cancelled) => Err(Error::Cancelled),
                        Err(error) => Err(Error::combine(Error::Cancelled, error.into())),
                    }
                },
                response = &mut resolving => response.map_err(Error::from),
            }
        })
        .await?;
    if stop.is_cancelled() {
        return Err(Error::Cancelled);
    }
    request.facts(
        response
            .target
            .into_option()
            .ok_or(Error::Media("image facts target missing"))?,
    )
}

async fn completed(
    runtime: &IngestRuntime,
    record: JobRecord,
    submitted: &SubmitJob,
    request: DerivationRequest,
    reused: bool,
) -> Result<DerivationOutcome> {
    let digest = submitted.digest()?;
    if record.key() != &submitted.key || record.request_digest() != digest {
        return Err(Error::Invalid("derivation completion identity"));
    }
    match record {
        JobRecord::Full(job) => ready(runtime, *job, request, None, reused)
            .await
            .map(Box::new)
            .map(DerivationOutcome::Ready),
        JobRecord::Compacting(receipt) => Ok(DerivationOutcome::Compacting(receipt)),
        JobRecord::Compacted(receipt) => Ok(DerivationOutcome::Compacted(receipt)),
    }
}

async fn ready(
    runtime: &IngestRuntime,
    job: JobSnapshot,
    request: DerivationRequest,
    report: Option<DerivationReport>,
    reused: bool,
) -> Result<ReadyDerivation> {
    if job.state != JobState::Completed || job.published_files != 1 {
        return Err(Error::Media("derivation is not durably completed"));
    }
    let targets = runtime.jobs().targets(&job.request.key, "", 2).await?;
    if targets.len() != 1 {
        return Err(Error::Media("derivation result mapping"));
    }
    let target = targets.into_iter().next().ok_or(Error::Worker)?;
    let item_id = target
        .item_id
        .ok_or(Error::Media("missing derivation Item"))?;
    let file = target
        .intent
        .and_then(|intent| intent.file)
        .ok_or(Error::Media("missing verified output"))?;
    if let Some(report) = &report
        && (report.request != request
            || report.key != request.key()?
            || report.output_hash != file.hash
            || report.output_size != file.size)
    {
        return Err(Error::Media("report disagrees with committed derivation"));
    }
    Ok(ReadyDerivation {
        job,
        request,
        item_id,
        file,
        report,
        image_facts: None,
        reused,
    })
}
