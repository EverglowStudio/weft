use crate::{
    ARTIFACT, DerivationReport, DerivationRequest, Error, PLUGIN_ID, Result, WorkerConfig,
};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use weft_ingest::{
    CompletedJobReceipt, IngestRuntime, JobRecord, JobSnapshot, JobState, SubmitJob,
};
use weft_plugin_host::{Endpoint, Executable, Host, Registration};
use weft_plugin_sdk::CancellationToken;
use weft_storage::items::ItemFile;

/// Fixed media-worker concurrency in one native host. Pending work remains in
/// P12; this helper has no second scheduler, waiting queue or retry policy.
static RUNNING: Semaphore = Semaphore::const_new(1);

#[derive(Clone, Debug)]
pub struct ReadyDerivation {
    pub job: JobSnapshot,
    pub request: DerivationRequest,
    pub item_id: String,
    /// P12 currently labels this application/octet-stream. Interpret MIME and
    /// preview/proxy lineage through request.operation, without replacing source.
    pub file: ItemFile,
    /// None on a durable Completed reuse; first-generation telemetry is not SQL authority.
    pub report: Option<DerivationReport>,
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

#[derive(Clone)]
pub struct DerivationRun {
    cancel: CancellationToken,
    done: Shared<BoxFuture<'static, Result<DerivationOutcome>>>,
}

impl DerivationRun {
    pub async fn wait(&self) -> Result<DerivationOutcome> {
        self.done.clone().await
    }
    /// P12 withdrawal/join, then provider shutdown and successful process reap.
    /// Cancelling the wait observer retains the owned completion and cleanup.
    pub async fn cancel_and_wait(&self) -> Result<DerivationOutcome> {
        self.cancel.cancel();
        self.wait().await
    }
}

/// Own one independent plugin process through P12 and the additional media
/// cleanup barrier. Dropping the observer detaches, matching P12 RunHandle.
/// Keep/await this handle before closing shared ManagedFiles or Store.
pub fn start(
    runtime: Arc<IngestRuntime>,
    submitted: SubmitJob,
    config: WorkerConfig,
    executable: PathBuf,
) -> Result<DerivationRun> {
    let request = DerivationRequest::parse(&submitted.source)?;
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
    let permit = RUNNING.try_acquire().map_err(|_| Error::Capacity)?;
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let task = tokio::spawn(async move {
        let _permit = permit;
        let state = runtime.submit(submitted.clone()).await?;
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
        let host = Host::new();
        let mut program = Executable::new(executable);
        program
            .env
            .insert("WEFT_MEDIA_DERIVE_CONFIG".into(), encoded.into());
        let mut registered = false;
        let result: Result<DerivationOutcome> = async {
            let registration = Registration { plugin_id: PLUGIN_ID.into(), artifact: ARTIFACT.into(), endpoint: Endpoint::Executable(program),
                startup_timeout: Duration::from_secs(60), shutdown_timeout: Duration::from_secs(10) };
            let plugin = tokio::select! { biased;
                _ = stop.cancelled() => {
                    let state = runtime.cancel_and_wait(&submitted.key).await?;
                    return if state.state() == JobState::Completed { completed(&runtime, state, &submitted, request, false).await } else { Err(Error::Cancelled) };
                },
                plugin = host.register(registration) => plugin?,
            };
            registered = true;
            let run = runtime.start(&submitted.key, plugin, Vec::new()).await?;
            let job = tokio::select! { biased;
                _ = stop.cancelled() => {
                    let state = runtime.cancel_and_wait(&submitted.key).await?;
                    if state.state() != JobState::Completed { return Err(Error::Cancelled); }
                    state
                },
                result = run.wait() => JobRecord::Full(Box::new(result?)),
            };
            let job = match job {
                JobRecord::Full(job) => *job,
                receipt => return completed(&runtime, receipt, &submitted, request, false).await,
            };
            let path = config.scratch_root.join(request.key()?).join("report.json");
            let report = tokio::task::spawn_blocking(move || -> Result<Option<DerivationReport>> {
                use std::io::Read;
                let mut bytes = Vec::new();
                match std::fs::File::open(path) {
                    Ok(file) => { file.take(16 * 1024 + 1).read_to_end(&mut bytes)?; },
                    // Prepared intent/CAS recovery can complete without running the tools.
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                    Err(error) => return Err(error.into()),
                }
                if bytes.len() > 16 * 1024 { return Err(Error::Capacity); }
                Ok(Some(serde_json::from_slice(&bytes).map_err(|_| Error::Media("derivation report"))?))
            }).await.map_err(|_| Error::Worker)??;
            ready(&runtime, job, request, report, false).await.map(Box::new).map(DerivationOutcome::Ready)
        }.await;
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
        let cleanup = match (reaped, closed) {
            (Err(error), Err(cleanup)) => Err(Error::combine(error, cleanup)),
            (Err(error), _) | (_, Err(error)) => Err(error),
            _ => Ok(()),
        };
        match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(error), Err(cleanup)) => Err(Error::combine(error, cleanup)),
        }
    });
    Ok(DerivationRun {
        cancel,
        done: async move { task.await.map_err(|_| Error::Worker)? }
            .boxed()
            .shared(),
    })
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
        reused,
    })
}
