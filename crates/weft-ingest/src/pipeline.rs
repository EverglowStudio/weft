mod checkpoint;
pub(crate) use checkpoint::ProgressWrites;

use crate::detached::{DetachedFileReader, DetachedProgressSink, DetachedReadRequest};
use crate::jobs::{DiscoveryPage, JobClaim, JobError, MAX_PAGE, SourceTarget, TargetSnapshot};
use crate::{Error, Result, disk::Verified, progress::ProgressState, runtime::Inner};
use futures::stream::{FuturesUnordered, StreamExt};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use weft_core::diagnostics::file_io::{self, Counter, Phase, WaitReason};
use weft_core::files::{CHUNK_SIZE, OwnedFile};
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{
    CancellationToken, DiscoverRequest, DiscoveryFrame, ProgressPhase, ProgressStageState,
    ReadRequest, ReleaseRequest, Target,
};
use weft_storage::items::{ItemError, ItemFile};

// Only an opt-in file root arrives with its own Describe result. Never persist
// the wire target or carry it across a retry.
type PendingFile = (TargetSnapshot, Option<Target>);

struct PreparedTarget {
    target: TargetSnapshot,
    detached_transfer_id: Option<String>,
}

// The transfer claim travels with the seal until Ready and the publication
// receipt commit together. Dropping an unsuccessful batch wakes its waiters.
struct SealedFile {
    prepared: PreparedTarget,
    _claim: TransferClaim,
}

#[derive(Default)]
struct TransferClaim {
    publication: Option<OwnedSemaphorePermit>,
    reuse: Option<OwnedSemaphorePermit>,
}

enum FileAttempt {
    First(Option<u64>),
    Retry {
        // A transient Describe failure can otherwise strand an interrupted
        // incremental transfer before the retry ever reaches its Read.
        first_read_high: Option<u64>,
        describe_failed: bool,
        retry_read_high: Option<u64>,
    },
    // SQL can rule out a retry, but only the verified log can authorize its Read.
    Final {
        previous_high: u64,
        failure: Error,
    },
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run(
    inner: &Arc<Inner>,
    lease: (&JobClaim, &tokio::sync::watch::Sender<tokio::time::Instant>),
    plugin: &PluginHandle,
    context: &[u8],
    observed: (&Attempt, &ProgressState),
    disk_stop: &weft_core::CancellationToken,
    writer_stop: &CancellationToken,
    handoff_stop: &CancellationToken,
) -> Result<()> {
    let (claim, renewed) = lease;
    let (attempt, progress) = observed;
    let key = &claim.snapshot().request.key;
    let (root, first_file) = if let Some(root) = &claim.snapshot().root_target {
        (root.clone(), None)
    } else {
        progress.target(None);
        let target = resolve(
            inner,
            plugin,
            context,
            attempt,
            &claim.snapshot().request.source,
            progress,
        )
        .await?;
        let root = match sql(inner.jobs.record_root(claim, source(&target))).await {
            Ok(root) => root,
            Err(error) => {
                let cleanup =
                    release_unused(inner, plugin, context, attempt, Some(target), progress).await;
                return Err(with_cleanup(error.into(), cleanup.err()));
            }
        };
        progress.discovered([&root.source]);
        let description = (target.release_lease_id != 0).then_some(target);
        (
            root.key.clone(),
            (!root.source.directory).then_some((root, description)),
        )
    };
    let may_have_placements = claim.snapshot().placements != 0
        || (first_file.is_none()
            && (claim.snapshot().root_target.is_none()
                || claim.transfer().directories_pending > 0));
    let (checkpoints, checkpoint_task) = checkpoint::Checkpoints::start(
        &inner.progress_writes,
        claim.clone(),
        inner.config.lease_ms,
        renewed.clone(),
        inner.config.provider_capacity.per_provider(),
    );
    let pipeline = Pipeline {
        checkpoints: &checkpoints,
        inner,
        claim,
        plugin,
        context,
        attempt,
        progress,
        disk_stop,
        writer_stop,
        handoff_stop,
        stop_admission: CancellationToken::new(),
        root,
    };
    let (files, receive) = mpsc::channel(256);
    let discovery = async {
        let result = pipeline.discover(files, first_file).await;
        if let Err(error) = &result {
            pipeline.stop_after_failure(error);
        }
        result
    };
    let (discovered, downloaded) = tokio::join!(discovery, pipeline.downloads(receive));
    drop(checkpoints);
    let flushed = checkpoint_task.await?;
    let work = match (discovered, downloaded) {
        (Err(Error::HandedOff), Err(download)) if download.interrupted() => Err(Error::HandedOff),
        (Err(discovery), Err(Error::HandedOff)) if discovery.interrupted() => Err(Error::HandedOff),
        (Err(discovery), Err(download)) if discovery.interrupted() => Err(download),
        (Err(discovery), Err(download)) => Err(join_data_errors(discovery, download)),
        (Err(discovery), Ok(_)) => Err(discovery),
        (_, result) => result,
    };
    let target_failure = match (work, flushed) {
        (Err(Error::HandedOff), Err(flush)) if flush.interrupted() => return Err(Error::HandedOff),
        (Err(error), Err(flush)) if error.interrupted() => return Err(flush),
        (Err(error), flush) => return Err(with_cleanup(error, flush.err())),
        (Ok(target_failure), flush) => {
            flush?;
            target_failure
        }
    };
    if handoff_stop.is_cancelled() {
        return Err(Error::Cancelled);
    }
    while may_have_placements && let Some(placement) = sql(inner.jobs.next_placement(key)).await? {
        attempt.ensure_current()?;
        let scoped = progress.for_target(&placement.target_key);
        let stage = scoped.visible_stage(ProgressPhase::Publish, "placement");
        let result = file_io::phase(Phase::Publish, WaitReason::Database)
            .observe(crate::jobs::publish_job_placement(
                &inner.store,
                claim,
                &placement.parent_item_id,
                &placement.target_key,
            ))
            .await
            .map_err(Error::from);
        match result {
            Ok(Some(_)) => stage.finish(ProgressStageState::Finished),
            Ok(None) => stage.finish(ProgressStageState::Unspecified),
            Err(error) => {
                stage.fail(&error);
                return Err(error);
            }
        }
    }
    target_failure.map_or(Ok(()), Err)
}

struct Pipeline<'a> {
    checkpoints: &'a checkpoint::Checkpoints,
    inner: &'a Inner,
    claim: &'a JobClaim,
    plugin: &'a PluginHandle,
    context: &'a [u8],
    attempt: &'a Attempt,
    progress: &'a ProgressState,
    disk_stop: &'a weft_core::CancellationToken,
    writer_stop: &'a CancellationToken,
    handoff_stop: &'a CancellationToken,
    stop_admission: CancellationToken,
    root: String,
}

impl Pipeline<'_> {
    fn cancel(&self) {
        self.attempt.cancel();
        self.disk_stop.cancel();
        self.writer_stop.cancel();
    }

    fn stop_after_failure(&self, error: &Error) {
        if self.handoff_stop.is_cancelled() || matches!(error, Error::HandedOff) {
            // Handoff stops admitting new work without cancelling in-flight
            // detached transfer workers.
            self.stop_admission.cancel();
        } else if error.provider_wait() {
            self.stop_admission.cancel();
        } else if !matches!(error, Error::Cancelled) || !self.stop_admission.is_cancelled() {
            // Closing the pending queue also wakes a blocked discovery sender
            // with Cancelled. It must not turn a provider wait into a hard stop.
            self.cancel();
        }
    }

    async fn reconcile_published_detached_targets(&self) -> Result<()> {
        let Some(reader) = self.inner.detached_file_reader() else {
            return Ok(());
        };
        let key = &self.claim.snapshot().request.key;
        let staging = self.inner.staging()?;
        let mut after = String::new();
        let mut first_error: Option<Error> = None;
        loop {
            let page = sql(self.inner.jobs.published_files(key, &after, MAX_PAGE)).await?;
            let Some(last) = page.last() else { break };
            after.clone_from(&last.key);
            for target in page {
                if self.handoff_stop.is_cancelled() {
                    return Err(
                        if reader.can_detach_for_handoff(key).await
                            && reader.has_live_transfer(key).await
                        {
                            Error::HandedOff
                        } else {
                            Error::Cancelled
                        },
                    );
                }
                self.attempt.ensure_current()?;
                let active_tid = reader.active_transfer_id(key, &target.key).await;
                let had_active_transfer = active_tid.is_some();
                let mut settled = true;
                if let Some(transfer_id) = active_tid
                    && let Err(error) = reader.ack_published(&transfer_id).await
                {
                    settled = false;
                    first_error = Some(match first_error {
                        None => error,
                        Some(prev) => Error::combine(prev, error),
                    });
                }
                if settled
                    && let Some(name) = &target.stage_name
                    && (had_active_transfer || staging.has_reservation(name))
                {
                    let progress = self.progress.for_target(&target.key);
                    if let Err(error) = progress
                        .visible_stage(ProgressPhase::Cleanup, "cleanup")
                        .observe(
                            file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                                .observe(staging.remove(name)),
                        )
                        .await
                    {
                        first_error = Some(match first_error {
                            None => error,
                            Some(prev) => Error::combine(prev, error),
                        });
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(())
    }

    async fn discover(
        &self,
        files: mpsc::Sender<PendingFile>,
        first_file: Option<PendingFile>,
    ) -> Result<()> {
        if let Some(file) = first_file {
            if self.handoff_stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            files.send(file).await.map_err(|_| Error::Cancelled)?;
            self.progress.discovered_all();
            return Ok(());
        }
        self.reconcile_published_detached_targets().await?;
        let key = &self.claim.snapshot().request.key;
        let mut after = String::new();
        loop {
            let page = sql(self.inner.jobs.pending_files(key, &after, MAX_PAGE)).await?;
            let Some(last) = page.last() else { break };
            after.clone_from(&last.key);
            for target in page {
                if self.handoff_stop.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                self.attempt.ensure_current()?;
                files
                    .send((target, None))
                    .await
                    .map_err(|_| Error::Cancelled)?;
            }
        }
        while let Some(directory) = sql(self.inner.jobs.next_directory(key)).await? {
            if self.handoff_stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            self.attempt.ensure_current()?;
            let progress = self.progress.for_target(&directory.key);
            if directory.item_id.is_none()
                && let Some(target) = self
                    .prepare_target(
                        directory.clone(),
                        None,
                        &mut FileAttempt::First(None),
                        &mut TransferClaim::default(),
                    )
                    .await?
            {
                self.commit_targets(std::slice::from_ref(&target)).await?;
            }
            drop(files.reserve().await.map_err(|_| Error::Cancelled)?);
            let discovery = progress.visible_stage(ProgressPhase::Discover, "discover");
            let (attempt, receiver) = progress.provider_attempt(self.attempt);
            let request = DiscoverRequest {
                target: directory.source.id.clone(),
                cursor: directory.cursor.clone(),
                incremental: if directory.key == self.root {
                    self.claim
                        .snapshot()
                        .request
                        .incremental
                        .as_ref()
                        .map(Into::into)
                        .into()
                } else {
                    Default::default()
                },
                page_size: MAX_PAGE,
                context: self.context.to_vec(),
                ..Default::default()
            };
            discovery
                .observe(
                    file_io::phase(Phase::Discover, WaitReason::Provider).observe(
                        progress.observe(receiver, async {
                            let mut stream = self
                                .plugin
                                .discover_stream_when_ready(
                                    &attempt,
                                    request,
                                    self.inner.config.call_timeout,
                                )
                                .await?;
                            let mut cursor = directory.cursor.clone();
                            let result: Result<()> = async {
                                loop {
                                    let frame = stream
                                        .message()
                                        .await?
                                        .ok_or(Error::Invalid("directory stream ended early"))?;
                                    if frame.entry.id != directory.source.id
                                        || frame.entry.version != directory.source.version
                                        || !frame.entry.directory
                                    {
                                        return Err(JobError::SourceChanged.into());
                                    }
                                    if frame.r#final {
                                        // A trailing protocol error must not durably mark the directory exhausted.
                                        if stream.message().await?.is_some() {
                                            return Err(Error::Invalid(
                                                "data after final discovery batch",
                                            ));
                                        }
                                    }
                                    self.record_batch(
                                        &files,
                                        &progress,
                                        &directory.key,
                                        &cursor,
                                        &frame,
                                    )
                                    .await?;
                                    if frame.r#final {
                                        return Ok(());
                                    }
                                    cursor = frame.cursor;
                                    drop(files.reserve().await.map_err(|_| Error::Cancelled)?);
                                }
                            }
                            .await;
                            if let Err(error) = result {
                                let cleanup = stream.cancel_and_wait().await.err().map(Error::from);
                                return Err(with_cleanup(error, cleanup));
                            }
                            Ok(())
                        }),
                    ),
                )
                .await?;
        }
        self.progress.discovered_all();
        Ok(())
    }

    async fn record_batch(
        &self,
        files: &mpsc::Sender<PendingFile>,
        progress: &ProgressState,
        directory: &str,
        cursor: &[u8],
        frame: &DiscoveryFrame,
    ) -> Result<()> {
        let entries = frame.targets.iter().map(source).collect::<Vec<_>>();
        let inserted = sql(self.inner.jobs.record_page(
            self.claim,
            directory,
            cursor,
            DiscoveryPage {
                next_cursor: &frame.cursor,
                targets: &entries,
                checkpoints: &frame.checkpoints,
                candidate_checkpoint: &frame.candidate_checkpoint,
                confirmed_skips: frame.confirmed_skips,
                skip_counts: &frame.skip_counts,
            },
        ))
        .await?;
        progress.discovered(inserted.iter().map(|target| &target.source));
        for target in inserted
            .into_iter()
            .filter(|target| !target.source.directory)
        {
            files
                .send((target, None))
                .await
                .map_err(|_| Error::Cancelled)?;
        }
        Ok(())
    }

    async fn downloads(&self, files: mpsc::Receiver<PendingFile>) -> Result<Option<Error>> {
        let (send, mut sealed) = mpsc::channel(MAX_PAGE as usize);
        let publish = async move {
            let mut batch = Vec::new();
            let mut claims = Vec::new();
            while let Some(SealedFile { prepared, _claim }) = sealed.recv().await {
                batch.push(prepared);
                claims.push(_claim);
                // Coalesce continuous arrivals up to MAX_PAGE while keeping idle latency <= 5 ms.
                let max_deadline =
                    tokio::time::Instant::now() + std::time::Duration::from_millis(50);
                while batch.len() < MAX_PAGE as usize {
                    let idle_deadline =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(5);
                    let deadline = idle_deadline.min(max_deadline);
                    match tokio::time::timeout_at(deadline, sealed.recv()).await {
                        Ok(Some(SealedFile { prepared, _claim })) => {
                            batch.push(prepared);
                            claims.push(_claim);
                        }
                        _ => break,
                    }
                }
                if let Err(error) = self.commit_targets(&batch).await {
                    if self.handoff_stop.is_cancelled() || matches!(error, Error::HandedOff) {
                        self.stop_admission.cancel();
                    } else {
                        self.cancel();
                    }
                    return Err(error);
                }
                claims.clear();
                batch.clear();
            }
            Ok(())
        };
        let (prepared, committed) = tokio::join!(self.prepare_files(files, send), publish);
        match (prepared, committed) {
            (Err(Error::HandedOff), Err(b)) if b.interrupted() => Err(Error::HandedOff),
            (Err(a), Err(Error::HandedOff)) if a.interrupted() => Err(Error::HandedOff),
            (Err(a), Err(b)) if a.interrupted() => Err(b),
            (Err(a), b) => Err(with_cleanup(a, b.err())),
            (Ok(target_failure), b) => b.map(|()| target_failure),
        }
    }

    async fn prepare_files(
        &self,
        mut files: mpsc::Receiver<PendingFile>,
        sealed: mpsc::Sender<SealedFile>,
    ) -> Result<Option<Error>> {
        let mut active = FuturesUnordered::new();
        let mut open = true;
        let mut failure = None;
        let mut target_failure = None;
        while open || !active.is_empty() {
            tokio::select! {
                target = files.recv(), if open && active.len() < self.inner.config.provider_capacity.per_provider() => {
                    // A failed discovery drops its sender but may have already
                    // buffered files. Only drain the reads that are in flight.
                    if let Some(target) = target
                        && !self.stop_admission.is_cancelled()
                        && !self.handoff_stop.is_cancelled()
                    {
                        active.push(self.download_file(target, &sealed));
                    } else {
                        files.close();
                        open = false;
                    }
                }
                Some(result) = active.next(), if !active.is_empty() => {
                    match result {
                        Ok(Some(error)) => { target_failure.get_or_insert(error); }
                        Ok(None) => {}
                        Err(error) => {
                            if open {
                                files.close();
                                open = false;
                            }
                            self.stop_after_failure(&error);
                            failure = Some(match failure.take() {
                                None => error,
                                Some(previous) => join_data_errors(previous, error),
                            });
                        }
                    }
                }
            }
        }
        failure.map_or(Ok(target_failure), Err)
    }

    async fn download_file(
        &self,
        (mut target, mut description): PendingFile,
        sealed: &mpsc::Sender<SealedFile>,
    ) -> Result<Option<Error>> {
        use crate::error::FileFailure;
        let key = target.key.clone();
        let _active_target = self.progress.begin_active_target(&key);
        let request = &self.claim.snapshot().request;
        let mut claim = TransferClaim::default();
        let backfill = matches!(
            request.incremental,
            Some(crate::IncrementalDiscovery::Backfill { .. })
        );
        let mut file_attempt = FileAttempt::First(None);
        let (error, kind) = loop {
            let error = match self
                .prepare_target(target, description.take(), &mut file_attempt, &mut claim)
                .await
            {
                Ok(Some(prepared)) => {
                    sealed
                        .send(SealedFile {
                            prepared,
                            _claim: claim,
                        })
                        .await
                        .map_err(|_| Error::Cancelled)?;
                    return Ok(None);
                }
                Ok(None) => return Ok(None),
                Err(error) => error,
            };
            let kind = match error.file_failure() {
                FileFailure::Abort => return Err(error),
                FileFailure::Record(kind) => break (error, kind),
                FileFailure::Retry(kind) => kind,
            };
            if self.stop_admission.is_cancelled() {
                break (error, kind);
            }
            let (first, floor) = match file_attempt {
                FileAttempt::First(high) => (true, high),
                FileAttempt::Retry {
                    first_read_high: Some(high),
                    describe_failed: true,
                    ..
                } if error.is_provider_failure() => (false, Some(high)),
                FileAttempt::Retry {
                    retry_read_high: Some(high),
                    ..
                } if backfill && error.is_provider_failure() => (false, Some(high)),
                _ => break (error, kind),
            };
            target = sql(self.inner.jobs.target(&request.key, &key)).await?;
            let advanced = floor.filter(|high| {
                target.stage_name.is_some()
                    && target.staged_bytes / CHUNK_SIZE as u64 > *high / CHUNK_SIZE as u64
            });
            file_attempt = if first {
                FileAttempt::Retry {
                    first_read_high: advanced
                        .filter(|_| request.incremental.is_some() && error.is_provider_failure()),
                    describe_failed: false,
                    retry_read_high: None,
                }
            } else if let Some(previous_high) = advanced {
                FileAttempt::Final {
                    previous_high,
                    failure: error,
                }
            } else {
                break (error, kind);
            };
            let progress = self.progress.for_target(&key);
            let backoff = progress.stage(ProgressPhase::Queued, "file_retry");
            let delay = std::time::Duration::from_millis(if first { 200 } else { 400 });
            let wake = tokio::select! {
                biased;
                _ = self.writer_stop.cancelled() => Err(Error::Cancelled),
                _ = self.handoff_stop.cancelled() => Err(Error::Cancelled),
                _ = self.stop_admission.cancelled() => {
                    backoff.fail(&Error::Cancelled);
                    return Ok(None);
                },
                _ = tokio::time::sleep(delay) => self.attempt.ensure_current().map_err(Error::from),
            };
            backoff.result(&wake);
            wake?;
            progress.reset_active_target();
        };
        self.attempt.ensure_current()?;
        let failure = crate::JobFailure {
            kind,
            ..error.failure()
        };
        sql(self
            .inner
            .jobs
            .mark_target_failed(self.claim, &key, failure))
        .await?;
        Ok(Some(error))
    }

    // Acquire at most one publication slot, then at most one reuse slot.
    // No transaction or provider lease may be held while waiting for a peer.
    async fn acquire_slot(
        &self,
        slot: Arc<Semaphore>,
        attempt: &Attempt,
        description: &mut Option<Target>,
        progress: &ProgressState,
    ) -> Result<Option<OwnedSemaphorePermit>> {
        if self.writer_stop.is_cancelled() || self.handoff_stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.stop_admission.is_cancelled() {
            return Ok(None);
        }
        if let Ok(permit) = slot.clone().try_acquire_owned() {
            return Ok(Some(permit));
        }
        if description
            .as_ref()
            .is_some_and(|t| t.release_lease_id != 0)
        {
            release_unused(
                self.inner,
                self.plugin,
                self.context,
                attempt,
                description.take(),
                progress,
            )
            .await?;
        }
        tokio::select! {
            biased;
            _ = self.writer_stop.cancelled() => Err(Error::Cancelled),
            _ = self.handoff_stop.cancelled() => Err(Error::Cancelled),
            _ = self.stop_admission.cancelled() => Ok(None),
            result = slot.acquire_owned() => Ok(Some(result.expect("transfer slots never close"))),
        }
    }

    async fn prepare_target(
        &self,
        mut target: TargetSnapshot,
        mut description: Option<Target>,
        file_attempt: &mut FileAttempt,
        slots: &mut TransferClaim,
    ) -> Result<Option<PreparedTarget>> {
        let Self {
            inner,
            claim,
            progress,
            disk_stop,
            ..
        } = self;
        let branch;
        let attempt = if target.source.directory || target.key == self.root {
            self.attempt
        } else {
            branch = self.attempt.child(&target.key)?;
            &branch
        };
        let scoped = progress.for_target(&target.key);
        let progress = &scoped;
        let result = async {
            if self.handoff_stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            attempt.ensure_current()?;
            let request = &claim.snapshot().request;
            let reuse = claim.exclusion.and_then(|policy| policy.reuse);
            if !target.source.directory
                && (request.incremental.is_some() || reuse.is_some())
                && slots.publication.is_none()
            {
                slots.publication = self
                    .acquire_slot(
                        inner.publication_slot(request, &target.key),
                        attempt,
                        &mut description,
                        progress,
                    )
                    .await?;
                if slots.publication.is_none() {
                    return Ok(None);
                }
            }
            if target.item_id.is_some() || self.excluded(&target).await? {
                return Ok(None);
            }
            // A listing can pin the version without supplying the host's
            // attachment identity. Resolve it before either reader looks up
            // Ready bytes. Never re-describe a sealed or live detached file.
            let reuse = reuse.filter(|_| !target.source.directory && slots.reuse.is_none());
            let mut reuse_key = match reuse {
                Some(policy) if !target.source.version.is_empty() => {
                    (policy.key)(request, &target.source)?
                }
                _ => None,
            };
            let deferred = target.source.public_metadata.is_empty();
            let needs_identity = deferred
                && reuse.is_some()
                && reuse_key.is_none()
                && target.intent.is_none()
                && !target.source.version.is_empty()
                && !(target.stage_name.is_some()
                    && match inner.detached_file_reader() {
                        Some(reader) => reader
                            .active_transfer_id(&request.key, &target.key)
                            .await
                            .is_some(),
                        None => false,
                    });
            if !target.source.directory && (target.source.version.is_empty() || needs_identity) {
                let wire = match &description {
                    Some(wire) => wire,
                    None => description.insert(
                        resolve(
                            inner,
                            self.plugin,
                            self.context,
                            attempt,
                            &target.source.id,
                            progress,
                        )
                        .await
                        .inspect_err(|_| {
                            if let FileAttempt::Retry {
                                describe_failed, ..
                            } = file_attempt
                            {
                                *describe_failed = true;
                            }
                        })?,
                    ),
                };
                let mut pinned = source(wire);
                pinned.size = pinned.size.or(target.source.size);
                let unknown_size = target.source.size.is_none();
                target = sql(inner.jobs.resolved(claim, &target.key, pinned)).await?;
                if unknown_size && let Some(size) = target.source.size {
                    progress.resolved_size(size);
                }
                if deferred && self.excluded(&target).await? {
                    return Ok(None);
                }
                if let Some(policy) = reuse {
                    reuse_key = (policy.key)(request, &target.source)?;
                }
            }
            if let Some(key) = reuse_key {
                slots.reuse = self
                    .acquire_slot(
                        inner.reuse_slot(request, &target.source.version, key),
                        attempt,
                        &mut description,
                        progress,
                    )
                    .await?;
                if slots.reuse.is_none() {
                    return Ok(None);
                }
            }
            let detached_transfer_id = if target.source.directory {
                if target.intent.is_none() {
                    sql(inner.jobs.pin_publication(claim, &target.key)).await?;
                    target = file_io::phase(Phase::Prepare, WaitReason::Database)
                        .observe(inner.jobs.prepare(claim, &target.key, None))
                        .await?;
                }
                None
            } else if target.intent.is_some() {
                seal(inner, &target, disk_stop, None, None, progress).await?;
                match inner.detached_file_reader() {
                    Some(reader) => {
                        reader
                            .active_transfer_id(&claim.snapshot().request.key, &target.key)
                            .await
                    }
                    None => None,
                }
            } else {
                return prepare_file(
                    self,
                    attempt,
                    progress,
                    &target,
                    &mut description,
                    file_attempt,
                )
                .await;
            };
            attempt.ensure_current()?;
            Ok(Some(PreparedTarget {
                target,
                detached_transfer_id,
            }))
        }
        .await;
        // Exclusions and pre-Read failures still own the description. Read and
        // Ready reuse each take it exactly once.
        let cleanup = release_unused(
            inner,
            self.plugin,
            self.context,
            attempt,
            description,
            progress,
        )
        .await;
        match result {
            Err(error) => Err(with_cleanup(error, cleanup.err())),
            Ok(value) => cleanup.map(|()| value),
        }
    }

    async fn excluded(&self, target: &TargetSnapshot) -> Result<bool> {
        let checked_at = std::time::Instant::now();
        if !self
            .inner
            .jobs
            .exclude_if_needed(self.claim, target)
            .await?
        {
            return Ok(false);
        }
        let progress = self.progress.for_target(&target.key);
        // A newly committed exclusion survives even if removing scratch fails.
        if !target.excluded {
            progress.confirmed_exclusion(checked_at);
        }
        if let Some(reader) = self.inner.detached_file_reader()
            && let Some(transfer_id) = reader
                .active_transfer_id(&self.claim.snapshot().request.key, &target.key)
                .await
        {
            reader.abort_transfer(&transfer_id).await?;
        }
        if let Some(name) = &target.stage_name {
            let staging = self.inner.staging()?;
            progress
                .stage(ProgressPhase::Cleanup, "cleanup")
                .observe(staging.remove(name))
                .await?;
        }
        progress.target_done();
        Ok(true)
    }

    async fn commit_targets(&self, targets: &[PreparedTarget]) -> Result<()> {
        // Independent sealed files may touch more historical shards than a single
        // graph transaction admits. Retry a smaller prefix after its rollback.
        let mut remaining = targets;
        let mut limit = targets.len();
        while !remaining.is_empty() {
            let len = remaining.len().min(limit);
            match self.commit_group(&remaining[..len]).await {
                Err(Error::Job(JobError::Item(ItemError::Capacity))) if len > 1 => {
                    limit = len.div_ceil(2);
                }
                result => {
                    result?;
                    remaining = &remaining[len..];
                }
            }
        }
        Ok(())
    }

    async fn commit_group(&self, entries: &[PreparedTarget]) -> Result<()> {
        self.attempt.ensure_current()?;
        let snapshots: Vec<TargetSnapshot> =
            entries.iter().map(|entry| entry.target.clone()).collect();
        let stages: Vec<_> = entries
            .iter()
            .map(|entry| {
                let progress = self.progress.for_target(&entry.target.key);
                progress.phase(ProgressPhase::Publish, ProgressStageState::Running);
                progress.stage(ProgressPhase::Publish, "publish")
            })
            .collect();
        let result = file_io::phase(Phase::Publish, WaitReason::Database)
            .observe(crate::jobs::publish_sealed_job_targets(
                &self.inner.store,
                self.claim,
                &snapshots,
            ))
            .await
            .map_err(|error| match error {
                // Publication compares a local seal with its durable intent.
                // A mismatch here is not evidence of a changed provider frame.
                JobError::SourceChanged => Error::SourceChanged,
                other => other.into(),
            });
        // Ready and the receipt commit atomically. Close every timer before
        // scratch cleanup, even if a later rollback retry splits this batch.
        let published_flags = match result {
            Ok(receipts) => {
                let mut receipts = receipts.iter().peekable();
                let mut flags = Vec::with_capacity(entries.len());
                for (entry, stage) in entries.iter().zip(stages) {
                    let receipt =
                        receipts.next_if(|r| r.object.reference.target_key == entry.target.key);
                    flags.push(receipt.is_some());
                    stage.published(receipt);
                }
                flags
            }
            Err(error) => {
                for stage in stages {
                    stage.fail(&error);
                }
                return Err(error);
            }
        };
        let detached_reader = self.inner.detached_file_reader();
        let mut settlement_error: Option<Error> = None;
        for (entry, was_published) in entries.iter().zip(published_flags) {
            let target = &entry.target;
            let progress = self.progress.for_target(&target.key);
            if !target.source.directory {
                progress.target_done();
            }
            progress.phase(ProgressPhase::Publish, ProgressStageState::Finished);
            let mut transfer_settled = true;
            if let (Some(reader), Some(transfer_id)) =
                (&detached_reader, entry.detached_transfer_id.as_deref())
            {
                let settled = if was_published {
                    reader.ack_published(transfer_id).await
                } else {
                    // Target was excluded during publication; require confirmed worker
                    // settlement before removing scratch.
                    reader.abort_transfer(transfer_id).await
                };
                if let Err(error) = settled {
                    transfer_settled = false;
                    settlement_error = Some(match settlement_error {
                        None => error,
                        Some(prev) => Error::combine(prev, error),
                    });
                }
            }
            if transfer_settled && let Some(name) = &target.stage_name {
                let staging = self.inner.staging()?;
                progress
                    .visible_stage(ProgressPhase::Cleanup, "cleanup")
                    .observe(
                        file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                            .observe(staging.remove(name)),
                    )
                    .await?;
            }
        }
        if let Some(error) = settlement_error {
            return Err(error);
        }
        Ok(())
    }
}

async fn resolve(
    inner: &Inner,
    plugin: &PluginHandle,
    context: &[u8],
    attempt: &Attempt,
    id: &str,
    progress: &ProgressState,
) -> Result<Target> {
    let stage = progress.visible_stage(ProgressPhase::Resolve, "resolve");
    let (provider_attempt, receiver) = progress.provider_attempt(attempt);
    let result = progress
        .observe(
            receiver,
            file_io::phase(Phase::Resolve, WaitReason::Provider).observe(async {
                Ok(plugin
                    .describe_when_ready(
                        &provider_attempt,
                        DiscoverRequest {
                            target: id.to_owned(),
                            context: context.to_vec(),
                            ..Default::default()
                        },
                        inner.config.call_timeout,
                    )
                    .await?)
            }),
        )
        .await;
    stage.result(&result);
    result
}

async fn release_unused(
    inner: &Inner,
    plugin: &PluginHandle,
    context: &[u8],
    attempt: &Attempt,
    description: Option<Target>,
    progress: &ProgressState,
) -> Result<()> {
    let Some(target) = description.filter(|target| target.release_lease_id != 0) else {
        return Ok(());
    };
    let cleanup = progress.stage(ProgressPhase::Cleanup, "release");
    let result = plugin
        .release_when_ready(
            attempt,
            ReleaseRequest {
                target: Some(target).into(),
                context: context.to_vec(),
                ..Default::default()
            },
            inner.config.call_timeout,
        )
        .await
        .map_err(|error| {
            // A file retry could now find a pinned version and bypass Release.
            // Preserve cancellation, but treat a refusal as failed cleanup.
            use weft_plugin_host::Error as HostError;
            match error {
                HostError::Cancelled | HostError::StaleAttempt => Error::Provider(error),
                _ => Error::Provider(HostError::Cleanup(Arc::new(error))),
            }
        });
    cleanup.result(&result);
    result
}

fn source(target: &Target) -> SourceTarget {
    SourceTarget {
        id: target.id.clone(),
        name: target.display_name.clone(),
        version: target.version.clone(),
        size: target.size,
        directory: target.directory,
        public_metadata: target.public_metadata.clone(),
    }
}

fn target_from_source(source: &SourceTarget) -> Target {
    Target {
        id: source.id.clone(),
        display_name: source.name.clone(),
        version: source.version.clone(),
        size: source.size,
        directory: source.directory,
        public_metadata: source.public_metadata.clone(),
        ..Default::default()
    }
}

async fn prepare_file(
    pipeline: &Pipeline<'_>,
    attempt: &Attempt,
    progress: &ProgressState,
    previous: &TargetSnapshot,
    description: &mut Option<Target>,
    file_attempt: &mut FileAttempt,
) -> Result<Option<PreparedTarget>> {
    let inner = pipeline.inner;
    let claim = pipeline.claim;
    let checkpoints = pipeline.checkpoints;
    // Aborting this file's writer must leave writers for sibling files alive.
    let writer_stop = pipeline.writer_stop.child_token();
    file_io::phase(Phase::Download, WaitReason::Provider)
        .observe(async {
            if let Some(reader) = inner.detached_file_reader() {
                return prepare_file_detached(
                    pipeline,
                    reader,
                    attempt,
                    progress,
                    previous,
                    description,
                    file_attempt,
                    writer_stop,
                )
                .await;
            }
            let describe = || {
                resolve(
                    inner,
                    pipeline.plugin,
                    pipeline.context,
                    attempt,
                    &previous.source.id,
                    progress,
                )
            };
            let remove_previous = async {
                if let Some(name) = &previous.stage_name {
                    let staging = inner.staging()?;
                    progress
                        .visible_stage(ProgressPhase::Cleanup, "cleanup")
                        .observe(
                            file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                                .observe(staging.remove(name)),
                        )
                        .await?;
                }
                Ok::<(), Error>(())
            };
            if let Some(ready) = progress
                .stage(ProgressPhase::Verify, "ready_lookup")
                .observe(sql(inner.jobs.ready_publication_file(claim, previous)))
                .await?
                && let Some(_reader) = progress
                    .stage(ProgressPhase::Verify, "ready_open")
                    .observe(open_ready_reader(inner, &ready.file))
                    .await?
            {
                release_unused(
                    inner,
                    pipeline.plugin,
                    pipeline.context,
                    attempt,
                    description.take(),
                    progress,
                )
                .await?;
                let size = ready.file.size;
                let reuse = progress.stage(ProgressPhase::Seal, "ready_reuse");
                let reused = sql(inner
                    .jobs
                    .prepare_ready_publication(claim, &previous.key, ready))
                .await
                .map_err(Error::from);
                let reused = match reused {
                    Ok(target) => {
                        reuse.finish(ProgressStageState::Reused);
                        target
                    }
                    Err(error) => {
                        reuse.fail(&error);
                        return Err(error);
                    }
                };
                remove_previous.await?;
                if previous.source.size.is_none() {
                    progress.resolved_size(size);
                }
                progress.phase(ProgressPhase::Seal, ProgressStageState::Reused);
                file_io::record(Counter::DedupHits, 1);
                attempt.ensure_current()?;
                return Ok(Some(PreparedTarget {
                    target: reused,
                    detached_transfer_id: None,
                }));
            }
            let resolved = match description {
                Some(wire) => wire,
                None => description.insert(describe().await.inspect_err(|_| {
                    if let FileAttempt::Retry {
                        describe_failed, ..
                    } = file_attempt
                    {
                        *describe_failed = true;
                    }
                })?),
            };
            let mut pinned = source(resolved);
            pinned.size = pinned.size.or(previous.source.size);
            let name = previous
                .stage_name
                .clone()
                .unwrap_or_else(|| format!("{}.part", uuid::Uuid::now_v7()));
            let staging = inner.staging()?;
            let recovered = if previous.stage_name.is_some() {
                previous.source.check_resolution(&pinned)?;
                let limit = claim.snapshot().request.max_file_bytes;
                progress
                    .stage(ProgressPhase::Verify, "recover")
                    .observe(staging.recover(&name, &pinned, limit, writer_stop.clone()))
                    .await?
            } else {
                None
            };
            let read_start = recovered.as_ref().map_or(0, |prefix| prefix.bytes);
            if let FileAttempt::Final {
                previous_high,
                failure,
            } = file_attempt
                && (read_start <= *previous_high || pipeline.stop_admission.is_cancelled())
            {
                return Err(failure.clone());
            }
            let target = sql(inner.jobs.resolve_for_transfer(
                claim,
                &previous.key,
                pinned,
                &name,
                read_start,
            ))
            .await?;
            if resolved.public_metadata != previous.source.public_metadata
                && pipeline.excluded(&target).await?
            {
                return Ok(None);
            }
            if recovered.is_none() {
                remove_previous.await?;
            }
            let size = target.source.size;
            if previous.source.size.is_none()
                && let Some(size) = size
            {
                progress.resolved_size(size);
            }
            let stage_write = progress.stage(ProgressPhase::Transfer, "stage_write");
            let writer = staging
                .writer(
                    &name,
                    &target.source,
                    recovered,
                    writer_stop.clone(),
                    progress.clone(),
                )
                .await;
            let writer = match writer {
                Ok(writer) => writer,
                Err(error) => {
                    stage_write.fail(&error);
                    return Err(error);
                }
            };
            progress.transfer(
                previous.high_water_bytes.min(read_start),
                read_start,
                size,
                previous.high_water_bytes,
            );
            let checkpoint_target: Arc<str> = Arc::from(target.key.as_str());
            let checkpoint_stage: Arc<str> = Arc::from(name.as_str());
            let (received, cleanup, cached_timeout) = 'read: {
                if let Err(error) = attempt.ensure_current() {
                    break 'read (Err(error.into()), Ok(()), None);
                }
                let (provider_attempt, receiver) = progress.provider_attempt(attempt);
                // Retain the opt-in description until the worker drains.
                // Either admission check can still prevent dispatch.
                let read_target = match description {
                    Some(target) if target.release_lease_id != 0 => Some(target.clone()),
                    _ => description.take(),
                };
                // One lease covers the entire remaining file, including a zero-length
                // Read at EOF. Only verified recovery blocks can move the start.
                let request = ReadRequest {
                    target: read_target.into(),
                    offset: read_start,
                    length: size.map(|size| size - read_start),
                    context: pipeline.context.to_vec(),
                    ..Default::default()
                };
                // Recovery can validate old blocks beyond the last SQL flush.
                // Only bytes beyond the reconciled frontier count for this Read.
                match file_attempt {
                    FileAttempt::First(high)
                    | FileAttempt::Retry {
                        retry_read_high: high,
                        ..
                    } => {
                        *high = Some(target.high_water_bytes);
                    }
                    FileAttempt::Final { .. } => {}
                }
                let mut stream = match progress
                    .stage(ProgressPhase::Transfer, "read_admission")
                    .observe(pipeline.plugin.read_when_ready(
                        &provider_attempt,
                        request,
                        inner.config.call_timeout,
                    ))
                    .await
                {
                    Ok(stream) => stream,
                    Err(error) => break 'read (Err(error), Ok(()), None),
                };
                // Admission only returns a stream. Measure the wait to the first
                // payload (or empty completion) independently of progress frames.
                let mut prefetch = Some(progress.stage(ProgressPhase::Transfer, "prefetch"));
                let mut transfer = None;
                let received: Result<()> = progress
                    .observe(receiver, async {
                        let mut bytes = read_start;
                        let mut complete = false;
                        while let Some(frame) = stream.message().await? {
                            file_io::record(Counter::ReceivedBytes, frame.data.len() as u64);
                            attempt.ensure_current()?;
                            if complete || frame.offset != bytes {
                                return Err(JobError::SourceChanged.into());
                            }
                            if (!frame.data.is_empty() || frame.complete)
                                && let Some(wait) = prefetch.take()
                            {
                                wait.finish(ProgressStageState::Finished);
                                transfer =
                                    Some(progress.stage(ProgressPhase::Transfer, "transfer"));
                            }
                            if !frame.data.is_empty() {
                                bytes = bytes
                                    .checked_add(frame.data.len() as u64)
                                    .ok_or(JobError::SourceChanged)?;
                                if bytes > claim.snapshot().request.max_file_bytes {
                                    return Err(JobError::FileSizeLimit {
                                        observed: bytes,
                                        limit: claim.snapshot().request.max_file_bytes,
                                    }
                                    .into());
                                }
                                if size.is_some_and(|size| bytes > size) {
                                    return Err(JobError::SourceChanged.into());
                                }
                                let credit = tokio::select! {
                                    biased;
                                    _ = writer_stop.cancelled() => return Err(Error::Cancelled),
                                    credit = checkpoints.reserve(frame.data.len()) => credit?,
                                };
                                writer.write(frame.data).await?;
                                checkpoints
                                    .received(&checkpoint_target, &checkpoint_stage, bytes, credit)
                                    .await?;
                                progress.transfer(
                                    frame.offset,
                                    bytes,
                                    size,
                                    target.high_water_bytes,
                                );
                            }
                            complete = frame.complete;
                        }
                        if !complete || size.is_some_and(|size| bytes != size) {
                            return Err(JobError::SourceChanged.into());
                        }
                        Ok(())
                    })
                    .await;
                if let Some(stage) = prefetch.or(transfer) {
                    stage.result(&received);
                }
                if received.is_err() {
                    writer_stop.cancel();
                }
                // Capture the actual cached worker result before cancellation.
                // The join itself must never supply its own replay evidence.
                let cached_timeout = stream
                    .cached_read_timeout()
                    .map(|timeout| Arc::new(Error::Provider(timeout.clone())));
                // Join the original call even after clean EOF or a local writer failure.
                let cleanup = progress
                    .stage(ProgressPhase::Cleanup, "rpc_drain")
                    .observe(
                        file_io::phase(Phase::RpcDrain, WaitReason::OwnedDrain)
                            .observe(stream.cancel_and_wait()),
                    )
                    .await;
                if !stream.read_skipped() {
                    *description = None;
                }
                (received, cleanup, cached_timeout)
            };
            if received.is_err() || cleanup.is_err() {
                writer_stop.cancel();
            }
            let verification = progress.visible_stage(ProgressPhase::Verify, "verify");
            let disk = writer.finish().await;
            stage_write.result(&disk);
            // A complete frame can still be followed by DataLoss. After the
            // writer joins, no queued frame can recreate a discarded digest.
            let discard = received.as_ref().is_err_and(untrusted_read)
                || cleanup.as_ref().is_err_and(untrusted_read);
            let verified = match (received, cleanup, disk) {
                (Ok(()), Ok(()), Ok(verified)) => Ok(verified),
                (Err(Error::Invalid("staging worker ended")), cleanup, Err(disk)) => {
                    Err(with_cleanup(disk, cleanup.err()))
                }
                (Err(error), cleanup, disk) => {
                    let read = with_read_cleanup(error, cleanup.err(), cached_timeout);
                    Err(with_cleanup(read, disk.err()))
                }
                (Ok(()), Err(error), disk) => Err(with_cleanup(error, disk.err())),
                (Ok(()), Ok(()), Err(error)) => Err(error),
            };
            verification.result(&verified);
            let verified = match verified {
                Ok(verified) => verified,
                Err(mut error) => {
                    if discard {
                        let cleanup = progress
                            .stage(ProgressPhase::Cleanup, "discard")
                            .observe(staging.discard_untrusted_read(&name, read_start))
                            .await;
                        error = with_cleanup(error, cleanup.err());
                    }
                    let flush = progress
                        .stage(ProgressPhase::Cleanup, "flush")
                        .observe(checkpoints.flush())
                        .await;
                    return Err(with_cleanup(error, flush.err()));
                }
            };
            attempt.ensure_current()?;
            let Verified { hash, size, owned } = verified;
            let file = ItemFile {
                hash,
                size,
                media_type: "application/octet-stream".into(),
            };
            // Verified EOF, final progress and the immutable intent settle before CAS sealing.
            // The readiness observation lasts until this same transaction returns its durable result.
            let readiness = file_io::phase(Phase::CasReady, WaitReason::Database);
            let (prepared, ready) = progress
                .stage(ProgressPhase::Verify, "prepare")
                .observe(
                    file_io::phase(Phase::Prepare, WaitReason::Database)
                        .observe(readiness.observe(checkpoints.prepare(target.key, file))),
                )
                .await?;
            if target.source.size.is_none() {
                progress.resolved_size(size);
            }
            seal(
                inner,
                &prepared,
                pipeline.disk_stop,
                owned,
                Some(ready),
                progress,
            )
            .await?;
            attempt.ensure_current()?;
            Ok(Some(PreparedTarget {
                target: prepared,
                detached_transfer_id: None,
            }))
        })
        .await
}

#[allow(clippy::too_many_arguments)]
async fn prepare_file_detached(
    pipeline: &Pipeline<'_>,
    reader: Arc<dyn DetachedFileReader>,
    attempt: &Attempt,
    progress: &ProgressState,
    previous: &TargetSnapshot,
    description: &mut Option<Target>,
    file_attempt: &mut FileAttempt,
    writer_stop: CancellationToken,
) -> Result<Option<PreparedTarget>> {
    let inner = pipeline.inner;
    let claim = pipeline.claim;
    let checkpoints = pipeline.checkpoints;
    let job_key = &claim.snapshot().request.key;
    let staging = inner.staging()?;

    let existing_transfer = reader.active_transfer_id(job_key, &previous.key).await;
    let (target, name, read_start) = if existing_transfer.is_some()
        && let Some(existing_stage) = previous.stage_name.clone()
    {
        // Re-attaching to an already-running or completed detached transfer on an
        // adopted claim: preserve its live stage file and durable staged_bytes
        // without re-describing or running staging.recover against an active writer.
        (previous.clone(), existing_stage, previous.staged_bytes)
    } else {
        let describe = || {
            resolve(
                inner,
                pipeline.plugin,
                pipeline.context,
                attempt,
                &previous.source.id,
                progress,
            )
        };
        let remove_previous = async {
            if let Some(name) = &previous.stage_name {
                progress
                    .visible_stage(ProgressPhase::Cleanup, "cleanup")
                    .observe(
                        file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                            .observe(staging.remove(name)),
                    )
                    .await?;
            }
            Ok::<(), Error>(())
        };
        if let Some(ready) = progress
            .stage(ProgressPhase::Verify, "ready_lookup")
            .observe(sql(inner.jobs.ready_publication_file(claim, previous)))
            .await?
            && let Some(_reader) = progress
                .stage(ProgressPhase::Verify, "ready_open")
                .observe(open_ready_reader(inner, &ready.file))
                .await?
        {
            release_unused(
                inner,
                pipeline.plugin,
                pipeline.context,
                attempt,
                description.take(),
                progress,
            )
            .await?;
            let size = ready.file.size;
            let reuse = progress.stage(ProgressPhase::Seal, "ready_reuse");
            let reused = sql(inner
                .jobs
                .prepare_ready_publication(claim, &previous.key, ready))
            .await
            .map_err(Error::from);
            let reused = match reused {
                Ok(target) => {
                    reuse.finish(ProgressStageState::Reused);
                    target
                }
                Err(error) => {
                    reuse.fail(&error);
                    return Err(error);
                }
            };
            remove_previous.await?;
            if previous.source.size.is_none() {
                progress.resolved_size(size);
            }
            progress.phase(ProgressPhase::Seal, ProgressStageState::Reused);
            file_io::record(Counter::DedupHits, 1);
            attempt.ensure_current()?;
            return Ok(Some(PreparedTarget {
                target: reused,
                detached_transfer_id: None,
            }));
        }
        let resolved = match description {
            Some(wire) => wire,
            None => description.insert(describe().await.inspect_err(|_| {
                if let FileAttempt::Retry {
                    describe_failed, ..
                } = file_attempt
                {
                    *describe_failed = true;
                }
            })?),
        };
        let mut pinned = source(resolved);
        pinned.size = pinned.size.or(previous.source.size);
        let name = previous
            .stage_name
            .clone()
            .unwrap_or_else(|| format!("{}.part", uuid::Uuid::now_v7()));
        let recovered = if previous.stage_name.is_some() {
            previous.source.check_resolution(&pinned)?;
            let limit = claim.snapshot().request.max_file_bytes;
            progress
                .stage(ProgressPhase::Verify, "recover")
                .observe(staging.recover(&name, &pinned, limit, writer_stop.clone()))
                .await?
        } else {
            None
        };
        let read_start = recovered.as_ref().map_or(0, |prefix| prefix.bytes);
        let had_recovered = recovered.is_some();
        // Release open file handles before the detached worker opens `<stage_dir>/<name>`.
        drop(recovered);
        if let FileAttempt::Final {
            previous_high,
            failure,
        } = file_attempt
            && (read_start <= *previous_high || pipeline.stop_admission.is_cancelled())
        {
            return Err(failure.clone());
        }
        let target =
            sql(inner
                .jobs
                .resolve_for_transfer(claim, &previous.key, pinned, &name, read_start))
            .await?;
        if resolved.public_metadata != previous.source.public_metadata
            && pipeline.excluded(&target).await?
        {
            return Ok(None);
        }
        if !had_recovered
            && reader
                .active_transfer_id(job_key, &previous.key)
                .await
                .is_none()
        {
            remove_previous.await?;
        }
        (target, name, read_start)
    };

    let size = target.source.size;
    if previous.source.size.is_none()
        && let Some(size) = size
    {
        progress.resolved_size(size);
    }
    if pipeline.handoff_stop.is_cancelled() {
        return Err(
            if reader.can_detach_for_handoff(job_key).await
                && reader.has_live_transfer(job_key).await
            {
                Error::HandedOff
            } else {
                Error::Cancelled
            },
        );
    }
    attempt.ensure_current()?;
    staging.reserve_detached(&name, size.unwrap_or(read_start))?;
    match file_attempt {
        FileAttempt::First(high)
        | FileAttempt::Retry {
            retry_read_high: high,
            ..
        } => {
            *high = Some(target.high_water_bytes);
        }
        FileAttempt::Final { .. } => {}
    }
    progress.transfer(
        previous.high_water_bytes.min(read_start),
        read_start,
        size,
        previous.high_water_bytes,
    );

    // Retain `description` across every fallible pre-dispatch check above so
    // `prepare_target` releases unused leases via `release_unused`. Consume it
    // only once dispatch to `reader.read_file` is guaranteed.
    let read_target = description
        .take()
        .unwrap_or_else(|| target_from_source(&target.source));

    let checkpoint_target: Arc<str> = Arc::from(target.key.as_str());
    let checkpoint_stage: Arc<str> = Arc::from(name.as_str());
    let max_file_bytes = claim.snapshot().request.max_file_bytes;
    let request = DetachedReadRequest {
        job_key: job_key.clone(),
        target_key: target.key.clone(),
        stage_name: name.clone(),
        stage_dir: staging.dir().to_path_buf(),
        attempt: attempt.clone(),
        claim_worker_id: claim.snapshot().worker_id.clone().unwrap_or_default(),
        claim_token: claim.lease_proof().token,
        plugin_id: claim.snapshot().request.plugin_id.clone(),
        artifact: claim.snapshot().request.artifact.clone(),
        target: read_target,
        read_start,
        expected_size: size,
        max_file_bytes,
        context: pipeline.context.to_vec(),
    };

    let (bytes_tx, mut bytes_rx) = tokio::sync::watch::channel(read_start);
    let live_reported_bytes = Arc::new(AtomicU64::new(read_start));
    let capacity_exceeded = Arc::new(AtomicBool::new(false));
    let high_water = target.high_water_bytes;
    let report_live = {
        let progress = progress.clone();
        let live_reported = live_reported_bytes.clone();
        move |bytes: u64| -> bool {
            let capped = bytes.min(max_file_bytes);
            let mut current = live_reported.load(Ordering::Relaxed);
            while capped > current {
                match live_reported.compare_exchange_weak(
                    current,
                    capped,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        progress.transfer(current, capped, size, high_water);
                        return true;
                    }
                    Err(observed) => current = observed,
                }
            }
            false
        }
    };
    let on_bytes: DetachedProgressSink = {
        let on_bytes_staging = staging.clone();
        let on_bytes_stage_name = name.clone();
        let on_bytes_capacity_exceeded = capacity_exceeded.clone();
        let on_bytes_cancel = writer_stop.clone();
        let on_bytes_report = report_live.clone();
        Arc::new(move |bytes| {
            if size.is_none()
                && on_bytes_staging
                    .try_reserve_incremental(&on_bytes_stage_name, bytes)
                    .is_err()
            {
                on_bytes_capacity_exceeded.store(true, Ordering::Release);
                on_bytes_cancel.cancel();
                return;
            }
            if on_bytes_report(bytes) {
                bytes_tx.send_replace(bytes.min(max_file_bytes));
            }
        })
    };

    let read_done = CancellationToken::new();
    let pump_done = read_done.clone();
    let pump_handoff = pipeline.handoff_stop.clone();
    let pump_cancel = writer_stop.clone();
    let pump_live_reported = live_reported_bytes.clone();
    let pump = async {
        let mut durable_checkpoint_bytes = read_start;
        loop {
            let next = tokio::select! {
                biased;
                changed = bytes_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    *bytes_rx.borrow_and_update()
                }
                _ = pump_done.cancelled() => break,
            };
            let capped = next.min(max_file_bytes);
            while durable_checkpoint_bytes < capped {
                let step = (capped - durable_checkpoint_bytes)
                    .min(weft_plugin_sdk::MAX_CHUNK_BYTES as u64)
                    as usize;
                let credit = match checkpoints.reserve(step).await {
                    Ok(credit) => credit,
                    Err(error) => {
                        if !pump_handoff.is_cancelled() {
                            pump_cancel.cancel();
                        }
                        return Err(error);
                    }
                };
                durable_checkpoint_bytes += step as u64;
                if let Err(error) = checkpoints
                    .received(
                        &checkpoint_target,
                        &checkpoint_stage,
                        durable_checkpoint_bytes,
                        credit,
                    )
                    .await
                {
                    if !pump_handoff.is_cancelled() {
                        pump_cancel.cancel();
                    }
                    return Err(error);
                }
            }
        }
        // Drain the final reported progress frontier after `read_future` finishes
        // (whether by completion, error, cancellation, or handoff) so pending
        // checkpoints are never lost.
        let final_frontier = (*bytes_rx.borrow_and_update())
            .max(pump_live_reported.load(Ordering::Acquire))
            .min(max_file_bytes);
        while durable_checkpoint_bytes < final_frontier {
            let step = (final_frontier - durable_checkpoint_bytes)
                .min(weft_plugin_sdk::MAX_CHUNK_BYTES as u64) as usize;
            let credit = checkpoints.reserve(step).await?;
            durable_checkpoint_bytes += step as u64;
            checkpoints
                .received(
                    &checkpoint_target,
                    &checkpoint_stage,
                    durable_checkpoint_bytes,
                    credit,
                )
                .await?;
        }
        Ok::<u64, Error>(durable_checkpoint_bytes)
    };

    let transfer_stage = progress.stage(ProgressPhase::Transfer, "detached_transfer");
    let read_future = async {
        let res = reader
            .read_file(
                request,
                on_bytes,
                pipeline.handoff_stop.clone(),
                writer_stop.clone(),
            )
            .await;
        read_done.cancel();
        res
    };
    let (read_result, pump_result) = tokio::join!(read_future, pump);
    transfer_stage.result(&read_result);

    let external_stop = pipeline.writer_stop.is_cancelled()
        || pipeline.handoff_stop.is_cancelled()
        || attempt.ensure_current().is_err();
    if capacity_exceeded.load(Ordering::Acquire) && !external_stop {
        let mut error = Error::Capacity;
        let active_tid = match &read_result {
            Ok(res) => Some(res.transfer_id.clone()),
            Err(_) => reader.active_transfer_id(job_key, &target.key).await,
        };
        let mut settled = true;
        if let Some(tid) = active_tid
            && let Err(abort_err) = reader.abort_transfer(&tid).await
        {
            settled = false;
            error = with_cleanup(error, Some(abort_err));
        }
        if settled {
            staging.reconcile_detached_reservation(&name);
        }
        let flush = progress
            .stage(ProgressPhase::Cleanup, "flush")
            .observe(checkpoints.flush())
            .await;
        let error = with_cleanup(error, pump_result.err());
        return Err(with_cleanup(error, flush.err()));
    }

    if matches!(read_result, Err(Error::HandedOff))
        || (pipeline.handoff_stop.is_cancelled()
            && read_result.as_ref().is_err_and(Error::interrupted))
    {
        if reader.can_detach_for_handoff(job_key).await && reader.has_live_transfer(job_key).await {
            return Err(Error::HandedOff);
        }
        staging.reconcile_detached_reservation(&name);
        let flush = progress
            .stage(ProgressPhase::Cleanup, "flush")
            .observe(checkpoints.flush())
            .await;
        let error = with_cleanup(Error::Cancelled, pump_result.err());
        return Err(with_cleanup(error, flush.err()));
    }
    let res = match read_result {
        Ok(res) => res,
        Err(mut error) => {
            let mut settled = true;
            if untrusted_read(&error)
                && let Some(transfer_id) = reader.active_transfer_id(job_key, &target.key).await
                && let Err(abort_err) = reader.abort_transfer(&transfer_id).await
            {
                settled = false;
                error = with_cleanup(error, Some(abort_err));
            }
            if settled {
                staging.reconcile_detached_reservation(&name);
                if untrusted_read(&error) {
                    let cleanup = progress
                        .stage(ProgressPhase::Cleanup, "discard")
                        .observe(staging.discard_untrusted_read(&name, read_start))
                        .await;
                    error = with_cleanup(error, cleanup.err());
                }
            }
            let flush = progress
                .stage(ProgressPhase::Cleanup, "flush")
                .observe(checkpoints.flush())
                .await;
            let error = with_cleanup(error, pump_result.err());
            return Err(with_cleanup(error, flush.err()));
        }
    };
    if pipeline.handoff_stop.is_cancelled() {
        if reader.can_detach_for_handoff(job_key).await && reader.has_live_transfer(job_key).await {
            return Err(Error::HandedOff);
        }
        staging.reconcile_detached_reservation(&name);
        let flush = progress
            .stage(ProgressPhase::Cleanup, "flush")
            .observe(checkpoints.flush())
            .await;
        let error = with_cleanup(Error::Cancelled, pump_result.err());
        return Err(with_cleanup(error, flush.err()));
    }
    let mut durable_checkpoint_bytes = pump_result?;
    attempt.ensure_current()?;

    if res.size > max_file_bytes {
        let mut error: Error = JobError::FileSizeLimit {
            observed: res.size,
            limit: max_file_bytes,
        }
        .into();
        match reader.abort_transfer(&res.transfer_id).await {
            Ok(()) => staging.reconcile_detached_reservation(&name),
            Err(abort_err) => error = with_cleanup(error, Some(abort_err)),
        }
        let flush = progress
            .stage(ProgressPhase::Cleanup, "flush")
            .observe(checkpoints.flush())
            .await;
        return Err(with_cleanup(error, flush.err()));
    }
    let observed_live = live_reported_bytes.load(Ordering::Acquire);
    if size.is_some_and(|expected| res.size != expected)
        || res.size < durable_checkpoint_bytes
        || res.size < observed_live
    {
        let mut error = Error::SourceChanged;
        match reader.abort_transfer(&res.transfer_id).await {
            Ok(()) => {
                let cleanup = progress
                    .stage(ProgressPhase::Cleanup, "discard")
                    .observe(staging.discard_untrusted_read(&name, read_start))
                    .await;
                staging.reconcile_detached_reservation(&name);
                error = with_cleanup(error, cleanup.err());
            }
            Err(abort_err) => error = with_cleanup(error, Some(abort_err)),
        }
        let flush = progress
            .stage(ProgressPhase::Cleanup, "flush")
            .observe(checkpoints.flush())
            .await;
        return Err(with_cleanup(error, flush.err()));
    }
    if size.is_none()
        && let Err(mut error) = staging.reserve_detached(&name, res.size)
    {
        match reader.abort_transfer(&res.transfer_id).await {
            Ok(()) => staging.reconcile_detached_reservation(&name),
            Err(abort_err) => error = with_cleanup(error, Some(abort_err)),
        }
        let flush = progress
            .stage(ProgressPhase::Cleanup, "flush")
            .observe(checkpoints.flush())
            .await;
        return Err(with_cleanup(error, flush.err()));
    }
    while durable_checkpoint_bytes < res.size {
        let step = (res.size - durable_checkpoint_bytes)
            .min(weft_plugin_sdk::MAX_CHUNK_BYTES as u64) as usize;
        let credit = tokio::select! {
            biased;
            _ = pipeline.handoff_stop.cancelled() => {
                return Err(
                    if reader.can_detach_for_handoff(job_key).await
                        && reader.has_live_transfer(job_key).await
                    {
                        Error::HandedOff
                    } else {
                        Error::Cancelled
                    },
                );
            }
            _ = writer_stop.cancelled() => return Err(Error::Cancelled),
            credit = checkpoints.reserve(step) => credit?,
        };
        durable_checkpoint_bytes += step as u64;
        checkpoints
            .received(
                &checkpoint_target,
                &checkpoint_stage,
                durable_checkpoint_bytes,
                credit,
            )
            .await?;
    }
    report_live(res.size);

    let seal_stage = progress.visible_stage(ProgressPhase::Seal, "seal");
    let sealed_manifest = inner
        .seal_detached_staged_file(&res.stage_path, res.size, &res.sha256, pipeline.disk_stop)
        .await;
    seal_stage.result(&sealed_manifest);
    let manifest = match sealed_manifest {
        Ok(manifest) => manifest,
        Err(mut error) => {
            if matches!(error, Error::SourceChanged) {
                match reader.abort_transfer(&res.transfer_id).await {
                    Ok(()) => {
                        let cleanup = progress
                            .stage(ProgressPhase::Cleanup, "discard")
                            .observe(staging.discard_untrusted_read(&name, read_start))
                            .await;
                        staging.reconcile_detached_reservation(&name);
                        error = with_cleanup(error, cleanup.err());
                    }
                    Err(abort_err) => error = with_cleanup(error, Some(abort_err)),
                }
            }
            if !pipeline.handoff_stop.is_cancelled() {
                let flush = progress
                    .stage(ProgressPhase::Cleanup, "flush")
                    .observe(checkpoints.flush())
                    .await;
                return Err(with_cleanup(error, flush.err()));
            }
            return Err(error);
        }
    };

    let file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let readiness = file_io::phase(Phase::CasReady, WaitReason::Database);
    let (prepared, _) = progress
        .stage(ProgressPhase::Verify, "prepare")
        .observe(
            file_io::phase(Phase::Prepare, WaitReason::Database)
                .observe(readiness.observe(checkpoints.prepare(target.key, file))),
        )
        .await?;
    if target.source.size.is_none() {
        progress.resolved_size(manifest.size);
    }
    sql(inner
        .jobs
        .sealed(claim, &prepared.key, &manifest.hash, manifest.size))
    .await?;
    attempt.ensure_current()?;
    Ok(Some(PreparedTarget {
        target: prepared,
        detached_transfer_id: Some(res.transfer_id),
    }))
}

/// Ready SQL facts attest to verified bytes. Opening the manifest also checks
/// that the local blob exists at the expected size.
async fn open_ready_reader(
    inner: &Inner,
    file: &ItemFile,
) -> Result<Option<weft_core::files::FileReader>> {
    match inner.files.open_reader(&file.hash).await {
        Ok(reader)
            if reader.manifest().hash == file.hash && reader.manifest().size == file.size =>
        {
            Ok(Some(reader))
        }
        Ok(_) => Err(Error::SourceChanged),
        Err(weft_core::managed_files::ManagedFileError::File(weft_core::files::FileError::Io(
            error,
        ))) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn seal(
    inner: &Inner,
    target: &TargetSnapshot,
    stop: &weft_core::CancellationToken,
    owned: Option<OwnedFile>,
    ready: Option<bool>,
    progress: &ProgressState,
) -> Result<()> {
    let file = target
        .intent
        .as_ref()
        .and_then(|intent| intent.file.as_ref())
        .ok_or(JobError::Schema)?;
    let stage = progress.visible_stage(ProgressPhase::Seal, "seal");
    let result: Result<bool> = async {
        let ready = match ready {
            Some(ready) => ready,
            None => {
                file_io::phase(Phase::CasReady, WaitReason::Database)
                    .observe(inner.store.has_ready_file(&file.hash, file.size))
                    .await?
            }
        };
        let reused = if ready {
            open_ready_reader(inner, file).await?.is_some()
        } else if owned.is_none() {
            // A crash may leave published bytes before SQL recorded Ready. An unproven
            // object still needs full verification when no live candidate is available.
            match inner.files.ready_path(&file.hash).await {
                Ok(path) => {
                    let size = tokio::task::spawn_blocking(move || {
                        std::fs::metadata(path).map(|m| m.len())
                    })
                    .await??;
                    if size != file.size {
                        return Err(Error::SourceChanged);
                    }
                    true
                }
                Err(weft_core::managed_files::ManagedFileError::File(
                    weft_core::files::FileError::Io(error),
                )) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            }
        } else {
            false
        };
        if reused {
            file_io::record(Counter::DedupHits, 1);
        } else {
            let manifest = if let Some(owned) = owned {
                if owned.manifest().hash != file.hash || owned.manifest().size != file.size {
                    return Err(Error::SourceChanged);
                }
                inner
                    .files
                    .seal_owned_stream_cancellable(owned, stop.clone())
                    .await?
            } else {
                let path = inner
                    .staging()?
                    .path(target.stage_name.as_deref().ok_or(JobError::Schema)?)?;
                inner
                    .files
                    .import_file_cancellable(path, stop.clone())
                    .await?
            };
            if manifest.hash != file.hash || manifest.size != file.size {
                return Err(Error::SourceChanged);
            }
        }
        Ok(reused)
    }
    .await;
    match result {
        Ok(true) => stage.finish(ProgressStageState::Reused),
        Ok(false) => stage.finish(ProgressStageState::Finished),
        Err(error) => {
            stage.fail(&error);
            return Err(error);
        }
    }
    Ok(())
}

async fn sql<T, E>(
    future: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    file_io::phase(Phase::Sql, WaitReason::Database)
        .observe(future)
        .await
}

fn untrusted_read(error: &Error) -> bool {
    use weft_plugin_host::Error as HostError;

    fn data_loss(error: &HostError) -> bool {
        match error {
            HostError::Rpc(rpc) | HostError::Protocol(rpc) => {
                rpc.code == weft_plugin_sdk::ErrorCode::DataLoss
            }
            HostError::Cleanup(cleanup) => data_loss(cleanup),
            HostError::CallCleanup { cause, cleanup } => data_loss(cause) || data_loss(cleanup),
            HostError::CallObservation { cause, observation } => {
                data_loss(cause) || data_loss(observation)
            }
            _ => false,
        }
    }

    matches!(
        error,
        Error::SourceChanged | Error::Job(JobError::SourceChanged)
    ) || matches!(error, Error::Provider(e) if data_loss(e))
}

fn with_read_cleanup(
    error: Error,
    cleanup: Option<Error>,
    cached_timeout: Option<Arc<Error>>,
) -> Error {
    use weft_plugin_host::Error as Host;
    match (error, cleanup, cached_timeout) {
        (Error::Provider(Host::Timeout), Some(Error::Provider(Host::Timeout)), Some(timeout)) => {
            // Preserve both strict branches, including their original type.
            Error::Cleanup {
                cause: timeout.clone(),
                cleanup: timeout,
            }
        }
        (error, cleanup, _) => with_cleanup(error, cleanup),
    }
}

fn join_data_errors(primary: Error, sibling: Error) -> Error {
    primary
        .concurrent_wait(&sibling)
        .unwrap_or_else(|| with_cleanup(primary, Some(sibling)))
}

fn with_cleanup(error: Error, cleanup: Option<Error>) -> Error {
    match cleanup {
        Some(cleanup) if !cleanup.interrupted() => Error::combine(error, cleanup),
        _ => error,
    }
}
