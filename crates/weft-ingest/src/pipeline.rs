mod checkpoint;
pub(crate) use checkpoint::ProgressWrites;

use crate::jobs::{JobClaim, JobError, MAX_PAGE, SourceTarget, TargetSnapshot};
use crate::{Error, Result, disk::Verified, progress::ProgressState, runtime::Inner};
use futures::stream::{FuturesUnordered, StreamExt};
use std::sync::Arc;
use tokio::sync::mpsc;
use weft_core::diagnostics::file_io::{self, Counter, Phase, WaitReason};
use weft_core::files::OwnedFile;
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{
    CancellationToken, DiscoverRequest, ProgressPhase, ProgressStageState, ReadRequest,
    ResolveRequest, Target,
};
use weft_storage::items::{ItemError, ItemFile};

// Each Read keeps the existing per-call deadline, including provider work and
// backpressure. Windowing bounds a call without limiting the whole-file duration.
const READ_WINDOW_BYTES: u64 = 64 * 1024 * 1024;
const TARGET_CONCURRENCY: usize = 4;

pub(crate) async fn run(
    inner: &Arc<Inner>,
    lease: (&JobClaim, &tokio::sync::watch::Sender<tokio::time::Instant>),
    plugin: &PluginHandle,
    context: &[u8],
    observed: (&Attempt, &ProgressState),
    disk_stop: &weft_core::CancellationToken,
    writer_stop: &CancellationToken,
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
        let root = sql(inner.jobs.record_root(claim, source(&target))).await?;
        progress.discovered([&root.source]);
        (root.key.clone(), (!root.source.directory).then_some(root))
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
        root,
    };
    let (files, receive) = mpsc::channel(256);
    let discovery = async {
        let result = pipeline.discover(files, first_file).await;
        if result.is_err() {
            pipeline.cancel();
        }
        result
    };
    let (discovered, downloaded) = tokio::join!(discovery, pipeline.downloads(receive));
    drop(checkpoints);
    let flushed = checkpoint_task.await?;
    let work = match (discovered, downloaded) {
        (Err(discovery), Err(download)) if discovery.interrupted() => Err(download),
        (Err(discovery), download) => Err(with_cleanup(discovery, download.err())),
        (_, result) => result,
    };
    match (work, flushed) {
        (Err(error), flush) => return Err(with_cleanup(error, flush.err())),
        (Ok(()), flush) => flush?,
    }
    while may_have_placements && let Some(placement) = sql(inner.jobs.next_placement(key)).await? {
        attempt.ensure_current()?;
        progress.target(Some(&placement.target_key));
        progress.phase(ProgressPhase::Publish, ProgressStageState::Running);
        file_io::phase(Phase::Publish, WaitReason::Database)
            .observe(crate::jobs::publish_job_placement(
                &inner.store,
                claim,
                &placement.parent_item_id,
                &placement.target_key,
            ))
            .await?;
        progress.phase(ProgressPhase::Publish, ProgressStageState::Finished);
    }
    Ok(())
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
    root: String,
}

impl Pipeline<'_> {
    fn cancel(&self) {
        self.attempt.cancel();
        self.disk_stop.cancel();
        self.writer_stop.cancel();
    }

    async fn discover(
        &self,
        files: mpsc::Sender<TargetSnapshot>,
        first_file: Option<TargetSnapshot>,
    ) -> Result<()> {
        if let Some(file) = first_file {
            files.send(file).await.map_err(|_| Error::Cancelled)?;
            self.progress.discovered_all();
            return Ok(());
        }
        let key = &self.claim.snapshot().request.key;
        let mut after = String::new();
        loop {
            let page = sql(self.inner.jobs.pending_files(key, &after, MAX_PAGE)).await?;
            let Some(last) = page.last() else { break };
            after.clone_from(&last.key);
            for target in page {
                self.attempt.ensure_current()?;
                files.send(target).await.map_err(|_| Error::Cancelled)?;
            }
        }
        while let Some(directory) = sql(self.inner.jobs.next_directory(key)).await? {
            self.attempt.ensure_current()?;
            let progress = self.progress.for_target(&directory.key);
            if directory.item_id.is_none() {
                if let Some(target) = self.prepare_target(directory.clone()).await? {
                    self.commit_targets(std::slice::from_ref(&target)).await?;
                }
            }
            drop(files.reserve().await.map_err(|_| Error::Cancelled)?);
            progress.phase(ProgressPhase::Discover, ProgressStageState::Running);
            let (attempt, receiver) = progress.provider_attempt(self.attempt);
            let request = DiscoverRequest {
                target: directory.source.id.clone(),
                cursor: directory.cursor.clone(),
                page_size: MAX_PAGE,
                context: self.context.to_vec(),
                ..Default::default()
            };
            file_io::phase(Phase::Discover, WaitReason::Provider)
                .observe(progress.observe(receiver, async {
                    if self.plugin.manifest().streaming_discover {
                        let mut stream = self.plugin.discover_stream(
                            &attempt,
                            request,
                            self.inner.config.call_timeout,
                        )?;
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
                                    frame.cursor.clone(),
                                    &frame.targets,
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
                    } else {
                        let page = self
                            .plugin
                            .discover(&attempt, request, self.inner.config.call_timeout)
                            .await?;
                        self.record_batch(
                            &files,
                            &progress,
                            &directory.key,
                            &directory.cursor,
                            page.next_cursor,
                            &page.targets,
                        )
                        .await?;
                    }
                    Ok(())
                }))
                .await?;
            progress.phase(ProgressPhase::Discover, ProgressStageState::Finished);
        }
        self.progress.discovered_all();
        Ok(())
    }

    async fn record_batch(
        &self,
        files: &mpsc::Sender<TargetSnapshot>,
        progress: &ProgressState,
        directory: &str,
        cursor: &[u8],
        next: Vec<u8>,
        targets: &[Target],
    ) -> Result<()> {
        let entries = targets.iter().map(source).collect::<Vec<_>>();
        let inserted = sql(self
            .inner
            .jobs
            .record_page(self.claim, directory, cursor, next, &entries))
        .await?;
        progress.discovered(inserted.iter().map(|target| &target.source));
        for target in inserted
            .into_iter()
            .filter(|target| !target.source.directory)
        {
            files.send(target).await.map_err(|_| Error::Cancelled)?;
        }
        Ok(())
    }

    async fn downloads(&self, files: mpsc::Receiver<TargetSnapshot>) -> Result<()> {
        let (send, mut sealed) = mpsc::channel(MAX_PAGE as usize);
        let publish = async move {
            let mut batch = Vec::new();
            while let Some(first) = sealed.recv().await {
                batch.push(first);
                // Coalesce continuous arrivals up to MAX_PAGE while keeping idle latency <= 5 ms.
                let max_deadline =
                    tokio::time::Instant::now() + std::time::Duration::from_millis(50);
                while batch.len() < MAX_PAGE as usize {
                    let idle_deadline =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(5);
                    let deadline = idle_deadline.min(max_deadline);
                    match tokio::time::timeout_at(deadline, sealed.recv()).await {
                        Ok(Some(next)) => batch.push(next),
                        _ => break,
                    }
                }
                if let Err(error) = self.commit_targets(&batch).await {
                    self.cancel();
                    return Err(error);
                }
                batch.clear();
            }
            Ok(())
        };
        let (prepared, committed) = tokio::join!(self.prepare_files(files, send), publish);
        match (prepared, committed) {
            (Err(a), Err(b)) if a.interrupted() => Err(b),
            (Err(a), b) => Err(with_cleanup(a, b.err())),
            (Ok(()), b) => b,
        }
    }

    async fn prepare_files(
        &self,
        mut files: mpsc::Receiver<TargetSnapshot>,
        sealed: mpsc::Sender<TargetSnapshot>,
    ) -> Result<()> {
        let concurrency = if self.plugin.manifest().protocol_version >= 3 {
            TARGET_CONCURRENCY
        } else {
            1
        };
        let mut active = FuturesUnordered::new();
        let mut open = true;
        let mut failure = None;
        while open || !active.is_empty() {
            tokio::select! {
                target = files.recv(), if open && active.len() < concurrency => {
                    if let Some(target) = target {
                        active.push(self.prepare_target(target));
                    } else {
                        open = false;
                    }
                }
                Some(result) = active.next(), if !active.is_empty() => {
                    let result = match result {
                        Ok(Some(target)) => sealed.send(target).await.map_err(|_| Error::Cancelled),
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    };
                    if let Err(error) = result {
                        if failure.is_none() {
                            files.close();
                            open = false;
                            self.cancel();
                        }
                        failure = Some(match failure.take() {
                            None => error,
                            Some(previous) => with_cleanup(previous, Some(error)),
                        });
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn prepare_target(&self, mut target: TargetSnapshot) -> Result<Option<TargetSnapshot>> {
        let Self {
            inner,
            claim,
            plugin,
            context,
            progress,
            disk_stop,
            writer_stop,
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
        let observed = (attempt, progress);
        attempt.ensure_current()?;
        progress.target(Some(&target.key));
        if target.item_id.is_none() {
            let mut owned = None;
            let mut ready = None;
            if target.intent.is_none() {
                target = if target.source.directory {
                    sql(inner.jobs.pin_publication(claim, &target.key)).await?;
                    file_io::phase(Phase::Prepare, WaitReason::Database)
                        .observe(inner.jobs.prepare(claim, &target.key, None))
                        .await?
                } else {
                    let (downloaded, candidate, in_cas) = download(
                        inner,
                        claim,
                        plugin,
                        context,
                        observed,
                        self.checkpoints,
                        writer_stop,
                        &target,
                    )
                    .await?;
                    owned = candidate;
                    ready = Some(in_cas);
                    downloaded
                };
            }
            if !target.source.directory {
                seal(inner, &target, disk_stop, owned, ready, progress).await?;
            }
            attempt.ensure_current()?;
            return Ok(Some(target));
        }
        Ok(None)
    }

    async fn commit_targets(&self, targets: &[TargetSnapshot]) -> Result<()> {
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

    async fn commit_group(&self, targets: &[TargetSnapshot]) -> Result<()> {
        self.attempt.ensure_current()?;
        for target in targets {
            self.progress
                .for_target(&target.key)
                .phase(ProgressPhase::Publish, ProgressStageState::Running);
        }
        file_io::phase(Phase::Publish, WaitReason::Database)
            .observe(crate::jobs::publish_sealed_job_targets(
                &self.inner.store,
                self.claim,
                targets,
            ))
            .await?;
        for target in targets {
            let progress = self.progress.for_target(&target.key);
            if !target.source.directory {
                progress.target_done();
            }
            progress.phase(ProgressPhase::Publish, ProgressStageState::Finished);
            if let Some(name) = &target.stage_name {
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Running);
                file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                    .observe(self.inner.staging.remove(name))
                    .await?;
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Finished);
            }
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
    progress.phase(ProgressPhase::Resolve, ProgressStageState::Running);
    let (provider_attempt, receiver) = progress.provider_attempt(attempt);
    let result = progress
        .observe(
            receiver,
            file_io::phase(Phase::Resolve, WaitReason::Provider).observe(async {
                if plugin.manifest().streaming_discover {
                    let mut stream = plugin.discover_stream(
                        &provider_attempt,
                        DiscoverRequest {
                            target: id.to_owned(),
                            page_size: 1,
                            context: context.to_vec(),
                            describe_only: true,
                            ..Default::default()
                        },
                        inner.config.call_timeout,
                    )?;
                    let result: Result<Target> = async {
                        let frame = stream
                            .message()
                            .await?
                            .ok_or(Error::Invalid("discovery entry missing"))?;
                        let entry = frame
                            .entry
                            .into_option()
                            .ok_or(Error::Invalid("discovery entry missing"))?;
                        if stream.message().await?.is_some() {
                            return Err(Error::Invalid("multiple describe-only batches"));
                        }
                        Ok(entry)
                    }
                    .await;
                    return match result {
                        Ok(entry) => Ok(entry),
                        Err(error) => Err(with_cleanup(
                            error,
                            stream.cancel_and_wait().await.err().map(Error::from),
                        )),
                    };
                }
                let response = plugin
                    .resolve(
                        &provider_attempt,
                        ResolveRequest {
                            target: id.to_owned(),
                            context: context.to_vec(),
                            ..Default::default()
                        },
                        inner.config.call_timeout,
                    )
                    .await?;
                response
                    .target
                    .into_option()
                    .ok_or(Error::Invalid("provider omitted resolved target"))
            }),
        )
        .await;
    if result.is_ok() {
        progress.phase(ProgressPhase::Resolve, ProgressStageState::Finished);
    }
    result
}

fn source(target: &Target) -> SourceTarget {
    SourceTarget {
        id: target.id.clone(),
        name: target.display_name.clone(),
        version: target.version.clone(),
        size: target.size,
        directory: target.directory,
    }
}

async fn download(
    inner: &Inner,
    claim: &JobClaim,
    plugin: &PluginHandle,
    context: &[u8],
    observed: (&Attempt, &ProgressState),
    checkpoints: &checkpoint::Checkpoints,
    writer_stop: &CancellationToken,
    previous: &TargetSnapshot,
) -> Result<(TargetSnapshot, Option<OwnedFile>, bool)> {
    let (attempt, progress) = observed;
    file_io::phase(Phase::Download, WaitReason::Provider)
        .observe(async {
            let resolved = resolve(
                inner,
                plugin,
                context,
                attempt,
                &previous.source.id,
                progress,
            )
            .await?;
            let mut pinned = source(&resolved);
            // Resolution may omit a length already committed by discovery or an earlier EOF.
            pinned.size = pinned.size.or(previous.source.size);
            // Persist the new scratch identity before creating the file. Recovery
            // also sweeps obsolete names if the process exits during cleanup.
            let name = format!("{}.part", uuid::Uuid::now_v7());
            let target = sql(inner
                .jobs
                .resolve_for_staging(claim, &previous.key, pinned, &name))
            .await?;
            if let Some(name) = &previous.stage_name {
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Running);
                file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                    .observe(inner.staging.remove(name))
                    .await?;
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Finished);
            }
            let size = target.source.size;
            if previous.source.size.is_none()
                && let Some(size) = size
            {
                progress.resolved_size(size);
            }
            let writer = inner.staging.writer(&name, size, writer_stop.clone())?;
            progress.transfer(0, 0, size, target.high_water_bytes);
            let mut bytes = 0_u64;
            let checkpoint_target: Arc<str> = Arc::from(target.key.as_str());
            let checkpoint_stage: Arc<str> = Arc::from(name.as_str());
            let (received, cleanup) = loop {
                if let Err(error) = attempt.ensure_current() {
                    break (Err(error.into()), Ok(()));
                }
                let length = resolved
                    .size
                    .map(|size| (size - bytes).min(READ_WINDOW_BYTES));
                let end = length.map(|length| bytes + length).or(size);
                let final_window = end == size;
                let (provider_attempt, receiver) = progress.provider_attempt(attempt);
                let mut stream = match plugin.read(
                    &provider_attempt,
                    ReadRequest {
                        // The resolved identity and full size remain pinned across calls.
                        target: Some(resolved.clone()).into(),
                        offset: bytes,
                        length,
                        context: context.to_vec(),
                        ..Default::default()
                    },
                    inner.config.call_timeout,
                ) {
                    Ok(stream) => stream,
                    Err(error) => break (Err(error.into()), Ok(())),
                };
                let received: Result<()> = progress
                    .observe(receiver, async {
                        let mut complete = false;
                        while let Some(frame) = stream.message().await? {
                            file_io::record(Counter::ReceivedBytes, frame.data.len() as u64);
                            attempt.ensure_current()?;
                            if complete || frame.offset != bytes {
                                return Err(Error::SourceChanged);
                            }
                            if !frame.data.is_empty() {
                                bytes = bytes
                                    .checked_add(frame.data.len() as u64)
                                    .ok_or(Error::SourceChanged)?;
                                if bytes > claim.snapshot().request.max_file_bytes {
                                    return Err(JobError::FileSizeLimit {
                                        observed: bytes,
                                        limit: claim.snapshot().request.max_file_bytes,
                                    }
                                    .into());
                                }
                                if end.is_some_and(|end| bytes > end) {
                                    return Err(Error::SourceChanged);
                                }
                                let credit = checkpoints.reserve(frame.data.len()).await?;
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
                            if complete && !final_window {
                                // Polling for EOF also waits for remote lease cleanup. Commit the
                                // staged range now; EOF must still succeed before the next Read.
                                checkpoints.flush().await?;
                            }
                        }
                        if !complete || end.is_some_and(|end| bytes != end) {
                            return Err(Error::SourceChanged);
                        }
                        Ok(())
                    })
                    .await;
                if received.is_err() {
                    writer_stop.cancel();
                }
                // Join the original call, even after clean EOF. A failed Cancel
                // includes process reap; never admit another window on that error.
                let cleanup = file_io::phase(Phase::RpcDrain, WaitReason::OwnedDrain)
                    .observe(stream.cancel_and_wait())
                    .await
                    .map_err(Error::from);
                // The loop also performs one zero-length Read for an empty file.
                if received.is_err() || cleanup.is_err() || final_window {
                    break (received, cleanup);
                }
            };
            if received.is_err() || cleanup.is_err() {
                writer_stop.cancel();
            }
            progress.phase(ProgressPhase::Verify, ProgressStageState::Running);
            let disk = writer.finish().await;
            let verified = match (received, cleanup, disk) {
                (Ok(()), Ok(()), Ok(verified)) => Ok(verified),
                (Err(Error::Invalid("staging worker ended")), cleanup, Err(disk)) => {
                    Err(with_cleanup(disk, cleanup.err()))
                }
                (Err(error), cleanup, disk) => {
                    Err(with_cleanup(with_cleanup(error, cleanup.err()), disk.err()))
                }
                (Ok(()), Err(error), disk) => Err(with_cleanup(error, disk.err())),
                (Ok(()), Ok(()), Err(error)) => Err(error),
            };
            let verified = match verified {
                Ok(verified) => verified,
                Err(error) => return Err(with_cleanup(error, checkpoints.flush().await.err())),
            };
            progress.phase(ProgressPhase::Verify, ProgressStageState::Finished);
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
            let (prepared, ready) = file_io::phase(Phase::Prepare, WaitReason::Database)
                .observe(readiness.observe(checkpoints.prepare(target.key, file)))
                .await?;
            if target.source.size.is_none() {
                progress.resolved_size(size);
            }
            Ok((prepared, owned, ready))
        })
        .await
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
    progress.phase(ProgressPhase::Seal, ProgressStageState::Running);
    let ready = match ready {
        Some(ready) => ready,
        None => {
            file_io::phase(Phase::CasReady, WaitReason::Database)
                .observe(inner.store.has_ready_file(&file.hash, file.size))
                .await?
        }
    };
    let existing =
        if ready {
            // The local Ready fact attests to verified content. Opening the fixed manifest
            // also checks that the immutable blob is present and has its declared size.
            Some(
                inner
                    .files
                    .open_reader(&file.hash)
                    .await
                    .map(|reader| reader.manifest().size),
            )
        } else if owned.is_none() {
            // A crash may leave published bytes before SQL recorded Ready. An unproven
            // object still needs full verification when no live candidate is available.
            Some(match inner.files.ready_path(&file.hash).await {
                Ok(path) => Ok(tokio::task::spawn_blocking(move || {
                    std::fs::metadata(path).map(|m| m.len())
                })
                .await??),
                Err(error) => Err(error),
            })
        } else {
            None
        };
    let reused = match existing {
        Some(Ok(size)) if size == file.size => true,
        Some(Ok(_)) => return Err(Error::SourceChanged),
        Some(Err(weft_core::managed_files::ManagedFileError::File(
            weft_core::files::FileError::Io(error),
        ))) if error.kind() == std::io::ErrorKind::NotFound => false,
        Some(Err(error)) => return Err(error.into()),
        None => false,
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
                .staging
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
    progress.phase(
        ProgressPhase::Seal,
        if reused {
            ProgressStageState::Reused
        } else {
            ProgressStageState::Finished
        },
    );
    Ok(())
}

async fn sql<T, E>(
    future: impl Future<Output = std::result::Result<T, E>>,
) -> std::result::Result<T, E> {
    file_io::phase(Phase::Sql, WaitReason::Database)
        .observe(future)
        .await
}

fn with_cleanup(error: Error, cleanup: Option<Error>) -> Error {
    match cleanup {
        Some(cleanup) if !cleanup.interrupted() => Error::combine(error, cleanup),
        _ => error,
    }
}
