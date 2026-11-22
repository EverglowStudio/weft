use crate::{Error, Result, disk::Verified, progress::ProgressState, runtime::Inner};
use std::sync::Arc;
use weft_core::diagnostics::file_io::{self, Counter, Phase, WaitReason};
use weft_core::files::OwnedFile;
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{
    CancellationToken, DiscoverRequest, ProgressPhase, ProgressStageState, ReadRequest,
    ResolveRequest, Target,
};
use weft_storage::{
    items::ItemFile,
    jobs::{JobClaim, JobError, MAX_PAGE, SourceTarget, TargetSnapshot},
};

// Each Read keeps the existing per-call deadline, including provider work and
// backpressure. Windowing bounds a call without limiting the whole-file duration.
const READ_WINDOW_BYTES: u64 = 64 * 1024 * 1024;

pub(crate) async fn run(
    inner: &Arc<Inner>,
    claim: &JobClaim,
    plugin: &PluginHandle,
    context: &[u8],
    observed: (&Attempt, &ProgressState),
    disk_stop: &weft_core::CancellationToken,
    writer_stop: &CancellationToken,
) -> Result<()> {
    let (attempt, progress) = observed;
    let key = &claim.snapshot().request.key;
    if claim.snapshot().root_target.is_none() {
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
        sql(inner.jobs.record_root(claim, source(&target))).await?;
    }
    while let Some(mut target) = sql(inner.jobs.next_target(key)).await? {
        attempt.ensure_current()?;
        progress.target(Some(&target.key));
        if target.item_id.is_none() {
            let mut owned = None;
            if target.intent.is_none() {
                sql(inner.jobs.pin_publication(claim, &target.key)).await?;
                target = if target.source.directory {
                    file_io::phase(Phase::Prepare, WaitReason::Database)
                        .observe(inner.jobs.prepare(claim, &target.key, None))
                        .await?
                } else {
                    let (downloaded, candidate) = download(
                        inner,
                        claim,
                        plugin,
                        context,
                        observed,
                        writer_stop,
                        &target,
                    )
                    .await?;
                    owned = Some(candidate);
                    downloaded
                };
            }
            if !target.source.directory {
                seal(inner, claim, &target, disk_stop, owned, progress).await?;
                target = sql(inner.jobs.target(key, &target.key)).await?;
            }
            attempt.ensure_current()?;
            progress.phase(ProgressPhase::Publish, ProgressStageState::Running);
            file_io::phase(Phase::Publish, WaitReason::Database)
                .observe(inner.store.publish_job_target(claim, &target.key))
                .await?;
            progress.phase(ProgressPhase::Publish, ProgressStageState::Finished);
            if let Some(name) = &target.stage_name {
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Running);
                file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                    .observe(inner.staging.remove(name))
                    .await?;
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Finished);
            }
            target = sql(inner.jobs.target(key, &target.key)).await?;
        }
        if target.source.directory && !target.enumerated {
            attempt.ensure_current()?;
            progress.phase(ProgressPhase::Discover, ProgressStageState::Running);
            let (provider_attempt, receiver) = progress.provider_attempt(attempt);
            let page = file_io::phase(Phase::Discover, WaitReason::Provider)
                .observe(progress.observe(
                    receiver,
                    plugin.discover(
                        &provider_attempt,
                        DiscoverRequest {
                            target: target.source.id.clone(),
                            cursor: target.cursor.clone(),
                            page_size: MAX_PAGE,
                            context: context.to_vec(),
                            ..Default::default()
                        },
                        inner.config.call_timeout,
                    ),
                ))
                .await?;
            progress.phase(ProgressPhase::Discover, ProgressStageState::Finished);
            let entries: Vec<_> = page.targets.iter().map(source).collect();
            sql(inner.jobs.record_page(
                claim,
                &target.key,
                &target.cursor,
                page.next_cursor,
                &entries,
            ))
            .await?;
        }
    }
    while let Some(placement) = sql(inner.jobs.next_placement(key)).await? {
        attempt.ensure_current()?;
        progress.target(Some(&placement.target_key));
        progress.phase(ProgressPhase::Publish, ProgressStageState::Running);
        file_io::phase(Phase::Publish, WaitReason::Database)
            .observe(inner.store.publish_job_placement(
                claim,
                &placement.parent_item_id,
                &placement.target_key,
            ))
            .await?;
        progress.phase(ProgressPhase::Publish, ProgressStageState::Finished);
    }
    Ok(())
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
    writer_stop: &CancellationToken,
    previous: &TargetSnapshot,
) -> Result<(TargetSnapshot, OwnedFile)> {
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
            let target = sql(inner.jobs.resolved(claim, &previous.key, source(&resolved))).await?;
            if let Some(name) = &target.stage_name {
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Running);
                file_io::phase(Phase::Cleanup, WaitReason::BlockingIo)
                    .observe(inner.staging.remove(name))
                    .await?;
                progress.phase(ProgressPhase::Cleanup, ProgressStageState::Finished);
            }
            let name = format!("{}.part", uuid::Uuid::now_v7());
            // Persist the staging identity first. A crash can leave a missing scratch
            // file, but cannot create an unidentifiable file outside the durable job.
            sql(inner.jobs.start_staging(claim, &target.key, &name)).await?;
            let size = resolved
                .size
                .ok_or(Error::Invalid("resolved file has no size"))?;
            let writer = inner.staging.writer(&name, size, writer_stop.clone())?;
            progress.transfer(0, size);
            let mut bytes = 0_u64;
            let mut checkpoint = 0_u64;
            let (received, cleanup) = loop {
                if let Err(error) = attempt.ensure_current() {
                    break (Err(error.into()), Ok(()));
                }
                let length = (size - bytes).min(READ_WINDOW_BYTES);
                let end = bytes + length;
                let (provider_attempt, receiver) = progress.provider_attempt(attempt);
                let mut stream = match plugin.read(
                    &provider_attempt,
                    ReadRequest {
                        // The resolved identity and full size remain pinned across calls.
                        target: Some(resolved.clone()).into(),
                        offset: bytes,
                        length: Some(length),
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
                                if bytes > end {
                                    return Err(Error::SourceChanged);
                                }
                                writer.write(frame.data).await?;
                                progress.transfer(bytes, size);
                                if bytes - checkpoint >= weft_core::files::CHECKPOINT_BYTES {
                                    // Received progress is cumulative across windows, not
                                    // durable availability. The final writer still syncs.
                                    sql(inner.jobs.progress(claim, &target.key, &name, bytes))
                                        .await?;
                                    checkpoint = bytes;
                                }
                            }
                            complete = frame.complete;
                        }
                        if !complete || bytes != end {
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
                if received.is_err() || cleanup.is_err() || bytes == size {
                    break (received, cleanup);
                }
            };
            if received.is_err() || cleanup.is_err() {
                writer_stop.cancel();
            }
            progress.phase(ProgressPhase::Verify, ProgressStageState::Running);
            let verified = writer.finish().await;
            let verified = match (received, cleanup, verified) {
                (Ok(()), Ok(()), Ok(value)) => value,
                (Err(Error::Invalid("staging worker ended")), cleanup, Err(disk)) => {
                    return Err(with_cleanup(disk, cleanup.err()));
                }
                (Err(error), cleanup, disk) => {
                    return Err(with_cleanup(with_cleanup(error, cleanup.err()), disk.err()));
                }
                (Ok(()), Err(error), disk) => return Err(with_cleanup(error, disk.err())),
                (Ok(()), Ok(()), Err(error)) => return Err(error),
            };
            progress.phase(ProgressPhase::Verify, ProgressStageState::Finished);
            attempt.ensure_current()?;
            let Verified { hash, size, owned } = verified;
            sql(inner.jobs.progress(claim, &target.key, &name, size)).await?;
            let file = Some(ItemFile {
                hash,
                size,
                media_type: "application/octet-stream".into(),
            });
            // This durable intent precedes any CAS sealing. A commit with a lost reply
            // is recovered from SQL; the raw file is retained on every failure path.
            let prepared = file_io::phase(Phase::Prepare, WaitReason::Database)
                .observe(inner.jobs.prepare(claim, &target.key, file))
                .await?;
            Ok((prepared, owned))
        })
        .await
}

async fn seal(
    inner: &Inner,
    claim: &JobClaim,
    target: &TargetSnapshot,
    stop: &weft_core::CancellationToken,
    owned: Option<OwnedFile>,
    progress: &ProgressState,
) -> Result<()> {
    let file = target
        .intent
        .as_ref()
        .and_then(|intent| intent.file.as_ref())
        .ok_or(JobError::Schema)?;
    progress.phase(ProgressPhase::Seal, ProgressStageState::Running);
    let mut reused = false;
    match inner.files.ready_path(&file.hash).await {
        Ok(path) => {
            let size =
                tokio::task::spawn_blocking(move || std::fs::metadata(path).map(|meta| meta.len()))
                    .await??;
            if size != file.size {
                return Err(Error::SourceChanged);
            }
            file_io::record(Counter::DedupHits, 1);
            reused = true;
        }
        Err(weft_core::managed_files::ManagedFileError::File(weft_core::files::FileError::Io(
            error,
        ))) if error.kind() == std::io::ErrorKind::NotFound => {
            // The `weft-core` CAS future is not dropped on cancellation: its supplied token
            // interrupts scans, and awaiting it joins the actual blocking work.
            let manifest = if let Some(owned) = owned {
                if owned.manifest().hash != file.hash || owned.manifest().size != file.size {
                    return Err(Error::SourceChanged);
                }
                inner
                    .files
                    .seal_owned_stream_cancellable(owned, stop.clone())
                    .await?
            } else {
                // After restart there is no live ownership capability. Reverify
                // the durable raw scratch with the original mutable-source import.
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
        Err(error) => return Err(error.into()),
    }
    sql(inner.jobs.sealed(claim, &target.key, &file.hash, file.size)).await?;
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
