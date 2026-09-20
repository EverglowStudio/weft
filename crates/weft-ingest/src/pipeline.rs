use crate::{Error, Result, disk::Verified, publish, runtime::Inner};
use std::sync::Arc;
use weft_plugin_host::{Attempt, PluginHandle};
use weft_plugin_sdk::{CancellationToken, DiscoverRequest, ReadRequest, ResolveRequest, Target};
use weft_storage::{
    items::ItemFile,
    jobs::{JobClaim, JobError, MAX_PAGE, SourceTarget, TargetSnapshot},
};

pub(crate) async fn run(
    inner: &Arc<Inner>,
    claim: &JobClaim,
    plugin: &PluginHandle,
    context: &[u8],
    attempt: &Attempt,
    disk_stop: &weft_core::CancellationToken,
    writer_stop: &CancellationToken,
) -> Result<()> {
    let key = &claim.snapshot().request.key;
    if claim.snapshot().root_target.is_none() {
        let target = resolve(
            inner,
            plugin,
            context,
            attempt,
            &claim.snapshot().request.source,
        )
        .await?;
        inner.jobs.record_root(claim, source(&target)).await?;
    }
    while let Some(mut target) = inner.jobs.next_target(key).await? {
        attempt.ensure_current()?;
        if target.item_id.is_none() {
            if target.intent.is_none() {
                target = if target.source.directory {
                    inner
                        .jobs
                        .prepare(claim, &target.key, publish::create(&target, None)?)
                        .await?
                } else {
                    download(inner, claim, plugin, context, attempt, writer_stop, &target).await?
                };
            }
            if !target.source.directory {
                seal(inner, claim, &target, disk_stop).await?;
                target = inner.jobs.target(key, &target.key).await?;
            }
            attempt.ensure_current()?;
            publish::target(&inner.store, &inner.jobs, claim, &target).await?;
            if let Some(name) = &target.stage_name {
                inner.staging.remove(name).await?;
            }
            target = inner.jobs.target(key, &target.key).await?;
        }
        if target.source.directory && !target.enumerated {
            attempt.ensure_current()?;
            let page = plugin
                .discover(
                    attempt,
                    DiscoverRequest {
                        target: target.source.id.clone(),
                        cursor: target.cursor.clone(),
                        page_size: MAX_PAGE,
                        context: context.to_vec(),
                        ..Default::default()
                    },
                    inner.config.call_timeout,
                )
                .await?;
            let entries: Vec<_> = page.targets.iter().map(source).collect();
            inner
                .jobs
                .record_page(
                    claim,
                    &target.key,
                    &target.cursor,
                    page.next_cursor,
                    &entries,
                )
                .await?;
        }
    }
    while let Some(mut placement) = inner.jobs.next_placement(key).await? {
        attempt.ensure_current()?;
        if placement.intent.is_none() {
            let child = inner
                .jobs
                .target(key, &placement.target_key)
                .await?
                .item_id
                .ok_or(JobError::Schema)?;
            let intent = publish::placement(&placement, child)?;
            placement = inner
                .jobs
                .prepare_placement(claim, &placement, intent)
                .await?;
        }
        publish::extra_link(&inner.store, &inner.jobs, claim, &placement).await?;
    }
    Ok(())
}

async fn resolve(
    inner: &Inner,
    plugin: &PluginHandle,
    context: &[u8],
    attempt: &Attempt,
    id: &str,
) -> Result<Target> {
    let response = plugin
        .resolve(
            attempt,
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
    attempt: &Attempt,
    writer_stop: &CancellationToken,
    previous: &TargetSnapshot,
) -> Result<TargetSnapshot> {
    let resolved = resolve(inner, plugin, context, attempt, &previous.source.id).await?;
    let target = inner
        .jobs
        .resolved(claim, &previous.key, source(&resolved))
        .await?;
    if let Some(name) = &target.stage_name {
        inner.staging.remove(name).await?;
    }
    let name = format!("{}.part", uuid::Uuid::new_v4());
    // Persist the staging identity first. A crash can leave a missing scratch
    // file, but cannot create an unidentifiable file outside the durable job.
    inner.jobs.start_staging(claim, &target.key, &name).await?;
    let size = resolved
        .size
        .ok_or(Error::Invalid("resolved file has no size"))?;
    let writer = inner.staging.writer(&name, size, writer_stop.clone())?;
    let mut stream = match plugin.read(
        attempt,
        ReadRequest {
            target: Some(resolved).into(),
            offset: 0,
            length: Some(size),
            context: context.to_vec(),
            ..Default::default()
        },
        inner.config.call_timeout,
    ) {
        Ok(stream) => stream,
        Err(error) => {
            writer_stop.cancel();
            let drained = writer.finish().await;
            return Err(with_cleanup(error.into(), drained.err()));
        }
    };
    let received: Result<()> = async {
        let mut bytes = 0_u64;
        let mut checkpoint = 0_u64;
        let mut complete = false;
        while let Some(frame) = stream.message().await? {
            attempt.ensure_current()?;
            if !frame.data.is_empty() {
                bytes = bytes
                    .checked_add(frame.data.len() as u64)
                    .ok_or(Error::SourceChanged)?;
                if bytes > size {
                    return Err(Error::SourceChanged);
                }
                writer.write(frame.data).await?;
                if bytes - checkpoint >= weft_core::files::CHECKPOINT_BYTES {
                    // This is received progress, not durable availability. The
                    // final intent requires the writer's sync_all and full EOS.
                    inner
                        .jobs
                        .progress(claim, &target.key, &name, bytes)
                        .await?;
                    checkpoint = bytes;
                }
            }
            complete |= frame.complete;
        }
        if !complete || bytes != size {
            return Err(Error::SourceChanged);
        }
        Ok(())
    }
    .await;
    if received.is_err() {
        writer_stop.cancel();
    }
    // Even after EOF, retain the cleanup result: failed Cancel RPCs include
    // process reap and must not be converted into a successful cancellation.
    let cleanup = stream.cancel_and_wait().await.map_err(Error::from);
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
    attempt.ensure_current()?;
    let Verified { hash, size } = verified;
    inner.jobs.progress(claim, &target.key, &name, size).await?;
    let intent = publish::create(
        &target,
        Some(ItemFile {
            hash,
            size,
            media_type: "application/octet-stream".into(),
        }),
    )?;
    // This durable intent precedes any CAS sealing. A commit with a lost reply
    // is recovered from SQL; the raw file is retained on every failure path.
    Ok(inner.jobs.prepare(claim, &target.key, intent).await?)
}

async fn seal(
    inner: &Inner,
    claim: &JobClaim,
    target: &TargetSnapshot,
    stop: &weft_core::CancellationToken,
) -> Result<()> {
    let file = target
        .intent
        .as_ref()
        .and_then(|intent| intent.file.as_ref())
        .ok_or(JobError::Schema)?;
    match inner.files.ready_path(&file.hash).await {
        Ok(path) => {
            let size =
                tokio::task::spawn_blocking(move || std::fs::metadata(path).map(|meta| meta.len()))
                    .await??;
            if size != file.size {
                return Err(Error::SourceChanged);
            }
        }
        Err(weft_core::managed_files::ManagedFileError::File(weft_core::files::FileError::Io(
            error,
        ))) if error.kind() == std::io::ErrorKind::NotFound => {
            let path = inner
                .staging
                .path(target.stage_name.as_deref().ok_or(JobError::Schema)?)?;
            // The P08 future is not dropped on cancellation: its supplied token
            // interrupts scans, and awaiting it joins the actual blocking work.
            let manifest = inner
                .files
                .import_file_cancellable(path, stop.clone())
                .await?;
            if manifest.hash != file.hash || manifest.size != file.size {
                return Err(Error::SourceChanged);
            }
        }
        Err(error) => return Err(error.into()),
    }
    inner
        .jobs
        .sealed(claim, &target.key, &file.hash, file.size)
        .await?;
    Ok(())
}

fn with_cleanup(error: Error, cleanup: Option<Error>) -> Error {
    match cleanup {
        Some(cleanup) if !cleanup.interrupted() => Error::combine(error, cleanup),
        _ => error,
    }
}
