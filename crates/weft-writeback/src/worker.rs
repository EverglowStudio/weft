use crate::{
    Error, MutationReceipt, OpenWrite, Phase, Progress, Result, Snapshot, Source,
    disk::Disk,
    journal::{Journal, Prepared},
    pins::Pins,
    types::{MAX_PAGE, MAX_WRITE_BYTES, Mutation, decode},
};
use bytes::Bytes;
use std::{fs::File, os::unix::fs::FileExt, sync::Arc};
use tokio::sync::watch;
use weft_core::{CancellationToken, files::FileStore};
use weft_mount_catalog::FileReceipt;

pub(crate) struct Worker {
    pub journal: Journal,
    pub disk: Arc<Disk>,
    pub files: FileStore,
    pub pins: Pins,
}

impl Worker {
    pub async fn open(
        &self,
        request: &OpenWrite,
        mut source: Source,
        stop: &CancellationToken,
        progress: &watch::Sender<Progress>,
    ) -> Result<Snapshot> {
        let result = async {
            if stop.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if source.manifest().hash != request.initial_file.hash
                || source.manifest().size != request.initial_file.size
            {
                return Err(Error::Conflict);
            }
            let snapshot = self.journal.create(request).await?;
            if snapshot.phase == Phase::Initializing {
                let disk = self.disk.clone();
                let id = request.session_id.clone();
                let file = blocking(move || {
                    // Only Initializing can reset this file: no write has yet
                    // been acknowledged and the initial version is still pinned.
                    let path = disk.work_path(&id)?;
                    let file = if path.exists() {
                        disk.open_work(&id)?
                    } else {
                        disk.create_work(&id)?
                    };
                    file.set_len(0)?;
                    file.sync_all()?;
                    Ok(file)
                })
                .await?;
                let mut offset = 0;
                let mut file = file;
                progress.send_replace(Progress::Hydrating {
                    completed: 0,
                    total: snapshot.size,
                });
                while offset < snapshot.size {
                    let end = offset
                        .saturating_add(MAX_WRITE_BYTES as u64)
                        .min(snapshot.size);
                    let bytes = source.read(offset, end, stop).await?;
                    if bytes.is_empty() || bytes.len() as u64 > end - offset {
                        return Err(Error::Schema);
                    }
                    let length = bytes.len() as u64;
                    file = blocking(move || {
                        file.write_all_at(&bytes, offset)?;
                        Ok(file)
                    })
                    .await?;
                    offset += length;
                    progress.send_replace(Progress::Hydrating {
                        completed: offset,
                        total: snapshot.size,
                    });
                }
                if stop.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let disk = self.disk.clone();
                blocking(move || disk.sync_initializing(&file)).await?;
                self.journal.initialized(&request.session_id).await
            } else if snapshot.phase == Phase::Retiring {
                Err(Error::Closed)
            } else if snapshot.phase == Phase::Applying {
                Err(Error::RecoveryRequired)
            } else {
                Ok(snapshot)
            }
        }
        .await;
        let closed = source.close().await;
        match (result, closed) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(cause), Err(close)) => Err(Error::SourceClose {
                cause: Arc::new(cause),
                close: Arc::new(close),
            }),
        }
    }

    pub async fn mutate(
        &self,
        id: &str,
        op: &str,
        mutation: Mutation,
        bytes: Option<Bytes>,
        stop: &CancellationToken,
    ) -> Result<MutationReceipt> {
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let operation = match self.journal.prepare(id, op, &mutation).await? {
            Prepared::Applied(receipt) => return Ok(receipt),
            Prepared::Pending(operation) => operation,
        };
        #[cfg(test)]
        crate::fault::boundary("after-intent");
        // Once the bounded intent is durable, observation/cancellation cannot
        // abandon its fsync/receipt boundary. Recovery reconciles lost replies.
        let result = async {
            if operation.state == "preparing" {
                #[cfg(test)]
                if self.journal.faults.take(crate::fault::Fault::DiskFull) {
                    return Err(std::io::Error::from_raw_os_error(28).into());
                }
                let disk = self.disk.clone();
                let owned_id = id.to_owned();
                let owned_op = op.to_owned();
                let intent = mutation.clone();
                blocking(move || {
                    if !disk.redo_complete(&owned_id, &owned_op, &intent)? {
                        // This can only replace an incomplete Preparing payload.
                        disk.remove_redo(&owned_id, &owned_op)?;
                        disk.stage_redo(&owned_id, &owned_op, &bytes.ok_or(Error::Schema)?)?;
                    }
                    Ok(())
                })
                .await?;
                self.journal.ready(id, op).await?;
            }
            #[cfg(test)]
            crate::fault::boundary("after-ready");
            let disk = self.disk.clone();
            let owned_id = id.to_owned();
            let owned_op = op.to_owned();
            blocking(move || disk.apply(&owned_id, &owned_op, &mutation)).await?;
            #[cfg(test)]
            crate::fault::boundary("after-data-sync");
            #[cfg(test)]
            if self.journal.faults.take(crate::fault::Fault::SyncUncertain) {
                return Err(std::io::Error::other("injected lost data-sync outcome").into());
            }
            let receipt = self.journal.applied(id, op).await?;
            #[cfg(test)]
            crate::fault::boundary("after-write-commit");
            Ok(receipt)
        }
        .await;
        result.map_err(|error: Error| error.uncertain(op))
    }

    pub async fn read(&self, id: &str, start: u64, length: usize) -> Result<Bytes> {
        let snapshot = self.journal.snapshot(id).await?;
        if matches!(
            snapshot.phase,
            Phase::Initializing | Phase::Applying | Phase::Retiring
        ) {
            return Err(Error::RecoveryRequired);
        }
        let disk = self.disk.clone();
        let id = id.to_owned();
        blocking(move || disk.read(&id, snapshot.size, start, length)).await
    }

    pub async fn seal(
        &self,
        id: &str,
        op: &str,
        stop: &CancellationToken,
        progress: &watch::Sender<Progress>,
    ) -> Result<FileReceipt> {
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let snapshot = self.journal.begin_seal(id, op).await?;
        if snapshot.phase == Phase::Sealing {
            let disk = self.disk.clone();
            let id_owned = id.to_owned();
            let files = self.files.clone();
            let token = stop.clone();
            let progress = progress.clone();
            let manifest = blocking(move || {
                let path = disk.work_path(&id_owned)?;
                let file = disk.open_work(&id_owned)?;
                if file.metadata()?.len() != snapshot.size {
                    return Err(Error::Schema);
                }
                file.sync_all()?;
                progress.send_replace(Progress::Sealing {
                    completed: 0,
                    total: snapshot.size,
                });
                // `weft-core` CAS owns the CAS format/no-clobber publication and durability.
                // The worker/root lock excludes all further work-file mutation.
                Ok(
                    files.seal_owned_file_cancellable(path, &token, |completed, total| {
                        progress.send_replace(Progress::Sealing { completed, total });
                    })?,
                )
            })
            .await?;
            #[cfg(test)]
            crate::fault::boundary("after-cas");
            self.journal.sealed(id, op, manifest).await?;
        }
        // After CAS success, always finish recording the local pending fact.
        // Cancellation may leave PendingPublish; retrying the same ID is safe.
        if stop.is_cancelled() {
            return Err(Error::Cancelled);
        }
        progress.send_replace(Progress::Committing);
        let receipt = self.journal.publish(id, op).await?;
        #[cfg(test)]
        crate::fault::boundary("after-publish-commit");
        Ok(receipt)
    }

    pub async fn checkpoint(&self, id: &str) -> Result<()> {
        let snapshot = self.journal.snapshot(id).await?;
        if matches!(
            snapshot.phase,
            Phase::Initializing | Phase::Applying | Phase::Retiring
        ) {
            return Err(Error::RecoveryRequired);
        }
        let mut after = String::new();
        loop {
            let page = self.journal.operations(id, &after).await?;
            if page.is_empty() {
                return Ok(());
            }
            for operation in page {
                after = operation.operation_id.clone();
                if operation.state != "applied" || operation.payload_removed {
                    continue;
                }
                let disk = self.disk.clone();
                let id = id.to_owned();
                let op = operation.operation_id.clone();
                blocking(move || disk.remove_redo(&id, &op)).await?;
                self.journal
                    .payload_removed(&operation.session_id, &operation.operation_id)
                    .await?;
            }
        }
    }

    pub async fn retire(&self, id: &str) -> Result<()> {
        if self.pins.has(id) {
            return Err(Error::Busy);
        }
        self.journal.begin_retire(id).await?;
        self.cleanup(id).await
    }

    async fn cleanup(&self, id: &str) -> Result<()> {
        let mut after = String::new();
        loop {
            let page = self.journal.operations(id, &after).await?;
            if page.is_empty() {
                break;
            }
            for operation in page {
                after = operation.operation_id.clone();
                let disk = self.disk.clone();
                let id = id.to_owned();
                let op = operation.operation_id;
                blocking(move || disk.remove_redo(&id, &op)).await?;
            }
        }
        let disk = self.disk.clone();
        let owned_id = id.to_owned();
        blocking(move || disk.remove_work(&owned_id)).await?;
        #[cfg(test)]
        if self.journal.faults.take(crate::fault::Fault::CleanupSync) {
            return Err(std::io::Error::other("injected uncertain cleanup sync").into());
        }
        self.journal.retired(id).await
    }

    /// Replay one bounded operation per affected session; scan metadata with a
    /// keyset cursor. No automatic publication or network ACK is manufactured.
    pub async fn recover(&self) -> Result<()> {
        let mut after = String::new();
        loop {
            let page = self.journal.list(&after, MAX_PAGE).await?;
            if page.is_empty() {
                return Ok(());
            }
            for snapshot in page {
                let id = &snapshot.request.session_id;
                after = id.clone();
                if snapshot.phase == Phase::Retiring {
                    if self.pins.has(id) {
                        return Err(Error::Busy);
                    }
                    self.journal.check_publication(&snapshot).await?;
                    self.cleanup(id).await?;
                    continue;
                }
                if snapshot.phase == Phase::Initializing {
                    // A partial work file is not hydrated yet, but neither a
                    // retry nor recovery may treat its name as a sync receipt.
                    let disk = self.disk.clone();
                    let owned_id = id.clone();
                    blocking(move || match disk.open_work(&owned_id) {
                        Ok(file) => disk.sync_initializing(&file),
                        Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                            // No write was admitted. open_write still needs the
                            // pinned source and the full initialization barrier.
                            Ok(())
                        }
                        Err(error) => Err(error),
                    })
                    .await?;
                    continue;
                }
                if snapshot.phase == Phase::Applying {
                    let row = self
                        .journal
                        .row(self.journal.store.connection(), id)
                        .await?;
                    let op = row.active_operation.ok_or(Error::Schema)?;
                    let operation = self
                        .journal
                        .operation(self.journal.store.connection(), id, &op)
                        .await?
                        .ok_or(Error::Schema)?;
                    let mutation: Mutation = decode(&operation.mutation)?;
                    let disk = self.disk.clone();
                    let owned_id = id.clone();
                    let owned_op = op.clone();
                    let intent = mutation.clone();
                    let complete =
                        blocking(move || disk.redo_complete(&owned_id, &owned_op, &intent)).await?;
                    if operation.state == "preparing" && !complete {
                        let disk = self.disk.clone();
                        let owned_id = id.clone();
                        let owned_op = op.clone();
                        blocking(move || disk.remove_redo(&owned_id, &owned_op)).await?;
                        self.journal.abort_preparing(id, &op).await?;
                    } else {
                        if !complete || !matches!(operation.state.as_str(), "preparing" | "ready") {
                            return Err(Error::Schema);
                        }
                        self.journal.ready(id, &op).await?;
                        let disk = self.disk.clone();
                        let owned_id = id.clone();
                        let owned_op = op.clone();
                        blocking(move || disk.apply(&owned_id, &owned_op, &mutation)).await?;
                        self.journal.applied(id, &op).await?;
                    }
                }
                let current = self.journal.snapshot(id).await?;
                let disk = self.disk.clone();
                let owned_id = id.clone();
                blocking(move || {
                    let file: File = disk.open_work(&owned_id)?;
                    if file.metadata()?.len() != current.size {
                        return Err(Error::Schema);
                    }
                    Ok(())
                })
                .await?;
                self.journal
                    .check_publication(&self.journal.snapshot(id).await?)
                    .await?;
            }
        }
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work).await?
}
