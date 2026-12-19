use super::*;
use crate::{
    ErrorCode,
    files::{FileError, FileUse},
    managed_files::{ManagedFileError, ManagedFiles},
};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
};
use weft_storage::pairings::PairingRecord;

mod runtime;
pub(crate) use runtime::ItemFileRuntime;

fn file_error(error: ManagedFileError) -> ConnectError {
    match error {
        ManagedFileError::Closed => ConnectError::failed_precondition("file runtime is closed"),
        ManagedFileError::File(FileError::Fenced) => {
            ConnectError::failed_precondition("CAS writer epoch is fenced")
        }
        ManagedFileError::Worker(_)
        | ManagedFileError::File(FileError::Task(_) | FileError::Worker(_)) => {
            ConnectError::internal("file worker stopped unexpectedly")
        }
        ManagedFileError::Capacity | ManagedFileError::File(FileError::Busy) => {
            ConnectError::resource_exhausted("file queue is busy")
        }
        ManagedFileError::File(FileError::Cancelled) => {
            ConnectError::canceled("file operation cancelled")
        }
        ManagedFileError::File(FileError::Integrity(_) | FileError::Invalid(_)) => {
            ConnectError::data_loss("local file integrity check failed")
        }
        ManagedFileError::File(FileError::Io(error))
            if error.kind() == std::io::ErrorKind::NotFound =>
        {
            ConnectError::not_found("local file is missing")
        }
        // File I/O errors may contain paths, and remote errors may contain credentials.
        _ => ConnectError::unavailable("file operation failed"),
    }
}

// Move this guard into the same Ready SQL command; the returned path alone is not a lease.
async fn checked_path(
    files: &ManagedFiles,
    file: &ItemFile,
) -> Result<(PathBuf, FileUse), ConnectError> {
    let file_use = files.acquire_use().await.map_err(file_error)?;
    let path = files.ready_path(&file.hash).await.map_err(file_error)?;
    let size = file.size;
    tokio::task::spawn_blocking(move || {
        // An abandoned observer cannot release use while this worker still touches the path.
        let metadata = std::fs::symlink_metadata(&path)
            .map_err(|_| ConnectError::unavailable("verified file is no longer available"))?;
        if !metadata.is_file() || metadata.len() != size {
            return Err(ConnectError::data_loss(
                "local file size differs from Item metadata",
            ));
        }
        Ok((path, file_use))
    })
    .await
    .map_err(|_| ConnectError::internal("file verification worker failed"))?
}

fn fatal_file_error(error: &ConnectError) -> bool {
    matches!(
        error.code,
        ErrorCode::Internal | ErrorCode::FailedPrecondition
    )
}

async fn pairing(
    store: &Store,
    space: &ItemSpaceKey,
    id: &str,
) -> Result<PairingRecord, ConnectError> {
    crate::pairing::map_key(&space.app_id, &space.workspace_id, id)?;
    let record = store
        .pairing_get(&space.app_id, &space.workspace_id, id)
        .await
        .map_err(|_| ConnectError::unavailable("pairing storage unavailable"))?
        .ok_or_else(|| ConnectError::not_found("source pairing not found"))?;
    if !record.enabled {
        return Err(ConnectError::failed_precondition(
            "source pairing is disabled",
        ));
    }
    Ok(record)
}

/// A CAS observation can change availability, but never selection or the chosen source.
/// Return None if the Item was removed or replaced while filesystem work was in flight.
async fn record_fact(
    store: &Store,
    request: &GetItem,
    expected: &ItemFile,
    status: LocalFileStatus,
    verified_bytes: u64,
    preserve_ready: bool,
) -> Result<(Option<LocalFileState>, bool), ConnectError> {
    store
        .item_record_file_fact(
            &request.space,
            &request.item_id,
            &items::LocalFileFact {
                hash: expected.hash.clone(),
                size: expected.size,
                status,
                verified_bytes: verified_bytes.min(expected.size),
            },
            preserve_ready,
        )
        .await
        .map_err(items::error)
}

impl Owner {
    /// Persist the local choice. No source is guessed; None retains an existing explicit source.
    /// Deselecting preserves verified progress, and the managed worker drains the cancelled transfer.
    pub async fn item_select_file(
        &self,
        space: ItemSpaceKey,
        item_id: String,
        source_pairing_id: Option<String>,
        selected: bool,
    ) -> Result<LocalFileState, ConnectError> {
        let stats = self.stats.clone();
        let stop = self.lifetime();
        self.storage_write(move |store| {
            Box::pin(async move {
                if stop.is_cancelled() || stats.closed.load(Ordering::Relaxed) {
                    return Err(ConnectError::failed_precondition("owner is closed"));
                }
                let request = GetItem { space, item_id };
                let (_, state) = snapshot(store, &request).await?;
                let explicit_source = source_pairing_id.is_some();
                let source = source_pairing_id
                    .as_ref()
                    .or(state.source_pairing_id.as_ref());
                if selected && source.is_none() {
                    return Err(ConnectError::invalid_argument(
                        "selecting a file requires an explicit source pairing",
                    ));
                }
                // Deselecting must remain possible after a pairing has been disabled or removed.
                if (selected || explicit_source)
                    && let Some(id) = source
                {
                    pairing(store, &request.space, id).await?;
                }
                store
                    .item_set_file_choice(
                        &request.space,
                        &request.item_id,
                        source_pairing_id.as_deref(),
                        selected,
                    )
                    .await
                    .map_err(items::error)
            })
        })
        .await
    }

    /// Trove imports publish the blob first, then call this to record independently verified facts.
    /// A new row defaults to unselected; a previous choice and source survive the verification.
    pub async fn item_mark_local_ready(
        &self,
        space: ItemSpaceKey,
        item_id: String,
    ) -> Result<LocalFileState, ConnectError> {
        self.verify_item_file(GetItem { space, item_id })
            .await
            .map(|(_, state)| state)
    }

    /// Reverify the full CAS blob and its Item size, retaining use through the Ready commit.
    /// The returned bare path is not a lease for later access; retain an outer FileUse or reader.
    pub async fn item_file_path(
        &self,
        space: ItemSpaceKey,
        item_id: String,
    ) -> Result<PathBuf, ConnectError> {
        self.verify_item_file(GetItem { space, item_id })
            .await
            .map(|(path, _)| path)
    }

    async fn verify_item_file(
        &self,
        request: GetItem,
    ) -> Result<(PathBuf, LocalFileState), ConnectError> {
        let files = self.files()?;
        let (file, _) = self.item_access().file_snapshot(request.clone()).await?;
        let checked = match checked_path(&files, &file).await {
            Ok(path) => path,
            Err(error) => {
                let invalid = request.clone();
                let expected = file.clone();
                // Failed verification revokes a previous Ready fact, but never claims partial bytes.
                self.storage_write(move |store| {
                    Box::pin(async move {
                        match snapshot(store, &invalid).await {
                            Ok((_, state)) if state.status == LocalFileStatus::Ready => {
                                record_fact(
                                    store,
                                    &invalid,
                                    &expected,
                                    LocalFileStatus::Failed,
                                    0,
                                    false,
                                )
                                .await?;
                            }
                            Ok(_) => {}
                            Err(error)
                                if matches!(
                                    error.code,
                                    ErrorCode::NotFound | ErrorCode::FailedPrecondition
                                ) => {}
                            Err(error) => return Err(error),
                        }
                        Ok(())
                    })
                })
                .await?;
                return Err(error);
            }
        };
        self.publish_verified_file(request, file, checked).await
    }

    // Ownership moves into the existing DB actor operation, so dropping the public observer
    // cannot drop the guard while an already-started Ready transaction is still settling.
    async fn publish_verified_file(
        &self,
        request: GetItem,
        file: ItemFile,
        checked: (PathBuf, FileUse),
    ) -> Result<(PathBuf, LocalFileState), ConnectError> {
        let (path, file_use) = checked;
        let stats = self.stats.clone();
        let stop = self.lifetime();
        let state = self
            .storage_write(move |store| {
                Box::pin(async move {
                    let _file_use = file_use;
                    if stop.is_cancelled() || stats.closed.load(Ordering::Relaxed) {
                        return Err(ConnectError::failed_precondition("owner is closed"));
                    }
                    record_fact(
                        store,
                        &request,
                        &file,
                        LocalFileStatus::Ready,
                        file.size,
                        false,
                    )
                    .await?
                    .0
                    .ok_or_else(|| {
                        ConnectError::aborted("Item content changed during file verification")
                    })
                })
            })
            .await?;
        Ok((path, state))
    }
}
