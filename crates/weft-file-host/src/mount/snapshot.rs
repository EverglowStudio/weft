use super::Inner;
use crate::{Error, Result};
use std::sync::Arc;
use weft_core::files::FileUse;
use weft_mount_bridge as wire;
use weft_mount_catalog as catalog;

/// A snapshot may be stamped only while its reader or publisher owns admission.
pub(super) trait SnapshotBarrier: Sync {}
impl SnapshotBarrier for tokio::sync::RwLockReadGuard<'_, ()> {}
impl SnapshotBarrier for tokio::sync::RwLockWriteGuard<'_, ()> {}
impl SnapshotBarrier for tokio::sync::OwnedRwLockWriteGuard<()> {}

pub(super) fn uuid(value: &str) -> Result<uuid::Uuid> {
    let id = uuid::Uuid::parse_str(value).map_err(|_| Error::Invalid("UUID"))?;
    if id.to_string() != value {
        return Err(Error::Invalid("canonical UUID"));
    }
    Ok(id)
}

pub(super) fn entry(value: catalog::Entry) -> wire::Entry {
    wire::Entry {
        occurrence_id: value.occurrence_id.0,
        file_id: value.file_id.0,
        parent: value.parent.0,
        entry_id: value.entry_id,
        canonical_item_id: value.canonical_item_id,
        name: value.name,
        kind: match value.kind {
            catalog::EntryKind::File => wire::EntryKind::File,
            catalog::EntryKind::Directory => wire::EntryKind::Directory,
            catalog::EntryKind::CycleLink => wire::EntryKind::CycleLink,
            catalog::EntryKind::GenerationLink => wire::EntryKind::GenerationLink,
        },
        file: value.file.map(|file| wire::ItemFile {
            hash: file.hash,
            size: file.size,
            media_type: file.media_type,
        }),
        link_target: value.link_target,
        revision: value.revision,
        content_revision: value.content_revision,
        present: value.present,
    }
}

pub(super) fn kind(value: &wire::EntryKind) -> catalog::EntryKind {
    match value {
        wire::EntryKind::File => catalog::EntryKind::File,
        wire::EntryKind::Directory => catalog::EntryKind::Directory,
        wire::EntryKind::CycleLink => catalog::EntryKind::CycleLink,
        wire::EntryKind::GenerationLink => catalog::EntryKind::GenerationLink,
    }
}

pub(super) fn update(value: wire::AttributeUpdate) -> catalog::AttributeUpdate {
    catalog::AttributeUpdate {
        mode: value.mode,
        uid: value.uid,
        gid: value.gid,
        flags: value.flags,
        access_time_ns: value.access_time_ns,
        modify_time_ns: value.modify_time_ns,
        birth_time_ns: value.birth_time_ns,
        added_time_ns: value.added_time_ns,
        backup_time_ns: value.backup_time_ns,
    }
}

pub(super) fn stamp(value: wire::EntryStamp) -> catalog::EntryStamp {
    catalog::EntryStamp {
        occurrence_id: catalog::OccurrenceId(value.occurrence_id),
        revision: value.revision,
    }
}

impl Inner {
    pub(super) async fn authorize_directory(&self, target: &wire::ItemRequest) -> Result<()> {
        let mount = &self.options.catalog;
        if let Some(key) = self
            .catalog
            .derived_root_access_key(&mount.mount_id, Self::native_occurrence(target)?)
            .await?
        {
            self.native_attributes(target).await?;
            self.options
                .derived_namespace
                .as_ref()
                .ok_or(catalog::CatalogError::PermissionDenied)?
                .authorize_directory(&mount.space, &key)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn authorize_guarded_lookup(&self, snapshot: &wire::Snapshot) -> Result<()> {
        let mount = &self.options.catalog;
        let stale = catalog::CatalogError::StaleDirectory;
        let file = snapshot.entry.file.as_ref().ok_or(stale.clone())?;
        let key = self
            .catalog
            .derived_access_key(&mount.mount_id, catalog::FileId(snapshot.entry.file_id))
            .await?
            .ok_or(stale)?;
        self.options
            .derived_namespace
            .as_ref()
            .ok_or(catalog::CatalogError::PermissionDenied)?
            .authorize_open(
                &mount.space,
                &key,
                &weft_storage::items::ItemFile {
                    hash: file.hash.clone(),
                    size: file.size,
                    media_type: file.media_type.clone(),
                },
            )
            .await?;
        Ok(())
    }

    /// The lookup/page may first learn which immutable file it references inside
    /// the read gate. None asks us to drop that observation and retry under CAS
    /// use. Only a completed observation may install a handle or deliver a retain.
    pub(super) async fn read_snapshot<'a, T, F>(
        &'a self,
        target: Option<&wire::ItemRequest>,
        observe: impl Fn(tokio::sync::RwLockReadGuard<'a, ()>, Option<Arc<FileUse>>) -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<Option<T>>>,
    {
        let known_writer = target.is_some_and(|target| {
            self.writer_for(target.item.file_id, target.native_incarnation)
                .is_some()
        });
        if !known_writer {
            let order = self.snapshots.read().await;
            if let Some(value) = observe(order, None).await? {
                return Ok(value);
            }
        }
        let file_use = self.acquire_writeback_use().await?;
        let order = self.snapshots.read().await;
        Ok(observe(order, Some(file_use))
            .await?
            .expect("writeback use supplied"))
    }

    pub(super) fn native_occurrence(target: &wire::ItemRequest) -> Result<catalog::OccurrenceId> {
        if target.native_incarnation == 0 {
            return Err(Error::Stale);
        }
        Ok(catalog::OccurrenceId(target.item.occurrence_id))
    }

    pub(super) fn admit_native(
        &self,
        target: &wire::ItemRequest,
        entry: &catalog::Entry,
    ) -> catalog::CatalogResult<()> {
        if entry.file_id.0 != target.item.file_id
            || entry.native_incarnation != target.native_incarnation
            || (entry.kind == catalog::EntryKind::File && !self.holds_native(target, entry))
        {
            return Err(catalog::CatalogError::StaleNative);
        }
        Ok(())
    }

    pub(super) fn holds_native(&self, target: &wire::ItemRequest, entry: &catalog::Entry) -> bool {
        self.items
            .lock()
            .expect("native items")
            .contains(&target.session, entry)
    }

    pub(super) async fn native_attributes(
        &self,
        target: &wire::ItemRequest,
    ) -> Result<catalog::AttributeSnapshot> {
        let observed = if let Some(staged) = self.live_publications.staged_attributes(target) {
            staged
        } else {
            self.catalog
                .attributes_native(
                    &self.options.catalog.mount_id,
                    Self::native_occurrence(target)?,
                    target.native_incarnation,
                )
                .await?
        };
        self.admit_native(target, &observed.entry)?;
        Ok(observed)
    }

    pub(super) async fn current_entry(&self, target: &wire::ItemRequest) -> Result<catalog::Entry> {
        self.native_attributes(target).await?;
        if self
            .catalog
            .derived_access_key(
                &self.options.catalog.mount_id,
                catalog::FileId(target.item.file_id),
            )
            .await?
            .is_some()
        {
            return Err(catalog::CatalogError::PermissionDenied.into());
        }
        let current = self
            .catalog
            .validate_native(
                &self.options.catalog.mount_id,
                catalog::OccurrenceId(target.item.occurrence_id),
                target.native_incarnation,
            )
            .await?;
        if current.entry.file_id.0 != target.item.file_id {
            return Err(Error::Stale);
        }
        Ok(current.entry)
    }

    pub(super) async fn snapshot_at(
        &self,
        occurrence: u64,
        native_incarnation: u64,
        barrier: &impl SnapshotBarrier,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::Snapshot> {
        let snapshot = self
            .catalog
            .attributes_native(
                &self.options.catalog.mount_id,
                catalog::OccurrenceId(occurrence),
                native_incarnation,
            )
            .await?;
        self.convert_snapshot(snapshot, barrier, file_use).await
    }

    pub(super) async fn snapshot(
        &self,
        occurrence: u64,
        barrier: &impl SnapshotBarrier,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::Snapshot> {
        let snapshot = self
            .catalog
            .attributes(
                &self.options.catalog.mount_id,
                catalog::OccurrenceId(occurrence),
            )
            .await?;
        self.convert_snapshot(snapshot, barrier, file_use).await
    }

    pub(super) async fn convert_snapshot(
        &self,
        snapshot: catalog::AttributeSnapshot,
        barrier: &impl SnapshotBarrier,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::Snapshot> {
        Ok(self
            .try_read_snapshot(snapshot, barrier, Some(file_use))
            .await?
            .expect("writeback use supplied"))
    }

    pub(super) async fn try_read_snapshot(
        &self,
        snapshot: catalog::AttributeSnapshot,
        barrier: &impl SnapshotBarrier,
        file_use: Option<&Arc<FileUse>>,
    ) -> Result<Option<wire::Snapshot>> {
        let mut dirty_size = None;
        if snapshot.entry.kind == catalog::EntryKind::File
            && let Some(writer) =
                self.writer_for(snapshot.entry.file_id.0, snapshot.entry.native_incarnation)
        {
            let Some(file_use) = file_use else {
                return Ok(None);
            };
            dirty_size = Some(
                self.writeback
                    .snapshot(writer.request().session_id.clone(), file_use.clone())?
                    .wait()
                    .await?
                    .size,
            );
        }
        self.stamp_snapshot(snapshot, barrier, dirty_size).map(Some)
    }

    pub(super) fn directory_snapshot(
        &self,
        snapshot: catalog::AttributeSnapshot,
        barrier: &impl SnapshotBarrier,
    ) -> Result<wire::Snapshot> {
        if snapshot.entry.kind != catalog::EntryKind::Directory {
            return Err(catalog::CatalogError::NotDirectory.into());
        }
        self.stamp_snapshot(snapshot, barrier, None)
    }

    fn stamp_snapshot(
        &self,
        snapshot: catalog::AttributeSnapshot,
        _barrier: &impl SnapshotBarrier,
        dirty_size: Option<u64>,
    ) -> Result<wire::Snapshot> {
        let size = snapshot.entry.file.as_ref().map_or_else(
            || {
                snapshot
                    .entry
                    .link_target
                    .as_ref()
                    .map_or(0, |value| value.len() as u64)
            },
            |file| file.size,
        );
        let size = dirty_size.unwrap_or(size);
        let attrs = snapshot.attributes;
        Ok(wire::Snapshot {
            retain_id: None,
            native_incarnation: snapshot.entry.native_incarnation,
            entry: entry(snapshot.entry),
            parent_file_id: snapshot.parent_file_id.0,
            attributes: wire::Attributes {
                mode: attrs.mode,
                uid: attrs.uid,
                gid: attrs.gid,
                flags: attrs.flags,
                size,
                allocated_size: size,
                link_count: attrs.link_count,
                access_time_ns: attrs.access_time_ns,
                modify_time_ns: attrs.modify_time_ns,
                change_time_ns: attrs.change_time_ns,
                birth_time_ns: attrs.birth_time_ns,
                added_time_ns: attrs.added_time_ns,
                backup_time_ns: attrs.backup_time_ns,
            },
            sequence: self
                .snapshot_sequence
                .fetch_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |sequence| sequence.checked_add(1),
                )
                .map_err(|_| super::capacity("host_snapshot_sequence", 0, 0))?
                + 1,
        })
    }

    pub(super) fn retain_item(&self, entry: catalog::Entry) -> Result<String> {
        let admission = self.admission.lock().expect("mount admission");
        let native = admission.session.as_ref().ok_or(Error::Stale)?;
        if native.drained {
            return Err(Error::Stale);
        }
        self.items
            .lock()
            .expect("native items")
            .retain(&native.session, &entry)
    }

    pub(super) fn held_directory_occurrences(&self) -> Vec<catalog::OccurrenceId> {
        self.items.lock().expect("native items").directories()
    }

    pub(super) fn reclaim(&self, request: wire::ReclaimRequest) -> Result<()> {
        let token = uuid(&request.retain_id)?;
        // Complete and Reclaim stay available during publisher/native drain.
        // Neither uses an ordinary worker, snapshot gate, SQL, or syscall lane.
        let admission = self.admission.lock().expect("mount admission");
        let native = admission.session.as_ref().ok_or(Error::Stale)?;
        if native.session != request.target.session || native.drained {
            return Err(Error::Stale);
        }
        if self
            .items
            .lock()
            .expect("native items")
            .reclaim(&request.target, token)?
        {
            self.wake.notify_one();
        }
        Ok(())
    }

    pub(super) async fn mutation(
        &self,
        exact: catalog::Entry,
        source: u64,
        destination: Option<u64>,
        over: Option<(u64, u64)>,
        barrier: &impl SnapshotBarrier,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::MutationResult> {
        let observed = self
            .catalog
            .attributes_native(
                &self.options.catalog.mount_id,
                exact.occurrence_id,
                exact.native_incarnation,
            )
            .await?;
        if observed.entry != exact {
            return Err(Error::Conflict);
        }
        let mut item = self.convert_snapshot(observed, barrier, file_use).await?;
        let source_directory = self.snapshot(source, barrier, file_use).await?;
        let destination_directory = match destination {
            Some(id) => Some(self.snapshot(id, barrier, file_use).await?),
            None => None,
        };
        let over_item = match over {
            Some((id, incarnation)) => {
                Some(self.snapshot_at(id, incarnation, barrier, file_use).await?)
            }
            None => None,
        };
        // Reserve the native lease only once every fallible SQL/DTO operation
        // has finished; no undisclosed token is left behind on conversion error.
        item.retain_id = Some(self.retain_item(exact)?);
        Ok(wire::MutationResult {
            item,
            source_directory,
            destination_directory,
            over_item,
        })
    }
}

pub(super) fn error(error: Error) -> wire::MountError {
    let error = match error {
        Error::Native(error) => return error,
        Error::Cleanup { cause, .. } => return self::error((*cause).clone()),
        Error::Publisher(weft_mount_publisher::Error::Catalog(error))
        | Error::Writeback(weft_writeback::Error::Catalog(error)) => Error::Catalog(error),
        Error::Publisher(weft_mount_publisher::Error::Cleanup { cause, .. }) => {
            return self::error(Error::Publisher((*cause).clone()));
        }
        other => other,
    };
    use catalog::CatalogError as C;
    use weft_storage::items::ItemError as I;
    use wire::FailureCode as F;
    if let Some(cache) = super::cache_failure(&error) {
        if cache.remote_file_denied() {
            return wire::MountError::new(F::PermissionDenied, "remote file access denied");
        }
        if cache.remote_file_missing() {
            return wire::MountError::new(F::Unavailable, "remote file content unavailable");
        }
        if let Some(reason) = cache.peer_identity_failure() {
            use weft_core::peer::RouteError;
            let code = match reason {
                RouteError::Timeout | RouteError::Unavailable => F::Unavailable,
                _ => F::PermissionDenied,
            };
            return wire::MountError::new(code, "remote read peer unavailable or unauthorized");
        }
        if cache.remote_unavailable() {
            let code = if cache.remote_timed_out() {
                F::DeadlineExceeded
            } else {
                F::Unavailable
            };
            return wire::MountError::new(code, "remote read peer unavailable");
        }
    }
    if super::is_fd_exhausted(&error) {
        return wire::MountError::new(F::Capacity, "mount operation failed");
    }
    let code = match &error {
        Error::Invalid(_) | Error::Catalog(C::Invalid | C::Item(I::InvalidVersion)) => {
            F::InvalidArgument
        }
        Error::Capacity
        | Error::Cache(weft_file_cache::CacheError::Busy)
        | Error::Writeback(weft_writeback::Error::Capacity | weft_writeback::Error::Busy)
        | Error::Publisher(weft_mount_publisher::Error::Capacity) => F::Capacity,
        Error::Catalog(C::Capacity | C::Item(I::Capacity)) => F::NoSpace,
        Error::Conflict
        | Error::Catalog(C::Conflict | C::ObsoleteRejected { .. } | C::Item(I::Conflict))
        | Error::Writeback(weft_writeback::Error::Conflict) => F::Conflict,
        Error::Closed
        | Error::Catalog(C::Closed)
        | Error::Writeback(weft_writeback::Error::Closed) => F::Closed,
        Error::Catalog(C::NotFound) | Error::Writeback(weft_writeback::Error::NotFound) => {
            F::NotFound
        }
        Error::Catalog(C::StaleDirectory | C::Item(I::StaleVersion)) => F::InvalidDirectoryCookie,
        Error::Catalog(C::NotDirectory) => F::NotDirectory,
        Error::Catalog(C::NotFile) => F::IsDirectory,
        Error::Catalog(C::NotEmpty) => F::NotEmpty,
        Error::Catalog(C::PermissionDenied) => F::PermissionDenied,
        Error::Catalog(C::AuthorityUnavailable) => F::Unavailable,
        Error::Catalog(C::Unsupported) => F::Unsupported,
        Error::Catalog(C::NoAttribute) => F::NoAttribute,
        Error::Catalog(C::AlreadyExists) => F::AlreadyExists,
        Error::Catalog(C::AttributeTooLarge) => F::TooLarge,
        Error::Catalog(C::NameTooLong) => F::NameTooLong,
        Error::Publisher(weft_mount_publisher::Error::ReplyLost) => F::ReplyLost,
        Error::Publisher(weft_mount_publisher::Error::CallbackMismatch)
        | Error::Stale
        | Error::ProcessIdentity => F::Stale,
        Error::Cancelled
        | Error::Cache(weft_file_cache::CacheError::Cancelled)
        | Error::Disconnected => F::Unavailable,
        Error::Io(io) if io.raw_os_error() == Some(28) => F::NoSpace,
        Error::Io(_)
        | Error::Files(_)
        | Error::Cache(_)
        | Error::Database(_)
        | Error::Writeback(_)
        | Error::Catalog(_)
        | Error::Publisher(_) => F::Io,
        _ => F::Internal,
    };
    // Do not send SQL strings, input names, paths, or transport credentials.
    wire::MountError::new(code, "mount operation failed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::{ConnectError, ErrorCode, files::FileError};
    use weft_file_cache::CacheError;

    fn remote(code: ErrorCode) -> CacheError {
        CacheError::from(FileError::Remote(ConnectError::new(
            code,
            "raw peer detail",
        )))
    }

    #[test]
    fn remote_cache_failures_map_to_redacted_wire_errors() {
        for wrapped in [
            Error::Cache(remote(ErrorCode::Unavailable)),
            Error::Writeback(weft_writeback::Error::from(remote(ErrorCode::Unavailable))),
            Error::Cache(CacheError::Http(503)),
            Error::Cache(CacheError::Http(502)),
            Error::Cache(CacheError::Http(429)),
        ] {
            assert_eq!(
                error(wrapped),
                wire::MountError::new(
                    wire::FailureCode::Unavailable,
                    "remote read peer unavailable"
                )
            );
        }

        for wrapped in [
            Error::Cache(remote(ErrorCode::DeadlineExceeded)),
            Error::Writeback(weft_writeback::Error::from(remote(
                ErrorCode::DeadlineExceeded,
            ))),
            Error::Cache(CacheError::Http(408)),
            Error::Cache(CacheError::Http(504)),
        ] {
            assert_eq!(
                error(wrapped),
                wire::MountError::new(
                    wire::FailureCode::DeadlineExceeded,
                    "remote read peer unavailable",
                )
            );
        }

        for wrapped in [
            Error::Cache(remote(ErrorCode::Unauthenticated)),
            Error::Cache(remote(ErrorCode::PermissionDenied)),
            Error::Writeback(weft_writeback::Error::from(remote(
                ErrorCode::PermissionDenied,
            ))),
            Error::Cache(CacheError::Http(401)),
            Error::Cache(CacheError::Http(403)),
        ] {
            assert_eq!(
                error(wrapped),
                wire::MountError::new(
                    wire::FailureCode::PermissionDenied,
                    "remote file access denied"
                )
            );
        }

        assert_eq!(
            error(Error::Cache(CacheError::Integrity("corrupt"))),
            wire::MountError::new(wire::FailureCode::Io, "mount operation failed")
        );

        assert_eq!(
            error(Error::Cache(remote(ErrorCode::NotFound))),
            wire::MountError::new(
                wire::FailureCode::Unavailable,
                "remote file content unavailable",
            )
        );
    }
}
