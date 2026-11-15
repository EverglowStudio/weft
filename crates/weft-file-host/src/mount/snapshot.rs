use super::{Inner, NativeRetain};
use crate::{Error, Result};
use std::sync::Arc;
use weft_core::files::FileUse;
use weft_mount_bridge as wire;
use weft_mount_catalog as catalog;

#[derive(Default)]
pub(super) struct Ordering {
    sequence: u64,
}
impl Ordering {
    pub(super) fn next(&mut self) -> Result<u64> {
        self.sequence = self.sequence.checked_add(1).ok_or(Error::Capacity)?;
        Ok(self.sequence)
    }
}

pub(super) fn uuid(value: &str) -> Result<()> {
    if uuid::Uuid::parse_str(value)
        .map_err(|_| Error::Invalid("UUID"))?
        .to_string()
        != value
    {
        return Err(Error::Invalid("canonical UUID"));
    }
    Ok(())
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
    pub(super) async fn native_attributes(
        &self,
        target: &wire::ItemRequest,
    ) -> Result<catalog::AttributeSnapshot> {
        if target.native_incarnation == 0 {
            return Err(Error::Stale);
        }
        let observed = self
            .catalog
            .attributes_native(
                &self.options.catalog.mount_id,
                catalog::OccurrenceId(target.item.occurrence_id),
                target.native_incarnation,
            )
            .await?;
        if observed.entry.file_id.0 != target.item.file_id
            || observed.entry.native_incarnation != target.native_incarnation
        {
            return Err(Error::Stale);
        }
        // Directory queries used by enumeration need no FSItem lease. Files
        // must already belong to this native session and exact incarnation.
        // A current occurrence with the same public FileId is never a fallback.
        if observed.entry.kind == catalog::EntryKind::File
            && !self
                .items
                .lock()
                .expect("native items")
                .values()
                .any(|item| {
                    let entry = item.lease.entry();
                    item.session == target.session
                        && entry.occurrence_id.0 == target.item.occurrence_id
                        && entry.file_id.0 == target.item.file_id
                        && entry.native_incarnation == target.native_incarnation
                })
        {
            return Err(Error::Stale);
        }
        Ok(observed)
    }

    pub(super) async fn current_entry(&self, target: &wire::ItemRequest) -> Result<catalog::Entry> {
        self.native_attributes(target).await?;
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
        order: &mut Ordering,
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
        self.convert_snapshot(snapshot, order, file_use).await
    }

    pub(super) async fn snapshot(
        &self,
        occurrence: u64,
        order: &mut Ordering,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::Snapshot> {
        let snapshot = self
            .catalog
            .attributes(
                &self.options.catalog.mount_id,
                catalog::OccurrenceId(occurrence),
            )
            .await?;
        self.convert_snapshot(snapshot, order, file_use).await
    }

    pub(super) async fn convert_snapshot(
        &self,
        snapshot: catalog::AttributeSnapshot,
        order: &mut Ordering,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::Snapshot> {
        let mut size = snapshot.entry.file.as_ref().map_or_else(
            || {
                snapshot
                    .entry
                    .link_target
                    .as_ref()
                    .map_or(0, |value| value.len() as u64)
            },
            |file| file.size,
        );
        if let Some(writer) =
            self.writer_for(snapshot.entry.file_id.0, snapshot.entry.native_incarnation)
        {
            size = self
                .writeback
                .snapshot(writer.request().session_id.clone(), file_use.clone())?
                .wait()
                .await?
                .size;
        }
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
            sequence: order.next()?,
        })
    }

    pub(super) fn retain_item(&self, entry: catalog::Entry) -> Result<String> {
        let admission = self.admission.lock().expect("mount admission");
        let native = admission.session.as_ref().ok_or(Error::Stale)?;
        if native.drained {
            return Err(Error::Stale);
        }
        let mut items = self.items.lock().expect("native items");
        if items.len() >= super::MAX_ITEMS {
            return Err(Error::Capacity);
        }
        let token = uuid::Uuid::new_v4().to_string();
        items.insert(
            token.clone(),
            NativeRetain {
                session: native.session.clone(),
                lease: self.active.retain(entry)?,
            },
        );
        Ok(token)
    }

    pub(super) fn reclaim(&self, request: wire::ReclaimRequest) -> Result<()> {
        uuid(&request.retain_id)?;
        // Complete and Reclaim stay available during publisher/native drain.
        // Neither uses an ordinary worker, snapshot gate, SQL, or syscall lane.
        let admission = self.admission.lock().expect("mount admission");
        let native = admission.session.as_ref().ok_or(Error::Stale)?;
        if native.session != request.target.session || native.drained {
            return Err(Error::Stale);
        }
        let mut items = self.items.lock().expect("native items");
        if let Some(retained) = items.get(&request.retain_id) {
            if retained.session != request.target.session
                || retained.lease.entry().occurrence_id.0 != request.target.item.occurrence_id
                || retained.lease.entry().file_id.0 != request.target.item.file_id
                || retained.lease.entry().native_incarnation != request.target.native_incarnation
            {
                return Err(Error::Conflict);
            }
            items.remove(&request.retain_id);
        }
        Ok(())
    }

    pub(super) async fn mutation(
        &self,
        exact: catalog::Entry,
        source: u64,
        destination: Option<u64>,
        over: Option<(u64, u64)>,
        order: &mut Ordering,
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
        let mut item = self.convert_snapshot(observed, order, file_use).await?;
        let source_directory = self.snapshot(source, order, file_use).await?;
        let destination_directory = match destination {
            Some(id) => Some(self.snapshot(id, order, file_use).await?),
            None => None,
        };
        let over_item = match over {
            Some((id, incarnation)) => {
                Some(self.snapshot_at(id, incarnation, order, file_use).await?)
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
    if let Some(reason) = super::read_peer_failure(&error) {
        use weft_core::peer::RouteError;
        let code = match reason {
            RouteError::Timeout | RouteError::Unavailable => F::Unavailable,
            _ => F::PermissionDenied,
        };
        return wire::MountError::new(code, "remote read peer unavailable or unauthorized");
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
        Error::Catalog(C::Unsupported) => F::Unsupported,
        Error::Catalog(C::NoAttribute) => F::NoAttribute,
        Error::Catalog(C::AlreadyExists) => F::AlreadyExists,
        Error::Catalog(C::AttributeTooLarge) => F::TooLarge,
        Error::Catalog(C::NameTooLong) => F::NameTooLong,
        Error::Publisher(weft_mount_publisher::Error::ReplyLost) => F::ReplyLost,
        Error::Publisher(weft_mount_publisher::Error::CallbackMismatch)
        | Error::Stale
        | Error::ProcessIdentity => F::Stale,
        Error::Disconnected => F::Unavailable,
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
