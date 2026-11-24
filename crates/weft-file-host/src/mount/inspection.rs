//! Authoritative inspection of the same catalog and `weft-writeback` state used by native
//! attributes. The publisher samples on each side of stat, without holding this
//! gate across a filesystem call which can enter native GetAttributes again.

use super::Inner;
use crate::{Error, Result};
use futures::FutureExt;
use std::sync::Arc;
use weft_mount_catalog::{EntryKind, OccurrenceId};
use weft_mount_publisher::{self as publisher, InspectSnapshot, InspectWriteRevision, Inspector};
use weft_writeback::Phase;

impl Inner {
    pub(super) fn inspector(self: &Arc<Self>) -> Inspector {
        let inner = self.clone();
        Arc::new(move |occurrence| {
            let inner = inner.clone();
            async move {
                inner
                    .inspect_snapshot(occurrence)
                    .await
                    .map_err(|error| publisher::Error::Inspection(Arc::new(error)))
            }
            .boxed()
        })
    }

    pub(super) async fn inspect_snapshot(
        &self,
        occurrence: OccurrenceId,
    ) -> Result<InspectSnapshot> {
        // Write/truncate/last-writer close and explicit recovery use this same
        // gate. In particular, close cannot remove its handle here and leave us
        // sampling the old catalog while its real `weft-writeback` seal is still in flight.
        let file_use = self.acquire_writeback_use().await?;
        let _order = self.snapshots.write().await;
        let row = self
            .catalog
            .get(&self.options.catalog.mount_id, occurrence)
            .await?;
        // Retained temporary rows may carry the original publication payload.
        // Resolve that exact incarnation through the same authoritative path
        // as native attributes before overlaying its owned `weft-writeback` writer.
        let entry = self
            .catalog
            .attributes_native(
                &self.options.catalog.mount_id,
                occurrence,
                row.native_incarnation,
            )
            .await?
            .entry;
        let file = entry.file.as_ref().ok_or(Error::Conflict)?;
        if entry.kind != EntryKind::File {
            return Err(Error::Conflict);
        }
        let mut size = file.size;
        let mut write_revision = None;
        if let Some(writer) = self.writer_for(entry.file_id.0, entry.native_incarnation) {
            let status = self
                .writeback
                .snapshot(writer.request().session_id.clone(), file_use.clone())?
                .wait()
                .await?;
            if status.request != *writer.request()
                || status.request.space != self.options.catalog.space
                || status.request.canonical_item_id != entry.canonical_item_id
            {
                return Err(Error::Conflict);
            }
            match status.phase {
                Phase::Dirty => {
                    if *file != status.request.initial_file {
                        return Err(Error::Conflict);
                    }
                    size = status.size;
                    write_revision = Some(InspectWriteRevision {
                        session_id: status.request.session_id,
                        durable_revision: status.durable_revision,
                    });
                }
                Phase::Published => {
                    // Explicit recovery can leave a live handle referencing an
                    // already published session. Its old base is not permission
                    // to override the newly committed catalog version.
                    let pending = status.pending.ok_or(weft_writeback::Error::Schema)?;
                    if pending.catalog_revision.is_none()
                        || pending.durable_revision != status.durable_revision
                        || pending.expected_file != status.request.initial_file
                        || pending.new_file.size != status.size
                    {
                        return Err(weft_writeback::Error::Schema.into());
                    }
                    if *file != pending.new_file {
                        return Err(Error::Conflict);
                    }
                }
                _ => return Err(weft_writeback::Error::RecoveryRequired.into()),
            }
        }
        Ok(InspectSnapshot {
            entry,
            size,
            write_revision,
        })
    }
}
