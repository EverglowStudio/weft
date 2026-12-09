//! A retired directory can still grant arbitrary child references. A file
//! alone can only grant a handle to itself. Fence those two cases separately.
use super::Inner;
use crate::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use weft_mount_catalog::OccurrenceId;

#[derive(Clone, Copy)]
pub(super) enum Progress {
    Directory(OccurrenceId),
    /// Retiring generation still has retained tagged shared file occurrences or
    /// open handles; defer trimming its directory rows so outgoing CoW edges
    /// keep backing slices alive until all tagged shared holds drain.
    SharedFiles,
    Trimming {
        after: OccurrenceId,
        survivors: usize,
    },
    Files(usize),
}

impl Inner {
    /// Serialize maintenance, never foreground callbacks. A cached witness only
    /// delays reclamation. Losing it requires checking all remaining holders.
    pub(super) async fn retire_derived(&self) -> Result<bool> {
        let mount = &self.options.catalog.mount_id;
        let mut progress = self.retirements.lock().await;
        let (released, retiring) = self.catalog.derived_retirement(mount).await?;
        progress.retain(|id, _| retiring.contains(id));
        if released {
            let _use = self.acquire_writeback_use().await?;
            return Ok(self.catalog.prune_derived(mount).await?);
        }
        if retiring.is_empty() {
            return Ok(false);
        }
        let (pending, directories, files) = {
            // The generations above have already left the public namespace.
            // Drain pre-switch admissions, then capture only in-memory state.
            let _order = self.snapshots.write().await;
            let mut leased: BTreeSet<_> = self
                .directory_leases
                .lock()
                .expect("directory leases")
                .values()
                .filter_map(|lease| lease.input_generation.clone())
                .collect();
            leased.extend(self.catalog.deferred_live_generations(mount));
            let handles = self.held_handle_occurrences();
            let items = self.items.lock().expect("native items");
            let mut pending = Vec::new();
            let mut directories = None;
            for id in retiring {
                if leased.contains(&id) {
                    continue;
                }
                match progress.get(&id) {
                    Some(Progress::Directory(inode)) if items.holds_directory(*inode) => continue,
                    Some(Progress::SharedFiles | Progress::Files(_))
                        if !items.has_changes(&id)
                            && (items.has_files() || !handles.is_empty()) =>
                    {
                        continue;
                    }
                    Some(
                        Progress::SharedFiles | Progress::Trimming { .. } | Progress::Files(_),
                    ) => {}
                    _ => {
                        directories.get_or_insert_with(|| items.directories());
                    }
                }
                pending.push(id);
            }
            (
                pending,
                directories,
                items.has_files() || !handles.is_empty(),
            )
        };
        if pending.is_empty() {
            return Ok(false);
        }
        let held = match directories {
            Some(ids) => self.catalog.held_derived_witnesses(mount, &ids).await?,
            None => BTreeMap::new(),
        };
        let _use = self.acquire_writeback_use().await?;
        let mut released = false;
        for id in pending {
            if let Some(&inode) = held.get(&id) {
                progress.insert(id, Progress::Directory(inode));
                continue;
            }
            // No old directory or lease can now grant another child. Existing
            // leaves can still transition between native items and open FDs.
            // Restart the bounded scan after cancellation or a failed delete.
            let previous = progress.remove(&id);
            if !files
                || matches!(
                    previous,
                    None | Some(Progress::Directory(_) | Progress::SharedFiles)
                )
            {
                self.items.lock().expect("native items").reset_changes(&id);
            }
            if files && let Some(next) = self.trim_retired(&id, previous).await? {
                let more = matches!(next, Progress::Trimming { .. })
                    || self.items.lock().expect("native items").has_changes(&id);
                progress.insert(id, next);
                if more {
                    return Ok(true);
                }
                continue;
            }
            self.catalog.release_derived(mount, &id).await?;
            released = true;
        }
        if released {
            return Ok(self.catalog.prune_derived(mount).await?);
        }
        Ok(false)
    }

    async fn trim_retired(&self, id: &str, progress: Option<Progress>) -> Result<Option<Progress>> {
        let mount = &self.options.catalog.mount_id;
        let check_shared = !matches!(
            progress,
            Some(Progress::Trimming { .. } | Progress::Files(_))
        );
        if check_shared
            && let Some(ordinal) = self.catalog.retiring_generation_ordinal(mount, id).await?
        {
            let _order = self.snapshots.write().await;
            let handles = self.held_handle_occurrences();
            let mut items = self.items.lock().expect("native items");
            let mut held_shared: BTreeSet<OccurrenceId> = items
                .shared_files_for_ordinal(ordinal)
                .into_iter()
                .collect();
            for inode in handles {
                if weft_mount_catalog::shared_occurrence_ordinal(inode) == Some(ordinal) {
                    held_shared.insert(inode);
                }
            }
            if !held_shared.is_empty() {
                let generation = Arc::from(id);
                for &inode in &held_shared {
                    items.watch_file(inode, &generation);
                }
                return Ok(Some(Progress::SharedFiles));
            }
        }
        let (after, mut survivors) = match progress {
            Some(Progress::Trimming { after, survivors }) => (Some(after), survivors),
            Some(Progress::Files(count)) => (None, count),
            _ => (Some(OccurrenceId(0)), 0),
        };
        let mut batch = match after {
            Some(cursor) => self.catalog.retiring_batch(mount, id, cursor).await?,
            None => self.items.lock().expect("native items").changed_files(id),
        };
        let next = after.and_then(|_| batch.last().copied());
        if !batch.is_empty() {
            let _order = self.snapshots.write().await;
            let handles: BTreeSet<_> = self.held_handle_occurrences().into_iter().collect();
            let mut items = self.items.lock().expect("native items");
            let generation = Arc::from(id);
            let count = batch.len();
            batch.retain(|&inode| {
                if items.holds_file(inode) || handles.contains(&inode) {
                    items.watch_file(inode, &generation);
                    false
                } else {
                    true
                }
            });
            if after.is_some() {
                survivors += count - batch.len();
            } else {
                survivors = survivors
                    .checked_sub(batch.len())
                    .ok_or(crate::Error::Conflict)?;
            }
        }
        batch.retain(|&inode| weft_mount_catalog::shared_occurrence_ordinal(inode).is_none());
        self.catalog.trim_retiring_batch(mount, id, &batch).await?;
        Ok(match next {
            Some(after) => Some(Progress::Trimming { after, survivors }),
            None if survivors > 0 => Some(Progress::Files(survivors)),
            None => None,
        })
    }
}
