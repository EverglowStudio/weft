//! Managed native operations for member changes in a live derived directory.
use super::{Inner, derived::observation::Publication, snapshot::SnapshotBarrier};
use crate::{Error, Result};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use weft_core::files::FileUse;
use weft_mount_bridge as wire;
use weft_mount_catalog::{self as catalog, LiveChangeKind, PublicationCallback};
use weft_mount_publisher::LiveChangeOutcome;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Reserved,
    Temporary,
    Installed,
    Removed,
}

#[derive(Clone)]
struct Pending {
    change: catalog::LiveChange,
    temporary: String,
    phase: Phase,
}

impl Pending {
    fn staged(&self) -> Option<catalog::AttributeSnapshot> {
        (self.phase == Phase::Temporary).then(|| {
            let mut snapshot = self.change.member.clone();
            snapshot.entry.name.clone_from(&self.temporary);
            snapshot
        })
    }
}

#[derive(Default)]
pub(super) struct Publications(Mutex<BTreeMap<String, Pending>>);

/// Watch receivers can skip intermediate revisions. Keep the latest change
/// per active root, so a slow receiver sees the union without an event log.
#[derive(Default, Clone)]
pub(super) struct DirectoryChanges {
    pub(super) revision: u64,
    roots: BTreeMap<u64, u64>,
}

impl DirectoryChanges {
    fn publish(&mut self, root: u64, active: &[u64]) -> bool {
        let Some(revision) = self.revision.checked_add(1) else {
            return false;
        };
        self.revision = revision;
        self.roots.retain(|anchor, _| active.contains(anchor));
        self.roots.insert(root, revision);
        true
    }

    pub(super) fn since(&self, after: u64, inner: &Inner) -> wire::LiveDirectoryChanges {
        let mount = &inner.options.catalog.mount_id;
        let roots = if after > self.revision {
            inner.catalog.live_derived_roots(mount)
        } else {
            self.roots
                .iter()
                .filter_map(|(&root, &changed)| (changed > after).then_some(root))
                .collect()
        };
        wire::LiveDirectoryChanges {
            revision: self.revision,
            roots,
            first_alias: catalog::FIRST_DIRECTORY_ALIAS as u64,
        }
    }
}

const _: () =
    assert!(wire::LiveDirectoryChanges::ALIAS_ROOT_MASK == catalog::DIRECTORY_ALIAS_ROOT_MASK);
const _: () = assert!(catalog::MAX_DERIVED_BOUNDARIES <= 32);

struct Registration<'a> {
    owner: &'a Publications,
    operation: String,
}

/// A committed switch cannot be rolled back by a native callback or cleanup
/// error. Expose the new names before waking watchers, even on cancellation.
struct CommittedRefresh<'a> {
    inner: &'a Inner,
    root: Option<catalog::OccurrenceId>,
    deferred: Option<catalog::DeferredLiveChanges>,
}

impl CommittedRefresh<'_> {
    fn notify(&mut self) -> Result<()> {
        drop(self.deferred.take());
        let Some(root) = self.root.take() else {
            return Ok(());
        };
        let mount = &self.inner.options.catalog.mount_id;
        let notified = self.inner.directory_changes.send_if_modified(|changes| {
            changes.publish(root.0, &self.inner.catalog.live_derived_roots(mount))
        });
        notified.then_some(()).ok_or(Error::Capacity)
    }
}

impl Drop for CommittedRefresh<'_> {
    fn drop(&mut self) {
        // Preserve the original publication failure on an early return.
        let _ = self.notify();
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.owner
            .0
            .lock()
            .expect("live publications")
            .remove(&self.operation);
    }
}

impl Publications {
    fn register(&self, change: catalog::LiveChange) -> Result<Registration<'_>> {
        let operation = uuid::Uuid::now_v7().to_string();
        let temporary = catalog::temporary_name(&operation, catalog::TemporarySlot::Single)?;
        let mut operations = self.0.lock().expect("live publications");
        match operations.entry(operation.clone()) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(Pending {
                    change,
                    temporary,
                    phase: Phase::Reserved,
                });
                Ok(Registration {
                    owner: self,
                    operation,
                })
            }
            std::collections::btree_map::Entry::Occupied(_) => Err(Error::Conflict),
        }
    }

    pub(super) fn contains(&self, operation: &str) -> bool {
        self.0
            .lock()
            .expect("live publications")
            .contains_key(operation)
    }

    fn get(&self, operation: &str) -> Result<Pending> {
        self.0
            .lock()
            .expect("live publications")
            .get(operation)
            .cloned()
            .ok_or(Error::Conflict)
    }

    fn advance(&self, operation: &str, phase: Phase) -> Result<()> {
        self.0
            .lock()
            .expect("live publications")
            .get_mut(operation)
            .ok_or(Error::Conflict)?
            .phase = phase;
        Ok(())
    }

    pub(super) fn staged_lookup(
        &self,
        target: &wire::ItemRequest,
        name: &str,
    ) -> Option<catalog::AttributeSnapshot> {
        let (operation, _) = catalog::temporary_operation(name)?;
        let operations = self.0.lock().expect("live publications");
        let pending = operations.get(&operation)?;
        let snapshot = pending.staged()?;
        (snapshot.entry.name == name
            && snapshot.entry.parent.0 == target.item.occurrence_id
            && snapshot.parent_file_id.0 == target.item.file_id)
            .then_some(snapshot)
    }

    pub(super) fn staged_attributes(
        &self,
        target: &wire::ItemRequest,
    ) -> Option<catalog::AttributeSnapshot> {
        let operations = self.0.lock().expect("live publications");
        operations.values().find_map(|pending| {
            let member = &pending.change.member.entry;
            (member.occurrence_id.0 == target.item.occurrence_id
                && member.native_incarnation == target.native_incarnation)
                .then(|| pending.staged())
                .flatten()
        })
    }
}

impl Inner {
    pub(super) async fn install_live(
        &self,
        switch: catalog::GenerationSwitch,
        publication: &mut Publication,
    ) -> Result<()> {
        let mount = &self.options.catalog.mount_id;
        let root = switch.expected.ok_or(Error::Conflict)?.occurrence_id;
        let (deferred, changes) = {
            let _use = self.acquire_writeback_use().await?;
            let _order = self.snapshots.write().await;
            let held = self.held_directory_occurrences();
            publication.held_directories = Some(held.len());
            let changes = self.catalog.live_changes(&switch, &held).await?;
            publication.native_changes = Some(changes.len());
            let deferred = self.catalog.defer_live_changes(mount, &changes)?;
            publication.stage = "catalog_commit";
            self.catalog.publish_live_derived(&switch).await?;
            (deferred, changes)
        };
        let mut committed = CommittedRefresh {
            inner: self,
            root: Some(root),
            deferred: Some(deferred),
        };
        publication.catalog_committed();
        for change in changes {
            let registration = self.live_publications.register(change.clone())?;
            let outcome = self
                .publisher
                .apply_live_change(registration.operation.clone(), change.clone())?
                .wait()
                .await?;
            if matches!(outcome, LiveChangeOutcome::AlreadyAbsent) {
                let _order = self.snapshots.write().await;
                self.catalog.reveal_live_change(mount, &change)?;
                publication.already_absent += 1;
            } else {
                publication.applied += 1;
            }
        }
        publication.native_finished();
        drop(committed.deferred.take());
        {
            let _order = self.snapshots.write().await;
            #[cfg(test)]
            if self
                .test_fail_retire_unlinks
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(catalog::CatalogError::Conflict.into());
            }
            self.catalog
                .retire_live_unlinks(mount, &switch.next.boundary_id)
                .await?;
        }
        publication.stage = "notify";
        committed.notify()
    }

    pub(super) async fn live_publication_callback(
        &self,
        operation: &str,
        actual: PublicationCallback,
        order: &impl SnapshotBarrier,
        file_use: &Arc<FileUse>,
    ) -> Result<wire::CallbackDelivery> {
        let pending = self.live_publications.get(operation)?;
        let mut observed = pending.change.member.clone();
        let parent = observed.entry.parent;
        let (phase, commit) = match (pending.change.kind, &actual, pending.phase) {
            (
                LiveChangeKind::Addition,
                PublicationCallback::Create { .. },
                Phase::Reserved | Phase::Temporary,
            ) => (Phase::Temporary, false),
            (
                LiveChangeKind::Addition,
                PublicationCallback::Rename { .. },
                Phase::Temporary | Phase::Installed,
            ) => (Phase::Installed, pending.phase == Phase::Temporary),
            (
                LiveChangeKind::Removal,
                PublicationCallback::Rename { .. },
                Phase::Reserved | Phase::Temporary,
            ) => (Phase::Temporary, pending.phase == Phase::Reserved),
            (
                LiveChangeKind::Removal,
                PublicationCallback::Remove { .. },
                Phase::Temporary | Phase::Removed,
            ) => (Phase::Removed, false),
            _ => return Err(Error::Conflict),
        };
        if matches!(phase, Phase::Temporary | Phase::Removed) {
            observed.entry.name = pending.temporary;
        }
        if phase == Phase::Removed {
            observed.entry.present = false;
            observed.attributes.link_count = 0;
        }
        if commit {
            self.catalog
                .reveal_live_change(&self.options.catalog.mount_id, &pending.change)?;
        }

        // The publisher validated the exact operands and session before
        // admission. The private name carries the original managed identity.
        let source_directory = self.snapshot(parent.0, order, file_use).await?;
        let entry = observed.entry.clone();
        let mut item = self.convert_snapshot(observed, order, file_use).await?;
        self.live_publications.advance(operation, phase)?;
        let destination_directory =
            matches!(actual, PublicationCallback::Rename { .. }).then(|| source_directory.clone());
        // The bridge owns a delivery retain for every applied mutation.
        // Reserve it after all fallible snapshot and publication work.
        item.retain_id = Some(self.retain_item(entry)?);
        Ok(wire::CallbackDelivery::Applied {
            entry: None,
            receipt: None,
            mutation: Box::new(wire::MutationResult {
                item,
                source_directory,
                destination_directory,
                over_item: None,
            }),
        })
    }
}
