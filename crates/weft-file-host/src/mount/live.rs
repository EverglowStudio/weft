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

struct Registration<'a> {
    owner: &'a Publications,
    operation: String,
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
        drop(deferred);
        {
            let _order = self.snapshots.write().await;
            self.catalog
                .retire_live_unlinks(mount, &switch.next.boundary_id)
                .await?;
        }
        publication.stage = "notify";
        let roots = self.catalog.live_derived_roots(mount);
        let notified = self.directory_changes.send_if_modified(|changes| {
            let Some(revision) = changes.revision.checked_add(1) else {
                return false;
            };
            changes.revision = revision;
            changes.roots = roots;
            changes.first_alias = catalog::FIRST_DIRECTORY_ALIAS as u64;
            true
        });
        notified.then_some(()).ok_or(Error::Capacity)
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
