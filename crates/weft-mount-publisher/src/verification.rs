//! Physical observation and permission to execute an old intent are separate.
//! Each host sample has released its mutation gate before descriptor-based stat.
use crate::{Error, Result, executor::Executor, native, planner::desired_at};
use weft_mount_catalog::{
    CatalogError, Entry, EntryKind, PublicationChange, PublicationStagePhase, StagedPublication,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Check {
    Ready,
    Resample,
    Obsolete,
}

/// Content/revision may change within an incarnation. Namespace or native
/// identity may not silently follow the latest occurrence at this path.
pub(crate) fn same_identity(expected: &Entry, actual: &Entry) -> bool {
    expected.occurrence_id == actual.occurrence_id
        && expected.file_id == actual.file_id
        && expected.native_incarnation == actual.native_incarnation
        && expected.parent == actual.parent
        && expected.name == actual.name
        && expected.kind == actual.kind
        && expected.canonical_item_id == actual.canonical_item_id
        && expected.present == actual.present
        && expected.entry_id == actual.entry_id
        && expected.link_target == actual.link_target
}

impl Executor {
    /// SQL rejected before its first write, the native EAGAIN and every reply
    /// have joined, and the syscall's retained descriptors match their preimage.
    /// Confirm exact catalog identities too: public FileId/stat cannot prove an
    /// incarnation. No receipt or phase transition may have appeared meanwhile.
    pub(crate) async fn not_installed(
        &self,
        stage: &StagedPublication,
        disposition: crate::gate::Disposition,
    ) -> Result<bool> {
        let crate::gate::Disposition::Rejected(reason) = disposition else {
            return Ok(false);
        };
        let proof = self.rejected_namespace(stage).await;
        match proof {
            Ok(()) => Ok(true),
            Err(error) => Error::combine(Err(crate::gate::rejected(reason)), Err(error)),
        }
    }

    async fn rejected_namespace(&self, stage: &StagedPublication) -> Result<()> {
        if !ordinary_file_put(stage)
            || !matches!(
                stage.phase,
                PublicationStagePhase::Reserved | PublicationStagePhase::Materialized
            )
            || stage.publication.receipt.is_some()
            || stage.publication.superseded.is_some()
            || stage.publication.abandonment.is_some()
        {
            return Err(Error::ReconciliationRequired);
        }
        self.gate.quiescent()?;
        let operation = stage.publication.intent.operation_id.clone();
        if self.repository.staging(operation.clone()).await? != *stage {
            return Err(Error::ReconciliationRequired);
        }
        if stage.phase == PublicationStagePhase::Reserved {
            self.verify_absent(&stage.temporary).await?;
            if let Some(source) = &stage.source {
                self.exact_namespace(source).await?;
            }
        } else {
            self.exact_namespace(&stage.temporary).await?;
            if let Some(source) = &stage.source {
                self.verify_absent(source).await?;
            }
        }
        if let Some(destination) = &stage.destination {
            self.exact_namespace(destination).await?;
        } else {
            let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
                unreachable!()
            };
            let source_at_target = stage.phase == PublicationStagePhase::Reserved
                && stage.source.as_ref().is_some_and(|source| {
                    source.present && source.parent == desired.parent && source.name == desired.name
                });
            if !source_at_target {
                let mut target = stage.temporary.clone();
                target.parent = desired.parent;
                target.name.clone_from(&desired.name);
                self.verify_absent(&target).await?;
            }
        }
        if self.repository.staging(operation).await? != *stage {
            return Err(Error::ReconciliationRequired);
        }
        Ok(())
    }

    async fn exact_namespace(&self, expected: &Entry) -> Result<()> {
        let current = self.repository.validate_native(expected).await?.entry;
        if !same_identity(expected, &current) {
            return Err(Error::ReconciliationRequired);
        }
        let directory = self.directory(expected.parent).await?;
        let entry = expected.clone();
        native::blocking(move || {
            super::executor::identity(directory.observe(&entry.name)?, &entry)
        })
        .await?;
        let after = self.repository.validate_native(expected).await?.entry;
        if !same_identity(expected, &after) {
            return Err(Error::ReconciliationRequired);
        }
        Ok(())
    }

    pub(crate) async fn check_entry(&self, expected: &Entry) -> Result<Check> {
        let Some(inspector) = self
            .inspector
            .as_ref()
            .filter(|_| expected.present && expected.kind == EntryKind::File)
        else {
            self.verify_entry(expected.clone()).await?;
            return Ok(Check::Ready);
        };
        let before = inspector(expected.occurrence_id).await?;
        if !same_identity(expected, &before.entry) {
            return Err(Error::ReconciliationRequired);
        }
        let file = before
            .entry
            .file
            .as_ref()
            .ok_or(Error::ReconciliationRequired)?;
        if before.write_revision.is_none() && before.size != file.size {
            return Err(Error::ReconciliationRequired);
        }
        let directory = self.directory(expected.parent).await?;
        let name = expected.name.clone();
        let observed = native::blocking(move || directory.observe(&name)).await?;
        let after = inspector(expected.occurrence_id).await?;
        if !same_identity(expected, &after.entry) {
            return Err(Error::ReconciliationRequired);
        }
        if before != after {
            return Ok(Check::Resample);
        }
        let observed = observed.ok_or(Error::ReconciliationRequired)?;
        super::executor::identity(Some(observed.clone()), expected)?;
        if observed.size != before.size || observed.link_target != expected.link_target {
            return Err(Error::ReconciliationRequired);
        }
        Ok(if before.entry == *expected {
            Check::Ready
        } else {
            Check::Obsolete
        })
    }

    /// Only ordinary same-incarnation File Put participates in obsolete-intent
    /// recovery. Content replacement and Reproject keep their own strict phases.
    pub(crate) async fn preflight(&self, stage: &StagedPublication) -> Result<Check> {
        if !ordinary_file_put(stage) {
            return Ok(Check::Ready);
        }
        let mut check = Check::Ready;
        match stage.phase {
            PublicationStagePhase::Reserved => {
                if let Some(source) = &stage.source {
                    check = self.check_entry(source).await?;
                } else {
                    self.verify_absent(&stage.temporary).await?;
                    // Reserved rows cannot be inspected as native items. An
                    // existing inode's current object still detects a `weft-writeback` seal.
                    match self.repository.file(stage.temporary.file_id).await {
                        Ok(current) => {
                            if current.file_id != stage.temporary.file_id
                                || current.canonical_item_id != stage.temporary.canonical_item_id
                            {
                                return Err(Error::ReconciliationRequired);
                            }
                            if Some(current.file) != stage.temporary.file
                                || Some(current.content_revision)
                                    != stage.temporary.content_revision
                            {
                                check = Check::Obsolete;
                            }
                        }
                        // A first-ever reserved file has no nonreserved inode
                        // and no accepted `weft-writeback` writer; graph validation still applies.
                        Err(Error::Catalog(CatalogError::NotFound)) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            PublicationStagePhase::Materialized => {
                check = self.check_entry(&stage.temporary).await?;
            }
            _ => return Ok(Check::Ready),
        }
        if check == Check::Resample {
            return Ok(check);
        }
        if let Some(destination) = &stage.destination {
            match self.check_entry(destination).await? {
                Check::Resample => return Ok(Check::Resample),
                Check::Obsolete => check = Check::Obsolete,
                Check::Ready => {}
            }
        }
        let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
            unreachable!()
        };
        if desired_at(&self.repository, desired.parent, desired.entry_id.clone())
            .await?
            .as_ref()
            != Some(desired)
        {
            check = Check::Obsolete;
        }
        Ok(check)
    }
}

pub(crate) fn ordinary_file_put(stage: &StagedPublication) -> bool {
    matches!(&stage.publication.intent.change, PublicationChange::Put { desired, .. }
        if desired.kind == EntryKind::File && stage.temporary.kind == EntryKind::File)
        && stage.old_temporary.is_none()
        && !super::executor::content_replacement(stage)
}
