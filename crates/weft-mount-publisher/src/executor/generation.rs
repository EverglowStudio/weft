use super::{Executor, absent, identity, require_phase};
use crate::{
    Error, Result, native,
    verification::{Check, same_identity},
};
use futures::FutureExt;
use weft_mount_catalog::{
    Entry, EntryKind, GenerationPublication, GenerationPublicationPhase, PublicationChange,
    PublicationStagePhase as Phase, StagedPublication,
};

pub(crate) fn is_generation_switch(stage: &StagedPublication) -> bool {
    matches!(&stage.publication.intent.change, PublicationChange::Put { desired, .. }
        if desired.kind == EntryKind::GenerationLink)
}

/// The selector belongs to the intent. The single reservation supplies the
/// new public identity; on refresh it never exists at the private name.
fn public_directory(stage: &StagedPublication) -> Result<Entry> {
    let PublicationChange::Put {
        expected: None,
        desired,
        replace,
    } = &stage.publication.intent.change
    else {
        return Err(Error::ReconciliationRequired);
    };
    let temporary = &stage.temporary;
    if stage.source.is_some()
        || stage.old_temporary.is_some()
        || temporary.kind != EntryKind::Directory
        || temporary.link_target.is_some()
        || temporary.parent != desired.parent
        || temporary.canonical_item_id != desired.canonical_item_id
        || temporary.entry_id.as_ref() != Some(&desired.entry_id)
        || stage.destination.as_ref().map(Entry::stamp) != *replace
        || stage.destination.as_ref().is_some_and(|old| {
            !old.present
                || old.kind != EntryKind::Directory
                || old.link_target.is_some()
                || old.parent != desired.parent
                || old.name != desired.name
                || old.file_id == temporary.file_id
        })
    {
        return Err(Error::ReconciliationRequired);
    }
    let mut public = temporary.clone();
    public.name.clone_from(&desired.name);
    public.present = true;
    Ok(public)
}

impl Executor {
    /// Explicit requests and fresh attachments use the same durable stage.
    pub(crate) async fn finish_generation(
        &self,
        generation: GenerationPublication,
    ) -> Result<GenerationPublication> {
        let operation = generation.intent.operation_id.clone();
        let stage = self.repository.staging(operation.clone()).await?;
        if !is_generation_switch(&stage)
            || stage.publication.intent != generation.intent
            || stage.publication.superseded.is_some()
            || stage.publication.abandonment.is_some()
        {
            return Err(Error::ReconciliationRequired);
        }
        if generation.phase == GenerationPublicationPhase::Settled {
            // A successor may already have retired this receipt's occurrence.
            require_phase(&stage, Phase::Applied)?;
            if self.verify_applied(&stage).await? == Check::Resample {
                return Err(Error::ReconciliationRequired);
            }
            return Ok(generation);
        }
        self.publish_generation_stage(stage).await?;
        // For a same-session refresh this is the joined rmdir's step, one
        // after the recorded rename. First publication ends at the rename.
        let (session, step) = self.gate.quiescent()?;
        self.repository
            .catalog(move |catalog, mount| {
                async move {
                    catalog
                        .settle_generation(&mount, &operation, &session, step)
                        .await
                }
                .boxed()
            })
            .await
    }

    pub(super) async fn publish_generation_stage(
        &self,
        mut stage: StagedPublication,
    ) -> Result<StagedPublication> {
        let operation = stage.publication.intent.operation_id.clone();
        let mut public = public_directory(&stage)?;
        if stage.phase == Phase::Materialized && stage.destination.is_some() {
            // A pre-upgrade mkdir really created this inode. Drain its actual
            // rmdir and verify the tombstone before reissuing the switch.
            let mut retired = stage.temporary.clone();
            self.remove(&operation, &retired, false).await?.applied()?;
            retired.present = false;
            let next = self.repository.staging(operation.clone()).await?;
            require_phase(&next, Phase::Reserved)?;
            public = public_directory(&next)?;
            if !same_identity(
                &retired,
                &self.repository.entry(retired.occurrence_id).await?,
            ) || next.publication.intent != stage.publication.intent
                || next.destination != stage.destination
                || next.temporary.name != retired.name
                || public.file_id == retired.file_id
            {
                return Err(Error::ReconciliationRequired);
            }
            stage = next;
        }
        if stage.phase == Phase::Reserved {
            let next = if let Some(old) = &stage.destination {
                // renameat(NOREPLACE) enforces absence at the syscall too;
                // FSKit must supply no overItem for this rename.
                self.rename(&operation, old, &stage.temporary, None, false)
                    .await?
                    .applied()?;
                Phase::Installed
            } else {
                self.create(&operation, &stage.temporary).await?.applied()?;
                Phase::Materialized
            };
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, next)?;
        }
        if stage.phase == Phase::Materialized {
            self.rename(&operation, &stage.temporary, &public, None, false)
                .await?
                .applied()?;
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, Phase::Applied)?;
        }
        if stage.phase == Phase::Installed {
            let parked = self.verify_parked_generation(&stage).await?;
            self.remove(&operation, &parked, false).await?.applied()?;
            stage = self.repository.staging(operation).await?;
        }
        // Also covers an old forward rename whose header is Installed but
        // whose stage was already Applied. It has no parked object to remove.
        require_phase(&stage, Phase::Applied)?;
        self.verify_generation_names(&stage, None).await?;
        Ok(stage)
    }

    /// Installed can survive a process exit. Reconstruct the old identity at
    /// the temp name and stat both sides before authorizing its rmdir.
    pub(super) async fn verify_parked_generation(
        &self,
        stage: &StagedPublication,
    ) -> Result<Entry> {
        let operation = stage.publication.intent.operation_id.clone();
        let header = self
            .repository
            .catalog(move |catalog, mount| {
                async move { catalog.generation_publication(&mount, &operation).await }.boxed()
            })
            .await?;
        if header.phase != GenerationPublicationPhase::Installed
            || header.intent != stage.publication.intent
            || header.previous != stage.destination
            || header.receipt != stage.publication.receipt
        {
            return Err(Error::ReconciliationRequired);
        }
        let mut parked = stage
            .destination
            .clone()
            .ok_or(Error::ReconciliationRequired)?;
        parked.name.clone_from(&stage.temporary.name);
        if !same_identity(&parked, &self.repository.entry(parked.occurrence_id).await?) {
            return Err(Error::ReconciliationRequired);
        }
        self.verify_generation_names(stage, Some(parked.clone()))
            .await?;
        Ok(parked)
    }

    async fn verify_generation_names(
        &self,
        stage: &StagedPublication,
        parked: Option<Entry>,
    ) -> Result<()> {
        let public = public_directory(stage)?;
        let receipt = stage
            .publication
            .receipt
            .as_ref()
            .ok_or(Error::ReconciliationRequired)?;
        let current = self.repository.entry(public.occurrence_id).await?;
        if receipt.operation_id != stage.publication.intent.operation_id
            || receipt.occurrence_id != public.occurrence_id
            || receipt.file_id != public.file_id
            || receipt.native_incarnation != public.native_incarnation
            || receipt.catalog_revision != current.revision
            || !same_identity(&public, &current)
        {
            return Err(Error::ReconciliationRequired);
        }
        let directory = self.directory(public.parent).await?;
        let temporary = stage.temporary.name.clone();
        native::blocking(move || {
            identity(directory.observe(&public.name)?, &public)?;
            let observed = directory.observe(&temporary)?;
            match parked {
                Some(parked) => identity(observed, &parked),
                None => absent(observed),
            }
        })
        .await
    }
}
