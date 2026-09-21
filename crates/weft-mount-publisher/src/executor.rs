use crate::{
    Error, Inspector, Result,
    gate::Gate,
    native::{self, Directory, Native, Observed},
    repository::Repository,
};
use weft_mount_catalog::{
    AbandonStaged, Entry, EntryKind, NamespaceObservation, OccurrenceId, PublicationCallback,
    PublicationChange, PublicationStagePhase, StagedPublication,
};

enum Call {
    Create {
        directory: Directory,
        name: String,
        kind: EntryKind,
        link_target: Option<String>,
    },
    Rename {
        source: Directory,
        name: String,
        destination: Directory,
        name_after: String,
        replace: bool,
    },
    Remove {
        directory: Directory,
        name: String,
        kind: EntryKind,
    },
}

impl Call {
    fn run(self) -> Result<()> {
        match self {
            Self::Create {
                directory,
                name,
                kind,
                link_target,
            } => directory.create(&name, kind, link_target.as_deref()),
            Self::Rename {
                source,
                name,
                destination,
                name_after,
                replace,
            } => source.rename(&name, &destination, &name_after, replace),
            Self::Remove {
                directory,
                name,
                kind,
            } => directory.remove(&name, kind),
        }
    }
}

pub(crate) struct Executor {
    pub repository: Repository,
    pub native: Native,
    pub gate: Gate,
}

impl Executor {
    async fn directory(&self, parent: OccurrenceId) -> Result<Directory> {
        let components = self.repository.path(parent).await?;
        let native = self.native.clone();
        native::blocking(move || native.directory(&components)).await
    }

    async fn syscall(
        &self,
        operation: &str,
        callback: PublicationCallback,
        call: Call,
    ) -> Result<()> {
        let ticket = self.gate.arm(operation, callback)?;
        // Neither Owner, SQL nor an admission mutex is held here. Keep the
        // blocking task owned until the actual filesystem call returns.
        let called = native::blocking(move || call.run()).await;
        self.gate.seal(&ticket)?;
        let callbacks = self.gate.drain(&ticket).await;
        Error::combine(called, callbacks)
    }

    /// Execute one bounded forward segment. Installing a Reproject returns
    /// Installed without retiring its old root: Publication must first drain
    /// the already-realized old subtree in actual postorder.
    pub(crate) async fn publish(&self, mut stage: StagedPublication) -> Result<StagedPublication> {
        let operation = stage.publication.intent.operation_id.clone();
        if stage.publication.superseded.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        if stage.phase == PublicationStagePhase::Applied {
            self.verify_applied(&stage).await?;
            return Ok(stage);
        }
        if matches!(
            stage.publication.intent.change,
            PublicationChange::Reproject { .. }
        ) {
            return self.reproject(stage).await;
        }
        if let PublicationChange::Put { desired, .. } = &stage.publication.intent.change
            && stage.source.as_ref().is_some_and(|entry| {
                entry.kind != desired.kind
                    || (entry.kind == EntryKind::CycleLink
                        && entry.link_target != desired.link_target)
            })
        {
            return Err(Error::ReconciliationRequired);
        }
        if stage.phase == PublicationStagePhase::Reserved {
            match stage
                .source
                .as_ref()
                .filter(|entry| entry.present && !content_replacement(&stage))
            {
                Some(source) => {
                    self.rename(&operation, source, &stage.temporary, None, false)
                        .await?
                }
                None => self.create(&operation, &stage.temporary).await?,
            }
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, PublicationStagePhase::Materialized)?;
            self.verify_entry(stage.temporary.clone())
                .await
                .inspect_err(|error| {
                    if matches!(error, Error::ReconciliationRequired) {
                        diagnose_verify(VerifyReason::MaterializedTemporary);
                    }
                })?;
        }
        if stage.phase == PublicationStagePhase::Materialized {
            match &stage.publication.intent.change {
                PublicationChange::Put { desired, .. } => {
                    // POSIX rename between two names of the same inode is a
                    // no-op. This strictly validated alias case needs unlink.
                    if stage.temporary.kind == EntryKind::File
                        && stage.destination.as_ref().is_some_and(|entry| {
                            entry.kind == EntryKind::File
                                && entry.file_id == stage.temporary.file_id
                                && entry.native_incarnation == stage.temporary.native_incarnation
                        })
                    {
                        self.verify_entry(stage.destination.clone().expect("checked destination"))
                            .await?;
                        self.remove(&operation, &stage.temporary, false).await?;
                    } else {
                        let mut final_entry = stage.temporary.clone();
                        final_entry.parent = desired.parent;
                        final_entry.name = desired.name.clone();
                        self.rename(
                            &operation,
                            &stage.temporary,
                            &final_entry,
                            stage.destination.clone(),
                            false,
                        )
                        .await?;
                    }
                }
                PublicationChange::Remove { .. } => {
                    self.remove(&operation, &stage.temporary, false).await?
                }
                PublicationChange::Reproject { .. } => unreachable!("handled above"),
            }
            stage = self.repository.staging(operation).await?;
        }
        require_phase(&stage, PublicationStagePhase::Applied)?;
        self.verify_applied(&stage).await?;
        Ok(stage)
    }

    async fn reproject(&self, mut stage: StagedPublication) -> Result<StagedPublication> {
        let operation = stage.publication.intent.operation_id.clone();
        if stage.phase == PublicationStagePhase::Installed {
            self.verify_installed(&stage).await?;
            let old = stage
                .old_temporary
                .as_ref()
                .ok_or(Error::ReconciliationRequired)?;
            self.remove(&operation, old, false).await?;
            stage = self.repository.staging(operation).await?;
            require_phase(&stage, PublicationStagePhase::Applied)?;
            self.verify_applied(&stage).await?;
            return Ok(stage);
        }
        if stage.phase == PublicationStagePhase::Reserved {
            self.create(&operation, &stage.temporary).await?;
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, PublicationStagePhase::Materialized)?;
            // This includes readlinkat: a returned DTO cannot update a symlink.
            self.verify_entry(stage.temporary.clone()).await?;
        }
        if stage.phase == PublicationStagePhase::Materialized
            && let Some(source) = stage.source.as_ref().filter(|entry| entry.present)
        {
            let old = stage
                .old_temporary
                .as_ref()
                .ok_or(Error::ReconciliationRequired)?;
            self.rename(&operation, source, old, None, false).await?;
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, PublicationStagePhase::Parked)?;
            self.verify_entry(
                stage
                    .old_temporary
                    .clone()
                    .ok_or(Error::ReconciliationRequired)?,
            )
            .await?;
        }
        if stage.phase == PublicationStagePhase::Parked
            || (stage.phase == PublicationStagePhase::Materialized
                && stage.source.as_ref().is_some_and(|entry| !entry.present))
        {
            let PublicationChange::Reproject { desired, .. } = &stage.publication.intent.change
            else {
                return Err(Error::ReconciliationRequired);
            };
            let mut final_entry = stage.temporary.clone();
            final_entry.parent = desired.parent;
            final_entry.name = desired.name.clone();
            self.rename(
                &operation,
                &stage.temporary,
                &final_entry,
                stage.destination.clone(),
                false,
            )
            .await?;
            stage = self.repository.staging(operation).await?;
        }
        match stage.phase {
            PublicationStagePhase::Installed => self.verify_installed(&stage).await?,
            PublicationStagePhase::Applied => self.verify_applied(&stage).await?,
            _ => return Err(Error::ReconciliationRequired),
        }
        Ok(stage)
    }

    async fn create(&self, operation: &str, entry: &Entry) -> Result<()> {
        let entry = entry.clone();
        let directory = self.directory(entry.parent).await?;
        let (callback, call) = native::blocking(move || {
            absent(directory.observe(&entry.name)?)?;
            Ok((
                PublicationCallback::Create {
                    parent: entry.parent,
                    name: entry.name.clone(),
                    kind: entry.kind,
                    link_target: entry.link_target.clone(),
                },
                Call::Create {
                    directory,
                    name: entry.name,
                    kind: entry.kind,
                    link_target: entry.link_target,
                },
            ))
        })
        .await?;
        self.syscall(operation, callback, call).await
    }

    async fn rename(
        &self,
        operation: &str,
        source: &Entry,
        destination: &Entry,
        replace: Option<Entry>,
        reverse: bool,
    ) -> Result<()> {
        let source = source.clone();
        let destination = destination.clone();
        let directory = self.directory(source.parent).await?;
        let target = self.directory(destination.parent).await?;
        let (callback, call) = native::blocking(move || {
            identity(directory.observe(&source.name)?, &source)?;
            let observed = target.observe(&destination.name)?;
            match &replace {
                Some(entry) => identity(observed, entry)?,
                None => absent(observed)?,
            }
            let callback = if reverse {
                PublicationCallback::RevertRename {
                    file_id: source.file_id,
                    native_incarnation: source.native_incarnation,
                    source_parent: source.parent,
                    source_name: source.name.clone(),
                    destination_parent: destination.parent,
                    destination_name: destination.name.clone(),
                    over_file_id: replace.as_ref().map(|entry| entry.file_id),
                    over_native_incarnation: replace.as_ref().map(|entry| entry.native_incarnation),
                }
            } else {
                PublicationCallback::Rename {
                    file_id: source.file_id,
                    native_incarnation: source.native_incarnation,
                    source_parent: source.parent,
                    source_name: source.name.clone(),
                    destination_parent: destination.parent,
                    destination_name: destination.name.clone(),
                    over_file_id: replace.as_ref().map(|entry| entry.file_id),
                    over_native_incarnation: replace.as_ref().map(|entry| entry.native_incarnation),
                }
            };
            Ok((
                callback,
                Call::Rename {
                    source: directory,
                    name: source.name,
                    destination: target,
                    name_after: destination.name,
                    replace: replace.is_some(),
                },
            ))
        })
        .await?;
        self.syscall(operation, callback, call).await
    }

    async fn remove(&self, operation: &str, entry: &Entry, reverse: bool) -> Result<()> {
        let entry = entry.clone();
        let directory = self.directory(entry.parent).await?;
        let (callback, call) = native::blocking(move || {
            identity(directory.observe(&entry.name)?, &entry)?;
            let callback = if reverse {
                PublicationCallback::RevertRemove {
                    file_id: entry.file_id,
                    native_incarnation: entry.native_incarnation,
                    parent: entry.parent,
                    name: entry.name.clone(),
                }
            } else {
                PublicationCallback::Remove {
                    file_id: entry.file_id,
                    native_incarnation: entry.native_incarnation,
                    parent: entry.parent,
                    name: entry.name.clone(),
                }
            };
            Ok((
                callback,
                Call::Remove {
                    directory,
                    name: entry.name,
                    kind: entry.kind,
                },
            ))
        })
        .await?;
        self.syscall(operation, callback, call).await
    }

    /// Called only after the preceding syscall and admitted callbacks joined.
    /// Installed is irreversible; its old tree must retire forward instead.
    pub(crate) async fn revert(&self, mut stage: StagedPublication) -> Result<StagedPublication> {
        let operation = stage.publication.intent.operation_id.clone();
        let reproject = matches!(
            stage.publication.intent.change,
            PublicationChange::Reproject { .. }
        );
        if stage.phase == PublicationStagePhase::Parked && reproject {
            let old = stage
                .old_temporary
                .as_ref()
                .ok_or(Error::ReconciliationRequired)?;
            let source = stage.source.as_ref().ok_or(Error::ReconciliationRequired)?;
            self.rename(&operation, old, source, None, true).await?;
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, PublicationStagePhase::Materialized)?;
        }
        require_phase(&stage, PublicationStagePhase::Materialized)?;
        if !reproject
            && !content_replacement(&stage)
            && let Some(source) = stage.source.as_ref().filter(|entry| entry.present)
        {
            self.rename(&operation, &stage.temporary, source, None, true)
                .await?;
        } else {
            self.remove(&operation, &stage.temporary, true).await?;
        }
        stage = self.repository.staging(operation).await?;
        require_phase(&stage, PublicationStagePhase::Reverted)?;
        if stage.publication.receipt.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        self.verify_unmaterialized(&stage).await?;
        Ok(stage)
    }

    /// Only the no-publication planner Inspect calls this. Neither sample owns
    /// a host gate during native observation, which may reenter GetAttributes.
    /// False requests bounded rediscovery; a stable mismatch remains an error.
    pub(crate) async fn inspect_file(&self, entry: Entry, inspector: &Inspector) -> Result<bool> {
        let before = inspector(entry.occurrence_id).await?;
        if before.entry.occurrence_id != entry.occurrence_id {
            return Err(Error::ReconciliationRequired);
        }
        if before.entry != entry {
            return Ok(false);
        }
        let file = entry.file.as_ref().ok_or(Error::ReconciliationRequired)?;
        if before.write_revision.is_none() && before.size != file.size {
            return Err(Error::ReconciliationRequired);
        }
        let directory = self.directory(entry.parent).await?;
        let name = entry.name.clone();
        let observed = native::blocking(move || directory.observe(&name)).await?;
        let after = inspector(entry.occurrence_id).await?;
        if after.entry.occurrence_id != entry.occurrence_id {
            return Err(Error::ReconciliationRequired);
        }
        if before != after {
            return Ok(false);
        }
        let observed = observed.ok_or(Error::ReconciliationRequired)?;
        identity(Some(observed.clone()), &entry)?;
        if before.size != observed.size || entry.link_target != observed.link_target {
            return Err(Error::ReconciliationRequired);
        }
        Ok(true)
    }

    pub(crate) async fn verify_entry(&self, entry: Entry) -> Result<()> {
        let directory = self.directory(entry.parent).await.inspect_err(|error| {
            if matches!(error, Error::ReconciliationRequired) {
                diagnose_verify(VerifyReason::ParentIdentity);
            }
        })?;
        native::blocking(move || {
            let observed = directory.observe(&entry.name).inspect_err(|error| {
                if matches!(error, Error::ReconciliationRequired) {
                    diagnose_verify(VerifyReason::NativeObservation);
                }
            })?;
            if !entry.present {
                // A later ordinary create can legitimately reuse this name,
                // but it cannot make the retired inode visible there again.
                return if observed.is_some_and(|observed| observed.file_id == entry.file_id) {
                    diagnose_verify(VerifyReason::RetiredIdentityVisible);
                    Err(Error::ReconciliationRequired)
                } else {
                    Ok(())
                };
            }
            let observed = observed.ok_or_else(|| {
                diagnose_verify(VerifyReason::ExpectedEntryMissing);
                Error::ReconciliationRequired
            })?;
            identity(Some(observed.clone()), &entry).inspect_err(|_| {
                diagnose_verify(if observed.file_id != entry.file_id {
                    VerifyReason::FileIdentity
                } else if observed.kind != entry.kind {
                    VerifyReason::Kind
                } else {
                    VerifyReason::LinkTarget
                });
            })?;
            if entry
                .file
                .as_ref()
                .is_some_and(|file| file.size != observed.size)
                || entry.link_target != observed.link_target
            {
                if let Some(file) = &entry.file
                    && file.size != observed.size
                {
                    diagnose_verify(VerifyReason::Size {
                        expected: file.size,
                        actual: observed.size,
                        file: entry.kind == EntryKind::File,
                    });
                } else {
                    diagnose_verify(VerifyReason::LinkTarget);
                }
                return Err(Error::ReconciliationRequired);
            }
            Ok(())
        })
        .await
    }

    async fn verify_absent(&self, entry: &Entry) -> Result<()> {
        let directory = self.directory(entry.parent).await?;
        let name = entry.name.clone();
        native::blocking(move || absent(directory.observe(&name)?)).await
    }

    pub(crate) async fn verify_unmaterialized(&self, stage: &StagedPublication) -> Result<()> {
        self.verify_absent(&stage.temporary).await?;
        if let Some(old) = &stage.old_temporary {
            self.verify_absent(old).await?;
        }
        if let Some(source) = &stage.source {
            // P15 can update content/revision concurrently. Revert restores
            // only the namespace, so check the current committed attributes.
            self.verify_entry(self.repository.entry(source.occurrence_id).await?)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn abandon(&self, stage: StagedPublication) -> Result<StagedPublication> {
        let PublicationChange::Put {
            expected: None,
            desired,
            ..
        } = &stage.publication.intent.change
        else {
            return Err(Error::ReconciliationRequired);
        };
        if stage.source.is_some()
            || !matches!(
                stage.phase,
                PublicationStagePhase::Reserved | PublicationStagePhase::Reverted
            )
        {
            return Err(Error::ReconciliationRequired);
        }
        let (session_id, step) = self.gate.quiescent()?;
        let temporary = stage.temporary.clone();
        let parent = desired.parent;
        let name = desired.name.clone();
        let temporary_directory = self.directory(temporary.parent).await?;
        let destination_directory = self.directory(parent).await?;
        let expected = stage.destination.clone();
        let (temporary, destination) = native::blocking(move || {
            absent(temporary_directory.observe(&temporary.name)?)?;
            let observed = destination_directory.observe(&name)?;
            match &expected {
                Some(entry) => identity(observed.clone(), entry)?,
                None => absent(observed.clone())?,
            }
            Ok((
                NamespaceObservation::Missing {
                    parent: temporary.parent,
                    name: temporary.name,
                },
                match observed {
                    None => NamespaceObservation::Missing { parent, name },
                    Some(entry) => NamespaceObservation::Present {
                        parent,
                        name,
                        file_id: entry.file_id,
                        kind: entry.kind,
                    },
                },
            ))
        })
        .await?;
        let operation = stage.publication.intent.operation_id.clone();
        self.repository
            .abandon(AbandonStaged {
                intent: stage.publication.intent,
                session_id,
                step,
                temporary,
                destination,
            })
            .await?;
        let abandoned = self.repository.staging(operation).await?;
        require_phase(&abandoned, PublicationStagePhase::Abandoned)?;
        if abandoned.publication.receipt.is_some() || abandoned.publication.abandonment.is_none() {
            return Err(Error::ReconciliationRequired);
        }
        Ok(abandoned)
    }

    pub(crate) async fn verify_installed(&self, stage: &StagedPublication) -> Result<()> {
        require_phase(stage, PublicationStagePhase::Installed)?;
        if stage.publication.receipt.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        self.verify_absent(&stage.temporary).await?;
        self.verify_entry(self.repository.entry(stage.temporary.occurrence_id).await?)
            .await?;
        self.verify_entry(
            stage
                .old_temporary
                .clone()
                .ok_or(Error::ReconciliationRequired)?,
        )
        .await
    }

    async fn verify_applied(&self, stage: &StagedPublication) -> Result<()> {
        self.verify_absent(&stage.temporary).await?;
        if let Some(old) = &stage.old_temporary {
            self.verify_absent(old).await?;
        }
        let receipt = stage
            .publication
            .receipt
            .as_ref()
            .ok_or(Error::ReconciliationRequired)?;
        self.verify_entry(self.repository.entry(receipt.occurrence_id).await?)
            .await
    }
}

// Temporary failure-only diagnostics. No paths, identifiers, content, new SQL,
// or fallible logging may replace the existing reconciliation error. Stat does
// not expose native incarnation; matching public FileId cannot prove it.
enum VerifyReason {
    ParentIdentity,
    NativeObservation,
    RetiredIdentityVisible,
    ExpectedEntryMissing,
    FileIdentity,
    Kind,
    LinkTarget,
    Size {
        expected: u64,
        actual: u64,
        file: bool,
    },
    MaterializedTemporary,
}

fn diagnose_verify(reason: VerifyReason) {
    use std::io::Write;

    let tag = match reason {
        VerifyReason::ParentIdentity => "parent_identity",
        VerifyReason::NativeObservation => "native_observation",
        VerifyReason::RetiredIdentityVisible => "retired_identity_visible",
        VerifyReason::ExpectedEntryMissing => "expected_entry_missing",
        VerifyReason::FileIdentity => "file_identity",
        VerifyReason::Kind => "kind",
        VerifyReason::LinkTarget => "link_target",
        VerifyReason::Size { .. } => "size",
        VerifyReason::MaterializedTemporary => "materialized_temporary",
    };
    let mut output = std::io::stderr().lock();
    let _ = if let VerifyReason::Size {
        expected,
        actual,
        file,
    } = reason
    {
        writeln!(
            output,
            "[p16.verify_entry] reason={tag} expected_size={expected} actual_size={actual} file={file} same_file=true same_incarnation=not_observable_from_stat"
        )
    } else {
        writeln!(output, "[p16.verify_entry] reason={tag}")
    };
}

// A remote content Put preserves its logical alias and FileId. Catalog reserves
// a distinct temporary occurrence with a shared new native incarnation; the old
// final name stays installed until the actual rename-over callback commits.
fn content_replacement(stage: &StagedPublication) -> bool {
    let PublicationChange::Put { desired, .. } = &stage.publication.intent.change else {
        return false;
    };
    stage.source.as_ref().is_some_and(|source| {
        source.present
            && source.kind == EntryKind::File
            && desired.kind == EntryKind::File
            && source.file != desired.file
            && source.file_id == stage.temporary.file_id
            && source.native_incarnation != stage.temporary.native_incarnation
    })
}

fn require_phase(stage: &StagedPublication, expected: PublicationStagePhase) -> Result<()> {
    if stage.phase == expected {
        Ok(())
    } else {
        Err(Error::ReconciliationRequired)
    }
}

fn identity(observed: Option<Observed>, entry: &Entry) -> Result<()> {
    match observed {
        Some(observed)
            if observed.file_id == entry.file_id
                && observed.kind == entry.kind
                && observed.link_target == entry.link_target =>
        {
            Ok(())
        }
        _ => Err(Error::ReconciliationRequired),
    }
}

fn absent(observed: Option<Observed>) -> Result<()> {
    if observed.is_some() {
        Err(Error::ReconciliationRequired)
    } else {
        Ok(())
    }
}
