use crate::{
    Error, Inspector, LiveChangeOutcome, Result,
    gate::{Disposition, Gate, rejected},
    native::{self, Component, Directory, Native, Observed},
    repository::Repository,
    verification::{Check, ordinary_file_put, same_identity},
};
use weft_mount_catalog::{
    AbandonStaged, Entry, EntryKind, LiveChange, LiveChangeKind, NamespaceObservation,
    OccurrenceId, PublicationCallback, PublicationChange, PublicationStagePhase, StagedPublication,
    TemporarySlot, temporary_name,
};

mod generation;
pub(crate) use generation::is_generation_switch;

#[derive(Clone)]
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
    fn observe(&self) -> Result<Vec<Option<Observed>>> {
        match self {
            Self::Create {
                directory, name, ..
            }
            | Self::Remove {
                directory, name, ..
            } => Ok(vec![directory.observe(name)?]),
            Self::Rename {
                source,
                name,
                destination,
                name_after,
                ..
            } => Ok(vec![
                source.observe(name)?,
                destination.observe(name_after)?,
            ]),
        }
    }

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
    pub inspector: Option<Inspector>,
}

pub(crate) enum Forward {
    Advanced(Box<StagedPublication>),
    Resample,
    Obsolete,
}

impl Executor {
    pub(crate) async fn apply_live_change(
        &self,
        operation: &str,
        change: LiveChange,
    ) -> Result<LiveChangeOutcome> {
        let native = self.native.clone();
        let components = change
            .ancestors
            .into_iter()
            .map(|(name, file_id)| Component { name, file_id })
            .collect::<Vec<_>>();
        let directory = native::blocking(move || native.directory(&components)).await?;
        let temp = temporary_name(operation, TemporarySlot::Single)?;
        let entry = change.member.entry;
        if change.kind == LiveChangeKind::Removal {
            let directory = directory.clone();
            let entry = entry.clone();
            let absent = native::blocking(move || {
                let observed = directory.observe(&entry.name)?;
                if observed.is_none() {
                    return Ok(true);
                }
                identity(observed, &entry)?;
                Ok(false)
            })
            .await?;
            if absent {
                return Ok(LiveChangeOutcome::AlreadyAbsent);
            }
        }
        let (source, destination) = match change.kind {
            LiveChangeKind::Addition => {
                self.syscall(
                    operation,
                    PublicationCallback::Create {
                        parent: entry.parent,
                        name: temp.clone(),
                        kind: entry.kind,
                        link_target: entry.link_target.clone(),
                    },
                    Call::Create {
                        directory: directory.clone(),
                        name: temp.clone(),
                        kind: entry.kind,
                        link_target: entry.link_target.clone(),
                    },
                )
                .await?
                .applied()?;
                (temp.clone(), entry.name.clone())
            }
            LiveChangeKind::Removal => (entry.name.clone(), temp.clone()),
        };
        self.syscall(
            operation,
            PublicationCallback::Rename {
                file_id: entry.file_id,
                native_incarnation: entry.native_incarnation,
                source_parent: entry.parent,
                source_name: source.clone(),
                destination_parent: entry.parent,
                destination_name: destination.clone(),
                over_file_id: None,
                over_native_incarnation: None,
            },
            Call::Rename {
                source: directory.clone(),
                name: source,
                destination: directory.clone(),
                name_after: destination,
                replace: false,
            },
        )
        .await?
        .applied()?;
        if change.kind == LiveChangeKind::Removal {
            self.syscall(
                operation,
                PublicationCallback::Remove {
                    file_id: entry.file_id,
                    native_incarnation: entry.native_incarnation,
                    parent: entry.parent,
                    name: temp.clone(),
                },
                Call::Remove {
                    directory: directory.clone(),
                    name: temp.clone(),
                    kind: entry.kind,
                },
            )
            .await?
            .applied()?;
        }
        native::blocking(move || {
            absent(directory.observe(&temp)?)?;
            match change.kind {
                LiveChangeKind::Addition => identity(directory.observe(&entry.name)?, &entry)?,
                LiveChangeKind::Removal => absent(directory.observe(&entry.name)?)?,
            }
            Ok(LiveChangeOutcome::Applied)
        })
        .await
    }

    pub(crate) async fn directory(&self, parent: OccurrenceId) -> Result<Directory> {
        let components = self.repository.path(parent).await?;
        let native = self.native.clone();
        native::blocking(move || native.directory(&components)).await
    }

    async fn syscall(
        &self,
        operation: &str,
        callback: PublicationCallback,
        call: Call,
    ) -> Result<Disposition> {
        // Keep the exact same parent descriptors until after all replies drain.
        // Only content size may change while checking a rejected namespace op.
        let observation = call.clone();
        let (observation, before) = native::blocking(move || {
            let before = observation.observe()?;
            Ok((observation, before))
        })
        .await?;
        let generation = if matches!(callback, PublicationCallback::Rename { .. }) {
            let op = operation.to_owned();
            self.repository
                .catalog(move |catalog, mount| {
                    use futures::FutureExt;
                    async move {
                        match catalog.generation_publication(&mount, &op).await {
                            Ok(_) => Ok(true),
                            Err(weft_mount_catalog::CatalogError::NotFound) => Ok(false),
                            Err(error) => Err(error),
                        }
                    }
                    .boxed()
                })
                .await?
        } else {
            false
        };
        let ticket = self.gate.arm(operation, callback.clone())?;
        if generation {
            use futures::FutureExt;
            let op = operation.to_owned();
            let issued = weft_mount_catalog::GenerationStep {
                session_id: ticket.session_id.clone(),
                step: ticket.step,
                callback,
            };
            if let Err(error) = self
                .repository
                .catalog(move |catalog, mount| {
                    async move { catalog.generation_issued(&mount, &op, &issued).await }.boxed()
                })
                .await
            {
                self.gate.seal(&ticket)?;
                // No syscall was issued; still release the armed step.
                let drained = self.gate.drain(&ticket).await.map(|_| ());
                return Error::combine(Err(error), drained);
            }
        }
        // Neither Owner, SQL nor an admission mutex is held here. Keep the
        // blocking task owned until the actual filesystem call returns.
        let (called, timing) = if generation {
            match native::blocking(move || {
                let started = generation_time()?;
                let result = call.run();
                let returned = generation_time()?;
                Ok((result, started, returned))
            })
            .await
            {
                Ok((result, started, returned)) => (result, Some((started, returned))),
                Err(error) => (Err(error), None),
            }
        } else {
            (native::blocking(move || call.run()).await, None)
        };
        self.gate.seal(&ticket)?;
        let callbacks = self.gate.drain(&ticket).await;
        let drained = if generation {
            Some(generation_time()?)
        } else {
            None
        };
        let disposition = joined_step(called, callbacks)?;
        if let Some((started, returned)) = timing {
            use futures::FutureExt;
            let op = operation.to_owned();
            let execution = weft_mount_catalog::GenerationExecution {
                session_id: ticket.session_id.clone(),
                step: ticket.step,
                syscall_started_ns: started,
                syscall_returned_ns: returned,
                callbacks_drained_ns: drained.ok_or(Error::ReconciliationRequired)?,
            };
            self.repository
                .catalog(move |catalog, mount| {
                    async move { catalog.generation_executed(&mount, &op, &execution).await }
                        .boxed()
                })
                .await?;
        }
        if let Disposition::Rejected(reason) = disposition {
            let unchanged = native::blocking(move || {
                let after = observation.observe()?;
                if same_namespace(&before, &after) {
                    Ok(())
                } else {
                    Err(Error::ReconciliationRequired)
                }
            })
            .await;
            if let Err(error) = unchanged {
                return Error::combine(Err(rejected(reason)), Err(error));
            }
        }
        Ok(disposition)
    }

    /// Execute one bounded forward segment. Installing a Reproject returns
    /// Installed without retiring its old root: Publication must first drain
    /// the already-realized old subtree in actual postorder.
    pub(crate) async fn publish(&self, mut stage: StagedPublication) -> Result<Forward> {
        let operation = stage.publication.intent.operation_id.clone();
        if stage.publication.superseded.is_some() {
            return Err(Error::ReconciliationRequired);
        }
        if is_generation_switch(&stage) {
            return self
                .publish_generation_stage(stage)
                .await
                .map(|stage| Forward::Advanced(Box::new(stage)));
        }
        if stage.phase == PublicationStagePhase::Applied {
            return Ok(match self.verify_applied(&stage).await? {
                Check::Resample => Forward::Resample,
                Check::Ready | Check::Obsolete => Forward::Advanced(Box::new(stage)),
            });
        }
        if stage.old_temporary.is_some()
            || matches!(
                stage.publication.intent.change,
                PublicationChange::Reproject { .. }
            )
        {
            return self
                .reproject(stage)
                .await
                .map(|stage| Forward::Advanced(Box::new(stage)));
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
            match self.preflight(&stage).await? {
                Check::Resample => return Ok(Forward::Resample),
                Check::Obsolete => return Ok(Forward::Obsolete),
                Check::Ready => {}
            }
            let disposition = match stage
                .source
                .as_ref()
                .filter(|entry| entry.present && !content_replacement(&stage))
            {
                Some(source) => {
                    self.rename(&operation, source, &stage.temporary, None, false)
                        .await?
                }
                None => self.create(&operation, &stage.temporary).await?,
            };
            if self.not_installed(&stage, disposition).await? {
                return Ok(Forward::Obsolete);
            }
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, PublicationStagePhase::Materialized)?;
            if !ordinary_file_put(&stage) {
                self.verify_entry(stage.temporary.clone()).await?;
            }
        }
        if stage.phase == PublicationStagePhase::Materialized {
            // The preceding Create/Rename has joined its actual native reply.
            // Directly resumed Materialized stages pass the same pre-arm check.
            match self.preflight(&stage).await? {
                Check::Resample => return Ok(Forward::Resample),
                Check::Obsolete => return Ok(Forward::Obsolete),
                Check::Ready => {}
            }
            let disposition = match &stage.publication.intent.change {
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
                        if !ordinary_file_put(&stage) {
                            self.verify_entry(
                                stage.destination.clone().expect("checked destination"),
                            )
                            .await?;
                        }
                        self.remove(&operation, &stage.temporary, false).await?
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
                        .await?
                    }
                }
                PublicationChange::Remove { .. } => {
                    self.remove(&operation, &stage.temporary, false).await?
                }
                PublicationChange::Reproject { .. } => unreachable!("handled above"),
            };
            if self.not_installed(&stage, disposition).await? {
                return Ok(Forward::Obsolete);
            }
            stage = self.repository.staging(operation).await?;
        }
        require_phase(&stage, PublicationStagePhase::Applied)?;
        Ok(match self.verify_applied(&stage).await? {
            Check::Resample => Forward::Resample,
            Check::Ready | Check::Obsolete => Forward::Advanced(Box::new(stage)),
        })
    }

    async fn reproject(&self, mut stage: StagedPublication) -> Result<StagedPublication> {
        let operation = stage.publication.intent.operation_id.clone();
        if stage.phase == PublicationStagePhase::Installed {
            self.verify_installed(&stage).await?;
            let old = stage
                .old_temporary
                .as_ref()
                .ok_or(Error::ReconciliationRequired)?;
            self.remove(&operation, old, false).await?.applied()?;
            stage = self.repository.staging(operation).await?;
            require_phase(&stage, PublicationStagePhase::Applied)?;
            self.verify_applied(&stage).await?;
            return Ok(stage);
        }
        if stage.phase == PublicationStagePhase::Reserved {
            self.create(&operation, &stage.temporary).await?.applied()?;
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
            self.rename(&operation, source, old, None, false)
                .await?
                .applied()?;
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
            let desired = match &stage.publication.intent.change {
                PublicationChange::Put { desired, .. }
                | PublicationChange::Reproject { desired, .. } => desired,
                PublicationChange::Remove { .. } => return Err(Error::ReconciliationRequired),
            };
            let mut final_entry = stage.temporary.clone();
            final_entry.parent = desired.parent;
            final_entry.name = desired.name.clone();
            if stage.temporary.kind == EntryKind::File
                && stage.destination.as_ref().is_some_and(|entry| {
                    entry.kind == EntryKind::File
                        && entry.file_id == stage.temporary.file_id
                        && entry.native_incarnation == stage.temporary.native_incarnation
                })
            {
                self.verify_entry(stage.destination.clone().expect("checked destination"))
                    .await?;
                self.remove(&operation, &stage.temporary, false)
                    .await?
                    .applied()?;
            } else {
                self.rename(
                    &operation,
                    &stage.temporary,
                    &final_entry,
                    stage.destination.clone(),
                    false,
                )
                .await?
                .applied()?;
            }
            stage = self.repository.staging(operation).await?;
        }
        match stage.phase {
            PublicationStagePhase::Installed => self.verify_installed(&stage).await?,
            PublicationStagePhase::Applied => {
                self.verify_applied(&stage).await?;
            }
            _ => return Err(Error::ReconciliationRequired),
        }
        Ok(stage)
    }

    async fn create(&self, operation: &str, entry: &Entry) -> Result<Disposition> {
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
    ) -> Result<Disposition> {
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

    async fn remove(&self, operation: &str, entry: &Entry, reverse: bool) -> Result<Disposition> {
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
        let reproject = stage.old_temporary.is_some()
            || matches!(
                stage.publication.intent.change,
                PublicationChange::Reproject { .. }
            );
        if stage.phase == PublicationStagePhase::Parked && reproject {
            let old = stage
                .old_temporary
                .as_ref()
                .ok_or(Error::ReconciliationRequired)?;
            let source = stage.source.as_ref().ok_or(Error::ReconciliationRequired)?;
            self.rename(&operation, old, source, None, true)
                .await?
                .applied()?;
            stage = self.repository.staging(operation.clone()).await?;
            require_phase(&stage, PublicationStagePhase::Materialized)?;
        }
        require_phase(&stage, PublicationStagePhase::Materialized)?;
        if !reproject
            && !content_replacement(&stage)
            && let Some(source) = stage.source.as_ref().filter(|entry| entry.present)
        {
            self.rename(&operation, &stage.temporary, source, None, true)
                .await?
                .applied()?;
        } else {
            self.remove(&operation, &stage.temporary, true)
                .await?
                .applied()?;
        }
        stage = self.repository.staging(operation).await?;
        require_phase(&stage, PublicationStagePhase::Reverted)?;
        if stage.publication.receipt.is_some() {
            return Err(Error::ReconciliationRequired);
        }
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

    /// Discovery has issued no intent. A normal native namespace mutation may
    /// retire the planner's sample before or during stat; rediscover that row.
    /// Publication verification below still requires its exact durable identity.
    pub(crate) async fn inspect_namespace(&self, entry: Entry) -> Result<bool> {
        if self.repository.entry(entry.occurrence_id).await? != entry {
            return Ok(false);
        }
        let checked = self.verify_entry(entry.clone()).await;
        match &checked {
            Ok(()) | Err(Error::ReconciliationRequired) => {}
            // A changed sample cannot acknowledge an unrelated I/O/SQL failure.
            Err(_) => return checked.map(|()| true),
        }
        if self.repository.entry(entry.occurrence_id).await? != entry {
            return Ok(false);
        }
        checked.map(|()| true)
    }

    pub(crate) async fn verify_entry(&self, entry: Entry) -> Result<()> {
        let directory = self.directory(entry.parent).await?;
        native::blocking(move || {
            let observed = directory.observe(&entry.name)?;
            if !entry.present {
                // A later ordinary create can legitimately reuse this name,
                // but it cannot make the retired inode visible there again.
                return if observed.is_some_and(|observed| observed.file_id == entry.file_id) {
                    Err(Error::ReconciliationRequired)
                } else {
                    Ok(())
                };
            }
            let observed = observed.ok_or(Error::ReconciliationRequired)?;
            identity(Some(observed.clone()), &entry)?;
            if entry
                .file
                .as_ref()
                .is_some_and(|file| file.size != observed.size)
                || entry.link_target != observed.link_target
            {
                return Err(Error::ReconciliationRequired);
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn verify_absent(&self, entry: &Entry) -> Result<()> {
        let directory = self.directory(entry.parent).await?;
        let name = entry.name.clone();
        native::blocking(move || absent(directory.observe(&name)?)).await
    }

    pub(crate) async fn verify_unmaterialized(&self, stage: &StagedPublication) -> Result<Check> {
        self.verify_absent(&stage.temporary).await?;
        if let Some(old) = &stage.old_temporary {
            self.verify_absent(old).await?;
        }
        if let Some(source) = &stage.source {
            let current = self.repository.entry(source.occurrence_id).await?;
            if !same_identity(source, &current) {
                return Err(Error::ReconciliationRequired);
            }
            return self.check_entry(&current).await;
        }
        Ok(Check::Ready)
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
        if is_generation_switch(stage) {
            return self.verify_parked_generation(stage).await.map(|_| ());
        }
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

    async fn verify_applied(&self, stage: &StagedPublication) -> Result<Check> {
        self.verify_absent(&stage.temporary).await?;
        if let Some(old) = &stage.old_temporary {
            self.verify_absent(old).await?;
        }
        let receipt = stage
            .publication
            .receipt
            .as_ref()
            .ok_or(Error::ReconciliationRequired)?;
        let current = self.repository.entry(receipt.occurrence_id).await?;
        if current.file_id != receipt.file_id
            || current.native_incarnation != receipt.native_incarnation
        {
            return Err(Error::ReconciliationRequired);
        }
        self.check_entry(&current).await
    }
}

// A remote content Put preserves its logical alias and FileId. Catalog reserves
// a distinct temporary occurrence with a shared new native incarnation; the old
// final name stays installed until the actual rename-over callback commits.
pub(crate) fn content_replacement(stage: &StagedPublication) -> bool {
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

pub(crate) fn identity(observed: Option<Observed>, entry: &Entry) -> Result<()> {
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

fn same_namespace(before: &[Option<Observed>], after: &[Option<Observed>]) -> bool {
    before.len() == after.len()
        && before
            .iter()
            .zip(after)
            .all(|(before, after)| match (before, after) {
                (None, None) => true,
                (Some(before), Some(after)) => {
                    before.file_id == after.file_id
                        && before.kind == after.kind
                        && before.link_target == after.link_target
                }
                _ => false,
            })
}

/// EAGAIN is necessary, never sufficient: the caller must still prove the
/// durable pre-phase and the unchanged descriptor namespace before recovery.
fn joined_step(called: Result<()>, callbacks: Result<Disposition>) -> Result<Disposition> {
    match (called, callbacks) {
        (Ok(()), Ok(Disposition::Applied)) => Ok(Disposition::Applied),
        (Err(Error::Io(error)), Ok(Disposition::Rejected(reason)))
            if error.raw_os_error() == Some(rustix::io::Errno::AGAIN.raw_os_error()) =>
        {
            Ok(Disposition::Rejected(reason))
        }
        (called, Ok(Disposition::Rejected(reason))) => {
            Error::combine(called, Err(rejected(reason))).map(|()| Disposition::Applied)
        }
        (called, callbacks) => {
            Error::combine(called, callbacks.map(|_| ())).map(|()| Disposition::Applied)
        }
    }
}

#[cfg(test)]
#[path = "executor_tests.rs"]
mod tests;

fn generation_time() -> Result<u64> {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Invalid("publication clock"))?
            .as_nanos(),
    )
    .map_err(|_| Error::Invalid("publication clock overflow"))
}
