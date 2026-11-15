use crate::{
    Error, Result,
    executor::{Executor, Forward, is_generation_switch},
    planner::{desired_at, put_change},
    repository::Repository,
    verification::Check,
};
use uuid::Uuid;
use weft_mount_catalog::{
    CatalogCursor, CatalogError, EntryKind, MAX_DEPTH, MAX_PAGE, OccurrenceId, PublicationChange,
    PublicationIntent, PublicationStagePhase, StagedPublication,
};

mod dependency;
use dependency::content_dependency;

struct Frame {
    stage: StagedPublication,
    after: OccurrenceId,
    recover: bool,
    reuse_reserved: bool,
}

enum Recovery {
    Ready(StagedPublication),
    Ancestor(StagedPublication),
    Dependency {
        stage: StagedPublication,
        recover: bool,
    },
    Scan(OccurrenceId),
    Resample,
}

pub(crate) enum TickResult {
    Continue,
    Published,
    Yield,
}

/// At most MAX_DEPTH stage snapshots and one child row. The parent reservation
/// is the durable barrier; no in-memory DFS cursor is required for crash safety.
pub(crate) struct Publication {
    frames: Vec<Frame>,
}

impl Publication {
    pub(crate) fn new(stage: StagedPublication) -> Self {
        Self {
            frames: vec![Frame {
                stage,
                after: OccurrenceId(0),
                recover: false,
                reuse_reserved: true,
            }],
        }
    }

    pub(crate) fn resume(stage: StagedPublication) -> Self {
        let mut publication = Self::new(stage);
        publication.frames[0].recover = true;
        publication
    }

    pub(crate) fn done(&self) -> bool {
        self.frames.is_empty()
    }

    fn schedule(&mut self, stage: StagedPublication, recover: bool) -> Result<()> {
        let operation = &stage.publication.intent.operation_id;
        if let Some(index) = self
            .frames
            .iter()
            .position(|frame| frame.stage.publication.intent.operation_id == *operation)
        {
            // Reuse an existing ancestor/child frame. A dependency reversal must
            // not duplicate a live operation or grow beyond the ancestry bound.
            self.frames.remove(index);
        } else if self.frames.len() == MAX_DEPTH {
            return Err(Error::Capacity);
        }
        self.frames.push(Frame {
            stage,
            after: OccurrenceId(0),
            recover,
            reuse_reserved: true,
        });
        Ok(())
    }

    fn recovered(&mut self, recovery: Recovery) -> Result<()> {
        match recovery {
            Recovery::Ready(stage) => {
                let frame = self
                    .frames
                    .last_mut()
                    .ok_or(Error::ReconciliationRequired)?;
                frame.stage = stage;
                frame.recover = false;
                frame.after = OccurrenceId(0);
                frame.reuse_reserved = true;
                Ok(())
            }
            Recovery::Ancestor(stage) => self.schedule(stage, true),
            Recovery::Dependency { stage, recover } => self.schedule(stage, recover),
            Recovery::Scan(after) => {
                self.frames
                    .last_mut()
                    .ok_or(Error::ReconciliationRequired)?
                    .after = after;
                Ok(())
            }
            Recovery::Resample => {
                self.frames
                    .last_mut()
                    .ok_or(Error::ReconciliationRequired)?
                    .after = OccurrenceId(0);
                Ok(())
            }
        }
    }

    /// Returns whether one actual publication completed. Each call handles one
    /// child discovery, recovery, or publication, so the runtime can yield after
    /// a bounded number of steps even for a large removed directory.
    pub(crate) async fn tick(&mut self, executor: &Executor) -> Result<TickResult> {
        let frame = self.frames.last().ok_or(Error::ReconciliationRequired)?;
        let operation = frame.stage.publication.intent.operation_id.clone();
        let stage = executor.repository.staging(operation.clone()).await?;
        if stage.phase == PublicationStagePhase::Abandoned {
            if stage.publication.receipt.is_some() || stage.publication.abandonment.is_none() {
                return Err(Error::ReconciliationRequired);
            }
            self.frames.pop();
            return Ok(TickResult::Continue);
        }
        if frame.recover {
            let recovered = recover(executor, stage, frame.after, frame.reuse_reserved).await?;
            let resample = matches!(recovered, Recovery::Resample);
            self.recovered(recovered)?;
            return Ok(if resample {
                TickResult::Yield
            } else {
                TickResult::Continue
            });
        }
        if let Some(parent) = retiring_directory(&stage)
            && let Some(child) = executor.repository.child_after(parent, frame.after).await?
        {
            let child_stage = match pending_for(&executor.repository, child.occurrence_id).await? {
                Some(pending) => (pending, true),
                None => {
                    let state = executor.repository.state().await?;
                    let prepared = executor
                        .repository
                        .prepare(PublicationIntent {
                            operation_id: Uuid::new_v4().to_string(),
                            mount_id: executor.repository.config.mount_id.clone(),
                            cursor: CatalogCursor {
                                epoch: state.epoch,
                                through: state.change_head,
                            },
                            change: PublicationChange::Remove {
                                expected: child.stamp(),
                            },
                        })
                        .await?;
                    (prepared, false)
                }
            };
            self.schedule(child_stage.0, child_stage.1)?;
            return Ok(TickResult::Continue);
        }
        match executor.publish(stage).await {
            Ok(Forward::Resample) => Ok(TickResult::Yield),
            Ok(Forward::Obsolete) => {
                let frame = self.frames.last_mut().expect("active publication frame");
                frame.recover = true;
                frame.reuse_reserved = false;
                frame.after = OccurrenceId(0);
                Ok(TickResult::Continue)
            }
            Ok(Forward::Advanced(completed)) => {
                if completed.phase != PublicationStagePhase::Applied {
                    let frame = self.frames.last_mut().expect("active publication frame");
                    frame.stage = *completed;
                    return Ok(TickResult::Continue);
                }
                let removed = completed.temporary.occurrence_id;
                self.frames.pop();
                if let Some(parent) = self.frames.last_mut() {
                    // Do not skip a child merely because an old pending Put
                    // completed. It still needs its actual postorder Remove.
                    if parent.recover {
                        // A content dependency may have changed canonical
                        // current. Re-read it rather than trusting its receipt.
                        parent.after = OccurrenceId(0);
                    } else if matches!(
                        completed.publication.intent.change,
                        PublicationChange::Remove { .. }
                    ) {
                        parent.after = removed;
                    }
                }
                Ok(TickResult::Published)
            }
            Err(error) => {
                self.frames
                    .last_mut()
                    .expect("active publication frame")
                    .recover = true;
                // Inspect durable phase after the joined syscall. An installed
                // object must never be reversed, even when its reply was lost.
                let cleanup = rollback_before_install(executor, &operation).await;
                Error::combine(Err(error), cleanup)
            }
        }
    }
}

fn retiring_directory(stage: &StagedPublication) -> Option<OccurrenceId> {
    match (&stage.publication.intent.change, stage.phase) {
        (PublicationChange::Remove { .. }, phase)
            if phase != PublicationStagePhase::Applied
                && stage.temporary.kind == EntryKind::Directory =>
        {
            Some(stage.temporary.occurrence_id)
        }
        (PublicationChange::Reproject { .. }, PublicationStagePhase::Installed) => stage
            .old_temporary
            .as_ref()
            .filter(|entry| entry.kind == EntryKind::Directory && entry.present)
            .map(|entry| entry.occurrence_id),
        _ => None,
    }
}

async fn rollback_before_install(executor: &Executor, operation: &str) -> Result<()> {
    let stage = executor.repository.staging(operation.to_owned()).await?;
    match stage.phase {
        PublicationStagePhase::Materialized if is_generation_switch(&stage) => {
            // First publication still needs to rename this actual temp. An
            // older refresh must remove it before reissuing without an over.
            executor.verify_entry(stage.temporary).await
        }
        PublicationStagePhase::Materialized | PublicationStagePhase::Parked => {
            let reverted = executor.revert(stage).await?;
            executor.verify_unmaterialized(&reverted).await.map(|_| ())
        }
        PublicationStagePhase::Installed => executor.verify_installed(&stage).await,
        PublicationStagePhase::Applied => executor.publish(stage).await.map(|_| ()),
        PublicationStagePhase::Reserved | PublicationStagePhase::Reverted => {
            executor.verify_unmaterialized(&stage).await.map(|_| ())
        }
        PublicationStagePhase::Abandoned => Ok(()),
    }
}

/// Pending admission is bounded by `weft-mount-catalog`. Pages are released as they are read;
/// this keeps restart/child reuse independent of operation UUID ordering.
async fn pending_for(
    repository: &Repository,
    occurrence: OccurrenceId,
) -> Result<Option<StagedPublication>> {
    let mut after = String::new();
    loop {
        let page = repository.pending(after.clone()).await?;
        let done = page.len() < MAX_PAGE as usize;
        for pending in page {
            after = pending.intent.operation_id.clone();
            let source = match &pending.intent.change {
                PublicationChange::Put { expected, .. } => expected.map(|e| e.occurrence_id),
                PublicationChange::Remove { expected }
                | PublicationChange::Reproject { expected, .. } => Some(expected.occurrence_id),
            };
            let stage = repository.staging(pending.intent.operation_id).await?;
            if source == Some(occurrence) || stage.temporary.occurrence_id == occurrence {
                return Ok(Some(stage));
            }
        }
        if done {
            return Ok(None);
        }
    }
}

async fn recover(
    executor: &Executor,
    mut stage: StagedPublication,
    after: OccurrenceId,
    reuse_reserved: bool,
) -> Result<Recovery> {
    if is_generation_switch(&stage) {
        // Generation headers own their desired state. The executor checks the
        // physical stage before proceeding, including Installed park cleanup.
        return Ok(Recovery::Ready(stage));
    }
    if stage.phase == PublicationStagePhase::Applied {
        // Receipt may be durable even when its reply was lost. No syscall or
        // business mutation is repeated; publish verifies the real namespace.
        return match executor.publish(stage).await? {
            Forward::Advanced(stage) => Ok(Recovery::Ready(*stage)),
            Forward::Resample => Ok(Recovery::Resample),
            Forward::Obsolete => Err(Error::ReconciliationRequired),
        };
    }
    if stage.phase == PublicationStagePhase::Installed {
        executor.verify_installed(&stage).await?;
        return Ok(Recovery::Ready(stage));
    }
    if matches!(
        stage.phase,
        PublicationStagePhase::Materialized | PublicationStagePhase::Parked
    ) {
        stage = executor.revert(stage).await?;
    }
    if executor.verify_unmaterialized(&stage).await? == Check::Resample {
        return Ok(Recovery::Resample);
    }
    if let PublicationChange::Put {
        expected: None,
        desired,
        ..
    } = &stage.publication.intent.change
        && stage.source.is_none()
        && desired_at(
            &executor.repository,
            desired.parent,
            desired.entry_id.clone(),
        )
        .await?
        .is_none()
    {
        // There was no installed subject to remove. This stores an explicit
        // NotApplied identity after real namespace absence and owned drain.
        return executor.abandon(stage).await.map(Recovery::Ready);
    }
    let reusable = if stage.phase == PublicationStagePhase::Reserved {
        match executor.preflight(&stage).await? {
            Check::Resample => return Ok(Recovery::Resample),
            Check::Ready => reuse_reserved,
            Check::Obsolete => false,
        }
    } else {
        false
    };
    successor_after_reconcile(&executor.repository, stage, after, reusable).await
}

/// Call only after the owned step drained and its actual namespace was checked
/// or reversed. This selects a dependency; it never waives a catalog barrier.
async fn successor_after_reconcile(
    repository: &Repository,
    stage: StagedPublication,
    after: OccurrenceId,
    reusable: bool,
) -> Result<Recovery> {
    let original = stage.publication.intent.clone();
    if matches!(original.change, PublicationChange::Remove { .. }) {
        let source = stage.source.as_ref().ok_or(Error::ReconciliationRequired)?;
        let current = repository.entry(source.occurrence_id).await?;
        let graph = repository.state().await?;
        let candidate = PublicationIntent {
            operation_id: Uuid::new_v4().to_string(),
            mount_id: original.mount_id.clone(),
            cursor: CatalogCursor {
                epoch: graph.epoch,
                through: graph.change_head,
            },
            change: PublicationChange::Remove {
                expected: current.stamp(),
            },
        };
        // A retiring descendant can still have a live `weft-storage` edge. Let catalog's
        // ancestor barrier check validate Remove before considering a new Put.
        match repository.supersede(original.clone(), candidate).await {
            Ok(next) => return Ok(Recovery::Ready(next)),
            Err(Error::Catalog(CatalogError::Conflict)) => {}
            Err(error) => return Err(error),
        }
        if let Some(ancestor) = restored_ancestor(repository, current.parent).await? {
            // A Put below that still-active Remove would correctly conflict.
            // Reconcile/supersede the ancestor first, keeping this child pending.
            return Ok(Recovery::Ancestor(ancestor));
        }
    }
    if let Some(dependency) = content_dependency(repository, &stage, after).await? {
        return Ok(dependency);
    }
    let replacement = replacement(repository, &stage).await?;
    if reusable
        && stage.phase == PublicationStagePhase::Reserved
        && original.change == replacement.change
    {
        // A never-issued unchanged reservation can be used directly; reopening
        // it does not consume another permanent identity or supersede budget.
        return Ok(Recovery::Ready(stage));
    }
    // Revert and every previous syscall/callback have joined before this SQL.
    repository
        .supersede(original, replacement)
        .await
        .map(Recovery::Ready)
}

/// At most MAX_DEPTH identities plus one pending page and one selected stage.
/// The outermost visible Remove is recovered first, including after reopen when
/// a child's operation UUID sorts before its parent's. Installed Reproject is
/// never selected: its retirement proof remains valid and forward-only.
async fn restored_ancestor(
    repository: &Repository,
    parent: OccurrenceId,
) -> Result<Option<StagedPublication>> {
    let ancestors = repository.ancestor_occurrences(parent).await?;
    let mut after = String::new();
    let mut selected: Option<(usize, String)> = None;
    loop {
        let page = repository.pending(after.clone()).await?;
        let done = page.len() < MAX_PAGE as usize;
        for pending in page {
            after = pending.intent.operation_id.clone();
            let PublicationChange::Remove { expected } = pending.intent.change else {
                continue;
            };
            let Some(index) = ancestors
                .iter()
                .position(|id| *id == expected.occurrence_id)
            else {
                continue;
            };
            if selected.as_ref().is_some_and(|(rank, _)| *rank >= index) {
                continue;
            }
            let entry = repository.entry(expected.occurrence_id).await?;
            let edge = entry.entry_id.ok_or(Error::ReconciliationRequired)?;
            if desired_at(repository, entry.parent, edge).await?.is_some() {
                selected = Some((index, pending.intent.operation_id));
            }
        }
        if done {
            break;
        }
    }
    match selected {
        Some((_, operation)) => repository.staging(operation).await.map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn replacement(
    repository: &Repository,
    stage: &StagedPublication,
) -> Result<PublicationIntent> {
    let source = match &stage.source {
        Some(source) => Some(repository.entry(source.occurrence_id).await?),
        None => None,
    };
    let (parent, edge) = match &stage.publication.intent.change {
        PublicationChange::Put { desired, .. } | PublicationChange::Reproject { desired, .. } => {
            (desired.parent, desired.entry_id.clone())
        }
        PublicationChange::Remove { .. } => {
            let source = source.as_ref().ok_or(Error::ReconciliationRequired)?;
            (
                source.parent,
                source
                    .entry_id
                    .clone()
                    .ok_or(Error::ReconciliationRequired)?,
            )
        }
    };
    let change = match desired_at(repository, parent, edge).await? {
        Some(desired) => {
            let destination = repository
                .named(desired.parent, desired.name.clone())
                .await?;
            let replace = destination
                .filter(|destination| {
                    source
                        .as_ref()
                        .is_none_or(|entry| entry.occurrence_id != destination.occurrence_id)
                })
                .map(|entry| entry.stamp());
            put_change(source.as_ref(), desired, replace)
        }
        None => PublicationChange::Remove {
            expected: source
                .as_ref()
                .ok_or(Error::ReconciliationRequired)?
                .stamp(),
        },
    };
    let state = repository.state().await?;
    Ok(PublicationIntent {
        operation_id: Uuid::new_v4().to_string(),
        mount_id: repository.config.mount_id.clone(),
        cursor: CatalogCursor {
            epoch: state.epoch,
            through: state.change_head,
        },
        change,
    })
}

#[cfg(test)]
#[path = "publication_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "recovery_content_tests.rs"]
mod recovery_content_tests;
