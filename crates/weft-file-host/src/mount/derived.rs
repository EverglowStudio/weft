//! Materialized generations use the existing native publication queue.
pub(super) mod observation;

use super::{Inner, MountHost};
use crate::{Error, Result};
use futures::FutureExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio_util::sync::CancellationToken;
use weft_mount_catalog::{
    CatalogCursor, CatalogError, DerivedBinding, DerivedGeneration, DerivedInputVersion,
    DerivedMount, DerivedPhase, DerivedPlanIdentity, DerivedRefresh, DerivedReuse, EntryStamp,
    GenerationPublication, GenerationPublicationPhase, GenerationRootRef, GenerationSwitch,
    MAX_DERIVED_GENERATIONS,
};

/// Verified copy-on-write reuse sets for a cross-digest rule switch bound to
/// one exact previous `Current` generation binding and one exact target input
/// version. If either the live `Current` binding or input advances before
/// preparation begins, `prepare_derived_rule_switch` rejects with
/// `StaleDirectory` so the caller recomputes reuse sets against the new state.
#[derive(Clone, Debug)]
pub struct DerivedRuleSwitchReuse {
    pub expected_previous: DerivedBinding,
    pub expected_input: DerivedInputVersion,
    pub dirty_directories: BTreeSet<Vec<u8>>,
    pub dirty_subtrees: BTreeSet<Vec<u8>>,
}

enum Compilation {
    Ready(Box<GenerationRootRef>),
    Unchanged,
    NoSlot,
}

pub(super) enum DerivedRefreshStep {
    Idle,
    More,
    BoundaryFailed { error: Error, more: bool },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RefreshLane {
    Foreground,
    Background,
    Manual,
}

pub(super) struct RefreshRound {
    lane: RefreshLane,
    waiting: BTreeSet<String>,
    last: Option<String>,
    #[cfg(test)]
    after_scan: Option<(
        tokio::sync::oneshot::Sender<bool>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
}

impl RefreshLane {
    pub(super) fn round(self) -> RefreshRound {
        RefreshRound {
            lane: self,
            waiting: BTreeSet::new(),
            last: None,
            #[cfg(test)]
            after_scan: None,
        }
    }
}

impl RefreshRound {
    #[cfg(test)]
    async fn scanned(&mut self, has_work: bool) {
        if let Some((reached, resume)) = self.after_scan.take() {
            reached.send(has_work).unwrap();
            resume.await.unwrap();
        }
    }

    // A sync can dirty the leader during publication or while the lane waits
    // for a slot. Keep only boundary IDs across those waits. The remaining
    // siblings get their turns before the leader can win on shortest lag again.
    fn order(&mut self, rows: &mut [&DerivedGeneration]) {
        if rows.is_empty() {
            return;
        }
        if self.lane != RefreshLane::Manual
            && !rows
                .iter()
                .any(|row| self.waiting.contains(&row.boundary_id))
        {
            self.waiting = rows.iter().map(|row| row.boundary_id.clone()).collect();
        }
        let key = |row: &DerivedGeneration| {
            (
                !self.waiting.contains(&row.boundary_id),
                self.last.as_ref() == Some(&row.boundary_id),
                derived_refresh_lag(row),
            )
        };
        rows.sort_by(|a, b| {
            key(a)
                .cmp(&key(b))
                .then_with(|| a.boundary_id.cmp(&b.boundary_id))
        });
    }

    // Another lane can take the last slot before we reserve the boundary
    // or while we plan it. Preserve this turn across the slot wakeup.
    fn defer_for_slot(&mut self) {
        if let Some(id) = self.last.take() {
            self.waiting.insert(id);
        }
    }
}

fn boundary_is_dirty(row: &DerivedGeneration) -> bool {
    row.dirty.epoch != row.binding.input.version.epoch
        || row.dirty.through != row.binding.input.version.change_head
}

fn derived_refresh_lag(row: &DerivedGeneration) -> u64 {
    if row.dirty.epoch == row.binding.input.version.epoch {
        row.dirty
            .through
            .checked_sub(row.binding.input.version.change_head)
            .unwrap_or(u64::MAX)
    } else {
        u64::MAX
    }
}

// A failure belongs to one attempt, even if a manual retry blocks the same
// cursor again. A scan can retire only the exact entries it started with.
pub(super) type BlockedInputs = BTreeMap<String, Arc<CatalogCursor>>;

fn prune_blocked(blocked: &mut BlockedInputs, before: &BlockedInputs, rows: &[DerivedGeneration]) {
    blocked.retain(|boundary_id, cursor| {
        if !before
            .get(boundary_id)
            .is_some_and(|prior| Arc::ptr_eq(prior, cursor))
        {
            return true;
        }
        rows.iter().any(|row| {
            row.phase == DerivedPhase::Current
                && row.boundary_id == *boundary_id
                // Another lane may have scanned before a retry took a newer pin.
                && row.dirty.epoch == cursor.epoch
                && row.dirty.through <= cursor.through
                && boundary_is_dirty(row)
        })
    });
}

fn boundary_needs_work(
    rows: &[DerivedGeneration],
    current: &DerivedGeneration,
    blocked: &BlockedInputs,
) -> bool {
    let candidate = publication_candidate(rows, current);
    // A failed cleanup can leave a preparation at the blocked head.
    if candidate.is_some_and(|row| row.phase == DerivedPhase::Preparing) {
        return true;
    }
    if blocked.get(&current.boundary_id).map(Arc::as_ref) == Some(&current.dirty) {
        return false;
    }
    candidate.is_some()
        || (rows.len() < MAX_DERIVED_GENERATIONS as usize && boundary_is_dirty(current))
}

fn publication_candidate<'a>(
    rows: &'a [DerivedGeneration],
    current: &DerivedGeneration,
) -> Option<&'a DerivedGeneration> {
    rows.iter().find(|row| {
        row.boundary_id == current.boundary_id
            && matches!(row.phase, DerivedPhase::Preparing | DerivedPhase::Ready)
    })
}

impl MountHost {
    /// Own preparation, publication and failure cleanup as one accepted task.
    /// Dropping the observer cannot strand a prepared root between these steps.
    pub async fn publish_derived(
        &self,
        operation_id: String,
        request: DerivedMount,
        expected: Option<EntryStamp>,
    ) -> Result<GenerationPublication> {
        self.inner
            .owned(None, move |inner| {
                async move {
                    let _serial = inner
                        .derived_boundary(&request.boundary_id)
                        .lock_owned()
                        .await;
                    let _use = inner.acquire_writeback_use().await?;
                    let mount_id = inner.options.catalog.mount_id.clone();
                    let boundary_id = request.boundary_id.clone();
                    // Idempotent replay: reuse an existing durable publication for this
                    // exact operation_id instead of compiling a duplicate candidate.
                    match inner
                        .catalog
                        .generation_publication(&mount_id, &operation_id)
                        .await
                    {
                        Ok(existing) => {
                            request.plan.validate()?;
                            let matches_boundary = existing.request.next.boundary_id
                                == request.boundary_id
                                && existing.request.next.parent == request.parent
                                && existing.request.next.name == request.name
                                && existing.request.expected == expected;
                            let expected_plan = DerivedPlanIdentity {
                                format: request.plan.format,
                                digest: request.plan.digest.clone(),
                                root: request.plan.root.clone(),
                            };
                            if !matches_boundary
                                || existing.derived_plan.as_ref() != Some(&expected_plan)
                            {
                                return Err(Error::Catalog(CatalogError::Conflict));
                            }
                            // A settled replay must not clear blocked/failure state
                            // recorded for a newer refresh head on this boundary.
                            if existing.phase == GenerationPublicationPhase::Settled {
                                return Ok(existing);
                            }
                            let published = inner.publish_derived_switch(existing.request).await?;
                            inner.catalog.register_live_derived(&mount_id).await?;
                            inner
                                .derived_blocked
                                .lock()
                                .expect("derived blocked")
                                .remove(&boundary_id);
                            inner.clear_derived_failure_if_unblocked();
                            inner.retire_derived().await?;
                            inner.wake.notify_one();
                            return Ok(published);
                        }
                        Err(CatalogError::NotFound) => {}
                        Err(error) => return Err(error.into()),
                    }
                    let next = inner.prepare_derived(request).await?;
                    let result = inner
                        .publish_derived_switch(GenerationSwitch {
                            operation_id,
                            next: next.clone(),
                            expected,
                        })
                        .await;
                    let published = match result {
                        Ok(published) => published,
                        Err(error) => {
                            let cleanup = inner.catalog.discard_derived_candidate(&next).await;
                            inner.wake.notify_one();
                            return match cleanup {
                                Ok(discarded) => {
                                    // Only the exact absence proof makes a
                                    // preparation Conflict a retryable request error.
                                    let error = match error {
                                        Error::Publisher(weft_mount_publisher::Error::Catalog(
                                            CatalogError::Conflict,
                                        )) if discarded => Error::Catalog(CatalogError::Conflict),
                                        error => error,
                                    };
                                    Err(error)
                                }
                                Err(cleanup) => Error::combine(Err(error), Err(cleanup.into())),
                            };
                        }
                    };
                    inner
                        .catalog
                        .register_live_derived(&inner.options.catalog.mount_id)
                        .await?;
                    inner
                        .derived_blocked
                        .lock()
                        .expect("derived blocked")
                        .remove(&boundary_id);
                    inner.clear_derived_failure_if_unblocked();
                    inner.retire_derived().await?;
                    inner.wake.notify_one();
                    Ok(published)
                }
                .boxed()
            })
            .await
    }

    /// Unpublish an active derived view boundary, removing its public anchor
    /// entry and marking its generation `retiring` for background reclamation.
    pub async fn unpublish_derived(&self, boundary_id: String) -> Result<bool> {
        self.inner
            .owned(None, move |inner| {
                async move {
                    let _serial = inner.derived_boundary(&boundary_id).lock_owned().await;
                    let removed = {
                        let _order = inner.snapshots.write().await;
                        inner
                            .catalog
                            .unpublish_derived_boundary(
                                &inner.options.catalog.mount_id,
                                &boundary_id,
                            )
                            .await?
                    };
                    if removed {
                        inner
                            .derived_blocked
                            .lock()
                            .expect("derived blocked")
                            .remove(&boundary_id);
                        inner.clear_derived_failure_if_unblocked();
                        inner.retire_derived().await?;
                        inner.wake.notify_one();
                    }
                    Ok(removed)
                }
                .boxed()
            })
            .await
    }

    /// Captures an actual Store input before any product count/page work. The
    /// returned root names a complete generation ready for GenerationSwitch.
    pub async fn prepare_derived(&self, request: DerivedMount) -> Result<GenerationRootRef> {
        self.inner
            .owned(None, move |inner| {
                async move {
                    let _serial = inner
                        .derived_boundary(&request.boundary_id)
                        .lock_owned()
                        .await;
                    inner.prepare_derived(request).await
                }
                .boxed()
            })
            .await
    }

    /// Prepare a replacement generation for an existing boundary whose compiled
    /// plan digest changed (rule hot-switch), serialized under the mount host's
    /// per-boundary lock so background refresh neither races nor reclaims the
    /// preparation as unowned.
    ///
    /// Pins a SQLite read snapshot only when `reuse` is `Some` (bounded CoW
    /// partial build). Full switches pause remote pulls before binding the
    /// input and stay unpinned so SQLite can checkpoint during materialization.
    pub async fn prepare_derived_rule_switch(
        &self,
        desired: DerivedMount,
        reuse: Option<DerivedRuleSwitchReuse>,
        stop: CancellationToken,
    ) -> Result<Option<GenerationRootRef>> {
        self.inner
            .owned_nonfatal(None, move |inner| {
                async move {
                    let _serial = inner
                        .derived_boundary(&desired.boundary_id)
                        .lock_owned()
                        .await;
                    let _use = inner.acquire_writeback_use().await?;
                    let mount = &inner.options.catalog.mount_id;
                    if !inner
                        .catalog
                        .derived_rule_switch_needed(mount, &desired)
                        .await?
                    {
                        return Ok(None);
                    }
                    let rows = inner.catalog.derived_generations(mount).await?;
                    let Some(current) = rows.iter().find(|row| {
                        row.boundary_id == desired.boundary_id
                            && row.phase == DerivedPhase::Current
                    }) else {
                        return Ok(None);
                    };
                    if let Some(reuse) = reuse.as_ref()
                        && current.binding != reuse.expected_previous
                    {
                        return Err(CatalogError::StaleDirectory.into());
                    }
                    if let Some(candidate) = publication_candidate(&rows, current) {
                        let released = match candidate.phase {
                            DerivedPhase::Ready
                                if candidate.binding.plan.digest == desired.plan.digest =>
                            {
                                let root = inner
                                    .catalog
                                    .generation_root(mount, &candidate.binding.generation_id)
                                    .await?;
                                inner
                                    .derived_blocked
                                    .lock()
                                    .expect("derived blocked")
                                    .remove(&desired.boundary_id);
                                inner.wake.notify_one();
                                return Ok(Some(root));
                            }
                            DerivedPhase::Ready => {
                                let pending = inner.catalog.pending_generations(mount).await?;
                                if pending.iter().any(|item| {
                                    item.request.next.boundary_id == desired.boundary_id
                                }) {
                                    return Err(CatalogError::Conflict.into());
                                }
                                inner
                                    .catalog
                                    .release_derived(mount, &candidate.binding.generation_id)
                                    .await?;
                                true
                            }
                            DerivedPhase::Preparing => {
                                // Holding `_serial` proves no active compiler on this
                                // mount host owns this preparation.
                                inner
                                    .catalog
                                    .release_unowned_preparation(mount, candidate)
                                    .await?
                            }
                            DerivedPhase::Current
                            | DerivedPhase::Retiring
                            | DerivedPhase::Released => false,
                        };
                        if released {
                            let cleanup = inner
                                .prune_candidate(&candidate.binding.generation_id, || !stop.is_cancelled())
                                .await;
                            // A cancelled replacement can leave more released work.
                            inner.wake.notify_one();
                            cleanup?;
                        }
                    }
                    let namespace = inner
                        .options
                        .derived_namespace
                        .as_ref()
                        .ok_or(CatalogError::Unsupported)?;
                    let check = || {
                        if stop.is_cancelled() || inner.scheduler_stop.is_cancelled() {
                            Err(CatalogError::Closed)
                        } else {
                            Ok(())
                        }
                    };
                    let map_err = |error: CatalogError| match error {
                        CatalogError::Closed
                            if stop.is_cancelled() || inner.scheduler_stop.is_cancelled() =>
                        {
                            Error::Closed
                        }
                        error => error.into(),
                    };
                    check().map_err(map_err)?;
                    let (snapshot, pull_pause) = if reuse.is_some() {
                        let snapshot = namespace
                            .pin(&desired.plan, &current.binding.input.space)
                            .await
                            .map_err(map_err)?;
                        (snapshot, None)
                    } else {
                        let pause = tokio::select! {
                            biased;
                            _ = stop.cancelled() => return Err(Error::Closed),
                            _ = inner.scheduler_stop.cancelled() => return Err(Error::Closed),
                            pause = observation::PullPause::acquire(&inner, &desired.boundary_id, "rule_switch", 1) => pause,
                        };
                        (None, Some(pause))
                    };
                    check().map_err(map_err)?;
                    let preparing = inner
                        .catalog
                        .begin_derived_using(mount, &desired, snapshot.as_ref())
                        .await
                        .map_err(map_err)?;
                    let gen_id = preparing.binding.generation_id.clone();
                    let result = async {
                        if let Some(reuse) = reuse.as_ref()
                            && preparing.binding.input != reuse.expected_input
                        {
                            return Err(CatalogError::StaleDirectory);
                        }
                        let reader = snapshot
                            .as_ref()
                            .map_or(namespace.as_ref(), |source| source.reader.as_ref());
                        let prepared_plan = reader
                            .prepare(&preparing.binding.plan, &preparing.binding.input)
                            .await?;
                        check()?;
                        let derived_reuse = reuse.as_ref().map(|sets| DerivedReuse {
                            previous: &current.binding,
                            dirty_directories: &sets.dirty_directories,
                            dirty_subtrees: &sets.dirty_subtrees,
                            root_append: None,
                        });
                        let observed = pull_pause
                            .as_ref()
                            .and_then(|pause| pause.page_catalog(&preparing.binding));
                        observed
                            .as_ref()
                            .unwrap_or(&inner.catalog)
                            .complete_derived_rule_switch(
                                mount,
                                &preparing.binding,
                                &prepared_plan,
                                derived_reuse,
                                snapshot.as_ref(),
                                &check,
                            )
                            .await
                    }
                    .await;
                    drop((snapshot, pull_pause));
                    match result {
                        Ok(root_ref) => {
                            inner
                                .derived_blocked
                                .lock()
                                .expect("derived blocked")
                                .remove(&desired.boundary_id);
                            inner.clear_derived_failure_if_unblocked();
                            inner.wake.notify_one();
                            Ok(Some(root_ref))
                        }
                        Err(error) => {
                            // A rule switch can retry immediately, before maintenance
                            // would return the failed candidate's generation slot.
                            let retryable = matches!(
                                error,
                                CatalogError::StaleDirectory | CatalogError::Conflict
                            );
                            let cleanup = async {
                                inner.catalog.release_derived(mount, &gen_id).await?;
                                inner
                                    .prune_candidate(&gen_id, || retryable && !stop.is_cancelled())
                                    .await
                            }
                            .await;
                            inner.wake.notify_one();
                            let mapped: Error = map_err(error);
                            if cleanup.is_err() {
                                return Error::combine(Err(mapped), cleanup);
                            }
                            Err(mapped)
                        }
                    }
                }
                .boxed()
            })
            .await
    }

    /// Release and start pruning orphaned `phase='preparing'` generations scoped to one
    /// boundary while holding the mount host's per-boundary lock non-blockingly.
    /// Returns `Ok(0)` immediately if the boundary is currently compiling.
    pub async fn cleanup_orphan_derived_preparations(
        &self,
        boundary_id: String,
        expected_generation_id: Option<String>,
    ) -> Result<usize> {
        self.inner
            .owned_nonfatal(None, move |inner| {
                async move {
                    let boundary = inner.derived_boundary(&boundary_id);
                    let Ok(_serial) = boundary.try_lock_owned() else {
                        return Ok(0);
                    };
                    let mount = &inner.options.catalog.mount_id;
                    let rows = inner.catalog.derived_generations(mount).await?;
                    let mut cleaned = 0usize;
                    let mut writeback_use = None;
                    for row in rows.into_iter().filter(|row| {
                        row.phase == DerivedPhase::Preparing
                            && row.boundary_id == boundary_id
                            && expected_generation_id
                                .as_deref()
                                .is_none_or(|expected| row.binding.generation_id == expected)
                    }) {
                        if writeback_use.is_none() {
                            writeback_use = Some(inner.acquire_writeback_use().await?);
                        }
                        match inner.catalog.release_unowned_preparation(mount, &row).await {
                            Ok(true) => {
                                inner
                                    .prune_candidate(&row.binding.generation_id, || false)
                                    .await?;
                                cleaned += 1;
                            }
                            Ok(false) | Err(CatalogError::StaleDirectory) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                    if cleaned > 0 {
                        inner
                            .derived_blocked
                            .lock()
                            .expect("derived blocked")
                            .remove(&boundary_id);
                        inner.wake.notify_one();
                    }
                    Ok(cleaned)
                }
                .boxed()
            })
            .await
    }

    /// Bounded maintenance, also driven by Owner changes. A failed candidate
    /// leaves current readable; its typed error is available on this channel.
    pub fn derived_failure(&self) -> tokio::sync::watch::Receiver<Option<Error>> {
        self.inner.derived_failure.subscribe()
    }

    pub async fn refresh_derived(&self) -> Result<bool> {
        self.inner
            .owned(None, |inner| {
                async move {
                    let _serial = inner.derived_refresh.write().await;
                    match inner
                        .refresh_derived(&mut RefreshLane::Manual.round())
                        .await?
                    {
                        DerivedRefreshStep::Idle => Ok(false),
                        DerivedRefreshStep::More => Ok(true),
                        DerivedRefreshStep::BoundaryFailed { error, .. } => Err(error),
                    }
                }
                .boxed()
            })
            .await
    }
}

impl Inner {
    /// Serialize compilation and switch ownership for this boundary. The
    /// catalog and publisher still arbitrate mount-wide state and native work.
    pub(super) fn derived_boundary(
        &self,
        boundary_id: &str,
    ) -> std::sync::Arc<super::DerivedBoundary> {
        use std::sync::{Arc, Weak};
        let mut boundaries = self.derived_boundaries.lock().expect("derived boundaries");
        if let Some(existing) = boundaries.get(boundary_id).and_then(Weak::upgrade) {
            return existing;
        }
        boundaries.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::new(super::DerivedBoundary::new(()));
        boundaries.insert(boundary_id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    fn stopping_refresh(&self, lane: RefreshLane) -> bool {
        lane != RefreshLane::Manual && self.scheduler_stop.is_cancelled()
    }

    async fn pause_remote_item_pull(
        &self,
        lane: RefreshLane,
        request: &DerivedMount,
        reason: &'static str,
        attempt: u8,
    ) -> std::result::Result<observation::PullPause<'_>, CatalogError> {
        let pause = observation::PullPause::acquire(self, &request.boundary_id, reason, attempt);
        if lane == RefreshLane::Manual {
            return Ok(pause.await);
        }
        tokio::select! {
            biased;
            _ = self.scheduler_stop.cancelled() => Err(CatalogError::Closed),
            guard = pause => Ok(guard),
        }
    }

    async fn prepare_derived(&self, request: DerivedMount) -> Result<GenerationRootRef> {
        match self
            .compile_derived(&request, None, RefreshLane::Manual)
            .await?
        {
            Compilation::Ready(root) => Ok(*root),
            Compilation::Unchanged => Err(CatalogError::Conflict.into()),
            Compilation::NoSlot => Err(CatalogError::Capacity.into()),
        }
    }

    // Only an immediate replacement needs the whole candidate's entry budget
    // back. Otherwise maintenance or reopen continues after the first batch.
    async fn prune_candidate(&self, id: &str, retrying: impl Fn() -> bool) -> Result<()> {
        let mount = &self.options.catalog.mount_id;
        while !self.scheduler_stop.is_cancelled() {
            let progress = self.catalog.prune_released_generation(mount, id).await?;
            if !progress || !retrying() {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    async fn compile_derived(
        &self,
        request: &DerivedMount,
        refresh: Option<(&DerivedBinding, &mut CatalogCursor)>,
        lane: RefreshLane,
    ) -> Result<Compilation> {
        // A paced pin, a stale retry or draining an in-flight pull for a full
        // rebuild can all move beyond the head seen by the scheduling scan.
        let (current, mut attempted) = refresh.unzip();
        let mut record_input = |input: &DerivedInputVersion| {
            if let Some(cursor) = attempted.as_deref_mut() {
                cursor.epoch.clone_from(&input.version.epoch);
                cursor.through = input.version.change_head;
            }
        };
        let check = || {
            if self.stopping_refresh(lane) {
                Err(CatalogError::Closed)
            } else {
                Ok(())
            }
        };
        let namespace = self
            .options
            .derived_namespace
            .as_ref()
            .ok_or(CatalogError::Unsupported)?;
        let _use = self.acquire_writeback_use().await?;
        let mount = &self.options.catalog.mount_id;
        let mut pins = current
            .and_then(|_| namespace.refresh_pins(&request.plan, &self.options.catalog.space));
        let mut guarded_retry = None;
        for attempt in 1..=4 {
            if check().is_err() {
                return Err(Error::Closed);
            }
            let mut candidate = None;
            let mut pinned_incremental = false;
            let result = async {
                // Full builds pause pulls without retaining a SQLite WAL read-mark
                // across the entire rebuild. A stale incremental build gets one
                // retry that drains pulls before the new pin. Both guards end
                // with the attempt, before cleanup or publication.
                let guarded = guarded_retry == Some(attempt);
                let mut pull_pause = if current.is_none() || guarded {
                    let reason = if guarded { "stale_retry" } else { "initial" };
                    Some(
                        self.pause_remote_item_pull(lane, request, reason, attempt)
                            .await?,
                    )
                } else {
                    None
                };
                let mut snapshot = if current.is_some() {
                    let pin = match &mut pins {
                        Some(pins) => pins.pin(),
                        None => namespace.pin(&request.plan, &self.options.catalog.space),
                    };
                    // The adapter may pace a pin while sync is behind. Shutdown
                    // must release the pause even while that wait is pending.
                    if guarded && lane != RefreshLane::Manual {
                        tokio::select! {
                            biased;
                            _ = self.scheduler_stop.cancelled() => return Err(CatalogError::Closed),
                            result = pin => result?,
                        }
                    } else {
                        pin.await?
                    }
                } else {
                    None
                };
                pinned_incremental = snapshot.is_some();
                check()?;
                let planned = if let Some(old) = current {
                    let reader = snapshot
                        .as_ref()
                        .map_or(namespace.as_ref(), |source| source.reader.as_ref());
                    let target = match &snapshot {
                        Some(source) => source.input.clone(),
                        None => self.catalog.derived_input(&old.input.space).await?,
                    };
                    record_input(&target);
                    let decision = reader.plan_refresh(old, &target).await?;
                    check()?;
                    match decision {
                        DerivedRefresh::Unchanged(plan) => {
                            if self
                                .catalog
                                .advance_derived_unchanged_using(
                                    mount,
                                    old,
                                    &target,
                                    &plan,
                                    snapshot.as_ref(),
                                )
                                .await?
                            {
                                return Ok(Compilation::Unchanged);
                            }
                            return Err(CatalogError::StaleDirectory);
                        }
                        DerivedRefresh::Partial {
                            plan,
                            dirty_directories,
                            dirty_subtrees,
                            root_append,
                        } => Some((
                            target,
                            plan,
                            Some((old, dirty_directories, dirty_subtrees, root_append)),
                        )),
                        DerivedRefresh::Full(plan) => {
                            // Release the pinned read snapshot before pausing remote pulls
                            // and running the full rebuild so SQLite can auto-checkpoint
                            // WAL pages and in-flight pulls can finish without blocking.
                            snapshot = None;
                            pinned_incremental = false;
                            if pull_pause.is_none() {
                                pull_pause = Some(
                                    self.pause_remote_item_pull(lane, request, "full", attempt)
                                        .await?,
                                );
                            }
                            check()?;
                            Some((target, plan, None))
                        }
                    }
                } else {
                    None
                };
                let Some(next) = self
                    .catalog
                    .try_begin_derived_using(mount, request, snapshot.as_ref())
                    .await?
                else {
                    return Ok(Compilation::NoSlot);
                };
                candidate = Some(next.binding.generation_id.clone());
                let reader = snapshot
                    .as_ref()
                    .map_or(namespace.as_ref(), |source| source.reader.as_ref());
                let (plan, reuse) = match planned {
                    Some((target, plan, reuse)) if target == next.binding.input => (plan, reuse),
                    Some((_, _, None)) | None => {
                        record_input(&next.binding.input);
                        (
                            reader
                                .prepare(&next.binding.plan, &next.binding.input)
                                .await?,
                            None,
                        )
                    }
                    Some(_) => return Err(CatalogError::StaleDirectory),
                };
                let observed = pull_pause
                    .as_ref()
                    .filter(|_| reuse.is_none())
                    .and_then(|pause| pause.page_catalog(&next.binding));
                let root = observed
                    .as_ref()
                    .unwrap_or(&self.catalog)
                    .complete_derived_with_checkpoints(
                        mount,
                        &next.binding,
                        &plan,
                        reuse.as_ref().map(
                            |(previous, dirty_directories, dirty_subtrees, root_append)| {
                                DerivedReuse {
                                    previous,
                                    dirty_directories,
                                    dirty_subtrees,
                                    root_append: root_append.as_ref(),
                                }
                            },
                        ),
                        snapshot.as_ref(),
                        &check,
                    )
                    .await?;
                // Comparing two immutable trees needs neither a WAL read mark
                // nor a pull pause. The discard transaction retains newer dirt.
                drop((snapshot, pull_pause));
                if let Some(previous) = current
                    && self
                        .catalog
                        .discard_equivalent_derived(previous, &root, &check)
                        .await?
                {
                    self.wake.notify_one();
                    return Ok(Compilation::Unchanged);
                }
                Ok(Compilation::Ready(Box::new(root)))
            }
            .await;
            let error = match result {
                Ok(root) => return Ok(root),
                Err(CatalogError::Item(weft_storage::items::ItemError::StaleVersion)) => {
                    CatalogError::StaleDirectory
                }
                Err(error) => error,
            };
            let stale = matches!(error, CatalogError::StaleDirectory);
            let error = match error {
                CatalogError::Closed if self.stopping_refresh(lane) => Error::Closed,
                error => error.into(),
            };
            if let Some(id) = candidate {
                let cleanup = async {
                    self.catalog.release_derived(mount, &id).await?;
                    self.prune_candidate(&id, || stale && attempt < 4).await
                }
                .await;
                self.wake.notify_one();
                if cleanup.is_err() {
                    return Error::combine(Err(error), cleanup);
                }
            }
            if stale && self.stopping_refresh(lane) {
                return Err(Error::Closed);
            }
            if attempt == 4 || !stale {
                return Err(error);
            }
            // A local edit can still invalidate the protected snapshot. Give
            // remote pulls their turn again on any remaining retries.
            if pinned_incremental && guarded_retry.is_none() {
                guarded_retry = Some(attempt + 1);
            }
        }
        Err(CatalogError::StaleDirectory.into())
    }

    pub(super) async fn recover_derived(&self) -> Result<()> {
        let _use = self.acquire_writeback_use().await?;
        let rows = self
            .catalog
            .derived_generations(&self.options.catalog.mount_id)
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            if row.binding.input.space != self.options.catalog.space {
                return Err(Error::Conflict);
            }
            match row.phase {
                DerivedPhase::Released => {}
                DerivedPhase::Preparing => {
                    self.catalog
                        .release_derived(&self.options.catalog.mount_id, &row.binding.generation_id)
                        .await?;
                }
                DerivedPhase::Ready | DerivedPhase::Current | DerivedPhase::Retiring => {
                    // The immutable generation is sufficient to reopen. Its source may have advanced.
                    self.catalog
                        .generation_root(&self.options.catalog.mount_id, &row.binding.generation_id)
                        .await?;
                }
            }
        }
        // No callback has been admitted on this host yet. Issued/Installed
        // candidates are still Ready; publisher recovery must settle those.
        self.catalog
            .register_live_derived(&self.options.catalog.mount_id)
            .await?;
        // Release drained generations. Mounted maintenance
        // and explicit refresh continue one bounded page at a time.
        self.retire_derived().await?;
        Ok(())
    }

    fn clear_derived_failure_if_unblocked(&self) {
        // Keep the empty check and watch clear ordered against a new failure.
        let blocked = self.derived_blocked.lock().expect("derived blocked");
        if blocked.is_empty() {
            self.derived_failure.send_if_modified(|current| {
                if current.is_some() {
                    *current = None;
                    true
                } else {
                    false
                }
            });
        }
    }

    async fn publish_derived_switch(
        &self,
        switch: GenerationSwitch,
    ) -> Result<GenerationPublication> {
        #[cfg(test)]
        {
            let hook = self
                .test_derived_switch
                .lock()
                .expect("test derived switch")
                .clone();
            if let Some(hook) = hook {
                return hook(self.catalog.clone(), switch).await;
            }
        }
        Ok(self.publisher.publish_generation(switch)?.wait().await?)
    }

    pub(super) async fn refresh_derived(
        &self,
        round: &mut RefreshRound,
    ) -> Result<DerivedRefreshStep> {
        let lane = round.lane;
        let _automatic = if lane != RefreshLane::Manual {
            Some(self.derived_refresh.read().await)
        } else {
            None
        };
        if self.stopping_refresh(lane) {
            return Ok(DerivedRefreshStep::Idle);
        }
        if lane == RefreshLane::Manual {
            self.derived_blocked
                .lock()
                .expect("derived blocked")
                .clear();
        }
        let Some(namespace) = &self.options.derived_namespace else {
            return Ok(DerivedRefreshStep::Idle);
        };
        if lane != RefreshLane::Foreground && self.retire_derived().await? {
            return Ok(DerivedRefreshStep::More);
        }
        let before = self
            .derived_blocked
            .lock()
            .expect("derived blocked")
            .clone();
        self.catalog
            .dirty_derived(&self.options.catalog.mount_id)
            .await?;
        if !self
            .catalog
            .has_derived_refresh_work(&self.options.catalog.mount_id)
            .await?
        {
            #[cfg(test)]
            round.scanned(false).await;
            *round = lane.round();
            prune_blocked(
                &mut self.derived_blocked.lock().expect("derived blocked"),
                &before,
                &[],
            );
            self.clear_derived_failure_if_unblocked();
            return Ok(DerivedRefreshStep::Idle);
        }
        let rows = self
            .catalog
            .derived_generations(&self.options.catalog.mount_id)
            .await?;
        #[cfg(test)]
        round.scanned(true).await;
        // Real native recovery owns every existing intent, including a lost
        // observer after rename. Never invent a new operation for that candidate.
        let pending = self
            .catalog
            .pending_generations(&self.options.catalog.mount_id)
            .await?;
        {
            let mut blocked = self.derived_blocked.lock().expect("derived blocked");
            prune_blocked(&mut blocked, &before, &rows);
        }
        let eligible = |row: &DerivedGeneration, pending: &[GenerationPublication]| {
            row.phase == DerivedPhase::Current
                && (lane == RefreshLane::Manual
                    || namespace.foreground_refresh(&row.binding.plan)
                        == (lane == RefreshLane::Foreground))
                && !pending
                    .iter()
                    .any(|request| request.request.next.boundary_id == row.boundary_id)
        };
        let mut candidates: Vec<_> = rows.iter().filter(|row| eligible(row, &pending)).collect();
        {
            let blocked = self.derived_blocked.lock().expect("derived blocked");
            candidates.retain(|row| boundary_needs_work(&rows, row, &blocked));
        }
        round.order(&mut candidates);
        for selected in candidates {
            // A busy or superseded boundary must not hold the round open.
            round.last = round.waiting.take(&selected.boundary_id);
            let boundary = self.derived_boundary(&selected.boundary_id);
            let _serial = if publication_candidate(&rows, selected)
                .is_some_and(|row| row.phase == DerivedPhase::Preparing)
            {
                // Every compiler owns this lock until it completes or releases
                // its preparation. Busy boundaries cannot prove abandonment.
                let Ok(guard) = boundary.try_lock_owned() else {
                    continue;
                };
                guard
            } else {
                boundary.lock_owned().await
            };
            if self.stopping_refresh(lane) {
                return Ok(DerivedRefreshStep::Idle);
            }
            // An explicit publication might have settled since the scan. Read
            // the latest candidate and intent with this boundary reserved.
            let pending = self
                .catalog
                .pending_generations(&self.options.catalog.mount_id)
                .await?;
            let rows = self
                .catalog
                .derived_generations(&self.options.catalog.mount_id)
                .await?;
            let Some(current) = rows
                .iter()
                .find(|row| row.boundary_id == selected.boundary_id && eligible(row, &pending))
            else {
                continue;
            };
            let candidate = publication_candidate(&rows, current);
            if let Some(preparing) = candidate.filter(|row| row.phase == DerivedPhase::Preparing) {
                let _use = self.acquire_writeback_use().await?;
                if self
                    .catalog
                    .release_unowned_preparation(&self.options.catalog.mount_id, preparing)
                    .await?
                {
                    self.derived_blocked
                        .lock()
                        .expect("derived blocked")
                        .remove(&current.boundary_id);
                    self.wake.notify_one();
                    return Ok(DerivedRefreshStep::More);
                }
                continue;
            }
            if self
                .derived_blocked
                .lock()
                .expect("derived blocked")
                .get(&current.boundary_id)
                .map(Arc::as_ref)
                == Some(&current.dirty)
            {
                continue;
            }
            let mut attempted = current.dirty.clone();
            let next = match candidate {
                Some(candidate) if candidate.phase == DerivedPhase::Ready => {
                    self.catalog
                        .generation_root(
                            &self.options.catalog.mount_id,
                            &candidate.binding.generation_id,
                        )
                        .await?
                }
                Some(_) => continue,
                None if rows.len() >= MAX_DERIVED_GENERATIONS as usize => {
                    round.defer_for_slot();
                    continue;
                }
                None if !boundary_is_dirty(current) => {
                    continue;
                }
                None => match self
                    .compile_derived(
                        &DerivedMount {
                            boundary_id: current.boundary_id.clone(),
                            parent: current.parent,
                            name: current.name.clone(),
                            plan: current.binding.plan.clone(),
                        },
                        Some((&current.binding, &mut attempted)),
                        lane,
                    )
                    .await
                {
                    Ok(Compilation::Ready(next)) => *next,
                    Ok(Compilation::NoSlot) => {
                        round.defer_for_slot();
                        continue;
                    }
                    Ok(Compilation::Unchanged) => {
                        self.derived_blocked
                            .lock()
                            .expect("derived blocked")
                            .remove(&current.boundary_id);
                        self.clear_derived_failure_if_unblocked();
                        return Ok(DerivedRefreshStep::More);
                    }
                    Err(Error::Closed) if self.stopping_refresh(lane) => {
                        return Ok(DerivedRefreshStep::Idle);
                    }
                    Err(error) => {
                        // One attempt per coalesced head. Page completions and
                        // bounded prune wakeups must not spin a failing plan.
                        let more = {
                            let mut blocked = self.derived_blocked.lock().expect("derived blocked");
                            blocked.insert(current.boundary_id.clone(), Arc::new(attempted));
                            rows.iter()
                                .filter(|row| eligible(row, &pending))
                                .any(|row| boundary_needs_work(&rows, row, &blocked))
                        };
                        return Ok(DerivedRefreshStep::BoundaryFailed { error, more });
                    }
                },
            };
            let previous = self
                .catalog
                .applied_lookup(
                    &self.options.catalog.mount_id,
                    current.parent,
                    &current.name,
                )
                .await?
                .ok_or(Error::Conflict)?;
            if previous.canonical_item_id != current.binding.generation_id {
                return Err(Error::Conflict);
            }
            let live = namespace.live_directories(&current.binding.plan);
            if live
                && !self.catalog.is_live_derived_directory(
                    &self.options.catalog.mount_id,
                    previous.occurrence_id,
                )
            {
                self.catalog
                    .register_live_derived(&self.options.catalog.mount_id)
                    .await?;
            }
            let switch = GenerationSwitch {
                operation_id: uuid::Uuid::now_v7().to_string(),
                next,
                expected: Some(previous.stamp()),
            };
            if self.stopping_refresh(lane) {
                return Ok(DerivedRefreshStep::Idle);
            }
            let mut publication = observation::Publication::submitted(&switch, lane, live);
            if live {
                let result = self.install_live(switch, &mut publication).await;
                publication.finish(result.as_ref().map(|_| None));
                result?;
            } else {
                // No snapshots gate, catalog tx or Owner closure spans this wait.
                let result = self.publish_derived_switch(switch).await;
                publication.finish(result.as_ref().map(Some));
                result?;
            }
            self.derived_blocked
                .lock()
                .expect("derived blocked")
                .remove(&current.boundary_id);
            self.clear_derived_failure_if_unblocked();
            self.wake.notify_one();
            return Ok(DerivedRefreshStep::More);
        }
        self.clear_derived_failure_if_unblocked();
        Ok(DerivedRefreshStep::Idle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "macos")]
    use crate::mount::extension_process_identity;
    use crate::{Config, FileHost, mount::MountOptions};
    use std::{
        sync::{
            Arc, OnceLock,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use weft_mount_bridge as wire;
    #[cfg(target_os = "macos")]
    use weft_mount_bridge::MountService;
    use weft_mount_catalog::{
        CatalogStore, DerivedDirectory, DerivedEntry, DerivedFuture, DerivedInputVersion,
        DerivedNamespace, DerivedPage, DerivedPlan, DerivedTarget, EntryKind, GenerationExecution,
        GenerationStep, MountConfig, OccurrenceId, PublicationCallback,
    };
    use weft_storage::items::{ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey};

    mod capacity;
    mod observation;
    mod pinned_retry;
    mod pressure;
    mod recovery;

    fn id() -> String {
        uuid::Uuid::now_v7().to_string()
    }

    async fn settle_switch(
        catalog: CatalogStore,
        switch: GenerationSwitch,
    ) -> Result<GenerationPublication> {
        let mount_id = switch.next.mount_id.clone();
        let operation = switch.operation_id.clone();
        let previous = if switch.expected.is_some() {
            catalog
                .applied_lookup(&mount_id, switch.next.parent, &switch.next.name)
                .await?
        } else {
            None
        };
        catalog.prepare_generation_switch(&switch).await?;
        let temp = catalog
            .staging(&mount_id, &operation)
            .await?
            .ok_or(Error::Conflict)?
            .temporary;
        let (source, destination) = if let Some(old) = &previous {
            (old, temp.name.clone())
        } else {
            catalog
                .publication_callback(
                    &mount_id,
                    &operation,
                    &PublicationCallback::Create {
                        parent: temp.parent,
                        name: temp.name.clone(),
                        kind: EntryKind::Directory,
                        link_target: None,
                    },
                )
                .await?;
            (&temp, switch.next.name.clone())
        };
        let rename = PublicationCallback::Rename {
            file_id: source.file_id,
            native_incarnation: source.native_incarnation,
            source_parent: source.parent,
            source_name: source.name.clone(),
            destination_parent: switch.next.parent,
            destination_name: destination,
            over_file_id: None,
            over_native_incarnation: None,
        };
        let session = id();
        catalog
            .generation_issued(
                &mount_id,
                &operation,
                &GenerationStep {
                    session_id: session.clone(),
                    step: 2,
                    callback: rename.clone(),
                },
            )
            .await?;
        catalog
            .publication_callback(&mount_id, &operation, &rename)
            .await?;
        catalog
            .generation_executed(
                &mount_id,
                &operation,
                &GenerationExecution {
                    session_id: session.clone(),
                    step: 2,
                    syscall_started_ns: 1,
                    syscall_returned_ns: 3,
                    callbacks_drained_ns: 4,
                },
            )
            .await?;
        if let Some(old) = &previous {
            catalog
                .publication_callback(
                    &mount_id,
                    &operation,
                    &PublicationCallback::Remove {
                        file_id: old.file_id,
                        native_incarnation: old.native_incarnation,
                        parent: temp.parent,
                        name: temp.name,
                    },
                )
                .await?;
        }
        Ok(catalog
            .settle_generation(
                &mount_id,
                &operation,
                &session,
                2 + u64::from(previous.is_some()),
            )
            .await?)
    }

    #[cfg(target_os = "macos")]
    fn item_target(session: &wire::MountSession, item: &wire::Snapshot) -> wire::ItemRequest {
        wire::ItemRequest {
            session: session.clone(),
            item: item.entry.identity(),
            native_incarnation: item.native_incarnation,
        }
    }

    #[cfg(target_os = "macos")]
    async fn read_view_leaf(
        mount: &MountHost,
        session: &wire::MountSession,
        root: &wire::Snapshot,
        view_name: &str,
        leaf_name: &str,
    ) -> Vec<u8> {
        let view = mount
            .lookup(wire::LookupRequest {
                target: item_target(session, root),
                name: view_name.into(),
            })
            .await
            .unwrap();
        let leaf = mount
            .lookup(wire::LookupRequest {
                target: item_target(session, &view),
                name: leaf_name.into(),
            })
            .await
            .unwrap();
        let opened = mount
            .open(wire::OpenRequest {
                target: item_target(session, &leaf),
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap();
        let handle = wire::HandleRequest {
            session: session.clone(),
            handle_id: opened.handle_id,
        };
        let bytes = mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset: 0,
                length: 128,
            })
            .await
            .unwrap()
            .data;
        MountService::close(mount, handle).await.unwrap();
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(session, &leaf),
                retain_id: leaf.retain_id.unwrap(),
            })
            .await
            .unwrap();
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(session, &view),
                retain_id: view.retain_id.unwrap(),
            })
            .await
            .unwrap();
        bytes
    }

    #[derive(Default)]
    struct SiblingViews {
        file: OnceLock<(String, ItemFile)>,
        fail_a: AtomicBool,
        a_plan_calls: AtomicUsize,
        b_plan_calls: AtomicUsize,
        a_started: tokio::sync::Notify,
        finish_a: tokio::sync::Notify,
    }

    impl DerivedNamespace for SiblingViews {
        fn foreground_refresh(&self, plan: &DerivedPlan) -> bool {
            plan.root.key == b"view-b"
        }

        fn plan_refresh<'a>(
            &'a self,
            current: &'a DerivedBinding,
            _target: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedRefresh> {
            Box::pin(async move {
                if current.plan.root.key == b"recent" {
                    return Ok(DerivedRefresh::Unchanged(current.plan.clone()));
                }
                if current.plan.root.key == b"view-a" {
                    let attempt = self.a_plan_calls.fetch_add(1, Ordering::SeqCst);
                    if self.fail_a.load(Ordering::SeqCst) {
                        if attempt == 0 {
                            self.a_started.notify_one();
                            self.finish_a.notified().await;
                        }
                        return Err(CatalogError::Unsupported);
                    }
                } else {
                    self.b_plan_calls.fetch_add(1, Ordering::SeqCst);
                }
                Ok(DerivedRefresh::Full(current.plan.clone()))
            })
        }

        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            _input: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            Box::pin(async move { Ok(plan.clone()) })
        }

        fn page<'a>(
            &'a self,
            binding: &'a DerivedBinding,
            _directory: &'a DerivedDirectory,
            _after: &'a str,
            _limit: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            Box::pin(async move {
                if binding.plan.bytes == b"empty-recent" {
                    return Ok(DerivedPage {
                        entries: Vec::new(),
                        through: String::new(),
                        has_more: false,
                    });
                }
                let (item_id, file) = self.file.get().expect("seeded file");
                let name = format!("leaf-{}.bin", binding.input.version.change_head);
                Ok(DerivedPage {
                    entries: vec![DerivedEntry {
                        identity: name.as_bytes().to_vec(),
                        name,
                        target: DerivedTarget::File {
                            canonical_item_id: item_id.clone(),
                            file: file.clone(),
                        },
                        mtime_ns: None,
                    }],
                    through: String::new(),
                    has_more: false,
                })
            })
        }
    }

    #[test]
    fn preparation_failures_preserve_existing_native_failure_categories() {
        use weft_mount_bridge::{FailureCode, MountError};
        use weft_storage::items::ItemError;
        for (item, expected) in [
            (ItemError::StaleVersion, FailureCode::InvalidDirectoryCookie),
            (ItemError::Capacity, FailureCode::NoSpace),
            (ItemError::Conflict, FailureCode::Conflict),
            (ItemError::InvalidVersion, FailureCode::InvalidArgument),
        ] {
            let MountError::Failure { code, message, .. } =
                super::super::snapshot::error(Error::Catalog(CatalogError::Item(item)));
            assert_eq!(code, expected);
            assert_eq!(message, "mount operation failed");
        }
    }

    async fn open_derived_mount(
        namespace: Arc<dyn DerivedNamespace>,
    ) -> (tempfile::TempDir, Arc<FileHost>, Arc<MountHost>) {
        let temporary = tempfile::tempdir().unwrap();
        let host = FileHost::initialize(Config {
            data_root: temporary.path().join("library"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                provider_capacity: Default::default(),
                max_staging_bytes: 1024 * 1024,
            },
        })
        .await
        .unwrap();
        let space = ItemSpaceKey {
            app_id: "derived-sibling-scheduler".into(),
            workspace_id: id(),
        };
        let root = host
            .platform()
            .item_mutate(
                &space,
                &id(),
                None,
                &[ItemMutation::Create {
                    types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    title: "Root".into(),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .unwrap();
        let mount = host
            .initialize_mount(MountOptions {
                filesystem_type: wire::FileSystemType::parse("weftfs".into()).unwrap(),
                derived_namespace: Some(namespace),
                catalog: MountConfig {
                    mount_id: id(),
                    space,
                    root_item_id: root.created_items["root"].clone(),
                    max_realized_entries: 4096,
                },
                cache: Default::default(),
                writeback: weft_writeback::Limits {
                    max_dirty_bytes: 4 * 1024 * 1024,
                    max_sessions: 16,
                    max_operations_per_session: 128,
                },
                uid: 501,
                gid: 20,
                volume_name: "Derived scheduler".into(),
                remote: None,
            })
            .await
            .unwrap();
        (temporary, host, mount)
    }

    async fn seed_sibling_file(
        temporary: &tempfile::TempDir,
        host: &FileHost,
        mount: &MountHost,
        views: &SiblingViews,
        payload: &[u8],
    ) -> String {
        let space = &mount.inner.options.catalog.space;
        let path = temporary.path().join("leaf.bin");
        std::fs::write(&path, payload).unwrap();
        let blob = mount.inner.files.import_file(&path).unwrap();
        let file = ItemFile {
            hash: blob.hash,
            size: blob.size,
            media_type: "application/octet-stream".into(),
        };
        let created = host
            .platform()
            .item_mutate(
                space,
                &id(),
                None,
                &[ItemMutation::Create {
                    types: vec![],
                    temp_id: "leaf".into(),
                    title: "leaf".into(),
                    kind: ItemContentKind::File,
                    properties: Default::default(),
                    file: Some(file.clone()),
                }],
            )
            .await
            .unwrap();
        let leaf_id = created.created_items["leaf"].clone();
        views.file.set((leaf_id.clone(), file)).unwrap();
        leaf_id
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn foreground_publishes_the_waiting_sibling_before_refreshing_the_leader_again() {
        waiting_sibling_progress(b"view-b").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn background_publishes_the_waiting_sibling_before_refreshing_the_leader_again() {
        waiting_sibling_progress(b"view-a").await;
    }

    #[tokio::test]
    async fn foreground_scan_cannot_clear_a_later_background_failure() {
        for has_work in [false, true] {
            let views = Arc::new(SiblingViews::default());
            let (_temp, host, mount) = open_derived_mount(views.clone()).await;
            let inner = &mount.inner;
            let config = &inner.options.catalog;
            let request = |name: &str| DerivedMount {
                boundary_id: id(),
                parent: OccurrenceId::ROOT,
                name: name.into(),
                plan: DerivedPlan {
                    format: 1,
                    bytes: b"empty-recent".to_vec(),
                    digest: "a".repeat(64),
                    root: DerivedDirectory {
                        key: name.as_bytes().to_vec(),
                    },
                },
            };
            let background = request("view-a");
            let next = mount.prepare_derived(background.clone()).await.unwrap();
            settle_switch(
                inner.catalog.clone(),
                GenerationSwitch {
                    operation_id: id(),
                    next,
                    expected: None,
                },
            )
            .await
            .unwrap();
            // An unrelated first preparation forces the rows scan. Without
            // it the same interleaving exercises the no-work fast path.
            let preparing = if has_work {
                Some(
                    inner
                        .catalog
                        .begin_derived(&config.mount_id, &request("view-b"))
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            let (scanned, reached) = tokio::sync::oneshot::channel();
            let (release, resume) = tokio::sync::oneshot::channel();
            let current = inner
                .catalog
                .current_derived_generation(&config.mount_id, &background.boundary_id)
                .await
                .unwrap()
                .unwrap();
            assert!(!boundary_is_dirty(&current));
            if has_work {
                // The other lane replaces an older entry under the same key.
                inner.derived_blocked.lock().unwrap().insert(
                    background.boundary_id.clone(),
                    Arc::new(current.dirty.clone()),
                );
            }
            let mut foreground = RefreshLane::Foreground.round();
            foreground.after_scan = Some((scanned, resume));
            let mut scan = Box::pin(inner.refresh_derived(&mut foreground));
            tokio::select! {
                result = reached => assert_eq!(result.unwrap(), has_work),
                _ = &mut scan => panic!("foreground skipped scan barrier"),
            }
            let head = inner
                .store
                .item_mutate(
                    &config.space,
                    &id(),
                    None,
                    &[ItemMutation::SetTitle {
                        item: ItemRef::Id(config.root_item_id.clone()),
                        title: "newer head".into(),
                    }],
                )
                .await
                .unwrap()
                .state
                .change_head;
            assert_eq!(head, current.dirty.through + 1);
            views.fail_a.store(true, Ordering::SeqCst);
            views.finish_a.notify_one();
            let mut lane = RefreshLane::Background.round();
            assert!(!inner.refresh_step(&mut lane).await);
            let failed = inner.derived_blocked.lock().unwrap()[&background.boundary_id].clone();
            assert_eq!(failed.through, head);
            release.send(()).unwrap();
            assert!(matches!(scan.await.unwrap(), DerivedRefreshStep::Idle));
            assert!(Arc::ptr_eq(
                &failed,
                &inner.derived_blocked.lock().unwrap()[&background.boundary_id]
            ));
            assert!(matches!(
                mount.derived_failure().borrow().as_ref(),
                Some(Error::Catalog(CatalogError::Unsupported))
            ));
            assert!(matches!(
                inner.refresh_derived(&mut lane).await.unwrap(),
                DerivedRefreshStep::Idle
            ));
            assert_eq!(views.a_plan_calls.load(Ordering::SeqCst), 1);
            if let Some(row) = preparing {
                inner
                    .catalog
                    .release_derived(&config.mount_id, &row.binding.generation_id)
                    .await
                    .unwrap();
            }
            host.close().await.unwrap();
        }
    }

    async fn waiting_sibling_progress(key: &[u8]) {
        let views = Arc::new(SiblingViews::default());
        let (temporary, host, mount) = open_derived_mount(views.clone()).await;
        seed_sibling_file(&temporary, &host, &mount, &views, b"refresh").await;
        let catalog = &mount.inner.options.catalog;
        for (name, suffix) in [("first", 1), ("second", 2)] {
            let next = mount
                .prepare_derived(DerivedMount {
                    boundary_id: format!("00000000-0000-7000-8000-{suffix:012}"),
                    parent: OccurrenceId::ROOT,
                    name: name.into(),
                    plan: DerivedPlan {
                        format: 1,
                        bytes: name.as_bytes().to_vec(),
                        digest: "a".repeat(64),
                        root: DerivedDirectory { key: key.to_vec() },
                    },
                })
                .await
                .unwrap();
            settle_switch(
                mount.inner.catalog.clone(),
                GenerationSwitch {
                    operation_id: id(),
                    next,
                    expected: None,
                },
            )
            .await
            .unwrap();
        }
        let (send, mut installed) = tokio::sync::mpsc::unbounded_channel();
        let resume = Arc::new(tokio::sync::Notify::new());
        let wait = resume.clone();
        let installed_count = AtomicUsize::new(0);
        *mount.inner.test_derived_switch.lock().unwrap() =
            Some(Arc::new(move |catalog, switch| {
                let send = send.clone();
                let pause = installed_count.fetch_add(1, Ordering::SeqCst) < 2;
                let wait = wait.clone();
                async move {
                    let name = switch.next.name.clone();
                    let result = settle_switch(catalog, switch).await?;
                    send.send(name).unwrap();
                    if pause {
                        wait.notified().await;
                    }
                    Ok(result)
                }
                .boxed()
            }));
        let change = async |title: &str| {
            host.platform()
                .item_mutate(
                    &catalog.space,
                    &id(),
                    None,
                    &[ItemMutation::SetTitle {
                        item: ItemRef::Id(catalog.root_item_id.clone()),
                        title: title.into(),
                    }],
                )
                .await
                .unwrap();
        };
        let order = tokio::time::timeout(Duration::from_secs(10), async {
            change("first change").await;
            mount.inner.wake.notify_one();
            let a = installed.recv().await.unwrap();
            // Another sync arrives before the lane selects its next boundary.
            change("second change").await;
            resume.notify_one();
            let b = installed.recv().await.unwrap();
            // The last view in a round must yield at the start of the next one too.
            change("third change").await;
            resume.notify_one();
            [
                a,
                b,
                installed.recv().await.unwrap(),
                installed.recv().await.unwrap(),
            ]
        })
        .await
        .unwrap();
        let head = host
            .platform()
            .item_state(&catalog.space)
            .await
            .unwrap()
            .change_head;
        let rows = mount
            .inner
            .catalog
            .derived_generations(&catalog.mount_id)
            .await
            .unwrap();
        let current: Vec<_> = rows
            .iter()
            .filter(|row| row.phase == DerivedPhase::Current)
            .collect();
        assert_eq!(current.len(), 2);
        assert!(
            current
                .iter()
                .all(|row| row.binding.input.version.change_head == head)
        );
        assert!(mount.derived_failure().borrow().is_none());
        host.close().await.unwrap();
        assert_eq!(order, ["first", "second", "first", "second"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failing_view_plan_refresh_does_not_stall_healthy_sibling_or_spin() {
        let views = Arc::new(SiblingViews::default());
        let (temporary, host, mount) = open_derived_mount(views.clone()).await;
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let space = mount.inner.options.catalog.space.clone();

        let payload = b"sibling scheduler bytes";
        let leaf_id = seed_sibling_file(&temporary, &host, &mount, &views, payload).await;

        let boundary_a = "00000000-0000-7000-8000-000000000001".to_string();
        let boundary_b = "00000000-0000-7000-8000-000000000002".to_string();
        let request = |boundary: &str, name: &str| DerivedMount {
            boundary_id: boundary.into(),
            parent: OccurrenceId::ROOT,
            name: name.into(),
            plan: DerivedPlan {
                format: 1,
                bytes: name.as_bytes().to_vec(),
                digest: "a".repeat(64),
                root: DerivedDirectory {
                    key: name.as_bytes().to_vec(),
                },
            },
        };
        let gen_a1 = mount
            .prepare_derived(request(&boundary_a, "view-a"))
            .await
            .unwrap();
        let gen_b1 = mount
            .prepare_derived(request(&boundary_b, "view-b"))
            .await
            .unwrap();
        let mut recent = request(&id(), "recent");
        recent.plan.bytes = b"empty-recent".to_vec();
        let recent_empty = mount.prepare_derived(recent.clone()).await.unwrap();
        for next in [&gen_a1, &gen_b1, &recent_empty] {
            settle_switch(
                mount.inner.catalog.clone(),
                GenerationSwitch {
                    operation_id: id(),
                    next: next.clone(),
                    expected: None,
                },
            )
            .await
            .unwrap();
        }
        let head_1 = host
            .platform()
            .item_state(&space)
            .await
            .unwrap()
            .change_head;
        #[cfg(target_os = "macos")]
        let info = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: mount_id.clone(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap();

        *mount
            .inner
            .test_derived_switch
            .lock()
            .expect("test derived switch") = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        let mut failures = mount.derived_failure();
        assert!(failures.borrow().is_none());

        views.fail_a.store(true, Ordering::SeqCst);
        let space_write_2 = space.clone();
        let leaf_write_2 = leaf_id.clone();
        host.owner()
            .storage_write(move |store| {
                Box::pin(async move {
                    store
                        .item_mutate(
                            &space_write_2,
                            &id(),
                            None,
                            &[ItemMutation::SetTitle {
                                item: ItemRef::Id(leaf_write_2),
                                title: "write-2".into(),
                            }],
                        )
                        .await
                        .map_err(|error| weft_core::ConnectError::internal(error.to_string()))
                })
            })
            .await
            .unwrap();
        let head_2 = host
            .platform()
            .item_state(&space)
            .await
            .unwrap()
            .change_head;
        assert!(head_2 > head_1);

        // A cannot finish until B publishes from the same change notification.
        tokio::time::timeout(Duration::from_secs(5), async {
            views.a_started.notified().await;
            loop {
                let rows = mount
                    .inner
                    .catalog
                    .derived_generations(&mount_id)
                    .await
                    .unwrap();
                if rows.iter().any(|row| {
                    row.boundary_id == boundary_b
                        && row.phase == DerivedPhase::Current
                        && row.binding.input.version.change_head == head_2
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("healthy sibling B must refresh without another write or wakeup");
        assert!(failures.borrow().is_none());

        // The private directory is explicitly published by its product owner.
        // Both updates must settle while the background view remains paused.
        let mut populated = recent.clone();
        populated.plan.bytes = b"populated-recent".to_vec();
        let mounted = &mount;
        let mounted_id = &mount_id;
        let publish_recent = |request: DerivedMount| async move {
            let previous = mounted
                .inner
                .catalog
                .applied_lookup(mounted_id, request.parent, &request.name)
                .await
                .unwrap()
                .unwrap();
            mounted
                .publish_derived(id(), request, Some(previous.stamp()))
                .await
        };
        let mut publication = Box::pin(publish_recent(populated));
        let receipt = match tokio::time::timeout(Duration::from_secs(5), &mut publication).await {
            Ok(result) => result.unwrap(),
            Err(_) => {
                views.finish_a.notify_one();
                tokio::time::timeout(Duration::from_secs(5), publication)
                    .await
                    .expect("private directory still blocked after releasing the background view")
                    .unwrap();
                panic!("the private directory publication waited for the background view");
            }
        };
        assert_eq!(receipt.request.next.boundary_id, recent.boundary_id);
        assert_eq!(receipt.request.next.nodes, 1);
        #[cfg(target_os = "macos")]
        assert_eq!(
            read_view_leaf(
                &mount,
                &info.session,
                &info.root,
                "recent",
                &format!("leaf-{head_2}.bin")
            )
            .await,
            payload
        );
        let emptied = tokio::time::timeout(Duration::from_secs(5), publish_recent(recent))
            .await
            .expect("the private directory could not be emptied during background refresh")
            .unwrap();
        assert_eq!(emptied.request.next.nodes, 0);
        assert_ne!(
            emptied.request.next.generation_id,
            receipt.request.next.generation_id
        );
        views.finish_a.notify_one();
        tokio::time::timeout(Duration::from_secs(5), failures.changed())
            .await
            .expect("A's failure should be reported after release")
            .unwrap();

        let rows = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap();
        let row_a = rows
            .iter()
            .find(|row| row.boundary_id == boundary_a && row.phase == DerivedPhase::Current)
            .unwrap();
        let row_b = rows
            .iter()
            .find(|row| row.boundary_id == boundary_b && row.phase == DerivedPhase::Current)
            .unwrap();
        assert_eq!(row_a.binding.generation_id, gen_a1.generation_id);
        assert_eq!(row_a.binding.input.version.change_head, head_1);
        assert_ne!(row_b.binding.generation_id, gen_b1.generation_id);
        assert_eq!(row_b.binding.input.version.change_head, head_2);

        #[cfg(target_os = "macos")]
        assert_eq!(
            read_view_leaf(
                &mount,
                &info.session,
                &info.root,
                "view-a",
                &format!("leaf-{head_1}.bin")
            )
            .await,
            payload
        );
        #[cfg(target_os = "macos")]
        assert_eq!(
            read_view_leaf(
                &mount,
                &info.session,
                &info.root,
                "view-b",
                &format!("leaf-{head_2}.bin")
            )
            .await,
            payload
        );
        assert!(
            matches!(
                failures.borrow().as_ref(),
                Some(Error::Catalog(CatalogError::Unsupported))
            ),
            "B's success must not clear A's active failure: {:?}",
            *failures.borrow()
        );
        assert_eq!(views.a_plan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(views.b_plan_calls.load(Ordering::SeqCst), 1);

        // Scheduler must stay idle without spinning on A, even across a spurious wakeup.
        tokio::time::sleep(Duration::from_millis(60)).await;
        mount.inner.wake.notify_one();
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(views.a_plan_calls.load(Ordering::SeqCst), 1);
        assert!(matches!(
            failures.borrow().as_ref(),
            Some(Error::Catalog(CatalogError::Unsupported))
        ));

        // Explicit MountHost::refresh_derived still clears derived_blocked and surfaces Err.
        assert!(matches!(
            mount.refresh_derived().await,
            Err(Error::Catalog(CatalogError::Unsupported))
        ));
        assert_eq!(views.a_plan_calls.load(Ordering::SeqCst), 2);
        assert!(matches!(
            failures.borrow().as_ref(),
            Some(Error::Catalog(CatalogError::Unsupported))
        ));

        // Apply a new write where A succeeds; both views refresh and derived_failure clears.
        views.fail_a.store(false, Ordering::SeqCst);
        let space_write_3 = space.clone();
        let leaf_write_3 = leaf_id.clone();
        host.owner()
            .storage_write(move |store| {
                Box::pin(async move {
                    store
                        .item_mutate(
                            &space_write_3,
                            &id(),
                            None,
                            &[ItemMutation::SetTitle {
                                item: ItemRef::Id(leaf_write_3),
                                title: "write-3".into(),
                            }],
                        )
                        .await
                        .map_err(|error| weft_core::ConnectError::internal(error.to_string()))
                })
            })
            .await
            .unwrap();
        let head_3 = host
            .platform()
            .item_state(&space)
            .await
            .unwrap()
            .change_head;
        assert!(head_3 > head_2);

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rows = mount
                    .inner
                    .catalog
                    .derived_generations(&mount_id)
                    .await
                    .unwrap();
                let a_ready = rows.iter().filter(|r| r.boundary_id == boundary_a).count() == 1
                    && rows.iter().any(|r| {
                        r.boundary_id == boundary_a
                            && r.phase == DerivedPhase::Current
                            && r.binding.input.version.change_head == head_3
                    });
                let b_ready = rows.iter().filter(|r| r.boundary_id == boundary_b).count() == 1
                    && rows.iter().any(|r| {
                        r.boundary_id == boundary_b
                            && r.phase == DerivedPhase::Current
                            && r.binding.input.version.change_head == head_3
                    });
                if a_ready && b_ready && failures.borrow().is_none() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("A must recover and clear derived_failure on the next write");

        #[cfg(target_os = "macos")]
        assert_eq!(
            read_view_leaf(
                &mount,
                &info.session,
                &info.root,
                "view-a",
                &format!("leaf-{head_3}.bin")
            )
            .await,
            payload
        );
        assert!(failures.borrow().is_none());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(views.a_plan_calls.load(Ordering::SeqCst), 3);

        #[cfg(target_os = "macos")]
        mount.detach(info.session).await.unwrap();
        host.close().await.unwrap();
    }
    struct PausedPreparation {
        refresh: AtomicBool,
        stale: bool,
        root_pages: AtomicUsize,
        second_page: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    // The extra Arc models data retained by a single refresh, even when
    // the product cannot provide a pinned snapshot on this attempt.
    struct ScopedPreparation(Arc<PausedPreparation>);

    impl weft_mount_catalog::DerivedRefreshPins for ScopedPreparation {
        fn pin(&mut self) -> DerivedFuture<'_, Option<weft_mount_catalog::DerivedSnapshot<'_>>> {
            Box::pin(async { Ok(None) })
        }
    }

    impl DerivedNamespace for ScopedPreparation {
        fn refresh_pins<'a>(
            &'a self,
            _plan: &'a DerivedPlan,
            _space: &'a ItemSpaceKey,
        ) -> Option<Box<dyn weft_mount_catalog::DerivedRefreshPins + 'a>> {
            assert!(self.0.refresh.load(Ordering::SeqCst));
            Some(Box::new(Self(self.0.clone())))
        }

        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            input: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            self.0.prepare(plan, input)
        }

        fn page<'a>(
            &'a self,
            binding: &'a DerivedBinding,
            directory: &'a DerivedDirectory,
            after: &'a str,
            limit: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            self.0.page(binding, directory, after, limit)
        }
    }

    impl DerivedNamespace for PausedPreparation {
        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            _input: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            Box::pin(async move { Ok(plan.clone()) })
        }

        fn page<'a>(
            &'a self,
            binding: &'a DerivedBinding,
            directory: &'a DerivedDirectory,
            after: &'a str,
            _limit: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            Box::pin(async move {
                if self.refresh.load(Ordering::SeqCst) && *directory == binding.plan.root {
                    let page = self.root_pages.fetch_add(1, Ordering::SeqCst);
                    if page == 1 {
                        assert_eq!(after, "second");
                        // The first page's candidate entries already committed.
                        self.second_page.notify_one();
                        self.resume.notified().await;
                        if self.stale {
                            return Err(CatalogError::StaleDirectory);
                        }
                    }
                    if after.is_empty() || after == "second" {
                        let (name, through) = if after.is_empty() {
                            ("first-child", "second")
                        } else {
                            ("second-child", "last")
                        };
                        let key = name.as_bytes().to_vec();
                        return Ok(DerivedPage {
                            entries: vec![DerivedEntry {
                                identity: key.clone(),
                                name: name.into(),
                                target: DerivedTarget::Directory(DerivedDirectory { key }),
                                mtime_ns: None,
                            }],
                            through: through.into(),
                            has_more: true,
                        });
                    }
                }
                Ok(DerivedPage {
                    entries: Vec::new(),
                    through: after.into(),
                    has_more: false,
                })
            })
        }
    }

    async fn pause_preparation_at_unmount(stale: bool) {
        const WAIT: Duration = Duration::from_secs(5);
        let view = Arc::new(PausedPreparation {
            refresh: AtomicBool::new(false),
            stale,
            root_pages: AtomicUsize::new(0),
            second_page: tokio::sync::Notify::new(),
            resume: tokio::sync::Notify::new(),
        });
        let (_temporary, host, mount) =
            open_derived_mount(Arc::new(ScopedPreparation(view.clone()))).await;
        let config = &mount.inner.options.catalog;
        let catalog = &mount.inner.catalog;
        let mount_id = &config.mount_id;
        let boundary = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "date-type".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"date-type".to_vec(),
                digest: "a".repeat(64),
                root: DerivedDirectory {
                    key: b"date-type".to_vec(),
                },
            },
        };
        let initial = mount.prepare_derived(boundary.clone()).await.unwrap();
        settle_switch(
            catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: initial.clone(),
                expected: None,
            },
        )
        .await
        .unwrap();
        *mount.inner.test_derived_switch.lock().unwrap() = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        view.refresh.store(true, Ordering::SeqCst);
        let space = config.space.clone();
        let root = config.root_item_id.clone();
        host.owner()
            .storage_write(move |store| {
                Box::pin(async move {
                    store
                        .item_mutate(
                            &space,
                            &id(),
                            None,
                            &[ItemMutation::SetTitle {
                                item: ItemRef::Id(root),
                                title: "Trigger refresh".into(),
                            }],
                        )
                        .await
                        .map_err(|error| weft_core::ConnectError::internal(error.to_string()))
                })
            })
            .await
            .unwrap();
        tokio::time::timeout(WAIT, view.second_page.notified())
            .await
            .expect("the background refresh should reach its second page");
        let candidate = catalog
            .derived_generations(mount_id)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.phase == DerivedPhase::Preparing)
            .expect("the first batch must belong to an unpublished preparation");
        assert_eq!(candidate.boundary_id, boundary.boundary_id);
        assert_eq!(Arc::strong_count(&view), 3);
        let mut parking = Box::pin(mount.prepare_unmount());
        assert!(futures::poll!(&mut parking).is_pending());
        view.resume.notify_one();
        tokio::time::timeout(WAIT, parking).await.unwrap().unwrap();

        assert_eq!(Arc::strong_count(&view), 2);
        assert_eq!(view.root_pages.load(Ordering::SeqCst), 2);
        let rows = catalog.derived_generations(mount_id).await.unwrap();
        assert!(rows.iter().any(|row| {
            row.phase == DerivedPhase::Released
                && row.binding.generation_id == candidate.binding.generation_id
        }));
        assert_eq!(
            catalog
                .applied_lookup(mount_id, boundary.parent, &boundary.name)
                .await
                .unwrap()
                .unwrap()
                .canonical_item_id,
            initial.generation_id
        );
        assert!(
            catalog
                .pending_generations(mount_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(mount.derived_failure().borrow().is_none());
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn preparing_unmount_stops_a_derived_candidate_between_batches() {
        pause_preparation_at_unmount(false).await;
    }

    #[tokio::test]
    async fn preparing_unmount_skips_retry_of_a_stale_derived_candidate() {
        pause_preparation_at_unmount(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn publish_derived_rule_hotswap_switches_atomically_is_idempotent_and_preserves_open_old_handle()
     {
        struct RuleHotSwapNamespace {
            v1_item: (String, ItemFile),
            v2_item: (String, ItemFile),
            compile_calls: AtomicUsize,
        }

        impl DerivedNamespace for RuleHotSwapNamespace {
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _input: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                self.compile_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { Ok(plan.clone()) })
            }

            fn page<'a>(
                &'a self,
                binding: &'a DerivedBinding,
                directory: &'a DerivedDirectory,
                _after: &'a str,
                _limit: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                Box::pin(async move {
                    assert_eq!(directory, &binding.plan.root);
                    let entries = match binding.plan.bytes.as_slice() {
                        b"rule-v1" => vec![DerivedEntry {
                            identity: b"v1-alpha".to_vec(),
                            name: "v1-alpha.bin".into(),
                            target: DerivedTarget::File {
                                canonical_item_id: self.v1_item.0.clone(),
                                file: self.v1_item.1.clone(),
                            },
                            mtime_ns: Some(1_700_000_001_000_000_000),
                        }],
                        b"rule-v2" => vec![
                            DerivedEntry {
                                identity: b"v2-renamed".to_vec(),
                                name: "v2-renamed.bin".into(),
                                target: DerivedTarget::File {
                                    canonical_item_id: self.v2_item.0.clone(),
                                    file: self.v2_item.1.clone(),
                                },
                                mtime_ns: Some(1_700_000_002_000_000_000),
                            },
                            DerivedEntry {
                                identity: b"v2-extra".to_vec(),
                                name: "v2-extra.bin".into(),
                                target: DerivedTarget::File {
                                    canonical_item_id: self.v1_item.0.clone(),
                                    file: self.v1_item.1.clone(),
                                },
                                mtime_ns: Some(1_700_000_003_000_000_000),
                            },
                        ],
                        _ => Vec::new(),
                    };
                    Ok(DerivedPage {
                        entries,
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        // Open a temporary library and seed two distinct CAS-backed items.
        let temporary = tempfile::tempdir().unwrap();
        let host = FileHost::initialize(Config {
            data_root: temporary.path().join("library"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                provider_capacity: Default::default(),
                max_staging_bytes: 1024 * 1024,
            },
        })
        .await
        .unwrap();
        let space = ItemSpaceKey {
            app_id: "rule-hotswap-test".into(),
            workspace_id: id(),
        };
        let payload_v1 = b"rule v1 immutable snapshot payload";
        let payload_v2 = b"rule v2 hot-swapped payload";
        let p1 = temporary.path().join("v1.bin");
        let p2 = temporary.path().join("v2.bin");
        std::fs::write(&p1, payload_v1).unwrap();
        std::fs::write(&p2, payload_v2).unwrap();
        let b1 = host.files().import_file(&p1).await.unwrap();
        let b2 = host.files().import_file(&p2).await.unwrap();
        let f1 = ItemFile {
            hash: b1.hash,
            size: b1.size,
            media_type: "application/octet-stream".into(),
        };
        let f2 = ItemFile {
            hash: b2.hash,
            size: b2.size,
            media_type: "application/octet-stream".into(),
        };
        let seeded = host
            .platform()
            .item_mutate(
                &space,
                &id(),
                None,
                &[
                    ItemMutation::Create {
                        types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        title: "Root".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        types: vec![],
                        temp_id: "v1".into(),
                        kind: ItemContentKind::File,
                        title: "v1".into(),
                        properties: Default::default(),
                        file: Some(f1.clone()),
                    },
                    ItemMutation::Create {
                        types: vec![],
                        temp_id: "v2".into(),
                        kind: ItemContentKind::File,
                        title: "v2".into(),
                        properties: Default::default(),
                        file: Some(f2.clone()),
                    },
                ],
            )
            .await
            .unwrap();
        let namespace = Arc::new(RuleHotSwapNamespace {
            v1_item: (seeded.created_items["v1"].clone(), f1),
            v2_item: (seeded.created_items["v2"].clone(), f2),
            compile_calls: AtomicUsize::new(0),
        });
        let mount = host
            .initialize_mount(MountOptions {
                filesystem_type: wire::FileSystemType::parse("weftfs".into()).unwrap(),
                derived_namespace: Some(namespace.clone()),
                catalog: MountConfig {
                    mount_id: id(),
                    space,
                    root_item_id: seeded.created_items["root"].clone(),
                    max_realized_entries: 1000,
                },
                cache: Default::default(),
                writeback: weft_writeback::Limits {
                    max_dirty_bytes: 4 * 1024 * 1024,
                    max_sessions: 16,
                    max_operations_per_session: 128,
                },
                uid: 501,
                gid: 20,
                volume_name: "Rule hotswap".into(),
                remote: None,
            })
            .await
            .unwrap();
        *mount
            .inner
            .test_derived_switch
            .lock()
            .expect("test derived switch") = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let boundary_id = id();
        let req_v1 = DerivedMount {
            boundary_id: boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "rules-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"rule-v1".to_vec(),
                digest: "1".repeat(64),
                root: DerivedDirectory {
                    key: b"rules-root".to_vec(),
                },
            },
        };
        let pub_v1 = mount
            .publish_derived(id(), req_v1.clone(), None)
            .await
            .unwrap();
        assert_eq!(pub_v1.phase, GenerationPublicationPhase::Settled);
        let gen1_id = pub_v1.request.next.generation_id.clone();

        // Open an active read handle on v1-alpha.bin BEFORE hot-swapping the rule.
        #[cfg(target_os = "macos")]
        let (info, old_view, old_file, old_handle) = {
            let info = mount
                .bootstrap(wire::BootstrapRequest {
                    mount_id: mount_id.clone(),
                    process: extension_process_identity(std::process::id(), id()).unwrap(),
                })
                .await
                .unwrap();
            let root = item_target(&info.session, &info.root);
            let old_view = mount
                .lookup(wire::LookupRequest {
                    target: root,
                    name: "rules-view".into(),
                })
                .await
                .unwrap();
            let old_file = mount
                .lookup(wire::LookupRequest {
                    target: item_target(&info.session, &old_view),
                    name: "v1-alpha.bin".into(),
                })
                .await
                .unwrap();
            let opened = mount
                .open(wire::OpenRequest {
                    target: item_target(&info.session, &old_file),
                    handle_id: id(),
                    mode: wire::OpenMode::Read,
                })
                .await
                .unwrap();
            let old_handle = wire::HandleRequest {
                session: info.session.clone(),
                handle_id: opened.handle_id,
            };
            let initial_bytes = mount
                .read(wire::ReadRequest {
                    handle: old_handle.clone(),
                    offset: 0,
                    length: 128,
                })
                .await
                .unwrap()
                .data;
            assert_eq!(initial_bytes, payload_v1);
            (info, old_view, old_file, old_handle)
        };

        // Hot-swap rule: same boundary_id, parent, name, plan.root, plan.format, NEW plan.digest.
        let old_stamp = mount
            .inner
            .catalog
            .applied_lookup(&mount_id, OccurrenceId::ROOT, "rules-view")
            .await
            .unwrap()
            .unwrap()
            .stamp();
        let req_v2 = DerivedMount {
            boundary_id: boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "rules-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"rule-v2".to_vec(),
                digest: "2".repeat(64),
                root: DerivedDirectory {
                    key: b"rules-root".to_vec(),
                },
            },
        };
        let swap_op_id = id();
        let pub_v2 = mount
            .publish_derived(swap_op_id.clone(), req_v2.clone(), Some(old_stamp))
            .await
            .unwrap();
        assert_eq!(pub_v2.phase, GenerationPublicationPhase::Settled);
        assert_ne!(pub_v2.request.next.generation_id, gen1_id);
        let compiles_after_swap = namespace.compile_calls.load(Ordering::SeqCst);

        // Idempotent replay with the same operation_id returns the exact settled receipt without compiling.
        let replayed = mount
            .publish_derived(swap_op_id.clone(), req_v2.clone(), Some(old_stamp))
            .await
            .unwrap();
        assert_eq!(replayed, pub_v2);
        assert_eq!(
            namespace.compile_calls.load(Ordering::SeqCst),
            compiles_after_swap
        );

        // Reusing operation_id with a different plan digest MUST conflict.
        let mut conflicting = req_v2.clone();
        conflicting.plan.digest = "3".repeat(64);
        assert!(matches!(
            mount
                .publish_derived(swap_op_id, conflicting, Some(old_stamp))
                .await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));

        // Fresh catalog lookup/readdir sees only v2 names.
        let public_v2 = mount
            .inner
            .catalog
            .lookup(&mount_id, OccurrenceId::ROOT, "rules-view")
            .await
            .unwrap();
        let v2_names: Vec<String> = mount
            .inner
            .catalog
            .page(&mount_id, public_v2.occurrence_id, "", 32)
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(v2_names, vec!["v2-renamed.bin", "v2-extra.bin"]);
        assert!(matches!(
            mount
                .inner
                .catalog
                .lookup(&mount_id, public_v2.occurrence_id, "v1-alpha.bin")
                .await,
            Err(CatalogError::NotFound)
        ));

        #[cfg(target_os = "macos")]
        {
            // Fresh MountService lookup/readdir/open exposes the new v2 names & bytes.
            let root = item_target(&info.session, &info.root);
            let new_view = mount
                .lookup(wire::LookupRequest {
                    target: root,
                    name: "rules-view".into(),
                })
                .await
                .unwrap();
            let page = mount
                .page(wire::PageRequest {
                    target: item_target(&info.session, &new_view),
                    through: String::new(),
                    limit: 32,
                    lease_id: None,
                    include_dots: false,
                })
                .await
                .unwrap();
            let names: Vec<_> = page.entries.iter().map(|e| e.entry.name.as_str()).collect();
            assert_eq!(names, vec!["v2-renamed.bin", "v2-extra.bin"]);
            assert!(
                mount
                    .lookup(wire::LookupRequest {
                        target: item_target(&info.session, &new_view),
                        name: "v1-alpha.bin".into(),
                    })
                    .await
                    .is_err()
            );
            let new_file = mount
                .lookup(wire::LookupRequest {
                    target: item_target(&info.session, &new_view),
                    name: "v2-renamed.bin".into(),
                })
                .await
                .unwrap();
            let new_open = mount
                .open(wire::OpenRequest {
                    target: item_target(&info.session, &new_file),
                    handle_id: id(),
                    mode: wire::OpenMode::Read,
                })
                .await
                .unwrap();
            let new_handle = wire::HandleRequest {
                session: info.session.clone(),
                handle_id: new_open.handle_id,
            };
            let new_bytes = mount
                .read(wire::ReadRequest {
                    handle: new_handle.clone(),
                    offset: 0,
                    length: 128,
                })
                .await
                .unwrap()
                .data;
            assert_eq!(new_bytes, payload_v2);
            MountService::close(mount.as_ref(), new_handle)
                .await
                .unwrap();
            mount
                .reclaim(wire::ReclaimRequest {
                    target: item_target(&info.session, &new_file),
                    retain_id: new_file.retain_id.unwrap(),
                })
                .await
                .unwrap();
            mount
                .reclaim(wire::ReclaimRequest {
                    target: item_target(&info.session, &new_view),
                    retain_id: new_view.retain_id.unwrap(),
                })
                .await
                .unwrap();

            // Already-open handle on v1-alpha.bin STILL reads its old generation snapshot cleanly!
            let old_bytes_after_swap = mount
                .read(wire::ReadRequest {
                    handle: old_handle.clone(),
                    offset: 0,
                    length: 128,
                })
                .await
                .unwrap()
                .data;
            assert_eq!(old_bytes_after_swap, payload_v1);
            let gens_while_held = mount
                .inner
                .catalog
                .derived_generations(&mount_id)
                .await
                .unwrap();
            assert!(gens_while_held.iter().any(|g| {
                g.binding.generation_id == gen1_id && g.phase == DerivedPhase::Retiring
            }));

            // Close old handle, reclaim old vnodes, and verify Gen 1 retires & prunes cleanly!
            MountService::close(mount.as_ref(), old_handle)
                .await
                .unwrap();
            mount
                .reclaim(wire::ReclaimRequest {
                    target: item_target(&info.session, &old_file),
                    retain_id: old_file.retain_id.unwrap(),
                })
                .await
                .unwrap();
            mount
                .reclaim(wire::ReclaimRequest {
                    target: item_target(&info.session, &old_view),
                    retain_id: old_view.retain_id.unwrap(),
                })
                .await
                .unwrap();
            mount.inner.retire_derived().await.unwrap();
            let gens_after_close = mount
                .inner
                .catalog
                .derived_generations(&mount_id)
                .await
                .unwrap();
            assert_eq!(gens_after_close.len(), 1);
            assert_eq!(
                gens_after_close[0].binding.generation_id,
                pub_v2.request.next.generation_id
            );
            assert_eq!(gens_after_close[0].phase, DerivedPhase::Current);

            mount.detach(info.session).await.unwrap();
        }
        host.close().await.unwrap();
    }

    #[cfg(target_os = "macos")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retiring_generation_keeps_header_while_raw_file_inside_shared_subtree_is_retained() {
        struct SharedDirNs {
            item: (String, ItemFile),
        }
        impl DerivedNamespace for SharedDirNs {
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _input: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                Box::pin(async move { Ok(plan.clone()) })
            }
            fn page<'a>(
                &'a self,
                binding: &'a DerivedBinding,
                directory: &'a DerivedDirectory,
                _after: &'a str,
                _limit: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                Box::pin(async move {
                    let entries = if directory == &binding.plan.root {
                        vec![DerivedEntry {
                            identity: b"shared".to_vec(),
                            name: "shared".into(),
                            target: DerivedTarget::Directory(DerivedDirectory {
                                key: b"shared".to_vec(),
                            }),
                            mtime_ns: Some(1_700_000_000_000_000_000),
                        }]
                    } else {
                        vec![DerivedEntry {
                            identity: b"leaf".to_vec(),
                            name: "leaf.bin".into(),
                            target: DerivedTarget::File {
                                canonical_item_id: self.item.0.clone(),
                                file: self.item.1.clone(),
                            },
                            mtime_ns: Some(1_700_000_000_000_000_000),
                        }]
                    };
                    Ok(DerivedPage {
                        entries,
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        let temporary = tempfile::tempdir().unwrap();
        let host = FileHost::initialize(Config {
            data_root: temporary.path().join("library"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                provider_capacity: Default::default(),
                max_staging_bytes: 1024 * 1024,
            },
        })
        .await
        .unwrap();
        let space = ItemSpaceKey {
            app_id: "retire-raw-in-shared".into(),
            workspace_id: id(),
        };
        let payload = b"raw file retained inside shared subtree";
        let path = temporary.path().join("leaf.bin");
        std::fs::write(&path, payload).unwrap();
        let blob = host.files().import_file(&path).await.unwrap();
        let file = ItemFile {
            hash: blob.hash,
            size: blob.size,
            media_type: "application/octet-stream".into(),
        };
        let seeded = host
            .platform()
            .item_mutate(
                &space,
                &id(),
                None,
                &[
                    ItemMutation::Create {
                        types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        title: "Root".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        types: vec![],
                        temp_id: "leaf".into(),
                        kind: ItemContentKind::File,
                        title: "leaf".into(),
                        properties: Default::default(),
                        file: Some(file.clone()),
                    },
                ],
            )
            .await
            .unwrap();
        let mount = host
            .initialize_mount(MountOptions {
                filesystem_type: wire::FileSystemType::parse("weftfs".into()).unwrap(),
                derived_namespace: Some(Arc::new(SharedDirNs {
                    item: (seeded.created_items["leaf"].clone(), file),
                })),
                catalog: MountConfig {
                    mount_id: id(),
                    space,
                    root_item_id: seeded.created_items["root"].clone(),
                    max_realized_entries: 1000,
                },
                cache: Default::default(),
                writeback: weft_writeback::Limits {
                    max_dirty_bytes: 4 * 1024 * 1024,
                    max_sessions: 16,
                    max_operations_per_session: 128,
                },
                uid: 501,
                gid: 20,
                volume_name: "Retire raw".into(),
                remote: None,
            })
            .await
            .unwrap();
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let req = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"shared-v1".to_vec(),
                digest: "a".repeat(64),
                root: DerivedDirectory {
                    key: b"root".to_vec(),
                },
            },
        };
        let root1 = mount.prepare_derived(req.clone()).await.unwrap();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: root1.clone(),
                expected: None,
            },
        )
        .await
        .unwrap();

        let info = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: mount_id.clone(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap();
        let g1_view = mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &info.root),
                name: "view".into(),
            })
            .await
            .unwrap();
        let g1_shared = mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &g1_view),
                name: "shared".into(),
            })
            .await
            .unwrap();
        let g1_leaf = mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &g1_shared),
                name: "leaf.bin".into(),
            })
            .await
            .unwrap();
        assert!(
            weft_mount_catalog::shared_occurrence_ordinal(OccurrenceId(
                g1_leaf.entry.occurrence_id
            ))
            .is_none()
        );
        // Drop both directory vnodes so ONLY the raw G1 leaf vnode is retained.
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(&info.session, &g1_shared),
                retain_id: g1_shared.retain_id.unwrap(),
            })
            .await
            .unwrap();
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(&info.session, &g1_view),
                retain_id: g1_view.retain_id.unwrap(),
            })
            .await
            .unwrap();

        // Build G2 via partial refresh sharing G1's `shared` directory, then switch to G2!
        let gen1 = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap()
            .into_iter()
            .find(|g| g.phase == DerivedPhase::Current)
            .unwrap();
        let cand2 = mount
            .inner
            .catalog
            .begin_derived(&mount_id, &req)
            .await
            .unwrap();
        let dirty = std::collections::BTreeSet::from([b"root".to_vec()]);
        let root2 = mount
            .inner
            .catalog
            .complete_derived_with_reuse(
                &mount_id,
                &cand2.binding,
                &cand2.binding.plan,
                Some((&gen1.binding, &dirty)),
            )
            .await
            .unwrap();
        let old_stamp = mount
            .inner
            .catalog
            .applied_lookup(&mount_id, OccurrenceId::ROOT, "view")
            .await
            .unwrap()
            .unwrap()
            .stamp();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: root2.clone(),
                expected: Some(old_stamp),
            },
        )
        .await
        .unwrap();

        // Run retirement repeatedly while G1's raw leaf vnode is retained.
        while mount.inner.retire_derived().await.unwrap() {}
        let gens = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap();
        assert!(
            gens.iter().any(|g| {
                g.binding.generation_id == root1.generation_id && g.phase == DerivedPhase::Retiring
            }),
            "G1 header must remain Retiring while its raw file inside a shared subtree is held"
        );
        // Opening and reading the retained raw G1 file MUST still succeed!
        assert_eq!(
            mount
                .get(item_target(&info.session, &g1_leaf))
                .await
                .unwrap()
                .entry
                .occurrence_id,
            g1_leaf.entry.occurrence_id
        );
        let opened = mount
            .open(wire::OpenRequest {
                target: item_target(&info.session, &g1_leaf),
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap();
        let handle = wire::HandleRequest {
            session: info.session.clone(),
            handle_id: opened.handle_id,
        };
        let bytes = mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset: 0,
                length: 128,
            })
            .await
            .unwrap()
            .data;
        assert_eq!(bytes, payload);
        MountService::close(mount.as_ref(), handle).await.unwrap();

        // Reclaiming G1's raw leaf lets G1 retire cleanly into a slab while G2 keeps reading.
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(&info.session, &g1_leaf),
                retain_id: g1_leaf.retain_id.unwrap(),
            })
            .await
            .unwrap();
        while mount.inner.retire_derived().await.unwrap() {}
        let gens_after = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap();
        assert_eq!(gens_after.len(), 1);
        assert_eq!(gens_after[0].binding.generation_id, root2.generation_id);
        mount.detach(info.session).await.unwrap();
        host.close().await.unwrap();
    }

    #[cfg(target_os = "macos")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn retiring_generation_keeps_backing_edges_while_tagged_shared_file_is_retained() {
        struct DropSharedNs {
            item: (String, ItemFile),
            include_shared: AtomicBool,
        }
        impl DerivedNamespace for DropSharedNs {
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _input: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                Box::pin(async move { Ok(plan.clone()) })
            }
            fn page<'a>(
                &'a self,
                binding: &'a DerivedBinding,
                directory: &'a DerivedDirectory,
                _after: &'a str,
                _limit: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                Box::pin(async move {
                    let entries = if directory == &binding.plan.root {
                        if self.include_shared.load(Ordering::SeqCst) {
                            vec![DerivedEntry {
                                identity: b"shared".to_vec(),
                                name: "shared".into(),
                                target: DerivedTarget::Directory(DerivedDirectory {
                                    key: b"shared".to_vec(),
                                }),
                                mtime_ns: Some(1_700_000_000_000_000_000),
                            }]
                        } else {
                            Vec::new()
                        }
                    } else {
                        vec![DerivedEntry {
                            identity: b"leaf".to_vec(),
                            name: "leaf.bin".into(),
                            target: DerivedTarget::File {
                                canonical_item_id: self.item.0.clone(),
                                file: self.item.1.clone(),
                            },
                            mtime_ns: Some(1_700_000_000_000_000_000),
                        }]
                    };
                    Ok(DerivedPage {
                        entries,
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        let temporary = tempfile::tempdir().unwrap();
        let host = FileHost::initialize(Config {
            data_root: temporary.path().join("library"),
            log_filter: "off".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                provider_capacity: Default::default(),
                max_staging_bytes: 1024 * 1024,
            },
        })
        .await
        .unwrap();
        let space = ItemSpaceKey {
            app_id: "retire-tagged-shared".into(),
            workspace_id: id(),
        };
        let payload = b"tagged shared file pins backing slice";
        let path = temporary.path().join("leaf.bin");
        std::fs::write(&path, payload).unwrap();
        let blob = host.files().import_file(&path).await.unwrap();
        let file = ItemFile {
            hash: blob.hash,
            size: blob.size,
            media_type: "application/octet-stream".into(),
        };
        let seeded = host
            .platform()
            .item_mutate(
                &space,
                &id(),
                None,
                &[
                    ItemMutation::Create {
                        types: vec![weft_storage::items::DIRECTORY_TYPE.into()],
                        temp_id: "root".into(),
                        kind: ItemContentKind::Metadata,
                        title: "Root".into(),
                        properties: Default::default(),
                        file: None,
                    },
                    ItemMutation::Create {
                        types: vec![],
                        temp_id: "leaf".into(),
                        kind: ItemContentKind::File,
                        title: "leaf".into(),
                        properties: Default::default(),
                        file: Some(file.clone()),
                    },
                ],
            )
            .await
            .unwrap();
        let ns = Arc::new(DropSharedNs {
            item: (seeded.created_items["leaf"].clone(), file),
            include_shared: AtomicBool::new(true),
        });
        let mount = host
            .initialize_mount(MountOptions {
                filesystem_type: wire::FileSystemType::parse("weftfs".into()).unwrap(),
                derived_namespace: Some(ns.clone()),
                catalog: MountConfig {
                    mount_id: id(),
                    space,
                    root_item_id: seeded.created_items["root"].clone(),
                    max_realized_entries: 1000,
                },
                cache: Default::default(),
                writeback: weft_writeback::Limits {
                    max_dirty_bytes: 4 * 1024 * 1024,
                    max_sessions: 16,
                    max_operations_per_session: 128,
                },
                uid: 501,
                gid: 20,
                volume_name: "Retire tagged".into(),
                remote: None,
            })
            .await
            .unwrap();
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let req = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"shared-v1".to_vec(),
                digest: "b".repeat(64),
                root: DerivedDirectory {
                    key: b"root".to_vec(),
                },
            },
        };
        // G1 -> G2 (partial refresh sharing `shared`), then retire & prune G1 into a slab.
        let root1 = mount.prepare_derived(req.clone()).await.unwrap();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: root1,
                expected: None,
            },
        )
        .await
        .unwrap();
        let gen1 = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap()
            .into_iter()
            .find(|g| g.phase == DerivedPhase::Current)
            .unwrap();
        let cand2 = mount
            .inner
            .catalog
            .begin_derived(&mount_id, &req)
            .await
            .unwrap();
        let dirty = std::collections::BTreeSet::from([b"root".to_vec()]);
        let root2 = mount
            .inner
            .catalog
            .complete_derived_with_reuse(
                &mount_id,
                &cand2.binding,
                &cand2.binding.plan,
                Some((&gen1.binding, &dirty)),
            )
            .await
            .unwrap();
        let stamp1 = mount
            .inner
            .catalog
            .applied_lookup(&mount_id, OccurrenceId::ROOT, "view")
            .await
            .unwrap()
            .unwrap()
            .stamp();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: root2.clone(),
                expected: Some(stamp1),
            },
        )
        .await
        .unwrap();
        while mount.inner.retire_derived().await.unwrap() {}

        // Retain ONLY G2's tagged shared leaf.bin vnode (reclaim directories).
        let info = mount
            .bootstrap(wire::BootstrapRequest {
                mount_id: mount_id.clone(),
                process: extension_process_identity(std::process::id(), id()).unwrap(),
            })
            .await
            .unwrap();
        let g2_view = mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &info.root),
                name: "view".into(),
            })
            .await
            .unwrap();
        let g2_shared = mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &g2_view),
                name: "shared".into(),
            })
            .await
            .unwrap();
        let g2_leaf = mount
            .lookup(wire::LookupRequest {
                target: item_target(&info.session, &g2_shared),
                name: "leaf.bin".into(),
            })
            .await
            .unwrap();
        assert!(
            weft_mount_catalog::shared_occurrence_ordinal(OccurrenceId(
                g2_leaf.entry.occurrence_id
            ))
            .is_some(),
            "G2 leaf inside clean shared dir must be a tagged shared OccurrenceId"
        );
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(&info.session, &g2_shared),
                retain_id: g2_shared.retain_id.unwrap(),
            })
            .await
            .unwrap();
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(&info.session, &g2_view),
                retain_id: g2_view.retain_id.unwrap(),
            })
            .await
            .unwrap();

        // G3 drops `shared` completely! G2 becomes Retiring with ONLY g2_leaf held.
        ns.include_shared.store(false, Ordering::SeqCst);
        let root3 = mount.prepare_derived(req.clone()).await.unwrap();
        let stamp2 = mount
            .inner
            .catalog
            .applied_lookup(&mount_id, OccurrenceId::ROOT, "view")
            .await
            .unwrap()
            .unwrap()
            .stamp();
        settle_switch(
            mount.inner.catalog.clone(),
            GenerationSwitch {
                operation_id: id(),
                next: root3.clone(),
                expected: Some(stamp2),
            },
        )
        .await
        .unwrap();

        // Repeated retirement passes MUST keep G2's directory edge + G1's backing row intact!
        while mount.inner.retire_derived().await.unwrap() {}
        assert_eq!(
            mount
                .get(item_target(&info.session, &g2_leaf))
                .await
                .unwrap()
                .entry
                .occurrence_id,
            g2_leaf.entry.occurrence_id
        );
        let opened = mount
            .open(wire::OpenRequest {
                target: item_target(&info.session, &g2_leaf),
                handle_id: id(),
                mode: wire::OpenMode::Read,
            })
            .await
            .unwrap();
        let handle = wire::HandleRequest {
            session: info.session.clone(),
            handle_id: opened.handle_id,
        };
        let bytes = mount
            .read(wire::ReadRequest {
                handle: handle.clone(),
                offset: 0,
                length: 128,
            })
            .await
            .unwrap()
            .data;
        assert_eq!(bytes, payload);
        MountService::close(mount.as_ref(), handle).await.unwrap();

        // Once the tagged shared file is reclaimed, G2 and G1's backing slab drain completely.
        mount
            .reclaim(wire::ReclaimRequest {
                target: item_target(&info.session, &g2_leaf),
                retain_id: g2_leaf.retain_id.unwrap(),
            })
            .await
            .unwrap();
        while mount.inner.retire_derived().await.unwrap() {}
        let gens_final = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap();
        assert_eq!(gens_final.len(), 1);
        assert_eq!(gens_final[0].binding.generation_id, root3.generation_id);
        mount.detach(info.session).await.unwrap();
        host.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn publish_derived_replays_pruned_settled_operation_without_clearing_later_refresh_failure()
     {
        struct ReplayFailureNs {
            fail_refresh: AtomicBool,
            plan_calls: AtomicUsize,
        }
        impl DerivedNamespace for ReplayFailureNs {
            fn plan_refresh<'a>(
                &'a self,
                current: &'a DerivedBinding,
                _target: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedRefresh> {
                self.plan_calls.fetch_add(1, Ordering::SeqCst);
                let fail = self.fail_refresh.load(Ordering::SeqCst);
                Box::pin(async move {
                    if fail {
                        return Err(CatalogError::Unsupported);
                    }
                    Ok(DerivedRefresh::Unchanged(current.plan.clone()))
                })
            }
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _input: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                Box::pin(async move { Ok(plan.clone()) })
            }
            fn page<'a>(
                &'a self,
                _binding: &'a DerivedBinding,
                _directory: &'a DerivedDirectory,
                _after: &'a str,
                _limit: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                Box::pin(async move {
                    Ok(DerivedPage {
                        entries: Vec::new(),
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        let ns = Arc::new(ReplayFailureNs {
            fail_refresh: AtomicBool::new(false),
            plan_calls: AtomicUsize::new(0),
        });
        let (_temporary, host, mount) = open_derived_mount(ns.clone()).await;
        *mount
            .inner
            .test_derived_switch
            .lock()
            .expect("test derived switch") = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let space = mount.inner.options.catalog.space.clone();
        let root_item = mount.inner.options.catalog.root_item_id.clone();
        let boundary_id = id();

        let req_a = DerivedMount {
            boundary_id: boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "replay-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"plan-a".to_vec(),
                digest: "1".repeat(64),
                root: DerivedDirectory {
                    key: b"replay-root".to_vec(),
                },
            },
        };
        let op_a = id();
        let pub_a = mount
            .publish_derived(op_a.clone(), req_a.clone(), None)
            .await
            .unwrap();
        assert_eq!(pub_a.phase, GenerationPublicationPhase::Settled);

        // Supersede A with B and prune A's derived header completely.
        let stamp_a = mount
            .inner
            .catalog
            .applied_lookup(&mount_id, OccurrenceId::ROOT, "replay-view")
            .await
            .unwrap()
            .unwrap()
            .stamp();
        let req_b = DerivedMount {
            boundary_id: boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "replay-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"plan-b".to_vec(),
                digest: "2".repeat(64),
                root: DerivedDirectory {
                    key: b"replay-root".to_vec(),
                },
            },
        };
        let pub_b = mount
            .publish_derived(id(), req_b, Some(stamp_a))
            .await
            .unwrap();
        assert_eq!(pub_b.phase, GenerationPublicationPhase::Settled);
        while mount.inner.retire_derived().await.unwrap() {}
        let gens = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap();
        assert_eq!(gens.len(), 1);
        assert_eq!(
            gens[0].binding.generation_id, pub_b.request.next.generation_id,
            "A's derived header must be pruned before testing replay"
        );

        // Trigger a failing refresh on the newer head B so derived_blocked + derived_failure record it.
        let mut failures = mount.derived_failure();
        ns.fail_refresh.store(true, Ordering::SeqCst);
        let space_w = space.clone();
        let root_w = root_item.clone();
        host.owner()
            .storage_write(move |store| {
                Box::pin(async move {
                    store
                        .item_mutate(
                            &space_w,
                            &id(),
                            None,
                            &[ItemMutation::SetTitle {
                                item: ItemRef::Id(root_w),
                                title: "Trigger failing refresh".into(),
                            }],
                        )
                        .await
                        .map_err(|error| weft_core::ConnectError::internal(error.to_string()))
                })
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), failures.changed())
            .await
            .expect("background refresh failure should surface")
            .unwrap();
        assert!(matches!(
            failures.borrow().as_ref(),
            Some(Error::Catalog(CatalogError::Unsupported))
        ));
        let calls_before_replay = ns.plan_calls.load(Ordering::SeqCst);

        // Replaying pruned settled operation A succeeds with its original receipt
        // AND does NOT clear the newer head's blocked/failure state!
        let replayed_a = mount
            .publish_derived(op_a.clone(), req_a.clone(), None)
            .await
            .unwrap();
        assert_eq!(replayed_a, pub_a);
        assert!(
            matches!(
                failures.borrow().as_ref(),
                Some(Error::Catalog(CatalogError::Unsupported))
            ),
            "settled replay must not clear a later head's refresh failure"
        );
        assert!(
            mount
                .inner
                .derived_blocked
                .lock()
                .expect("derived blocked")
                .contains_key(&boundary_id),
            "settled replay must not unblock a later failing refresh cursor"
        );
        let step = mount
            .inner
            .refresh_derived(&mut RefreshLane::Background.round())
            .await
            .unwrap();
        assert!(matches!(step, DerivedRefreshStep::Idle));
        assert_eq!(
            ns.plan_calls.load(Ordering::SeqCst),
            calls_before_replay,
            "scheduler must stay blocked without spinning after settled replay"
        );

        // Replaying pruned op_a with a mismatched digest still returns Conflict!
        let mut wrong_a = req_a;
        wrong_a.plan.digest = "9".repeat(64);
        assert!(matches!(
            mount.publish_derived(op_a, wrong_a, None).await,
            Err(Error::Catalog(CatalogError::Conflict))
        ));
        host.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unpublish_derived_removes_anchor_retires_generation_and_full_publish_skips_pin() {
        struct PinCountingNs {
            pin_calls: AtomicUsize,
        }
        impl DerivedNamespace for PinCountingNs {
            fn pin<'a>(
                &'a self,
                _encoded: &'a DerivedPlan,
                _space: &'a weft_storage::items::ItemSpaceKey,
            ) -> DerivedFuture<'a, Option<weft_mount_catalog::DerivedSnapshot<'a>>> {
                self.pin_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(None) })
            }
            fn plan_refresh<'a>(
                &'a self,
                current: &'a DerivedBinding,
                _target: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedRefresh> {
                Box::pin(async move { Ok(DerivedRefresh::Full(current.plan.clone())) })
            }
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _input: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                Box::pin(async move { Ok(plan.clone()) })
            }
            fn page<'a>(
                &'a self,
                _binding: &'a DerivedBinding,
                _directory: &'a DerivedDirectory,
                _after: &'a str,
                _limit: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                Box::pin(async move {
                    Ok(DerivedPage {
                        entries: Vec::new(),
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        let ns = Arc::new(PinCountingNs {
            pin_calls: AtomicUsize::new(0),
        });
        let (_temporary, host, mount) = open_derived_mount(ns.clone()).await;
        *mount
            .inner
            .test_derived_switch
            .lock()
            .expect("test derived switch") = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let boundary_id = id();
        let req = DerivedMount {
            boundary_id: boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "obsolete-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"plan-obsolete".to_vec(),
                digest: "7".repeat(64),
                root: DerivedDirectory {
                    key: b"obsolete-root".to_vec(),
                },
            },
        };
        let published = mount.publish_derived(id(), req, None).await.unwrap();
        assert_eq!(published.phase, GenerationPublicationPhase::Settled);
        assert_eq!(
            ns.pin_calls.load(Ordering::SeqCst),
            0,
            "initial full publish must not hold a pinned SQLite read transaction"
        );
        assert!(
            mount
                .inner
                .catalog
                .applied_lookup(&mount_id, OccurrenceId::ROOT, "obsolete-view")
                .await
                .unwrap()
                .is_some()
        );

        assert!(mount.unpublish_derived(boundary_id.clone()).await.unwrap());
        assert!(
            !mount.unpublish_derived(boundary_id.clone()).await.unwrap(),
            "second unpublish must be an idempotent no-op"
        );
        assert!(
            mount
                .inner
                .catalog
                .applied_lookup(&mount_id, OccurrenceId::ROOT, "obsolete-view")
                .await
                .unwrap()
                .is_none(),
            "public anchor directory entry must be removed"
        );
        while mount.inner.retire_derived().await.unwrap() {}
        assert!(
            mount
                .inner
                .catalog
                .derived_generations(&mount_id)
                .await
                .unwrap()
                .is_empty(),
            "retired unpublished generation must drain completely"
        );
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn prepare_derived_rule_switch_holds_boundary_lock_against_refresh_and_cleans_orphans() {
        struct SlowRuleSwitchNs {
            pin_calls: AtomicUsize,
            entered_page: Arc<tokio::sync::Notify>,
            release_page: Arc<tokio::sync::Notify>,
            initial_digest: String,
        }
        impl DerivedNamespace for SlowRuleSwitchNs {
            fn foreground_refresh(&self, _: &DerivedPlan) -> bool {
                true
            }
            fn pin<'a>(
                &'a self,
                _: &'a DerivedPlan,
                _: &'a weft_storage::items::ItemSpaceKey,
            ) -> DerivedFuture<'a, Option<weft_mount_catalog::DerivedSnapshot<'a>>> {
                self.pin_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(None) })
            }
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                let plan = plan.clone();
                Box::pin(async move { Ok(plan) })
            }
            fn page<'a>(
                &'a self,
                binding: &'a DerivedBinding,
                _: &'a DerivedDirectory,
                _: &'a str,
                _: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                let gate = binding.plan.digest != self.initial_digest;
                let entered = self.entered_page.clone();
                let release = self.release_page.clone();
                Box::pin(async move {
                    if gate {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(DerivedPage {
                        entries: Vec::new(),
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        let digest_v1 = "1".repeat(64);
        let digest_v2 = "2".repeat(64);
        let digest_v3 = "3".repeat(64);
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let ns = Arc::new(SlowRuleSwitchNs {
            pin_calls: AtomicUsize::new(0),
            entered_page: entered.clone(),
            release_page: release.clone(),
            initial_digest: digest_v1.clone(),
        });
        let (_temporary, host, mount) = open_derived_mount(ns.clone()).await;
        *mount
            .inner
            .test_derived_switch
            .lock()
            .expect("test derived switch") = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));
        let mount_id = mount.inner.options.catalog.mount_id.clone();
        let boundary_id = id();
        let make_req = |digest: &str| DerivedMount {
            boundary_id: boundary_id.clone(),
            parent: OccurrenceId::ROOT,
            name: "rule-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: format!("plan-{digest}").into_bytes(),
                digest: digest.to_owned(),
                root: DerivedDirectory {
                    key: b"rule-root".to_vec(),
                },
            },
        };
        mount
            .publish_derived(id(), make_req(&digest_v1), None)
            .await
            .unwrap();

        let space = &mount.inner.options.catalog.space;
        let start_switch = |digest: &str, reuse, stop| {
            let mount = mount.clone();
            let request = make_req(digest);
            tokio::spawn(async move {
                mount
                    .prepare_derived_rule_switch(request, reuse, stop)
                    .await
            })
        };
        let wait_page = || tokio::time::timeout(Duration::from_secs(5), entered.notified());
        let stop = CancellationToken::new();
        let cancelled = start_switch(&digest_v2, None, stop.clone());
        wait_page().await.unwrap();
        stop.cancel();
        assert!(mount.inner.owner.is_remote_item_pull_paused(space));
        release.notify_one();
        assert!(matches!(cancelled.await.unwrap(), Err(Error::Closed)));
        assert!(!mount.inner.owner.is_remote_item_pull_paused(space));
        assert!(
            mount
                .inner
                .catalog
                .derived_generations(&mount_id)
                .await
                .unwrap()
                .iter()
                .all(|row| row.phase != DerivedPhase::Preparing)
        );

        // Seed an orphaned `preparing` row alongside the live `current` row.
        let orphan = mount
            .inner
            .catalog
            .begin_derived_using(&mount_id, &make_req(&digest_v2), None)
            .await
            .unwrap();
        assert_eq!(orphan.phase, DerivedPhase::Preparing);

        // Start rule switch in the background; it must reclaim the orphan, stay
        // unpinned for `reuse = None`, and hold the boundary lock so concurrent
        // `refresh_derived` and `cleanup_orphan_derived_preparations` do NOT kill it.
        let switch_task = start_switch(&digest_v2, None, CancellationToken::new());
        wait_page().await.unwrap();
        assert!(mount.inner.owner.is_remote_item_pull_paused(space));

        assert_eq!(
            mount
                .cleanup_orphan_derived_preparations(boundary_id.clone(), None)
                .await
                .unwrap(),
            0,
            "active rule-switch preparation must never be reclaimed while locked"
        );
        assert!(
            !mount.refresh_derived().await.unwrap(),
            "refresh_derived must skip boundary locked by prepare_derived_rule_switch"
        );

        release.notify_one();
        let ready = switch_task
            .await
            .unwrap()
            .unwrap()
            .expect("rule switch must produce Ready candidate");
        assert!(!mount.inner.owner.is_remote_item_pull_paused(space));
        assert_eq!(
            ns.pin_calls.load(Ordering::SeqCst),
            0,
            "full rule switch (reuse = None) must not pin a SQLite read snapshot"
        );
        assert!(mount.refresh_derived().await.unwrap());
        let current = mount
            .inner
            .catalog
            .current_derived_generation(&mount_id, &boundary_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.binding.generation_id, ready.generation_id);
        assert_eq!(current.binding.plan.digest, digest_v2);

        // Stale `expected_previous` binding in DerivedRuleSwitchReuse must be rejected
        // with StaleDirectory (never CoW-grafting against a switched Current generation)
        // and must not poison the live mount.
        let reuse = DerivedRuleSwitchReuse {
            expected_previous: current.binding.clone(),
            expected_input: current.binding.input.clone(),
            dirty_directories: BTreeSet::from([b"rule-root".to_vec()]),
            dirty_subtrees: BTreeSet::new(),
        };
        let mut stale_reuse = reuse.clone();
        stale_reuse.expected_previous.generation_id = id();
        let stale_err = mount
            .prepare_derived_rule_switch(
                make_req(&digest_v3),
                Some(stale_reuse),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            stale_err,
            Error::Catalog(CatalogError::StaleDirectory)
        ));

        // Cancelled rule switch must leave zero preparing rows behind.
        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let err = mount
            .prepare_derived_rule_switch(make_req(&digest_v3), None, cancelled)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Closed));
        let rows = mount
            .inner
            .catalog
            .derived_generations(&mount_id)
            .await
            .unwrap();
        assert!(!rows.iter().any(|row| row.phase == DerivedPhase::Preparing));

        // A bounded rule switch may reuse the previous tree without pausing pulls.
        let partial = start_switch(&digest_v3, Some(reuse), CancellationToken::new());
        wait_page().await.unwrap();
        assert!(!mount.inner.owner.is_remote_item_pull_paused(space));
        release.notify_one();
        assert!(partial.await.unwrap().unwrap().is_some());

        host.close().await.unwrap();
    }

    #[test]
    fn derived_refresh_lag_orders_smaller_lag_before_larger_lag() {
        let make_row = |boundary_id: &str, input_epoch: &str, input_head: u64, dirty_head: u64| {
            DerivedGeneration {
                boundary_id: boundary_id.into(),
                parent: OccurrenceId::ROOT,
                name: boundary_id.into(),
                binding: weft_mount_catalog::DerivedBinding {
                    generation_id: "01900000-0000-7000-8000-000000000001".into(),
                    input: weft_mount_catalog::DerivedInputVersion {
                        space: weft_storage::items::ItemSpaceKey {
                            app_id: "trove".into(),
                            workspace_id: "ws".into(),
                        },
                        version: weft_storage::items::ItemReadVersion {
                            epoch: input_epoch.into(),
                            change_head: input_head,
                        },
                    },
                    plan: DerivedPlan {
                        format: 1,
                        bytes: Vec::new(),
                        digest: "digest".into(),
                        root: weft_mount_catalog::DerivedDirectory { key: Vec::new() },
                    },
                },
                phase: DerivedPhase::Current,
                dirty: CatalogCursor {
                    epoch: "epoch-a".into(),
                    through: dirty_head,
                },
            }
        };
        let rows = [
            make_row("01a25802-date-type", "epoch-a", 13_357, 18_850),
            make_row("01a25817-native", "epoch-a", 13_355, 18_850),
            make_row("01a26433-similar-media", "epoch-a", 18_379, 18_850),
            make_row("01a25802-epoch-mismatch", "epoch-old", 18_850, 18_850),
        ];
        let mut rows: Vec<_> = rows.iter().collect();
        RefreshLane::Foreground.round().order(&mut rows);
        let names: Vec<&str> = rows.iter().map(|r| r.boundary_id.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "01a26433-similar-media",
                "01a25802-date-type",
                "01a25817-native",
                "01a25802-epoch-mismatch",
            ]
        );
    }

    #[tokio::test]
    async fn full_derived_rebuild_pauses_remote_item_pull_and_releases_on_completion_and_error() {
        struct PauseObservingNs {
            owner: std::sync::Mutex<Option<Arc<weft_core::service::Owner>>>,
            page_calls: AtomicUsize,
            paused_during_page: AtomicUsize,
            fail_page: AtomicBool,
            return_full: AtomicBool,
        }
        impl DerivedNamespace for PauseObservingNs {
            fn pin<'a>(
                &'a self,
                _encoded: &'a DerivedPlan,
                _space: &'a weft_storage::items::ItemSpaceKey,
            ) -> DerivedFuture<'a, Option<weft_mount_catalog::DerivedSnapshot<'a>>> {
                Box::pin(async { Ok(None) })
            }
            fn plan_refresh<'a>(
                &'a self,
                current: &'a DerivedBinding,
                _target: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedRefresh> {
                let full = self.return_full.load(Ordering::SeqCst);
                Box::pin(async move {
                    if full {
                        Ok(DerivedRefresh::Full(current.plan.clone()))
                    } else {
                        Ok(DerivedRefresh::Unchanged(current.plan.clone()))
                    }
                })
            }
            fn prepare<'a>(
                &'a self,
                plan: &'a DerivedPlan,
                _input: &'a DerivedInputVersion,
            ) -> DerivedFuture<'a, DerivedPlan> {
                Box::pin(async move { Ok(plan.clone()) })
            }
            fn page<'a>(
                &'a self,
                binding: &'a DerivedBinding,
                _directory: &'a DerivedDirectory,
                _after: &'a str,
                _limit: u32,
            ) -> DerivedFuture<'a, DerivedPage> {
                self.page_calls.fetch_add(1, Ordering::SeqCst);
                let owner = self.owner.lock().unwrap().clone().expect("owner bound");
                if owner.is_remote_item_pull_paused(&binding.input.space) {
                    self.paused_during_page.fetch_add(1, Ordering::SeqCst);
                }
                let fail = self.fail_page.load(Ordering::SeqCst);
                Box::pin(async move {
                    if fail {
                        return Err(CatalogError::Conflict);
                    }
                    Ok(DerivedPage {
                        entries: Vec::new(),
                        through: String::new(),
                        has_more: false,
                    })
                })
            }
        }

        let ns = Arc::new(PauseObservingNs {
            owner: std::sync::Mutex::new(None),
            page_calls: AtomicUsize::new(0),
            paused_during_page: AtomicUsize::new(0),
            fail_page: AtomicBool::new(false),
            return_full: AtomicBool::new(true),
        });
        let (_temporary, host, mount) = open_derived_mount(ns.clone()).await;
        let actual_space = mount.inner.options.catalog.space.clone();
        *ns.owner.lock().unwrap() = Some(mount.inner.owner.clone());
        *mount
            .inner
            .test_derived_switch
            .lock()
            .expect("test derived switch") = Some(Arc::new(|catalog, switch| {
            settle_switch(catalog, switch).boxed()
        }));

        let req = DerivedMount {
            boundary_id: id(),
            parent: OccurrenceId::ROOT,
            name: "full-pause-view".into(),
            plan: DerivedPlan {
                format: 1,
                bytes: b"plan-pause".to_vec(),
                digest: "8".repeat(64),
                root: DerivedDirectory {
                    key: b"pause-root".to_vec(),
                },
            },
        };
        // 1. Initial full publish pauses remote pull during page() and releases afterward.
        let published = mount
            .publish_derived(id(), req.clone(), None)
            .await
            .unwrap();
        assert_eq!(published.phase, GenerationPublicationPhase::Settled);
        assert_eq!(ns.page_calls.load(Ordering::SeqCst), 1);
        assert_eq!(ns.paused_during_page.load(Ordering::SeqCst), 1);
        assert!(!mount.inner.owner.is_remote_item_pull_paused(&actual_space));

        // 2. Refresh returning DerivedRefresh::Full also pauses remote pull and releases on error.
        ns.fail_page.store(true, Ordering::SeqCst);
        let _ = mount
            .inner
            .owner
            .item_apply(weft_core::items::ApplyItems {
                space: actual_space.clone(),
                command_id: "bump-for-full-refresh".into(),
                expected_version: None,
                mutations: vec![weft_core::items::ItemMutation::Create {
                    types: vec![],
                    temp_id: "item-1".into(),
                    kind: weft_core::items::ItemContentKind::Metadata,
                    title: "bump".into(),
                    properties: Default::default(),
                    file: None,
                }],
            })
            .await
            .unwrap();
        let err = mount.refresh_derived().await.unwrap_err();
        assert!(matches!(err, Error::Catalog(CatalogError::Conflict)));
        let after_fail_calls = ns.page_calls.load(Ordering::SeqCst);
        assert!(after_fail_calls >= 2);
        assert_eq!(
            ns.paused_during_page.load(Ordering::SeqCst),
            after_fail_calls,
            "every Full rebuild page() call must run with remote pull paused"
        );
        assert!(
            !mount.inner.owner.is_remote_item_pull_paused(&actual_space),
            "pause guard must release cleanly when full rebuild fails"
        );

        // 3. Subsequent successful Full refresh also pauses and releases cleanly.
        ns.fail_page.store(false, Ordering::SeqCst);
        let refreshed = mount.refresh_derived().await.unwrap();
        assert!(refreshed);
        let final_calls = ns.page_calls.load(Ordering::SeqCst);
        assert!(final_calls > after_fail_calls);
        assert_eq!(ns.paused_during_page.load(Ordering::SeqCst), final_calls);
        assert!(!mount.inner.owner.is_remote_item_pull_paused(&actual_space));

        host.close().await.unwrap();
    }
}
