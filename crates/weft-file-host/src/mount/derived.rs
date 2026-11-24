//! Materialized generations use the existing native publication queue.
use super::{Inner, MountHost};
use crate::{Error, Result};
use futures::FutureExt;
use weft_mount_catalog::{
    CatalogError, DerivedBinding, DerivedMount, DerivedPhase, DerivedRefresh, EntryStamp,
    GenerationPublication, GenerationRootRef, GenerationSwitch,
};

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
                    let _serial = inner.derived_work.lock().await;
                    let _use = inner.acquire_writeback_use().await?;
                    let next = inner.prepare_derived(request).await?;
                    let result: Result<GenerationPublication> = async {
                        Ok(inner
                            .publisher
                            .publish_generation(GenerationSwitch {
                                operation_id,
                                next: next.clone(),
                                expected,
                            })?
                            .wait()
                            .await?)
                    }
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
                    inner.retire_derived().await?;
                    inner.wake.notify_one();
                    Ok(published)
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
                    let _serial = inner.derived_work.lock().await;
                    inner.prepare_derived(request).await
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
                    inner
                        .derived_blocked
                        .lock()
                        .expect("derived blocked")
                        .clear();
                    inner.refresh_derived().await
                }
                .boxed()
            })
            .await
    }
}

impl Inner {
    async fn prepare_derived(&self, request: DerivedMount) -> Result<GenerationRootRef> {
        self.compile_derived(&request, None)
            .await?
            .ok_or_else(|| CatalogError::Conflict.into())
    }

    async fn compile_derived(
        &self,
        request: &DerivedMount,
        current: Option<&DerivedBinding>,
    ) -> Result<Option<GenerationRootRef>> {
        let namespace = self
            .options
            .derived_namespace
            .as_ref()
            .ok_or(CatalogError::Unsupported)?;
        let _use = self.acquire_writeback_use().await?;
        let mount = &self.options.catalog.mount_id;
        for attempt in 1..=4 {
            let mut candidate = None;
            let result = async {
                let planned = if let Some(old) = current {
                    let target = self.catalog.derived_input(&old.input.space).await?;
                    let decision = namespace.plan_refresh(old, &target).await?;
                    match decision {
                        DerivedRefresh::Unchanged(plan) => {
                            if self
                                .catalog
                                .advance_derived_unchanged(mount, old, &target, &plan)
                                .await?
                            {
                                return Ok(None);
                            }
                            return Err(CatalogError::StaleDirectory);
                        }
                        DerivedRefresh::Partial {
                            plan,
                            dirty_directories,
                        } => Some((target, plan, Some((old, dirty_directories)))),
                        DerivedRefresh::Full(plan) => Some((target, plan, None)),
                    }
                } else {
                    None
                };
                let next = self.catalog.begin_derived(mount, request).await?;
                candidate = Some(next.binding.generation_id.clone());
                let (plan, reuse) = match planned {
                    Some((target, plan, reuse)) if target == next.binding.input => (plan, reuse),
                    Some(_) => return Err(CatalogError::StaleDirectory),
                    None => (
                        namespace
                            .prepare(&next.binding.plan, &next.binding.input)
                            .await?,
                        None,
                    ),
                };
                self.catalog
                    .complete_derived_with_reuse(
                        mount,
                        &next.binding,
                        &plan,
                        reuse.as_ref().map(|(binding, keys)| (*binding, keys)),
                    )
                    .await
                    .map(Some)
            }
            .await;
            let error = match result {
                Ok(root) => return Ok(root),
                Err(CatalogError::Item(weft_storage::items::ItemError::StaleVersion)) => {
                    CatalogError::StaleDirectory
                }
                Err(error) => error,
            };
            if let Some(id) = candidate {
                let cleanup = async {
                    self.catalog.release_derived(mount, &id).await?;
                    while self.catalog.prune_derived(mount).await? {}
                    Ok(())
                }
                .await;
                self.wake.notify_one();
                if cleanup.is_err() {
                    return Error::combine(Err(error.into()), cleanup);
                }
            }
            if attempt == 4 || !matches!(error, CatalogError::StaleDirectory) {
                return Err(error.into());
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
        // Release drained generations. Mounted maintenance
        // and explicit refresh continue one bounded page at a time.
        self.retire_derived().await?;
        Ok(())
    }

    /// The snapshots gate is an admission/retirement barrier, never held over
    /// publisher syscalls. Enumeration leases outlive individual page tasks.
    pub(super) async fn retire_derived(&self) -> Result<bool> {
        if !self
            .catalog
            .has_derived_retirement(&self.options.catalog.mount_id)
            .await?
        {
            return Ok(false);
        }
        let _use = self.acquire_writeback_use().await?;
        let _order = self.snapshots.write().await;
        let mut leased: std::collections::BTreeSet<_> = self
            .directory_leases
            .lock()
            .expect("directory leases")
            .values()
            .filter_map(|lease| lease.input_generation.clone())
            .collect();
        let retiring: Vec<_> = self
            .catalog
            .derived_generations(&self.options.catalog.mount_id)
            .await?
            .into_iter()
            .filter(|row| row.phase == DerivedPhase::Retiring)
            .collect();
        if !retiring.is_empty() {
            // A retained directory can open a new child or start a new page
            // after cutover, even between enumeration callbacks.
            let mut held = self.items.lock().expect("native items").held_occurrences();
            held.extend(self.held_handle_occurrences());
            leased.extend(
                self.catalog
                    .held_derived_inputs(&self.options.catalog.mount_id, &held)
                    .await?,
            );
        }
        for row in retiring {
            if !leased.contains(&row.binding.generation_id) {
                self.catalog
                    .release_derived(&self.options.catalog.mount_id, &row.binding.generation_id)
                    .await?;
            }
        }
        Ok(self
            .catalog
            .prune_derived(&self.options.catalog.mount_id)
            .await?)
    }

    pub(super) async fn refresh_derived(&self) -> Result<bool> {
        let _serial = self.derived_work.lock().await;
        if self.options.derived_namespace.is_none() {
            return Ok(false);
        }
        if self.retire_derived().await? {
            return Ok(true);
        }
        self.catalog
            .dirty_derived(&self.options.catalog.mount_id)
            .await?;
        let rows = self
            .catalog
            .derived_generations(&self.options.catalog.mount_id)
            .await?;
        // Real native recovery owns every existing intent, including a lost
        // observer after rename. Never invent a new operation for that candidate.
        if !self
            .catalog
            .pending_generations(&self.options.catalog.mount_id)
            .await?
            .is_empty()
        {
            return Ok(false);
        }
        for current in rows.iter().filter(|row| row.phase == DerivedPhase::Current) {
            if self
                .derived_blocked
                .lock()
                .expect("derived blocked")
                .get(&current.boundary_id)
                == Some(&current.dirty)
            {
                continue;
            }
            let other = rows.iter().find(|row| {
                row.boundary_id == current.boundary_id
                    && row.binding.generation_id != current.binding.generation_id
            });
            let next = match other {
                Some(candidate) if candidate.phase == DerivedPhase::Ready => {
                    self.catalog
                        .generation_root(
                            &self.options.catalog.mount_id,
                            &candidate.binding.generation_id,
                        )
                        .await?
                }
                Some(_) => continue, // current + candidate/retiring are the two owners
                None if current.dirty.epoch == current.binding.input.version.epoch
                    && current.dirty.through == current.binding.input.version.change_head =>
                {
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
                        Some(&current.binding),
                    )
                    .await
                {
                    Ok(Some(next)) => next,
                    Ok(None) => {
                        self.derived_failure.send_replace(None);
                        return Ok(true);
                    }
                    Err(error) => {
                        // One attempt per coalesced head. Page completions and
                        // bounded prune wakeups must not spin a failing plan.
                        self.derived_blocked
                            .lock()
                            .expect("derived blocked")
                            .insert(current.boundary_id.clone(), current.dirty.clone());
                        return Err(error);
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
            // No snapshots gate, catalog tx or Owner closure spans this wait.
            self.publisher
                .publish_generation(GenerationSwitch {
                    operation_id: uuid::Uuid::now_v7().to_string(),
                    next,
                    expected: Some(previous.stamp()),
                })?
                .wait()
                .await?;
            self.derived_failure.send_replace(None);
            return Ok(true);
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            let MountError::Failure { code, message } =
                super::super::snapshot::error(Error::Catalog(CatalogError::Item(item)));
            assert_eq!(code, expected);
            assert_eq!(message, "mount operation failed");
        }
    }
}
