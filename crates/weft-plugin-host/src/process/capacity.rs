use super::{Error, HolderCounts, Host, MAX_REGISTERED, PluginHandle, Registration, Registry};
use std::sync::Arc;

/// Snapshot of the shared process limit. Each occupied slot is in exactly one
/// of `starting`, `resident` and `exiting`, including executor replicas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessCapacity {
    pub limit: usize,
    pub resident: usize,
    pub starting: usize,
    pub exiting: usize,
    /// Slots held for future registrations, excluding starts already admitted.
    pub reserved: usize,
    /// Subset of occupied slots associated with a named executor.
    pub executor_replicas: usize,
}

impl Registry {
    pub(super) fn local_counts(&self) -> HolderCounts {
        let mut counts = HolderCounts {
            resident: 0,
            starting: 0,
            exiting: 0,
            reserved: self.reserved,
        };
        for plugin in &self.plugins {
            if !plugin.runtime.occupies_slot() {
                continue;
            }
            if plugin.retiring || plugin.runtime.stop.is_cancelled() {
                counts.exiting += 1;
            } else if plugin.runtime.manifest.get().is_some() {
                counts.resident += 1;
            } else {
                counts.starting += 1;
            }
        }
        counts
    }

    pub(super) fn sync_shared(&self) -> Result<(), Error> {
        let Some(shared) = &self.shared else {
            return Ok(());
        };
        let counts = self.local_counts();
        if self.closing && counts.total() == 0 {
            shared.ledger.remove_holder(&shared.holder_id)?;
        } else {
            shared
                .ledger
                .sync_holder(&shared.holder_id, std::process::id(), counts)?;
        }
        Ok(())
    }

    fn process_capacity(&self) -> ProcessCapacity {
        let counts = self.local_counts();
        let executor_replicas = self
            .plugins
            .iter()
            .filter(|plugin| plugin.runtime.occupies_slot() && plugin.executor.is_some())
            .count();
        ProcessCapacity {
            limit: self
                .shared
                .as_ref()
                .map_or(MAX_REGISTERED, |shared| shared.ledger.limit()),
            resident: counts.resident,
            starting: counts.starting,
            exiting: counts.exiting,
            reserved: counts.reserved,
            executor_replicas,
        }
    }

    fn check_available(&self, count: usize) -> Result<(), Error> {
        let slots = self.process_capacity();
        let used = slots.resident + slots.starting + slots.exiting + slots.reserved;
        if count > slots.limit.saturating_sub(used) {
            return Err(Error::Capacity);
        }
        Ok(())
    }

    fn reserve_slots(&mut self, count: usize) -> Result<(), Error> {
        let new_reserved = self.reserved.checked_add(count).ok_or(Error::Capacity)?;
        if let Some(shared) = &self.shared {
            let mut counts = self.local_counts();
            counts.reserved = new_reserved;
            shared
                .ledger
                .sync_holder(&shared.holder_id, std::process::id(), counts)?;
            self.reserved = new_reserved;
            Ok(())
        } else {
            self.check_available(count)?;
            self.reserved = new_reserved;
            Ok(())
        }
    }

    // Transfer one slot under the same registry lock that inserts the runtime.
    pub(super) fn claim_process(&mut self, reservation: Option<&mut usize>) -> Result<(), Error> {
        if let Some(remaining) = reservation {
            *remaining = remaining.checked_sub(1).ok_or(Error::Capacity)?;
            self.reserved -= 1;
            Ok(())
        } else if let Some(shared) = &self.shared {
            let mut counts = self.local_counts();
            counts.starting = counts.starting.checked_add(1).ok_or(Error::Capacity)?;
            shared
                .ledger
                .sync_holder(&shared.holder_id, std::process::id(), counts)
        } else {
            self.check_available(1)
        }
    }
}

impl Host {
    pub fn process_capacity(&self) -> ProcessCapacity {
        let registry = self.registry.lock().expect("plugin registry lock");
        let local = registry.process_capacity();
        if let Some(shared) = &registry.shared
            && let Ok(mut global) = shared.ledger.snapshot()
        {
            global.executor_replicas = local.executor_replicas;
            return global;
        }
        local
    }

    /// Atomically reserve up to the shared process limit. Zero is valid.
    pub fn reserve_processes(self: &Arc<Self>, count: usize) -> Result<ProcessReservation, Error> {
        let mut registry = self.registry.lock().expect("plugin registry lock");
        if registry.closing {
            return Err(Error::Closed);
        }
        registry.reserve_slots(count)?;
        Ok(ProcessReservation {
            host: self.clone(),
            remaining: count,
        })
    }
}

/// Each admitted start consumes one slot. Failure or cancellation leaves that
/// slot with its supervisor through cleanup. Drop returns only unused slots.
#[must_use = "dropping a reservation returns its unused slots"]
pub struct ProcessReservation {
    host: Arc<Host>,
    remaining: usize,
}

impl ProcessReservation {
    pub async fn register_version(
        &mut self,
        registration: Registration,
    ) -> Result<PluginHandle, Error> {
        self.host
            .register_inner(registration, true, None, Some(&mut self.remaining))
            .await
    }

    pub async fn register_executor(
        &mut self,
        executor: &str,
        registration: Registration,
    ) -> Result<PluginHandle, Error> {
        self.host
            .register_inner(
                registration,
                true,
                Some(executor),
                Some(&mut self.remaining),
            )
            .await
    }
}

impl Drop for ProcessReservation {
    fn drop(&mut self) {
        let mut registry = self.host.registry.lock().expect("plugin registry lock");
        registry.reserved -= self.remaining;
        if let Some(shared) = &registry.shared {
            if registry.closing {
                let _ = shared.ledger.remove_holder(&shared.holder_id);
            } else {
                let _ = shared.ledger.sync_holder(
                    &shared.holder_id,
                    std::process::id(),
                    registry.local_counts(),
                );
            }
        }
    }
}
