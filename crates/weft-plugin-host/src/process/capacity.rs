use super::{Error, Host, MAX_REGISTERED, PluginHandle, Registration, Registry};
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
    fn process_capacity(&self) -> ProcessCapacity {
        let mut capacity = ProcessCapacity {
            limit: MAX_REGISTERED,
            resident: 0,
            starting: 0,
            exiting: 0,
            reserved: self.reserved,
            executor_replicas: 0,
        };
        for plugin in &self.plugins {
            if !plugin.runtime.occupies_slot() {
                continue;
            }
            if plugin.retiring || plugin.runtime.stop.is_cancelled() {
                capacity.exiting += 1;
            } else if plugin.runtime.manifest.get().is_some() {
                capacity.resident += 1;
            } else {
                capacity.starting += 1;
            }
            capacity.executor_replicas += usize::from(plugin.executor.is_some());
        }
        capacity
    }

    fn check_available(&self, count: usize) -> Result<(), Error> {
        let slots = self.process_capacity();
        let used = slots.resident + slots.starting + slots.exiting + slots.reserved;
        if count > slots.limit - used {
            return Err(Error::Capacity);
        }
        Ok(())
    }

    // Transfer one slot under the same registry lock that inserts the runtime.
    pub(super) fn claim_process(&mut self, reservation: Option<&mut usize>) -> Result<(), Error> {
        if let Some(remaining) = reservation {
            *remaining = remaining.checked_sub(1).ok_or(Error::Capacity)?;
            self.reserved -= 1;
            Ok(())
        } else {
            self.check_available(1)
        }
    }
}

impl Host {
    pub fn process_capacity(&self) -> ProcessCapacity {
        self.registry
            .lock()
            .expect("plugin registry lock")
            .process_capacity()
    }

    /// Atomically reserve up to the shared process limit. Zero is valid.
    pub fn reserve_processes(self: &Arc<Self>, count: usize) -> Result<ProcessReservation, Error> {
        let mut registry = self.registry.lock().expect("plugin registry lock");
        if registry.closing {
            return Err(Error::Closed);
        }
        registry.check_available(count)?;
        registry.reserved += count;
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
        self.host
            .registry
            .lock()
            .expect("plugin registry lock")
            .reserved -= self.remaining;
    }
}
