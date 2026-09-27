//! Finite, per-Owner counts at the actual scheduler ownership boundary.
use crate::ConnectError;
use std::sync::{Arc, Mutex, MutexGuard};

/// Logical entries, not payload bytes, unique bodies or durable acknowledgements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodySyncResident {
    pub dirty: usize,
    pub completed: usize,
    /// Taken entries still owned by a transfer future or an unconsumed result.
    pub owned_active: usize,
}
impl BodySyncResident {
    pub fn queued(&self) -> usize {
        self.dirty + self.completed
    }
    pub fn total(&self) -> usize {
        self.queued() + self.owned_active
    }
}

/// Only the body-scheduler close domain; this does not report database/RPC closure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodySyncQueueLifecycle {
    /// The Owner close/drop fence has not occurred; this is not a health check.
    Open,
    Closing,
    Drained,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodySyncQueueSnapshot {
    pub resident: BodySyncResident,
    /// Maximum simultaneous dirty + completed since Owner construction.
    pub queued_high_water: usize,
    /// Maximum simultaneous dirty + completed + owned_active since construction.
    pub total_high_water: usize,
    pub lifecycle: BodySyncQueueLifecycle,
}

/// Retaining this handle retains finite numbers, never an Owner or its tasks.
#[derive(Clone)]
pub struct BodySyncQueueObserver {
    queues: Arc<BodySyncQueues>,
}
impl BodySyncQueueObserver {
    pub fn snapshot(&self) -> BodySyncQueueSnapshot {
        self.queues.lock().snapshot
    }

    /// Install the Owner's single window, seeded with its current resident counts.
    pub fn begin_window(&self) -> Result<BodySyncQueueWindow, ConnectError> {
        let mut state = self.queues.lock();
        if state.snapshot.lifecycle != BodySyncQueueLifecycle::Open {
            return Err(ConnectError::failed_precondition("body sync is closing"));
        }
        if state.window.is_some() {
            return Err(ConnectError::already_exists(
                "body sync window is installed",
            ));
        }
        let resident = state.snapshot.resident;
        state.window = Some(BodySyncWindowSnapshot {
            resident,
            queued_high_water: resident.queued(),
            total_high_water: resident.total(),
            state: BodySyncWindowState::Installed,
        });
        Ok(BodySyncQueueWindow {
            queues: self.queues.clone(),
            closed: None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodySyncWindowState {
    Installed,
    Closed,
    OwnerDrained,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodySyncWindowSnapshot {
    pub resident: BodySyncResident,
    /// Maximum simultaneous queued entries since installation, including its seed.
    pub queued_high_water: usize,
    /// Maximum simultaneous owned entries since installation, including its seed.
    pub total_high_water: usize,
    pub state: BodySyncWindowState,
}

/// A unique installed window. Closing or dropping it only ends observation.
pub struct BodySyncQueueWindow {
    queues: Arc<BodySyncQueues>,
    closed: Option<BodySyncWindowSnapshot>,
}
impl BodySyncQueueWindow {
    pub fn snapshot(&self) -> BodySyncWindowSnapshot {
        self.closed
            .unwrap_or_else(|| self.queues.lock().window.expect("installed window"))
    }

    /// Freeze this window; repeated calls cannot affect a later installed window.
    pub fn close(&mut self) -> BodySyncWindowSnapshot {
        if let Some(snapshot) = self.closed {
            return snapshot;
        }
        let mut state = self.queues.lock();
        let mut snapshot = state.window.take().expect("installed window");
        if snapshot.state == BodySyncWindowState::Installed {
            snapshot.state = BodySyncWindowState::Closed;
        }
        self.closed = Some(snapshot);
        snapshot
    }
}
impl Drop for BodySyncQueueWindow {
    fn drop(&mut self) {
        self.close();
    }
}

#[derive(Default)]
pub(crate) struct BodySyncQueues {
    state: Mutex<State>,
}
impl BodySyncQueues {
    pub(crate) fn observer(self: &Arc<Self>) -> BodySyncQueueObserver {
        BodySyncQueueObserver {
            queues: self.clone(),
        }
    }
    pub(super) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
    pub(super) fn register(&self) -> bool {
        let mut state = self.lock();
        if state.snapshot.lifecycle != BodySyncQueueLifecycle::Open {
            return false;
        }
        state.schedulers += 1;
        true
    }
    /// Fence admission at the existing Owner cancellation point, without waiting.
    pub(crate) fn begin_close(&self) {
        let mut state = self.lock();
        if state.snapshot.lifecycle == BodySyncQueueLifecycle::Open {
            state.snapshot.lifecycle = BodySyncQueueLifecycle::Closing;
        }
        state.changed();
    }
}

pub(super) struct State {
    pub(super) snapshot: BodySyncQueueSnapshot,
    pub(super) schedulers: usize,
    window: Option<BodySyncWindowSnapshot>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            snapshot: BodySyncQueueSnapshot {
                resident: BodySyncResident {
                    dirty: 0,
                    completed: 0,
                    owned_active: 0,
                },
                queued_high_water: 0,
                total_high_water: 0,
                lifecycle: BodySyncQueueLifecycle::Open,
            },
            schedulers: 0,
            window: None,
        }
    }
}
impl State {
    /// Called under the same lock as the real container/ownership transition.
    pub(super) fn changed(&mut self) {
        let snapshot = &mut self.snapshot;
        let resident = snapshot.resident;
        snapshot.queued_high_water = snapshot.queued_high_water.max(resident.queued());
        snapshot.total_high_water = snapshot.total_high_water.max(resident.total());
        if snapshot.lifecycle == BodySyncQueueLifecycle::Closing
            && self.schedulers == 0
            && resident.total() == 0
        {
            snapshot.lifecycle = BodySyncQueueLifecycle::Drained;
        }
        if let Some(window) = &mut self.window {
            window.resident = resident;
            window.queued_high_water = window.queued_high_water.max(resident.queued());
            window.total_high_water = window.total_high_water.max(resident.total());
            if snapshot.lifecycle == BodySyncQueueLifecycle::Drained {
                window.state = BodySyncWindowState::OwnerDrained;
            }
        }
    }
}
