//! File operations share a FIFO across plugins. Skip saturated plugins so a
//! waiter never holds a global slot while blocked on its local limit.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::{oneshot, watch};

/// Live counts of active and queued file-lane operations on a `Host`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileSlotStatus {
    pub active: usize,
    pub queued: usize,
}

struct Waiter {
    id: u64,
    plugin_key: u64,
    tx: oneshot::Sender<()>,
}

struct CoordinatorState {
    global_capacity: usize,
    global_available: usize,
    per_provider_limit: usize,
    plugin_in_use: HashMap<u64, usize>,
    next_id: u64,
    waiters: VecDeque<Waiter>,
}

impl CoordinatorState {
    fn eligible(&self, plugin_key: u64) -> bool {
        self.global_available > 0
            && self.plugin_in_use.get(&plugin_key).copied().unwrap_or(0) < self.per_provider_limit
    }

    fn take_slot(&mut self, plugin_key: u64) {
        debug_assert!(self.eligible(plugin_key));
        self.global_available -= 1;
        *self.plugin_in_use.entry(plugin_key).or_insert(0) += 1;
    }

    fn return_slot(&mut self, plugin_key: u64) {
        self.global_available += 1;
        if let Some(count) = self.plugin_in_use.get_mut(&plugin_key) {
            *count -= 1;
            if *count == 0 {
                self.plugin_in_use.remove(&plugin_key);
            }
        }
    }

    fn status(&self) -> FileSlotStatus {
        FileSlotStatus {
            active: self.global_capacity - self.global_available,
            queued: self.waiters.len(),
        }
    }
}

pub(crate) struct FileSlotCoordinator {
    state: Mutex<CoordinatorState>,
    status: watch::Sender<FileSlotStatus>,
}

pub(crate) struct SlotPermit {
    coordinator: Arc<FileSlotCoordinator>,
    plugin_key: u64,
}

impl Drop for SlotPermit {
    fn drop(&mut self) {
        self.coordinator.release(self.plugin_key);
    }
}

struct WaitGuard {
    coordinator: Arc<FileSlotCoordinator>,
    id: u64,
    plugin_key: u64,
    rx: oneshot::Receiver<()>,
    completed: bool,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let mut state = self
            .coordinator
            .state
            .lock()
            .expect("plugin file slot coordinator lock");
        if let Some(pos) = state.waiters.iter().position(|waiter| waiter.id == self.id) {
            state.waiters.remove(pos);
            self.coordinator.publish_status(&state);
            return;
        }
        // Not in queue: dispatch_locked already popped this waiter, reserved its
        // local+global slot, and sent on the oneshot while holding this same lock.
        self.rx.close();
        if self.rx.try_recv().is_ok() {
            state.return_slot(self.plugin_key);
            dispatch_locked(&mut state);
            self.coordinator.publish_status(&state);
        }
    }
}

impl FileSlotCoordinator {
    pub(crate) fn new(global_capacity: usize, per_provider_limit: usize) -> Self {
        let (status, _) = watch::channel(FileSlotStatus::default());
        Self {
            state: Mutex::new(CoordinatorState {
                global_capacity,
                global_available: global_capacity,
                per_provider_limit,
                plugin_in_use: HashMap::new(),
                next_id: 1,
                waiters: VecDeque::new(),
            }),
            status,
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<FileSlotStatus> {
        self.status.subscribe()
    }

    fn publish_status(&self, state: &CoordinatorState) {
        let next = state.status();
        self.status.send_if_modified(|current| {
            if *current == next {
                false
            } else {
                *current = next;
                true
            }
        });
    }

    pub(crate) async fn acquire(self: &Arc<Self>, plugin_key: u64) -> SlotPermit {
        let mut guard = {
            let mut state = self
                .state
                .lock()
                .expect("plugin file slot coordinator lock");
            if state.eligible(plugin_key) {
                state.take_slot(plugin_key);
                self.publish_status(&state);
                return SlotPermit {
                    coordinator: self.clone(),
                    plugin_key,
                };
            }
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            state.waiters.push_back(Waiter { id, plugin_key, tx });
            self.publish_status(&state);
            WaitGuard {
                coordinator: self.clone(),
                id,
                plugin_key,
                rx,
                completed: false,
            }
        };
        (&mut guard.rx)
            .await
            .expect("slot coordinator never drops queued sender without granting");
        guard.completed = true;
        SlotPermit {
            coordinator: self.clone(),
            plugin_key,
        }
    }

    fn release(&self, plugin_key: u64) {
        let mut state = self
            .state
            .lock()
            .expect("plugin file slot coordinator lock");
        state.return_slot(plugin_key);
        dispatch_locked(&mut state);
        self.publish_status(&state);
    }

    #[cfg(test)]
    fn available(&self) -> usize {
        self.state
            .lock()
            .expect("plugin file slot coordinator lock")
            .global_available
    }
}

fn dispatch_locked(state: &mut CoordinatorState) {
    while state.global_available > 0 {
        let Some(index) = state
            .waiters
            .iter()
            .position(|waiter| state.eligible(waiter.plugin_key))
        else {
            break;
        };
        let waiter = state.waiters.remove(index).expect("eligible file waiter");
        if waiter.tx.send(()).is_ok() {
            state.take_slot(waiter.plugin_key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    fn poll_once<F: std::future::Future + Unpin>(future: &mut F) -> Poll<F::Output> {
        let mut cx = Context::from_waker(Waker::noop());
        std::pin::Pin::new(future).poll(&mut cx)
    }

    #[test]
    fn grants_the_oldest_eligible_waiter_across_plugins() {
        let pool = Arc::new(FileSlotCoordinator::new(2, 1));
        let Poll::Ready(a) = poll_once(&mut Box::pin(pool.acquire(1))) else {
            panic!("first plugin should be admitted")
        };
        let Poll::Ready(b) = poll_once(&mut Box::pin(pool.acquire(2))) else {
            panic!("second plugin should be admitted")
        };
        let mut first = Box::pin(pool.acquire(1));
        let mut second = Box::pin(pool.acquire(2));
        let mut third = Box::pin(pool.acquire(3));
        assert!(poll_once(&mut first).is_pending());
        assert!(poll_once(&mut second).is_pending());
        assert!(poll_once(&mut third).is_pending());

        drop(b);
        assert!(poll_once(&mut first).is_pending());
        assert!(poll_once(&mut third).is_pending());
        let Poll::Ready(second) = poll_once(&mut second) else {
            panic!("a saturated plugin must not block eligible waiters")
        };
        drop(a);
        assert!(poll_once(&mut third).is_pending());
        assert!(poll_once(&mut first).is_ready());
        assert!(poll_once(&mut third).is_ready());
        drop(second);
        assert_eq!(pool.available(), 2);
    }

    #[test]
    fn cancelling_queued_and_already_woken_waiters_never_leaks_permits() {
        let pool = Arc::new(FileSlotCoordinator::new(1, 1));
        let status = pool.subscribe();
        let holder = match poll_once(&mut Box::pin(pool.acquire(1))) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("initial permit"),
        };

        let mut cancel_before = Box::pin(pool.acquire(1));
        let mut cancel_after = Box::pin(pool.acquire(1));
        let mut survivor = Box::pin(pool.acquire(1));
        assert!(poll_once(&mut cancel_before).is_pending());
        assert!(poll_once(&mut cancel_after).is_pending());
        assert!(poll_once(&mut survivor).is_pending());
        assert_eq!(
            *status.borrow(),
            FileSlotStatus {
                active: 1,
                queued: 3,
            }
        );

        drop(cancel_before);
        assert_eq!(status.borrow().queued, 2);

        drop(holder);
        assert!(poll_once(&mut survivor).is_pending());

        // Dropping cancel_after without polling returns its already-reserved permit to survivor.
        drop(cancel_after);
        let survivor_permit = match poll_once(&mut survivor) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("survivor must inherit permit from dropped woken waiter"),
        };
        assert_eq!(pool.available(), 0);
        drop(survivor_permit);
        assert_eq!(pool.available(), 1);
        assert_eq!(*status.borrow(), FileSlotStatus::default());
    }
}
