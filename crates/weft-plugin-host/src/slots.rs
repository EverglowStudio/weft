//! Unified bounded continuation-priority slot coordinator for file operations.
//!
//! Per-plugin limits and global host limits are enforced together under a single
//! coordinator so a waiting call never holds one slot while blocked on the other,
//! and so the `CONTINUATION_PRIORITY_LIMIT` (`K = 4`) yield holds across all plugins
//! sharing host capacity.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::{oneshot, watch};

/// Maximum number of consecutive continuation slot grants while a non-continuation
/// waiter is queued before yielding one slot to a regular waiter.
pub const CONTINUATION_PRIORITY_LIMIT: usize = 4;

/// Live counts of active and queued file-lane operations on a `Host`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FileSlotStatus {
    pub active: usize,
    pub queued_continuations: usize,
    pub queued_regular: usize,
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
    consecutive_continuations: usize,
    continuations: VecDeque<Waiter>,
    regular: VecDeque<Waiter>,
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
            queued_continuations: self.continuations.len(),
            queued_regular: self.regular.len(),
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
    continuation: bool,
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
        let queue = if self.continuation {
            &mut state.continuations
        } else {
            &mut state.regular
        };
        if let Some(pos) = queue.iter().position(|waiter| waiter.id == self.id) {
            queue.remove(pos);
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
                consecutive_continuations: 0,
                continuations: VecDeque::new(),
                regular: VecDeque::new(),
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

    pub(crate) async fn acquire(
        self: &Arc<Self>,
        plugin_key: u64,
        continuation: bool,
    ) -> SlotPermit {
        let mut guard = {
            let mut state = self
                .state
                .lock()
                .expect("plugin file slot coordinator lock");
            if state.eligible(plugin_key) {
                state.take_slot(plugin_key);
                if state.regular.is_empty() {
                    state.consecutive_continuations = 0;
                } else if continuation {
                    state.consecutive_continuations =
                        state.consecutive_continuations.saturating_add(1);
                }
                self.publish_status(&state);
                return SlotPermit {
                    coordinator: self.clone(),
                    plugin_key,
                };
            }
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            let waiter = Waiter { id, plugin_key, tx };
            if continuation {
                state.continuations.push_back(waiter);
            } else {
                state.regular.push_back(waiter);
            }
            self.publish_status(&state);
            WaitGuard {
                coordinator: self.clone(),
                id,
                plugin_key,
                continuation,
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

fn prune_closed(queue: &mut VecDeque<Waiter>) {
    queue.retain(|waiter| !waiter.tx.is_closed());
}

fn dispatch_locked(state: &mut CoordinatorState) {
    while state.global_available > 0 {
        prune_closed(&mut state.continuations);
        prune_closed(&mut state.regular);

        let cont_idx = state
            .continuations
            .iter()
            .position(|waiter| state.eligible(waiter.plugin_key));
        let reg_idx = state
            .regular
            .iter()
            .position(|waiter| state.eligible(waiter.plugin_key));
        let has_any_regular = !state.regular.is_empty();

        let pick_continuation = match (cont_idx, reg_idx) {
            (Some(_), Some(_)) => state.consecutive_continuations < CONTINUATION_PRIORITY_LIMIT,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => {
                if !has_any_regular {
                    state.consecutive_continuations = 0;
                }
                return;
            }
        };

        let waiter = if pick_continuation {
            state
                .continuations
                .remove(cont_idx.expect("eligible continuation index"))
                .expect("eligible continuation waiter")
        } else {
            state
                .regular
                .remove(reg_idx.expect("eligible regular index"))
                .expect("eligible regular waiter")
        };

        if waiter.tx.send(()).is_ok() {
            state.take_slot(waiter.plugin_key);
            if pick_continuation {
                if has_any_regular {
                    state.consecutive_continuations =
                        state.consecutive_continuations.saturating_add(1);
                } else {
                    state.consecutive_continuations = 0;
                }
            } else {
                state.consecutive_continuations = 0;
            }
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
    fn continuation_priority_grants_k_times_then_yields_to_regular_waiter() {
        let pool = Arc::new(FileSlotCoordinator::new(1, 1));
        let holder = match poll_once(&mut Box::pin(pool.acquire(1, false))) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("initial uncontended acquire must succeed"),
        };
        assert_eq!(pool.available(), 0);

        let mut regular = vec![
            Box::pin(pool.acquire(1, false)),
            Box::pin(pool.acquire(1, false)),
        ];
        let mut continuations: Vec<_> = (0..9).map(|_| Box::pin(pool.acquire(1, true))).collect();
        for f in &mut regular {
            assert!(poll_once(f).is_pending());
        }
        for f in &mut continuations {
            assert!(poll_once(f).is_pending());
        }

        let mut granted = Vec::new();
        drop(holder);
        while granted.len() < 11 {
            let mut next_permit = None;
            for (idx, f) in continuations.iter_mut().enumerate() {
                if !granted.iter().any(|g| g == &format!("c{idx}"))
                    && let Poll::Ready(permit) = poll_once(f)
                {
                    granted.push(format!("c{idx}"));
                    next_permit = Some(permit);
                    break;
                }
            }
            if next_permit.is_none() {
                for (idx, f) in regular.iter_mut().enumerate() {
                    if !granted.iter().any(|g| g == &format!("r{idx}"))
                        && let Poll::Ready(permit) = poll_once(f)
                    {
                        granted.push(format!("r{idx}"));
                        next_permit = Some(permit);
                        break;
                    }
                }
            }
            let permit = next_permit.expect("exactly one waiter must be woken on each release");
            drop(permit);
        }

        assert_eq!(
            granted,
            vec![
                "c0", "c1", "c2", "c3", "r0", "c4", "c5", "c6", "c7", "r1", "c8"
            ]
        );
        assert_eq!(pool.available(), 1);
    }

    #[test]
    fn shared_coordinator_enforces_k4_yield_across_two_plugins_sharing_global_slot() {
        let pool = Arc::new(FileSlotCoordinator::new(1, 1));
        let holder_a = match poll_once(&mut Box::pin(pool.acquire(1, false))) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("initial permit"),
        };

        // Plugin A has 1 waiting regular call and 4 continuation calls; Plugin B has 1
        // continuation call. Across BOTH plugins combined, at most 4 continuations may
        // run before Plugin A's waiting regular call is admitted (never 5).
        let mut a_reg = Box::pin(pool.acquire(1, false));
        let mut b_cont = Box::pin(pool.acquire(2, true));
        let mut a_conts: Vec<_> = (0..4).map(|_| Box::pin(pool.acquire(1, true))).collect();
        assert!(poll_once(&mut a_reg).is_pending());
        assert!(poll_once(&mut b_cont).is_pending());
        for f in &mut a_conts {
            assert!(poll_once(f).is_pending());
        }

        let mut order = Vec::new();
        drop(holder_a);
        while order.len() < 6 {
            let permit = if !order.contains(&"b_cont")
                && let Poll::Ready(p) = poll_once(&mut b_cont)
            {
                order.push("b_cont");
                p
            } else if !order.contains(&"a_reg")
                && let Poll::Ready(p) = poll_once(&mut a_reg)
            {
                order.push("a_reg");
                p
            } else {
                let mut found = None;
                for (idx, f) in a_conts.iter_mut().enumerate() {
                    let label = ["a_c0", "a_c1", "a_c2", "a_c3"][idx];
                    if !order.contains(&label)
                        && let Poll::Ready(p) = poll_once(f)
                    {
                        order.push(label);
                        found = Some(p);
                        break;
                    }
                }
                found.expect("one waiter must wake")
            };
            drop(permit);
        }

        assert_eq!(
            order,
            vec!["b_cont", "a_c0", "a_c1", "a_c2", "a_reg", "a_c3"]
        );
        assert_eq!(pool.available(), 1);
    }

    #[test]
    fn cancelling_queued_and_already_woken_waiters_never_leaks_permits() {
        let pool = Arc::new(FileSlotCoordinator::new(1, 1));
        let status = pool.subscribe();
        let holder = match poll_once(&mut Box::pin(pool.acquire(1, false))) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("initial permit"),
        };

        let mut cancel_before = Box::pin(pool.acquire(1, true));
        let mut cancel_after = Box::pin(pool.acquire(1, true));
        let mut survivor = Box::pin(pool.acquire(1, false));
        assert!(poll_once(&mut cancel_before).is_pending());
        assert!(poll_once(&mut cancel_after).is_pending());
        assert!(poll_once(&mut survivor).is_pending());
        assert_eq!(
            *status.borrow(),
            FileSlotStatus {
                active: 1,
                queued_continuations: 2,
                queued_regular: 1,
            }
        );

        drop(cancel_before);
        assert_eq!(status.borrow().queued_continuations, 1);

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
