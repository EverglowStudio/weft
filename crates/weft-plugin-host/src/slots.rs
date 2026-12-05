//! Bounded continuation-priority slot pool for file operations.
//!
//! Fresh calls and multi-window continuation reads share the same slot pool without
//! holding an old slot or lease across windows. Continuations take priority while
//! regular waiters are queued, up to `CONTINUATION_PRIORITY_LIMIT` consecutive grants,
//! after which one regular waiter is granted to prevent starvation.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::oneshot;

/// Maximum number of consecutive continuation slot grants while a non-continuation
/// waiter is queued before yielding one slot to a regular waiter.
pub const CONTINUATION_PRIORITY_LIMIT: usize = 4;

struct Waiter {
    id: u64,
    tx: oneshot::Sender<()>,
}

struct SlotState {
    available: usize,
    next_id: u64,
    consecutive_continuations: usize,
    continuations: VecDeque<Waiter>,
    regular: VecDeque<Waiter>,
}

pub(crate) struct SlotPool {
    state: Mutex<SlotState>,
}

pub(crate) struct SlotPermit {
    pool: Arc<SlotPool>,
}

impl Drop for SlotPermit {
    fn drop(&mut self) {
        self.pool.release();
    }
}

struct WaitGuard {
    pool: Arc<SlotPool>,
    id: u64,
    continuation: bool,
    rx: oneshot::Receiver<()>,
    completed: bool,
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        let mut state = self.pool.state.lock().expect("plugin slot pool lock");
        let queue = if self.continuation {
            &mut state.continuations
        } else {
            &mut state.regular
        };
        if let Some(pos) = queue.iter().position(|waiter| waiter.id == self.id) {
            queue.remove(pos);
            return;
        }
        // Not in queue: release_locked already popped this waiter and sent a permit
        // while holding this same lock. Close the channel and return the permit.
        self.rx.close();
        if self.rx.try_recv().is_ok() {
            release_locked(&mut state);
        }
    }
}

impl SlotPool {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            state: Mutex::new(SlotState {
                available: capacity,
                next_id: 1,
                consecutive_continuations: 0,
                continuations: VecDeque::new(),
                regular: VecDeque::new(),
            }),
        }
    }

    pub(crate) async fn acquire(self: &Arc<Self>, continuation: bool) -> SlotPermit {
        let mut guard = {
            let mut state = self.state.lock().expect("plugin slot pool lock");
            if state.available > 0 {
                state.available -= 1;
                state.consecutive_continuations = 0;
                return SlotPermit { pool: self.clone() };
            }
            let id = state.next_id;
            state.next_id = state.next_id.wrapping_add(1);
            let (tx, rx) = oneshot::channel();
            let waiter = Waiter { id, tx };
            if continuation {
                state.continuations.push_back(waiter);
            } else {
                state.regular.push_back(waiter);
            }
            WaitGuard {
                pool: self.clone(),
                id,
                continuation,
                rx,
                completed: false,
            }
        };
        (&mut guard.rx)
            .await
            .expect("slot pool never drops queued sender without granting");
        guard.completed = true;
        SlotPermit { pool: self.clone() }
    }

    fn release(&self) {
        let mut state = self.state.lock().expect("plugin slot pool lock");
        release_locked(&mut state);
    }

    #[cfg(test)]
    fn available(&self) -> usize {
        self.state.lock().expect("plugin slot pool lock").available
    }
}

fn prune_closed(queue: &mut VecDeque<Waiter>) {
    queue.retain(|waiter| !waiter.tx.is_closed());
}

fn release_locked(state: &mut SlotState) {
    loop {
        prune_closed(&mut state.continuations);
        prune_closed(&mut state.regular);

        let has_cont = !state.continuations.is_empty();
        let has_reg = !state.regular.is_empty();

        let pick_continuation = match (has_cont, has_reg) {
            (true, true) => state.consecutive_continuations < CONTINUATION_PRIORITY_LIMIT,
            (true, false) => true,
            (false, true) => false,
            (false, false) => {
                state.available += 1;
                state.consecutive_continuations = 0;
                return;
            }
        };

        let waiter = if pick_continuation {
            state
                .continuations
                .pop_front()
                .expect("nonempty continuations queue")
        } else {
            state.regular.pop_front().expect("nonempty regular queue")
        };

        if waiter.tx.send(()).is_ok() {
            if pick_continuation {
                if has_reg {
                    state.consecutive_continuations += 1;
                } else {
                    state.consecutive_continuations = 0;
                }
            } else {
                state.consecutive_continuations = 0;
            }
            return;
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
        let pool = Arc::new(SlotPool::new(1));
        let holder = {
            let mut f = Box::pin(pool.acquire(false));
            match poll_once(&mut f) {
                Poll::Ready(permit) => permit,
                Poll::Pending => panic!("initial uncontended acquire must succeed"),
            }
        };
        assert_eq!(pool.available(), 0);

        let mut regular = vec![
            Box::pin(pool.acquire(false)),
            Box::pin(pool.acquire(false)),
        ];
        let mut continuations: Vec<_> = (0..9).map(|_| Box::pin(pool.acquire(true))).collect();
        for f in &mut regular {
            assert!(poll_once(f).is_pending());
        }
        for f in &mut continuations {
            assert!(poll_once(f).is_pending());
        }

        let mut granted = Vec::new();
        drop(holder);
        // Drain every waiter deterministically by polling after each permit release.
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
            vec!["c0", "c1", "c2", "c3", "r0", "c4", "c5", "c6", "c7", "r1", "c8"]
        );
        assert_eq!(pool.available(), 1);
    }

    #[test]
    fn cancelling_queued_and_already_woken_waiters_never_leaks_permits() {
        let pool = Arc::new(SlotPool::new(1));
        let holder = match poll_once(&mut Box::pin(pool.acquire(false))) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("initial permit"),
        };

        // Queue a continuation waiter that is dropped BEFORE release (still in queue),
        // a continuation waiter that is dropped AFTER release (already woken via oneshot),
        // and a surviving regular waiter that must receive the permit.
        let mut cancel_before = Box::pin(pool.acquire(true));
        let mut cancel_after = Box::pin(pool.acquire(true));
        let mut survivor = Box::pin(pool.acquire(false));
        assert!(poll_once(&mut cancel_before).is_pending());
        assert!(poll_once(&mut cancel_after).is_pending());
        assert!(poll_once(&mut survivor).is_pending());

        // Drop cancel_before while still queued.
        drop(cancel_before);

        // Release holder -> wakes cancel_after (continuation priority).
        drop(holder);
        assert!(poll_once(&mut survivor).is_pending());

        // Drop cancel_after WITHOUT polling it to completion -> its Drop guard must
        // reclaim the already-sent oneshot permit and hand it directly to survivor!
        drop(cancel_after);

        let survivor_permit = match poll_once(&mut survivor) {
            Poll::Ready(permit) => permit,
            Poll::Pending => panic!("survivor must inherit permit from dropped woken waiter"),
        };
        assert_eq!(pool.available(), 0);
        drop(survivor_permit);
        assert_eq!(pool.available(), 1);
    }
}
