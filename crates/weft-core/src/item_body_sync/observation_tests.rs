//! Drive the real Scheduler containers and TakenEntry ownership, without timers.
use super::*;
use crate::{BodySyncQueueLifecycle, BodySyncResident, BodySyncWindowState, ErrorCode};
use futures::{channel::oneshot, poll};
use std::task::Poll;

fn body(n: usize) -> ItemBodyState {
    ItemBodyState {
        key: ItemBodyKey {
            space: ItemSpaceKey {
                app_id: "platform".into(),
                workspace_id: "body-observation".into(),
            },
            item_id: format!("{n}@1"),
        },
        peer_id: Some(7),
        head: 2,
        applied_version: vec![],
        pending: 2,
        availability: ItemBodyAvailability::AwaitingInitialization,
        selected: true,
    }
}

fn admit(scheduler: &mut Scheduler, n: usize) {
    let state = body(n);
    scheduler.admit(state.clone(), Some(state));
}

fn take(scheduler: &mut Scheduler) -> TakenEntry {
    scheduler.take(&BTreeSet::new(), false).unwrap()
}

fn complete(scheduler: &mut Scheduler, mut taken: TakenEntry) {
    taken.entry.as_mut().unwrap().progress = Progress {
        pull: Some((7, 2)),
        push: Some((7, 2)),
    };
    scheduler.finish(taken, &BTreeSet::new());
}

fn resident(queues: &Arc<BodySyncQueues>, dirty: usize, completed: usize, owned_active: usize) {
    assert_eq!(
        queues.observer().snapshot().resident,
        BodySyncResident {
            dirty,
            completed,
            owned_active
        }
    );
}

#[test]
fn real_schedulers_aggregate_simultaneous_peaks_and_keep_owners_separate() {
    let queues = Arc::new(BodySyncQueues::default());
    let observer = queues.observer();
    let mut first = Scheduler::new(queues.clone()).unwrap();
    for n in 0..3 {
        admit(&mut first, n);
    }
    drop(first);
    let mut second = Scheduler::new(queues.clone()).unwrap();
    for n in 0..5 {
        admit(&mut second, n);
    }
    assert_eq!(observer.snapshot().total_high_water, 5); // Not 3 + 5.
    let mut first = Scheduler::new(queues.clone()).unwrap();
    for n in 0..3 {
        admit(&mut first, n);
    }
    resident(&queues, 8, 0, 0);
    assert_eq!(observer.snapshot().total_high_water, 8);
    let independent = Arc::new(BodySyncQueues::default());
    let mut third = Scheduler::new(independent.clone()).unwrap();
    admit(&mut third, 0);
    resident(&independent, 1, 0, 0);
    assert_eq!(observer.snapshot().total_high_water, 8);
    drop((first, second));
    resident(&queues, 0, 0, 0);
    assert_eq!(observer.snapshot().lifecycle, BodySyncQueueLifecycle::Open);
    assert_eq!(observer.snapshot().queued_high_water, 8);
}

#[test]
fn dirty_to_completed_keeps_the_same_peak_and_window_drop_releases_only_its_slot() {
    let queues = Arc::new(BodySyncQueues::default());
    let observer = queues.observer();
    let mut scheduler = Scheduler::new(queues.clone()).unwrap();
    for n in 0..4 {
        admit(&mut scheduler, n);
    }
    let window = observer.begin_window().unwrap();
    for _ in 0..4 {
        let taken = take(&mut scheduler);
        complete(&mut scheduler, taken);
    }
    resident(&queues, 0, 4, 0);
    assert_eq!(observer.snapshot().queued_high_water, 4); // Not max(D) + max(C).
    assert_eq!(observer.snapshot().total_high_water, 4);
    drop(window);
    let next = observer.begin_window().unwrap();
    assert_eq!(next.snapshot().resident.completed, 4);
    assert_eq!(next.snapshot().state, BodySyncWindowState::Installed);
    resident(&queues, 0, 4, 0);
}

#[test]
fn completed_eviction_reset_deselection_and_finish_conserve_real_entries() {
    let queues = Arc::new(BodySyncQueues::default());
    let mut scheduler = Scheduler::new(queues.clone()).unwrap();
    for n in 0..=MAX_DIRTY {
        admit(&mut scheduler, n);
        let taken = take(&mut scheduler);
        complete(&mut scheduler, taken);
    }
    resident(&queues, 0, MAX_DIRTY, 0);
    assert_eq!(queues.observer().snapshot().total_high_water, MAX_DIRTY + 1);
    assert!(
        !scheduler
            .completed
            .iter()
            .any(|(s, _)| s.key == body(0).key)
    );
    admit(&mut scheduler, 1); // Transfer cached progress, without another resident.
    admit(&mut scheduler, 1); // Existing dirty entry: update, not enqueue.
    resident(&queues, 1, MAX_DIRTY - 1, 0);
    let taken = take(&mut scheduler);
    scheduler.finish(taken, &BTreeSet::new()); // Already caught up from the cache.
    resident(&queues, 0, MAX_DIRTY, 0);
    scheduler.admit(
        ItemBodyState {
            selected: false,
            ..body(1)
        },
        None,
    );
    resident(&queues, 0, MAX_DIRTY - 1, 0);
    admit(&mut scheduler, MAX_DIRTY + 1);
    scheduler.reset();
    resident(&queues, 1, 0, 0);
    assert!(scheduler.dirty[0].remote.is_none());
    assert_eq!(
        scheduler.dirty[0]
            .progress
            .through(&body(MAX_DIRTY + 1), true),
        0
    );
    scheduler.admit(
        ItemBodyState {
            selected: false,
            ..body(MAX_DIRTY + 1)
        },
        None,
    );
    resident(&queues, 0, 0, 0);
    admit(&mut scheduler, 0);
    let taken = take(&mut scheduler);
    scheduler.finish(taken, &BTreeSet::new()); // Still dirty; Drop must not subtract A twice.
    resident(&queues, 1, 0, 0);
    let mut taken = take(&mut scheduler);
    taken.entry.as_mut().unwrap().local.selected = false;
    scheduler.finish(taken, &BTreeSet::new());
    resident(&queues, 0, 0, 0);
    assert_eq!(queues.observer().snapshot().total_high_water, MAX_DIRTY + 1);
}

#[test]
fn take_window_counts_owned_results_and_atomic_finish_without_peak_inflation() {
    let queues = Arc::new(BodySyncQueues::default());
    let observer = queues.observer();
    let mut scheduler = Scheduler::new(queues.clone()).unwrap();
    for n in 0..2 {
        admit(&mut scheduler, n);
    }
    let first = take(&mut scheduler);
    let second = take(&mut scheduler);
    let mut window = observer.begin_window().unwrap();
    resident(&queues, 0, 0, 2);
    assert_eq!(window.snapshot().queued_high_water, 0);
    assert_eq!(window.snapshot().total_high_water, 2);
    let mut other = Scheduler::new(queues.clone()).unwrap();
    for n in 0..3 {
        admit(&mut other, n);
    }
    assert_eq!(window.snapshot().queued_high_water, 3);
    assert_eq!(window.snapshot().total_high_water, 5);
    complete(&mut scheduler, first);
    complete(&mut scheduler, second);
    resident(&queues, 3, 2, 0);
    assert_eq!(window.snapshot().queued_high_water, 5);
    assert_eq!(window.snapshot().total_high_water, 5); // Not 7 while handing off A.
    let frozen = window.close();
    drop((scheduler, other));
    assert_eq!(window.snapshot(), frozen);
    assert_eq!(observer.snapshot().total_high_water, 5);
}

#[test]
fn single_window_reinstall_and_terminal_retention_do_not_pollute_old_handles() {
    let queues = Arc::new(BodySyncQueues::default());
    let observer = queues.observer();
    let clone = observer.clone();
    let mut scheduler = Scheduler::new(queues.clone()).unwrap();
    for n in 0..9 {
        admit(&mut scheduler, n);
    }
    for _ in 0..6 {
        drop(take(&mut scheduler));
    }
    let mut first = observer.begin_window().unwrap();
    assert_eq!(
        clone.begin_window().err().unwrap().code,
        ErrorCode::AlreadyExists
    );
    assert_eq!(first.snapshot().total_high_water, 3);
    for n in 9..11 {
        admit(&mut scheduler, n);
    }
    let old = first.close();
    assert_eq!(old.total_high_water, 5);
    assert_eq!(old.state, BodySyncWindowState::Closed);
    assert_eq!(observer.snapshot().total_high_water, 9);
    let mut second = clone.begin_window().unwrap();
    assert_eq!(first.close(), old);
    drop(first);
    assert_eq!(
        observer.begin_window().err().unwrap().code,
        ErrorCode::AlreadyExists
    );
    queues.begin_close();
    assert!(Scheduler::new(queues.clone()).is_none());
    assert_eq!(
        observer.snapshot().lifecycle,
        BodySyncQueueLifecycle::Closing
    );
    assert_eq!(
        observer.begin_window().err().unwrap().code,
        ErrorCode::FailedPrecondition
    );
    drop(scheduler);
    let final_value = second.snapshot();
    assert_eq!(final_value.resident.total(), 0);
    assert_eq!(final_value.total_high_water, 5);
    assert_eq!(final_value.state, BodySyncWindowState::OwnerDrained);
    assert_eq!(second.close(), final_value);
    queues.begin_close();
    assert_eq!(second.close(), final_value);
    assert_eq!(
        observer.snapshot().lifecycle,
        BodySyncQueueLifecycle::Drained
    );
    assert_eq!(observer.snapshot().total_high_water, 9);
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn observer_clones_can_install_only_one_window_concurrently() {
    let queues = Arc::new(BodySyncQueues::default());
    let observer = queues.observer();
    let start = std::sync::Barrier::new(3);
    let finished = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        let install = || {
            let clone = observer.clone();
            start.wait();
            let result = clone.begin_window();
            finished.wait();
            result
        };
        let left = scope.spawn(install);
        let right = scope.spawn(install);
        start.wait();
        finished.wait();
        let results = [left.join().unwrap(), right.join().unwrap()];
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(results.iter().filter(|r| r.is_err()).count(), 1);
        assert_eq!(
            results.iter().find_map(|r| r.as_ref().err()).unwrap().code,
            ErrorCode::AlreadyExists
        );
    });
    assert!(observer.begin_window().is_ok());
}

#[test]
fn scheduler_and_taken_drop_orders_never_pretend_early_drain() {
    for scheduler_first in [true, false] {
        let queues = Arc::new(BodySyncQueues::default());
        let mut scheduler = Scheduler::new(queues.clone()).unwrap();
        admit(&mut scheduler, 0);
        let taken = take(&mut scheduler);
        let observer = queues.observer();
        let window = observer.begin_window().unwrap();
        queues.begin_close();
        if scheduler_first {
            drop(scheduler);
            resident(&queues, 0, 0, 1);
            assert_eq!(
                observer.snapshot().lifecycle,
                BodySyncQueueLifecycle::Closing
            );
            drop(taken);
        } else {
            drop(taken);
            resident(&queues, 0, 0, 0);
            assert_eq!(
                observer.snapshot().lifecycle,
                BodySyncQueueLifecycle::Closing
            );
            drop(scheduler);
        }
        assert_eq!(
            observer.snapshot().lifecycle,
            BodySyncQueueLifecycle::Drained
        );
        assert_eq!(window.snapshot().state, BodySyncWindowState::OwnerDrained);
    }
}

// Only completion is controlled here; containers and owned values are production types.
async fn released(
    taken: TakenEntry,
    release: oneshot::Receiver<bool>,
) -> Result<Option<TakenEntry>, ConnectError> {
    if release.await.unwrap() {
        Ok(Some(taken))
    } else {
        Err(ConnectError::unavailable("controlled transfer failure"))
    }
}

#[tokio::test]
async fn join_error_releases_one_active_then_drops_the_unconsumed_success_exactly_once() {
    let queues = Arc::new(BodySyncQueues::default());
    let mut scheduler = Scheduler::new(queues.clone()).unwrap();
    for n in 0..2 {
        admit(&mut scheduler, n);
    }
    let (left_tx, left_rx) = oneshot::channel();
    let (right_tx, right_rx) = oneshot::channel();
    let left = released(take(&mut scheduler), left_rx);
    let right = released(take(&mut scheduler), right_rx);
    let mut joined = Box::pin(async move { futures::join!(left, right) });
    assert!(poll!(joined.as_mut()).is_pending());
    left_tx.send(false).unwrap();
    assert!(poll!(joined.as_mut()).is_pending());
    resident(&queues, 0, 0, 1);
    right_tx.send(true).unwrap();
    let Poll::Ready((left, right)) = poll!(joined.as_mut()) else {
        panic!("both released")
    };
    resident(&queues, 0, 0, 1); // The successful result, not an RPC, owns this entry.
    let result = (|| -> Result<(), ConnectError> {
        for result in [left, right] {
            if let Some(taken) = result? {
                scheduler.finish(taken, &BTreeSet::new());
            }
        }
        Ok(())
    })();
    assert_eq!(result.unwrap_err().code, ErrorCode::Unavailable);
    resident(&queues, 0, 0, 0);
    drop(joined);
    resident(&queues, 0, 0, 0);
}

#[tokio::test]
async fn successful_join_result_waits_with_its_sibling_and_unpolled_drop_releases_entries() {
    let queues = Arc::new(BodySyncQueues::default());
    let mut scheduler = Scheduler::new(queues.clone()).unwrap();
    for n in 0..2 {
        admit(&mut scheduler, n);
    }
    let (left_tx, left_rx) = oneshot::channel();
    let (_right_tx, right_rx) = oneshot::channel();
    let left = released(take(&mut scheduler), left_rx);
    let right = released(take(&mut scheduler), right_rx);
    let mut joined = Box::pin(async move { futures::join!(left, right) });
    left_tx.send(true).unwrap();
    assert!(poll!(joined.as_mut()).is_pending());
    resident(&queues, 0, 0, 2);
    drop(joined);
    resident(&queues, 0, 0, 0);
    admit(&mut scheduler, 2);
    let (_tx, rx) = oneshot::channel();
    let never_polled = released(take(&mut scheduler), rx);
    resident(&queues, 0, 0, 1);
    drop(never_polled);
    resident(&queues, 0, 0, 0);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn owner_close_and_drop_cannot_fake_drain_of_an_externally_owned_scheduler() {
    // The same scheduler ownership boundary is used by externally owned route futures.
    // Exercise real Owner close/drop while retaining that boundary outside item_peers.
    for explicit_close in [true, false] {
        let owner = crate::service::Owner::open("sqlite::memory:")
            .await
            .unwrap();
        let weak = Arc::downgrade(&owner);
        let mut actor_changes = owner.changes();
        let observer = owner.body_sync_queue_observer();
        let window = observer.begin_window().unwrap();
        let mut scheduler = Scheduler::new(owner.body_sync_queues.clone()).unwrap();
        admit(&mut scheduler, 0);
        let taken = take(&mut scheduler);
        if explicit_close {
            owner.close().await.unwrap();
        }
        drop(owner);
        assert!(weak.upgrade().is_none());
        assert_eq!(
            observer.snapshot().lifecycle,
            BodySyncQueueLifecycle::Closing
        );
        assert_eq!(observer.snapshot().resident.owned_active, 1);
        drop(scheduler);
        assert_eq!(
            observer.snapshot().lifecycle,
            BodySyncQueueLifecycle::Closing
        );
        drop(taken);
        assert_eq!(
            observer.snapshot().lifecycle,
            BodySyncQueueLifecycle::Drained
        );
        assert_eq!(window.snapshot().state, BodySyncWindowState::OwnerDrained);
        assert_eq!(window.snapshot().total_high_water, 1);
        // Wait for the existing actor's sender to go away, retaining no Owner/DB.
        while actor_changes.changed().await.is_ok() {}
    }
}
