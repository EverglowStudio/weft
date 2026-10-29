#![cfg(feature = "std")]

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Barrier,
    },
    thread,
    time::Duration,
};
use tracing::{
    callsite::{self, DefaultCallsite},
    metadata::{Kind, LevelFilter, Metadata},
    span,
    subscriber::{self, Interest, Subscriber},
    Dispatch, Event, Level,
};

struct LastOwner {
    entered: AtomicBool,
    registered: mpsc::Sender<()>,
    resume: Arc<Barrier>,
    dropped: mpsc::Sender<()>,
}

impl Subscriber for LastOwner {
    fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
        if meta.target() == "snapshot-drop" && !self.entered.swap(true, Ordering::SeqCst) {
            self.registered.send(()).unwrap();
            self.resume.wait();
        }
        Interest::always()
    }
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

impl Drop for LastOwner {
    fn drop(&mut self) {
        // Exercise reentrant registration from destruction; never install a
        // global subscriber or keep a second Dispatch as a workaround.
        drop(Dispatch::new(subscriber::NoSubscriber::default()));
        self.dropped.send(()).unwrap();
    }
}

#[test]
fn last_snapshot_owner_drops_after_registry_guards() {
    let callsite = {
        static __CALLSITE: DefaultCallsite = tracing::callsite2! {
            name: "snapshot-drop",
            kind: Kind::EVENT,
            target: "snapshot-drop",
            level: Level::DEBUG,
            fields:
        };
        &__CALLSITE
    };
    let empty_callsite = {
        static __CALLSITE: DefaultCallsite = tracing::callsite2! {
            name: "after-snapshot-drop",
            kind: Kind::EVENT,
            level: Level::DEBUG,
            fields:
        };
        &__CALLSITE
    };

    let (registered, entered) = mpsc::channel();
    let (dropped, drop_finished) = mpsc::channel();
    let (finished, worker_finished) = mpsc::channel();
    let resume = Arc::new(Barrier::new(2));
    let dispatch: tracing_core::Dispatch = Dispatch::new(LastOwner {
        entered: AtomicBool::new(false),
        registered,
        resume: resume.clone(),
        dropped,
    });
    let worker = thread::spawn(move || {
        callsite.interest();
        finished.send(()).unwrap();
    });

    entered.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(dispatch);
    assert_eq!(drop_finished.try_recv(), Err(mpsc::TryRecvError::Empty));
    resume.wait();
    drop_finished.recv_timeout(Duration::from_secs(5)).unwrap();
    worker_finished
        .recv_timeout(Duration::from_secs(5))
        .unwrap();
    worker.join().unwrap();

    // No live subscriber remains. An explicit reconfiguration must restore
    // the existing OFF/never fast paths, without a permanent fallback dispatch.
    callsite::rebuild_interest_cache();
    assert_eq!(LevelFilter::current(), LevelFilter::OFF);
    assert!(empty_callsite.interest().is_never());
    assert!(!tracing::enabled!(Level::TRACE));
}
