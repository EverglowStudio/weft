#![cfg(feature = "std")]

use std::{
    cell::Cell,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
};
use tracing::{
    dispatcher,
    metadata::{LevelFilter, Metadata},
    span,
    subscriber::{Interest, Subscriber},
    Dispatch, Event, Level,
};

thread_local! {
    static OPEN: Cell<bool> = const { Cell::new(false) };
}
static EVENTS: AtomicUsize = AtomicUsize::new(0);

struct Dynamic;

impl Subscriber for Dynamic {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }
    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::DEBUG)
    }
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        OPEN.with(Cell::get)
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, _: &Event<'_>) {
        EVENTS.fetch_add(1, Ordering::SeqCst);
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

fn probe_and_emit() -> bool {
    let enabled = tracing::event_enabled!(Level::DEBUG, event, phase, elapsed_ns);
    if enabled {
        tracing::debug!(event = "phase", phase = "apply", elapsed_ns = 1_u64);
    }
    enabled
}

#[test]
fn registered_dispatch_does_not_replace_the_current_thread_filter() {
    let dispatch: tracing_core::Dispatch = Dispatch::new(Dynamic);
    assert!(!thread::spawn(probe_and_emit).join().unwrap());

    dispatcher::with_default(&dispatch, || {
        OPEN.with(|open| open.set(true));
        assert!(probe_and_emit());

        let child_dispatch = dispatch.clone();
        assert!(!thread::spawn(move || {
            dispatcher::with_default(&child_dispatch, probe_and_emit)
        })
        .join()
        .unwrap());

        OPEN.with(|open| open.set(false));
        assert!(!probe_and_emit());
    });
    assert_eq!(EVENTS.load(Ordering::SeqCst), 1);
}
