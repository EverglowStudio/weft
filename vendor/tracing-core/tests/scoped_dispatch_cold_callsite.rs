#![cfg(feature = "std")]

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    thread,
};
use tracing::{
    metadata::{LevelFilter, Metadata},
    span,
    subscriber::{Interest, Subscriber},
    Event,
};

static CONTROL: AtomicUsize = AtomicUsize::new(0);
static SHARED: AtomicUsize = AtomicUsize::new(0);

struct Counts;

impl Subscriber for Counts {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }
    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::INFO)
    }
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && matches!(metadata.target(), "control" | "shared")
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        match event.metadata().target() {
            "control" => CONTROL.fetch_add(1, Ordering::SeqCst),
            "shared" => SHARED.fetch_add(1, Ordering::SeqCst),
            _ => panic!("unexpected event"),
        };
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

// Adapted from upstream PR #3615, scoped_dispatch_cold_callsite.rs.
// Keep this test in its own binary: a second live Dispatch masks JustOne.
#[test]
fn scoped_subscriber_observes_callsite_first_hit_before_it_was_set() {
    fn emit() {
        tracing::info!(target: "shared", "shared callsite");
    }

    // The annotation rejects accidentally testing a registry core through the
    // macros while this integration test links to a different vendored core.
    let dispatch: tracing_core::Dispatch = tracing::Dispatch::new(Counts);

    // The only live Dispatch is registered but not installed on either thread.
    // Cold registration must consult it, while event delivery remains scoped.
    thread::spawn(emit).join().unwrap();
    assert_eq!(CONTROL.load(Ordering::SeqCst), 0);
    assert_eq!(SHARED.load(Ordering::SeqCst), 0);

    tracing::dispatcher::with_default(&dispatch, || {
        tracing::info!(target: "control", "control");
        emit();
    });

    assert_eq!(CONTROL.load(Ordering::SeqCst), 1);
    assert_eq!(SHARED.load(Ordering::SeqCst), 1);
}
