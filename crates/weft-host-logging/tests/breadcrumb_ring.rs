#![cfg(not(target_arch = "wasm32"))]

//! Captures live `rust_state::breadcrumb` DEBUG events emitted by `Engine`
//! through `ClientLogRingLayer` and verifies R13 revocation clears them.

use futures::StreamExt;
use rust_state::{Context, Engine, Event, Feature, Input, TaskId};
use std::{num::NonZeroUsize, time::Duration};
use tracing_subscriber::prelude::*;
use weft_host_logging::{ClientLogRing, ClientLogRingLayer};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct RingProbe(u64);

#[derive(Clone, Debug, PartialEq, Eq)]
enum RingIntent {
    Ping,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RingReply {
    Pong(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RingWork {
    Compute,
}

impl Feature for RingProbe {
    const SCHEMA: &'static str = "test.ring_breadcrumb/v1";
    type Intent = RingIntent;
    type Reply = RingReply;
    type Work = RingWork;
    type ExpectedReply = ();
    type Fact = u64;
    type View = u64;
    type Metric = ();

    fn expected(_: &Self::Work) -> Self::ExpectedReply {}
    fn accepts(&self, _: TaskId, _: &(), _: &Self::Reply) -> bool {
        true
    }
    fn view(&self) -> Self::View {
        self.0
    }
    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send(RingIntent::Ping) => {
                cx.run(RingWork::Compute);
            }
            Input::Receive {
                reply: RingReply::Pong(v),
                ..
            } => {
                self.0 = *v;
                cx.fact(*v);
            }
        }
    }
}

#[tokio::test]
async fn client_log_ring_captures_live_engine_breadcrumbs_and_revokes() {
    let ring = ClientLogRing::new(64, 64 * 1024);
    let subscriber = tracing_subscriber::registry().with(ClientLogRingLayer::new(ring.clone()));
    tracing::subscriber::set_global_default(subscriber).expect("install ring subscriber");

    let engine = Engine::builder(RingProbe::default())
        .events(NonZeroUsize::new(8).unwrap())
        .start(|_, work, _| async move {
            match work {
                RingWork::Compute => Ok(RingReply::Pong(9)),
            }
        })
        .expect("start engine");

    let mut facts = engine.facts(0).expect("facts");
    let _ = engine.dispatch(RingIntent::Ping).await.expect("dispatch");
    let ev = tokio::time::timeout(Duration::from_secs(5), facts.next())
        .await
        .expect("fact deadline")
        .expect("fact");
    assert!(matches!(ev, Event::Item { value: 9, .. }));
    engine.shutdown().await.expect("shutdown");

    let snap = ring.snapshot();
    assert_eq!(snap.rejected, 0);
    let crumbs: Vec<_> = snap
        .entries
        .iter()
        .filter(|e| e.target == "rust_state::breadcrumb")
        .collect();
    assert!(
        crumbs.len() >= 2,
        "expected send + reply breadcrumb entries, got {:?}",
        snap.entries
    );
    assert_eq!(crumbs[0].level, "DEBUG");
    assert_eq!(
        crumbs[0].fields.get("schema").map(String::as_str),
        Some(RingProbe::SCHEMA)
    );
    assert!(crumbs[0].fields.contains_key("seq"));
    assert!(crumbs[0].fields.contains_key("admission"));

    ring.revoke();
    assert!(ring.is_empty());
    assert_eq!(ring.bytes(), 0);
    assert_eq!(ring.revoked_generation(), 1);
}
