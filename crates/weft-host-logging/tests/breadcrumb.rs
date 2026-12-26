#![cfg(not(target_arch = "wasm32"))]

//! R16: `rust-state` `tracing` feature `rust_state::breadcrumb` DEBUG events
//! pass cleanly through `weft-host-logging`'s `EventLayer` with zero restricted
//! field rejections or drops.

use futures::StreamExt;
use rust_state::{Context, Engine, Event, Feature, Input, TaskId};
use serde_json::Value;
use std::{fs, num::NonZeroUsize, time::Duration};
use weft_host_logging::{ACTIVE_FILE, Counts, Logging};

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct BreadcrumbProbe {
    value: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ProbeIntent {
    Start,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ProbeReply {
    Done(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ProbeWork {
    Compute,
}

impl Feature for BreadcrumbProbe {
    const SCHEMA: &'static str = "test.breadcrumb/v1";
    type Intent = ProbeIntent;
    type Reply = ProbeReply;
    type Work = ProbeWork;
    type ExpectedReply = ();
    type Fact = u64;
    type View = u64;
    type Metric = ();

    fn expected(_: &Self::Work) -> Self::ExpectedReply {}

    fn accepts(&self, _: TaskId, _: &(), _: &Self::Reply) -> bool {
        true
    }

    fn view(&self) -> Self::View {
        self.value
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send(ProbeIntent::Start) => {
                cx.run(ProbeWork::Compute);
            }
            Input::Receive {
                reply: ProbeReply::Done(v),
                ..
            } => {
                self.value = *v;
                cx.fact(*v);
            }
        }
    }
}

#[tokio::test]
async fn rust_state_breadcrumb_debug_events_pass_event_layer_unrejected() {
    let directory = tempfile::tempdir().expect("log directory");
    let logging =
        Logging::open(directory.path(), "rust_state::breadcrumb=debug").expect("open logging");
    logging.install_global().expect("install global subscriber");

    let engine = Engine::builder(BreadcrumbProbe::default())
        .events(NonZeroUsize::new(16).unwrap())
        .start(|_, work, _| async move {
            match work {
                ProbeWork::Compute => Ok(ProbeReply::Done(42)),
            }
        })
        .expect("start engine");

    let mut facts = engine.facts(0).expect("subscribe facts");
    let _ = engine
        .dispatch(ProbeIntent::Start)
        .await
        .expect("dispatch start");
    let fact = tokio::time::timeout(TIMEOUT, facts.next())
        .await
        .expect("fact deadline")
        .expect("fact emitted");
    assert!(
        matches!(fact, Event::Item { value: 42, .. }),
        "unexpected fact: {fact:?}"
    );

    engine.shutdown().await.expect("shutdown engine");
    let counts = tokio::time::timeout(TIMEOUT, logging.close())
        .await
        .expect("close deadline")
        .expect("drain and sync");
    assert_eq!(
        counts,
        Counts::default(),
        "rust_state::breadcrumb DEBUG events must incur zero drops/rejections"
    );

    let bytes = fs::read(directory.path().join(ACTIVE_FILE)).expect("read active log");
    assert!(bytes.ends_with(b"\n"), "complete JSONL output");
    let breadcrumbs: Vec<Value> = bytes
        .split_inclusive(|b| *b == b'\n')
        .map(|line| serde_json::from_slice::<Value>(line).expect("valid JSON record"))
        .filter(|record| record["target"] == "rust_state::breadcrumb")
        .collect();
    assert!(
        breadcrumbs.len() >= 2,
        "expected send + reply breadcrumb DEBUG events, got {breadcrumbs:?}"
    );
    for record in &breadcrumbs {
        assert_eq!(record["level"], "DEBUG");
        assert_eq!(record["redacted_fields"], 0);
        let fields = record["fields"].as_object().expect("fields object");
        assert_eq!(fields["schema"], BreadcrumbProbe::SCHEMA);
        for key in [
            "seq",
            "admission",
            "runs",
            "cancels",
            "facts",
            "pending",
            "draining",
        ] {
            assert!(fields.contains_key(key), "missing breadcrumb field {key}");
        }
    }
}
