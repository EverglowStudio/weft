use super::{ItemBodyKey, ItemBodySnapshot, ItemSnapshot, item_key, task_error};
use crate::{UiError, UiPhase};
use futures::StreamExt;
use rust_runtime::{self as rt, BoxStream, CancellationToken};
use rust_state::{Context, Feature, Input};
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::mpsc;
use weft_core::client::Client;

// Core sends two-second heartbeats, including unchanged snapshots.
const WATCH_IDLE_TIMEOUT: Duration = Duration::from_secs(6);

#[derive(Clone, Copy)]
pub(super) enum Channel {
    Metadata,
    Body,
}
pub(super) enum Update {
    Metadata(ItemSnapshot),
    Body(ItemBodySnapshot),
    Failed {
        channel: Channel,
        error: UiError,
        exhausted: bool,
    },
}
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) enum Observation {
    #[default]
    Connecting,
    Ready,
    Failed {
        error: UiError,
        exhausted: bool,
    },
}

// Only connection signals enter the store. Snapshots stay with the document actor.
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Watches {
    metadata: Observation,
    body: Observation,
}

impl Watches {
    pub fn error(&self) -> Option<&UiError> {
        match (&self.metadata, &self.body) {
            (Observation::Failed { error, .. }, _) | (_, Observation::Failed { error, .. }) => {
                Some(error)
            }
            _ => None,
        }
    }
}

impl Feature for Watches {
    const SCHEMA: &'static str = "weft.document.watches.v1";
    type Intent = (Channel, Observation);
    type Reply = Infallible;
    type Work = Infallible;
    type Fact = Infallible;
    type View = UiPhase;
    type Metric = Infallible;

    fn view(&self) -> UiPhase {
        use Observation::{Connecting, Failed, Ready};
        match (&self.metadata, &self.body) {
            (
                Failed {
                    exhausted: true, ..
                },
                _,
            )
            | (
                _,
                Failed {
                    exhausted: true, ..
                },
            ) => UiPhase::Disconnected,
            (Failed { .. }, _) | (_, Failed { .. }) => UiPhase::Reconnecting,
            (Connecting, _) | (_, Connecting) => UiPhase::Connecting,
            (Ready, Ready) => UiPhase::Ready,
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        _: &mut Context<Self::Work, Self::Fact>,
    ) {
        match input {
            Input::Send((Channel::Metadata, status)) => self.metadata = status.clone(),
            Input::Send((Channel::Body, status)) => self.body = status.clone(),
            Input::Receive { reply, .. } => match *reply {},
        }
    }
}

pub(super) async fn run(
    client: Client,
    key: ItemBodyKey,
    channel: Channel,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) -> Result<(), UiError> {
    let mut cleanup = Ok(());
    let mut failures = 0_u32;
    loop {
        if stop.is_cancelled() {
            return cleanup;
        }
        // Await the previous attempt's CallContext cleanup before publishing failure or resubscribing.
        let task = weft_core::spawn(once(
            client.clone(),
            key.clone(),
            channel,
            tx.clone(),
            stop.clone(),
        ));
        let outcome = task.wait_outcome().await;
        cleanup = cleanup.and(outcome.cleanup.map_err(super::cleanup_error));
        let (error, items) = match outcome.business {
            Ok(Some(value)) => value,
            Ok(None) => return cleanup,
            Err(error) => (task_error(error), 0),
        };
        if items > 2 {
            failures = 0;
        }
        failures += 1;
        let exhausted = failures > 6;
        tokio::select! { biased; _ = stop.cancelled() => return cleanup,
            result = tx.send(Update::Failed { channel, error, exhausted }) => if result.is_err() { return cleanup; }
        }
        if exhausted {
            return cleanup;
        }
        tokio::select! { biased; _ = stop.cancelled() => return cleanup,
            _ = rt::sleep(Duration::from_millis(250 * (1_u64 << (failures - 1).min(4)))) => {}
        }
    }
}

fn source(
    client: Client,
    key: ItemBodyKey,
    channel: Channel,
) -> BoxStream<'static, Result<Update, UiError>> {
    Box::pin(async_stream::try_stream! {
        match channel {
            Channel::Metadata => {
                let mut snapshot = client.item_snapshot(item_key(&key)).await.map_err(UiError::from)?;
                yield Update::Metadata(snapshot.clone());
                let mut stream = client.item_watch(key.space.clone());
                while let Some(item) = stream.next().await {
                    let version = item.map_err(UiError::from)?;
                    if version != snapshot.state {
                        // Never pair item_get with a separately obtained organization version.
                        snapshot = client.item_snapshot(item_key(&key)).await.map_err(UiError::from)?;
                    }
                    yield Update::Metadata(snapshot.clone());
                }
            }
            Channel::Body => {
                yield Update::Body(client.item_body_get(key.clone()).await.map_err(UiError::from)?);
                let mut stream = client.item_body_watch(key);
                while let Some(item) = stream.next().await { yield Update::Body(item.map_err(UiError::from)?); }
            }
        }
    })
}

async fn once(
    client: Client,
    key: ItemBodyKey,
    channel: Channel,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) -> Option<(UiError, u64)> {
    let mut source = source(client, key, channel);
    let mut items = 0_u64;
    loop {
        // The initial query uses the Client deadline. Received heartbeats win ties with the idle timer.
        let next = tokio::select! { biased;
            _ = stop.cancelled() => return None,
            value = source.next() => value,
            _ = rt::sleep(WATCH_IDLE_TIMEOUT), if items > 0 => {
                return Some((UiError::new("Unavailable", "Item 文档状态订阅心跳超时"), items));
            }
        };
        match next {
            Some(Ok(value)) => {
                items = items.saturating_add(1);
                tokio::select! { biased; _ = stop.cancelled() => return None,
                    result = tx.send(value) => if result.is_err() { return None; }
                }
            }
            Some(Err(error)) => return Some((error, items)),
            None => return Some((UiError::new("Unavailable", "Item 文档状态订阅结束"), items)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::TestStore;

    #[test]
    fn readiness_and_recovery_require_both_watches() {
        let mut watches = TestStore::new(Watches::default(), UiPhase::Connecting);
        watches.send((Channel::Body, Observation::Ready), |e| {
            e.state.body = Observation::Ready;
        });
        watches.send((Channel::Metadata, Observation::Ready), |e| {
            e.state.metadata = Observation::Ready;
            *e.view = UiPhase::Ready;
        });
        let retrying = Observation::Failed {
            error: UiError::new("Unavailable", "metadata watch ended"),
            exhausted: false,
        };
        watches.send((Channel::Metadata, retrying.clone()), |e| {
            e.state.metadata = retrying;
            *e.view = UiPhase::Reconnecting;
        });
        let exhausted = Observation::Failed {
            error: UiError::new("Unavailable", "body watch ended"),
            exhausted: true,
        };
        watches.send((Channel::Body, exhausted.clone()), |e| {
            e.state.body = exhausted;
            *e.view = UiPhase::Disconnected;
        });
        watches.send((Channel::Metadata, Observation::Ready), |e| {
            e.state.metadata = Observation::Ready;
        });
        watches.finish();
    }
}
