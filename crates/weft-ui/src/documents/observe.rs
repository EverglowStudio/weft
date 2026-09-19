use super::{ItemBodyKey, ItemBodySnapshot, ItemSnapshot, item_key, task_error};
use crate::{UiError, UiPhase};
use futures::StreamExt;
use std::time::Duration;
use tokio::sync::mpsc;
use uniffi_core::async_runtime::{self as rt, BoxStream, CancellationToken};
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
pub(super) struct Observation {
    phase: UiPhase,
    pub error: Option<UiError>,
}
impl Default for Observation {
    fn default() -> Self {
        Self {
            phase: UiPhase::Connecting,
            error: None,
        }
    }
}
impl Observation {
    pub fn ready(&mut self) {
        self.phase = UiPhase::Ready;
        self.error = None;
    }
    pub fn failed(&mut self, error: UiError, exhausted: bool) {
        self.phase = if exhausted {
            UiPhase::Disconnected
        } else {
            UiPhase::Reconnecting
        };
        self.error = Some(error);
    }
    pub fn combined_phase(&self, other: &Self) -> UiPhase {
        let phases = [self.phase, other.phase];
        for phase in [
            UiPhase::Disconnected,
            UiPhase::Reconnecting,
            UiPhase::Connecting,
        ] {
            if phases.contains(&phase) {
                return phase;
            }
        }
        UiPhase::Ready
    }
}

pub(super) async fn run(
    client: Client,
    key: ItemBodyKey,
    channel: Channel,
    tx: mpsc::Sender<Update>,
    stop: CancellationToken,
) {
    let mut failures = 0_u32;
    loop {
        if stop.is_cancelled() {
            return;
        }
        // Await the previous attempt's CallContext cleanup before publishing failure or resubscribing.
        let task = weft_core::spawn(once(
            client.clone(),
            key.clone(),
            channel,
            tx.clone(),
            stop.clone(),
        ));
        let (error, items) = match task.wait().await {
            Ok(Some(value)) => value,
            Ok(None) => return,
            Err(error) => (task_error(error), 0),
        };
        if items > 2 {
            failures = 0;
        }
        failures += 1;
        let exhausted = failures > 6;
        tokio::select! { biased; _ = stop.cancelled() => return,
            result = tx.send(Update::Failed { channel, error, exhausted }) => if result.is_err() { return; }
        }
        if exhausted {
            return;
        }
        tokio::select! { biased; _ = stop.cancelled() => return,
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
