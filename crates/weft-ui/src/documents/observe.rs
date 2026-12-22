use super::{ItemBodyKey, ItemBodySnapshot, ItemSnapshot, item_key, task_error};
use crate::UiError;
use futures::StreamExt;
use rust_runtime::{self as rt, BoxStream, CancellationToken};
use std::time::Duration;
use tokio::sync::mpsc;
use weft_core::client::Client;

// Core sends two-second heartbeats, including unchanged snapshots.
const WATCH_IDLE_TIMEOUT: Duration = Duration::from_secs(6);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Channel {
    Metadata,
    Body,
}
pub(super) enum Update {
    Heartbeat(Channel),
    Metadata(ItemSnapshot),
    Body(ItemBodySnapshot),
    Failed {
        channel: Channel,
        error: UiError,
        exhausted: bool,
    },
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
                let snapshot = client.item_snapshot(item_key(&key)).await.map_err(UiError::from)?;
                let mut installed = snapshot.state.clone();
                yield Update::Metadata(snapshot);
                let mut stream = client.item_watch(key.space.clone());
                while let Some(item) = stream.next().await {
                    let version = item.map_err(UiError::from)?;
                    if version == installed {
                        yield Update::Heartbeat(Channel::Metadata);
                    } else {
                        // Never pair item_get with a separately obtained organization version.
                        let snapshot = client.item_snapshot(item_key(&key)).await.map_err(UiError::from)?;
                        installed = snapshot.state.clone();
                        yield Update::Metadata(snapshot);
                    }
                }
            }
            Channel::Body => {
                let mut stream = client.item_body_updates(key);
                while let Some(item) = stream.next().await {
                    yield match item.map_err(UiError::from)? {
                        Some(snapshot) => Update::Body(snapshot),
                        None => Update::Heartbeat(Channel::Body),
                    };
                }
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
        // A silent body stream must also time out before its first frame.
        let next = tokio::select! { biased;
            _ = stop.cancelled() => return None,
            value = source.next() => value,
            _ = rt::sleep(WATCH_IDLE_TIMEOUT), if items > 0 || channel == Channel::Body => {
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
