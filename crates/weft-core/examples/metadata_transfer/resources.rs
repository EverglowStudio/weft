use serde_json::{Value, json};
use std::{
    fs::File,
    sync::{Arc, atomic::Ordering},
};
use uniffi_core::async_runtime::CancellationToken;
use weft_core::{client::Client, service::Owner, stats::Stats};

pub(super) struct Server {
    pub stop: CancellationToken,
    pub task: tokio::task::JoinHandle<std::io::Result<()>>,
}

#[derive(Default)]
pub(super) struct Resources {
    pub owner: Option<Arc<Owner>>,
    pub client: Option<Client>,
    pub server: Option<Server>,
    pub binding_lock: Option<File>,
}

fn counters(stats: &Stats) -> (u32, u32, u64) {
    (
        stats.calls.load(Ordering::Relaxed),
        stats.watches.load(Ordering::Relaxed),
        stats.buffered.load(Ordering::Relaxed),
    )
}

impl Resources {
    // No early return: an error in one resource must not skip another close.
    pub async fn close(&mut self) -> (bool, Value) {
        let owner_instances = usize::from(self.owner.is_some());
        let client_instances = usize::from(self.client.is_some());
        let server_instances = usize::from(self.server.is_some());
        let client_close_return = match &self.client {
            Some(client) => Some(client.close().await),
            None => None,
        };
        let server_close_error = if let Some(server) = self.server.take() {
            server.stop.cancel();
            match server.task.await {
                Ok(Ok(())) => None,
                Ok(Err(_)) => Some("server_io_failed"),
                Err(_) => Some("server_join_failed"),
            }
        } else {
            None
        };
        let owner_close_error = match &self.owner {
            Some(owner) => owner.close().await.err().map(|_| "owner_close_failed"),
            None => None,
        };
        let (owner_calls, owner_watches, owner_buffered) = self
            .owner
            .as_ref()
            .map(|owner| counters(&owner.stats))
            .unwrap_or_default();
        let (client_calls, client_watches, client_buffered) = self
            .client
            .as_ref()
            .map(|client| counters(&client.stats))
            .unwrap_or_default();
        let owner_lifetime_closed = self.owner.as_ref().is_none_or(|owner| {
            owner.lifetime().is_cancelled() && owner.stats.closed.load(Ordering::Relaxed)
        });
        let client_lifetime_closed = self.client.as_ref().is_none_or(|client| {
            client.lifetime().is_cancelled() && client.stats.closed.load(Ordering::Relaxed)
        });
        let buffered_bytes = owner_buffered + client_buffered;
        let resources_zero = owner_calls == 0
            && owner_watches == 0
            && client_calls == 0
            && client_watches == 0
            && buffered_bytes == 0;
        // Dropping the final HTTP transport handle releases its pool. Its close
        // return is NOT a remote server cleanup acknowledgement.
        drop(self.client.take());
        drop(self.owner.take());
        let binding_unlock_error = self
            .binding_lock
            .take()
            .and_then(|file| file.unlock().err().map(|_| "binding_unlock_failed"));
        let passed = owner_close_error.is_none()
            && server_close_error.is_none()
            && binding_unlock_error.is_none()
            && resources_zero
            && owner_lifetime_closed
            && client_lifetime_closed;
        (
            passed,
            json!({
                "owner_instances": owner_instances, "client_instances": client_instances,
                "server_instances": server_instances,
                "owner_close_attempted": owner_instances == 1,
                "owner_closed": owner_instances == 1 && owner_close_error.is_none() && owner_lifetime_closed,
                "owner_close_error": owner_close_error,
                "client_close_return": client_close_return,
                "client_local_drained": client_instances == 1 && client_lifetime_closed
                    && client_calls == 0 && client_watches == 0 && client_buffered == 0,
                "remote_cleanup_acknowledged": false,
                "server_joined": server_instances == 1,
                "server_close_error": server_close_error,
                "owner_calls": owner_calls, "owner_watches": owner_watches,
                "client_calls": client_calls, "client_watches": client_watches,
                "buffered_bytes": buffered_bytes, "resources_zero": resources_zero,
                "lifetimes_closed": owner_lifetime_closed && client_lifetime_closed,
                "binding_lock_released": binding_unlock_error.is_none(),
                "binding_unlock_error": binding_unlock_error,
            }),
        )
    }
}
