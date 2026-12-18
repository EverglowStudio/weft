use super::{Result, require};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering},
};
use weft_core::CancellationToken;
use weft_core::{
    client::Client,
    items::*,
    lan::{self, AccessConfig},
    service::Owner,
};

pub(super) const RAW_PAGE_BATCHES: u32 = 4;
const TOKEN: &str = "item-scale-fixture-only-0123456789abcdef";

struct Server {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

#[derive(Default)]
pub(super) struct Resources {
    owners: Vec<Arc<Owner>>,
    clients: Vec<Client>,
    servers: Vec<Server>,
}

impl Resources {
    pub async fn open(&mut self, database: &str) -> Result<Arc<Owner>> {
        let owner = Owner::open(database).await?;
        self.owners.push(owner.clone());
        Ok(owner)
    }

    pub fn direct(&mut self, owner: Arc<Owner>) -> Client {
        let client = Client::direct(owner);
        self.clients.push(client.clone());
        client
    }

    pub async fn http(&mut self, owner: Arc<Owner>) -> Result<Client> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let stop = CancellationToken::new();
        let access = AccessConfig::new(TOKEN)?;
        let task = tokio::spawn(lan::serve_ssh_loopback(
            listener,
            owner,
            Arc::new(|_, _| Ok(())),
            stop.clone(),
            access,
        ));
        self.servers.push(Server {
            stop,
            task: Some(task),
        });
        let client = Client::authenticated_loopback(&url, TOKEN)?;
        self.clients.push(client.clone());
        Ok(client)
    }

    // Always attempt every close, including after a workload assertion fails.
    // HTTP Client::close's bool does not acknowledge server cleanup; joining
    // each fixture server and awaiting Owner::close supplies that evidence.
    pub async fn close(&mut self) -> Result<()> {
        for client in &self.clients {
            client.close().await;
        }
        for server in &self.servers {
            server.stop.cancel();
        }
        let mut failure: Option<Box<dyn std::error::Error>> = None;
        for server in &mut self.servers {
            if let Some(task) = server.task.take() {
                let result: Result<()> = async {
                    task.await??;
                    Ok(())
                }
                .await;
                if let Err(error) = result {
                    failure.get_or_insert(error);
                }
            }
        }
        for owner in &self.owners {
            if let Err(error) = owner.close().await {
                failure.get_or_insert(Box::new(error));
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn evidence(&self) -> Result<Value> {
        let owner_calls: u32 = self
            .owners
            .iter()
            .map(|o| o.stats.calls.load(Ordering::Relaxed))
            .sum();
        let owner_watches: u32 = self
            .owners
            .iter()
            .map(|o| o.stats.watches.load(Ordering::Relaxed))
            .sum();
        let client_calls: u32 = self
            .clients
            .iter()
            .map(|c| c.stats.calls.load(Ordering::Relaxed))
            .sum();
        let client_watches: u32 = self
            .clients
            .iter()
            .map(|c| c.stats.watches.load(Ordering::Relaxed))
            .sum();
        let buffered_bytes: u64 = self
            .owners
            .iter()
            .map(|o| o.stats.buffered.load(Ordering::Relaxed))
            .sum::<u64>()
            + self
                .clients
                .iter()
                .map(|c| c.stats.buffered.load(Ordering::Relaxed))
                .sum::<u64>();
        let closed = self
            .owners
            .iter()
            .all(|o| o.lifetime().is_cancelled() && o.stats.closed.load(Ordering::Relaxed))
            && self
                .clients
                .iter()
                .all(|c| c.lifetime().is_cancelled() && c.stats.closed.load(Ordering::Relaxed));
        let zero = owner_calls == 0
            && owner_watches == 0
            && client_calls == 0
            && client_watches == 0
            && buffered_bytes == 0;
        require(
            zero && closed && self.servers.iter().all(|s| s.task.is_none()),
            "resources did not close",
        )?;
        Ok(json!({
            "resources_zero": zero, "lifetimes_closed": closed,
            "owner_instances": self.owners.len(), "clients": self.clients.len(),
            "servers_joined": self.servers.len(), "owner_calls": owner_calls,
            "owner_watches": owner_watches, "client_calls": client_calls,
            "client_watches": client_watches, "buffered_bytes": buffered_bytes
        }))
    }
}

impl Drop for Resources {
    fn drop(&mut self) {
        for server in &self.servers {
            server.stop.cancel();
            if let Some(task) = &server.task {
                task.abort();
            }
        }
        for owner in &self.owners {
            owner.lifetime().cancel();
        }
    }
}

pub(super) async fn catch_up(
    source: &Client,
    target: &Client,
    state: &ItemSpaceState,
) -> Result<Value> {
    let mut through = 0;
    let mut pages = 0;
    let mut raw_bytes = 0usize;
    let mut seen = BTreeSet::new();
    while through < state.head {
        let page = source
            .item_page(PageItems {
                space: state.key.clone(),
                epoch: Some(state.epoch.clone()),
                after: through,
                limit: RAW_PAGE_BATCHES,
            })
            .await?;
        require(
            page.state == *state
                && !page.entries.is_empty()
                && page.entries.len() <= RAW_PAGE_BATCHES as usize,
            "raw page is inconsistent with the stable source",
        )?;
        let count = page.entries.len();
        for (index, batch) in page.entries.into_iter().enumerate() {
            require(
                batch.sequence == through + index as u64 + 1 && seen.insert(batch.batch_id.clone()),
                "raw page repeated or omitted a batch",
            )?;
            raw_bytes += transfer_manifest(source, target, batch.manifest).await?;
        }
        require(
            page.through == through + count as u64 && page.through <= state.head,
            "invalid raw cursor",
        )?;
        // Only the source page owns this cursor. Destination sequence numbers
        // and version-vector counters never substitute for it.
        through = page.through;
        pages += 1;
    }
    require(
        seen.len() as u64 == state.head,
        "catchup omitted source history",
    )?;
    Ok(json!({ "pages": pages, "batches": seen.len(), "raw_bytes": raw_bytes, "through": through }))
}

async fn transfer_manifest(
    source: &Client,
    target: &Client,
    manifest: ItemManifest,
) -> Result<usize> {
    let accepted = target
        .item_receive_manifest(ReceiveItemManifest {
            space: manifest.space.clone(),
            manifest: manifest.clone(),
        })
        .await?;
    require(
        accepted.receipts.len() == 1 && accepted.receipts[0].batch_id == manifest.batch_id,
        "manifest acceptance did not match the operation",
    )?;
    let mut receipt = accepted.receipts[0].clone();
    let mut bytes = 0;
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(GetItemFragment {
                    space: manifest.space.clone(),
                    batch_id: manifest.batch_id.clone(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await?
                .ok_or("source fragment is missing")?;
            require(
                chunk.hash == part.hash
                    && chunk.total_bytes == part.bytes
                    && chunk.offset == offset,
                "source fragment differs from its manifest",
            )?;
            bytes += chunk.bytes.len();
            let ack = target
                .item_receive_fragment(ReceiveItemFragment {
                    space: manifest.space.clone(),
                    chunk,
                })
                .await?;
            require(
                ack.durable
                    && ack.batch_id == manifest.batch_id
                    && ack.doc_id == part.doc_id
                    && ack.offset == offset,
                "fragment was not durably acknowledged",
            )?;
            receipt = ack.operation.ok_or("manifest receipt is missing")?;
        }
    }
    require(
        receipt.durable && receipt.applied,
        "organization operation remained pending",
    )?;
    Ok(bytes)
}
