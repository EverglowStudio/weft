use super::{
    Result,
    backend::{Client, Owner},
    require,
};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering};
use weft_core::CancellationToken;
use weft_core::lan::{self, AccessConfig};

const TOKEN: &str = "item-body-scale-fixture-0123456789abcdef";

struct Server {
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

#[derive(Default)]
pub struct Resources {
    owners: Vec<Arc<Owner>>,
    clients: Vec<Client>,
    servers: Vec<Server>,
}

impl Resources {
    pub async fn open(&mut self, url: &str) -> Result<Arc<Owner>> {
        let owner = Owner::open(url).await?;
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
    /// Always drain every resource, even when one close or the workload fails.
    pub async fn close(&mut self) -> Result<()> {
        for client in &self.clients {
            client.close().await;
        }
        for server in &self.servers {
            server.stop.cancel();
        }
        let mut failure = None;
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
        if let Some(error) = failure {
            return Err(error);
        }
        self.evidence()?;
        Ok(())
    }
    pub fn evidence(&self) -> Result<Value> {
        let calls: u32 = self
            .owners
            .iter()
            .map(|o| o.stats.calls.load(Ordering::Relaxed))
            .sum::<u32>()
            + self
                .clients
                .iter()
                .map(|c| c.stats.calls.load(Ordering::Relaxed))
                .sum::<u32>();
        let watches: u32 = self
            .owners
            .iter()
            .map(|o| o.stats.watches.load(Ordering::Relaxed))
            .sum::<u32>()
            + self
                .clients
                .iter()
                .map(|c| c.stats.watches.load(Ordering::Relaxed))
                .sum::<u32>();
        let buffered: u64 = self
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
        require(
            calls == 0
                && watches == 0
                && buffered == 0
                && closed
                && self.servers.iter().all(|s| s.task.is_none()),
            "resource close assertions failed",
        )?;
        Ok(
            json!({"calls": calls, "watches": watches, "buffered_bytes": buffered, "lifetimes_closed": closed,
            "owner_instances": self.owners.len(), "clients": self.clients.len(), "servers_joined": self.servers.len()}),
        )
    }
}

pub async fn close_direct(client: &Client, owner: &Owner) -> Result<()> {
    require(
        client.close().await,
        "direct client did not acknowledge close",
    )?;
    owner.close().await?;
    Ok(())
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
