//! Durable recovery for single-user pairing; forward raw Loro batches over the same Connect path.
use crate::item_sync::ItemPeerSession;
use crate::{
    ConnectError,
    client::Client,
    proto::weft::items::v1::*,
    service::{Operation, Owner},
};
use futures::stream::BoxStream;
use std::sync::Arc;
use tokio::sync::oneshot;
use weft_storage::{
    Store,
    pairings::{PairingError, PairingRecord, PairingRoute},
};

type Reply<T> = oneshot::Sender<Result<T, ConnectError>>;
pub(crate) enum Command {
    Save {
        record: PairingRecord,
        replace: bool,
        reply: Reply<()>,
    },
    Restore(Reply<Vec<PairingRecord>>),
    Get(String, String, String, Reply<PairingRecord>),
}
pub(crate) async fn execute(store: &Store, command: Command) {
    match command {
        Command::Get(app, space, id, reply) => {
            if reply.is_closed() {
                return;
            }
            let result = store
                .pairing_get(&app, &space, &id)
                .await
                .map_err(|_| ConnectError::unavailable("pairing storage unavailable"))
                .and_then(|record| {
                    record.ok_or_else(|| ConnectError::not_found("pairing not found"))
                });
            let _ = reply.send(result);
        }
        Command::Save {
            record,
            replace,
            reply,
        } => {
            if reply.is_closed() {
                return;
            }
            let result = if replace {
                store.pairing_save(record).await
            } else {
                store.pairing_create(record).await
            };
            let _ = reply.send(result.map(|_| ()).map_err(|error| match error {
                PairingError::AlreadyExists => {
                    ConnectError::already_exists("pairing already exists")
                }
                _ => ConnectError::invalid_argument("pairing could not be saved"),
            }));
        }
        Command::Restore(reply) => {
            if reply.is_closed() {
                return;
            }
            let _ = reply.send(
                store
                    .pairing_restore()
                    .await
                    .map_err(|_| ConnectError::unavailable("pairing storage unavailable")),
            );
        }
    }
}
pub(crate) fn map_key(app: &str, workspace: &str, id: &str) -> Result<String, ConnectError> {
    for part in [app, workspace, id] {
        if part.is_empty()
            || part.len() > 128
            || !part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        {
            return Err(ConnectError::invalid_argument("invalid pairing identity"));
        }
    }
    Ok(format!("{app}/{workspace}/{id}"))
}
pub(crate) fn client(record: &PairingRecord) -> Result<Client, ConnectError> {
    match &record.route {
        PairingRoute::Https => Client::peer(
            &record.base_url,
            &record.trusted_cert_pem,
            &record.bearer_token,
        ),
        PairingRoute::SshLoopback => {
            Client::authenticated_loopback(&record.base_url, &record.bearer_token)
        }
    }
}
impl Owner {
    /// Resolve an enabled non-route pairing record for local control boundaries (e.g. UDS daemon clients).
    pub async fn paired_record(
        &self,
        app: &str,
        workspace: &str,
        id: &str,
    ) -> Result<PairingRecord, ConnectError> {
        let index = map_key(app, workspace, id)?;
        if self.route_pairings.contains(&index) {
            return Err(ConnectError::failed_precondition(
                "pairing belongs to a route session",
            ));
        }
        let record = self
            .pairing_submit(|reply| Command::Get(app.into(), workspace.into(), id.into(), reply))
            .await?;
        if !record.enabled {
            return Err(ConnectError::failed_precondition("pairing is disabled"));
        }
        Ok(record)
    }

    pub(crate) async fn paired_client(
        &self,
        app: &str,
        workspace: &str,
        id: &str,
    ) -> Result<Client, ConnectError> {
        let record = self.paired_record(app, workspace, id).await?;
        client(&record)
    }

    async fn pairing_submit<T>(
        &self,
        make: impl FnOnce(Reply<T>) -> Command,
    ) -> Result<T, ConnectError> {
        self.ensure_open()?;
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Operation::Pairing(make(reply)))
            .await
            .map_err(|_| ConnectError::unavailable("owner unavailable"))?;
        receive
            .await
            .map_err(|_| ConnectError::unavailable("owner unavailable"))?
    }
    pub(crate) async fn restore_item_peers(self: &Arc<Self>) -> Result<(), ConnectError> {
        let records = self.pairing_submit(Command::Restore).await?;
        for record in records {
            let index = map_key(&record.app_id, &record.workspace_id, &record.id)?;
            if self.route_pairings.contains(&index) {
                continue;
            }
            self.install_item_peer(record).await?;
        }
        Ok(())
    }
    pub async fn item_pair(
        self: &Arc<Self>,
        request: PairRequest,
    ) -> Result<PeerStatus, ConnectError> {
        let scope = request
            .scope
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
        let record = PairingRecord {
            id: request.pairing_id,
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
            base_url: request.base_url,
            trusted_cert_pem: request.trusted_cert_pem,
            bearer_token: request.bearer_token,
            route: if request.ssh_loopback {
                PairingRoute::SshLoopback
            } else {
                PairingRoute::Https
            },
            enabled: request.enabled,
        };
        self.persist_item_peer(record, true).await
    }

    /// Trusted local enrollment only. No RPC caller may use this to rotate stored credentials.
    pub async fn create_item_pairing(
        self: &Arc<Self>,
        record: PairingRecord,
    ) -> Result<PeerStatus, ConnectError> {
        self.persist_item_peer(record, false).await
    }

    async fn persist_item_peer(
        self: &Arc<Self>,
        record: PairingRecord,
        replace: bool,
    ) -> Result<PeerStatus, ConnectError> {
        let index = map_key(&record.app_id, &record.workspace_id, &record.id)?;
        if self.route_pairings.contains(&index) {
            return Err(ConnectError::failed_precondition(
                "pairing belongs to a route session",
            ));
        }
        // Validate transport inputs before replacing persistent configuration so the old configuration remains available for recovery on failure.
        let probe = client(&record)?;
        probe.close().await;
        // Serialize configuration replacement and old task cleanup first, preventing two local calls from leaving orphaned sync tasks.
        let mut peers = self.item_peers.lock().await;
        self.pairing_submit(|reply| Command::Save {
            record: record.clone(),
            replace,
            reply,
        })
        .await?;
        if let Some(previous) = peers.remove(&index) {
            previous.close().await;
        }
        self.ensure_open()?;
        let session = ItemPeerSession::start(Arc::downgrade(self), record);
        let status = session.state.borrow().clone();
        peers.insert(index, session);
        Ok(status)
    }
    async fn install_item_peer(
        self: &Arc<Self>,
        record: PairingRecord,
    ) -> Result<(), ConnectError> {
        let index = map_key(&record.app_id, &record.workspace_id, &record.id)?;
        let session = ItemPeerSession::start(Arc::downgrade(self), record);
        self.item_peers.lock().await.insert(index, session);
        Ok(())
    }
    pub fn item_watch_peer(
        self: &Arc<Self>,
        request: PeerRequest,
    ) -> BoxStream<'static, Result<PeerStatus, ConnectError>> {
        let owner = self.clone();
        Box::pin(async_stream::try_stream! {
            let scope = request.scope.as_option().ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
            let index = map_key(&scope.app_id, &scope.workspace_id, &request.pairing_id)?;
            let session = owner.item_peers.lock().await.get(&index).cloned().ok_or_else(|| ConnectError::not_found("pairing not found"))?;
            let mut state = session.state.clone();
            let initial = state.borrow_and_update().clone();
            yield initial;
            loop {
                tokio::select! { biased; _ = owner.stop.cancelled() => break, value = state.changed() => { if value.is_err() { break; } } }
                let current = state.borrow_and_update().clone();
                yield current;
            }
        })
    }
    pub(crate) async fn close_item_peers(&self) {
        let peers: Vec<_> = self
            .item_peers
            .lock()
            .await
            .drain()
            .map(|(_, s)| s)
            .collect();
        for session in peers {
            session.close().await;
        }
    }
}
