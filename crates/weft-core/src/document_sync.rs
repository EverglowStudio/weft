//! Durable recovery for single-user pairing; forward raw Loro batches over the same Connect path.
use crate::{
    ConnectError,
    client::Client,
    documents::DocumentAccess,
    proto::weft::documents::v1::*,
    service::{Operation, Owner},
};
use futures::{StreamExt, stream::BoxStream};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{oneshot, watch};
use uniffi_core::async_runtime::{CancellationToken, TaskHandle};
use weft_storage::{
    Store,
    pairings::{PairingRecord, PairingRoute},
};

type Reply<T> = oneshot::Sender<Result<T, ConnectError>>;
pub(crate) enum Command {
    Save(PairingRecord, Reply<()>),
    Restore(Reply<Vec<PairingRecord>>),
    Get(String, String, String, Reply<PairingRecord>),
}
pub(crate) async fn execute(store: &Store, command: Command) {
    match command {
        Command::Get(app, space, id, reply) => {
            let result = store
                .pairing_get(&app, &space, &id)
                .await
                .map_err(|_| ConnectError::unavailable("pairing storage unavailable"))
                .and_then(|record| {
                    record.ok_or_else(|| ConnectError::not_found("pairing not found"))
                });
            let _ = reply.send(result);
        }
        Command::Save(record, reply) => {
            let _ = reply.send(
                store
                    .pairing_save(record)
                    .await
                    .map(|_| ())
                    .map_err(|_| ConnectError::invalid_argument("pairing could not be saved")),
            );
        }
        Command::Restore(reply) => {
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
    pub(crate) async fn paired_client(
        &self,
        app: &str,
        workspace: &str,
        id: &str,
    ) -> Result<Client, ConnectError> {
        map_key(app, workspace, id)?;
        let record = self
            .pairing_submit(|reply| Command::Get(app.into(), workspace.into(), id.into(), reply))
            .await?;
        if !record.enabled {
            return Err(ConnectError::failed_precondition("pairing is disabled"));
        }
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
    pub(crate) async fn restore_document_peers(self: &Arc<Self>) -> Result<(), ConnectError> {
        let records = self.pairing_submit(Command::Restore).await?;
        for record in records {
            self.install_document_peer(record).await?;
        }
        Ok(())
    }
    pub async fn doc_pair(
        self: &Arc<Self>,
        request: PairRequest,
    ) -> Result<PeerStatus, ConnectError> {
        let scope = request
            .scope
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
        map_key(&scope.app_id, &scope.workspace_id, &request.pairing_id)?;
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
        // Validate transport inputs before replacing persistent configuration so the old configuration remains available for recovery on failure.
        let probe = client(&record)?;
        probe.close().await;
        // Serialize configuration replacement and old task cleanup first, preventing two local calls from leaving orphaned sync tasks.
        let index = map_key(&record.app_id, &record.workspace_id, &record.id)?;
        let mut peers = self.document_peers.lock().await;
        self.pairing_submit(|reply| Command::Save(record.clone(), reply))
            .await?;
        if let Some(previous) = peers.remove(&index) {
            previous.close().await;
        }
        self.ensure_open()?;
        let session = PeerSession::start(Arc::downgrade(self), record);
        let status = session.state.borrow().clone();
        peers.insert(index, session);
        Ok(status)
    }
    async fn install_document_peer(
        self: &Arc<Self>,
        record: PairingRecord,
    ) -> Result<(), ConnectError> {
        let index = map_key(&record.app_id, &record.workspace_id, &record.id)?;
        let session = PeerSession::start(Arc::downgrade(self), record);
        self.document_peers.lock().await.insert(index, session);
        Ok(())
    }
    pub fn doc_watch_peer(
        self: &Arc<Self>,
        request: PeerRequest,
    ) -> BoxStream<'static, Result<PeerStatus, ConnectError>> {
        let owner = self.clone();
        Box::pin(async_stream::try_stream! {
            let scope = request.scope.as_option().ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
            let index = map_key(&scope.app_id, &scope.workspace_id, &request.pairing_id)?;
            let session = owner.document_peers.lock().await.get(&index).cloned().ok_or_else(|| ConnectError::not_found("pairing not found"))?;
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
    pub(crate) async fn close_document_peers(&self) {
        let peers: Vec<_> = self
            .document_peers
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

pub(crate) struct PeerSession {
    pub(crate) items: Arc<crate::item_sync::ItemPeerSession>,
    state: watch::Receiver<PeerStatus>,
    stop: CancellationToken,
    done: watch::Receiver<bool>,
    task: Mutex<Option<TaskHandle<()>>>,
}
impl PeerSession {
    fn start(owner: Weak<Owner>, record: PairingRecord) -> Arc<Self> {
        let items = crate::item_sync::ItemPeerSession::start(owner.clone(), record.clone());
        let initial = PeerStatus {
            pairing_id: record.id.clone(),
            peer: record.base_url.clone(),
            phase: if record.enabled {
                "Connecting"
            } else {
                "Disabled"
            }
            .into(),
            ..Default::default()
        };
        let (updates, state) = watch::channel(initial);
        let (complete, done) = watch::channel(!record.enabled);
        let stop = CancellationToken::new();
        let session = Arc::new(Self {
            items,
            state,
            stop: stop.clone(),
            done,
            task: Mutex::new(None),
        });
        if record.enabled {
            let task = crate::spawn(async move {
                loop {
                    if stop.is_cancelled() {
                        break;
                    }
                    let Some(strong_owner) = owner.upgrade() else {
                        break;
                    };
                    let node = strong_owner.document_access();
                    drop(strong_owner);
                    if node.stop.is_cancelled() {
                        break;
                    }
                    let result = cycle(node.clone(), &record, &updates, stop.clone()).await;
                    if stop.is_cancelled() || node.stop.is_cancelled() {
                        break;
                    }
                    updates.send_modify(|s| {
                        s.phase = "Reconnecting".into();
                        s.error = result
                            .err()
                            .map(|e| format!("{:?}", e.code))
                            .unwrap_or_else(|| "Unavailable".into());
                    });
                    tokio::select! { _ = stop.cancelled() => break, _ = node.stop.cancelled() => break, _ = crate::sleep(Duration::from_millis(300)) => {} }
                }
                updates.send_modify(|s| s.phase = "Closed".into());
                complete.send_replace(true);
            });
            *session.task.lock().unwrap() = Some(task);
        }
        session
    }
    async fn close(&self) {
        self.stop.cancel();
        self.items.close().await;
        let mut done = self.done.clone();
        while !*done.borrow_and_update() {
            if done.changed().await.is_err() {
                break;
            }
        }
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            let _ = task.cancel_and_wait().await;
        }
    }
}
impl Drop for PeerSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Local actor and remote Connect entry points for the same sync algorithm, without adding a protocol or database replica.
enum SyncClient {
    Local(DocumentAccess),
    Remote(Client),
}
macro_rules! sync_method {
    ($name:ident, $req:ty, $res:ty) => {
        async fn $name(&self, request: $req) -> Result<$res, ConnectError> {
            match self {
                Self::Local(local) => local.$name(request).await,
                Self::Remote(remote) => remote.$name(request).await,
            }
        }
    };
}
impl SyncClient {
    sync_method!(doc_query, DocumentKey, DocumentSnapshot);
    sync_method!(doc_page, PageRequest, DocumentPage);
    sync_method!(doc_import_many, ImportManyRequest, ImportManyResponse);
    fn doc_watch_catalog(
        &self,
        scope: DocumentScope,
    ) -> BoxStream<'static, Result<DocumentCatalog, ConnectError>> {
        match self {
            Self::Local(local) => local.doc_watch_catalog(scope),
            Self::Remote(remote) => remote.doc_watch_catalog(scope),
        }
    }
    async fn close(&self) {
        if let Self::Remote(remote) = self {
            remote.close().await;
        }
    }
}

async fn cycle(
    owner: DocumentAccess,
    record: &PairingRecord,
    updates: &watch::Sender<PeerStatus>,
    stop: CancellationToken,
) -> Result<(), ConnectError> {
    let remote = SyncClient::Remote(client(record)?);
    let local = SyncClient::Local(owner.clone());
    let scope = DocumentScope {
        app_id: record.app_id.clone(),
        workspace_id: record.workspace_id.clone(),
        ..Default::default()
    };
    let mut incoming = remote.doc_watch_catalog(scope.clone());
    let mut outgoing = local.doc_watch_catalog(scope.clone());
    let work = async {
        let mut local_catalog =
            crate::timeout(Duration::from_secs(6), next_catalog(&mut outgoing)).await??;
        let mut remote_catalog =
            crate::timeout(Duration::from_secs(6), next_catalog(&mut incoming)).await??;
        let mut last_remote = web_time::Instant::now();
        // Transfer incrementally by contiguous log positions while running; after restart, replay the raw journal and deduplicate by stable batch IDs.
        // These cursors are neither durable ACKs nor applied frontiers; recovery correctness does not depend on them.
        let mut cursors = HashMap::new();
        loop {
            let pending = reconcile(
                &local,
                &remote,
                &local_catalog,
                &remote_catalog,
                &scope,
                &mut cursors,
                updates,
            )
            .await?;
            updates.send_modify(|s| {
                s.phase = if pending {
                    "PendingDependencies"
                } else {
                    "Ready"
                }
                .into();
                s.error.clear();
            });
            loop {
                let remaining = Duration::from_secs(6).saturating_sub(last_remote.elapsed());
                tokio::select! { biased;
                    _ = stop.cancelled() => return Ok(()),
                    _ = owner.stop.cancelled() => return Ok(()),
                    _ = crate::sleep(remaining) => return Err(ConnectError::unavailable("document peer heartbeat expired")),
                    value = next_catalog(&mut incoming) => {
                        let value = value?;
                        last_remote = web_time::Instant::now();
                        if value != remote_catalog { remote_catalog = value; break; }
                    },
                    value = next_catalog(&mut outgoing) => {
                        let value = value?;
                        if value != local_catalog { local_catalog = value; break; }
                    }
                }
            }
        }
    };
    let result = tokio::select! { biased; _ = stop.cancelled() => Ok(()), _ = owner.stop.cancelled() => Ok(()), result = work => result };
    drop(incoming);
    drop(outgoing);
    remote.close().await;
    local.close().await;
    result
}
async fn next_catalog(
    stream: &mut BoxStream<'static, Result<DocumentCatalog, ConnectError>>,
) -> Result<DocumentCatalog, ConnectError> {
    stream
        .next()
        .await
        .ok_or_else(|| ConnectError::unavailable("document catalog stream ended"))?
}
async fn reconcile(
    local: &SyncClient,
    remote: &SyncClient,
    left: &DocumentCatalog,
    right: &DocumentCatalog,
    scope: &DocumentScope,
    cursors: &mut HashMap<(bool, String, String), u64>,
    status: &watch::Sender<PeerStatus>,
) -> Result<bool, ConnectError> {
    crate::diagnostics::observe(crate::diagnostics::Operation::DocumentSync, async {
        if left.has_more || right.has_more {
            return Err(ConnectError::resource_exhausted(
                "incomplete document catalog",
            ));
        }
        let mut docs = BTreeMap::new();
        for entry in left.documents.iter().chain(&right.documents) {
            let k = entry
                .key
                .as_option()
                .ok_or_else(|| ConnectError::data_loss("document catalog key missing"))?;
            if k.app_id != scope.app_id || k.workspace_id != scope.workspace_id {
                return Err(ConnectError::data_loss("document catalog scope mismatch"));
            }
            docs.insert(k.document_id.clone(), k.clone());
        }
        if docs.len() > 128 {
            return Err(ConnectError::resource_exhausted(
                "document scope exceeds 128 documents",
            ));
        }
        let mut pending = false;
        for k in docs.into_values() {
            let r = remote.doc_query(k.clone()).await?;
            if r.key.as_option() != Some(&k) {
                return Err(ConnectError::data_loss("document snapshot key mismatch"));
            }
            copy_updates(
                remote,
                local,
                &k,
                &r.replica_id,
                r.head,
                true,
                cursors,
                status,
            )
            .await?;
            let l = local.doc_query(k.clone()).await?;
            if l.key.as_option() != Some(&k) {
                return Err(ConnectError::data_loss("document snapshot key mismatch"));
            }
            copy_updates(
                local,
                remote,
                &k,
                &l.replica_id,
                l.head,
                false,
                cursors,
                status,
            )
            .await?;
            let current_remote = remote.doc_query(k.clone()).await?;
            if current_remote.key.as_option() != Some(&k) {
                return Err(ConnectError::data_loss("document snapshot key mismatch"));
            }
            pending |= l.pending != 0 || current_remote.pending != 0;
        }
        Ok(pending)
    })
    .await
}
async fn copy_updates(
    source: &SyncClient,
    destination: &SyncClient,
    key: &DocumentKey,
    replica: &str,
    head: u64,
    pull: bool,
    cursors: &mut HashMap<(bool, String, String), u64>,
    status: &watch::Sender<PeerStatus>,
) -> Result<(), ConnectError> {
    let index = (pull, key.document_id.clone(), replica.to_owned());
    let mut after = *cursors.get(&index).unwrap_or(&0);
    if after > head {
        return Err(ConnectError::data_loss("document journal moved backwards"));
    }
    while after < head {
        let page = source
            .doc_page(PageRequest {
                key: Some(key.clone()).into(),
                after,
                limit: 64,
                ..Default::default()
            })
            .await?;
        if page.replica_id != replica
            || page.through <= after
            || page.through > page.head
            || page.updates.is_empty()
        {
            return Err(ConnectError::data_loss("invalid document journal page"));
        }
        let mut through = after;
        for entry in &page.updates {
            if entry.sequence != through + 1 {
                return Err(ConnectError::data_loss("document journal gap"));
            }
            through = entry.sequence;
        }
        if through != page.through {
            return Err(ConnectError::data_loss("document journal through mismatch"));
        }
        let request = ImportManyRequest {
            key: Some(key.clone()).into(),
            updates: page
                .updates
                .iter()
                .map(|entry| ImportEntry {
                    batch_id: entry.batch_id.clone(),
                    update: entry.update.clone(),
                    ..Default::default()
                })
                .collect(),
            schema_version: 1,
            ..Default::default()
        };
        let response = destination.doc_import_many(request).await?;
        verify_import_receipts(key, &page.updates, &response)?;
        // Advance the source cursor only after every receipt for the atomic page is verified.
        after = through;
        cursors.insert(index.clone(), after);
        status.send_modify(|s| {
            s.durable_batches = s
                .durable_batches
                .saturating_add(response.receipts.len() as u64);
        });
    }
    Ok(())
}

fn verify_import_receipts(
    key: &DocumentKey,
    updates: &[DocumentUpdate],
    response: &ImportManyResponse,
) -> Result<(), ConnectError> {
    let snapshot = response.snapshot.as_option().ok_or_else(|| {
        ConnectError::data_loss("document durable acknowledgment missing snapshot")
    })?;
    if snapshot.key.as_option() != Some(key)
        || snapshot.schema_version != 1
        || response.receipts.len() != updates.len()
        || response.receipts.iter().zip(updates).any(|(ack, entry)| {
            !ack.durable
                || ack.batch_id != entry.batch_id
                || ack.sequence == 0
                || ack.sequence > snapshot.head
        })
    {
        return Err(ConnectError::data_loss(
            "document durable acknowledgment mismatch",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod batch_ack_tests {
    use super::*;

    #[test]
    fn only_complete_durable_receipts_can_advance_a_page() {
        let key = DocumentKey {
            app_id: "trove".into(),
            workspace_id: "w".into(),
            document_id: "d".into(),
            ..Default::default()
        };
        let updates: Vec<_> = ["a", "b"]
            .into_iter()
            .map(|id| DocumentUpdate {
                batch_id: id.into(),
                ..Default::default()
            })
            .collect();
        let response = ImportManyResponse {
            snapshot: Some(DocumentSnapshot {
                key: Some(key.clone()).into(),
                schema_version: 1,
                head: 3,
                ..Default::default()
            })
            .into(),
            receipts: ["a", "b"]
                .into_iter()
                .enumerate()
                .map(|(i, id)| BatchAck {
                    batch_id: id.into(),
                    durable: true,
                    applied: false,
                    sequence: i as u64 + 1,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        // A durable pending update still permits the journal cursor to advance.
        assert!(verify_import_receipts(&key, &updates, &response).is_ok());
        let mut truncated = response.clone();
        truncated.receipts.pop();
        assert!(verify_import_receipts(&key, &updates, &truncated).is_err());
        let mut reordered = response.clone();
        reordered.receipts.swap(0, 1);
        assert!(verify_import_receipts(&key, &updates, &reordered).is_err());
        let mut uncommitted = response.clone();
        uncommitted.receipts[1].durable = false;
        assert!(verify_import_receipts(&key, &updates, &uncommitted).is_err());
        for sequence in [0, 4] {
            let mut invalid_sequence = response.clone();
            invalid_sequence.receipts[1].sequence = sequence;
            assert!(verify_import_receipts(&key, &updates, &invalid_sequence).is_err());
        }
        let mut wrong_key = key.clone();
        wrong_key.document_id = "elsewhere".into();
        assert!(verify_import_receipts(&wrong_key, &updates, &response).is_err());
        let mut absent = response;
        absent.snapshot = None.into();
        assert!(verify_import_receipts(&key, &updates, &absent).is_err());
    }
}
