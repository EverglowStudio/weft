//! Paired Item journals converge independently of document catalogs and file downloads.
use crate::{
    ConnectError,
    client::{Backend, Client},
    items::{
        self, ImportItems, ItemAccess, ItemBatch, ItemImport, ItemImportResult, ItemRawPage,
        ItemSpaceKey, ItemSpaceState, PageItems,
    },
    proto::weft::{
        documents::v1::{PairRequest, PeerRequest, PeerStatus},
        items::v1::ItemServiceClient,
    },
    service::Owner,
};
use futures::{StreamExt, stream::BoxStream};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::watch;
use uniffi_core::async_runtime::{CancellationToken, TaskHandle};
use weft_storage::pairings::PairingRecord;

pub(crate) struct ItemPeerSession {
    state: watch::Receiver<PeerStatus>,
    stop: CancellationToken,
    done: watch::Receiver<bool>,
    task: Mutex<Option<TaskHandle<()>>>,
}
impl ItemPeerSession {
    pub(crate) fn start(owner: Weak<Owner>, record: PairingRecord) -> Arc<Self> {
        let (publish, state) = watch::channel(PeerStatus {
            pairing_id: record.id.clone(),
            peer: record.base_url.clone(),
            phase: if record.enabled {
                "Connecting"
            } else {
                "Disabled"
            }
            .into(),
            ..Default::default()
        });
        let (complete, done) = watch::channel(!record.enabled);
        let stop = CancellationToken::new();
        let session = Arc::new(Self {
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
                    let Some(strong) = owner.upgrade() else {
                        break;
                    };
                    let access = strong.item_access();
                    drop(strong);
                    if access.stop.is_cancelled() {
                        break;
                    }
                    let result = cycle(access.clone(), &record, &publish, &stop).await;
                    if stop.is_cancelled() || access.stop.is_cancelled() {
                        break;
                    }
                    publish.send_modify(|s| {
                        s.phase = "Reconnecting".into();
                        s.error = result
                            .err()
                            .map(|e| format!("{:?}", e.code))
                            .unwrap_or_else(|| "Unavailable".into());
                    });
                    tokio::select! { biased;
                        _ = stop.cancelled() => break,
                        _ = access.stop.cancelled() => break,
                        _ = crate::sleep(Duration::from_millis(300)) => {},
                    }
                }
                publish.send_modify(|s| s.phase = "Closed".into());
                complete.send_replace(true);
            });
            *session.task.lock().unwrap() = Some(task);
        }
        session
    }
    pub(crate) async fn close(&self) {
        self.stop.cancel();
        let mut done = self.done.clone();
        while !*done.borrow_and_update() {
            if done.changed().await.is_err() {
                break;
            }
        }
        let task = self.task.lock().unwrap().take();
        if let Some(task) = task {
            let _ = task.wait().await;
        }
    }
}
impl Drop for ItemPeerSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Owner {
    pub async fn item_pair(
        self: &Arc<Self>,
        request: PairRequest,
    ) -> Result<PeerStatus, ConnectError> {
        let scope = request
            .scope
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
        let index =
            crate::document_sync::map_key(&scope.app_id, &scope.workspace_id, &request.pairing_id)?;
        self.doc_pair(request).await?;
        let peers = self.document_peers.lock().await;
        let session = peers
            .get(&index)
            .ok_or_else(|| ConnectError::not_found("pairing not found"))?;
        Ok(session.items.state.borrow().clone())
    }
    pub fn item_watch_peer(
        self: &Arc<Self>,
        request: PeerRequest,
    ) -> BoxStream<'static, Result<PeerStatus, ConnectError>> {
        let owner = self.clone();
        Box::pin(async_stream::try_stream! {
            let scope = request.scope.as_option().ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
            let index = crate::document_sync::map_key(&scope.app_id, &scope.workspace_id, &request.pairing_id)?;
            let session = owner.document_peers.lock().await.get(&index).cloned().ok_or_else(|| ConnectError::not_found("pairing not found"))?;
            let mut state = session.items.state.clone();
            loop {
                let value = state.borrow_and_update().clone();
                yield value;
                tokio::select! { biased;
                    _ = owner.stop.cancelled() => break,
                    result = state.changed() => { if result.is_err() { break; } },
                }
            }
        })
    }
}
impl Client {
    pub async fn item_pair(&self, request: PairRequest) -> Result<PeerStatus, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => owner.item_pair(request).await,
                Backend::Rpc(rpc) => Ok(ItemServiceClient::new(
                    rpc.transport.clone(),
                    rpc.config().clone(),
                )
                .pair(request)
                .await?
                .into_owned()),
            }
        })
        .await
    }
    pub fn item_watch_peer(
        &self,
        request: PeerRequest,
    ) -> BoxStream<'static, Result<PeerStatus, ConnectError>> {
        let client = self.clone();
        self.shared_watch(async move {
            match &client.backend {
                Backend::Direct(owner) => Ok(owner.item_watch_peer(request)),
                Backend::Rpc(rpc) => {
                    let mut response = ItemServiceClient::new(rpc.transport.clone(), rpc.config().clone()).watch_peer(request).await?;
                    Ok(Box::pin(async_stream::try_stream! {
                        while let Some(value) = response.message().await? { yield value.to_owned_message(); }
                    }) as BoxStream<'static, Result<PeerStatus, ConnectError>>)
                }
            }
        })
    }
}

enum SyncClient {
    Local(ItemAccess),
    Remote(Client),
}
impl SyncClient {
    async fn state(&self, key: ItemSpaceKey) -> Result<ItemSpaceState, ConnectError> {
        match self {
            Self::Local(v) => v.item_state(key).await,
            Self::Remote(v) => v.item_state(key).await,
        }
    }
    async fn page(&self, request: PageItems) -> Result<ItemRawPage, ConnectError> {
        match self {
            Self::Local(v) => v.item_page(request).await,
            Self::Remote(v) => v.item_page(request).await,
        }
    }
    async fn import(&self, request: ImportItems) -> Result<ItemImportResult, ConnectError> {
        match self {
            Self::Local(v) => v.item_import(request).await,
            Self::Remote(v) => v.item_import(request).await,
        }
    }
}
async fn next(
    stream: &mut BoxStream<'static, Result<ItemSpaceState, ConnectError>>,
) -> Result<ItemSpaceState, ConnectError> {
    stream
        .next()
        .await
        .ok_or_else(|| ConnectError::unavailable("item stream ended"))?
}
async fn cycle(
    access: ItemAccess,
    record: &PairingRecord,
    publish: &watch::Sender<PeerStatus>,
    stop: &CancellationToken,
) -> Result<(), ConnectError> {
    let key = ItemSpaceKey {
        app_id: record.app_id.clone(),
        workspace_id: record.workspace_id.clone(),
    };
    let remote = crate::document_sync::client(record)?;
    let mut incoming = remote.item_watch(key.clone());
    let mut outgoing = access.item_watch(key.clone());
    let source = SyncClient::Remote(remote.clone());
    let local = SyncClient::Local(access.clone());
    let work = async {
        let mut left = crate::timeout(Duration::from_secs(6), next(&mut outgoing)).await??;
        let mut right = crate::timeout(Duration::from_secs(6), next(&mut incoming)).await??;
        let mut last_remote = web_time::Instant::now();
        let mut cursors = HashMap::new();
        loop {
            if left.key != key || right.key != key {
                return Err(ConnectError::data_loss("item space mismatch"));
            }
            copy_updates(&source, &local, &right, true, &mut cursors, publish).await?;
            left = local.state(key.clone()).await?;
            copy_updates(&local, &source, &left, false, &mut cursors, publish).await?;
            right = source.state(key.clone()).await?;
            publish.send_modify(|s| {
                s.phase = if left.pending != 0 || right.pending != 0 {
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
                    _ = access.stop.cancelled() => return Ok(()),
                    _ = crate::sleep(remaining) => return Err(ConnectError::unavailable("item peer heartbeat expired")),
                    result = next(&mut incoming) => {
                        let current = result?;
                        last_remote = web_time::Instant::now();
                        if current != right { right = current; break; }
                    },
                    result = next(&mut outgoing) => {
                        let current = result?;
                        if current != left { left = current; break; }
                    },
                }
            }
        }
    };
    let result = tokio::select! { biased;
        _ = stop.cancelled() => Ok(()),
        _ = access.stop.cancelled() => Ok(()),
        result = work => result,
    };
    drop(incoming);
    drop(outgoing);
    remote.close().await;
    result
}
async fn copy_updates(
    source: &SyncClient,
    destination: &SyncClient,
    state: &ItemSpaceState,
    pull: bool,
    cursors: &mut HashMap<(bool, u64), u64>,
    publish: &watch::Sender<PeerStatus>,
) -> Result<(), ConnectError> {
    let index = (pull, state.peer_id);
    let mut after = *cursors.get(&index).unwrap_or(&0);
    if after > state.head {
        return Err(ConnectError::data_loss("item journal moved backwards"));
    }
    while after < state.head {
        let page = source
            .page(PageItems {
                space: state.key.clone(),
                after,
                limit: items::MAX_ITEM_IMPORT_BATCHES as u32,
            })
            .await?;
        if page.state.key != state.key
            || page.state.peer_id != state.peer_id
            || page.through <= after
            || page.through > page.state.head
            || page.entries.is_empty()
        {
            return Err(ConnectError::data_loss("invalid item journal page"));
        }
        let mut through = after;
        for entry in &page.entries {
            if entry.sequence != through + 1 {
                return Err(ConnectError::data_loss("item journal gap"));
            }
            through = entry.sequence;
        }
        if through != page.through {
            return Err(ConnectError::data_loss("item journal cursor mismatch"));
        }
        let response = destination
            .import(ImportItems {
                space: state.key.clone(),
                entries: page
                    .entries
                    .iter()
                    .map(|v| ItemImport {
                        batch_id: v.batch_id.clone(),
                        bytes: v.bytes.clone(),
                    })
                    .collect(),
            })
            .await?;
        verify_receipts(&state.key, &page.entries, &response)?;
        after = through;
        cursors.insert(index, through);
        publish.send_modify(|s| {
            s.durable_batches = s
                .durable_batches
                .saturating_add(response.receipts.len() as u64)
        });
    }
    Ok(())
}
fn verify_receipts(
    key: &ItemSpaceKey,
    entries: &[ItemBatch],
    response: &ItemImportResult,
) -> Result<(), ConnectError> {
    if &response.state.key != key
        || response.receipts.len() != entries.len()
        || response.receipts.iter().zip(entries).any(|(ack, entry)| {
            !ack.durable
                || ack.batch_id != entry.batch_id
                || ack.sequence == 0
                || ack.sequence > response.state.head
        })
    {
        return Err(ConnectError::data_loss(
            "item durable acknowledgment mismatch",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incomplete_or_wrong_ack_never_advances_a_cursor() {
        let key = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "w".into(),
        };
        let entries = vec![ItemBatch {
            sequence: 1,
            batch_id: "a".into(),
            bytes: vec![],
        }];
        let response = ItemImportResult {
            state: ItemSpaceState {
                key: key.clone(),
                peer_id: 1,
                head: 1,
                applied_version: vec![],
                pending: 1,
                item_count: 0,
                edge_count: 0,
            },
            receipts: vec![items::ItemBatchReceipt {
                durable: true,
                applied: false,
                duplicate: false,
                batch_id: "a".into(),
                sequence: 1,
            }],
        };
        assert!(verify_receipts(&key, &entries, &response).is_ok());
        let mut bad = response.clone();
        bad.receipts.clear();
        assert!(verify_receipts(&key, &entries, &bad).is_err());
        let mut bad = response.clone();
        bad.receipts[0].durable = false;
        assert!(verify_receipts(&key, &entries, &bad).is_err());
        let mut bad = response.clone();
        bad.receipts[0].batch_id = "other".into();
        assert!(verify_receipts(&key, &entries, &bad).is_err());
        let mut bad = response;
        bad.receipts[0].sequence = 2;
        assert!(verify_receipts(&key, &entries, &bad).is_err());
    }
}
