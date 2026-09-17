//! Symmetric anti-entropy over durable logs: either side can initiate; live streams only signal changes.
use crate::{ConnectError, client::Client, proto::weft::v1::*, service::Owner};
use futures::{StreamExt, stream::BoxStream};
use std::sync::{Arc, Weak};
use tokio::sync::watch;
use uniffi_core::async_runtime::{CancellationToken, TaskHandle};

pub struct PeerSession {
    status: watch::Sender<SyncStatus>,
    task: tokio::sync::Mutex<Option<(CancellationToken, TaskHandle<()>)>>,
}
impl PeerSession {
    fn new(workspace: &str) -> Arc<Self> {
        let (status, _) = watch::channel(SyncStatus {
            workspace_id: workspace.into(),
            phase: "Offline".into(),
            ..Default::default()
        });
        Arc::new(Self {
            status,
            task: Default::default(),
        })
    }
    pub async fn stop(&self) {
        let mut task = self.task.lock().await;
        if let Some((stop, task)) = task.take() {
            stop.cancel();
            let _ = task.wait().await;
        }
        self.status.send_modify(|s| {
            s.phase = "Offline".into();
            s.error.clear();
        });
    }
    fn stream(
        &self,
        owner_stop: CancellationToken,
        guard: crate::stats::Guard,
    ) -> BoxStream<'static, Result<SyncStatus, ConnectError>> {
        let mut receiver = self.status.subscribe();
        Box::pin(async_stream::stream! {
            let _guard=guard;
            loop {
                let next=receiver.borrow_and_update().clone(); yield Ok(next);
                tokio::select! {biased; _=owner_stop.cancelled()=>break, next=receiver.changed()=>{if next.is_err(){break;}}}
            }
        })
    }
}
impl Owner {
    async fn peer_session(&self, workspace: &str) -> Result<Arc<PeerSession>, ConnectError> {
        self.replica_query(workspace).await?;
        Ok(self
            .syncs
            .lock()
            .await
            .entry(workspace.into())
            .or_insert_with(|| PeerSession::new(workspace))
            .clone())
    }
    pub async fn sync_watch(
        &self,
        workspace: &str,
    ) -> Result<BoxStream<'static, Result<SyncStatus, ConnectError>>, ConnectError> {
        Ok(self
            .peer_session(workspace)
            .await?
            .stream(self.stop.clone(), self.stats.watch()))
    }
    pub async fn sync_configure(
        self: &Arc<Self>,
        request: SyncConfigRequest,
    ) -> Result<SyncStatus, ConnectError> {
        let session = self.peer_session(&request.workspace_id).await?;
        // Serialize the entire replacement under one lock so a late old connection cannot publish Live again.
        let mut task = session.task.lock().await;
        let peer = if request.enabled {
            Some(Client::peer(
                &request.base_url,
                &request.trusted_cert_pem,
                &request.bearer_token,
            )?)
        } else {
            None
        };
        if let Some((stop, old)) = task.take() {
            stop.cancel();
            let _ = old.wait().await;
        }
        let config = request.clone();
        let workspace = request.workspace_id;
        session.status.send_replace(SyncStatus {
            workspace_id: workspace.clone(),
            phase: if peer.is_some() {
                "Connecting"
            } else {
                "Offline"
            }
            .into(),
            peer: if peer.is_some() {
                request.base_url
            } else {
                String::new()
            },
            ..Default::default()
        });
        if let Some(mut peer) = peer {
            let stop = CancellationToken::new();
            let cancelled = stop.clone();
            let owner_stop = self.stop.clone();
            let owner = Arc::downgrade(self);
            let status = session.status.clone();
            let task_handle = crate::spawn(async move {
                tokio::select! {biased;
                    _=cancelled.cancelled()=>{}, _=owner_stop.cancelled()=>{},
                    _=run(owner,&mut peer,workspace,status,&config)=>{},
                }
                let _ = peer.close().await;
            });
            *task = Some((stop, task_handle));
        }
        let result = session.status.borrow().clone();
        Ok(result)
    }
}
async fn run(
    owner: Weak<Owner>,
    peer: &mut Client,
    workspace: String,
    status: watch::Sender<SyncStatus>,
    config: &SyncConfigRequest,
) {
    loop {
        let result = observe(&owner, peer, &workspace, &status).await;
        let error = match result {
            Ok(()) => "同步通知流已结束".to_owned(),
            Err(e) => format!("{:?}", e.code),
        };
        // Do not expose credentials from TLS/URLs or arbitrary server error text.
        status.send_modify(|s| {
            s.phase = "Reconnecting".into();
            s.error = error;
        });
        // Do not reuse a failed pool: close the old stream, then create a fresh TLS transport from the same pairing configuration.
        let _ = peer.close().await;
        crate::sleep(std::time::Duration::from_millis(300)).await;
        if owner.strong_count() == 0 {
            return;
        }
        match Client::peer(
            &config.base_url,
            &config.trusted_cert_pem,
            &config.bearer_token,
        ) {
            Ok(next) => *peer = next,
            Err(error) => {
                status.send_modify(|s| {
                    s.phase = "Failed".into();
                    s.error = format!("{:?}", error.code);
                });
                return;
            }
        }
    }
}
async fn observe(
    owner: &Weak<Owner>,
    peer: &Client,
    workspace: &str,
    status: &watch::Sender<SyncStatus>,
) -> Result<(), ConnectError> {
    let live = owner
        .upgrade()
        .ok_or_else(|| ConnectError::unavailable("owner closed"))?;
    // Subscribe to changes on both sides before catching up from durable logs. Queues may coalesce snapshots but must not skip durable log entries.
    let mut local_changes = live.replica_changed.clone();
    drop(live);
    let mut remote_changes = peer.replica_watch(workspace);
    loop {
        status.send_modify(|s| {
            s.phase = "Syncing".into();
            s.error.clear();
        });
        let live = owner
            .upgrade()
            .ok_or_else(|| ConnectError::unavailable("owner closed"))?;
        let progress = reconcile(&live, peer, workspace).await?;
        drop(live);
        status.send_modify(|s| {
            s.phase = "Live".into();
            s.remote_replica_id = progress.0.clone();
            s.downloaded_through = progress.1;
            s.uploaded_through = progress.2;
            s.error.clear();
        });
        loop {
            tokio::select! {
                changed=local_changes.changed()=>{if changed.is_err(){return Ok(());}break;},
                changed=remote_changes.next()=>{
                    match changed {
                        Some(Ok(value))=>{
                            // A snapshot with the same head only proves stream liveness; it does not trigger reads from an idle database.
                            if value.replica_id!=progress.0 || value.head>progress.1 {break;}
                        },
                        Some(Err(e))=>return Err(e), None=>return Ok(()),
                    }
                },
                _=crate::sleep(std::time::Duration::from_secs(6))=>{
                    return Err(ConnectError::deadline_exceeded("peer heartbeat timed out"));
                }
            }
        }
    }
}
/// Exchange both sides' durable logs; cursors are bound to database replica identities, and the maximum operation ID never substitutes for contiguous progress.
pub async fn reconcile(
    local: &Arc<Owner>,
    remote: &Client,
    workspace: &str,
) -> Result<(String, u64, u64), ConnectError> {
    let local_id = local.replica_query(workspace).await?.replica_id;
    let remote_id = remote.replica_query(workspace).await?.replica_id;
    if local_id == remote_id {
        return Err(ConnectError::failed_precondition(
            "cannot synchronize a replica with itself",
        ));
    }
    loop {
        let down = local
            .replica_cursor(ReplicaCursorRequest {
                workspace_id: workspace.into(),
                remote_replica_id: remote_id.clone(),
                ..Default::default()
            })
            .await?
            .through;
        let up = remote
            .replica_cursor(ReplicaCursorRequest {
                workspace_id: workspace.into(),
                remote_replica_id: local_id.clone(),
                ..Default::default()
            })
            .await?
            .through;
        let incoming = remote
            .replica_page(ReplicaPageRequest {
                workspace_id: workspace.into(),
                after: down,
                limit: 64,
                ..Default::default()
            })
            .await?;
        if incoming.replica_id != remote_id {
            return Err(ConnectError::failed_precondition(
                "peer identity changed during synchronization",
            ));
        }
        let mut advanced = false;
        if !incoming.entries.is_empty() {
            local
                .replica_import(ReplicaImportRequest {
                    workspace_id: workspace.into(),
                    remote_replica_id: remote_id.clone(),
                    expected_cursor: down,
                    through: incoming.through,
                    entries: incoming.entries,
                    ..Default::default()
                })
                .await?;
            advanced = true;
        }
        let outgoing = local
            .replica_page(ReplicaPageRequest {
                workspace_id: workspace.into(),
                after: up,
                limit: 64,
                ..Default::default()
            })
            .await?;
        if !outgoing.entries.is_empty() {
            remote
                .replica_import(ReplicaImportRequest {
                    workspace_id: workspace.into(),
                    remote_replica_id: local_id.clone(),
                    expected_cursor: up,
                    through: outgoing.through,
                    entries: outgoing.entries,
                    ..Default::default()
                })
                .await?;
            advanced = true;
        }
        if !advanced {
            return Ok((remote_id, down, up));
        }
        // Each page has at most 64 entries; cancellation may stop waiting, but Owner completes any receive transaction already started.
    }
}
