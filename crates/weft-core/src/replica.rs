//! Persistent sync operations on the same database actor; notifications only wake queries, while the log is the basis for recovery.
use crate::{
    ConnectError,
    proto::weft::v1::*,
    service::{Operation, Owner, storage_error},
};
use futures::stream::BoxStream;
use std::sync::Arc;
use tokio::sync::oneshot;
use weft_storage::Store;

type Reply<T> = oneshot::Sender<Result<T, ConnectError>>;
pub(crate) enum Command {
    Query(String, Reply<ReplicaSnapshot>),
    Add(ReplicaAddRequest, Reply<ReplicaSnapshot>),
    Page(ReplicaPageRequest, Reply<ReplicaPage>),
    Cursor(ReplicaCursorRequest, Reply<ReplicaCursor>),
    Import(ReplicaImportRequest, Reply<ReplicaSnapshot>),
}
pub(crate) async fn execute(store: &Store, command: Command) -> bool {
    match command {
        Command::Query(workspace, reply) => {
            let result = store
                .replica_snapshot(&workspace)
                .await
                .map(snapshot)
                .map_err(storage_error);
            let _ = reply.send(result);
            false
        }
        Command::Add(request, reply) => {
            if reply.is_closed() {
                return false;
            }
            let result = store
                .replica_add(
                    &request.workspace_id,
                    weft_storage::ReplicaOperation {
                        id: request.operation_id,
                        kind: "counter.add.v1".into(),
                        payload: request.delta.to_string().into_bytes(),
                    },
                )
                .await
                .map(snapshot)
                .map_err(storage_error);
            let changed = result.is_ok();
            let _ = reply.send(result);
            changed
        }
        Command::Page(request, reply) => {
            let result = store
                .replica_page(&request.workspace_id, request.after, request.limit)
                .await
                .map(|p| ReplicaPage {
                    replica_id: p.replica_id,
                    head: p.head,
                    through: p.through,
                    entries: p
                        .entries
                        .into_iter()
                        .map(|e| JournalEntry {
                            sequence: e.sequence,
                            operation: Some(ReplicaOperation {
                                id: e.operation.id,
                                kind: e.operation.kind,
                                payload: e.operation.payload.into(),
                                ..Default::default()
                            })
                            .into(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })
                .map_err(storage_error);
            let _ = reply.send(result);
            false
        }
        Command::Cursor(request, reply) => {
            let result = store
                .replica_cursor(&request.workspace_id, &request.remote_replica_id)
                .await
                .map(|through| ReplicaCursor {
                    through,
                    ..Default::default()
                })
                .map_err(storage_error);
            let _ = reply.send(result);
            false
        }
        Command::Import(request, reply) => {
            if reply.is_closed() {
                return false;
            }
            let entries: Result<Vec<_>, _> = request
                .entries
                .into_iter()
                .map(|e| {
                    let op = e
                        .operation
                        .as_option()
                        .ok_or_else(|| ConnectError::invalid_argument("missing operation"))?;
                    Ok(weft_storage::JournalEntry {
                        sequence: e.sequence,
                        operation: weft_storage::ReplicaOperation {
                            id: op.id.clone(),
                            kind: op.kind.clone(),
                            payload: op.payload.to_vec(),
                        },
                    })
                })
                .collect();
            let result = match entries {
                Ok(entries) => store
                    .replica_import(
                        &request.workspace_id,
                        &request.remote_replica_id,
                        request.expected_cursor,
                        request.through,
                        entries,
                    )
                    .await
                    .map(snapshot)
                    .map_err(storage_error),
                Err(error) => Err(error),
            };
            let changed = result.is_ok();
            let _ = reply.send(result);
            changed
        }
    }
}
fn snapshot(value: weft_storage::ReplicaSnapshot) -> ReplicaSnapshot {
    ReplicaSnapshot {
        workspace_id: value.workspace_id,
        replica_id: value.replica_id,
        head: value.head,
        total: value.total,
        ..Default::default()
    }
}
impl Owner {
    async fn replica_submit<T>(
        &self,
        make: impl FnOnce(Reply<T>) -> Command,
    ) -> Result<T, ConnectError> {
        if self.stop.is_cancelled() {
            return Err(ConnectError::failed_precondition("owner is closed"));
        }
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Operation::Replica(make(reply)))
            .await
            .map_err(|_| ConnectError::unavailable("owner unavailable"))?;
        receive
            .await
            .map_err(|_| ConnectError::unavailable("owner unavailable"))?
    }
    pub async fn replica_query(&self, workspace: &str) -> Result<ReplicaSnapshot, ConnectError> {
        self.replica_submit(|reply| Command::Query(workspace.into(), reply))
            .await
    }
    pub async fn replica_add(
        &self,
        request: ReplicaAddRequest,
    ) -> Result<ReplicaSnapshot, ConnectError> {
        self.replica_submit(|reply| Command::Add(request, reply))
            .await
    }
    pub async fn replica_page(
        &self,
        request: ReplicaPageRequest,
    ) -> Result<ReplicaPage, ConnectError> {
        self.replica_submit(|reply| Command::Page(request, reply))
            .await
    }
    pub async fn replica_cursor(
        &self,
        request: ReplicaCursorRequest,
    ) -> Result<ReplicaCursor, ConnectError> {
        self.replica_submit(|reply| Command::Cursor(request, reply))
            .await
    }
    pub async fn replica_import(
        &self,
        request: ReplicaImportRequest,
    ) -> Result<ReplicaSnapshot, ConnectError> {
        self.replica_submit(|reply| Command::Import(request, reply))
            .await
    }
    pub fn replica_watch(
        self: &Arc<Self>,
        workspace: &str,
    ) -> BoxStream<'static, Result<ReplicaSnapshot, ConnectError>> {
        // Subscribe before querying; coalesced notifications only cause reads to observe a newer durable head.
        let mut changed = self.replica_changed.clone();
        let owner = Arc::downgrade(self);
        let workspace = workspace.to_owned();
        let stop = self.stop.clone();
        let guard = self.stats.watch();
        Box::pin(async_stream::stream! {
            let _guard = guard;
            let mut cached: Option<ReplicaSnapshot> = None;
            let mut refresh = true;
            loop {
                if refresh {
                    let result = match owner.upgrade() {
                        Some(owner) => owner.replica_query(&workspace).await,
                        None => break,
                    };
                    match result {
                        Ok(next) => {
                            let changed = cached.as_ref().is_none_or(|old| old.head != next.head);
                            cached = Some(next.clone());
                            if changed { yield Ok(next); }
                        },
                        Err(error) => { yield Err(error); break; }
                    }
                }
                tokio::select! { biased;
                    _=stop.cancelled()=>break,
                    result=changed.changed()=>{if result.is_err(){break;}refresh=true;},
                    _=crate::sleep(std::time::Duration::from_secs(2))=>{
                        // Keepalives only resend the last snapshot without polling idle SQL; repeated heads are not new operations.
                        if let Some(value)=&cached { yield Ok(value.clone()); }
                        refresh=false;
                    }
                }
            }
        })
    }
}
