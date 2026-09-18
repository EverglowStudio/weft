//! Persistent document commands, state subscriptions, and Connect wiring from the same source.
use crate::{
    ConnectError,
    client::{Backend, Client},
    proto::weft::documents::v1::*,
    rpc::Handler,
    service::{Operation, Owner},
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream};
use futures::{StreamExt, stream::BoxStream};
use std::{sync::Arc, time::Duration};
use tokio::sync::oneshot;
use weft_storage::{Store, documents as db};

// A full catalog holds up to 128 documents with up to 256 peers each; the counter's 70 KiB response limit is insufficient.
pub(crate) const MAX_DOCUMENT_MESSAGE: usize = 1024 * 1024;
pub(crate) const MAX_DOCUMENT_MEMORY: usize = 4 * 1024 * 1024;

type Reply<T> = oneshot::Sender<Result<T, ConnectError>>;
pub(crate) enum Command {
    Query(DocumentKey, Reply<DocumentSnapshot>),
    Edit(EditRequest, Reply<DocumentAck>),
    Import(ImportRequest, Reply<DocumentAck>),
    ImportMany(ImportManyRequest, Reply<ImportManyResponse>),
    Page(PageRequest, Reply<DocumentPage>),
    Catalog(CatalogRequest, Reply<DocumentCatalog>),
    Rebuild(DocumentKey, Reply<DocumentSnapshot>),
}
fn key(value: &DocumentKey) -> db::DocumentKey {
    db::DocumentKey {
        app_id: value.app_id.clone(),
        workspace_id: value.workspace_id.clone(),
        document_id: value.document_id.clone(),
    }
}
fn required_key(value: Option<&DocumentKey>) -> Result<db::DocumentKey, ConnectError> {
    value
        .map(key)
        .ok_or_else(|| ConnectError::invalid_argument("document key is required"))
}
fn wire_key(value: db::DocumentKey) -> DocumentKey {
    DocumentKey {
        app_id: value.app_id,
        workspace_id: value.workspace_id,
        document_id: value.document_id,
        ..Default::default()
    }
}
fn version(value: db::DocumentVersion) -> Vec<PeerVersion> {
    value
        .into_iter()
        .map(|v| PeerVersion {
            peer_id: v.peer_id,
            counter: v.counter,
            ..Default::default()
        })
        .collect()
}
fn snapshot(value: db::DocumentSnapshot) -> DocumentSnapshot {
    DocumentSnapshot {
        key: Some(wire_key(value.key)).into(),
        replica_id: value.peer_id.to_string(),
        head: value.head,
        version: version(value.applied_version),
        title: value.title,
        text: value.text,
        pending: value.pending,
        schema_version: 1,
        ..Default::default()
    }
}
fn receipt(value: db::DocumentReceipt) -> DocumentAck {
    DocumentAck {
        durable: value.durable,
        applied: value.applied,
        batch_id: value.batch_id,
        snapshot: Some(snapshot(value.snapshot)).into(),
        duplicate: value.duplicate,
        sequence: value.sequence,
        ..Default::default()
    }
}
pub(crate) fn error(error: db::DocumentError) -> ConnectError {
    use db::DocumentError::*;
    match error {
        InvalidKey | InvalidCommand | InvalidVersion | InvalidBatch | InvalidPage => {
            ConnectError::invalid_argument(error.to_string())
        }
        Conflict | StaleVersion => ConnectError::aborted(error.to_string()),
        Capacity => ConnectError::resource_exhausted(error.to_string()),
        Schema | Crdt => ConnectError::failed_precondition(error.to_string()),
        Database => ConnectError::unavailable("document database operation failed"),
    }
}
pub(crate) async fn execute(store: &Store, command: Command) -> bool {
    match command {
        Command::Query(k, reply) => {
            let _ = reply.send(
                store
                    .doc_snapshot(&key(&k))
                    .await
                    .map(snapshot)
                    .map_err(error),
            );
            false
        }
        Command::Rebuild(k, reply) => {
            if reply.is_closed() {
                return false;
            }
            let result = store
                .doc_rebuild(&key(&k))
                .await
                .map(snapshot)
                .map_err(error);
            let changed = result.is_ok();
            let _ = reply.send(result);
            changed
        }
        Command::Edit(request, reply) => {
            if reply.is_closed() {
                return false;
            }
            let result =
                crate::diagnostics::observe(crate::diagnostics::Operation::DocumentEdit, async {
                    let k = required_key(request.key.as_option())?;
                    let vv: Vec<_> = request
                        .expected_version
                        .iter()
                        .map(|v| db::DocumentPeerVersion {
                            peer_id: v.peer_id,
                            counter: v.counter,
                        })
                        .collect();
                    store
                        .doc_edit(&k, &request.command_id, &vv, &request.text, &request.title)
                        .await
                        .map(receipt)
                        .map_err(error)
                })
                .await;
            let changed = result.is_ok();
            let _ = reply.send(result);
            changed
        }
        Command::Import(request, reply) => {
            if reply.is_closed() {
                return false;
            }
            let result =
                crate::diagnostics::observe(crate::diagnostics::Operation::DocumentImport, async {
                    if request.schema_version != 1 {
                        return Err(ConnectError::invalid_argument(
                            "unsupported document schema",
                        ));
                    }
                    let k = required_key(request.key.as_option())?;
                    store
                        .doc_import(&k, &request.batch_id, &request.update)
                        .await
                        .map(receipt)
                        .map_err(error)
                })
                .await;
            let changed = result.as_ref().is_ok_and(|v| !v.duplicate);
            let _ = reply.send(result);
            changed
        }
        Command::ImportMany(request, reply) => {
            if reply.is_closed() {
                return false;
            }
            let result =
                crate::diagnostics::observe(crate::diagnostics::Operation::DocumentImport, async {
                    if request.schema_version != 1 {
                        return Err(ConnectError::invalid_argument(
                            "unsupported document schema",
                        ));
                    }
                    let k = required_key(request.key.as_option())?;
                    if request.updates.len() > db::MAX_DOCUMENT_PAGE as usize
                        || request
                            .updates
                            .iter()
                            .try_fold(0usize, |total, entry| {
                                total
                                    .checked_add(entry.update.len())
                                    .filter(|size| *size <= db::MAX_DOCUMENT_PAGE_BYTES)
                            })
                            .is_none()
                    {
                        return Err(error(db::DocumentError::Capacity));
                    }
                    let updates: Vec<_> = request
                        .updates
                        .into_iter()
                        .map(|entry| db::DocumentImport {
                            batch_id: entry.batch_id,
                            bytes: entry.update.to_vec(),
                        })
                        .collect();
                    let imported = store.doc_import_many(&k, &updates).await.map_err(error)?;
                    Ok::<_, ConnectError>(ImportManyResponse {
                        snapshot: Some(snapshot(imported.snapshot)).into(),
                        receipts: imported
                            .receipts
                            .into_iter()
                            .map(|entry| BatchAck {
                                durable: entry.durable,
                                applied: entry.applied,
                                batch_id: entry.batch_id,
                                duplicate: entry.duplicate,
                                sequence: entry.sequence,
                                ..Default::default()
                            })
                            .collect(),
                        ..Default::default()
                    })
                })
                .await;
            let changed = result
                .as_ref()
                .is_ok_and(|v| v.receipts.iter().any(|entry| !entry.duplicate));
            let _ = reply.send(result);
            changed
        }
        Command::Page(request, reply) => {
            let result = async {
                let k = required_key(request.key.as_option())?;
                let page = store
                    .doc_page(&k, request.after, request.limit)
                    .await
                    .map_err(error)?;
                Ok(DocumentPage {
                    replica_id: page.peer_id.to_string(),
                    head: page.head,
                    through: page.through,
                    updates: page
                        .entries
                        .into_iter()
                        .map(|e| DocumentUpdate {
                            sequence: e.sequence,
                            batch_id: e.batch_id,
                            update: e.bytes.into(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })
            }
            .await;
            let _ = reply.send(result);
            false
        }
        Command::Catalog(request, reply) => {
            let result = async {
                let scope = request
                    .scope
                    .as_option()
                    .ok_or_else(|| ConnectError::invalid_argument("document scope is required"))?;
                let page = store
                    .doc_list(
                        &scope.app_id,
                        &scope.workspace_id,
                        &request.after_document_id,
                        request.limit,
                    )
                    .await
                    .map_err(error)?;
                Ok(DocumentCatalog {
                    has_more: page.has_more,
                    documents: page
                        .entries
                        .into_iter()
                        .map(|v| DocumentInfo {
                            key: Some(DocumentKey {
                                app_id: scope.app_id.clone(),
                                workspace_id: scope.workspace_id.clone(),
                                document_id: v.document_id,
                                ..Default::default()
                            })
                            .into(),
                            replica_id: v.replica_id,
                            head: v.head,
                            version: version(v.applied_version),
                            pending: v.pending,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })
            }
            .await;
            let _ = reply.send(result);
            false
        }
    }
}
macro_rules! owner_method {
    ($name:ident, $request:ty, $response:ty, $variant:ident) => {
        pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            self.ensure_open()?;
            let (reply, receive) = oneshot::channel();
            self.tx
                .send(Operation::Document(Command::$variant(request, reply)))
                .await
                .map_err(|_| ConnectError::unavailable("owner unavailable"))?;
            receive
                .await
                .map_err(|_| ConnectError::unavailable("owner unavailable"))?
        }
    };
}
/// Background sync holds only actor channels and a cancellation token, with no reference back to Owner, avoiding reference cycles.
#[derive(Clone)]
pub(crate) struct DocumentAccess {
    tx: tokio::sync::mpsc::Sender<Operation>,
    replica_changed: tokio::sync::watch::Receiver<u64>,
    pub(crate) stop: uniffi_core::async_runtime::CancellationToken,
    stats: Arc<crate::stats::Stats>,
}
impl DocumentAccess {
    fn ensure_open(&self) -> Result<(), ConnectError> {
        if self.stop.is_cancelled() || self.stats.closed.load(std::sync::atomic::Ordering::Relaxed)
        {
            Err(ConnectError::failed_precondition("owner is closed"))
        } else {
            Ok(())
        }
    }
}
impl Owner {
    pub(crate) fn document_access(&self) -> DocumentAccess {
        DocumentAccess {
            tx: self.tx.clone(),
            replica_changed: self.replica_changed.clone(),
            stop: self.stop.clone(),
            stats: self.stats.clone(),
        }
    }
    owner_method!(doc_query, DocumentKey, DocumentSnapshot, Query);
    owner_method!(doc_edit, EditRequest, DocumentAck, Edit);
    owner_method!(doc_import, ImportRequest, DocumentAck, Import);
    owner_method!(
        doc_import_many,
        ImportManyRequest,
        ImportManyResponse,
        ImportMany
    );
    owner_method!(doc_page, PageRequest, DocumentPage, Page);
    owner_method!(doc_catalog, CatalogRequest, DocumentCatalog, Catalog);
    owner_method!(doc_rebuild, DocumentKey, DocumentSnapshot, Rebuild);
    pub fn doc_watch(
        self: &Arc<Self>,
        key: DocumentKey,
    ) -> BoxStream<'static, Result<DocumentSnapshot, ConnectError>> {
        self.document_access().doc_watch(key)
    }
    pub async fn doc_full_catalog(
        &self,
        scope: DocumentScope,
    ) -> Result<DocumentCatalog, ConnectError> {
        self.document_access().doc_full_catalog(scope).await
    }
    pub fn doc_watch_catalog(
        self: &Arc<Self>,
        scope: DocumentScope,
    ) -> BoxStream<'static, Result<DocumentCatalog, ConnectError>> {
        self.document_access().doc_watch_catalog(scope)
    }
}
impl DocumentAccess {
    owner_method!(doc_query, DocumentKey, DocumentSnapshot, Query);
    owner_method!(
        doc_import_many,
        ImportManyRequest,
        ImportManyResponse,
        ImportMany
    );
    owner_method!(doc_page, PageRequest, DocumentPage, Page);
    owner_method!(doc_catalog, CatalogRequest, DocumentCatalog, Catalog);
    pub fn doc_watch(
        &self,
        key: DocumentKey,
    ) -> BoxStream<'static, Result<DocumentSnapshot, ConnectError>> {
        let owner = self.clone();
        let mut changed = self.replica_changed.clone();
        let guard = self.stats.watch();
        Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let mut last = owner.doc_query(key.clone()).await?;
            yield last.clone();
            loop {
                let refresh = tokio::select! { biased;
                    _ = owner.stop.cancelled() => break,
                    value = changed.changed() => { if value.is_err() { break; } true },
                    _ = crate::sleep(Duration::from_secs(2)) => false,
                };
                if refresh { last = owner.doc_query(key.clone()).await?; }
                // Heartbeats without SQL let peers detect silent half-open connections; the UI can deduplicate by head/version.
                yield last.clone();
            }
        })
    }
    pub async fn doc_full_catalog(
        &self,
        scope: DocumentScope,
    ) -> Result<DocumentCatalog, ConnectError> {
        let mut after = String::new();
        let mut documents = Vec::new();
        loop {
            let page = self
                .doc_catalog(CatalogRequest {
                    scope: Some(scope.clone()).into(),
                    after_document_id: after.clone(),
                    limit: 64,
                    ..Default::default()
                })
                .await?;
            if page.documents.is_empty() && page.has_more {
                return Err(ConnectError::data_loss("document catalog did not advance"));
            }
            if let Some(last) = page.documents.last() {
                after = last
                    .key
                    .as_option()
                    .ok_or_else(|| ConnectError::data_loss("missing document key"))?
                    .document_id
                    .clone();
            }
            documents.extend(page.documents);
            if documents.len() > 128 {
                return Err(ConnectError::resource_exhausted(
                    "document catalog exceeds 128 documents",
                ));
            }
            if !page.has_more {
                return Ok(DocumentCatalog {
                    documents,
                    has_more: false,
                    ..Default::default()
                });
            }
        }
    }
    pub fn doc_watch_catalog(
        &self,
        scope: DocumentScope,
    ) -> BoxStream<'static, Result<DocumentCatalog, ConnectError>> {
        let owner = self.clone();
        let mut changed = self.replica_changed.clone();
        let guard = self.stats.watch();
        Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let mut last = owner.doc_full_catalog(scope.clone()).await?;
            yield last.clone();
            loop {
                let refresh = tokio::select! { biased;
                    _ = owner.stop.cancelled() => break,
                    value = changed.changed() => { if value.is_err() { break; } true },
                    _ = crate::sleep(Duration::from_secs(2)) => false,
                };
                if refresh { last = owner.doc_full_catalog(scope.clone()).await?; }
                yield last.clone();
            }
        })
    }
}
macro_rules! client_method {
    ($name:ident, $request:ty, $response:ty, $rpc:ident) => {
        pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            self.run(async {
                match &self.backend {
                    Backend::Direct(owner) => owner.$name(request).await,
                    Backend::Rpc(rpc) => Ok(rpc
                        .documents()
                        .$rpc(
                            request,
                            connectrpc::client::CallOptions::default()
                                .with_timeout(Duration::from_secs(10)),
                        )
                        .await?
                        .into_owned()),
                }
            })
            .await
        }
    };
}
impl Client {
    client_method!(doc_query, DocumentKey, DocumentSnapshot, query_with_options);
    client_method!(doc_edit, EditRequest, DocumentAck, edit_with_options);
    client_method!(doc_import, ImportRequest, DocumentAck, import_with_options);
    client_method!(
        doc_import_many,
        ImportManyRequest,
        ImportManyResponse,
        import_many_with_options
    );
    client_method!(doc_page, PageRequest, DocumentPage, page_with_options);
    client_method!(
        doc_catalog,
        CatalogRequest,
        DocumentCatalog,
        catalog_with_options
    );
    client_method!(
        doc_rebuild,
        DocumentKey,
        DocumentSnapshot,
        rebuild_with_options
    );
    client_method!(doc_pair, PairRequest, PeerStatus, pair_with_options);
}
macro_rules! client_watch {
    ($name:ident, $request:ty, $response:ty, $rpc:ident) => {
        impl Client {
            pub fn $name(&self, request: $request) -> BoxStream<'static, Result<$response, ConnectError>> {
                let client = self.clone();
                let guard = self.stats.watch();
                self.managed_watch(Box::pin(async_stream::try_stream! {
                    let _guard = guard;
                    let mut inner: BoxStream<'static, Result<$response, ConnectError>> = match &client.backend {
                        Backend::Direct(owner) => owner.$name(request),
                        Backend::Rpc(rpc) => {
                            let mut response = rpc.documents().$rpc(request).await?;
                            Box::pin(async_stream::try_stream! { while let Some(v) = response.message().await? { yield v.to_owned_message(); } })
                        }
                    };
                    loop {
                        let next = tokio::select! { biased; _ = client.stop.cancelled() => break, next = inner.next() => next };
                        match next { Some(value) => yield value?, None => break }
                    }
                }))
            }
        }
    };
}
client_watch!(doc_watch, DocumentKey, DocumentSnapshot, watch);
client_watch!(
    doc_watch_catalog,
    DocumentScope,
    DocumentCatalog,
    watch_catalog
);
client_watch!(doc_watch_peer, PeerRequest, PeerStatus, watch_peer);

#[allow(refining_impl_trait)]
impl DocumentService for Handler {
    async fn query(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, DocumentKey>,
    ) -> ServiceResult<DocumentSnapshot> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_query(r.to_owned_message())
                .await?,
        ))
    }
    async fn edit(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, EditRequest>,
    ) -> ServiceResult<DocumentAck> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_edit(r.to_owned_message())
                .await?,
        ))
    }
    async fn import(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, ImportRequest>,
    ) -> ServiceResult<DocumentAck> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_import(r.to_owned_message())
                .await?,
        ))
    }
    async fn import_many(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, ImportManyRequest>,
    ) -> ServiceResult<ImportManyResponse> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_import_many(r.to_owned_message())
                .await?,
        ))
    }
    async fn page(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, PageRequest>,
    ) -> ServiceResult<DocumentPage> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_page(r.to_owned_message())
                .await?,
        ))
    }
    async fn catalog(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, CatalogRequest>,
    ) -> ServiceResult<DocumentCatalog> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_catalog(r.to_owned_message())
                .await?,
        ))
    }
    async fn rebuild(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, DocumentKey>,
    ) -> ServiceResult<DocumentSnapshot> {
        self.require_local(&ctx)?;
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_rebuild(r.to_owned_message())
                .await?,
        ))
    }
    async fn watch(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, DocumentKey>,
    ) -> ServiceResult<ServiceStream<DocumentSnapshot>> {
        Ok(Response::new(
            self.client(&ctx).await?.doc_watch(r.to_owned_message()),
        ))
    }
    async fn watch_catalog(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, DocumentScope>,
    ) -> ServiceResult<ServiceStream<DocumentCatalog>> {
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_watch_catalog(r.to_owned_message()),
        ))
    }
    async fn pair(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, PairRequest>,
    ) -> ServiceResult<PeerStatus> {
        self.require_local(&ctx)?;
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_pair(r.to_owned_message())
                .await?,
        ))
    }
    async fn watch_peer(
        &self,
        ctx: RequestContext,
        r: ServiceRequest<'_, PeerRequest>,
    ) -> ServiceResult<ServiceStream<PeerStatus>> {
        self.require_local(&ctx)?;
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .doc_watch_peer(r.to_owned_message()),
        ))
    }
}
