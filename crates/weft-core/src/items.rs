//! Typed Item commands and SQL queries share one actor and one Connect service.
mod body;
mod change_summary;
mod date;
mod organization;
mod property_reads;
mod query_page;
pub mod schema;
mod selection;
mod source_path;
mod wire;
pub(crate) use body::BodyActivities;
pub use body::{
    BodySelectionPolicy, BodySelectionReport, EditItemBody, ImportItemBody, ItemBodyActivity,
    ListItemBodies, MutateItemBody, PageItemBody, PageItemBodyChanges, ReadItemBodyStates,
    SelectItemBody,
};
pub use change_summary::*;
pub use date::*;
pub use organization::*;
pub use property_reads::*;
pub use query_page::*;
pub use selection::*;
pub use source_path::*;

use crate::{
    ConnectError,
    client::{Backend, Client},
    proto::weft::items::v1 as pb,
    rpc::Handler,
    service::{Operation, Owner, StorageFuture},
};
use connectrpc::{RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream};
use futures::{StreamExt, stream::BoxStream};
use rust_runtime::CancellationToken;
use std::{sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use weft_storage::Store;
pub use weft_storage::items::*;

pub const MAX_ITEM_MESSAGE: usize = 6 * 1024 * 1024;
/// Body snapshots carry at most 8 MiB of typed projection; raw pages at most 4 MiB.
/// JSON needs room for control-character escaping and the nested typed JSON union.
pub const MAX_ITEM_BODY_PROTO_MESSAGE: usize = 16 * 1024 * 1024;
pub const MAX_ITEM_BODY_JSON_MESSAGE: usize = 48 * 1024 * 1024;

pub fn item_body_message_limit(codec: connectrpc::CodecFormat) -> usize {
    match codec {
        connectrpc::CodecFormat::Json => MAX_ITEM_BODY_JSON_MESSAGE,
        _ => MAX_ITEM_BODY_PROTO_MESSAGE,
    }
}

#[derive(Clone, Debug)]
pub struct GetItem {
    pub space: ItemSpaceKey,
    pub item_id: String,
}
#[derive(Clone, Debug)]
pub struct ListItems {
    pub space: ItemSpaceKey,
    /// The directory view excludes ordinary Metadata and follows DIRECTORY_RELATION.
    /// None lists roots in this view. Parents always requires an item ID.
    pub item_id: Option<String>,
    pub after: String,
    pub limit: u32,
}
/// A graph query whose type, relation and property filters run before pagination.
#[derive(Clone, Debug)]
pub struct QueryItems {
    pub space: ItemSpaceKey,
    pub query: ItemQuery,
    pub after: String,
    pub limit: u32,
}
/// Bounded semantic issues retained after concurrent metadata replication.
#[derive(Clone, Debug)]
pub struct PageItemSchemaIssues {
    pub space: ItemSpaceKey,
    pub after: String,
    pub limit: u32,
}
/// Re-read a window from an exact live root or Entry identity, including that anchor.
#[derive(Clone, Debug)]
pub struct ChildrenWindow {
    pub space: ItemSpaceKey,
    pub anchor: ItemChildrenAnchor,
    pub limit: u32,
}
#[derive(Clone, Debug)]
pub struct PageItems {
    pub space: ItemSpaceKey,
    /// Bind every nonzero cursor to the source database, including after reopening.
    pub epoch: Option<String>,
    pub after: u64,
    pub limit: u32,
}
#[derive(Clone, Debug)]
pub struct SelectItemFile {
    pub key: GetItem,
    pub source_pairing_id: Option<String>,
    pub selected: bool,
}

pub(crate) fn error(value: ItemError) -> ConnectError {
    use ItemError::*;
    let mapped = match value {
        InvalidKey | InvalidMutation | InvalidVersion | InvalidBatch | InvalidPage
        | SchemaViolation => ConnectError::invalid_argument(value.to_string()),
        NotFound => ConnectError::not_found(value.to_string()),
        Conflict | StaleVersion => ConnectError::aborted(value.to_string()),
        Capacity => ConnectError::resource_exhausted(value.to_string()),
        Schema | Fenced | Crdt | BodyNotReady | PropertyNotIndexed { .. } | RebuildRequired => {
            ConnectError::failed_precondition(value.to_string())
        }
        Database(_) => ConnectError::unavailable("item database operation failed"),
    };
    mapped.with_source(value)
}

/// Sync tasks retain actor channels, never an Owner reference cycle.
#[derive(Clone)]
pub(crate) struct ItemAccess {
    tx: mpsc::Sender<Operation>,
    #[cfg(not(target_arch = "wasm32"))]
    read_handle: weft_storage::ItemReadHandle,
    #[cfg(not(target_arch = "wasm32"))]
    item_reads: crate::service::ReadLane,
    pub(crate) sync_extensions: watch::Receiver<Vec<Arc<dyn crate::item_sync::SyncRoundExtension>>>,
    pub(crate) item_pull_pause: Arc<crate::item_sync::PullPauseRegistry>,
    active_pull: Option<Arc<crate::item_sync::ActiveRemotePullGuard>>,
    pub(crate) auto_select_bodies: watch::Receiver<Option<BodySelectionPolicy>>,
    pub(crate) changed: watch::Receiver<u64>,
    pub(crate) stop: CancellationToken,
    stats: Arc<crate::stats::Stats>,
    pub(crate) activities: Arc<BodyActivities>,
    pub(crate) body_sync_queues: Arc<crate::item_body_sync::observation::BodySyncQueues>,
}
impl Owner {
    pub(crate) fn item_access(&self) -> ItemAccess {
        ItemAccess {
            tx: self.tx.clone(),
            #[cfg(not(target_arch = "wasm32"))]
            read_handle: self.read_handle.clone(),
            #[cfg(not(target_arch = "wasm32"))]
            item_reads: self.item_reads.clone(),
            sync_extensions: self.sync_extensions.subscribe(),
            item_pull_pause: self.item_pull_pause.clone(),
            active_pull: None,
            auto_select_bodies: self.auto_select_bodies.subscribe(),
            changed: self.change_version.clone(),
            stop: self.stop.clone(),
            stats: self.stats.clone(),
            activities: self.body_activities.clone(),
            body_sync_queues: self.body_sync_queues.clone(),
        }
    }
}
impl ItemAccess {
    pub(crate) fn try_begin_pull(&self, key: &ItemSpaceKey) -> Option<Self> {
        let active = self.item_pull_pause.try_begin_pull(key)?;
        Some(Self {
            active_pull: Some(Arc::new(active)),
            ..self.clone()
        })
    }

    pub(crate) async fn submit<T, F>(&self, write: bool, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, Result<T, ConnectError>> + Send + 'static,
    {
        self.submit_changed(move |store| {
            Box::pin(async move { operation(store).await.map(|value| (value, write)) })
        })
        .await
    }

    /// A committed no-op does not publish a new wakeup.
    pub(crate) async fn submit_changed<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(&'a Store) -> StorageFuture<'a, Result<(T, bool), ConnectError>>
            + Send
            + 'static,
    {
        if self.stop.is_cancelled() || self.stats.closed.load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(ConnectError::failed_precondition("owner is closed"));
        }
        // Only started actor work outlives a cancelled pull. A queued request
        // must not keep the round alive while another operation owns the actor.
        let pull = self.active_pull.as_ref().map(Arc::downgrade);
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Operation::Storage(Box::new(move |store| {
                Box::pin(async move {
                    let active = pull.as_ref().and_then(|guard| guard.upgrade());
                    if reply.is_closed() || (pull.is_some() && active.is_none()) {
                        return false;
                    }
                    let result = operation(store).await;
                    drop(active);
                    let changed = result.as_ref().is_ok_and(|(_, changed)| *changed);
                    let _ = reply.send(result.map(|(value, _)| value));
                    changed
                })
            })))
            .await
            .map_err(|_| ConnectError::unavailable("owner unavailable"))?;
        receive
            .await
            .map_err(|_| ConnectError::unavailable("owner unavailable"))?
    }

    /// Execute a read-only Item query on the bounded `item_reads` lane when a
    /// concurrent read pool is available and no remote pull guard is attached.
    /// Falls back to the serialized actor for single-connection in-memory
    /// SQLite, wasm32, and active pull rounds.
    pub(crate) async fn run_item_read<T, F>(&self, operation: F) -> Result<T, ConnectError>
    where
        T: Send + 'static,
        F: for<'a> FnOnce(
                &'a weft_storage::ItemReadHandle,
            ) -> StorageFuture<'a, Result<T, ConnectError>>
            + Send
            + 'static,
    {
        if self.stop.is_cancelled() || self.stats.closed.load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(ConnectError::failed_precondition("owner is closed"));
        }
        #[cfg(target_arch = "wasm32")]
        {
            self.submit(false, move |store| {
                let handle = store.read_handle();
                Box::pin(async move { operation(&handle).await })
            })
            .await
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            if !self.read_handle.concurrent_reads() || self.active_pull.is_some() {
                return self
                    .submit(false, move |store| {
                        let handle = store.read_handle();
                        Box::pin(async move { operation(&handle).await })
                    })
                    .await;
            }
            let permit = self
                .item_reads
                .acquire(&self.stop, &self.stats.closed)
                .await?;
            let result = operation(&self.read_handle).await;
            drop(permit);
            result
        }
    }

    pub(crate) async fn item_apply(
        &self,
        request: ApplyItems,
    ) -> Result<ItemMutationResult, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                store
                    .item_mutate(
                        &request.space,
                        &request.command_id,
                        request.expected_version.as_deref(),
                        &request.mutations,
                    )
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    async fn item_apply_intent(
        &self,
        request: ApplyItemIntent,
    ) -> Result<ItemIntentResult, ConnectError> {
        self.submit_changed(move |store| {
            Box::pin(async move {
                let result = store.item_apply_intent(&request).await.map_err(error)?;
                let receipt = &result.mutation.receipt;
                let changed = !receipt.duplicate && receipt.sequence != 0;
                Ok((result, changed))
            })
        })
        .await
    }
    async fn item_replay_intent(
        &self,
        request: QueryItemIntent,
    ) -> Result<Option<ItemIntentResult>, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_replay_intent(&request).await.map_err(error) })
        })
        .await
    }
    pub(crate) async fn item_get(&self, request: GetItem) -> Result<Item, ConnectError> {
        self.run_item_read(move |reads| {
            Box::pin(async move {
                reads
                    .item_get(&request.space, &request.item_id)
                    .await
                    .map_err(error)?
                    .ok_or_else(|| error(ItemError::NotFound))
            })
        })
        .await
    }
    pub(crate) async fn item_snapshot(
        &self,
        request: GetItem,
    ) -> Result<ItemSnapshot, ConnectError> {
        self.run_item_read(move |reads| {
            Box::pin(async move {
                reads
                    .item_snapshot(&request.space, &request.item_id)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_children(&self, request: ListItems) -> Result<ItemList, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_children(
                        &request.space,
                        request.item_id.as_deref(),
                        &request.after,
                        request.limit,
                    )
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_query(&self, request: QueryItems) -> Result<ItemList, ConnectError> {
        self.run_item_read(move |reads| {
            Box::pin(async move {
                reads
                    .item_query(
                        &request.space,
                        &request.query,
                        &request.after,
                        request.limit,
                    )
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_schema_issues(
        &self,
        request: PageItemSchemaIssues,
    ) -> Result<ItemSchemaIssueList, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_schema_issues(&request.space, &request.after, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_children_window(
        &self,
        request: ChildrenWindow,
    ) -> Result<ItemList, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_children_window(&request.space, &request.anchor, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_parents(&self, request: ListItems) -> Result<ItemList, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                let id = request
                    .item_id
                    .as_deref()
                    .ok_or_else(|| error(ItemError::InvalidKey))?;
                store
                    .item_parents(&request.space, id, &request.after, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_state(
        &self,
        key: ItemSpaceKey,
    ) -> Result<ItemSpaceState, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_state(&key).await.map_err(error) })
        })
        .await
    }
    pub(crate) async fn item_state_without_recovery(
        &self,
        key: ItemSpaceKey,
    ) -> Result<ItemSpaceState, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_state_without_recovery(&key).await.map_err(error) })
        })
        .await
    }
    pub(crate) async fn item_state_respecting_pull_pause(
        &self,
        key: ItemSpaceKey,
    ) -> Result<(ItemSpaceState, bool), ConnectError> {
        let pause = self.item_pull_pause.clone();
        self.submit(false, move |store| {
            Box::pin(async move {
                // A cancelled next() can leave the stream waiting for its reply
                // indefinitely. Only the actor owns the recovery work.
                let active = pause.try_begin_pull(&key);
                let state = if active.is_some() {
                    store.item_state(&key).await
                } else {
                    store.item_state_without_recovery(&key).await
                };
                Ok((state.map_err(error)?, active.is_none()))
            })
        })
        .await
    }
    pub(crate) async fn item_page(&self, request: PageItems) -> Result<ItemRawPage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_page(
                        &request.space,
                        request.epoch.as_deref(),
                        request.after,
                        request.limit,
                    )
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_rebuild(
        &self,
        key: ItemSpaceKey,
    ) -> Result<ItemSpaceState, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move { store.item_rebuild(&key).await.map_err(error) })
        })
        .await
    }
    pub(crate) fn item_watch(
        &self,
        key: ItemSpaceKey,
    ) -> BoxStream<'static, Result<ItemSpaceState, ConnectError>> {
        let access = self.clone();
        let mut changed = self.changed.clone();
        let guard = self.stats.watch();
        Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let (mut last, _) = access.item_state_respecting_pull_pause(key.clone()).await?;
            let mut emitted = web_time::Instant::now();
            yield last.clone();
            loop {
                let remaining = Duration::from_secs(2).saturating_sub(emitted.elapsed());
                let refresh = tokio::select! { biased;
                    _ = access.stop.cancelled() => break,
                    _ = crate::sleep(remaining) => false,
                    value = changed.changed() => { if value.is_err() { break; } true },
                };
                if refresh {
                    let (current, _) = access.item_state_respecting_pull_pause(key.clone()).await?;
                    if current == last { continue; }
                    last = current;
                }
                emitted = web_time::Instant::now();
                yield last.clone();
            }
        })
    }
}

macro_rules! owner_method {
    ($name:ident, $request:ty, $response:ty) => {
        pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            self.item_access().$name(request).await
        }
    };
}
impl Owner {
    owner_method!(item_apply, ApplyItems, ItemMutationResult);
    owner_method!(item_apply_intent, ApplyItemIntent, ItemIntentResult);
    owner_method!(
        item_replay_intent,
        QueryItemIntent,
        Option<ItemIntentResult>
    );
    owner_method!(item_first_related, FirstRelated, ItemFirstRelatedPage);
    owner_method!(item_source_children, SourceChildren, ItemSourceChildrenPage);
    owner_method!(
        item_source_children_explain,
        ExplainSourceChildren,
        Vec<String>
    );
    owner_method!(
        item_selection_group_lookup,
        LookupSelectionGroup,
        ItemGroupLookupResult
    );
    owner_method!(
        item_selection_date_groups,
        SelectionDateGroups,
        ItemSelectionDateGroupPage
    );
    owner_method!(item_selection_groups, SelectionGroups, ItemGroupPage);
    owner_method!(
        item_selection_members,
        SelectionMembers,
        ItemSelectionMemberPage
    );
    owner_method!(item_selection_count, CountSelectionMembers, DateCount);
    owner_method!(
        item_selection_assertions,
        SelectionAssertions,
        ItemAssertionPage
    );
    owner_method!(
        item_selection_assertion_count,
        CountSelectionAssertions,
        DateCount
    );
    owner_method!(item_assertion_groups, AssertionGroups, ItemGroupPage);
    owner_method!(
        item_assertion_group_lookup,
        LookupAssertionGroup,
        ItemGroupLookupResult
    );
    owner_method!(
        item_assertion_date_groups,
        AssertionDateGroups,
        ItemSelectionDateGroupPage
    );
    owner_method!(item_selection_explain, ExplainSelectionQuery, Vec<String>);
    owner_method!(item_get, GetItem, Item);
    owner_method!(item_snapshot, GetItem, ItemSnapshot);
    owner_method!(item_children, ListItems, ItemList);
    owner_method!(item_query, QueryItems, ItemList);
    owner_method!(item_query_page, QueryItemPage, ItemQueryPage);
    owner_method!(
        item_change_summary_page,
        ItemChangeSummaryPageRequest,
        ItemChangeSummaryPageResponse
    );
    owner_method!(item_properties, ReadItemProperties, ItemPropertiesPage);
    owner_method!(item_date_groups, DateGroups, DateGroupPage);
    owner_method!(item_date_members, DateMembers, DateMemberPage);
    owner_method!(item_date_count, CountDateMembers, DateCount);
    owner_method!(item_date_explain, ExplainDateQuery, Vec<String>);
    owner_method!(
        item_schema_issues,
        PageItemSchemaIssues,
        ItemSchemaIssueList
    );
    owner_method!(item_children_window, ChildrenWindow, ItemList);
    owner_method!(item_parents, ListItems, ItemList);
    owner_method!(item_state, ItemSpaceKey, ItemSpaceState);
    owner_method!(item_page, PageItems, ItemRawPage);
    owner_method!(item_rebuild, ItemSpaceKey, ItemSpaceState);
    pub fn item_watch(
        &self,
        key: ItemSpaceKey,
    ) -> BoxStream<'static, Result<ItemSpaceState, ConnectError>> {
        self.item_access().item_watch(key)
    }
}

macro_rules! client_method {
    ($name:ident, $request:ty, $response:ty, $rpc:ident, $encode:ident) => {
        pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
            self.run(async {
                match &self.backend {
                    Backend::Direct(owner) => owner.$name(request).await,
                    Backend::Rpc(rpc) => {
                        let service = pb::ItemServiceClient::new(
                            rpc.transport.clone(),
                            rpc.config()
                                .clone()
                                .with_default_max_message_size(MAX_ITEM_MESSAGE)
                                .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2),
                        );
                        service
                            .$rpc(
                                wire::$encode(request)?,
                                connectrpc::client::CallOptions::default()
                                    .with_timeout(Duration::from_secs(30)),
                            )
                            .await?
                            .into_owned()
                            .try_into()
                    }
                }
            })
            .await
        }
    };
}
impl Client {
    pub async fn item_file_state(&self, request: GetItem) -> Result<LocalFileState, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => {
                    owner.item_file_state(request.space, request.item_id).await
                }
                Backend::Rpc(rpc) => {
                    pb::ItemServiceClient::new(rpc.transport.clone(), rpc.config().clone())
                        .file_state(wire::get(request)?)
                        .await?
                        .into_owned()
                        .try_into()
                }
            }
        })
        .await
    }
    pub async fn item_select_file(
        &self,
        request: SelectItemFile,
    ) -> Result<LocalFileState, ConnectError> {
        self.run(async {
            match &self.backend {
                Backend::Direct(owner) => {
                    owner
                        .item_select_file(
                            request.key.space,
                            request.key.item_id,
                            request.source_pairing_id,
                            request.selected,
                        )
                        .await
                }
                Backend::Rpc(rpc) => {
                    pb::ItemServiceClient::new(rpc.transport.clone(), rpc.config().clone())
                        .select_file(pb::SelectFileRequest {
                            key: Some(wire::get(request.key)?).into(),
                            source_pairing_id: request.source_pairing_id,
                            selected: request.selected,
                            ..Default::default()
                        })
                        .await?
                        .into_owned()
                        .try_into()
                }
            }
        })
        .await
    }
    pub fn item_watch_file(
        &self,
        request: GetItem,
    ) -> BoxStream<'static, Result<LocalFileState, ConnectError>> {
        let client = self.clone();
        self.shared_watch(async move {
            match &client.backend {
                Backend::Direct(owner) => Ok(owner.item_watch_file(request.space, request.item_id)),
                Backend::Rpc(rpc) => {
                    let mut response = pb::ItemServiceClient::new(rpc.transport.clone(), rpc.config().clone()).watch_file(wire::get(request)?).await?;
                    Ok(Box::pin(async_stream::try_stream! { while let Some(value) = response.message().await? { yield LocalFileState::try_from(value.to_owned_message())?; } }) as BoxStream<'static, Result<LocalFileState, ConnectError>>)
                }
            }
        })
    }
    client_method!(
        item_apply,
        ApplyItems,
        ItemMutationResult,
        apply_with_options,
        apply
    );
    client_method!(item_get, GetItem, Item, get_with_options, get);
    client_method!(
        item_apply_intent,
        ApplyItemIntent,
        ItemIntentResult,
        apply_with_options,
        apply_intent
    );
    client_method!(
        item_replay_intent,
        QueryItemIntent,
        Option<ItemIntentResult>,
        replay_intent_with_options,
        replay_intent
    );
    client_method!(
        item_snapshot,
        GetItem,
        ItemSnapshot,
        snapshot_with_options,
        get
    );
    client_method!(
        item_children,
        ListItems,
        ItemList,
        children_with_options,
        list
    );
    client_method!(item_query, QueryItems, ItemList, query_with_options, query);
    client_method!(
        item_query_page,
        QueryItemPage,
        ItemQueryPage,
        query_page_with_options,
        query_page
    );
    client_method!(
        item_change_summary_page,
        ItemChangeSummaryPageRequest,
        ItemChangeSummaryPageResponse,
        change_summary_page_with_options,
        change_summary_page
    );
    client_method!(
        item_source_children,
        SourceChildren,
        ItemSourceChildrenPage,
        source_children_with_options,
        source_children
    );
    client_method!(
        item_source_children_explain,
        ExplainSourceChildren,
        Vec<String>,
        source_children_explain_with_options,
        source_children_explain
    );
    client_method!(
        item_first_related,
        FirstRelated,
        ItemFirstRelatedPage,
        first_related_with_options,
        first_related
    );
    client_method!(
        item_selection_group_lookup,
        LookupSelectionGroup,
        ItemGroupLookupResult,
        selection_group_lookup_with_options,
        selection_group_lookup
    );
    client_method!(
        item_selection_date_groups,
        SelectionDateGroups,
        ItemSelectionDateGroupPage,
        selection_date_groups_with_options,
        selection_date_groups
    );

    client_method!(
        item_selection_groups,
        SelectionGroups,
        ItemGroupPage,
        selection_groups_with_options,
        selection_groups
    );
    client_method!(
        item_selection_members,
        SelectionMembers,
        ItemSelectionMemberPage,
        selection_members_with_options,
        selection_members
    );
    client_method!(
        item_selection_count,
        CountSelectionMembers,
        DateCount,
        selection_count_with_options,
        selection_count
    );
    client_method!(
        item_selection_assertions,
        SelectionAssertions,
        ItemAssertionPage,
        selection_assertions_with_options,
        selection_assertions
    );
    client_method!(
        item_selection_assertion_count,
        CountSelectionAssertions,
        DateCount,
        selection_assertion_count_with_options,
        selection_assertion_count
    );
    client_method!(
        item_assertion_groups,
        AssertionGroups,
        ItemGroupPage,
        assertion_groups_with_options,
        assertion_groups
    );
    client_method!(
        item_assertion_group_lookup,
        LookupAssertionGroup,
        ItemGroupLookupResult,
        assertion_group_lookup_with_options,
        assertion_group_lookup
    );
    client_method!(
        item_assertion_date_groups,
        AssertionDateGroups,
        ItemSelectionDateGroupPage,
        assertion_date_groups_with_options,
        assertion_date_groups
    );
    client_method!(
        item_selection_explain,
        ExplainSelectionQuery,
        Vec<String>,
        selection_explain_with_options,
        selection_explain
    );
    client_method!(
        item_properties,
        ReadItemProperties,
        ItemPropertiesPage,
        properties_with_options,
        properties
    );
    client_method!(
        item_date_groups,
        DateGroups,
        DateGroupPage,
        date_groups_with_options,
        date_groups
    );
    client_method!(
        item_date_members,
        DateMembers,
        DateMemberPage,
        date_members_with_options,
        date_members
    );
    client_method!(
        item_date_count,
        CountDateMembers,
        DateCount,
        date_count_with_options,
        date_count
    );
    client_method!(
        item_date_explain,
        ExplainDateQuery,
        Vec<String>,
        date_explain_with_options,
        date_explain
    );
    client_method!(
        item_schema_issues,
        PageItemSchemaIssues,
        ItemSchemaIssueList,
        schema_issues_with_options,
        schema_issues
    );
    client_method!(
        item_children_window,
        ChildrenWindow,
        ItemList,
        children_window_with_options,
        children_window
    );
    client_method!(
        item_parents,
        ListItems,
        ItemList,
        parents_with_options,
        list
    );
    client_method!(
        item_state,
        ItemSpaceKey,
        ItemSpaceState,
        state_with_options,
        space
    );
    client_method!(item_page, PageItems, ItemRawPage, page_with_options, page);
    client_method!(
        item_rebuild,
        ItemSpaceKey,
        ItemSpaceState,
        rebuild_with_options,
        space
    );

    pub fn item_watch(
        &self,
        key: ItemSpaceKey,
    ) -> BoxStream<'static, Result<ItemSpaceState, ConnectError>> {
        let client = self.clone();
        self.shared_watch(async move {
            match &client.backend {
                Backend::Direct(owner) => Ok(owner.item_watch(key)),
                Backend::Rpc(rpc) => {
                    let service = pb::ItemServiceClient::new(
                        rpc.transport.clone(),
                        rpc.config()
                            .clone()
                            .with_default_max_message_size(MAX_ITEM_MESSAGE)
                            .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2),
                    );
                    let mut response = service.watch(wire::space(key)?).await?;
                    Ok(Box::pin(async_stream::try_stream! {
                        while let Some(value) = response.message().await? {
                            yield ItemSpaceState::try_from(value.to_owned_message())?;
                        }
                    })
                        as BoxStream<'static, Result<ItemSpaceState, ConnectError>>)
                }
            }
        })
    }
}

fn authorize_wire_space(
    handler: &Handler,
    ctx: &RequestContext,
    space: Option<&pb::ItemSpaceKey>,
) -> Result<(), ConnectError> {
    if !handler.enforces_space() {
        return Ok(());
    }
    let space =
        space.ok_or_else(|| ConnectError::invalid_argument("required Item field is missing"))?;
    handler.authorize_space(
        ctx,
        &ItemSpaceKey {
            app_id: space.app_id.clone(),
            workspace_id: space.workspace_id.clone(),
        },
    )
}

trait WireSpaceAuthorization {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError>;
}

macro_rules! impl_wire_space {
    ($($ty:ty),* $(,)?) => {
        $(
            impl WireSpaceAuthorization for $ty {
                fn authorize_wire(
                    &self,
                    handler: &Handler,
                    ctx: &RequestContext,
                ) -> Result<(), ConnectError> {
                    authorize_wire_space(handler, ctx, self.space.as_option())
                }
            }
        )*
    };
}

macro_rules! impl_wire_key_space {
    ($($ty:ty),* $(,)?) => {
        $(
            impl WireSpaceAuthorization for $ty {
                fn authorize_wire(
                    &self,
                    handler: &Handler,
                    ctx: &RequestContext,
                ) -> Result<(), ConnectError> {
                    if !handler.enforces_space() {
                        return Ok(());
                    }
                    let key = self.key.as_option().ok_or_else(|| {
                        ConnectError::invalid_argument("required Item field is missing")
                    })?;
                    authorize_wire_space(handler, ctx, key.space.as_option())
                }
            }
        )*
    };
}

impl WireSpaceAuthorization for pb::ItemSpaceKey {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError> {
        if !handler.enforces_space() {
            return Ok(());
        }
        handler.authorize_space(
            ctx,
            &ItemSpaceKey {
                app_id: self.app_id.clone(),
                workspace_id: self.workspace_id.clone(),
            },
        )
    }
}

impl WireSpaceAuthorization for pb::SelectFileRequest {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError> {
        if !handler.enforces_space() {
            return Ok(());
        }
        let key = self
            .key
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("file Item key is required"))?;
        authorize_wire_space(handler, ctx, key.space.as_option())
    }
}

impl WireSpaceAuthorization for pb::BodyImportRequest {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError> {
        if !handler.enforces_space() {
            return Ok(());
        }
        let key = self
            .key
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("required Item field is missing"))?;
        authorize_wire_space(handler, ctx, key.space.as_option())?;
        for entry in &self.entries {
            let entry_key = entry
                .key
                .as_option()
                .ok_or_else(|| ConnectError::invalid_argument("required Item field is missing"))?;
            authorize_wire_space(handler, ctx, entry_key.space.as_option())?;
        }
        Ok(())
    }
}

impl WireSpaceAuthorization for pb::ReceiveManifestRequest {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError> {
        if !handler.enforces_space() {
            return Ok(());
        }
        authorize_wire_space(handler, ctx, self.space.as_option())?;
        if let Some(manifest) = self.manifest.as_option() {
            authorize_wire_space(handler, ctx, manifest.space.as_option())?;
        }
        Ok(())
    }
}

impl WireSpaceAuthorization for pb::PairRequest {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError> {
        if !handler.enforces_space() {
            return Ok(());
        }
        let scope = self
            .scope
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
        authorize_wire_space(handler, ctx, Some(scope))
    }
}

impl WireSpaceAuthorization for pb::PeerRequest {
    fn authorize_wire(&self, handler: &Handler, ctx: &RequestContext) -> Result<(), ConnectError> {
        if !handler.enforces_space() {
            return Ok(());
        }
        let scope = self
            .scope
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("pairing scope is required"))?;
        authorize_wire_space(handler, ctx, Some(scope))
    }
}

impl_wire_key_space!(
    pb::BodyMutateRequest,
    pb::BodyEditRequest,
    pb::BodyPageRequest,
    pb::BodySelectRequest,
);

impl_wire_space!(
    pb::ItemKey,
    pb::BodyKey,
    pb::BodyStatesRequest,
    pb::BodyChangesRequest,
    pb::BodyListRequest,
    pb::ApplyRequest,
    pb::ReplayIntentRequest,
    pb::ListRequest,
    pb::QueryRequest,
    pb::QueryPageRequest,
    pb::SourceChildrenRequest,
    pb::SourceChildrenExplainRequest,
    pb::FirstRelatedRequest,
    pb::SelectionGroupLookupRequest,
    pb::SelectionDateGroupsRequest,
    pb::SelectionGroupsRequest,
    pb::SelectionMembersRequest,
    pb::SelectionCountRequest,
    pb::SelectionAssertionsRequest,
    pb::SelectionAssertionCountRequest,
    pb::AssertionGroupsRequest,
    pb::AssertionGroupLookupRequest,
    pb::AssertionDateGroupsRequest,
    pb::SelectionExplainRequest,
    pb::PropertiesRequest,
    pb::DateGroupsRequest,
    pb::DateMembersRequest,
    pb::DateCountRequest,
    pb::DateExplainRequest,
    pb::SchemaIssuesRequest,
    pb::ChildrenWindowRequest,
    pb::PageRequest,
    pb::ItemChangeSummaryPageRequest,
    pb::ManifestRequest,
    pb::FragmentRequest,
    pb::ReceiveFragmentRequest,
    pb::PendingRequest,
    pb::RecoverRequest,
);

macro_rules! handler_method {
    ($name:ident, $request:ty, $response:ty, $client:ident) => {
        async fn $name(
            &self,
            ctx: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<$response> {
            let wire = request.to_owned_message();
            wire.authorize_wire(self, &ctx)?;
            let request = wire.try_into()?;
            Ok(Response::new(
                self.client(&ctx)
                    .await?
                    .$client(request)
                    .await?
                    .try_into()?,
            ))
        }
    };
}
#[allow(refining_impl_trait)]
impl pb::ItemService for Handler {
    handler_method!(file_state, pb::ItemKey, pb::LocalFileState, item_file_state);
    async fn select_file(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::SelectFileRequest>,
    ) -> ServiceResult<pb::LocalFileState> {
        self.require_local(&ctx)?;
        let request = request.to_owned_message();
        request.authorize_wire(self, &ctx)?;
        let key = request
            .key
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("file Item key is required"))?
            .try_into()?;
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .item_select_file(SelectItemFile {
                    key,
                    source_pairing_id: request.source_pairing_id,
                    selected: request.selected,
                })
                .await?
                .try_into()?,
        ))
    }
    async fn watch_file(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::ItemKey>,
    ) -> ServiceResult<ServiceStream<pb::LocalFileState>> {
        let wire = request.to_owned_message();
        wire.authorize_wire(self, &ctx)?;
        let key: GetItem = wire.try_into()?;
        let space = key.space.clone();
        let mut states = self.client(&ctx).await?.item_watch_file(key);
        let handler = self.clone();
        Ok(Response::new(Box::pin(async_stream::try_stream! {
            while let Some(value) = states.next().await {
                handler.authorize_stream_item(&ctx, &space)?;
                yield pb::LocalFileState::try_from(value?)?;
            }
        })
            as ServiceStream<pb::LocalFileState>))
    }
    handler_method!(
        body_mutate,
        pb::BodyMutateRequest,
        pb::BodyMutationResult,
        item_body_mutate
    );
    handler_method!(body_state, pb::BodyKey, pb::BodyState, item_body_state);
    handler_method!(
        body_states,
        pb::BodyStatesRequest,
        pb::BodyStates,
        item_body_states
    );
    handler_method!(
        body_changes,
        pb::BodyChangesRequest,
        pb::BodyChanges,
        item_body_changes
    );
    handler_method!(body_get, pb::BodyKey, pb::BodySnapshot, item_body_get);
    handler_method!(
        body_edit,
        pb::BodyEditRequest,
        pb::BodyMutationResult,
        item_body_edit
    );
    handler_method!(
        body_import_many,
        pb::BodyImportRequest,
        pb::BodyImportResult,
        item_body_import_many
    );
    handler_method!(
        body_page,
        pb::BodyPageRequest,
        pb::BodyRawPage,
        item_body_page
    );
    handler_method!(
        body_selected,
        pb::BodyListRequest,
        pb::BodyList,
        item_body_selected
    );
    async fn body_select(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::BodySelectRequest>,
    ) -> ServiceResult<pb::BodyState> {
        self.require_local(&ctx)?;
        let wire = request.to_owned_message();
        wire.authorize_wire(self, &ctx)?;
        let request = wire.try_into()?;
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .item_body_select(request)
                .await?
                .try_into()?,
        ))
    }
    async fn body_rebuild(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::BodyKey>,
    ) -> ServiceResult<pb::BodySnapshot> {
        self.require_local(&ctx)?;
        let wire = request.to_owned_message();
        wire.authorize_wire(self, &ctx)?;
        let request = wire.try_into()?;
        Ok(Response::new(
            self.client(&ctx)
                .await?
                .item_body_rebuild(request)
                .await?
                .try_into()?,
        ))
    }
    async fn body_watch(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::BodyKey>,
    ) -> ServiceResult<ServiceStream<pb::BodySnapshot>> {
        let wire = request.to_owned_message();
        wire.authorize_wire(self, &ctx)?;
        let key: ItemBodyKey = wire.try_into()?;
        let space = key.space.clone();
        let mut states = self.client(&ctx).await?.item_body_updates(key);
        let handler = self.clone();
        Ok(Response::new(Box::pin(async_stream::try_stream! {
            while let Some(value) = states.next().await {
                handler.authorize_stream_item(&ctx, &space)?;
                yield value?.map(pb::BodySnapshot::try_from).transpose()?.unwrap_or_default();
            }
        }) as ServiceStream<pb::BodySnapshot>))
    }
    async fn apply(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::ApplyRequest>,
    ) -> ServiceResult<pb::MutationResult> {
        let request = request.to_owned_message();
        request.authorize_wire(self, &ctx)?;
        let client = self.client(&ctx).await?;
        let result = if request.intent.is_set() {
            client
                .item_apply_intent(request.try_into()?)
                .await?
                .try_into()?
        } else {
            client.item_apply(request.try_into()?).await?.try_into()?
        };
        Ok(Response::new(result))
    }
    handler_method!(
        replay_intent,
        pb::ReplayIntentRequest,
        pb::ReplayIntentResult,
        item_replay_intent
    );
    handler_method!(get, pb::ItemKey, pb::Item, item_get);
    handler_method!(snapshot, pb::ItemKey, pb::ItemSnapshot, item_snapshot);
    handler_method!(children, pb::ListRequest, pb::ItemList, item_children);
    handler_method!(query, pb::QueryRequest, pb::ItemList, item_query);
    handler_method!(
        query_page,
        pb::QueryPageRequest,
        pb::QueryPageResult,
        item_query_page
    );
    handler_method!(
        source_children,
        pb::SourceChildrenRequest,
        pb::SourceChildrenPage,
        item_source_children
    );
    handler_method!(
        source_children_explain,
        pb::SourceChildrenExplainRequest,
        pb::SourceChildrenExplainResult,
        item_source_children_explain
    );
    handler_method!(
        first_related,
        pb::FirstRelatedRequest,
        pb::FirstRelatedPage,
        item_first_related
    );
    handler_method!(
        selection_group_lookup,
        pb::SelectionGroupLookupRequest,
        pb::SelectionGroupLookupResult,
        item_selection_group_lookup
    );
    handler_method!(
        selection_date_groups,
        pb::SelectionDateGroupsRequest,
        pb::SelectionDateGroupPage,
        item_selection_date_groups
    );

    handler_method!(
        selection_groups,
        pb::SelectionGroupsRequest,
        pb::SelectionGroupPage,
        item_selection_groups
    );
    handler_method!(
        selection_members,
        pb::SelectionMembersRequest,
        pb::SelectionMemberPage,
        item_selection_members
    );
    handler_method!(
        selection_count,
        pb::SelectionCountRequest,
        pb::SelectionCountResult,
        item_selection_count
    );
    handler_method!(
        selection_assertions,
        pb::SelectionAssertionsRequest,
        pb::SelectionAssertionPage,
        item_selection_assertions
    );
    handler_method!(
        selection_assertion_count,
        pb::SelectionAssertionCountRequest,
        pb::SelectionCountResult,
        item_selection_assertion_count
    );
    handler_method!(
        assertion_groups,
        pb::AssertionGroupsRequest,
        pb::SelectionGroupPage,
        item_assertion_groups
    );
    handler_method!(
        assertion_group_lookup,
        pb::AssertionGroupLookupRequest,
        pb::SelectionGroupLookupResult,
        item_assertion_group_lookup
    );
    handler_method!(
        assertion_date_groups,
        pb::AssertionDateGroupsRequest,
        pb::SelectionDateGroupPage,
        item_assertion_date_groups
    );
    handler_method!(
        selection_explain,
        pb::SelectionExplainRequest,
        pb::SelectionExplainResult,
        item_selection_explain
    );
    handler_method!(
        properties,
        pb::PropertiesRequest,
        pb::PropertiesPage,
        item_properties
    );
    handler_method!(
        date_groups,
        pb::DateGroupsRequest,
        pb::DateGroupPage,
        item_date_groups
    );
    handler_method!(
        date_members,
        pb::DateMembersRequest,
        pb::DateMemberPage,
        item_date_members
    );
    handler_method!(
        date_count,
        pb::DateCountRequest,
        pb::DateCountResult,
        item_date_count
    );
    handler_method!(
        date_explain,
        pb::DateExplainRequest,
        pb::DateExplainResult,
        item_date_explain
    );
    handler_method!(
        schema_issues,
        pb::SchemaIssuesRequest,
        pb::SchemaIssueList,
        item_schema_issues
    );
    handler_method!(
        children_window,
        pb::ChildrenWindowRequest,
        pb::ItemList,
        item_children_window
    );
    handler_method!(parents, pb::ListRequest, pb::ItemList, item_parents);
    handler_method!(state, pb::ItemSpaceKey, pb::SpaceState, item_state);
    handler_method!(page, pb::PageRequest, pb::RawPage, item_page);
    handler_method!(
        receive_manifest,
        pb::ReceiveManifestRequest,
        pb::ImportResult,
        item_receive_manifest
    );
    handler_method!(
        manifest,
        pb::ManifestRequest,
        pb::ManifestResult,
        item_manifest
    );
    handler_method!(
        fragment,
        pb::FragmentRequest,
        pb::FragmentResult,
        item_fragment
    );
    handler_method!(
        receive_fragment,
        pb::ReceiveFragmentRequest,
        pb::FragmentReceipt,
        item_receive_fragment
    );
    handler_method!(pending, pb::PendingRequest, pb::PendingPage, item_pending);
    handler_method!(recover, pb::RecoverRequest, pb::SpaceState, item_recover);
    handler_method!(changes, pb::PageRequest, pb::ChangePage, item_changes);
    handler_method!(
        change_summary_page,
        pb::ItemChangeSummaryPageRequest,
        pb::ItemChangeSummaryPageResponse,
        item_change_summary_page
    );
    handler_method!(rebuild, pb::ItemSpaceKey, pb::SpaceState, item_rebuild);

    async fn watch(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::ItemSpaceKey>,
    ) -> ServiceResult<ServiceStream<pb::SpaceState>> {
        let wire = request.to_owned_message();
        wire.authorize_wire(self, &ctx)?;
        let key: ItemSpaceKey = wire.try_into()?;
        let space = key.clone();
        let mut states = self.client(&ctx).await?.item_watch(key);
        let handler = self.clone();
        Ok(Response::new(Box::pin(async_stream::try_stream! {
            while let Some(value) = states.next().await {
                handler.authorize_stream_item(&ctx, &space)?;
                yield pb::SpaceState::try_from(value?)?;
            }
        }) as ServiceStream<pb::SpaceState>))
    }
    async fn pair(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::PairRequest>,
    ) -> ServiceResult<pb::PeerStatus> {
        self.require_local(&ctx)?;
        let request = request.to_owned_message();
        request.authorize_wire(self, &ctx)?;
        Ok(Response::new(
            self.client(&ctx).await?.item_pair(request).await?,
        ))
    }
    async fn watch_peer(
        &self,
        ctx: RequestContext,
        request: ServiceRequest<'_, pb::PeerRequest>,
    ) -> ServiceResult<ServiceStream<pb::PeerStatus>> {
        self.require_local(&ctx)?;
        let request = request.to_owned_message();
        request.authorize_wire(self, &ctx)?;
        let space = request.scope.as_option().map(|scope| ItemSpaceKey {
            app_id: scope.app_id.clone(),
            workspace_id: scope.workspace_id.clone(),
        });
        let mut states = self.client(&ctx).await?.item_watch_peer(request);
        let handler = self.clone();
        Ok(Response::new(Box::pin(async_stream::try_stream! {
            while let Some(value) = states.next().await {
                if let Some(space) = &space {
                    handler.authorize_stream_item(&ctx, space)?;
                }
                yield value?;
            }
        }) as ServiceStream<pb::PeerStatus>))
    }
}
