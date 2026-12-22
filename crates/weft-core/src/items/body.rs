//! Independently versioned Item bodies, with node-local selection and bounded watches.
use super::*;
mod activity;
pub(crate) use activity::BodyActivities;
pub use activity::ItemBodyActivity;

#[derive(Clone, Debug)]
pub struct MutateItemBody {
    pub key: ItemBodyKey,
    pub command_id: String,
    pub expected_version: Option<ItemVersion>,
    pub mutations: Vec<ItemBodyMutation>,
}

#[derive(Clone, Debug)]
pub struct EditItemBody {
    pub key: ItemBodyKey,
    pub command_id: String,
    /// `Some`, including an empty vector, requires an exact body frontier.
    /// `None` explicitly omits the precondition and has a distinct command digest.
    pub expected_version: Option<ItemVersion>,
    pub text: String,
}
#[derive(Clone, Debug)]
pub struct SelectItemBody {
    pub key: ItemBodyKey,
    /// Persistent node-local selection; closing a client or session does not clear it.
    pub selected: bool,
}
#[derive(Clone, Debug)]
pub struct ImportItemBody {
    /// Target identity. Every entry must carry the same source identity and schema.
    pub key: ItemBodyKey,
    pub entries: Vec<ItemBodyImport>,
}
#[derive(Clone, Debug)]
pub struct PageItemBody {
    pub key: ItemBodyKey,
    pub after: u64,
    pub limit: u32,
}
#[derive(Clone, Debug)]
pub struct ListItemBodies {
    pub space: ItemSpaceKey,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Debug)]
pub struct ReadItemBodyStates {
    pub space: ItemSpaceKey,
    pub item_ids: Vec<String>,
}
#[derive(Clone, Debug)]
pub struct PageItemBodyChanges {
    pub space: ItemSpaceKey,
    pub after: Option<ItemBodyChangeCursor>,
    pub limit: u32,
}

/// Policy controlling automatic or paginated body selection reconciliation for an Item space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BodySelectionPolicy {
    /// When `Some`, only alive items carrying at least one listed semantic type
    /// are selected. When `None`, every alive item with `body_ref IS NOT NULL` is selected.
    pub semantic_types: Option<Vec<String>>,
    /// When `true`, previously selected bodies whose owning graph item is deleted
    /// or no longer carries a body are unselected so body sync stops pulling them.
    pub unselect_deleted: bool,
}

impl BodySelectionPolicy {
    /// Select every alive item with a replicated body and unselect deleted items.
    pub fn all() -> Self {
        Self {
            semantic_types: None,
            unselect_deleted: true,
        }
    }

    /// Select alive items carrying any of the given semantic types and unselect deleted items.
    pub fn for_types(types: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            semantic_types: Some(types.into_iter().map(Into::into).collect()),
            unselect_deleted: true,
        }
    }

    pub(crate) fn validate(&self) -> Result<(), ConnectError> {
        if let Some(types) = &self.semantic_types {
            if types.is_empty() {
                return Err(ConnectError::invalid_argument(
                    "body selection semantic_types must not be empty when specified",
                ));
            }
            if types.len() > 64 {
                return Err(ConnectError::resource_exhausted(
                    "body selection semantic_types exceeds limit",
                ));
            }
            for item_type in types {
                if item_type.is_empty() || item_type.len() > 128 || item_type.contains('\0') {
                    return Err(ConnectError::invalid_argument(
                        "invalid semantic type in body selection policy",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Summary returned by paginated body selection reconciliation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BodySelectionReport {
    pub selected_count: u64,
    pub already_selected_count: u64,
    pub unselected_deleted_count: u64,
    pub pages_scanned: u64,
}

impl ItemAccess {
    pub(crate) async fn item_body_states(
        &self,
        request: ReadItemBodyStates,
    ) -> Result<ItemBodyStates, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_states(&request.space, &request.item_ids)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_changes(
        &self,
        request: PageItemBodyChanges,
    ) -> Result<ItemBodyChanges, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_changes(&request.space, request.after.as_ref(), request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_sync_pending(
        &self,
        space: ItemSpaceKey,
    ) -> Result<bool, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_body_sync_pending(&space).await.map_err(error) })
        })
        .await
    }

    pub(crate) async fn item_space_watermark(
        &self,
        space: ItemSpaceKey,
    ) -> Result<(String, u64), ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_space_watermark(&space).await.map_err(error) })
        })
        .await
    }

    pub(crate) async fn item_body_candidates(
        &self,
        space: ItemSpaceKey,
        semantic_types: Option<Vec<String>>,
        after_item_id: Option<String>,
        limit: u32,
    ) -> Result<ItemBodyCandidatePage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_candidates(
                        &space,
                        semantic_types.as_deref(),
                        after_item_id.as_deref(),
                        limit,
                    )
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_body_stale_selected(
        &self,
        space: ItemSpaceKey,
        after_item_id: Option<String>,
        limit: u32,
    ) -> Result<ItemBodyStalePage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_stale_selected(&space, after_item_id.as_deref(), limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_body_select_batch(
        &self,
        space: ItemSpaceKey,
        item_ids: Vec<String>,
        selection: ItemBodyBatchSelection,
    ) -> Result<u64, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                store
                    .item_body_select_batch(&space, &item_ids, &selection)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_body_sync_readiness(
        &self,
        space: ItemSpaceKey,
        semantic_types: Option<Vec<String>>,
    ) -> Result<ItemBodySyncReadiness, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_sync_readiness(&space, semantic_types.as_deref())
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn select_missing_item_bodies(
        &self,
        space: ItemSpaceKey,
        policy: BodySelectionPolicy,
    ) -> Result<BodySelectionReport, ConnectError> {
        policy.validate()?;
        let mut report = BodySelectionReport::default();
        let mut after: Option<String> = None;
        loop {
            let page = self
                .item_body_candidates(
                    space.clone(),
                    policy.semantic_types.clone(),
                    after,
                    MAX_ITEM_PAGE,
                )
                .await?;
            report.pages_scanned += 1;
            let mut to_select = Vec::new();
            for entry in page.entries {
                if entry.selected {
                    report.already_selected_count += 1;
                } else {
                    to_select.push(entry.item_id);
                }
            }
            if !to_select.is_empty() {
                report.selected_count += self
                    .item_body_select_batch(
                        space.clone(),
                        to_select,
                        ItemBodyBatchSelection::Select {
                            semantic_types: policy.semantic_types.clone(),
                            skip_ineligible: true,
                        },
                    )
                    .await?;
            }
            if !page.has_more {
                break;
            }
            after = page.through;
        }
        if policy.unselect_deleted {
            let mut after_stale: Option<String> = None;
            loop {
                let page = self
                    .item_body_stale_selected(space.clone(), after_stale, MAX_ITEM_PAGE)
                    .await?;
                report.pages_scanned += 1;
                if !page.item_ids.is_empty() {
                    report.unselected_deleted_count += self
                        .item_body_select_batch(
                            space.clone(),
                            page.item_ids,
                            ItemBodyBatchSelection::Unselect {
                                only_if_stale: true,
                            },
                        )
                        .await?;
                }
                if !page.has_more {
                    break;
                }
                after_stale = page.through;
            }
        }
        Ok(report)
    }

    pub(crate) async fn item_body_mutate(
        &self,
        request: MutateItemBody,
    ) -> Result<ItemBodyMutationResult, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                crate::diagnostics::observe(
                    crate::diagnostics::Operation::ItemBodyEdit,
                    store.item_body_mutate(
                        &request.key,
                        &request.command_id,
                        request.expected_version.as_deref(),
                        &request.mutations,
                    ),
                )
                .await
                .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_get(
        &self,
        key: ItemBodyKey,
    ) -> Result<ItemBodySnapshot, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_body_get(&key).await.map_err(error) })
        })
        .await
    }
    pub(crate) async fn item_body_state(
        &self,
        key: ItemBodyKey,
    ) -> Result<ItemBodyState, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { store.item_body_state(&key).await.map_err(error) })
        })
        .await
    }
    pub(crate) async fn item_body_edit(
        &self,
        request: EditItemBody,
    ) -> Result<ItemBodyMutationResult, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                crate::diagnostics::observe(
                    crate::diagnostics::Operation::ItemBodyEdit,
                    store.item_body_edit(
                        &request.key,
                        &request.command_id,
                        request.expected_version.as_deref(),
                        &request.text,
                    ),
                )
                .await
                .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_select(
        &self,
        request: SelectItemBody,
    ) -> Result<ItemBodyState, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                store
                    .item_body_select(&request.key, request.selected)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_import_many(
        &self,
        request: ImportItemBody,
    ) -> Result<ItemBodyImportResult, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                crate::diagnostics::observe(
                    crate::diagnostics::Operation::ItemBodyImport,
                    store.item_body_import_many(&request.key, &request.entries),
                )
                .await
                .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_page(
        &self,
        request: PageItemBody,
    ) -> Result<ItemBodyRawPage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_page(&request.key, request.after, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_selected(
        &self,
        request: ListItemBodies,
    ) -> Result<ItemBodyList, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_body_selected(&request.space, &request.after, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }
    pub(crate) async fn item_body_rebuild(
        &self,
        key: ItemBodyKey,
    ) -> Result<ItemBodySnapshot, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move { store.item_body_rebuild(&key).await.map_err(error) })
        })
        .await
    }
    fn item_body_updates(
        &self,
        key: ItemBodyKey,
    ) -> BoxStream<'static, Result<Option<ItemBodySnapshot>, ConnectError>> {
        let access = self.clone();
        let mut changed = self.changed.clone();
        let guard = self.stats.watch();
        Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let _activity = access.activities.acquire(vec![key.clone()])?;
            let initial = access.item_body_get(key.clone()).await?;
            let mut last = initial.state.clone();
            let mut emitted = web_time::Instant::now();
            yield Some(initial);
            loop {
                let remaining = Duration::from_secs(2).saturating_sub(emitted.elapsed());
                let refresh = tokio::select! { biased;
                    _ = access.stop.cancelled() => break,
                    _ = crate::sleep(remaining) => false,
                    value = changed.changed() => { if value.is_err() { break; } true },
                };
                let update = if refresh {
                    let state = access.item_body_state(key.clone()).await?;
                    if state == last { continue; }
                    let snapshot = access.item_body_get(key.clone()).await?;
                    if snapshot.state == last { continue; }
                    last = snapshot.state.clone();
                    Some(snapshot)
                } else {
                    None
                };
                // Unrelated writes never reset the heartbeat deadline.
                emitted = web_time::Instant::now();
                yield update;
            }
        })
    }
}

macro_rules! method {
    ($name:ident, $request:ty, $response:ty, $rpc:ident, $encode:ident) => {
        impl Owner {
            pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
                self.item_access().$name(request).await
            }
        }
        impl Client {
            pub async fn $name(&self, request: $request) -> Result<$response, ConnectError> {
                self.run(async {
                    match &self.backend {
                        Backend::Direct(owner) => owner.$name(request).await,
                        Backend::Rpc(rpc) => {
                            let service = pb::ItemServiceClient::new(
                                rpc.transport.clone(),
                                rpc.config()
                                    .clone()
                                    .with_default_max_message_size(item_body_message_limit(
                                        rpc.config().codec_format(),
                                    ))
                                    .with_default_element_memory_limit(
                                        MAX_ITEM_BODY_PROTO_MESSAGE * 2,
                                    ),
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
        }
    };
}
method!(
    item_body_state,
    ItemBodyKey,
    ItemBodyState,
    body_state_with_options,
    body_key
);
method!(
    item_body_states,
    ReadItemBodyStates,
    ItemBodyStates,
    body_states_with_options,
    body_states
);
method!(
    item_body_changes,
    PageItemBodyChanges,
    ItemBodyChanges,
    body_changes_with_options,
    body_changes
);
method!(
    item_body_mutate,
    MutateItemBody,
    ItemBodyMutationResult,
    body_mutate_with_options,
    body_mutate
);
method!(
    item_body_get,
    ItemBodyKey,
    ItemBodySnapshot,
    body_get_with_options,
    body_key
);
method!(
    item_body_edit,
    EditItemBody,
    ItemBodyMutationResult,
    body_edit_with_options,
    body_edit
);
method!(
    item_body_select,
    SelectItemBody,
    ItemBodyState,
    body_select_with_options,
    body_select
);
method!(
    item_body_import_many,
    ImportItemBody,
    ItemBodyImportResult,
    body_import_many_with_options,
    body_import
);
method!(
    item_body_page,
    PageItemBody,
    ItemBodyRawPage,
    body_page_with_options,
    body_page
);
method!(
    item_body_selected,
    ListItemBodies,
    ItemBodyList,
    body_selected_with_options,
    body_list
);
method!(
    item_body_rebuild,
    ItemBodyKey,
    ItemBodySnapshot,
    body_rebuild_with_options,
    body_key
);

impl Owner {
    pub fn item_body_watch(
        &self,
        key: ItemBodyKey,
    ) -> BoxStream<'static, Result<ItemBodySnapshot, ConnectError>> {
        full_snapshots(self.item_access().item_body_updates(key))
    }

    /// Page through alive items with replicated bodies (`body_ref IS NOT NULL`),
    /// selecting unselected eligible items and optionally unselecting deleted ones.
    pub async fn select_missing_item_bodies(
        &self,
        space: ItemSpaceKey,
        policy: BodySelectionPolicy,
    ) -> Result<BodySelectionReport, ConnectError> {
        self.ensure_open()?;
        self.item_access()
            .select_missing_item_bodies(space, policy)
            .await
    }

    /// Consistent graph + body sync readiness snapshot tracking graph head,
    /// body applied-version digest, and pending/unselected/deleted counts distinctly.
    pub async fn item_body_sync_readiness(
        &self,
        space: ItemSpaceKey,
        semantic_types: Option<Vec<String>>,
    ) -> Result<ItemBodySyncReadiness, ConnectError> {
        self.ensure_open()?;
        self.item_access()
            .item_body_sync_readiness(space, semantic_types)
            .await
    }
}
fn full_snapshots(
    mut updates: BoxStream<'static, Result<Option<ItemBodySnapshot>, ConnectError>>,
) -> BoxStream<'static, Result<ItemBodySnapshot, ConnectError>> {
    Box::pin(async_stream::try_stream! {
        // Only consumers requesting full snapshots retain a local body for heartbeats.
        let mut current = None;
        while let Some(update) = updates.next().await {
            if let Some(snapshot) = update? { current = Some(snapshot); }
            yield current.clone().ok_or_else(|| ConnectError::invalid_argument("missing initial body snapshot"))?;
        }
    })
}

impl Client {
    pub fn item_body_watch(
        &self,
        key: ItemBodyKey,
    ) -> BoxStream<'static, Result<ItemBodySnapshot, ConnectError>> {
        full_snapshots(self.item_body_updates(key))
    }

    /// Only the initial update and changed revisions carry a body. The empty
    /// wire frame represents a heartbeat after the first complete snapshot.
    pub fn item_body_updates(
        &self,
        key: ItemBodyKey,
    ) -> BoxStream<'static, Result<Option<ItemBodySnapshot>, ConnectError>> {
        let client = self.clone();
        self.shared_watch(async move {
            match &client.backend {
                Backend::Direct(owner) => Ok(owner.item_access().item_body_updates(key)),
                Backend::Rpc(rpc) => {
                    let service = pb::ItemServiceClient::new(
                        rpc.transport.clone(),
                        rpc.config()
                            .clone()
                            .with_default_max_message_size(item_body_message_limit(
                                rpc.config().codec_format(),
                            ))
                            .with_default_element_memory_limit(MAX_ITEM_BODY_PROTO_MESSAGE * 2),
                    );
                    let mut response = service.body_watch(wire::body_key(key)?).await?;
                    Ok(Box::pin(async_stream::try_stream! {
                        let mut initialized = false;
                        while let Some(value) = response.message().await? {
                            let frame = value.to_owned_message();
                            if initialized && frame == pb::BodySnapshot::default() {
                                yield None;
                            } else {
                                yield Some(ItemBodySnapshot::try_from(frame)?);
                                initialized = true;
                            }
                        }
                    })
                        as BoxStream<
                            'static,
                            Result<Option<ItemBodySnapshot>, ConnectError>,
                        >)
                }
            }
        })
    }
}
