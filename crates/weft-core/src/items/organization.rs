//! Bounded organization ingress and journal queries share the Owner storage actor.
use super::*;

#[derive(Clone, Debug)]
pub struct GetItemManifest {
    pub space: ItemSpaceKey,
    pub batch_id: String,
}

#[derive(Clone, Debug)]
pub struct GetItemFragment {
    pub space: ItemSpaceKey,
    pub batch_id: String,
    pub doc_id: String,
    pub offset: u32,
}

#[derive(Clone, Debug)]
pub struct ReceiveItemManifest {
    pub space: ItemSpaceKey,
    pub manifest: ItemManifest,
}

#[derive(Clone, Debug)]
pub struct ReceiveItemFragment {
    pub space: ItemSpaceKey,
    pub chunk: ItemFragmentChunk,
}

#[derive(Clone, Debug)]
pub struct PendingItems {
    pub space: ItemSpaceKey,
    pub after: String,
    pub limit: u32,
}

#[derive(Clone, Debug)]
pub struct RecoverItems {
    pub space: ItemSpaceKey,
    pub limit: u32,
}

impl ItemAccess {
    pub(crate) async fn item_manifest(
        &self,
        request: GetItemManifest,
    ) -> Result<Option<ItemManifest>, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_manifest(&request.space, &request.batch_id)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_fragment(
        &self,
        request: GetItemFragment,
    ) -> Result<Option<ItemFragmentChunk>, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_fragment(
                        &request.space,
                        &request.batch_id,
                        &request.doc_id,
                        request.offset,
                    )
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_receive_manifest(
        &self,
        request: ReceiveItemManifest,
    ) -> Result<ItemImportResult, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                store
                    .item_receive_manifest(&request.space, &request.manifest)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_receive_fragment(
        &self,
        request: ReceiveItemFragment,
    ) -> Result<ItemFragmentReceipt, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                store
                    .item_receive_fragment(&request.space, &request.chunk)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_pending(
        &self,
        request: PendingItems,
    ) -> Result<ItemPendingPage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_pending(&request.space, &request.after, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_recover(
        &self,
        request: RecoverItems,
    ) -> Result<ItemSpaceState, ConnectError> {
        self.submit(true, move |store| {
            Box::pin(async move {
                store
                    .item_recover(&request.space, request.limit)
                    .await
                    .map_err(error)
            })
        })
        .await
    }

    pub(crate) async fn item_changes(
        &self,
        request: PageItems,
    ) -> Result<ItemChangePage, ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move {
                store
                    .item_changes(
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
}

macro_rules! organization_method {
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
                        Backend::Rpc(rpc) => pb::ItemServiceClient::new(
                            rpc.transport.clone(),
                            rpc.config()
                                .clone()
                                .with_default_max_message_size(MAX_ITEM_MESSAGE)
                                .with_default_element_memory_limit(MAX_ITEM_MESSAGE * 2),
                        )
                        .$rpc(
                            wire::$encode(request)?,
                            connectrpc::client::CallOptions::default()
                                .with_timeout(Duration::from_secs(30)),
                        )
                        .await?
                        .into_owned()
                        .try_into(),
                    }
                })
                .await
            }
        }
    };
}

organization_method!(
    item_manifest,
    GetItemManifest,
    Option<ItemManifest>,
    manifest_with_options,
    manifest_request
);
organization_method!(
    item_fragment,
    GetItemFragment,
    Option<ItemFragmentChunk>,
    fragment_with_options,
    fragment_request
);
organization_method!(
    item_receive_manifest,
    ReceiveItemManifest,
    ItemImportResult,
    receive_manifest_with_options,
    receive_manifest
);
organization_method!(
    item_receive_fragment,
    ReceiveItemFragment,
    ItemFragmentReceipt,
    receive_fragment_with_options,
    receive_fragment
);
organization_method!(
    item_pending,
    PendingItems,
    ItemPendingPage,
    pending_with_options,
    pending_request
);
organization_method!(
    item_recover,
    RecoverItems,
    ItemSpaceState,
    recover_with_options,
    recover_request
);
organization_method!(
    item_changes,
    PageItems,
    ItemChangePage,
    changes_with_options,
    page
);
