//! Node-local file selection and verified CAS facts, separate from Item CRDT metadata.
//!
//! Native hosts attach one `ItemFileRuntime` with their ManagedFiles instance. Shutdown must
//! cancel that runtime before closing ManagedFiles, and drain it before stopping the DB actor.

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use native::ItemFileRuntime;

use crate::{
    ConnectError,
    client::Client,
    file_reads::ReadTicket,
    items::{
        self, GetItem, Item, ItemAccess, ItemContentKind, ItemFile, ItemSpaceKey, LocalFileState,
        LocalFileStatus,
    },
    service::Owner,
};
use futures::stream::BoxStream;
use std::{sync::Arc, time::Duration};
use weft_storage::Store;

fn file_metadata(item: Item) -> Result<ItemFile, ConnectError> {
    if !item.summary.alive {
        return Err(ConnectError::not_found("file Item is deleted"));
    }
    if item.summary.kind != ItemContentKind::File {
        return Err(ConnectError::failed_precondition("Item is not a file"));
    }
    let file = item
        .summary
        .file
        .ok_or_else(|| ConnectError::data_loss("file Item has no metadata"))?;
    if file.size > crate::file_reads::MAX_FILE_SIZE
        || file.hash.len() != 64
        || !file
            .hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ConnectError::data_loss("invalid Item file metadata"));
    }
    Ok(file)
}

async fn snapshot(
    store: &Store,
    request: &GetItem,
) -> Result<(ItemFile, LocalFileState), ConnectError> {
    let item = store
        .item_get(&request.space, &request.item_id)
        .await
        .map_err(items::error)?
        .ok_or_else(|| ConnectError::not_found("file Item not found"))?;
    let file = file_metadata(item)?;
    let mut state = store
        .item_local_file(&request.space, &request.item_id)
        .await
        .map_err(items::error)?
        .unwrap_or_else(|| LocalFileState {
            item_id: request.item_id.clone(),
            hash: file.hash.clone(),
            source_pairing_id: None,
            selected: false,
            status: LocalFileStatus::Missing,
            verified_bytes: 0,
        });
    // Selection belongs to the Item. Availability belongs to exactly one content revision.
    if state.hash != file.hash
        || state.verified_bytes > file.size
        || (state.status == LocalFileStatus::Ready && state.verified_bytes != file.size)
    {
        state.hash = file.hash.clone();
        state.status = LocalFileStatus::Missing;
        state.verified_bytes = 0;
    }
    Ok((file, state))
}

impl ItemAccess {
    async fn file_snapshot(
        &self,
        request: GetItem,
    ) -> Result<(ItemFile, LocalFileState), ConnectError> {
        self.submit(false, move |store| {
            Box::pin(async move { snapshot(store, &request).await })
        })
        .await
    }
}

impl Owner {
    /// Metadata alone never asserts that this node has the corresponding bytes.
    pub async fn item_get_file_meta(&self, request: GetItem) -> Result<ItemFile, ConnectError> {
        file_metadata(self.item_get(request).await?)
    }

    /// Missing is synthesized without creating a local row or scheduling any transfer.
    pub async fn item_file_state(
        &self,
        space: ItemSpaceKey,
        item_id: String,
    ) -> Result<LocalFileState, ConnectError> {
        self.item_access()
            .file_snapshot(GetItem { space, item_id })
            .await
            .map(|(_, state)| state)
    }

    /// Return whether `space` currently has at least one live authorized Ready `File` Item
    /// binding for `hash` (including live source-lineage verification for derived media outputs).
    pub async fn item_has_ready_file_hash(
        &self,
        space: ItemSpaceKey,
        hash: String,
    ) -> Result<bool, ConnectError> {
        Ok(self.authorize_ready_file_hash(space, hash).await?.is_some())
    }

    /// Resolve a live workspace-scoped authorization witness for `hash`, capturing the space's
    /// projection epoch and per-hash revocation epochs across the full verified lineage.
    pub async fn authorize_ready_file_hash(
        &self,
        space: ItemSpaceKey,
        hash: String,
    ) -> Result<Option<crate::items::FileHashAuthorization>, ConnectError> {
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ConnectError::invalid_argument(
                "hash must be 64 lowercase hexadecimal characters",
            ));
        }
        self.item_access()
            .submit(false, move |store| {
                Box::pin(async move {
                    store
                        .authorize_ready_file_hash(&space, &hash)
                        .await
                        .map_err(items::error)
                })
            })
            .await
    }

    /// Only a version binding for a scoped peer read, never authority to read local CAS.
    pub async fn missing_file_binding(
        &self,
        space: ItemSpaceKey,
        hash: String,
    ) -> Result<Option<(u64, crate::items::FileHashAuthorization)>, ConnectError> {
        self.item_access()
            .submit(false, move |store| {
                Box::pin(async move {
                    store
                        .missing_file_binding(&space, &hash)
                        .await
                        .map_err(items::error)
                })
            })
            .await
    }

    /// Revalidate a previously issued `FileHashAuthorization` against live storage state,
    /// failing closed if the space epoch changed, any lineage hash experienced a revocation
    /// epoch bump, or the hash is no longer live-authorized in `space`.
    pub async fn verify_file_hash_authorization(
        &self,
        space: ItemSpaceKey,
        hash: String,
        expected: crate::items::FileHashAuthorization,
    ) -> Result<bool, ConnectError> {
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(ConnectError::invalid_argument(
                "hash must be 64 lowercase hexadecimal characters",
            ));
        }
        self.item_access()
            .submit(false, move |store| {
                Box::pin(async move {
                    store
                        .verify_file_hash_authorization(&space, &hash, &expected)
                        .await
                        .map_err(items::error)
                })
            })
            .await
    }

    /// The stream holds actor access only; dropping the last Owner still stops its runtime.
    pub fn item_watch_file(
        self: &Arc<Self>,
        space: ItemSpaceKey,
        item_id: String,
    ) -> BoxStream<'static, Result<LocalFileState, ConnectError>> {
        let access = self.item_access();
        let mut changed = access.changed.clone();
        let guard = self.stats.watch();
        Box::pin(async_stream::try_stream! {
            let _guard = guard;
            let request = GetItem { space, item_id };
            let (_, mut last) = access.file_snapshot(request.clone()).await?;
            yield last.clone();
            loop {
                let refresh = tokio::select! { biased;
                    _ = access.stop.cancelled() => break,
                    value = changed.changed() => { if value.is_err() { break; } true },
                    _ = crate::sleep(Duration::from_secs(2)) => false,
                };
                if refresh { last = access.file_snapshot(request.clone()).await?.1; }
                yield last.clone();
            }
        })
    }
}

impl Client {
    /// Works over the same direct/IPC/HTTP Item transport as every other typed query.
    pub async fn item_get_file_meta(&self, request: GetItem) -> Result<ItemFile, ConnectError> {
        file_metadata(self.item_get(request).await?)
    }

    /// Obtain a bounded remote read capability; no local CAS fact or selection is changed.
    pub async fn item_open_read(
        &self,
        request: GetItem,
        ttl_seconds: u32,
    ) -> Result<ReadTicket, ConnectError> {
        self.run(async {
            let file = self.item_get_file_meta(request).await?;
            let ticket = self.file_open_read(&file.hash, ttl_seconds).await?;
            if ticket.size != file.size {
                return Err(ConnectError::data_loss(
                    "read ticket size differs from Item metadata",
                ));
            }
            Ok(ticket)
        })
        .await
    }
}

#[cfg(target_arch = "wasm32")]
impl Owner {
    pub async fn item_mark_local_ready(
        &self,
        _space: ItemSpaceKey,
        _item_id: String,
    ) -> Result<LocalFileState, ConnectError> {
        Err(ConnectError::unimplemented(
            "local Item CAS is not implemented on WASM",
        ))
    }

    pub async fn item_select_file(
        &self,
        _space: ItemSpaceKey,
        _item_id: String,
        _source_pairing_id: Option<String>,
        _selected: bool,
    ) -> Result<LocalFileState, ConnectError> {
        Err(ConnectError::unimplemented(
            "local Item CAS is not implemented on WASM",
        ))
    }
}
