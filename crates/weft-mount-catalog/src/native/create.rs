use super::*;
use crate::{CreateEntry, MutationReceipt, catalog::put, graph, name_bindings, names, staging};
use sea_orm::{
    ConnectionTrait,
    sea_query::{Expr, ExprTrait},
};
use std::collections::BTreeMap;
use weft_storage::{
    Store,
    items::{
        DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemMutation, ItemOrderTarget,
        ItemRef, LocalFileFact, LocalFileStatus,
    },
};

impl CatalogStore {
    /// The host durably prepares an empty CAS object before entering this
    /// transaction. Graph, Ready, local identity, metadata and receipt commit
    /// together. No file/network/mount I/O is performed by this method.
    pub async fn create(
        &self,
        store: &Store,
        request: &CreateEntry,
    ) -> CatalogResult<MutationReceipt> {
        sql::uuid(&request.operation_id)?;
        sql::uuid(&request.mount_id)?;
        let name = names::normalize_name(&request.name)?;
        let (kind, type_id) = match (request.kind, &request.file) {
            (EntryKind::File, Some(file)) if file.size == 0 => {
                sql::file(file)?;
                (ItemContentKind::File, "weft:file")
            }
            (EntryKind::Directory, None) => (ItemContentKind::Metadata, DIRECTORY_TYPE),
            (EntryKind::CycleLink | EntryKind::GenerationLink, _) => {
                return Err(CatalogError::Unsupported);
            }
            _ => return Err(CatalogError::Invalid),
        };
        let payload = sql::encode(&("create", request))?;
        let scope = sql::encode(&("mount", &request.mount_id))?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(saved) = sql::saved(&tx, &scope, &request.operation_id, &payload).await? {
                return Ok(saved);
            }
            let mount = sql::mount(&tx, &request.mount_id).await?;
            let owner = config(&tx, &request.mount_id).await?;
            validate_update(&owner, &request.attributes)?;
            let chain = graph::ancestors(&tx, &request.mount_id, request.parent).await?;
            let parent = chain.first().ok_or(CatalogError::Schema)?;
            crate::generation::writable(parent)?;
            if staging::subtree_barrier(&tx, &request.mount_id, &chain).await?
                || staging::blocks(&tx, &request.mount_id, request.parent, &name, "").await?
            {
                return Err(CatalogError::Conflict);
            }
            if sql::named(&tx, &request.mount_id, request.parent, &name)
                .await?
                .is_some()
            {
                return Err(CatalogError::AlreadyExists);
            }
            // Check unseen `weft-storage` occupants too; absence from the lazy catalog is
            // not permission to create over an existing canonical graph name.
            let mut occupied = graph::edges(&sql::space(&mount), &parent.canonical_item_id)?;
            occupied
                .expr(Expr::val(1))
                .and_where(sql::col("e", "name").eq(&name))
                .limit(1);
            if tx.query_one(&occupied).await?.is_some() {
                return Err(CatalogError::AlreadyExists);
            }
            let candidates = match graph::lookup(&tx, &mount, parent, &name).await {
                Ok(candidates) => candidates,
                // An ordinary filesystem name can contain a literal unpaired
                // tilde. The existing explicit name binding below preserves it.
                Err(CatalogError::NotFound) => Vec::new(),
                Err(error) => return Err(error),
            };
            for candidate in candidates {
                if graph::display_name(&tx, &mount, &candidate).await? == name {
                    return Err(CatalogError::AlreadyExists);
                }
            }
            let made = store
                .item_mutate_in_transaction(
                    &tx,
                    &sql::space(&mount),
                    &request.operation_id,
                    None,
                    &[
                        ItemMutation::Create {
                            types: vec![type_id.into()],
                            temp_id: "created".into(),
                            kind,
                            title: name.clone(),
                            properties: BTreeMap::new(),
                            file: request.file.clone(),
                        },
                        ItemMutation::Link {
                            relation: DIRECTORY_RELATION.into(),
                            types: vec![],
                            temp_id: "entry".into(),
                            parent: ItemRef::Id(parent.canonical_item_id.clone()),
                            child: ItemRef::Temp("created".into()),
                            name: name.clone(),
                            properties: BTreeMap::new(),
                            order: ItemOrderTarget::End,
                        },
                    ],
                )
                .await?;
            let item_id = made
                .created_items
                .get("created")
                .ok_or(CatalogError::Schema)?;
            let edge_id = made
                .created_edges
                .get("entry")
                .ok_or(CatalogError::Schema)?;
            if let Some(file) = &request.file {
                let (ready, _) = store
                    .item_record_file_fact_in_transaction(
                        &tx,
                        &sql::space(&mount),
                        item_id,
                        &LocalFileFact {
                            hash: file.hash.clone(),
                            size: file.size,
                            status: LocalFileStatus::Ready,
                            verified_bytes: file.size,
                        },
                        true,
                    )
                    .await?;
                if !ready.is_some_and(|fact| {
                    fact.status == LocalFileStatus::Ready
                        && fact.hash == file.hash
                        && fact.verified_bytes == file.size
                }) {
                    return Err(CatalogError::Conflict);
                }
            }
            let edge = graph::edge(&tx, &sql::space(&mount), &parent.canonical_item_id, edge_id)
                .await?
                .ok_or(CatalogError::Conflict)?;
            // Reuse the selected-path binding used by ordinary replacement.
            // This preserves exact NFC/tilde names without a second encoder.
            name_bindings::bind(&tx, &request.mount_id, &edge, &name).await?;
            let desired = graph::desired(&tx, &mount, parent, &edge).await?;
            if desired.name != name || desired.canonical_item_id != *item_id {
                return Err(CatalogError::Conflict);
            }
            let value = put(&tx, &request.mount_id, None, &desired, true).await?;
            let at = now_ns()?;
            let mut row = initial(&owner, &value, at);
            apply_update(&mut row, &request.attributes, at);
            save(&tx, row).await?;
            namespace_changed(&tx, &request.mount_id, &value, &[request.parent]).await?;
            let receipt = MutationReceipt {
                operation_id: request.operation_id.clone(),
                entry: value,
                graph_receipt: made.receipt,
            };
            sql::save(&tx, &scope, &request.operation_id, payload, &receipt).await?;
            Ok(receipt)
        }
        .await;
        sql::finish(tx, result).await
    }
}
