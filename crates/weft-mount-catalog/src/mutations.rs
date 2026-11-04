use crate::{
    CatalogError, CatalogResult, CatalogStore, EntryKind, MutationReceipt, OccurrenceId,
    RenameEntry, UnlinkEntry,
    catalog::{hide, put},
    entities::{entry, mount},
    graph, name_bindings, names,
    publication::{checked, target},
    sql, staging,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction,
    sea_query::{Expr, ExprTrait},
};
use weft_storage::{
    Store,
    items::{ItemMutation, ItemOrderTarget, ItemRef},
};

async fn current(
    tx: &DatabaseTransaction,
    mount: &mount::Model,
    value: &entry::Model,
) -> CatalogResult<graph::GraphEntry> {
    crate::generation::writable(value)?;
    if value.live_name.is_none() {
        return Err(CatalogError::NotFound);
    }
    let chain = graph::ancestors(tx, &mount.mount_id, OccurrenceId(value.parent as u64)).await?;
    if staging::subtree_barrier(tx, &mount.mount_id, &chain).await? {
        return Err(CatalogError::Conflict);
    }
    let parent = sql::entry(tx, &mount.mount_id, OccurrenceId(value.parent as u64)).await?;
    let edge = value.entry_id.as_deref().ok_or(CatalogError::Invalid)?;
    let actual = graph::edge(tx, &sql::space(mount), &parent.canonical_item_id, edge)
        .await?
        .ok_or(CatalogError::Conflict)?;
    let applied = sql::snapshot(value)?;
    if actual.item_id != applied.canonical_item_id || actual.file != applied.file {
        return Err(CatalogError::Conflict);
    }
    // A new collision may change the desired display name while the old name
    // remains applied. Check identity and raw graph name through the desired DTO.
    if graph::desired(tx, mount, &parent, &actual).await?.name != applied.name {
        return Err(CatalogError::Conflict);
    }
    Ok(actual)
}

impl CatalogStore {
    /// Ordinary application rename, including temp-file replacement. Mutates
    /// only the source edge and (when supplied) the overwritten destination edge.
    pub async fn rename(
        &self,
        store: &Store,
        request: &RenameEntry,
    ) -> CatalogResult<MutationReceipt> {
        sql::uuid(&request.operation_id)?;
        sql::uuid(&request.mount_id)?;
        let name = names::normalize_name(&request.name)?;
        let payload = sql::encode(&("rename", request))?;
        let scope = sql::encode(&("mount", &request.mount_id))?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(saved) = sql::saved(&tx, &scope, &request.operation_id, &payload).await? {
                return Ok(saved);
            }
            let mount = sql::mount(&tx, &request.mount_id).await?;
            staging::guard_entry(&tx, &request.mount_id, request.source.occurrence_id).await?;
            if let Some(replace) = request.replace {
                staging::guard_entry(&tx, &request.mount_id, replace.occurrence_id).await?;
            }
            if staging::blocks(
                &tx,
                &request.mount_id,
                request.destination_parent,
                &name,
                "",
            )
            .await?
            {
                return Err(CatalogError::Conflict);
            }
            let old = checked(&tx, &request.mount_id, request.source).await?;
            let actual = current(&tx, &mount, &old).await?;
            let chain =
                graph::ancestors(&tx, &request.mount_id, request.destination_parent).await?;
            let parent = chain.first().ok_or(CatalogError::Schema)?;
            crate::generation::writable(parent)?;
            if staging::subtree_barrier(&tx, &request.mount_id, &chain).await? {
                return Err(CatalogError::Conflict);
            }
            if old.kind == "directory"
                && chain
                    .iter()
                    .any(|row| row.canonical_item_id == old.canonical_item_id)
            {
                return Err(CatalogError::Conflict);
            }
            let overwritten = target(
                &tx,
                &request.mount_id,
                request.destination_parent,
                &name,
                Some(request.source.occurrence_id),
                request.replace,
            )
            .await?;
            let other = if let Some(row) = &overwritten {
                Some(current(&tx, &mount, row).await?)
            } else {
                None
            };
            let same_file = other
                .as_ref()
                .is_some_and(|other| !actual.directory && other.item_id == actual.item_id);
            if same_file
                && overwritten
                    .as_ref()
                    .is_some_and(|target| target.native_incarnation != old.native_incarnation)
            {
                // Same logical inode is not a physical hardlink no-op across
                // an in-progress remote content cutover.
                return Err(CatalogError::Conflict);
            }
            let unchanged = old.parent as u64 == request.destination_parent.0 && old.name == name;
            let raw_name = if unchanged {
                actual.name.clone()
            } else if let Some(other) = &other {
                other.name.clone()
            } else {
                let (base, suffix) = names::lookup(&name)?;
                if suffix.is_some() {
                    return Err(CatalogError::Invalid);
                }
                base
            };
            // Exact replacement resolves the selected displayed path, not every
            // sibling with the same raw NFC graph name. Absence still rejects
            // an unvisited raw-name occupant instead of authorizing an overwrite.
            let mut occupied = graph::edges(&sql::space(&mount), &parent.canonical_item_id)?;
            occupied
                .expr(Expr::val(1))
                .and_where(sql::col("e", "name").eq(&raw_name))
                .and_where(sql::col("e", "edge_id").ne(sql::uuid_bytes(&actual.edge_id)?));
            if let Some(other) = &other {
                occupied.and_where(sql::col("e", "edge_id").ne(sql::uuid_bytes(&other.edge_id)?));
            }
            occupied.limit(1);
            if !unchanged && !same_file {
                if let Some(other) = &other {
                    for candidate in graph::lookup(&tx, &mount, parent, &name).await? {
                        if candidate.edge_id != actual.edge_id
                            && candidate.edge_id != other.edge_id
                            && graph::display_name(&tx, &mount, &candidate).await? == name
                        {
                            return Err(CatalogError::Conflict);
                        }
                    }
                } else if tx.query_one(&occupied).await?.is_some() {
                    return Err(CatalogError::Conflict);
                }
            }
            if let Some(other) = &other {
                if actual.directory != other.directory {
                    return Err(CatalogError::Conflict);
                }
                if other.directory && !graph::empty(&tx, &mount, &other.item_id).await? {
                    return Err(CatalogError::NotEmpty);
                }
            }
            // POSIX rename between two links to the same canonical file is a no-op.
            let mut mutations = Vec::new();
            if !same_file && !unchanged {
                if let Some(other) = &other {
                    mutations.push(ItemMutation::Unlink {
                        edge_id: other.edge_id.clone(),
                    });
                }
                mutations.push(ItemMutation::SetEdgeName {
                    edge_id: actual.edge_id.clone(),
                    name: raw_name,
                });
                if actual.parent_id != parent.canonical_item_id {
                    mutations.push(ItemMutation::MoveEdge {
                        edge_id: actual.edge_id.clone(),
                        parent: ItemRef::Id(parent.canonical_item_id.clone()),
                        order: ItemOrderTarget::End,
                    });
                }
            } else {
                // `weft-storage` records a durable idempotent no-op command without advancing its journal.
                mutations.push(ItemMutation::SetEdgeName {
                    edge_id: actual.edge_id.clone(),
                    name: actual.name.clone(),
                });
            }
            let result = store
                .item_mutate_in_transaction(
                    &tx,
                    &sql::space(&mount),
                    &request.operation_id,
                    None,
                    &mutations,
                )
                .await?;
            let entry = if same_file || unchanged {
                sql::snapshot(&old)?
            } else {
                if let Some(other) = &overwritten {
                    hide(
                        &tx,
                        &request.mount_id,
                        OccurrenceId(other.occurrence_id as u64),
                    )
                    .await?;
                }
                let graph = graph::edge(
                    &tx,
                    &sql::space(&mount),
                    &parent.canonical_item_id,
                    &actual.edge_id,
                )
                .await?
                .ok_or(CatalogError::Conflict)?;
                name_bindings::clear(&tx, &request.mount_id, &actual.edge_id).await?;
                if let Some(other) = &other {
                    name_bindings::clear(&tx, &request.mount_id, &other.edge_id).await?;
                }
                let mut desired = graph::desired(&tx, &mount, parent, &graph).await?;
                // An actual ordinary rename moves the existing physical item.
                // `weft-mount-publisher` must use Reproject for a later changed cycle classification
                // or symlink target; this callback cannot create a new item type.
                let applied = sql::snapshot(&old)?;
                desired.kind = applied.kind;
                desired.link_target = applied.link_target;
                if desired.name != name {
                    if overwritten.is_none()
                        || name_bindings::reserved(&tx, &mount, &graph, &name).await?
                    {
                        return Err(CatalogError::Conflict);
                    }
                    name_bindings::bind(&tx, &request.mount_id, &graph, &name).await?;
                    desired.name = name.clone();
                }
                put(
                    &tx,
                    &request.mount_id,
                    Some(request.source.occurrence_id),
                    &desired,
                    true,
                )
                .await?
            };
            let receipt = MutationReceipt {
                operation_id: request.operation_id.clone(),
                entry,
                graph_receipt: result.receipt,
            };
            if !same_file && !unchanged {
                crate::native::namespace_changed(
                    &tx,
                    &request.mount_id,
                    &receipt.entry,
                    &[OccurrenceId(old.parent as u64), request.destination_parent],
                )
                .await?;
                if let Some(other) = &overwritten {
                    crate::native::namespace_changed(
                        &tx,
                        &request.mount_id,
                        &sql::snapshot(other)?,
                        &[],
                    )
                    .await?;
                }
            }
            sql::save(&tx, &scope, &request.operation_id, payload, &receipt).await?;
            Ok(receipt)
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Unlink only this graph edge. Cycle links never remove their ancestor.
    /// CAS retention, open pins and `weft-writeback` dirty sessions are intentionally untouched.
    pub async fn unlink(
        &self,
        store: &Store,
        request: &UnlinkEntry,
    ) -> CatalogResult<MutationReceipt> {
        sql::uuid(&request.operation_id)?;
        sql::uuid(&request.mount_id)?;
        let scope = sql::encode(&("mount", &request.mount_id))?;
        let payload = sql::encode(&("unlink", request))?;
        let tx = self.begin().await?;
        let result = async {
            if let Some(saved) = sql::saved(&tx, &scope, &request.operation_id, &payload).await? {
                return Ok(saved);
            }
            let mount = sql::mount(&tx, &request.mount_id).await?;
            staging::guard_entry(&tx, &request.mount_id, request.expected.occurrence_id).await?;
            let old = checked(&tx, &request.mount_id, request.expected).await?;
            graph::ancestors(&tx, &request.mount_id, OccurrenceId(old.parent as u64)).await?;
            let actual = current(&tx, &mount, &old).await?;
            if sql::snapshot(&old)?.kind == EntryKind::Directory
                && !graph::empty(&tx, &mount, &actual.item_id).await?
            {
                return Err(CatalogError::NotEmpty);
            }
            let result = store
                .item_mutate_in_transaction(
                    &tx,
                    &sql::space(&mount),
                    &request.operation_id,
                    None,
                    &[ItemMutation::Unlink {
                        edge_id: actual.edge_id,
                    }],
                )
                .await?;
            hide(&tx, &request.mount_id, request.expected.occurrence_id).await?;
            let receipt = MutationReceipt {
                operation_id: request.operation_id.clone(),
                entry: sql::snapshot(
                    &sql::entry(&tx, &request.mount_id, request.expected.occurrence_id).await?,
                )?,
                graph_receipt: result.receipt,
            };
            crate::native::namespace_changed(
                &tx,
                &request.mount_id,
                &receipt.entry,
                &[OccurrenceId(old.parent as u64)],
            )
            .await?;
            sql::save(&tx, &scope, &request.operation_id, payload, &receipt).await?;
            Ok(receipt)
        }
        .await;
        sql::finish(tx, result).await
    }
}
