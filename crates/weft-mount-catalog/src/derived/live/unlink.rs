//! A native unlink acknowledges the authoritative command before its Item
//! changes are compiled locally. The durable receipt hides that exact member
//! from older views without modifying their retained file occurrences.
use super::{super::*, Snapshot};
use crate::{AttributeSnapshot, DerivedFileSelection, FileId, entities::receipt};
use serde::{Deserialize, Serialize};
use weft_storage::items::{ItemReadVersion, item_applied_command_read_version};

#[derive(Serialize, Deserialize)]
struct Removal {
    name: String,
    file_id: FileId,
    member: [u8; 32],
    item_command: String,
}

pub(super) struct AcknowledgedRemoval {
    removal: Removal,
    applied: Option<ItemReadVersion>,
}

impl AcknowledgedRemoval {
    pub(super) fn name(&self) -> &str {
        &self.removal.name
    }

    pub(super) fn matches(&self, row: &read::StoredRow) -> bool {
        let entry = &row.native.entry;
        self.removal.name == entry.name
            && self.removal.file_id.0 == entry.file_id as u64
            && self.removal.member == *blake3::hash(&row.product_key).as_bytes()
    }

    pub(super) fn pending_in(&self, generation: &derived::Model) -> bool {
        self.applied
            .as_ref()
            .is_none_or(|version| !input_contains(generation, version))
    }

    pub(super) fn hides(&self, generation: &derived::Model, row: &read::StoredRow) -> bool {
        self.pending_in(generation) && self.matches(row)
    }
}

fn scope(mount: &str, boundary: &str, parent: FileId) -> String {
    format!("live-unlink:{mount}:{boundary}:{}", parent.0)
}

fn boundary_removals(mount: &str, boundary: &str) -> sea_orm::Select<receipt::Entity> {
    let prefix = format!("live-unlink:{mount}:{boundary}");
    receipt::Entity::find()
        .filter(receipt::Column::Scope.gte(format!("{prefix}:")))
        .filter(receipt::Column::Scope.lt(format!("{prefix};")))
}

pub(super) async fn has_removals(
    tx: &DatabaseTransaction,
    mount: &str,
    boundary: &str,
) -> CatalogResult<bool> {
    Ok(boundary_removals(mount, boundary)
        .select_only()
        .column(receipt::Column::OperationId)
        .into_tuple::<String>()
        .one(tx)
        .await?
        .is_some())
}

fn input_contains(generation: &derived::Model, version: &ItemReadVersion) -> bool {
    generation.input_epoch == version.epoch && generation.input_head as u64 >= version.change_head
}

impl CatalogStore {
    /// Keep an acknowledged unlink visible to lookup after a host restart.
    /// The selected occurrence is retained by the native reply while the
    /// authority is contacted, so its old generation can still supply identity.
    pub async fn record_live_unlink(
        &self,
        mount: &str,
        operation: &str,
        selection: &DerivedFileSelection,
        item_command: String,
    ) -> CatalogResult<()> {
        if self
            .derived_namespace
            .as_ref()
            .is_none_or(|namespace| !namespace.live_directories(&selection.binding.plan))
        {
            return Ok(());
        }
        let tx = self.begin().await?;
        let result = async {
            let selected = &selection.entry;
            let decoded = shared::decode_shared_occurrence(selected.occurrence_id);
            let physical_inode = match decoded {
                Some((_, physical)) => physical,
                None => sql::number(selected.occurrence_id.0)?,
            };
            let row = vfs_entry::Entity::find_by_id((mount.to_owned(), physical_inode))
                .one(&tx)
                .await?
                .ok_or(CatalogError::Conflict)?;
            let generation = load(&tx, mount, &selection.binding.generation_id).await?;
            let belongs = match decoded {
                Some((ordinal, _)) => {
                    generation.gen_ordinal == ordinal
                        && row.generation_sequence < generation.gen_seq
                        && shared::is_reachable_in(
                            &tx,
                            mount,
                            generation.gen_seq,
                            generation.root_inode,
                            row.generation_sequence,
                            row.parent_inode,
                        )
                        .await?
                }
                None => row.generation_sequence == generation.gen_seq,
            };
            if !belongs
                || row.file_id != sql::number(selected.file_id.0)?
                || row.native_incarnation != sql::number(selected.native_incarnation)?
                || row.name != selected.name
                || row.product_key != selection.member_key
            {
                return Err(CatalogError::Conflict);
            }
            let at_root = row.generation_sequence == generation.gen_seq
                && row.parent_inode == generation.root_inode;
            let parent = if at_root {
                let encoded = generation
                    .public_snapshot
                    .as_ref()
                    .ok_or(CatalogError::Schema)?;
                sql::decode::<AttributeSnapshot>(encoded)?.entry.file_id
            } else {
                FileId(u64::try_from(row.parent_file_id).map_err(|_| CatalogError::Schema)?)
            };
            let scope = scope(mount, &generation.boundary_id, parent);
            let removal = Removal {
                name: row.name,
                file_id: selected.file_id,
                member: *blake3::hash(&row.product_key).as_bytes(),
                item_command,
            };
            let payload = sql::encode(&removal)?;
            if sql::saved::<Removal>(&tx, &scope, operation, &payload)
                .await?
                .is_none()
            {
                sql::save(&tx, &scope, operation, payload, &removal).await?;
            }
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }

    /// Run after the native publisher has drained the old directory heads.
    /// The library's deletion receipt stays with the authority.
    pub async fn retire_live_unlinks(&self, mount: &str, boundary: &str) -> CatalogResult<()> {
        let tx = self.begin().await?;
        let result = async {
            let receipts = boundary_removals(mount, boundary).all(&tx).await?;
            if receipts.is_empty() {
                return Ok(());
            }
            let current = derived::Entity::find()
                .filter(derived::Column::MountId.eq(mount))
                .filter(derived::Column::BoundaryId.eq(boundary))
                .filter(derived::Column::Phase.eq("current"))
                .one(&tx)
                .await?
                .ok_or(CatalogError::Conflict)?;
            let space = ItemSpaceKey {
                app_id: current.app_id.clone(),
                workspace_id: current.workspace_id.clone(),
            };
            for row in receipts {
                let removal: Removal = sql::decode(&row.result)?;
                let applied =
                    item_applied_command_read_version(&tx, &space, &removal.item_command).await?;
                if applied.is_some_and(|version| input_contains(&current, &version)) {
                    receipt::Entity::delete_by_id((row.scope, row.operation_id))
                        .exec(&tx)
                        .await?;
                }
            }
            Ok(())
        }
        .await;
        sql::finish(tx, result).await
    }
}

impl Snapshot {
    pub(super) async fn acknowledged_removals(
        &self,
        tx: &DatabaseTransaction,
        parent: FileId,
        name: Option<&str>,
    ) -> CatalogResult<Vec<AcknowledgedRemoval>> {
        let generation = &self.generation;
        let scope = scope(&generation.mount_id, &generation.boundary_id, parent);
        let rows = receipt::Entity::find()
            .filter(receipt::Column::Scope.eq(&scope))
            .select_only()
            .column(receipt::Column::Result)
            .into_tuple::<String>()
            .all(tx)
            .await?;
        let space = ItemSpaceKey {
            app_id: generation.app_id.clone(),
            workspace_id: generation.workspace_id.clone(),
        };
        let mut active = Vec::new();
        for row in rows {
            let removal: Removal = sql::decode(&row)?;
            if name.is_none_or(|name| removal.name == name) {
                let applied =
                    item_applied_command_read_version(tx, &space, &removal.item_command).await?;
                active.push(AcknowledgedRemoval { removal, applied });
            }
        }
        Ok(active)
    }
}
