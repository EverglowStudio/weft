//! Indexed Item and local facts across every app/workspace, including tombstones.
use super::{
    crdt,
    entities::{item, local_file},
    queries, *,
};
use crate::Store;
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};

#[derive(Clone, Debug, PartialEq)]
pub struct ItemHashReference {
    pub space: ItemSpaceKey,
    pub item: Item,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LocalHashReference {
    pub space: ItemSpaceKey,
    pub local: LocalFileState,
    /// The current Item may have changed hash, become a tombstone, or be absent.
    /// Such a retained local row must not disappear from the obligation result.
    pub current: Option<Item>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ItemFileObligations {
    pub hash: String,
    pub items: Vec<ItemHashReference>,
    pub local: Vec<LocalHashReference>,
}

impl Store {
    /// Read one current space on the caller's lifecycle-fenced transaction.
    /// Does not recover, create a space, begin a transaction, or call an Owner.
    pub async fn item_state_in_transaction(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
    ) -> ItemResult<ItemSpaceState> {
        crdt::validate_key(key)?;
        let row = super::entities::space::Entity::find_by_id((
            key.app_id.clone(),
            key.workspace_id.clone(),
        ))
        .one(tx)
        .await?
        .ok_or(ItemError::NotFound)?;
        super::persistence::state(&row)
    }

    /// Borrow a transaction whose outer caller already owns the lifecycle fence.
    /// No begin, lock, commit, local choice/fact mutation, or file I/O occurs here.
    /// Both independent indexes are read with limit+1; combined overflow is Capacity.
    /// No alive/selected/Ready/size filter and no namespace restriction can hide a row.
    /// This returns facts, not an exemption or permission to unlink.
    pub async fn item_file_obligations_in_transaction(
        tx: &DatabaseTransaction,
        hash: &str,
        limit: u32,
    ) -> ItemResult<ItemFileObligations> {
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !(1..=128).contains(&limit)
        {
            return Err(ItemError::InvalidPage);
        }
        let bound = u64::from(limit) + 1;
        let items = item::Entity::find()
            .filter(item::Column::FileHash.eq(hash))
            .order_by_asc(item::Column::AppId)
            .order_by_asc(item::Column::WorkspaceId)
            .order_by_asc(item::Column::ItemId)
            .limit(bound)
            .all(tx)
            .await?;
        let local = local_file::Entity::find()
            .filter(local_file::Column::Hash.eq(hash))
            .order_by_asc(local_file::Column::AppId)
            .order_by_asc(local_file::Column::WorkspaceId)
            .order_by_asc(local_file::Column::ItemId)
            .limit(bound)
            .all(tx)
            .await?;
        if items.len() + local.len() > limit as usize {
            return Err(ItemError::Capacity);
        }
        let mut result = ItemFileObligations {
            hash: hash.to_owned(),
            items: Vec::new(),
            local: Vec::new(),
        };
        for row in items {
            let space = checked_key(&row.app_id, &row.workspace_id, &row.item_id)?;
            let item = queries::item_value(row).map_err(|_| ItemError::Schema)?;
            result.items.push(ItemHashReference { space, item });
        }
        for row in local {
            let space = checked_key(&row.app_id, &row.workspace_id, &row.item_id)?;
            let current = item::Entity::find_by_id((
                row.app_id.clone(),
                row.workspace_id.clone(),
                row.item_id.clone(),
            ))
            .one(tx)
            .await?
            .map(queries::item_value)
            .transpose()
            .map_err(|_| ItemError::Schema)?;
            if row
                .source_pairing_id
                .as_ref()
                .is_some_and(|pairing| !crdt::valid_id(pairing))
            {
                return Err(ItemError::Schema);
            }
            let local = queries::local_state(row).map_err(|_| ItemError::Schema)?;
            if let Some(file) = current.as_ref().and_then(|item| item.summary.file.as_ref())
                && file.hash == local.hash
                && (local.verified_bytes > file.size
                    || (local.status == LocalFileStatus::Ready
                        && local.verified_bytes != file.size))
            {
                return Err(ItemError::Schema);
            }
            result.local.push(LocalHashReference {
                space,
                local,
                current,
            });
        }
        Ok(result)
    }
}

fn checked_key(app: &str, workspace: &str, item: &str) -> ItemResult<ItemSpaceKey> {
    let key = ItemSpaceKey {
        app_id: app.to_owned(),
        workspace_id: workspace.to_owned(),
    };
    crdt::validate_key(&key).map_err(|_| ItemError::Schema)?;
    crdt::node_id(item).map_err(|_| ItemError::Schema)?;
    Ok(key)
}
