//! Indexed Item and local facts across every app/workspace, including tombstones.
use super::{
    crdt,
    entities::{item, local_file},
    queries, *,
};
use crate::Store;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, FromQueryResult, QueryFilter,
    QueryOrder, QuerySelect,
    sea_query::{Alias, Asterisk, Expr, ExprTrait, JoinType, Order, Query},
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
    /// A live durable input can still expose this hash. Hosts must reject local
    /// release independently of current Item/selected/local facts. This protects
    /// the entire retained ItemSpace, not only a particular view's matched files.
    pub retained: bool,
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
        super::persistence::require_all_ready(tx).await?;
        let bound = u64::from(limit) + 1;
        let query = Query::select()
            .column((Alias::new("i"), Asterisk))
            .expr_as(field("k", "app_id"), Alias::new("app_id"))
            .expr_as(field("k", "workspace_id"), Alias::new("workspace_id"))
            .from_as(Alias::new("weft_item"), Alias::new("i"))
            .join_as(
                JoinType::LeftJoin,
                Alias::new("weft_item_space_key"),
                Alias::new("k"),
                field("i", "space_id").eq(field("k", "space_id")),
            )
            .and_where(field("i", "file_hash").eq(hash))
            .order_by((Alias::new("k"), Alias::new("app_id")), Order::Asc)
            .order_by((Alias::new("k"), Alias::new("workspace_id")), Order::Asc)
            .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc)
            .limit(bound)
            .to_owned();
        let items = tx.query_all(&query).await?;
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
            retained: retained_hash(tx, hash).await?,
        };
        for raw in items {
            let row = item::Model::from_query_result(&raw, "")?;
            let id = physical_keys::uuid_string(&row.item_id)?;
            let space = checked_key(
                &raw.try_get::<String>("", "app_id")?,
                &raw.try_get::<String>("", "workspace_id")?,
                &id,
            )?;
            let item = queries::item_value(row).map_err(|_| ItemError::Schema)?;
            result.items.push(ItemHashReference { space, item });
        }
        for row in local {
            let space = checked_key(&row.app_id, &row.workspace_id, &row.item_id)?;
            let current = if let Some(space_id) = physical_keys::find_space(tx, &space).await? {
                item::Entity::find()
                    .filter(item::Column::SpaceId.eq(space_id))
                    .filter(item::Column::ItemId.eq(physical_keys::uuid_bytes(&row.item_id)?))
                    .one(tx)
                    .await?
                    .map(queries::item_value)
                    .transpose()
                    .map_err(|_| ItemError::Schema)?
            } else {
                None
            };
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

/// One indexed existence check per current/history relation, without enumerating
/// views, copying bytes, or opening file readers. The outer lifecycle fence makes
/// this participate in the same release decision as acquisition and capture.
async fn retained_hash(tx: &DatabaseTransaction, hash: &str) -> ItemResult<bool> {
    for (table, historical) in [("weft_item", false), ("weft_item_history", true)] {
        let mut pins = Query::select();
        pins.expr(Expr::val(1))
            .from_as(
                Alias::new(super::retained_inputs::OWNERS),
                Alias::new("pin"),
            )
            .and_where(field("pin", "app_id").eq(field("k", "app_id")))
            .and_where(field("pin", "workspace_id").eq(field("k", "workspace_id")))
            .and_where(field("pin", "change_head").gte(field("f", "valid_from")));
        if historical {
            pins.and_where(field("pin", "epoch").eq(field("f", "input_epoch")))
                .and_where(field("pin", "change_head").lt(field("f", "valid_to")));
        } else {
            let epoch = Query::select()
                .column(Alias::new("epoch"))
                .from_as(Alias::new("weft_item_space"), Alias::new("s"))
                .and_where(field("s", "app_id").eq(field("k", "app_id")))
                .and_where(field("s", "workspace_id").eq(field("k", "workspace_id")))
                .to_owned();
            pins.and_where(field("pin", "epoch").eq(Expr::SubQuery(None, Box::new(epoch.into()))));
        }
        let select = Query::select()
            .expr(Expr::val(1))
            .from_as(Alias::new(table), Alias::new("f"))
            .join_as(
                JoinType::InnerJoin,
                Alias::new("weft_item_space_key"),
                Alias::new("k"),
                field("f", "space_id").eq(field("k", "space_id")),
            )
            .and_where(field("f", "file_hash").eq(hash))
            .and_where(field("f", "alive").eq(true))
            .and_where(Expr::exists(pins))
            .limit(1)
            .to_owned();
        if tx.query_one(&select).await?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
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

fn field(table: &str, name: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(name)))
}
