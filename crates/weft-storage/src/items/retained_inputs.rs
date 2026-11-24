//! Durable input owners and transactional history retirement.
//! Every mutation of ownership or history holds lifecycle, then space, locks.
mod history;
mod schema;
pub(super) use history::capture;
pub(super) use schema::{INDEXES, TABLES, create_schema};

use super::{crdt, entities::space, persistence, query_source::QueryTable, *};
use crate::{Store, entities::metadata, repository::db};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QuerySelect,
    sea_query::{Alias, Cond, Expr, ExprTrait, Func, OnConflict, Query, SelectStatement},
};

pub(super) const OWNERS: &str = "weft_item_retainer";
pub(super) const BUDGET: &str = "weft_item_retention_budget";

fn col(name: &str) -> Expr {
    Expr::col(Alias::new(name))
}
fn field(table: &str, name: &str) -> Expr {
    Expr::col((Alias::new(table), Alias::new(name)))
}
pub(super) fn scope(key: &ItemSpaceKey) -> Cond {
    Cond::all()
        .add(col("app_id").eq(&key.app_id))
        .add(col("workspace_id").eq(&key.workspace_id))
}

async fn identity(tx: &DatabaseTransaction) -> ItemResult<String> {
    let row = db!(metadata::Entity::find_by_id(1).one(tx))?.ok_or(ItemError::Schema)?;
    crdt::node_id(
        row.owner_id
            .strip_prefix("owner-")
            .ok_or(ItemError::Schema)?,
    )
    .map_err(|_| ItemError::Schema)?;
    Ok(row.owner_id)
}

pub(super) async fn current_version(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<ItemReadVersion> {
    crdt::validate_key(key)?;
    let row =
        db!(space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone())).one(tx))?;
    row.map(|row| persistence::state(&row).map(|state| ItemReadVersion::from(&state)))
        .unwrap_or_else(|| {
            Ok(ItemReadVersion {
                epoch: String::new(),
                change_head: 0,
            })
        })
}

async fn lock_existing(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<ItemReadVersion> {
    crdt::validate_key(key)?;
    let query = space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone()));
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let row = db!(query.one(tx))?.ok_or(ItemError::NotFound)?;
    Ok(ItemReadVersion::from(&persistence::state(&row)?))
}

fn owners(key: &ItemSpaceKey) -> SelectStatement {
    Query::select()
        .from(Alias::new(OWNERS))
        .cond_where(scope(key))
        .to_owned()
}

/// Pure validation inside the caller's snapshot. No recovery, write lock or nested transaction.
pub(super) async fn validate(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    input: &RetainedItemInput,
) -> ItemResult<ItemReadVersion> {
    crdt::validate_key(key)?;
    input.version.validate()?;
    if &input.space != key
        || input.version.epoch.is_empty()
        || !input
            .database_id
            .strip_prefix("owner-")
            .is_some_and(|id| crdt::node_id(id).is_ok())
        || crdt::node_id(&input.retention_id).is_err()
        || input.database_id != identity(tx).await?
    {
        return Err(ItemError::InvalidVersion);
    }
    let current = current_version(tx, key).await?;
    if current.epoch != input.version.epoch || current.change_head < input.version.change_head {
        return Err(ItemError::StaleVersion);
    }
    let mut query = owners(key);
    query
        .columns([
            Alias::new("epoch"),
            Alias::new("change_head"),
            Alias::new("database_id"),
        ])
        .and_where(col("retention_id").eq(&input.retention_id));
    let row = db!(tx.query_one(&query))?.ok_or(ItemError::StaleVersion)?;
    if row.try_get::<String>("", "epoch")? != input.version.epoch
        || row.try_get::<i64>("", "change_head")? != input.version.change_head as i64
        || row.try_get::<String>("", "database_id")? != input.database_id
    {
        return Err(ItemError::InvalidVersion);
    }
    Ok(input.version.clone())
}

/// Maintenance must call this before changing a space's epoch or clearing its projection.
pub(super) async fn require_unretained(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<()> {
    if has_active_retainers(tx, key).await? {
        return Err(ItemError::Conflict);
    }
    Ok(())
}

/// Fast per-transaction presence check so writes with zero active retainers
/// bypass `retained_inputs::capture` completely.
pub(super) async fn has_active_retainers(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
) -> ItemResult<bool> {
    let mut query = owners(key);
    query.expr(Expr::val(1)).limit(1);
    Ok(db!(tx.query_one(&query))?.is_some())
}

async fn insert_owner(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    version: ItemReadVersion,
    consumer_id: &str,
) -> ItemResult<RetainedItemInput> {
    if !crdt::valid_id(consumer_id) {
        return Err(ItemError::InvalidKey);
    }
    let mut existing = owners(key);
    existing
        .expr(Expr::val(1))
        .and_where(col("consumer_id").eq(consumer_id))
        .limit(1);
    if db!(tx.query_one(&existing))?.is_some() {
        return Err(ItemError::Conflict);
    }
    let mut count = owners(key);
    count.expr_as(
        Expr::col(Alias::new("retention_id")).count(),
        Alias::new("n"),
    );
    let row = db!(tx.query_one(&count))?.ok_or(ItemError::Schema)?;
    if row.try_get::<i64>("", "n")? >= i64::from(MAX_RETAINED_ITEM_INPUTS) {
        return Err(capacity("owners"));
    }
    let input = RetainedItemInput {
        database_id: identity(tx).await?,
        space: key.clone(),
        version,
        retention_id: uuid::Uuid::now_v7().to_string(),
    };
    let insert = Query::insert()
        .into_table(Alias::new(OWNERS))
        .columns(
            [
                "app_id",
                "workspace_id",
                "retention_id",
                "consumer_id",
                "database_id",
                "epoch",
                "change_head",
            ]
            .map(Alias::new),
        )
        .values_panic([
            key.app_id.clone().into(),
            key.workspace_id.clone().into(),
            input.retention_id.clone().into(),
            consumer_id.into(),
            input.database_id.clone().into(),
            input.version.epoch.clone().into(),
            (input.version.change_head as i64).into(),
        ])
        .to_owned();
    db!(tx.execute(&insert))?;
    Ok(input)
}

pub(super) fn capacity(category: &'static str) -> ItemError {
    tracing::warn!(target: "weft_storage::items", category, "retained input capacity reached");
    ItemError::Capacity
}

async fn finish<T>(tx: DatabaseTransaction, result: ItemResult<T>) -> ItemResult<T> {
    match result {
        Ok(value) => {
            db!(tx.commit())?;
            Ok(value)
        }
        Err(error) => {
            db!(tx.rollback())?;
            Err(error)
        }
    }
}

impl Store {
    /// Acquire only the current committed applied input. Pending operations are not recovered.
    pub async fn item_retain_current(
        &self,
        key: &ItemSpaceKey,
        consumer_id: &str,
    ) -> ItemResult<RetainedItemInput> {
        let tx = persistence::begin(self).await?;
        let result = Self::item_retain_current_in_transaction(&tx, key, consumer_id).await;
        finish(tx, result).await
    }

    /// The caller already holds the lifecycle fence, before all domain/space locks.
    /// Borrowed entry points never begin/commit/recover; every error requires outer rollback.
    /// File-release hosts acquire their CAS-use guard before that SQL fence.
    pub async fn item_retain_current_in_transaction(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        consumer_id: &str,
    ) -> ItemResult<RetainedItemInput> {
        let version = lock_existing(tx, key).await?;
        insert_owner(tx, key, version, consumer_id).await
    }

    /// A separate durable owner for an already-valid input, for accepted local readers.
    pub async fn item_retain_existing(
        &self,
        input: &RetainedItemInput,
        consumer_id: &str,
    ) -> ItemResult<RetainedItemInput> {
        let tx = persistence::begin(self).await?;
        let result = Self::item_retain_existing_in_transaction(&tx, input, consumer_id).await;
        finish(tx, result).await
    }

    /// Inherit the same lifecycle-before-space lock contract as acquisition.
    pub async fn item_retain_existing_in_transaction(
        tx: &DatabaseTransaction,
        input: &RetainedItemInput,
        consumer_id: &str,
    ) -> ItemResult<RetainedItemInput> {
        let version = validate(tx, &input.space, input).await?;
        lock_existing(tx, &input.space).await?;
        insert_owner(tx, &input.space, version, consumer_id).await
    }

    /// Release exactly this durable owner after its publication/readers have drained.
    /// Release does not revoke independent file readers, prune, or infer orphanhood from time.
    pub async fn item_release_retained(&self, input: &RetainedItemInput) -> ItemResult<()> {
        let tx = persistence::begin(self).await?;
        let result = Self::item_release_retained_in_transaction(&tx, input).await;
        finish(tx, result).await
    }

    /// Inherit the same lifecycle-before-space lock contract as acquisition.
    pub async fn item_release_retained_in_transaction(
        tx: &DatabaseTransaction,
        input: &RetainedItemInput,
    ) -> ItemResult<()> {
        validate(tx, &input.space, input).await?;
        lock_existing(tx, &input.space).await?;
        let delete = Query::delete()
            .from_table(Alias::new(OWNERS))
            .cond_where(scope(&input.space))
            .and_where(col("retention_id").eq(&input.retention_id))
            .to_owned();
        if db!(tx.execute(&delete))?.rows_affected() != 1 {
            return Err(ItemError::Schema);
        }
        Ok(())
    }

    /// Retire at most 128 history rows that no durable owner can read.
    pub async fn item_prune_retained(
        &self,
        key: &ItemSpaceKey,
        limit: u32,
    ) -> ItemResult<RetainedInputPrunePage> {
        let tx = persistence::begin(self).await?;
        let result = Self::item_prune_retained_in_transaction(&tx, key, limit).await;
        finish(tx, result).await
    }

    /// Inherit the lifecycle-before-space lock contract. No token is expired implicitly.
    pub async fn item_prune_retained_in_transaction(
        tx: &DatabaseTransaction,
        key: &ItemSpaceKey,
        limit: u32,
    ) -> ItemResult<RetainedInputPrunePage> {
        if !(1..=MAX_RETAINED_PRUNE_ROWS).contains(&limit) {
            return Err(ItemError::InvalidPage);
        }
        lock_existing(tx, key).await?;
        history::prune(tx, key, limit).await
    }
}
