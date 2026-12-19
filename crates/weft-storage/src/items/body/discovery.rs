//! Coalesced committed heads. There is one index row per body, not per token.
use super::super::entities::body_clock;
use super::queries::{BodyHeader, body_headers};
use super::*;

/// This is the last phase of a write transaction. Callers already own the body
/// rows and must perform no Loro work or external I/O after acquiring this lock.
/// Unlike a SQL sequence, this row serializes publication through COMMIT on PG.
pub(in crate::items) async fn publish(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    item_ids: &[&str],
) -> ItemResult<()> {
    if item_ids.is_empty() {
        return Ok(());
    }
    let pk = (space.app_id.clone(), space.workspace_id.clone());
    db!(body_clock::Entity::insert(body_clock::ActiveModel {
        app_id: Set(space.app_id.clone()),
        workspace_id: Set(space.workspace_id.clone()),
        epoch: Set(uuid::Uuid::now_v7().to_string()),
        position: Set(0),
    })
    .on_conflict(
        OnConflict::columns([body_clock::Column::AppId, body_clock::Column::WorkspaceId,])
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(tx))?;
    let query = body_clock::Entity::find_by_id(pk);
    let query = if tx.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let clock = db!(query.one(tx))?.ok_or(ItemError::Schema)?;
    if clock.position < 0 || clock.epoch.is_empty() || clock.epoch.len() > 64 {
        return Err(ItemError::Schema);
    }
    let through = clock
        .position
        .checked_add(item_ids.len() as i64)
        .ok_or(ItemError::Capacity)?;
    for (index, item_id) in item_ids.iter().enumerate() {
        let updated = db!(body_state::Entity::update_many()
            .col_expr(
                body_state::Column::ChangePosition,
                Expr::value(clock.position + index as i64 + 1)
            )
            .filter(body_state::Column::AppId.eq(&space.app_id))
            .filter(body_state::Column::WorkspaceId.eq(&space.workspace_id))
            .filter(body_state::Column::ItemId.eq(*item_id))
            .exec(tx))?;
        if updated.rows_affected != 1 {
            return Err(ItemError::Schema);
        }
    }
    let mut active: body_clock::ActiveModel = clock.into();
    active.position = Set(through);
    db!(active.update(tx))?;
    Ok(())
}

/// Read the current body discovery cursor for a space (synthesizing the deterministic
/// empty-index epoch when the space has never published a body change).
pub(super) async fn current_cursor(
    db: &impl ConnectionTrait,
    space: &ItemSpaceKey,
) -> ItemResult<ItemBodyChangeCursor> {
    let clock = db!(body_clock::Entity::find_by_id((
        space.app_id.clone(),
        space.workspace_id.clone()
    ))
    .one(db))?;
    match clock {
        Some(clock)
            if clock.position >= 0 && !clock.epoch.is_empty() && clock.epoch.len() <= 64 =>
        {
            Ok(ItemBodyChangeCursor {
                epoch: clock.epoch,
                position: clock.position as u64,
            })
        }
        Some(_) => Err(ItemError::Schema),
        None => {
            // An empty space still has an identity. Otherwise empty -> first
            // push -> database replacement -> empty can look like the same
            // cursor if no discovery poll observed the intervening clock.
            let owner = Store::identity_in(db).await.map_err(|error| match error {
                crate::StoreError::Database(error) => ItemError::Database(error),
                crate::StoreError::Fenced => ItemError::Fenced,
                _ => ItemError::Schema,
            })?;
            let mut hash = blake3::Hasher::new_derive_key("weft.item.body.empty-index.v1");
            for part in [&owner, &space.app_id, &space.workspace_id] {
                hash.update(&(part.len() as u64).to_be_bytes());
                hash.update(part.as_bytes());
            }
            Ok(ItemBodyChangeCursor {
                epoch: hash.finalize().to_hex().to_string(),
                position: 0,
            })
        }
    }
}

impl Store {
    /// A bounded SQL-only header lookup. It never creates a body or restores Loro.
    pub async fn item_body_states(
        &self,
        space: &ItemSpaceKey,
        item_ids: &[String],
    ) -> ItemResult<ItemBodyStates> {
        crdt::validate_key(space)?;
        if item_ids.len() > MAX_ITEM_BODY_HEADS as usize {
            return Err(ItemError::Capacity);
        }
        let mut unique = std::collections::BTreeSet::new();
        for id in item_ids {
            crdt::node_id(id)?;
            if !unique.insert(id) {
                return Err(ItemError::InvalidPage);
            }
        }
        if item_ids.is_empty() {
            return Ok(ItemBodyStates { entries: vec![] });
        }
        let rows = db!(body_headers()
            .filter(body_state::Column::AppId.eq(&space.app_id))
            .filter(body_state::Column::WorkspaceId.eq(&space.workspace_id))
            .filter(body_state::Column::ItemId.is_in(item_ids.iter().cloned()))
            .into_model::<BodyHeader>()
            .all(&self.connection))?;
        let mut rows: std::collections::BTreeMap<_, _> = rows
            .into_iter()
            .map(|row| (row.item_id.clone(), row))
            .collect();
        Ok(ItemBodyStates {
            entries: item_ids
                .iter()
                .map(|id| match rows.remove(id) {
                    Some(row) => row.state(),
                    None => Ok(missing(&ItemBodyKey {
                        space: space.clone(),
                        item_id: id.clone(),
                    })
                    .state),
                })
                .collect::<ItemResult<_>>()?,
        })
    }

    /// Scan latest committed heads. A body updated during pagination moves forward
    /// and is seen again. A reset explicitly restarts reconciliation at position 0.
    /// Reading clock then rows is safe at READ COMMITTED: a concurrent update can
    /// only move past this watermark, never become visible behind it later.
    pub async fn item_body_changes(
        &self,
        space: &ItemSpaceKey,
        after: Option<&ItemBodyChangeCursor>,
        limit: u32,
    ) -> ItemResult<ItemBodyChanges> {
        crdt::validate_key(space)?;
        if !(1..=MAX_ITEM_BODY_HEADS).contains(&limit)
            || after.is_some_and(|v| {
                v.epoch.len() > 64
                    || v.position > i64::MAX as u64
                    || (v.epoch.is_empty() && v.position != 0)
            })
        {
            return Err(ItemError::InvalidPage);
        }
        let cursor = current_cursor(&self.connection, space).await?;
        let (epoch, high) = (cursor.epoch, cursor.position);
        let reset = after.is_some_and(|v| v.epoch != epoch || v.position > high);
        let start = after.filter(|_| !reset).map_or(0, |v| v.position);
        let mut rows = db!(body_headers()
            .filter(body_state::Column::AppId.eq(&space.app_id))
            .filter(body_state::Column::WorkspaceId.eq(&space.workspace_id))
            .filter(body_state::Column::ChangePosition.gt(start as i64))
            .filter(body_state::Column::ChangePosition.lte(high as i64))
            .order_by_asc(body_state::Column::ChangePosition)
            .limit(u64::from(limit) + 1)
            .into_model::<BodyHeader>()
            .all(&self.connection))?;
        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let position = if has_more {
            rows.last().ok_or(ItemError::Schema)?.change_position as u64
        } else {
            high
        };
        Ok(ItemBodyChanges {
            entries: rows
                .iter()
                .map(BodyHeader::state)
                .collect::<ItemResult<_>>()?,
            through: ItemBodyChangeCursor { epoch, position },
            has_more,
            reset,
        })
    }

    /// Header-only status for the local selected set, including uninitialized bodies.
    pub async fn item_body_sync_pending(&self, space: &ItemSpaceKey) -> ItemResult<bool> {
        crdt::validate_key(space)?;
        use body_state::Column::*;
        Ok(db!(body_state::Entity::find()
            .select_only()
            .column(ItemId)
            .filter(AppId.eq(&space.app_id))
            .filter(WorkspaceId.eq(&space.workspace_id))
            .filter(Selected.eq(true))
            .filter(
                Expr::col(Pending)
                    .gt(0)
                    .or(Expr::col(Initialized).eq(false))
            )
            .limit(1)
            .into_tuple::<String>()
            .one(&self.connection))?
        .is_some())
    }
}
