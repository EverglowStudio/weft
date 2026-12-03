use super::{
    crdt,
    entities::{operation, space},
    persistence, queries, *,
};
use crate::{Store, repository::db};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};

pub const MAX_ITEM_INTENT_OUTCOME_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct ApplyItems {
    pub space: ItemSpaceKey,
    pub command_id: String,
    pub expected_version: Option<ItemVersion>,
    pub mutations: Vec<ItemMutation>,
}

/// The caller hashes the stable business inputs, including the target object(s).
/// Derived mutations, observed versions and candidate outcomes are excluded.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ItemCommandIntent {
    pub operation: String,
    pub content_digest: [u8; 32],
}

/// An empty mutation plan can bind an existing result to this command ID.
#[derive(Clone, Debug)]
pub struct ApplyItemIntent {
    pub command: ApplyItems,
    pub intent: ItemCommandIntent,
    /// Public bytes retained in the receipt and, for replicated changes, its manifest.
    pub outcome: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct QueryItemIntent {
    pub space: ItemSpaceKey,
    pub command_id: String,
    pub intent: ItemCommandIntent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ItemIntentResult {
    pub mutation: ItemMutationResult,
    pub outcome: Vec<u8>,
}

impl ItemCommandIntent {
    pub(super) fn digest(&self, key: &ItemSpaceKey, id: &str) -> ItemResult<Vec<u8>> {
        crdt::validate_key(key)?;
        if !crdt::valid_id(id) || !crdt::valid_id(&self.operation) {
            return Err(ItemError::InvalidMutation);
        }
        transport::bounded_json_blake3(
            &(key, id, self),
            MAX_ITEM_COMMAND_BYTES,
            "weft.items.command-intent.v1",
        )
    }
}

pub(super) async fn find(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<operation::Model>> {
    Ok(db!(persistence::operations(key)
        .filter(operation::Column::CommandId.eq(id))
        .one(tx))?)
}

/// The local read version that first includes this applied replicated command.
/// A received manifest alone does not advance the local projection.
pub async fn item_applied_command_read_version(
    tx: &DatabaseTransaction,
    key: &ItemSpaceKey,
    id: &str,
) -> ItemResult<Option<ItemReadVersion>> {
    crdt::validate_key(key)?;
    if !crdt::valid_id(id) {
        return Err(ItemError::InvalidMutation);
    }
    let change = db!(persistence::operations(key)
        .filter(operation::Column::CommandId.eq(id))
        .filter(operation::Column::Durable.eq(true))
        .filter(operation::Column::Applied.eq(true))
        .select_only()
        .column(operation::Column::ChangeSequence)
        .into_tuple::<Option<i64>>()
        .one(tx))?;
    let Some(Some(change)) = change else {
        return Ok(None);
    };
    let row =
        db!(space::Entity::find_by_id((key.app_id.clone(), key.workspace_id.clone())).one(tx))?
            .ok_or(ItemError::Schema)?;
    let state = persistence::state(&row)?;
    let change_head = u64::try_from(change).map_err(|_| ItemError::Schema)?;
    if change_head == 0 || change_head > state.change_head {
        return Err(ItemError::Schema);
    }
    Ok(Some(ItemReadVersion {
        epoch: state.epoch,
        change_head,
    }))
}

pub(super) fn replay(
    state: ItemSpaceState,
    old: &operation::Model,
    digest: &[u8],
    require_applied: bool,
) -> ItemResult<ItemIntentResult> {
    if old.command_digest.as_deref() != Some(digest) {
        return Err(ItemError::Conflict);
    }
    // A received manifest reserves its command ID before fragments have applied.
    if require_applied && !(old.durable && old.applied) {
        return Err(ItemError::Conflict);
    }
    let (created_items, created_edges, outcome) = if old.manifest.is_some() {
        let m = persistence::manifest(old)?;
        (m.created_items, m.created_edges, m.command_outcome)
    } else if old.durable
        && old.applied
        && old.sequence.is_none()
        && old.change_sequence.is_none()
        && old.writer.is_none()
        && old.counter.is_none()
        && old.manifest_bytes == 0
        && old.doc_ids.as_slice() == b"[]"
    {
        (
            Default::default(),
            Default::default(),
            old.noop_outcome.clone().unwrap_or_default(),
        )
    } else {
        return Err(ItemError::Schema);
    };
    if outcome.len() > MAX_ITEM_INTENT_OUTCOME_BYTES {
        return Err(ItemError::Schema);
    }
    Ok(ItemIntentResult {
        mutation: ItemMutationResult {
            state,
            receipt: persistence::receipt(old, true),
            created_items,
            created_edges,
        },
        outcome,
    })
}

impl Store {
    /// Check the original receipt in a read snapshot, including on an unknown space.
    pub async fn item_replay_intent(
        &self,
        query: &QueryItemIntent,
    ) -> ItemResult<Option<ItemIntentResult>> {
        let digest = query.intent.digest(&query.space, &query.command_id)?;
        let tx = self.item_query_snapshot().await?;
        let result = async {
            let Some(old) = find(&tx, &query.space, &query.command_id).await? else {
                return Ok(None);
            };
            let state = Self::item_state_in_transaction(&tx, &query.space).await?;
            replay(state, &old, &digest, true).map(Some)
        }
        .await;
        queries::finish_read(tx, result).await
    }
}
