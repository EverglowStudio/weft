use super::{
    entities::placement::{self, Column as C, Entity as E},
    store::{changed, finish, placement_key},
    types::{decode, encode, validate_uuid},
    *,
};
use crate::items::ItemMutationResult;
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, sea_query::Expr,
};

impl JobStore {
    /// Additional parents reference the one imported Item. Cycles do not cause
    /// repeated directory traversal because discovery is keyed by source ID.
    pub async fn next_placement(&self, key: &JobKey) -> JobResult<Option<PlacementSnapshot>> {
        key.validate()?;
        E::find()
            .filter(placement_key(key))
            .filter(C::EdgeId.is_null())
            .order_by_asc(C::ParentItemId)
            .order_by_asc(C::TargetKey)
            .one(&self.connection)
            .await?
            .map(snapshot)
            .transpose()
    }

    pub async fn prepare_placement(
        &self,
        claim: &JobClaim,
        placement: &PlacementSnapshot,
        intent: PublishIntent,
    ) -> JobResult<PlacementSnapshot> {
        intent.validate()?;
        if intent.file.is_some() {
            return Err(JobError::Invalid("link intent cannot contain a file"));
        }
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let key = &claim.snapshot.request.key;
            let old = read(&tx, key, placement).await?;
            if let Some(previous) = &old.intent {
                return if previous == &intent {
                    Ok(old)
                } else {
                    Err(JobError::Conflict)
                };
            }
            E::update_many()
                .col_expr(C::Intent, Expr::val(encode(&intent)?))
                .filter(placement_key(key))
                .filter(C::ParentItemId.eq(&placement.parent_item_id))
                .filter(C::TargetKey.eq(&placement.target_key))
                .exec(&tx)
                .await?;
            changed(&tx, key).await?;
            read(&tx, key, placement).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn finish_placement_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        placement: &PlacementSnapshot,
        result: &ItemMutationResult,
    ) -> JobResult<()> {
        self.guard_in_transaction(tx, claim).await?;
        let key = &claim.snapshot.request.key;
        let old = read(tx, key, placement).await?;
        if old.intent.is_none()
            || old.intent != placement.intent
            || !result.receipt.durable
            || !result.receipt.applied
        {
            return Err(JobError::Conflict);
        }
        let edge = result.created_edges.get("entry").ok_or(JobError::Schema)?;
        validate_uuid(edge)?;
        if let Some(previous) = &old.edge_id {
            return if previous == edge {
                Ok(())
            } else {
                Err(JobError::Conflict)
            };
        }
        E::update_many()
            .col_expr(C::EdgeId, Expr::val(edge.clone()))
            .filter(placement_key(key))
            .filter(C::ParentItemId.eq(&placement.parent_item_id))
            .filter(C::TargetKey.eq(&placement.target_key))
            .exec(tx)
            .await?;
        changed(tx, key).await
    }
}

async fn read(
    tx: &DatabaseTransaction,
    key: &JobKey,
    placement: &PlacementSnapshot,
) -> JobResult<PlacementSnapshot> {
    E::find_by_id((
        key.namespace.clone(),
        key.command_id.clone(),
        placement.parent_item_id.clone(),
        placement.target_key.clone(),
    ))
    .one(tx)
    .await?
    .ok_or(JobError::NotFound)
    .and_then(snapshot)
}

fn snapshot(row: placement::Model) -> JobResult<PlacementSnapshot> {
    let intent: Option<PublishIntent> = row.intent.as_deref().map(decode).transpose()?;
    if let Some(intent) = &intent {
        intent.validate()?;
    }
    Ok(PlacementSnapshot {
        parent_item_id: row.parent_item_id,
        target_key: row.target_key,
        name: row.name,
        intent,
        edge_id: row.edge_id,
    })
}
