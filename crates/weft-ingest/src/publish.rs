use crate::{Error, Result};
use weft_storage::{
    Store,
    items::*,
    jobs::{JobClaim, JobError, JobStore, PlacementSnapshot, PublishIntent, TargetSnapshot},
    sea_orm::DatabaseTransaction,
};

pub(crate) fn create(target: &TargetSnapshot, file: Option<ItemFile>) -> Result<PublishIntent> {
    let mut mutations = vec![ItemMutation::Create {
        temp_id: "item".into(),
        kind: if target.source.directory {
            ItemKind::Folder
        } else {
            ItemKind::File
        },
        title: target.name.clone(),
        properties: Default::default(),
        file: file.clone(),
    }];
    if let Some(parent) = &target.parent_item_id {
        mutations.push(link(parent, ItemRef::Temp("item".into()), &target.name));
    }
    Ok(PublishIntent::new(
        uuid::Uuid::new_v4().to_string(),
        mutations,
        file,
    )?)
}

pub(crate) fn placement(value: &PlacementSnapshot, child: String) -> Result<PublishIntent> {
    Ok(PublishIntent::new(
        uuid::Uuid::new_v4().to_string(),
        vec![link(&value.parent_item_id, ItemRef::Id(child), &value.name)],
        None,
    )?)
}

fn link(parent: &str, child: ItemRef, name: &str) -> ItemMutation {
    ItemMutation::Link {
        temp_id: "entry".into(),
        parent: ItemRef::Id(parent.to_owned()),
        child,
        name: name.to_owned(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}

/// No user callback and no nested transaction. The job lock is acquired before
/// any Item lock and retained through the final commit. Even duplicate Item
/// receipts perform the Ready/result post-writes in this same transaction.
pub(crate) async fn target(
    store: &Store,
    jobs: &JobStore,
    claim: &JobClaim,
    target: &TargetSnapshot,
) -> Result<()> {
    let intent = target.intent.as_ref().ok_or(JobError::Schema)?;
    let tx = jobs.begin().await?;
    let result = async {
        jobs.guard_in_transaction(&tx, claim).await?;
        let space = &claim.snapshot().request.space;
        let mutation = store
            .item_mutate_in_transaction(&tx, space, &intent.command_id, None, &intent.mutations)
            .await?;
        if let Some(file) = &intent.file {
            if !target.sealed {
                return Err(Error::Invalid("file intent is not sealed"));
            }
            let item_id = mutation.created_items.get("item").ok_or(JobError::Schema)?;
            let (fact, _) = store
                .item_record_file_fact_in_transaction(
                    &tx,
                    space,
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
            if fact.is_none() {
                return Err(Error::SourceChanged);
            }
        }
        jobs.finish_target_in_transaction(&tx, claim, &target.key, &intent.digest, &mutation)
            .await?;
        weft_storage::notify_changed(&tx).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await
}

pub(crate) async fn extra_link(
    store: &Store,
    jobs: &JobStore,
    claim: &JobClaim,
    placement: &PlacementSnapshot,
) -> Result<()> {
    let intent = placement.intent.as_ref().ok_or(JobError::Schema)?;
    let tx = jobs.begin().await?;
    let result = async {
        jobs.guard_in_transaction(&tx, claim).await?;
        let mutation = store
            .item_mutate_in_transaction(
                &tx,
                &claim.snapshot().request.space,
                &intent.command_id,
                None,
                &intent.mutations,
            )
            .await?;
        jobs.finish_placement_in_transaction(&tx, claim, placement, &mutation)
            .await?;
        weft_storage::notify_changed(&tx).await?;
        Ok(())
    }
    .await;
    finish(tx, result).await
}

async fn finish(tx: DatabaseTransaction, result: Result<()>) -> Result<()> {
    match result {
        Ok(()) => tx
            .commit()
            .await
            .map_err(|error| JobError::from(error).into()),
        Err(error) => match tx.rollback().await {
            Ok(()) => Err(error),
            Err(rollback) => Err(Error::combine(error, JobError::from(rollback).into())),
        },
    }
}
