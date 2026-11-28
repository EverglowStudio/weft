use super::{
    entities::delivery,
    publication::publish_in_transaction,
    store::{finish, lock_job},
    targets::FileProof,
    types::{decode, encode, valid_digest, validate_name, validate_text, validate_uuid},
    *,
};
use sea_orm::{EntityTrait, Set, sea_query::OnConflict};
use weft_storage::{Store, items::publication::validate_publication_file};

impl FileDelivery {
    fn digest(&self, key: &JobKey) -> JobResult<String> {
        key.validate()?;
        validate_uuid(&self.command_id)?;
        validate_text(&self.publication_scope, 128)?;
        validate_text(&self.source_version, 4096)?;
        validate_name(&self.name)?;
        if let Some(parent) = &self.parent_item_id {
            validate_uuid(parent)?;
        }
        if !valid_digest(&self.target_key) {
            return Err(JobError::Invalid("invalid delivery target key"));
        }
        validate_publication_file(&self.file)?;
        Ok(blake3::hash(&encode(&(key, self))?).to_hex().to_string())
    }
}

/// Publish one verified file or return the exact historical delivery receipt.
/// The authenticated receiver holds local CAS use and verifies hash and size
/// by reading the entire file before invoking this operation.
pub async fn publish_delivered_file(
    store: &Store,
    proof: &JobLeaseProof,
    delivery: &FileDelivery,
) -> JobResult<PublicationReceipt> {
    let key = &proof.key;
    let digest = delivery.digest(key)?;
    let jobs = JobStore::new(store);
    let tx = jobs.begin_reference_write().await?;
    let result = async {
        // Retained job identities serialize duplicate requests even after compaction.
        lock_job(&tx, key).await?;
        if let Some(row) = delivery::Entity::find_by_id(&delivery.command_id)
            .one(&tx)
            .await?
        {
            if row.namespace != key.namespace
                || row.job_command_id != key.command_id
                || row.target_key != delivery.target_key
                || row.digest != digest
            {
                return Err(JobError::Conflict);
            }
            let receipt: PublicationReceipt = decode(&row.receipt)?;
            if receipt.object.reference.namespace != key.namespace
                || receipt.object.reference.publication_scope != delivery.publication_scope
                || receipt.object.reference.target_key != delivery.target_key
                || receipt.object.source_version != delivery.source_version
                || receipt.object.file.as_ref() != Some(&delivery.file)
            {
                return Err(JobError::Schema);
            }
            return Ok((receipt, None));
        }
        let claim = jobs.bind_lease_in(&tx, proof).await?;
        let request = &claim.snapshot().request;
        if request.publication_scope != delivery.publication_scope {
            return Err(JobError::Conflict);
        }
        if delivery.file.size > request.max_file_bytes {
            return Err(JobError::FileSizeLimit {
                observed: delivery.file.size,
                limit: request.max_file_bytes,
            });
        }
        let (target, _) =
            JobStore::pin_in_transaction(&tx, &claim, &delivery.target_key, None).await?;
        if target.source.directory
            || target.source.version != delivery.source_version
            || target
                .source
                .size
                .is_some_and(|size| size != delivery.file.size)
            || target.parent_item_id != delivery.parent_item_id
            || target.name != delivery.name
        {
            return Err(JobError::Conflict);
        }
        JobStore::prepare_locked(
            &tx,
            &claim,
            &target.key,
            Some(delivery.file.clone()),
            FileProof::Delivery(&delivery.command_id),
        )
        .await?;
        let (mut receipts, committed) = publish_in_transaction(
            store,
            &jobs,
            &tx,
            &claim,
            &[(&target.key, Some(&delivery.file))],
        )
        .await?;
        let receipt = receipts.pop().ok_or(JobError::Schema)?;
        let inserted = delivery::Entity::insert(delivery::ActiveModel {
            command_id: Set(delivery.command_id.clone()),
            namespace: Set(key.namespace.clone()),
            job_command_id: Set(key.command_id.clone()),
            target_key: Set(target.key),
            digest: Set(digest),
            receipt: Set(encode(&receipt)?),
        })
        .on_conflict(OnConflict::new().do_nothing().to_owned())
        .exec_without_returning(&tx)
        .await?;
        if inserted != 1 {
            return Err(JobError::Conflict);
        }
        jobs.guard_in_transaction(&tx, &claim).await?;
        Ok((receipt, Some((request.space.clone(), committed))))
    }
    .await;
    let (receipt, notification) = finish(tx, result).await?;
    if let Some((space, committed)) = notification {
        store.publish_committed_items(&space, committed);
    }
    Ok(receipt)
}
