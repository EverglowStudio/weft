//! Bind an authoritative publication to its existing native File after organization transfer.
use super::{
    JobError, JobResult, JobStore, PublicationObject, PublicationRef,
    entities::{object, scope},
    ledger,
    publication::item_baseline,
    records,
    store::finish,
    types::{encode, validate_text, validate_uuid},
};
use sea_orm::{ActiveModelTrait, DatabaseTransaction, EntityTrait, IntoActiveModel};
use serde::{Deserialize, Serialize};
use weft_core::files::{FileReader, FileStore};
use weft_storage::{
    Store,
    items::{
        Item, ItemCommandIntent, ItemContentKind, ItemManifest, ItemPeerVersion, ItemSpaceKey,
        LocalFileStatus,
        publication::{applied_publication_manifest, publication_state, validate_publication_file},
    },
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PairedPublicationSource {
    pub owner: String,
    pub space: ItemSpaceKey,
    pub epoch: String,
    pub creation_batch: String,
    pub plugin_id: String,
    pub canonical_id: String,
    pub object: PublicationObject,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PairedPublicationDestination {
    pub owner: String,
    pub epoch: String,
    pub publication_scope: String,
    pub pairing_id: String,
}

/// Constructed only from the source ledger and its applied File creation manifest.
pub struct VerifiedPairedPublication {
    source: PairedPublicationSource,
    manifest: ItemManifest,
    row: object::Model,
    baseline: Item,
}

/// Use a consistent source read snapshot shared with the application's identity checks.
pub async fn read_paired_publication(
    tx: &DatabaseTransaction,
    source: &PairedPublicationSource,
) -> JobResult<VerifiedPairedPublication> {
    let expected = &source.object;
    expected.reference.validate()?;
    validate_uuid(&expected.item_id)?;
    validate_text(&expected.source_version, 4096)?;
    let file = expected.file.as_ref().ok_or(JobError::Conflict)?;
    validate_publication_file(file)?;
    if expected.kind != ItemContentKind::File
        || expected.revision == 0
        || expected.reference.target_key
            != blake3::hash(source.canonical_id.as_bytes())
                .to_hex()
                .as_str()
        || Store::identity_in(tx).await.map_err(|_| JobError::Schema)? != source.owner
    {
        return Err(JobError::Conflict);
    }
    let state = Store::item_state_in_transaction(tx, &source.space).await?;
    if state.epoch != source.epoch {
        return Err(JobError::Conflict);
    }
    let manifest = applied_publication_manifest(tx, &source.space, &source.creation_batch)
        .await?
        .ok_or(JobError::NotFound)?;
    if !manifest
        .created_items
        .values()
        .any(|id| id == &expected.item_id)
    {
        return Err(JobError::Conflict);
    }
    let reference = &expected.reference;
    let registered = scope::Entity::find_by_id((
        reference.namespace.clone(),
        reference.publication_scope.clone(),
    ))
    .one(tx)
    .await?
    .ok_or(JobError::NotFound)?;
    ledger::validate_scope_fields(&registered, &source.plugin_id, &source.owner, &source.space)?;
    let row = ledger::object_row(tx, reference)
        .await?
        .ok_or(JobError::NotFound)?;
    let (observed, baseline) = records::object(&row)?;
    if observed != *expected
        || row.canonical_id != source.canonical_id
        || item_baseline(tx, &source.space, &expected.item_id, Some(&baseline))
            .await?
            .as_ref()
            != Some(&baseline)
    {
        return Err(JobError::Conflict);
    }
    Ok(VerifiedPairedPublication {
        source: source.clone(),
        manifest,
        row,
        baseline,
    })
}

#[derive(Debug, Serialize)]
pub struct PairedPublicationReceipt {
    pub command_id: String,
    pub content_digest: String,
    pub duplicate: bool,
    pub object: PublicationObject,
}

/// Read all chunks and the whole content hash. Keeping the reader alive retains shared
/// CAS use through the destination transaction, including on duplicate commands.
fn verify_file(files: FileStore, hash: String, size: u64) -> JobResult<FileReader> {
    let mut reader = files
        .open_reader(&hash)
        .map_err(|_| JobError::Invalid("paired CAS open failed"))?;
    if reader.manifest().size != size || reader.manifest().hash != hash {
        return Err(JobError::SourceChanged);
    }
    let mut hasher = blake3::Hasher::new();
    let mut offset = 0;
    while offset < size {
        let bytes = reader
            .read_at(offset, size)
            .map_err(|_| JobError::SourceChanged)?;
        if bytes.is_empty() {
            return Err(JobError::SourceChanged);
        }
        offset += bytes.len() as u64;
        hasher.update(&bytes);
    }
    if hasher.finalize().to_hex().as_str() != hash {
        return Err(JobError::SourceChanged);
    }
    Ok(reader)
}

/// Bind one existing File in one reference-fenced transaction. The application pins
/// the exact destination frontier at which it checked its own identities and edges.
/// The local no-op Item command retains the source, destination and public provenance.
pub async fn bind_paired_publication(
    store: &Store,
    files: &FileStore,
    verified: VerifiedPairedPublication,
    destination: &PairedPublicationDestination,
    checked_version: &[ItemPeerVersion],
    provenance: &serde_json::Value,
) -> JobResult<PairedPublicationReceipt> {
    let source = &verified.source;
    let file = source.object.file.as_ref().ok_or(JobError::Conflict)?;
    let space = &source.space;
    let reference = PublicationRef {
        publication_scope: destination.publication_scope.clone(),
        ..source.object.reference.clone()
    };
    reference.validate()?;
    if destination.owner == source.owner || reference == source.object.reference {
        return Err(JobError::Conflict);
    }
    validate_text(&destination.pairing_id, 128)?;
    let command_id = format!(
        "weft:paired-publication:{}",
        blake3::hash(&encode(&reference)?).to_hex()
    );
    let evidence = encode(&(source, destination, provenance))?;
    let digest = blake3::hash(&evidence);
    let intent = ItemCommandIntent {
        operation: "weft:bind-paired-publication".into(),
        content_digest: *digest.as_bytes(),
    };
    let files = files.clone();
    let (hash, size) = (file.hash.clone(), file.size);
    let _use = tokio::task::spawn_blocking(move || verify_file(files, hash, size))
        .await
        .map_err(|_| JobError::Invalid("paired CAS reader stopped"))??;
    let jobs = JobStore::new(store);
    let tx = jobs.begin_reference_write().await?;
    let result = async {
        if Store::identity_in(&tx)
            .await
            .map_err(|_| JobError::Schema)?
            != destination.owner
        {
            return Err(JobError::Conflict);
        }
        ledger::ensure_publication_scope(
            &tx,
            &reference.namespace,
            &reference.publication_scope,
            &source.plugin_id,
            &destination.owner,
            space,
        )
        .await?;
        let state = publication_state(&tx, space).await?;
        if state.epoch != destination.epoch
            || state.applied_version != checked_version
            || applied_publication_manifest(&tx, space, &source.creation_batch)
                .await?
                .as_ref()
                != Some(&verified.manifest)
            || weft_storage::pairings::require_enabled_in(&tx, space, &destination.pairing_id)
                .await?
                .is_none()
        {
            return Err(JobError::Conflict);
        }
        let id = &source.object.item_id;
        let local = Store::item_local_file_in(&tx, space, id)
            .await?
            .ok_or(JobError::NotFound)?;
        if local.status != LocalFileStatus::Ready
            || local.hash != file.hash
            || local.verified_bytes != file.size
            || local.source_pairing_id.as_deref() != Some(destination.pairing_id.as_str())
            || item_baseline(&tx, space, id, Some(&verified.baseline))
                .await?
                .as_ref()
                != Some(&verified.baseline)
        {
            return Err(JobError::Conflict);
        }
        let existing = ledger::object_row(&tx, &reference).await?;
        let mut expected_row = verified.row;
        expected_row
            .publication_scope
            .clone_from(&reference.publication_scope);
        if existing.as_ref().is_some_and(|row| row != &expected_row) {
            return Err(JobError::Conflict);
        }
        let recorded = store
            .record_item_intent_in_transaction(&tx, space, &command_id, &intent, &evidence)
            .await?;
        let duplicate = recorded.mutation.receipt.duplicate;
        if recorded.outcome != evidence || duplicate != existing.is_some() {
            return Err(JobError::Conflict);
        }
        if !duplicate {
            let row = expected_row.into_active_model().reset_all();
            row.insert(&tx).await?;
        }
        Ok(PairedPublicationReceipt {
            command_id,
            duplicate,
            content_digest: digest.to_hex().to_string(),
            object: PublicationObject {
                reference,
                ..source.object.clone()
            },
        })
    }
    .await;
    finish(tx, result).await
}
