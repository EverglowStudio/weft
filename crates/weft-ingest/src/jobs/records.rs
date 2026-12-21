//! Bounded decoding shared by ordinary queries and borrowed offline checks.
use super::{
    entities::{job, object, placement, target},
    types::{decode, encode, valid_digest, validate_name, validate_text, validate_uuid},
    *,
};
use serde::{Deserialize, Serialize};
use weft_storage::items::{
    DIRECTORY_RELATION, DIRECTORY_TYPE, Item, ItemContentKind, ItemEdge, ItemFile, ItemMutation,
    ItemPeerVersion,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum PublicationBase {
    Absent,
    Existing {
        object: Box<PublicationObject>,
        baseline: Box<Item>,
    },
}

impl PublicationBase {
    pub(super) fn file_at_version(&self, source: &SourceTarget) -> Option<&ItemFile> {
        match self {
            Self::Existing { object, .. }
                if !source.version.is_empty() && object.source_version == source.version =>
            {
                object.file.as_ref()
            }
            _ => None,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FinalPlan {
    pub command_id: String,
    pub expected_version: Vec<ItemPeerVersion>,
    pub mutations: Vec<ItemMutation>,
}

pub(super) fn record(row: job::Model) -> JobResult<JobRecord> {
    let key = JobKey {
        namespace: row.namespace.clone(),
        command_id: row.command_id.clone(),
    };
    key.validate()?;
    validate_text(&row.publication_scope, 128)?;
    for v in [
        &row.target_node,
        &row.plugin_id,
        &row.app_id,
        &row.workspace_id,
    ] {
        validate_text(v, 256)?;
    }
    if !valid_digest(&row.request_digest)
        || row.attempt < 0
        || row.revision < 1
        || !(0..=MAX_TARGETS as i64).contains(&row.targets)
        || !(0..=MAX_TARGETS as i64).contains(&row.placements)
        || row.published_files < 0
        || row.published_files > row.targets
        || row.published_bytes < 0
        || row.confirmed_skips < 0
        || row
            .candidate_checkpoint
            .as_ref()
            .is_some_and(|v| v.is_empty() || v.len() > MAX_CONTROL_BYTES)
        || row.bytes_done_total < 0
        || row.bytes_retried < 0
        || row.known_bytes < 0
        || !(row.published_files..=row.targets).contains(&row.files_known)
        || !(0..=row.files_known).contains(&row.files_without_size)
        || !(0..=row.targets - row.files_known).contains(&row.directories_pending)
    {
        return Err(JobError::Schema);
    }
    let result = completion(&row)?;
    if let Some(v) = &result {
        v.root.validate()?;
        validate_uuid(&v.root_item_id)?;
        if v.key != key
            || v.request_digest != row.request_digest
            || v.root.namespace != row.namespace
            || v.root.publication_scope != row.publication_scope
            || row.root_target.as_ref() != Some(&v.root.target_key)
            || v.root_object_revision == 0
            || v.root_object_revision > i64::MAX as u64
            || i64::try_from(v.targets).ok() != Some(row.targets)
            || i64::try_from(v.placements).ok() != Some(row.placements)
            || i64::try_from(v.published_files).ok() != Some(row.published_files)
            || i64::try_from(v.published_bytes).ok() != Some(row.published_bytes)
            || v.candidate_checkpoint != row.candidate_checkpoint
            || i64::try_from(v.confirmed_skips).ok() != Some(row.confirmed_skips)
        {
            return Err(JobError::Schema);
        }
    }
    match row.details.as_str() {
        "full" | super::compact::RETAINED => Ok(JobRecord::Full(Box::new(full(row, result)?))),
        super::compact::ARCHIVED | super::compact::SETTLED_FULL
            if matches!(row.state.as_str(), "failed" | "cancelled") =>
        {
            Ok(JobRecord::Full(Box::new(full(row, result)?)))
        }
        "compacting" | "compacted"
            if row.request.is_none()
                && row.claim_token.is_none()
                && row.lease_started_ms.is_none()
                && row.lease_until_ms.is_none()
                && row.failure.is_none() =>
        {
            let v = result.ok_or(JobError::Schema)?;
            Ok(if row.details == "compacting" {
                JobRecord::Compacting(v)
            } else {
                JobRecord::Compacted(v)
            })
        }
        super::compact::COMPACTING_SETTLED_FULL | super::compact::COMPACTING_ARCHIVED => Ok(
            JobRecord::CompactingUnsuccessful(Box::new(settled_receipt(row)?)),
        ),
        super::compact::COMPACTED_UNSUCCESSFUL => Ok(JobRecord::CompactedUnsuccessful(Box::new(
            settled_receipt(row)?,
        ))),
        _ => Err(JobError::Schema),
    }
}

fn settled_receipt(row: job::Model) -> JobResult<SettledJobReceipt> {
    let state = match row.state.as_str() {
        "failed" => JobState::Failed,
        "cancelled" => JobState::Cancelled,
        _ => return Err(JobError::Schema),
    };
    if row.request.is_some()
        || row.paused_by_user
        || row.claim_token.is_some()
        || row.lease_started_ms.is_some()
        || row.lease_until_ms.is_some()
        || row.pending_metadata_projections != 0
    {
        return Err(JobError::Schema);
    }
    if let Some(worker) = &row.worker_id {
        validate_text(worker, 256)?;
    }
    if let Some(root) = &row.root_target {
        if !valid_digest(root) {
            return Err(JobError::Schema);
        }
    } else if row.targets != 0 || row.placements != 0 || row.candidate_checkpoint.is_some() {
        return Err(JobError::Schema);
    }
    let confirmed_skips = u64::try_from(row.confirmed_skips).map_err(|_| JobError::Schema)?;
    let skip_counts = pending_skip_counts(confirmed_skips, row.result.as_deref())?;
    let failure: Option<JobFailure> = row.failure.as_deref().map(decode).transpose()?;
    if failure
        .as_ref()
        .is_some_and(|v| v.operation.len() > 64 || v.detail.len() > 4096)
    {
        return Err(JobError::Schema);
    }
    Ok(SettledJobReceipt {
        key: JobKey {
            namespace: row.namespace,
            command_id: row.command_id,
        },
        request_digest: row.request_digest,
        state,
        attempt: row.attempt as u64,
        revision: row.revision as u64,
        root_target: row.root_target,
        candidate_checkpoint: row.candidate_checkpoint,
        confirmed_skips,
        skip_counts,
        targets: row.targets as u64,
        placements: row.placements as u64,
        published_files: row.published_files as u64,
        published_bytes: row.published_bytes as u64,
        failure,
    })
}
pub(super) fn completion(row: &job::Model) -> JobResult<Option<CompletedJobReceipt>> {
    (row.state == "completed")
        .then(|| {
            CompletedJobReceipt::decode_control(row.result.as_deref().ok_or(JobError::Schema)?)
        })
        .transpose()
}

fn full(row: job::Model, result: Option<CompletedJobReceipt>) -> JobResult<JobSnapshot> {
    let confirmed_skips = u64::try_from(row.confirmed_skips).map_err(|_| JobError::Schema)?;
    let skip_counts = match result {
        Some(receipt) => receipt.skip_counts,
        None => pending_skip_counts(confirmed_skips, row.result.as_deref())?,
    };
    let request = SubmitJob::decode_control(row.request.as_deref().ok_or(JobError::Schema)?)?;
    if request.key.namespace != row.namespace
        || request.key.command_id != row.command_id
        || request.target_node != row.target_node
        || request.publication_scope != row.publication_scope
        || request.plugin_id != row.plugin_id
        || request.space.app_id != row.app_id
        || request.space.workspace_id != row.workspace_id
        || request.digest()? != row.request_digest
        || (request.incremental.is_none() && row.candidate_checkpoint.is_some())
        || row.attempt < 0
        || row.revision < 1
        || row.targets < 0
        || row.targets > MAX_TARGETS as i64
        || row.placements < 0
        || row.placements > MAX_TARGETS as i64
        || row.published_files < 0
        || row.published_bytes < 0
    {
        return Err(JobError::Schema);
    }
    if let Some(worker) = &row.worker_id {
        validate_text(worker, 256)?;
    }
    if row.lease_started_ms.is_some_and(|v| v < 0) || row.lease_until_ms.is_some_and(|v| v < 0) {
        return Err(JobError::Schema);
    }
    if let Some(root) = &row.root_target
        && !valid_digest(root)
    {
        return Err(JobError::Schema);
    }
    let failure: Option<JobFailure> = row.failure.as_deref().map(decode).transpose()?;
    if failure
        .as_ref()
        .is_some_and(|v| v.operation.len() > 64 || v.detail.len() > 4096)
    {
        return Err(JobError::Schema);
    }
    let state = match row.state.as_str() {
        "pending" => JobState::Pending,
        "running" => JobState::Running,
        "paused" => JobState::Paused,
        "completed" => JobState::Completed,
        "cancelled" => JobState::Cancelled,
        "failed" => JobState::Failed,
        _ => return Err(JobError::Schema),
    };
    if row.paused_by_user && state != JobState::Paused {
        return Err(JobError::Schema);
    }
    let running = state == JobState::Running;
    if running != row.claim_token.is_some()
        || running != row.lease_started_ms.is_some()
        || running != row.lease_until_ms.is_some()
        || row.claim_token.as_ref().is_some_and(|v| !valid_digest(v))
        || (running && (row.attempt == 0 || row.worker_id.is_none()))
    {
        return Err(JobError::Schema);
    }
    Ok(JobSnapshot {
        request,
        request_digest: row.request_digest,
        state,
        paused_by_user: row.paused_by_user,
        attempt: row.attempt as u64,
        worker_id: row.worker_id,
        lease_until_ms: row.lease_until_ms,
        revision: row.revision as u64,
        root_target: row.root_target,
        candidate_checkpoint: row.candidate_checkpoint,
        confirmed_skips,
        skip_counts,
        targets: row.targets as u64,
        placements: row.placements as u64,
        published_files: row.published_files as u64,
        published_bytes: row.published_bytes as u64,
        failure,
    })
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn transfer(row: &job::Model) -> JobResult<JobTransfer> {
    Ok(JobTransfer {
        bytes_done_total: u64::try_from(row.bytes_done_total).map_err(|_| JobError::Schema)?,
        bytes_retried: u64::try_from(row.bytes_retried).map_err(|_| JobError::Schema)?,
        known_bytes: u64::try_from(row.known_bytes).map_err(|_| JobError::Schema)?,
        files_known: u64::try_from(row.files_known).map_err(|_| JobError::Schema)?,
        files_without_size: u64::try_from(row.files_without_size).map_err(|_| JobError::Schema)?,
        directories_pending: u64::try_from(row.directories_pending)
            .map_err(|_| JobError::Schema)?,
    })
}

pub(super) fn object(row: &object::Model) -> JobResult<(PublicationObject, Item)> {
    object_checked(row).map_err(|_| JobError::Schema)
}

fn object_checked(row: &object::Model) -> JobResult<(PublicationObject, Item)> {
    let reference = PublicationRef {
        namespace: row.namespace.clone(),
        publication_scope: row.publication_scope.clone(),
        target_key: row.target_key.clone(),
    };
    reference.validate()?;
    validate_text(&row.canonical_id, 4096)?;
    validate_uuid(&row.item_id)?;
    let baseline: Item = decode(&row.baseline)?;
    let file: Option<ItemFile> = row.file.as_deref().map(decode).transpose()?;
    let kind = match row.kind.as_str() {
        "file" => ItemContentKind::File,
        "metadata" => ItemContentKind::Metadata,
        _ => return Err(JobError::Schema),
    };
    if row.revision < 1
        || row.source_version.len() > 4096
        || (kind == ItemContentKind::File && row.source_version.is_empty())
        || blake3::hash(row.canonical_id.as_bytes()).to_hex().as_str() != row.target_key
        || baseline.summary.id != row.item_id
        || baseline.summary.kind != kind
        || (kind == ItemContentKind::Metadata)
            != baseline.summary.types.iter().any(|t| t == DIRECTORY_TYPE)
        || row.file_hash.as_deref() != file.as_ref().map(|file| file.hash.as_str())
        || baseline.summary.file != file
        || !baseline.summary.alive
        || (kind == ItemContentKind::File) != file.is_some()
    {
        return Err(JobError::Schema);
    }
    if let Some(f) = &file {
        weft_storage::items::publication::validate_publication_file(f)?;
    }
    Ok((
        PublicationObject {
            reference,
            revision: row.revision as u64,
            item_id: row.item_id.clone(),
            source_version: row.source_version.clone(),
            kind,
            file,
        },
        baseline,
    ))
}

pub(super) fn target(row: target::Model) -> JobResult<TargetSnapshot> {
    target_with_base(row).map(|(target, _)| target)
}

pub(super) fn target_with_base(
    row: target::Model,
) -> JobResult<(TargetSnapshot, Option<PublicationBase>)> {
    target_checked(row).map_err(|_| JobError::Schema)
}

fn target_checked(row: target::Model) -> JobResult<(TargetSnapshot, Option<PublicationBase>)> {
    let source = SourceTarget::decode_control(&row.source)?;
    let failure: Option<JobFailure> = row.failure.as_deref().map(decode).transpose()?;
    let checkpoint_before = match (row.checkpoint_position, row.checkpoint_before) {
        (None, None) => None,
        (Some(position), Some(checkpoint))
            if source.is_projectable()
                && !checkpoint.is_empty()
                && checkpoint.len() <= MAX_CONTROL_BYTES =>
        {
            Some(TargetCheckpoint {
                position: u64::from_be_bytes(position.try_into().map_err(|_| JobError::Schema)?),
                checkpoint,
            })
        }
        _ => return Err(JobError::Schema),
    };
    if failure.as_ref().is_some_and(|f| {
        source.directory || row.item_id.is_some() || f.operation.len() > 64 || f.detail.len() > 4096
    }) {
        return Err(JobError::Schema);
    }
    source.validate()?;
    validate_name(&row.name)?;
    if source.key() != row.target_key
        || source.directory != row.directory
        || source.is_projectable() != row.projectable
        || row.staged_bytes < 0
        || row.high_water_bytes < row.staged_bytes
        || row.cursor.len() > MAX_CONTROL_BYTES
    {
        return Err(JobError::Schema);
    }
    for id in [&row.item_id, &row.edge_id, &row.parent_item_id]
        .into_iter()
        .flatten()
    {
        validate_uuid(id)?;
    }
    let base: Option<PublicationBase> = row.publication_base.as_deref().map(decode).transpose()?;
    let intent: Option<PublishIntent> = row.intent.as_deref().map(decode).transpose()?;
    if let Some(id) = &row.delivery_command {
        validate_uuid(id)?;
        if intent.as_ref().and_then(|i| i.file.as_ref()).is_none() {
            return Err(JobError::Schema);
        }
    }
    if row.file_hash.as_deref()
        != intent
            .as_ref()
            .and_then(|intent| intent.file.as_ref())
            .map(|file| file.hash.as_str())
    {
        return Err(JobError::Schema);
    }
    if let Some(PublicationBase::Existing { object, baseline }) = &base {
        object.reference.validate().map_err(|_| JobError::Schema)?;
        validate_uuid(&object.item_id).map_err(|_| JobError::Schema)?;
        let expected_kind = if source.directory {
            ItemContentKind::Metadata
        } else {
            ItemContentKind::File
        };
        if object.reference.namespace != row.namespace
            || object.reference.target_key != row.target_key
            || object.revision == 0
            || object.revision > i64::MAX as u64
            || object.source_version.len() > 4096
            || baseline.summary.id != object.item_id
            || baseline.summary.kind != object.kind
            || source.directory != baseline.summary.types.iter().any(|t| t == DIRECTORY_TYPE)
            || baseline.summary.file != object.file
            || !baseline.summary.alive
            || object.kind != expected_kind
            || (object.kind == ItemContentKind::File) != object.file.is_some()
        {
            return Err(JobError::Schema);
        }
        if let Some(file) = &object.file {
            weft_storage::items::publication::validate_publication_file(file)
                .map_err(|_| JobError::Schema)?;
            if object.source_version.is_empty() {
                return Err(JobError::Schema);
            }
        }
    }
    if let Some(i) = &intent {
        let base = base.as_ref().ok_or(JobError::Schema)?;
        if i.digest
            != intent_digest(
                &source,
                &row.parent_item_id,
                &row.name,
                base,
                &i.file,
                i.reused_from.as_ref(),
            )?
            || source.directory == i.file.is_some()
        {
            return Err(JobError::Schema);
        }
        if let Some(origin) = &i.reused_from {
            origin.validate().map_err(|_| JobError::Schema)?;
            if origin.namespace != row.namespace
                || i.file.is_none()
                || row.delivery_command.is_some()
                || row.stage_name.is_some()
                || base.file_at_version(&source).is_some()
            {
                return Err(JobError::Schema);
            }
        }
        if let Some(f) = &i.file {
            weft_storage::items::publication::validate_publication_file(f)?;
            if source.version.is_empty()
                || source.size != Some(f.size)
                || if row.delivery_command.is_some() {
                    row.staged_bytes as u64 > f.size
                } else if row.stage_name.is_some() {
                    row.staged_bytes as u64 != f.size
                } else {
                    row.staged_bytes != 0
                        || (i.reused_from.is_none() && base.file_at_version(&source) != Some(f))
                }
            {
                return Err(JobError::Schema);
            }
        }
    }
    let publication: Option<PublicationReceipt> =
        row.publication.as_deref().map(decode).transpose()?;
    if (row.excluded
        && (source.directory || publication.is_some() || intent.is_some() || failure.is_some()))
        || publication.is_some() != row.item_id.is_some()
        || (row.projected && (!source.is_projectable() || publication.is_none()))
        || (publication.is_some() && intent.is_none())
        || (row.edge_id.is_some() && row.parent_item_id.is_none())
        || (publication.is_some() && row.parent_item_id.is_some() != row.edge_id.is_some())
        || (row.sealed && intent.as_ref().and_then(|i| i.file.as_ref()).is_none())
    {
        return Err(JobError::Schema);
    }
    if let Some(v) = &publication {
        v.object.reference.validate()?;
        if let Some(receipt) = &v.item_receipt {
            item_receipt(receipt)?;
        }
        if v.object.reference.namespace != row.namespace
            || v.object.kind
                != if source.directory {
                    ItemContentKind::Metadata
                } else {
                    ItemContentKind::File
                }
            || v.object.revision > i64::MAX as u64
            || (v.effect == PublicationEffect::Created
                && (v.object.revision != 1 || v.item_receipt.is_none()))
            || Some(&v.object.item_id) != row.item_id.as_ref()
            || v.first_published_at_ms
                .is_some_and(|at| source.directory || at <= 0)
            || v.replaced_at_ms.is_some_and(|at| {
                source.directory || at <= 0 || v.effect != PublicationEffect::Updated
            })
            || v.object.reference.target_key != row.target_key
            || v.object.source_version != source.version
            || v.object.file != intent.as_ref().and_then(|i| i.file.clone())
            || v.object.revision == 0
            || (!source.directory && !row.sealed)
            || v.item_receipt
                .as_ref()
                .is_some_and(|r| !r.durable || !r.applied)
        {
            return Err(JobError::Schema);
        }
    }
    let plan: Option<FinalPlan> = row.final_plan.as_deref().map(decode).transpose()?;
    if plan.is_some()
        != publication
            .as_ref()
            .is_some_and(|v| v.item_receipt.is_some())
    {
        return Err(JobError::Schema);
    }
    if let Some(plan) = plan {
        validate_uuid(&plan.command_id)?;
        if plan.mutations.is_empty() {
            return Err(JobError::Schema);
        }
        // Target plans can only publish this exact file (plus a placement).
        // A second embedded hash must not evade the target's indexed projection.
        let expected_kind = if source.directory {
            ItemContentKind::Metadata
        } else {
            ItemContentKind::File
        };
        for mutation in &plan.mutations {
            match mutation {
                ItemMutation::Create {
                    kind, types, file, ..
                } if *kind == expected_kind
                    && source.directory == types.iter().any(|t| t == DIRECTORY_TYPE)
                    && file.as_ref() == intent.as_ref().and_then(|i| i.file.as_ref()) => {}
                ItemMutation::SetFile {
                    item: weft_storage::items::ItemRef::Id(id),
                    file,
                } if Some(id) == row.item_id.as_ref()
                    && Some(file) == intent.as_ref().and_then(|i| i.file.as_ref()) => {}
                ItemMutation::Link { relation, .. } if relation == DIRECTORY_RELATION => {}
                _ => return Err(JobError::Schema),
            }
        }
    }
    let target = TargetSnapshot {
        key: row.target_key,
        source,
        parent_item_id: row.parent_item_id,
        name: row.name,
        cursor: row.cursor,
        enumerated: row.enumerated,
        item_id: row.item_id,
        edge_id: row.edge_id,
        stage_name: row.stage_name,
        staged_bytes: row.staged_bytes as u64,
        high_water_bytes: row.high_water_bytes as u64,
        intent,
        sealed: row.sealed,
        projected: row.projected,
        excluded: row.excluded,
        failure,
        checkpoint_before,
        publication,
    };
    Ok((target, base))
}
pub(super) fn placement(row: placement::Model) -> JobResult<PlacementSnapshot> {
    validate_uuid(&row.parent_item_id)?;
    validate_name(&row.name)?;
    if !valid_digest(&row.target_key) {
        return Err(JobError::Schema);
    }
    let disposition: Option<Option<PublicationPlacementReceipt>> =
        row.publication.as_deref().map(decode).transpose()?;
    let excluded = disposition == Some(None);
    let publication = disposition.flatten();
    if publication.is_some() != row.edge_id.is_some() {
        return Err(JobError::Schema);
    }
    if let Some(v) = &publication {
        v.object.validate()?;
        if let Some(receipt) = &v.item_receipt {
            item_receipt(receipt)?;
        }
        if v.created != v.item_receipt.is_some() || v.object.namespace != row.namespace {
            return Err(JobError::Schema);
        }
        validate_uuid(&v.item_id)?;
        validate_uuid(&v.edge_id)?;
        if Some(&v.edge_id) != row.edge_id.as_ref()
            || v.object.target_key != row.target_key
            || v.parent_item_id != row.parent_item_id
            || v.item_receipt
                .as_ref()
                .is_some_and(|r| !r.durable || !r.applied)
        {
            return Err(JobError::Schema);
        }
    }
    let plan: Option<FinalPlan> = row.final_plan.as_deref().map(decode).transpose()?;
    if plan.is_some()
        != publication
            .as_ref()
            .is_some_and(|v| v.item_receipt.is_some())
    {
        return Err(JobError::Schema);
    }
    Ok(PlacementSnapshot {
        parent_item_id: row.parent_item_id,
        target_key: row.target_key,
        name: row.name,
        publication,
        edge_id: row.edge_id,
        excluded,
    })
}
pub(super) fn intent_digest(
    source: &SourceTarget,
    parent: &Option<String>,
    name: &str,
    base: &PublicationBase,
    file: &Option<ItemFile>,
    reused_from: Option<&PublicationRef>,
) -> JobResult<String> {
    let source_digest = blake3::hash(&source.encode_control()?);
    let mut digest = blake3::Hasher::new();
    digest.update(&encode(&(
        source_digest.as_bytes(),
        parent,
        name,
        base,
        file,
    ))?);
    if let Some(origin) = reused_from {
        digest.update(&encode(origin)?);
    }
    Ok(digest.finalize().to_hex().to_string())
}
pub(super) fn edge_baseline(bytes: &[u8]) -> JobResult<ItemEdge> {
    let edge: ItemEdge = decode(bytes)?;
    for id in [&edge.id, &edge.parent, &edge.child] {
        validate_uuid(id)?;
    }
    if !edge.alive || !edge.visible || edge.relation != DIRECTORY_RELATION {
        return Err(JobError::Schema);
    }
    Ok(edge)
}

fn item_receipt(receipt: &weft_storage::items::ItemBatchReceipt) -> JobResult<()> {
    validate_uuid(&receipt.batch_id)?;
    if !receipt.durable || !receipt.applied || receipt.sequence > i64::MAX as u64 {
        return Err(JobError::Schema);
    }
    Ok(())
}
