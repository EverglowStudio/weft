//! One transaction owns the claim, ledger rows, current projection fence and result.
use super::{
    entities::{job, object, placement, publication_placement, target},
    ledger,
    records::{self, FinalPlan, PublicationBase},
    store::{changed, finish, job_key, placement_key, target_key},
    types::encode,
    *,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, Set,
    sea_query::{Expr, ExprTrait},
};
use std::time::{SystemTime, UNIX_EPOCH};
use weft_storage::{
    Store,
    items::{publication::*, *},
};

pub(super) const FIRST_PUBLISHED_AT_MS: &str = "weft:publication:first_published_at_ms";
pub(super) const SOURCE_MEMBER_PROPERTY: &str = "weft:publication:source_member";

pub(super) fn source_member_digest(key: &str) -> String {
    blake3::Hash::from_bytes(blake3::derive_key(
        "weft:publication:source_member:v1",
        key.as_bytes(),
    ))
    .to_hex()
    .to_string()
}

enum Planned {
    Existing(Box<PublicationReceipt>),
    Write(Box<TargetPublication>),
}

struct TargetPublication {
    value: TargetSnapshot,
    reference: PublicationRef,
    kind: ItemContentKind,
    effect: PublicationEffect,
    revision: u64,
    prior_baseline: Option<Item>,
    prior_edge: Option<String>,
    item_temp: String,
    edge_temp: String,
    mutations: Vec<ItemMutation>,
}

pub async fn publish_job_target(
    store: &Store,
    claim: &JobClaim,
    key: &str,
) -> JobResult<PublicationReceipt> {
    publish_job_targets(store, claim, &[key])
        .await?
        .pop()
        .ok_or(JobError::Schema)
}

/// Commit sealed targets in one graph command. Each target keeps its own durable
/// publication receipt, file fact and exact mutation subset for offline verification.
pub async fn publish_job_targets(
    store: &Store,
    claim: &JobClaim,
    keys: &[&str],
) -> JobResult<Vec<PublicationReceipt>> {
    let targets: Vec<_> = keys.iter().map(|&key| (key, None)).collect();
    publish_targets(store, claim, &targets).await
}

/// The caller verified each file in CAS while holding shared use. Check its exact persisted
/// intent and commit the seal and publication in the same reference-fenced transaction.
pub async fn publish_sealed_job_targets(
    store: &Store,
    claim: &JobClaim,
    targets: &[TargetSnapshot],
) -> JobResult<Vec<PublicationReceipt>> {
    let targets: Vec<_> = targets
        .iter()
        .map(|target| {
            (
                target.key.as_str(),
                target
                    .intent
                    .as_ref()
                    .and_then(|intent| intent.file.as_ref()),
            )
        })
        .collect();
    publish_targets(store, claim, &targets).await
}

async fn publish_targets(
    store: &Store,
    claim: &JobClaim,
    targets: &[(&str, Option<&ItemFile>)],
) -> JobResult<Vec<PublicationReceipt>> {
    if targets.is_empty() || targets.len() > MAX_PAGE as usize {
        return Err(JobError::Invalid("invalid publication batch size"));
    }
    if targets
        .iter()
        .map(|(key, _)| key)
        .collect::<std::collections::HashSet<_>>()
        .len()
        != targets.len()
    {
        return Err(JobError::Invalid("duplicate publication target"));
    }
    let jobs = JobStore::new(store);
    let tx = jobs.begin_reference_write().await?;
    let result = publish_in_transaction(store, &jobs, &tx, claim, targets).await;
    let (receipts, committed) = finish(tx, result).await?;
    store.publish_committed_items(&claim.snapshot.request.space, committed);
    Ok(receipts)
}

pub(super) async fn publish_in_transaction(
    store: &Store,
    jobs: &JobStore,
    tx: &DatabaseTransaction,
    claim: &JobClaim,
    targets: &[(&str, Option<&ItemFile>)],
) -> JobResult<(Vec<PublicationReceipt>, CommittedItems)> {
    jobs.guard_in_transaction(tx, claim).await?;
    let request = &claim.snapshot.request;
    ledger::lock_scope(tx, request).await?;
    let state = publication_state(tx, &request.space).await?;
    let mut plans = Vec::with_capacity(targets.len());
    let mut creates = Vec::new();
    let mut updates = Vec::new();
    let mut links = Vec::new();
    for (index, &(key, seal)) in targets.iter().enumerate() {
        let Some(plan) = plan_target(tx, claim, key, index, seal).await? else {
            continue;
        };
        if let Planned::Write(target) = &plan {
            for mutation in &target.mutations {
                match mutation {
                    ItemMutation::Create { .. } => creates.push(mutation.clone()),
                    ItemMutation::Link { .. } => links.push(mutation.clone()),
                    _ => updates.push(mutation.clone()),
                }
            }
        }
        plans.push(plan);
    }
    let mut mutations = Vec::with_capacity(creates.len() + updates.len() + links.len());
    mutations.extend(creates);
    mutations.extend(updates);
    mutations.extend(links);
    if plans.iter().all(|p| matches!(p, Planned::Existing(_))) {
        return Ok((
            plans
                .into_iter()
                .filter_map(|p| match p {
                    Planned::Existing(r) => Some(*r),
                    _ => None,
                })
                .collect(),
            CommittedItems::default(),
        ));
    }
    let (command, result, committed) =
        publication_mutate(store, tx, &request.space, &state.applied_version, mutations).await?;
    let mut receipts = Vec::with_capacity(targets.len());
    let mut files = 0i64;
    let mut bytes = 0i64;
    let mut metadata_projections = 0i64;
    for plan in plans {
        let receipt = match plan {
            Planned::Existing(receipt) => *receipt,
            Planned::Write(target) => {
                if let Some(file) = target.value.intent.as_ref().and_then(|i| i.file.as_ref()) {
                    files += 1;
                    bytes = bytes
                        .checked_add(i64::try_from(file.size).map_err(|_| JobError::Capacity)?)
                        .ok_or(JobError::Capacity)?;
                } else if target.value.source.directory && target.value.source.is_projectable() {
                    metadata_projections = metadata_projections
                        .checked_add(1)
                        .ok_or(JobError::Capacity)?;
                }
                commit_publication(
                    store,
                    tx,
                    request,
                    *target,
                    command.as_ref(),
                    result.as_ref(),
                )
                .await?
            }
        };
        receipts.push(receipt);
    }
    if files > 0 || metadata_projections > 0 {
        let mut update = job::Entity::update_many().filter(job_key(&request.key));
        if files > 0 {
            update = update
                .col_expr(
                    job::Column::PublishedFiles,
                    Expr::col(job::Column::PublishedFiles).add(files),
                )
                .col_expr(
                    job::Column::PublishedBytes,
                    Expr::col(job::Column::PublishedBytes).add(bytes),
                )
                .filter(job::Column::PublishedBytes.lte(i64::MAX - bytes));
        }
        if metadata_projections > 0 {
            update = update
                .col_expr(
                    job::Column::PendingMetadataProjections,
                    Expr::col(job::Column::PendingMetadataProjections).add(metadata_projections),
                )
                .filter(
                    job::Column::PendingMetadataProjections.lte(i64::MAX - metadata_projections),
                );
        }
        let counted = update.exec(tx).await?;
        if counted.rows_affected != 1 {
            return Err(JobError::Capacity);
        }
    }
    jobs.guard_in_transaction(tx, claim).await?;
    changed(tx, &request.key).await?;
    Ok((receipts, committed))
}

async fn commit_publication(
    store: &Store,
    tx: &DatabaseTransaction,
    request: &SubmitJob,
    planned: TargetPublication,
    command: Option<&FinalPlan>,
    mutation: Option<&ItemMutationResult>,
) -> JobResult<PublicationReceipt> {
    let TargetPublication {
        value,
        reference,
        kind,
        effect,
        revision,
        prior_baseline,
        prior_edge,
        item_temp,
        edge_temp,
        mutations,
    } = planned;
    let intent = value.intent.as_ref().ok_or(JobError::Schema)?;
    let existed = prior_baseline.is_some();
    let mutation = mutation.filter(|_| !mutations.is_empty());
    let plan = command
        .filter(|_| !mutations.is_empty())
        .map(|c| FinalPlan {
            command_id: c.command_id.clone(),
            expected_version: c.expected_version.clone(),
            mutations,
        });
    let item_id = match &prior_baseline {
        Some(baseline) => baseline.summary.id.clone(),
        None => mutation
            .as_ref()
            .and_then(|m| m.created_items.get(&item_temp))
            .cloned()
            .ok_or(JobError::Schema)?,
    };
    let edge_id = prior_edge.clone().or_else(|| {
        mutation
            .as_ref()
            .and_then(|m| m.created_edges.get(&edge_temp))
            .cloned()
    });
    let baseline = item_baseline(tx, &request.space, &item_id, prior_baseline.as_ref())
        .await?
        .ok_or(JobError::Schema)?;
    let object = PublicationObject {
        reference: reference.clone(),
        revision,
        item_id: item_id.clone(),
        source_version: value.source.version.clone(),
        kind,
        file: intent.file.clone(),
    };
    if effect != PublicationEffect::Unchanged {
        let model = object::ActiveModel {
            namespace: Set(reference.namespace.clone()),
            publication_scope: Set(reference.publication_scope.clone()),
            target_key: Set(reference.target_key.clone()),
            canonical_id: Set(value.source.id),
            item_id: Set(item_id.clone()),
            revision: Set(revision as i64),
            source_version: Set(value.source.version),
            kind: Set(if kind == ItemContentKind::File {
                "file"
            } else {
                "metadata"
            }
            .into()),
            file: Set(intent.file.as_ref().map(encode).transpose()?),
            file_hash: Set(intent.file.as_ref().map(|file| file.hash.clone())),
            baseline: Set(encode(&baseline)?),
        };
        if existed {
            model.update(tx).await?;
        } else {
            model.insert(tx).await?;
        }
    }
    if let (Some(parent), Some(edge)) = (&value.parent_item_id, &edge_id)
        && prior_edge.is_none()
    {
        save_placement(tx, &request.space, &reference, parent, edge).await?;
    }
    if let Some(file) = &intent.file {
        let (fact, _) = store
            .item_record_file_fact_in_transaction(
                tx,
                &request.space,
                &item_id,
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
            return Err(JobError::Conflict);
        }
    }
    let replaced_bytes = prior_baseline
        .as_ref()
        .and_then(|prior| prior.summary.file.as_ref())
        .zip(intent.file.as_ref())
        .is_some_and(|(prior, file)| prior.hash != file.hash || prior.size != file.size);
    let receipt = PublicationReceipt {
        object,
        effect,
        item_receipt: mutation.map(|m| m.receipt.clone()),
        first_published_at_ms: baseline
            .properties
            .get(FIRST_PUBLISHED_AT_MS)
            .and_then(serde_json::Value::as_i64),
        replaced_at_ms: replaced_bytes.then(publication_time_ms).transpose()?,
    };
    target::Entity::update_many()
        .col_expr(target::Column::Sealed, Expr::val(value.sealed))
        .col_expr(target::Column::ItemId, Expr::val(item_id))
        .col_expr(target::Column::EdgeId, Expr::val(edge_id))
        .col_expr(
            target::Column::FinalPlan,
            Expr::val(plan.as_ref().map(encode).transpose()?),
        )
        .col_expr(target::Column::Publication, Expr::val(encode(&receipt)?))
        .col_expr(target::Column::Failure, Expr::val(Option::<Vec<u8>>::None))
        .filter(target_key(&request.key))
        .filter(target::Column::TargetKey.eq(&value.key))
        .exec(tx)
        .await?;
    Ok(receipt)
}
/// Settle an additional location. A withdrawn source has a durable disposition
/// without a new edge, while earlier publications replay their exact receipt.
pub async fn publish_job_placement(
    store: &Store,
    claim: &JobClaim,
    parent_item_id: &str,
    key: &str,
) -> JobResult<Option<PublicationPlacementReceipt>> {
    let jobs = JobStore::new(store);
    let tx = jobs.begin_reference_write().await?;
    let result = async {
        jobs.guard_in_transaction(&tx, claim).await?;
        let request = &claim.snapshot.request;
        let raw = placement::Entity::find_by_id((
            request.key.namespace.clone(),
            request.key.command_id.clone(),
            parent_item_id.to_owned(),
            key.to_owned(),
        ))
        .one(&tx)
        .await?
        .ok_or(JobError::NotFound)?;
        let placement = records::placement(raw)?;
        if placement.excluded || placement.publication.is_some() {
            return Ok((placement.publication, CommittedItems::default()));
        }
        ledger::lock_scope(&tx, request).await?;
        let (target, base) = super::targets::read_with_base(&tx, &request.key, key).await?;
        let publication = target
            .publication
            .as_ref()
            .ok_or(JobError::Invalid("target is not published"))?;
        let target_object = &publication.object;
        let state = publication_state(&tx, &request.space).await?;
        let source_member = source_member_key(claim, &target)?;
        if request.incremental.is_some()
            && let (Some(policy), Some(member)) = (claim.exclusion, source_member.as_deref())
            && (policy.excluded)(&tx, request, member).await?.is_some()
        {
            // SQL NULL means pending. JSON null records a settled exclusion.
            let excluded = encode(&Option::<PublicationPlacementReceipt>::None)?;
            placement_row(request, parent_item_id, key)
                .col_expr(placement::Column::Publication, Expr::val(excluded))
                .exec(&tx)
                .await?;
            jobs.guard_in_transaction(&tx, claim).await?;
            changed(&tx, &request.key).await?;
            return Ok((None, CommittedItems::default()));
        }
        let (object, baseline) = records::object(
            &ledger::object_row(&tx, &target_object.reference)
                .await?
                .ok_or(JobError::Schema)?,
        )?;
        if target_object != &object {
            return Err(JobError::Conflict);
        }
        if item_baseline(&tx, &request.space, &object.item_id, Some(&baseline))
            .await?
            .as_ref()
            != Some(&baseline)
        {
            return Err(JobError::Conflict);
        }
        // An Unchanged receipt alone also covers a competing Absent pin.
        let unchanged_existing = publication.effect == PublicationEffect::Unchanged
            && matches!(&base, Some(PublicationBase::Existing { object: pinned, baseline: prior })
                if pinned.as_ref() == &object && prior.as_ref() == &baseline);
        let old = placement_check(
            &tx,
            &request.space,
            &object.reference,
            parent_item_id,
            Some(&object),
            &placement.name,
            unchanged_existing,
        )
        .await?;
        let mutations = if old.is_some() {
            vec![]
        } else {
            vec![named_link(
                "entry",
                parent_item_id,
                ItemRef::Id(object.item_id.clone()),
                &placement.name,
                source_member.as_deref(),
            )]
        };
        let (plan, mutation, committed) = publication_mutate(
            store,
            &tx,
            &request.space,
            &state.applied_version,
            mutations,
        )
        .await?;
        let edge = old
            .as_ref()
            .map(|e| e.id.clone())
            .or_else(|| {
                mutation
                    .as_ref()
                    .and_then(|m| m.created_edges.get("entry"))
                    .cloned()
            })
            .ok_or(JobError::Schema)?;
        if old.is_none() {
            save_placement(
                &tx,
                &request.space,
                &object.reference,
                parent_item_id,
                &edge,
            )
            .await?;
        }
        let receipt = PublicationPlacementReceipt {
            object: object.reference,
            item_id: object.item_id,
            parent_item_id: parent_item_id.to_owned(),
            edge_id: edge.clone(),
            created: old.is_none(),
            item_receipt: mutation.map(|m| m.receipt),
        };
        placement_row(request, parent_item_id, key)
            .col_expr(placement::Column::EdgeId, Expr::val(edge))
            .col_expr(
                placement::Column::FinalPlan,
                Expr::val(plan.as_ref().map(encode).transpose()?),
            )
            .col_expr(placement::Column::Publication, Expr::val(encode(&receipt)?))
            .exec(&tx)
            .await?;
        jobs.guard_in_transaction(&tx, claim).await?;
        changed(&tx, &request.key).await?;
        Ok((Some(receipt), committed))
    }
    .await;
    let (receipt, committed) = finish(tx, result).await?;
    store.publish_committed_items(&claim.snapshot.request.space, committed);
    Ok(receipt)
}

fn placement_row(
    request: &SubmitJob,
    parent_item_id: &str,
    key: &str,
) -> sea_orm::UpdateMany<placement::Entity> {
    placement::Entity::update_many()
        .filter(placement_key(&request.key))
        .filter(placement::Column::ParentItemId.eq(parent_item_id))
        .filter(placement::Column::TargetKey.eq(key))
}
async fn publication_mutate(
    store: &Store,
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    version: &[ItemPeerVersion],
    mutations: Vec<ItemMutation>,
) -> JobResult<(
    Option<FinalPlan>,
    Option<ItemMutationResult>,
    CommittedItems,
)> {
    if mutations.is_empty() {
        return Ok((None, None, CommittedItems::default()));
    }
    let plan = FinalPlan {
        command_id: uuid::Uuid::now_v7().to_string(),
        expected_version: version.to_vec(),
        mutations,
    };
    let (result, committed) = store
        .item_mutate_for_publish(
            tx,
            space,
            &plan.command_id,
            &plan.expected_version,
            &plan.mutations,
        )
        .await?;
    if !result.receipt.durable || !result.receipt.applied {
        return Err(JobError::Schema);
    }
    Ok((Some(plan), Some(result), committed))
}

/// Read under the Item-space lock. Use the file's published property keys
/// and types for both comparison and the next revision, while still rejecting
/// `DIRECTORY_TYPE` on a published File.
pub(super) async fn item_baseline(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    id: &str,
    previous: Option<&Item>,
) -> JobResult<Option<Item>> {
    let mut live = publication_item(tx, space, id).await?;
    if let (Some(item), Some(base)) = (&mut live, previous)
        && base.summary.kind == ItemContentKind::File
    {
        item.properties
            .retain(|key, _| base.properties.contains_key(key));
        item.summary
            .types
            .retain(|ty| ty == DIRECTORY_TYPE || base.summary.types.contains(ty));
    }
    Ok(live)
}

async fn plan_target(
    tx: &DatabaseTransaction,
    claim: &JobClaim,
    key: &str,
    index: usize,
    seal: Option<&ItemFile>,
) -> JobResult<Option<Planned>> {
    let request = &claim.snapshot.request;
    let item_temp = format!("item-{index}");
    let edge_temp = format!("entry-{index}");
    let (mut value, base) = super::targets::read_with_base(tx, &request.key, key).await?;
    // Read the historical result before consulting today's ledger or space version.
    if let Some(receipt) = value.publication {
        return Ok(Some(Planned::Existing(Box::new(receipt))));
    }
    if JobStore::exclude_for_publish_in_transaction(tx, claim, &value).await? {
        return Ok(None);
    }
    let intent = value
        .intent
        .as_ref()
        .ok_or(JobError::Invalid("target is not prepared"))?;
    if let Some(seal) = seal {
        if intent.file.as_ref() != Some(seal) {
            return Err(JobError::SourceChanged);
        }
        value.sealed = true;
    }
    if intent.file.is_some() && !value.sealed {
        return Err(JobError::Invalid("file is not sealed"));
    }
    let base = base.ok_or(JobError::Schema)?;
    let reference = ledger::reference(request, key);
    let row = ledger::object_row(tx, &reference).await?;
    let current = row.as_ref().map(records::object).transpose()?;
    if row
        .as_ref()
        .is_some_and(|r| r.canonical_id != value.source.id)
    {
        return Err(JobError::Conflict);
    }
    let kind = if value.source.directory {
        ItemContentKind::Metadata
    } else {
        ItemContentKind::File
    };
    let (effect, revision) = match (&base, &current) {
        (PublicationBase::Absent, None) => (PublicationEffect::Created, 1),
        (PublicationBase::Absent, Some((object, _))) => {
            // Only the first exact publication can satisfy a competing absent pin.
            if object.revision != 1
                || object.kind != kind
                || object.source_version != value.source.version
                || object.file != intent.file
                || (kind == ItemContentKind::File && value.source.version.is_empty())
            {
                return Err(JobError::Conflict);
            }
            (PublicationEffect::Unchanged, object.revision)
        }
        (
            PublicationBase::Existing {
                object: pinned,
                baseline,
            },
            Some((object, live_baseline)),
        ) => {
            if pinned.as_ref() != object
                || baseline.as_ref() != live_baseline
                || object.kind != kind
            {
                return Err(JobError::Conflict);
            }
            if object.source_version == value.source.version {
                if object.file != intent.file {
                    return Err(JobError::SourceChanged);
                }
                (PublicationEffect::Unchanged, object.revision)
            } else {
                (
                    PublicationEffect::Updated,
                    object
                        .revision
                        .checked_add(1)
                        .filter(|r| *r <= i64::MAX as u64)
                        .ok_or(JobError::Capacity)?,
                )
            }
        }
        _ => return Err(JobError::Conflict),
    };
    if let Some((object, baseline)) = &current
        && item_baseline(tx, &request.space, &object.item_id, Some(baseline))
            .await?
            .as_ref()
            != Some(baseline)
    {
        return Err(JobError::Conflict);
    }
    let child = current
        .as_ref()
        .map(|(o, _)| ItemRef::Id(o.item_id.clone()))
        .unwrap_or_else(|| ItemRef::Temp(item_temp.clone()));
    let mut mutations = Vec::new();
    if effect == PublicationEffect::Created {
        let mut properties = ItemProperties::new();
        if kind == ItemContentKind::File {
            properties.insert(FIRST_PUBLISHED_AT_MS.into(), publication_time_ms()?.into());
        }
        mutations.push(ItemMutation::Create {
            temp_id: item_temp.clone(),
            kind,
            types: if kind == ItemContentKind::Metadata {
                vec![DIRECTORY_TYPE.into()]
            } else {
                vec![]
            },
            title: value.name.clone(),
            properties,
            file: intent.file.clone(),
        });
    } else if current.as_ref().is_some_and(|(o, _)| o.file != intent.file) {
        mutations.push(ItemMutation::SetFile {
            item: child.clone(),
            file: intent.file.clone().ok_or(JobError::Conflict)?,
        });
    }
    let old_edge = match &value.parent_item_id {
        Some(parent) => {
            placement_check(
                tx,
                &request.space,
                &reference,
                parent,
                current.as_ref().map(|(object, _)| object),
                &value.name,
                effect == PublicationEffect::Unchanged
                    && matches!(base, PublicationBase::Existing { .. }),
            )
            .await?
        }
        None => None,
    };
    if let Some(parent) = &value.parent_item_id
        && old_edge.is_none()
    {
        let member = source_member_key(claim, &value)?;
        mutations.push(named_link(
            &edge_temp,
            parent,
            child,
            &value.name,
            member.as_deref(),
        ));
    }
    Ok(Some(Planned::Write(Box::new(TargetPublication {
        value,
        reference,
        kind,
        effect,
        revision,
        item_temp,
        edge_temp,
        mutations,
        prior_baseline: current.map(|(_, baseline)| baseline),
        prior_edge: old_edge.map(|e| e.id),
    }))))
}

fn publication_time_ms() -> JobResult<i64> {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| JobError::Schema)?;
    i64::try_from(since_epoch.as_millis()).map_err(|_| JobError::Capacity)
}

fn source_member_key(claim: &JobClaim, target: &TargetSnapshot) -> JobResult<Option<String>> {
    match claim.exclusion {
        Some(policy) if !target.source.directory => {
            (policy.identity)(&claim.snapshot.request, &target.source)
        }
        _ => Ok(None),
    }
}

fn named_link(
    temp_id: &str,
    parent: &str,
    child: ItemRef,
    name: &str,
    member: Option<&str>,
) -> ItemMutation {
    let mut properties = ItemProperties::new();
    if let Some(member) = member {
        properties.insert(
            SOURCE_MEMBER_PROPERTY.into(),
            source_member_digest(member).into(),
        );
    }
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: temp_id.into(),
        parent: ItemRef::Id(parent.to_owned()),
        child,
        name: name.to_owned(),
        properties,
        order: ItemOrderTarget::End,
    }
}
async fn placement_check(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    r: &PublicationRef,
    parent: &str,
    child: Option<&PublicationObject>,
    name: &str,
    unchanged_existing: bool,
) -> JobResult<Option<ItemEdge>> {
    if !publication_item(tx, space, parent)
        .await?
        .is_some_and(|v| v.summary.alive)
    {
        return Err(JobError::Conflict);
    }
    let Some(row) = ledger::placement_row(tx, r, parent).await? else {
        return Ok(None);
    };
    let child = child.ok_or(JobError::Conflict)?;
    let baseline = records::edge_baseline(&row.baseline)?;
    // Provider hints never override the live Entry's full baseline.
    let name = publication_name(name)?;
    let name_matches = child.kind == ItemContentKind::Metadata
        || baseline.name == name
        || (unchanged_existing && refines_placeholder(&baseline.name, &name));
    if baseline.id != row.edge_id
        || baseline.parent != parent
        || baseline.child != child.item_id
        || !name_matches
        || publication_edge(tx, space, &row.edge_id).await?.as_ref() != Some(&baseline)
    {
        return Err(JobError::Conflict);
    }
    Ok(Some(baseline))
}

fn refines_placeholder(previous: &str, proposed: &str) -> bool {
    let Some(stem) = previous.strip_suffix(".bin") else {
        return false;
    };
    let Some((new_stem, extension)) = proposed.rsplit_once('.') else {
        return false;
    };
    !stem.trim().is_empty()
        && !stem.ends_with('.')
        && stem == new_stem
        && !extension.is_empty()
        && !extension.eq_ignore_ascii_case("bin")
        && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
}

async fn save_placement(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    r: &PublicationRef,
    parent: &str,
    edge: &str,
) -> JobResult<()> {
    let baseline = publication_edge(tx, space, edge)
        .await?
        .ok_or(JobError::Schema)?;
    publication_placement::Entity::insert(publication_placement::ActiveModel {
        namespace: Set(r.namespace.clone()),
        publication_scope: Set(r.publication_scope.clone()),
        parent_item_id: Set(parent.to_owned()),
        target_key: Set(r.target_key.clone()),
        edge_id: Set(edge.to_owned()),
        baseline: Set(encode(&baseline)?),
    })
    .exec(tx)
    .await?;
    Ok(())
}
