//! One transaction owns the claim, ledger rows, current projection fence and result.
use super::{
    entities::{job, object, placement, publication_placement, target},
    ledger,
    records::{self, FinalPlan, PublicationBase},
    store::{changed, finish, job_key, placement_key, target_key},
    types::{decode, encode},
    *,
};
use crate::{Store, items::*};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, Set,
    sea_query::{Expr, ExprTrait},
};

impl Store {
    pub async fn publish_job_target(
        &self,
        claim: &JobClaim,
        key: &str,
    ) -> JobResult<PublicationReceipt> {
        let jobs = JobStore::new(self);
        let tx = jobs.begin().await?;
        let result = async {
            jobs.guard_in_transaction(&tx, claim).await?;
            let request = &claim.snapshot.request;
            let raw = target::Entity::find_by_id((
                request.key.namespace.clone(),
                request.key.command_id.clone(),
                key.to_owned(),
            ))
            .one(&tx)
            .await?
            .ok_or(JobError::NotFound)?;
            let value = records::target(raw.clone())?;
            // Read the historical result before consulting today's ledger or space version.
            if let Some(receipt) = value.publication {
                return Ok(receipt);
            }
            let intent = value
                .intent
                .as_ref()
                .ok_or(JobError::Invalid("target is not prepared"))?;
            if intent.file.is_some() && !value.sealed {
                return Err(JobError::Invalid("file is not sealed"));
            }
            let base: PublicationBase =
                decode(raw.publication_base.as_deref().ok_or(JobError::Schema)?)?;
            ledger::lock_scope(&tx, request).await?;
            let reference = ledger::reference(request, key);
            let row = ledger::object_row(&tx, &reference).await?;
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
            let state = publication_state(&tx, &request.space).await?;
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
                && publication_item(&tx, &request.space, &object.item_id)
                    .await?
                    .as_ref()
                    != Some(baseline)
            {
                return Err(JobError::Conflict);
            }
            let child = current
                .as_ref()
                .map(|(o, _)| ItemRef::Id(o.item_id.clone()))
                .unwrap_or_else(|| ItemRef::Temp("item".into()));
            let mut mutations = Vec::new();
            if effect == PublicationEffect::Created {
                mutations.push(ItemMutation::Create {
                    temp_id: "item".into(),
                    kind,
                    types: if kind == ItemContentKind::Metadata {
                        vec![DIRECTORY_TYPE.into()]
                    } else {
                        vec![]
                    },
                    title: value.name.clone(),
                    properties: Default::default(),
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
                        &tx,
                        &request.space,
                        &reference,
                        parent,
                        current.as_ref().map(|(o, _)| o.item_id.as_str()),
                        &value.name,
                    )
                    .await?
                }
                None => None,
            };
            if let Some(parent) = &value.parent_item_id
                && old_edge.is_none()
            {
                mutations.push(link(parent, child, &value.name));
            }
            let (plan, mutation) = self
                .publication_mutate(&tx, &request.space, &state.applied_version, mutations)
                .await?;
            let item_id = match &current {
                Some((o, _)) => o.item_id.clone(),
                None => mutation
                    .as_ref()
                    .and_then(|m| m.created_items.get("item"))
                    .cloned()
                    .ok_or(JobError::Schema)?,
            };
            let edge_id = old_edge.as_ref().map(|e| e.id.clone()).or_else(|| {
                mutation
                    .as_ref()
                    .and_then(|m| m.created_edges.get("entry"))
                    .cloned()
            });
            let baseline = publication_item(&tx, &request.space, &item_id)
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
                if row.is_some() {
                    model.update(&tx).await?;
                } else {
                    model.insert(&tx).await?;
                }
            }
            if let (Some(parent), Some(edge)) = (&value.parent_item_id, &edge_id)
                && old_edge.is_none()
            {
                save_placement(&tx, &request.space, &reference, parent, edge).await?;
            }
            if let Some(file) = &intent.file {
                let (fact, _) = self
                    .item_record_file_fact_in_transaction(
                        &tx,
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
                let counted = job::Entity::update_many()
                    .col_expr(
                        job::Column::PublishedFiles,
                        Expr::col(job::Column::PublishedFiles).add(1),
                    )
                    .col_expr(
                        job::Column::PublishedBytes,
                        Expr::col(job::Column::PublishedBytes).add(file.size as i64),
                    )
                    .filter(job_key(&request.key))
                    .filter(job::Column::PublishedBytes.lte(i64::MAX - file.size as i64))
                    .exec(&tx)
                    .await?;
                if counted.rows_affected != 1 {
                    return Err(JobError::Capacity);
                }
            }
            let receipt = PublicationReceipt {
                object,
                effect,
                item_receipt: mutation.map(|m| m.receipt),
            };
            target::Entity::update_many()
                .col_expr(target::Column::ItemId, Expr::val(item_id))
                .col_expr(target::Column::EdgeId, Expr::val(edge_id))
                .col_expr(
                    target::Column::FinalPlan,
                    Expr::val(plan.as_ref().map(encode).transpose()?),
                )
                .col_expr(target::Column::Publication, Expr::val(encode(&receipt)?))
                .filter(target_key(&request.key))
                .filter(target::Column::TargetKey.eq(key))
                .exec(&tx)
                .await?;
            jobs.guard_in_transaction(&tx, claim).await?;
            changed(&tx, &request.key).await?;
            Ok(receipt)
        }
        .await;
        finish(tx, result).await
    }
    pub async fn publish_job_placement(
        &self,
        claim: &JobClaim,
        parent_item_id: &str,
        key: &str,
    ) -> JobResult<PublicationPlacementReceipt> {
        let jobs = JobStore::new(self);
        let tx = jobs.begin().await?;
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
            if let Some(receipt) = placement.publication {
                return Ok(receipt);
            }
            ledger::lock_scope(&tx, request).await?;
            let target = super::targets::read(&tx, &request.key, key)
                .await?
                .publication
                .ok_or(JobError::Invalid("target is not published"))?
                .object;
            let (object, baseline) = records::object(
                &ledger::object_row(&tx, &target.reference)
                    .await?
                    .ok_or(JobError::Schema)?,
            )?;
            if target != object {
                return Err(JobError::Conflict);
            }
            let state = publication_state(&tx, &request.space).await?;
            if publication_item(&tx, &request.space, &object.item_id)
                .await?
                .as_ref()
                != Some(&baseline)
            {
                return Err(JobError::Conflict);
            }
            let old = placement_check(
                &tx,
                &request.space,
                &object.reference,
                parent_item_id,
                Some(&object.item_id),
                &placement.name,
            )
            .await?;
            let mutations = if old.is_some() {
                vec![]
            } else {
                vec![link(
                    parent_item_id,
                    ItemRef::Id(object.item_id.clone()),
                    &placement.name,
                )]
            };
            let (plan, mutation) = self
                .publication_mutate(&tx, &request.space, &state.applied_version, mutations)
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
            placement::Entity::update_many()
                .col_expr(placement::Column::EdgeId, Expr::val(edge))
                .col_expr(
                    placement::Column::FinalPlan,
                    Expr::val(plan.as_ref().map(encode).transpose()?),
                )
                .col_expr(placement::Column::Publication, Expr::val(encode(&receipt)?))
                .filter(placement_key(&request.key))
                .filter(placement::Column::ParentItemId.eq(parent_item_id))
                .filter(placement::Column::TargetKey.eq(key))
                .exec(&tx)
                .await?;
            jobs.guard_in_transaction(&tx, claim).await?;
            changed(&tx, &request.key).await?;
            Ok(receipt)
        }
        .await;
        finish(tx, result).await
    }
    async fn publication_mutate(
        &self,
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        version: &[ItemPeerVersion],
        mutations: Vec<ItemMutation>,
    ) -> JobResult<(Option<FinalPlan>, Option<ItemMutationResult>)> {
        if mutations.is_empty() {
            return Ok((None, None));
        }
        let plan = FinalPlan {
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_version: version.to_vec(),
            mutations,
        };
        let result = self
            .item_mutate_in_transaction(
                tx,
                space,
                &plan.command_id,
                Some(&plan.expected_version),
                &plan.mutations,
            )
            .await?;
        if !result.receipt.durable || !result.receipt.applied {
            return Err(JobError::Schema);
        }
        Ok((Some(plan), Some(result)))
    }
}
fn link(parent: &str, child: ItemRef, name: &str) -> ItemMutation {
    ItemMutation::Link {
        relation: DIRECTORY_RELATION.into(),
        types: vec![],
        temp_id: "entry".into(),
        parent: ItemRef::Id(parent.to_owned()),
        child,
        name: name.to_owned(),
        properties: Default::default(),
        order: ItemOrderTarget::End,
    }
}
async fn placement_check(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    r: &PublicationRef,
    parent: &str,
    child: Option<&str>,
    name: &str,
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
    let baseline = records::edge_baseline(&row.baseline)?;
    if baseline.id != row.edge_id
        || baseline.parent != parent
        || Some(baseline.child.as_str()) != child
        || baseline.name != publication_name(name)?
        || publication_edge(tx, space, &row.edge_id).await?.as_ref() != Some(&baseline)
    {
        return Err(JobError::Conflict);
    }
    Ok(Some(baseline))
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
