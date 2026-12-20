//! Bounded indexed facts, never an authorization to delete bytes.
use super::{
    entities::{job, object, publication_placement, scope, target},
    publication::{SOURCE_MEMBER_PROPERTY, source_member_digest},
    records::{self, PublicationBase},
    types::{decode, valid_digest, validate_text},
    *,
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};
use weft_storage::items::{
    ItemEdge, ItemFile, ItemSpaceKey, MAX_ITEM_MUTATIONS, publication::publication_edge,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobTargetFileRole {
    /// No durable content hash yet, including unfinished directory discovery.
    /// The caller cannot decide that this work is unrelated to the candidate.
    UnresolvedHash,
    /// Prepared/sealed bytes or a publication in a job without a Completed result.
    /// Failed, paused and cancelled records have no durable byte-release receipt.
    RetainedWork,
    /// Historical source evidence, not automatically exempt and not a perpetual pin.
    /// Only the outer caller can match its complete FixedArtifact and owned drain.
    CompletedSource,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JobTargetFileObligation {
    pub job: JobRecord,
    pub target: TargetSnapshot,
    pub publication_scope: String,
    pub target_node: String,
    pub plugin_id: String,
    pub space: ItemSpaceKey,
    pub role: JobTargetFileRole,
    pub completion: Option<CompletedJobReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicationFileObligation {
    pub object: PublicationObject,
    pub space: ItemSpaceKey,
    pub target_node: String,
    pub plugin_id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct JobFileObligations {
    pub hash: String,
    pub targets: Vec<JobTargetFileObligation>,
    /// Current ledger objects, independent of historical target receipt retention.
    pub publications: Vec<PublicationFileObligation>,
    /// Accepted jobs with no root identity yet; these are not negative hash evidence.
    pub unresolved_jobs: Vec<JobRecord>,
}

impl JobStore {
    /// Read exact current aliases proven by the publisher's durable placement baseline.
    /// Callers hold the existing lifecycle fence. User edits and independent links
    /// have no matching baseline; hidden source aliases still match their identity.
    pub async fn managed_source_edges_in_transaction(
        tx: &DatabaseTransaction,
        space: &ItemSpaceKey,
        file_id: &str,
        file: &ItemFile,
        source_key: &str,
        limit: u32,
    ) -> JobResult<Vec<ItemEdge>> {
        if !(1..=MAX_ITEM_MUTATIONS as u32).contains(&limit) {
            return Err(JobError::Invalid("invalid source placement bound"));
        }
        let marker = source_member_digest(source_key);
        let rows = object::Entity::find()
            .filter(object::Column::FileHash.eq(&file.hash))
            .filter(object::Column::ItemId.eq(file_id))
            .limit(u64::from(limit) + 1)
            .all(tx)
            .await?;
        if rows.len() > limit as usize {
            return Err(JobError::Capacity);
        }
        let mut result = Vec::new();
        let mut examined = 0;
        for row in rows {
            let scope = checked_scope(tx, &row.namespace, &row.publication_scope).await?;
            if scope.app_id != space.app_id || scope.workspace_id != space.workspace_id {
                continue;
            }
            let (object, _) = records::object(&row)?;
            if object.file.as_ref() != Some(file) {
                continue;
            }
            let placements = publication_placement::Entity::find()
                .filter(publication_placement::Column::Namespace.eq(&row.namespace))
                .filter(publication_placement::Column::PublicationScope.eq(&row.publication_scope))
                .filter(publication_placement::Column::TargetKey.eq(&row.target_key))
                .limit(u64::from(limit - examined) + 1)
                .all(tx)
                .await?;
            examined += placements.len() as u32;
            if examined > limit {
                return Err(JobError::Capacity);
            }
            let mut baselines = Vec::with_capacity(placements.len());
            let mut matching = false;
            let mut competing = false;
            for placement in placements {
                let baseline = records::edge_baseline(&placement.baseline)?;
                if baseline.id != placement.edge_id
                    || baseline.parent != placement.parent_item_id
                    || baseline.child != file_id
                {
                    return Err(JobError::Schema);
                }
                match baseline.properties.get(SOURCE_MEMBER_PROPERTY) {
                    Some(value) if value.as_str() == Some(marker.as_str()) => matching = true,
                    Some(_) => competing = true,
                    None => {}
                }
                baselines.push(baseline);
            }
            for baseline in baselines {
                let owned = match baseline.properties.get(SOURCE_MEMBER_PROPERTY) {
                    Some(value) => value.as_str() == Some(marker.as_str()),
                    // Earlier placements of this exact publication did not always
                    // carry the marker. A marked ledger sibling proves their owner
                    // when this publication has identified only one source member.
                    None => matching && !competing,
                };
                if !owned {
                    continue;
                }
                if let Some(current) = publication_edge(tx, space, &baseline.id).await? {
                    let mut identity = current.clone();
                    identity.alive = baseline.alive;
                    identity.visible = baseline.visible;
                    if identity == baseline {
                        result.push(current);
                    }
                }
            }
        }
        Ok(result)
    }

    /// Borrow the caller's lifecycle-fenced transaction. Never takes a later lock,
    /// starts a transaction, commits, or performs file I/O. All namespaces participate.
    /// The caller must have applied the strict root/jobs format wiring for these columns.
    ///
    /// Five indexed key selections use limit+1; a NULL-projection sentinel uses one.
    /// Combined overflow is Capacity, never a truncated page. Only after lookahead
    /// are at most limit obligation rows and their PK-linked job/scope rows decoded.
    /// Each payload retains the existing byte budget. Success is complete for these
    /// projections in this transaction; empty is not global release authorization.
    /// Each selected payload is decoded canonically and cross-checked. This cannot
    /// detect an arbitrary out-of-band rewrite that moves both a hash and its row
    /// outside this lookup; supported writers must maintain the projection atomically.
    pub async fn file_obligations_in_transaction(
        tx: &DatabaseTransaction,
        hash: &str,
        limit: u32,
    ) -> JobResult<JobFileObligations> {
        if !valid_digest(hash) || !(1..=MAX_PAGE).contains(&limit) {
            return Err(JobError::Invalid("invalid hash obligation bound"));
        }
        let bound = u64::from(limit) + 1;
        let mut targets = target::Entity::find()
            .select_only()
            .columns([
                target::Column::Namespace,
                target::Column::CommandId,
                target::Column::TargetKey,
            ])
            .filter(target::Column::FileHash.eq(hash))
            .order_by_asc(target::Column::Namespace)
            .order_by_asc(target::Column::CommandId)
            .order_by_asc(target::Column::TargetKey)
            .limit(bound)
            .into_tuple::<(String, String, String)>()
            .all(tx)
            .await?;
        let files_without_hash = target::Entity::find()
            .select_only()
            .columns([
                target::Column::Namespace,
                target::Column::CommandId,
                target::Column::TargetKey,
            ])
            .filter(target::Column::FileHash.is_null())
            .filter(target::Column::Directory.eq(false))
            .filter(target::Column::Excluded.eq(false))
            .order_by_asc(target::Column::Enumerated)
            .order_by_asc(target::Column::Namespace)
            .order_by_asc(target::Column::CommandId)
            .order_by_asc(target::Column::TargetKey)
            .limit(bound)
            .into_tuple::<(String, String, String)>()
            .all(tx)
            .await?;
        targets.extend(files_without_hash);
        let open_directories = target::Entity::find()
            .select_only()
            .columns([
                target::Column::Namespace,
                target::Column::CommandId,
                target::Column::TargetKey,
            ])
            .filter(target::Column::FileHash.is_null())
            .filter(target::Column::Directory.eq(true))
            .filter(target::Column::Enumerated.eq(false))
            .order_by_asc(target::Column::Namespace)
            .order_by_asc(target::Column::CommandId)
            .order_by_asc(target::Column::TargetKey)
            .limit(bound)
            .into_tuple::<(String, String, String)>()
            .all(tx)
            .await?;
        targets.extend(open_directories);
        let publications = object::Entity::find()
            .select_only()
            .columns([
                object::Column::Namespace,
                object::Column::PublicationScope,
                object::Column::TargetKey,
            ])
            .filter(object::Column::FileHash.eq(hash))
            .order_by_asc(object::Column::Kind)
            .order_by_asc(object::Column::Namespace)
            .order_by_asc(object::Column::PublicationScope)
            .order_by_asc(object::Column::TargetKey)
            .limit(bound)
            .into_tuple::<(String, String, String)>()
            .all(tx)
            .await?;
        // Settled/compacted unsuccessful jobs with root_target IS NULL recorded zero
        // targets, published zero files, and can never be claimed again. Excluding
        // them keeps historical failures from saturating the bounded lookahead.
        let unrooted = job::Entity::find()
            .select_only()
            .columns([job::Column::Namespace, job::Column::CommandId])
            .filter(job::Column::RootTarget.is_null())
            .filter(job::Column::Details.is_not_in([
                super::compact::ARCHIVED,
                super::compact::SETTLED_FULL,
                super::compact::COMPACTING_SETTLED_FULL,
                super::compact::COMPACTING_ARCHIVED,
                super::compact::COMPACTED_UNSUCCESSFUL,
            ]))
            .order_by_asc(job::Column::Namespace)
            .order_by_asc(job::Column::CommandId)
            .limit(bound)
            .into_tuple::<(String, String)>()
            .all(tx)
            .await?;
        if targets.len() + publications.len() + unrooted.len() > limit as usize {
            return Err(JobError::Capacity);
        }
        // NULL on a current file object is corrupt, not a missing obligation.
        if object::Entity::find()
            .select_only()
            .column(object::Column::TargetKey)
            .filter(object::Column::FileHash.is_null())
            .filter(object::Column::Kind.eq("file"))
            .limit(1)
            .into_tuple::<String>()
            .one(tx)
            .await?
            .is_some()
        {
            return Err(JobError::Schema);
        }
        let mut result = JobFileObligations {
            hash: hash.to_owned(),
            targets: Vec::new(),
            publications: Vec::new(),
            unresolved_jobs: Vec::new(),
        };
        for key in targets {
            let raw = target::Entity::find_by_id(key)
                .one(tx)
                .await?
                .ok_or(JobError::Schema)?;
            if raw
                .file_hash
                .as_ref()
                .is_some_and(|projected| projected != hash)
            {
                return Err(JobError::Schema);
            }
            let row = job::Entity::find_by_id((raw.namespace.clone(), raw.command_id.clone()))
                .one(tx)
                .await?
                .ok_or(JobError::Schema)?;
            let job = records::record(row.clone()).map_err(|_| JobError::Schema)?;
            if matches!(
                job,
                JobRecord::Compacted(_) | JobRecord::CompactedUnsuccessful(_)
            ) {
                return Err(JobError::Schema);
            }
            let scope = checked_scope(tx, &row.namespace, &row.publication_scope).await?;
            if scope.target_node != row.target_node
                || scope.plugin_id != row.plugin_id
                || scope.app_id != row.app_id
                || scope.workspace_id != row.workspace_id
            {
                return Err(JobError::Schema);
            }
            let projected = raw.file_hash.clone();
            let base: Option<PublicationBase> =
                raw.publication_base.as_deref().map(decode).transpose()?;
            let target = records::target(raw).map_err(|_| JobError::Schema)?;
            if let Some(PublicationBase::Existing { object, .. }) = base
                && object.reference.publication_scope != row.publication_scope
            {
                return Err(JobError::Schema);
            }
            if let Some(publication) = &target.publication
                && publication.object.reference.publication_scope != row.publication_scope
            {
                return Err(JobError::Schema);
            }
            let completion = records::completion(&row)?;
            let role = if job.state() == JobState::Completed {
                if projected.as_deref() != Some(hash) || target.publication.is_none() {
                    return Err(JobError::Schema);
                }
                JobTargetFileRole::CompletedSource
            } else if projected.is_none() {
                JobTargetFileRole::UnresolvedHash
            } else {
                JobTargetFileRole::RetainedWork
            };
            result.targets.push(JobTargetFileObligation {
                job,
                target,
                publication_scope: row.publication_scope,
                target_node: row.target_node,
                plugin_id: row.plugin_id,
                space: ItemSpaceKey {
                    app_id: row.app_id,
                    workspace_id: row.workspace_id,
                },
                role,
                completion,
            });
        }
        for key in publications {
            let row = object::Entity::find_by_id(key)
                .one(tx)
                .await?
                .ok_or(JobError::Schema)?;
            if row.file_hash.as_deref() != Some(hash) {
                return Err(JobError::Schema);
            }
            let (object, _) = records::object(&row).map_err(|_| JobError::Schema)?;
            let scope = checked_scope(tx, &row.namespace, &row.publication_scope).await?;
            result.publications.push(PublicationFileObligation {
                object,
                space: ItemSpaceKey {
                    app_id: scope.app_id,
                    workspace_id: scope.workspace_id,
                },
                target_node: scope.target_node,
                plugin_id: scope.plugin_id,
            });
        }
        for key in unrooted {
            let row = job::Entity::find_by_id(key)
                .one(tx)
                .await?
                .ok_or(JobError::Schema)?;
            if row.root_target.is_some() {
                return Err(JobError::Schema);
            }
            let value = records::record(row.clone()).map_err(|_| JobError::Schema)?;
            if value.state() == JobState::Completed || row.targets != 0 || row.placements != 0 {
                return Err(JobError::Schema);
            }
            let scope = checked_scope(tx, &row.namespace, &row.publication_scope).await?;
            if scope.target_node != row.target_node
                || scope.plugin_id != row.plugin_id
                || scope.app_id != row.app_id
                || scope.workspace_id != row.workspace_id
            {
                return Err(JobError::Schema);
            }
            result.unresolved_jobs.push(value);
        }
        Ok(result)
    }
}

async fn checked_scope(
    tx: &DatabaseTransaction,
    namespace: &str,
    publication_scope: &str,
) -> JobResult<scope::Model> {
    let row = scope::Entity::find_by_id((namespace.to_owned(), publication_scope.to_owned()))
        .one(tx)
        .await?
        .ok_or(JobError::Schema)?;
    for value in [&row.namespace, &row.publication_scope] {
        validate_text(value, 128).map_err(|_| JobError::Schema)?;
    }
    for value in [
        &row.app_id,
        &row.workspace_id,
        &row.target_node,
        &row.plugin_id,
    ] {
        validate_text(value, 256).map_err(|_| JobError::Schema)?;
    }
    Ok(row)
}
