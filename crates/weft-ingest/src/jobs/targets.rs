use super::{
    entities::{job, placement, target},
    store::{changed, finish, finish_quiet, job_key, target_key},
    types::{decode, encode, validate_name},
    *,
};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, ExprTrait, OnConflict},
};
use std::collections::{BTreeMap, btree_map::Entry};
use target::{Column as C, Entity as E};
use weft_storage::items::ItemFile;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FileProof<'a> {
    Staged,
    VerifiedEof,
    ReadyPublication(Option<&'a PublicationRef>),
    Delivery(&'a str),
}

impl JobStore {
    /// Used only while holding the node's exclusive staging-directory lock.
    /// Published, excluded, completed, cancelled, or permanently settled import
    /// scratch files can never be resumed and are not pending dirty data.
    pub async fn stage_recoverable(&self, name: &str) -> JobResult<bool> {
        let Some(row) = E::find()
            .filter(C::StageName.eq(name))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if row.item_id.is_some() || row.excluded {
            return Ok(false);
        }
        let Some(job) = job::Entity::find_by_id((row.namespace, row.command_id))
            .one(&self.connection)
            .await?
        else {
            return Err(JobError::NotFound);
        };
        let claimable_details = matches!(job.details.as_str(), "full" | super::compact::RETAINED);
        let record = super::records::record(job)?;
        Ok(claimable_details
            && matches!(
                record.state(),
                JobState::Pending | JobState::Running | JobState::Paused | JobState::Failed
            ))
    }

    /// True when the job exists and can never be claimed again because it was
    /// permanently settled as unsuccessful (`archived_unsuccessful`, `settled_full`,
    /// `compacting_settled_full`, `compacting_archived`, `compacted_unsuccessful`)
    /// or cancelled. Absent or still-claimable jobs return `Ok(false)`.
    pub async fn is_settled_unsuccessful(&self, key: &JobKey) -> JobResult<bool> {
        self.is_settled_unsuccessful_inner(key, None).await
    }

    /// Returns `(plugin_id, request_id)` pairs for jobs that can still be claimed
    /// or resumed (`full`/`retained` in `pending`/`running`/`paused`/`failed` state).
    pub async fn claimable_route_attempts(&self) -> JobResult<Vec<(String, String)>> {
        let rows = job::Entity::find()
            .filter(job::Column::Details.is_in(["full", super::compact::RETAINED]))
            .filter(job::Column::State.is_in(["pending", "running", "paused", "failed"]))
            .all(&self.connection)
            .await?;
        let mut attempts = Vec::with_capacity(rows.len());
        for row in rows {
            let key = JobKey {
                namespace: row.namespace,
                command_id: row.command_id,
            };
            attempts.push((row.plugin_id, key.request_id()?));
        }
        Ok(attempts)
    }

    pub(crate) async fn is_settled_unsuccessful_for_node(
        &self,
        key: &JobKey,
        node: &str,
    ) -> JobResult<bool> {
        self.is_settled_unsuccessful_inner(key, Some(node)).await
    }

    async fn is_settled_unsuccessful_inner(
        &self,
        key: &JobKey,
        node: Option<&str>,
    ) -> JobResult<bool> {
        key.validate()?;
        let Some(row) = job::Entity::find_by_id((key.namespace.clone(), key.command_id.clone()))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        let settled = matches!(
            row.details.as_str(),
            super::compact::ARCHIVED
                | super::compact::SETTLED_FULL
                | super::compact::COMPACTING_SETTLED_FULL
                | super::compact::COMPACTING_ARCHIVED
                | super::compact::COMPACTED_UNSUCCESSFUL
        );
        let same_node = node.is_none_or(|expected| row.target_node == expected);
        let record = super::records::record(row)?;
        Ok(same_node && (settled || record.state() == JobState::Cancelled))
    }

    pub async fn target(&self, key: &JobKey, source_key: &str) -> JobResult<TargetSnapshot> {
        Self::target_connection(&self.connection, key, source_key).await
    }

    /// Resolve the host's current decision before starting or resuming a file transfer.
    /// An unprepared file with neither version nor public metadata may identify only
    /// a slot. Recheck the result of [`Self::resolved`] before Ready reuse or Read.
    pub async fn exclude_if_needed(
        &self,
        claim: &JobClaim,
        target: &TargetSnapshot,
    ) -> JobResult<bool> {
        let Some(check) = claim.exclusion else {
            return Ok(target.excluded);
        };
        if claim.snapshot.request.incremental.is_none()
            || target.excluded
            || target.source.directory
            || target.publication.is_some()
            || (target.intent.is_none()
                && target.source.version.is_empty()
                && target.source.public_metadata.is_empty())
        {
            return Ok(target.excluded);
        }
        // Admitting an ordinary transfer only needs a read. The final publication
        // checks again under its write fence. Recheck a positive result under
        // that same fence before recording the skip, since a restore can race it.
        let observed = self.connection.begin().await?;
        let excluded = check
            .check(&observed, &claim.snapshot.request, &target.source)
            .await;
        if finish_quiet(observed, excluded).await?.is_none() {
            return Ok(false);
        }
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let current = read(&tx, &claim.snapshot.request.key, &target.key).await?;
            Self::exclude_in_transaction(&tx, claim, &current).await
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn exclude_in_transaction(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        target: &TargetSnapshot,
    ) -> JobResult<bool> {
        Self::exclude_in_transaction_inner(tx, claim, target, false).await
    }

    pub(super) async fn exclude_for_publish_in_transaction(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        target: &TargetSnapshot,
    ) -> JobResult<bool> {
        Self::exclude_in_transaction_inner(tx, claim, target, true).await
    }

    async fn exclude_in_transaction_inner(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        target: &TargetSnapshot,
        for_publish: bool,
    ) -> JobResult<bool> {
        let Some(check) = claim.exclusion else {
            return Ok(target.excluded);
        };
        let request = &claim.snapshot.request;
        if (!for_publish && request.incremental.is_none())
            || target.excluded
            || target.source.directory
            || target.publication.is_some()
        {
            return Ok(target.excluded);
        }
        let excluded = if for_publish {
            check.check_for_publish(tx, request, &target.source).await?
        } else {
            check.check(tx, request, &target.source).await?
        };
        let Some(reason) = excluded else {
            return Ok(false);
        };
        E::update_many()
            .col_expr(C::Excluded, Expr::val(true))
            .col_expr(C::Intent, Expr::val(Option::<Vec<u8>>::None))
            .col_expr(C::FileHash, Expr::val(Option::<String>::None))
            .col_expr(C::PublicationBase, Expr::val(Option::<Vec<u8>>::None))
            .col_expr(C::DeliveryCommand, Expr::val(Option::<String>::None))
            .col_expr(C::Failure, Expr::val(Option::<Vec<u8>>::None))
            .col_expr(C::Sealed, Expr::val(false))
            .filter(target_key(&request.key))
            .filter(C::TargetKey.eq(&target.key))
            .exec(tx)
            .await?;
        let mut counts = SkipCounts::default();
        counts
            .add(SkipUnit::Attachment, reason, 1)
            .map_err(|_| JobError::Capacity)?;
        super::skips::accumulate(tx, &request.key, None, &[], 1, counts).await?;
        changed(tx, &request.key).await?;
        Ok(true)
    }

    /// Record an exhausted file without fencing the claim that owns its siblings.
    pub async fn mark_target_failed(
        &self,
        claim: &JobClaim,
        target: &str,
        failure: JobFailure,
    ) -> JobResult<()> {
        if !types::valid_digest(target)
            || failure.operation.len() > 64
            || failure.detail.len() > 4096
        {
            return Err(JobError::Invalid("invalid target failure"));
        }
        let tx = self.begin_metadata().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let key = &claim.snapshot().request.key;
            let previous = read(&tx, key, target).await?;
            if previous.excluded {
                return Ok(());
            }
            if previous.source.directory || previous.publication.is_some() {
                return Err(JobError::Conflict);
            }
            if let Some(recorded) = previous.failure {
                return if recorded == failure {
                    Ok(())
                } else {
                    Err(JobError::Conflict)
                };
            }
            E::update_many()
                .col_expr(C::Failure, Expr::val(encode(&failure)?))
                .filter(target_key(key))
                .filter(C::TargetKey.eq(target))
                .exec(&tx)
                .await?;
            changed(&tx, key).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn first_target_failure(&self, key: &JobKey) -> JobResult<Option<JobFailure>> {
        key.validate()?;
        Self::first_target_failure_in(&self.connection, key).await
    }

    pub(super) async fn first_target_failure_in(
        connection: &impl ConnectionTrait,
        key: &JobKey,
    ) -> JobResult<Option<JobFailure>> {
        let row = E::find()
            .filter(target_key(key))
            .filter(C::Failure.is_not_null())
            .order_by_asc(C::TargetKey)
            .one(connection)
            .await?;
        Ok(row
            .map(super::records::target)
            .transpose()?
            .and_then(|t| t.failure))
    }

    /// Read one retained historical target using its stored SourceTarget::key().
    /// Compaction removes target details; it never substitutes the latest ledger.
    pub async fn target_connection(
        connection: &impl ConnectionTrait,
        key: &JobKey,
        source_key: &str,
    ) -> JobResult<TargetSnapshot> {
        key.validate()?;
        read(connection, key, source_key).await
    }

    pub async fn targets(
        &self,
        key: &JobKey,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<TargetSnapshot>> {
        key.validate()?;
        if limit == 0 || limit > MAX_PAGE || after.len() > 64 {
            return Err(JobError::Invalid("invalid target page"));
        }
        E::find()
            .filter(target_key(key))
            .filter(C::TargetKey.gt(after))
            .order_by_asc(C::TargetKey)
            .limit(u64::from(limit))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(super::records::target)
            .collect()
    }

    /// Replay unfinished files at startup in bounded keyset pages. Discovery runs
    /// after this scan and enqueues only the files its transactions insert.
    pub async fn pending_files(
        &self,
        key: &JobKey,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<TargetSnapshot>> {
        key.validate()?;
        if limit == 0 || limit > MAX_PAGE || after.len() > 64 {
            return Err(JobError::Invalid("invalid target page"));
        }
        E::find()
            .filter(target_key(key))
            .filter(C::ItemId.is_null())
            .filter(C::Failure.is_null())
            .filter(C::Excluded.eq(false))
            .filter(C::Directory.eq(false))
            .filter(C::TargetKey.gt(after))
            .order_by_asc(C::TargetKey)
            .limit(u64::from(limit))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(super::records::target)
            .collect()
    }

    /// Scan already-published file targets in bounded keyset pages so retries
    /// and adoptions with a detached reader can recover lost publication
    /// acknowledgments and clean up residual stage files.
    pub async fn published_files(
        &self,
        key: &JobKey,
        after: &str,
        limit: u32,
    ) -> JobResult<Vec<TargetSnapshot>> {
        key.validate()?;
        if limit == 0 || limit > MAX_PAGE || after.len() > 64 {
            return Err(JobError::Invalid("invalid target page"));
        }
        E::find()
            .filter(target_key(key))
            .filter(C::ItemId.is_not_null())
            .filter(C::Directory.eq(false))
            .filter(C::TargetKey.gt(after))
            .order_by_asc(C::TargetKey)
            .limit(u64::from(limit))
            .all(&self.connection)
            .await?
            .into_iter()
            .map(super::records::target)
            .collect()
    }

    pub async fn next_directory(&self, key: &JobKey) -> JobResult<Option<TargetSnapshot>> {
        key.validate()?;
        E::find()
            .filter(target_key(key))
            .filter(C::Directory.eq(true))
            .filter(C::Enumerated.eq(false))
            .order_by_asc(C::TargetKey)
            .one(&self.connection)
            .await?
            .map(super::records::target)
            .transpose()
    }

    pub async fn record_root(
        &self,
        claim: &JobClaim,
        source: SourceTarget,
    ) -> JobResult<TargetSnapshot> {
        source.validate()?;
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let request = &claim.snapshot().request;
            if request.incremental.is_some() && !source.directory {
                return Err(JobError::Invalid(
                    "incremental discovery requires a directory",
                ));
            }
            if request.expected_root.as_ref().is_some_and(|root| {
                root.id != source.id
                    || root.version != source.version
                    || root.directory != source.directory
                    || root
                        .size
                        .zip(source.size)
                        .is_some_and(|(pinned, announced)| pinned != announced)
            }) {
                return Err(JobError::SourceChanged);
            }
            let current = job::Entity::find_by_id((
                request.key.namespace.clone(),
                request.key.command_id.clone(),
            ))
            .one(&tx)
            .await?
            .ok_or(JobError::Schema)?;
            if current
                .root_target
                .as_ref()
                .is_some_and(|key| key != &source.key())
            {
                return Err(JobError::SourceChanged);
            }
            let (target, inserted) = insert(
                &tx,
                &request.key,
                &source,
                request.parent_item_id.as_deref(),
                &request.name,
            )
            .await?;
            job::Entity::update_many()
                .col_expr(job::Column::RootTarget, Expr::val(source.key()))
                .filter(job_key(&request.key))
                .exec(&tx)
                .await?;
            let additions = if inserted {
                std::slice::from_ref(&target)
            } else {
                &[]
            };
            count_discoveries(&tx, &request.key, additions, 0, false).await?;
            Ok(target)
        }
        .await;
        finish(tx, result).await
    }

    /// The page frontier advances only with all of its durable target/placement
    /// records. Repeated IDs are checked against their pinned identity.
    pub async fn record_page(
        &self,
        claim: &JobClaim,
        directory: &str,
        cursor: &[u8],
        page: DiscoveryPage<'_>,
    ) -> JobResult<Vec<TargetSnapshot>> {
        let DiscoveryPage {
            next_cursor: next,
            targets: sources,
            checkpoints,
            candidate_checkpoint,
            confirmed_skips,
            skip_counts,
        } = page;
        let incremental_result = !candidate_checkpoint.is_empty() || !checkpoints.is_empty();
        let counts = SkipCounts::from_page(confirmed_skips, skip_counts)
            .map_err(|_| JobError::Invalid("invalid discovery skip counts"))?;
        if sources.len() > MAX_PAGE as usize
            || checkpoints.len() > sources.len()
            || next.len() > MAX_CONTROL_BYTES
            || (!next.is_empty() && next == cursor)
            || candidate_checkpoint.len() > MAX_CONTROL_BYTES
            || (!candidate_checkpoint.is_empty() && !next.is_empty())
            || (incremental_result && claim.snapshot.request.incremental.is_none())
        {
            return Err(JobError::Invalid("invalid discovery page"));
        }
        page.check_size()?;
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let key = &claim.snapshot.request.key;
            let parent = read(&tx, key, directory).await?;
            if !parent.source.directory || parent.enumerated || parent.cursor != cursor {
                return Err(JobError::Conflict);
            }
            let parent_id = parent.item_id.ok_or(JobError::Schema)?;
            if !checkpoints.is_empty() {
                // Positions are shared by all pages of the incremental root. The claim
                // guard serializes this check with other page writes for the same job.
                let mut conflicts = Condition::any();
                for boundary in checkpoints {
                    conflicts = conflicts.add(
                        C::CheckpointPosition
                            .eq(boundary.position.to_be_bytes().to_vec())
                            .and(C::CheckpointBefore.ne(boundary.checkpoint.clone())),
                    );
                }
                if E::find()
                    .select_only()
                    .column(C::TargetKey)
                    .filter(target_key(key))
                    .filter(conflicts)
                    .into_tuple::<String>()
                    .one(&tx)
                    .await?
                    .is_some()
                {
                    return Err(JobError::SourceChanged);
                }
            }
            // RETURNING identifies exactly the newly inserted targets. Replayed
            // targets retain their original source, parent and publication.
            let keyed = sources.iter().map(|s| (s.key(), s)).collect::<Vec<_>>();
            let boundaries: BTreeMap<_, _> = checkpoints
                .iter()
                .map(|b| {
                    (
                        b.target_id.as_str(),
                        TargetCheckpoint {
                            position: b.position,
                            checkpoint: b.checkpoint.clone(),
                        },
                    )
                })
                .collect();
            let mut candidates = BTreeMap::new();
            for (id, source) in &keyed {
                if let Entry::Vacant(slot) = candidates.entry(id) {
                    let mut row = new_target(key, id, source, Some(&parent_id), &source.name)?;
                    if let Some(boundary) = boundaries.get(source.id.as_str()) {
                        row.checkpoint_position =
                            Set(Some(boundary.position.to_be_bytes().to_vec()));
                        row.checkpoint_before = Set(Some(boundary.checkpoint.clone()));
                    }
                    slot.insert(row);
                }
            }
            let added = E::insert_many(candidates.into_values())
                .on_conflict(target_conflict())
                .exec_with_returning(&tx)
                .await?;
            let mut fresh = BTreeMap::new();
            for row in added {
                let target = super::records::target(row)?;
                fresh.insert(target.key.clone(), target);
            }
            let mut discovered = Vec::with_capacity(fresh.len());
            let mut new_placements = 0;
            for (id, source) in keyed {
                let child = if let Some(child) = fresh.remove(&id) {
                    discovered.push(child.clone());
                    child
                } else {
                    read(&tx, key, &id).await?
                };
                child.source.check_resolution(source)?;
                if child.parent_item_id.as_ref() == Some(&parent_id)
                    && child.checkpoint_before.as_ref() != boundaries.get(source.id.as_str())
                {
                    return Err(JobError::SourceChanged);
                }
                if child.parent_item_id.as_ref() == Some(&parent_id) {
                    if child.name != source.name {
                        return Err(JobError::SourceChanged);
                    }
                    continue;
                }
                let inserted = placement::Entity::insert(placement::ActiveModel {
                    namespace: Set(key.namespace.clone()),
                    command_id: Set(key.command_id.clone()),
                    parent_item_id: Set(parent_id.clone()),
                    target_key: Set(child.key.clone()),
                    name: Set(source.name.clone()),
                    publication: Set(None),
                    final_plan: Set(None),
                    edge_id: Set(None),
                })
                .on_conflict(
                    OnConflict::columns([
                        placement::Column::Namespace,
                        placement::Column::CommandId,
                        placement::Column::ParentItemId,
                        placement::Column::TargetKey,
                    ])
                    .do_nothing()
                    .to_owned(),
                )
                .exec_without_returning(&tx)
                .await?;
                new_placements += inserted;
                let row = placement::Entity::find_by_id((
                    key.namespace.clone(),
                    key.command_id.clone(),
                    parent_id.clone(),
                    child.key,
                ))
                .one(&tx)
                .await?
                .ok_or(JobError::Schema)?;
                if row.name != source.name {
                    return Err(JobError::SourceChanged);
                }
            }
            let finished = next.is_empty();
            E::update_many()
                .col_expr(C::Enumerated, Expr::val(finished))
                .col_expr(C::Cursor, Expr::val(next.to_vec()))
                .filter(target_key(key))
                .filter(C::TargetKey.eq(directory))
                .exec(&tx)
                .await?;
            count_discoveries(&tx, key, &discovered, new_placements, finished).await?;
            if incremental_result || confirmed_skips != 0 {
                super::skips::accumulate(
                    &tx,
                    key,
                    incremental_result.then_some(directory),
                    candidate_checkpoint,
                    confirmed_skips,
                    counts,
                )
                .await?;
            }
            Ok(discovered)
        }
        .await;
        finish(tx, result).await
    }

    /// Refreshing a download URL cannot change the content pinned by discovery
    /// or the first resolution. Only public projection metadata is retained.
    pub async fn resolved(
        &self,
        claim: &JobClaim,
        key: &str,
        source: SourceTarget,
    ) -> JobResult<TargetSnapshot> {
        self.record_resolution(claim, key, source, None).await
    }

    /// Pin the publication and reserve scratch for a provider Read.
    pub(crate) async fn resolve_for_transfer(
        &self,
        claim: &JobClaim,
        key: &str,
        source: SourceTarget,
        stage: &str,
        verified: u64,
    ) -> JobResult<TargetSnapshot> {
        validate_stage(stage)?;
        if source.directory {
            return Err(JobError::Invalid("only files can be staged"));
        }
        self.record_resolution(claim, key, source, Some((stage, verified)))
            .await
    }

    async fn record_resolution(
        &self,
        claim: &JobClaim,
        key: &str,
        mut source: SourceTarget,
        stage: Option<(&str, u64)>,
    ) -> JobResult<TargetSnapshot> {
        source.validate()?;
        if !source.directory && source.version.is_empty() {
            return Err(JobError::Invalid("resolved file requires a version"));
        }
        if let Some(observed) = source.size
            && observed > claim.snapshot.request.max_file_bytes
        {
            return Err(JobError::FileSizeLimit {
                observed,
                limit: claim.snapshot.request.max_file_bytes,
            });
        }
        let tx = if stage.is_some() {
            self.begin_reference_write().await?
        } else {
            self.begin_metadata().await?
        };
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let job = &claim.snapshot.request.key;
            let previous = if stage.is_some() {
                Self::pin_in_transaction(&tx, claim, key, None).await?.0
            } else {
                read(&tx, job, key).await?
            };
            previous.source.check_resolution(&source)?;
            if !previous.source.public_metadata.is_empty() {
                source
                    .public_metadata
                    .clone_from(&previous.source.public_metadata);
            }
            let mut update = E::update_many()
                .col_expr(C::Source, Expr::val(source.encode_control()?))
                .col_expr(C::Projectable, Expr::val(source.is_projectable()))
                .filter(target_key(job))
                .filter(C::TargetKey.eq(key));
            if let Some((name, verified)) = stage {
                if verified > claim.snapshot.request.max_file_bytes
                    || source.size.is_some_and(|size| verified > size)
                    || (verified != 0
                        && (previous.stage_name.as_deref() != Some(name)
                            || previous.source.version != source.version))
                {
                    return Err(JobError::Conflict);
                }
                // A killed worker can leave validated blocks beyond the last SQL
                // flush, or SQL can lead storage after power loss. Reconcile the
                // frontier without counting any local verification as a retry.
                if verified > previous.high_water_bytes {
                    use job::Column as J;
                    let fresh = (verified - previous.high_water_bytes) as i64;
                    let changed = job::Entity::update_many()
                        .col_expr(J::BytesDoneTotal, Expr::col(J::BytesDoneTotal).add(fresh))
                        .filter(job_key(job))
                        .filter(J::BytesDoneTotal.lte(i64::MAX - fresh))
                        .exec(&tx)
                        .await?;
                    if changed.rows_affected != 1 {
                        return Err(JobError::Capacity);
                    }
                }
                update = update
                    .col_expr(C::StageName, Expr::val(name))
                    .col_expr(C::StagedBytes, Expr::val(verified as i64))
                    .col_expr(
                        C::HighWaterBytes,
                        Expr::val(std::cmp::max(previous.high_water_bytes, verified) as i64),
                    )
                    .filter(C::PublicationBase.is_not_null())
                    .filter(C::Intent.is_null())
                    .filter(C::ItemId.is_null());
            }
            let row = update
                .exec_with_returning(&tx)
                .await?
                .into_iter()
                .next()
                .ok_or(JobError::Conflict)?;
            Self::count_resolved_size(&tx, job, &previous.source, &source).await?;
            if previous.item_id.is_some()
                && !previous.projected
                && previous.source.directory
                && !previous.source.is_projectable()
                && source.is_projectable()
            {
                let counted = job::Entity::update_many()
                    .col_expr(
                        job::Column::PendingMetadataProjections,
                        Expr::col(job::Column::PendingMetadataProjections).add(1),
                    )
                    .filter(job_key(job))
                    .filter(job::Column::PendingMetadataProjections.lte(i64::MAX - 1))
                    .exec(&tx)
                    .await?;
                if counted.rows_affected != 1 {
                    return Err(JobError::Capacity);
                }
            }
            changed(&tx, job).await?;
            super::records::target(row)
        }
        .await;
        finish(tx, result).await
    }

    async fn count_resolved_size(
        tx: &DatabaseTransaction,
        job: &JobKey,
        previous: &SourceTarget,
        source: &SourceTarget,
    ) -> JobResult<()> {
        if !source.directory
            && previous.size.is_none()
            && let Some(size) = source.size
        {
            use job::Column as J;
            let size = size as i64;
            let updated = job::Entity::update_many()
                .col_expr(J::FilesWithoutSize, Expr::col(J::FilesWithoutSize).sub(1))
                .col_expr(J::KnownBytes, Expr::col(J::KnownBytes).add(size))
                .filter(job_key(job))
                .filter(J::FilesWithoutSize.gt(0))
                .filter(J::KnownBytes.lte(i64::MAX - size))
                .exec(tx)
                .await?;
            if updated.rows_affected != 1 {
                return Err(JobError::Capacity);
            }
        }
        Ok(())
    }

    /// Register new, empty scratch. A prepared intent is immutable.
    pub async fn start_staging(&self, claim: &JobClaim, key: &str, name: &str) -> JobResult<()> {
        validate_stage(name)?;
        let tx = self.begin_metadata().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let changed_row = E::update_many()
                .col_expr(C::StageName, Expr::val(name))
                .col_expr(C::StagedBytes, Expr::val(0_i64))
                .filter(target_key(&claim.snapshot.request.key))
                .filter(C::TargetKey.eq(key))
                .filter(C::PublicationBase.is_not_null())
                .filter(C::Intent.is_null())
                .filter(C::ItemId.is_null())
                .exec(&tx)
                .await?;
            if changed_row.rows_affected != 1 {
                return Err(JobError::Conflict);
            }
            changed(&tx, &claim.snapshot.request.key).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn progress(
        &self,
        claim: &JobClaim,
        key: &str,
        stage: &str,
        bytes: u64,
    ) -> JobResult<()> {
        self.progress_batch(
            claim,
            &[TransferCheckpoint {
                target: key.into(),
                stage: stage.into(),
                bytes,
            }],
            None,
        )
        .await
    }

    /// Commit the latest byte positions under one job lock. A running worker can renew
    /// its lease in the same write, using the database clock.
    pub async fn progress_batch(
        &self,
        claim: &JobClaim,
        updates: &[TransferCheckpoint],
        renew_ms: Option<u32>,
    ) -> JobResult<()> {
        let tx = self.begin_metadata().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            self.progress_locked(&tx, claim, updates, renew_ms).await
        }
        .await;
        finish_quiet(tx, result).await
    }

    /// Commit checkpoints from independent jobs together. A job-specific error rolls back
    /// its own savepoint. Results follow the input order and only return after settlement.
    /// PostgreSQL may defer an unavailable row (`None`); retry that job independently with
    /// `progress_batch`, which checks the live claim after acquiring the row lock.
    pub async fn progress_for_jobs(
        &self,
        batch: &[JobCheckpoints<'_>],
    ) -> JobResult<Vec<Option<JobResult<()>>>> {
        if batch.is_empty() || batch.len() > MAX_PAGE as usize {
            return Err(JobError::Invalid("invalid job checkpoint batch size"));
        }
        // Hold multiple job locks in one order, including across independent runtimes.
        let mut order: Vec<_> = batch.iter().enumerate().collect();
        order.sort_by_key(|(_, write)| {
            let key = &write.claim.snapshot.request.key;
            (&key.namespace, &key.command_id)
        });
        let tx = self.begin_metadata().await?;
        let result = async {
            let mut outcomes = vec![None; batch.len()];
            for (index, write) in order {
                let savepoint = tx.begin().await?;
                let claim = write.claim;
                let result = async {
                    if self.backend() == DbBackend::Postgres {
                        match Self::postgres_claim_live(&savepoint, claim, true).await? {
                            Some(true) => {}
                            Some(false) => return Err(JobError::LeaseLost),
                            None => return Ok(None),
                        }
                    } else {
                        self.guard_in_transaction(&savepoint, claim).await?;
                    }
                    self.progress_locked(&savepoint, claim, write.updates, Some(write.renew_ms))
                        .await?;
                    Ok(Some(()))
                }
                .await;
                outcomes[index] = match result {
                    Ok(Some(())) => {
                        savepoint.commit().await?;
                        Some(Ok(()))
                    }
                    Ok(None) => {
                        savepoint.rollback().await?;
                        None
                    }
                    Err(error) => {
                        savepoint
                            .rollback()
                            .await
                            .map_err(|rollback| JobError::Cleanup {
                                primary: std::sync::Arc::new(error.clone()),
                                cleanup: std::sync::Arc::new(rollback.into()),
                            })?;
                        Some(Err(error))
                    }
                };
            }
            Ok(outcomes)
        }
        .await;
        if let Ok(outcomes) = &result
            && !outcomes.iter().any(|entry| matches!(entry, Some(Ok(()))))
        {
            tx.rollback().await?;
            return result;
        }
        finish_quiet(tx, result).await
    }

    async fn progress_locked(
        &self,
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        updates: &[TransferCheckpoint],
        renew_ms: Option<u32>,
    ) -> JobResult<()> {
        if let Some(ms) = renew_ms {
            validate_lease(ms)?;
        }
        if updates.is_empty()
            || updates.len() > MAX_PAGE as usize
            || updates
                .iter()
                .any(|update| update.bytes > claim.snapshot.request.max_file_bytes)
        {
            return Err(JobError::Capacity);
        }
        let job = &claim.snapshot.request.key;
        let mut fresh = 0_i64;
        let mut retried = 0_i64;
        for update in updates {
            let bytes = update.bytes;
            let previous = read(tx, job, &update.target).await?;
            if bytes < previous.staged_bytes {
                return Err(JobError::Conflict);
            }
            let new = bytes.saturating_sub(previous.high_water_bytes) as i64;
            fresh = fresh.checked_add(new).ok_or(JobError::Capacity)?;
            retried = retried
                .checked_add((bytes - previous.staged_bytes) as i64 - new)
                .ok_or(JobError::Capacity)?;
            let changed = E::update_many()
                .col_expr(
                    C::HighWaterBytes,
                    Expr::val(std::cmp::max(bytes, previous.high_water_bytes) as i64),
                )
                .col_expr(C::StagedBytes, Expr::val(bytes as i64))
                .filter(target_key(job))
                .filter(C::TargetKey.eq(&update.target))
                .filter(C::StageName.eq(&update.stage))
                .filter(C::Intent.is_null())
                .filter(C::ItemId.is_null())
                .exec(tx)
                .await?;
            if changed.rows_affected != 1 {
                return Err(JobError::Conflict);
            }
        }
        use job::Column as J;
        let mut update = job::Entity::update_many()
            .col_expr(J::BytesDoneTotal, Expr::col(J::BytesDoneTotal).add(fresh))
            .col_expr(J::BytesRetried, Expr::col(J::BytesRetried).add(retried))
            .col_expr(J::Revision, Expr::col(J::Revision).add(1))
            .filter(job_key(job))
            .filter(J::BytesDoneTotal.lte(i64::MAX - fresh))
            .filter(J::BytesRetried.lte(i64::MAX - retried));
        if let Some(ms) = renew_ms {
            update = update.col_expr(
                J::LeaseUntilMs,
                super::store::now_ms(self.connection.get_database_backend()).add(i64::from(ms)),
            );
        }
        let updated = update.exec(tx).await?;
        if updated.rows_affected != 1 {
            return Err(JobError::Capacity);
        }
        Ok(())
    }

    pub async fn prepare(
        &self,
        claim: &JobClaim,
        key: &str,
        file: Option<ItemFile>,
    ) -> JobResult<TargetSnapshot> {
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            Self::prepare_locked(&tx, claim, key, file, FileProof::Staged).await
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn prepare_locked(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        key: &str,
        file: Option<ItemFile>,
        proof: FileProof<'_>,
    ) -> JobResult<TargetSnapshot> {
        let job = &claim.snapshot.request.key;
        let raw = E::find_by_id((
            job.namespace.clone(),
            job.command_id.clone(),
            key.to_owned(),
        ))
        .one(tx)
        .await?
        .ok_or(JobError::NotFound)?;
        let base: super::records::PublicationBase =
            decode(raw.publication_base.as_deref().ok_or(JobError::Invalid(
                "publication must be pinned before download",
            ))?)?;
        let mut previous = super::records::target(raw)?;
        if proof != FileProof::Staged
            && previous.source.size.is_none()
            && let Some(file) = &file
        {
            if file.size > claim.snapshot.request.max_file_bytes {
                return Err(JobError::FileSizeLimit {
                    observed: file.size,
                    limit: claim.snapshot.request.max_file_bytes,
                });
            }
            let mut resolved = previous.source.clone();
            resolved.size = Some(file.size);
            Self::count_resolved_size(tx, job, &previous.source, &resolved).await?;
            previous.source = resolved;
        }
        if let Some(file) = &file {
            weft_storage::items::publication::validate_publication_file(file)?;
        }
        let reused_from = match proof {
            FileProof::ReadyPublication(origin) => origin.cloned(),
            _ => None,
        };
        let intent = PublishIntent {
            digest: super::records::intent_digest(
                &previous.source,
                &previous.parent_item_id,
                &previous.name,
                &base,
                &file,
                reused_from.as_ref(),
            )?,
            reused_from,
            file,
        };
        if let Some(old) = &previous.intent {
            return if old == &intent {
                Ok(previous)
            } else {
                Err(JobError::Conflict)
            };
        }
        let valid = match &intent.file {
            Some(file) if !previous.source.directory && previous.source.size == Some(file.size) => {
                match proof {
                    FileProof::ReadyPublication(origin) => {
                        previous.stage_name = None;
                        previous.staged_bytes = 0;
                        origin.is_some() || base.file_at_version(&previous.source) == Some(file)
                    }
                    FileProof::Delivery(_) => previous.staged_bytes <= file.size,
                    FileProof::Staged | FileProof::VerifiedEof => {
                        previous.staged_bytes == file.size && previous.stage_name.is_some()
                    }
                }
            }
            None => previous.source.directory,
            _ => false,
        };
        if !valid {
            return Err(JobError::Invalid(
                "publication requires complete pinned bytes",
            ));
        }
        let mut update = E::update_many()
            .col_expr(C::Source, Expr::val(previous.source.encode_control()?))
            .col_expr(C::StageName, Expr::val(previous.stage_name))
            .col_expr(C::StagedBytes, Expr::val(previous.staged_bytes as i64))
            .col_expr(C::Intent, Expr::val(encode(&intent)?))
            .col_expr(
                C::FileHash,
                Expr::val(intent.file.as_ref().map(|file| file.hash.clone())),
            )
            .filter(target_key(job))
            .filter(C::TargetKey.eq(key));
        if let FileProof::Delivery(command) = proof {
            update = update.col_expr(C::DeliveryCommand, Expr::val(command));
        }
        update.exec(tx).await?;
        changed(tx, job).await?;
        read(tx, job, key).await
    }

    /// Persist the job's outstanding high-water marks, verified EOF and CAS intent together.
    /// The caller retains the CAS use guard until the publication settles.
    pub async fn prepare_with_progress(
        &self,
        claim: &JobClaim,
        key: &str,
        file: ItemFile,
        updates: &[TransferCheckpoint],
        lease_ms: u32,
    ) -> JobResult<(TargetSnapshot, bool)> {
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            if !updates.is_empty() {
                self.progress_locked(&tx, claim, updates, Some(lease_ms))
                    .await?;
            }
            let ready =
                weft_storage::file_lifecycle::has_ready_file_in(&tx, &file.hash, file.size).await?;
            let target =
                Self::prepare_locked(&tx, claim, key, Some(file), FileProof::VerifiedEof).await?;
            Ok((target, ready))
        }
        .await;
        finish(tx, result).await
    }

    /// The caller holds local CAS use and has opened the fixed manifest.
    pub(crate) async fn prepare_ready_publication(
        &self,
        claim: &JobClaim,
        key: &str,
        ready: super::ledger::ReadyPublication,
    ) -> JobResult<TargetSnapshot> {
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let file = &ready.file;
            if !weft_storage::file_lifecycle::has_ready_file_in(&tx, &file.hash, file.size).await? {
                return Err(JobError::Conflict);
            }
            if let Some(origin) = &ready.reused_from {
                super::ledger::pin_reused(&tx, claim, key, &ready, origin).await?;
            } else {
                Self::pin_in_transaction(&tx, claim, key, Some(file)).await?;
            }
            Self::prepare_locked(
                &tx,
                claim,
                key,
                Some(ready.file),
                FileProof::ReadyPublication(ready.reused_from.as_ref()),
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn sealed(
        &self,
        claim: &JobClaim,
        key: &str,
        hash: &str,
        size: u64,
    ) -> JobResult<()> {
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let job = &claim.snapshot.request.key;
            let target = read(&tx, job, key).await?;
            let file = target
                .intent
                .as_ref()
                .and_then(|v| v.file.as_ref())
                .ok_or(JobError::Schema)?;
            if file.hash != hash || file.size != size {
                return Err(JobError::SourceChanged);
            }
            E::update_many()
                .col_expr(C::Sealed, Expr::val(true))
                .filter(target_key(job))
                .filter(C::TargetKey.eq(key))
                .exec(&tx)
                .await?;
            changed(&tx, job).await
        }
        .await;
        finish(tx, result).await
    }
}

pub(super) async fn read(
    connection: &impl ConnectionTrait,
    key: &JobKey,
    target: &str,
) -> JobResult<TargetSnapshot> {
    read_with_base(connection, key, target)
        .await
        .map(|(target, _)| target)
}

pub(super) async fn read_with_base(
    connection: &impl ConnectionTrait,
    key: &JobKey,
    target: &str,
) -> JobResult<(TargetSnapshot, Option<super::records::PublicationBase>)> {
    E::find_by_id((
        key.namespace.clone(),
        key.command_id.clone(),
        target.to_owned(),
    ))
    .one(connection)
    .await?
    .ok_or(JobError::NotFound)
    .and_then(super::records::target_with_base)
}

async fn insert(
    tx: &DatabaseTransaction,
    key: &JobKey,
    source: &SourceTarget,
    parent: Option<&str>,
    name: &str,
) -> JobResult<(TargetSnapshot, bool)> {
    let id = source.key();
    let inserted = E::insert_many([new_target(key, &id, source, parent, name)?])
        .on_conflict(target_conflict())
        .exec_with_returning(tx)
        .await?;
    match inserted.into_iter().next() {
        Some(row) => Ok((super::records::target(row)?, true)),
        None => {
            let previous = read(tx, key, &id).await?;
            previous.source.check_resolution(source)?;
            Ok((previous, false))
        }
    }
}

fn validate_stage(name: &str) -> JobResult<()> {
    if name.is_empty()
        || name.len() > 160
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
    {
        return Err(JobError::Invalid("invalid staging file name"));
    }
    Ok(())
}

fn target_conflict() -> OnConflict {
    OnConflict::columns([C::Namespace, C::CommandId, C::TargetKey])
        .do_nothing()
        .to_owned()
}

fn new_target(
    key: &JobKey,
    id: &str,
    source: &SourceTarget,
    parent: Option<&str>,
    name: &str,
) -> JobResult<target::ActiveModel> {
    validate_name(name)?;
    Ok(target::ActiveModel {
        namespace: Set(key.namespace.clone()),
        command_id: Set(key.command_id.clone()),
        target_key: Set(id.to_owned()),
        source: Set(source.encode_control()?),
        parent_item_id: Set(parent.map(str::to_owned)),
        name: Set(name.to_owned()),
        directory: Set(source.directory),
        projectable: Set(source.is_projectable()),
        cursor: Set(Vec::new()),
        enumerated: Set(false),
        item_id: Set(None),
        edge_id: Set(None),
        stage_name: Set(None),
        staged_bytes: Set(0),
        high_water_bytes: Set(0),
        intent: Set(None),
        file_hash: Set(None),
        publication: Set(None),
        final_plan: Set(None),
        publication_base: Set(None),
        sealed: Set(false),
        projected: Set(false),
        excluded: Set(false),
        failure: Set(None),
        checkpoint_position: Set(None),
        checkpoint_before: Set(None),
        delivery_command: Set(None),
    })
}

async fn count_discoveries(
    tx: &DatabaseTransaction,
    key: &JobKey,
    entries: &[TargetSnapshot],
    placements: u64,
    finished_directory: bool,
) -> JobResult<()> {
    use job::Column as J;
    let targets = entries.len() as i64;
    let files = entries.iter().filter(|target| !target.source.directory);
    let mut known_bytes = 0_i64;
    let mut files_known = 0_i64;
    let mut unknown_sizes = 0_i64;
    for file in files {
        files_known += 1;
        match file.source.size {
            Some(size) => {
                known_bytes = known_bytes
                    .checked_add(size as i64)
                    .ok_or(JobError::Capacity)?
            }
            None => unknown_sizes += 1,
        }
    }
    let directories = targets - files_known - i64::from(finished_directory);
    let updated = job::Entity::update_many()
        .col_expr(J::Targets, Expr::col(J::Targets).add(targets))
        .col_expr(
            J::Placements,
            Expr::col(J::Placements).add(placements as i64),
        )
        .col_expr(J::KnownBytes, Expr::col(J::KnownBytes).add(known_bytes))
        .col_expr(J::FilesKnown, Expr::col(J::FilesKnown).add(files_known))
        .col_expr(
            J::FilesWithoutSize,
            Expr::col(J::FilesWithoutSize).add(unknown_sizes),
        )
        .col_expr(
            J::DirectoriesPending,
            Expr::col(J::DirectoriesPending).add(directories),
        )
        .col_expr(J::Revision, Expr::col(J::Revision).add(1))
        .filter(job_key(key))
        .filter(J::Targets.lte(MAX_TARGETS as i64 - targets))
        .filter(J::Placements.lte((MAX_TARGETS - placements) as i64))
        .filter(J::KnownBytes.lte(i64::MAX - known_bytes))
        .exec(tx)
        .await?;
    if updated.rows_affected != 1 {
        return Err(JobError::Capacity);
    }
    Ok(())
}

impl SourceTarget {
    pub(crate) fn check_resolution(&self, next: &Self) -> JobResult<()> {
        if self.id != next.id
            || self.directory != next.directory
            || (!self.version.is_empty()
                && !next.version.is_empty()
                && self.version != next.version)
            || self.size.zip(next.size).is_some_and(|(a, b)| a != b)
        {
            return Err(JobError::SourceChanged);
        }
        Ok(())
    }
}
