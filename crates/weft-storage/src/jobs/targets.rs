use super::{
    entities::{job, placement, target},
    store::{changed, finish, job_key, target_key},
    types::{decode, encode, validate_name, validate_uuid},
    *,
};
use crate::items::ItemMutationResult;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder,
    QuerySelect, Set,
    sea_query::{Expr, ExprTrait, OnConflict},
};
use target::{Column as C, Entity as E};

impl JobStore {
    /// Used only while holding the node's exclusive staging-directory lock.
    /// Published or withdrawn import scratch files are not pending dirty data.
    pub async fn stage_recoverable(&self, name: &str) -> JobResult<bool> {
        let Some(row) = E::find()
            .filter(C::StageName.eq(name))
            .one(&self.connection)
            .await?
        else {
            return Ok(false);
        };
        if row.item_id.is_some() {
            return Ok(false);
        }
        let job = self
            .query(&JobKey {
                namespace: row.namespace,
                command_id: row.command_id,
            })
            .await?;
        Ok(job.state != JobState::Cancelled)
    }

    pub async fn target(&self, key: &JobKey, source_key: &str) -> JobResult<TargetSnapshot> {
        key.validate()?;
        read(&self.connection, key, source_key).await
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
            .map(snapshot)
            .collect()
    }

    /// Indexed work queries load one bounded record, never the whole catalog.
    pub async fn next_target(&self, key: &JobKey) -> JobResult<Option<TargetSnapshot>> {
        let pending = E::find()
            .filter(target_key(key))
            .filter(C::ItemId.is_null())
            .order_by_asc(C::TargetKey)
            .one(&self.connection)
            .await?;
        if let Some(row) = pending {
            return Ok(Some(snapshot(row)?));
        }
        E::find()
            .filter(target_key(key))
            .filter(C::Directory.eq(true))
            .filter(C::Enumerated.eq(false))
            .order_by_asc(C::TargetKey)
            .one(&self.connection)
            .await?
            .map(snapshot)
            .transpose()
    }

    pub async fn record_root(
        &self,
        claim: &JobClaim,
        source: SourceTarget,
    ) -> JobResult<TargetSnapshot> {
        source.validate()?;
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let request = &claim.snapshot().request;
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
            let target = insert(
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
            changed(&tx, &request.key).await?;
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
        next: Vec<u8>,
        sources: &[SourceTarget],
    ) -> JobResult<()> {
        if sources.len() > MAX_PAGE as usize
            || next.len() > MAX_CONTROL_BYTES
            || (!next.is_empty() && next == cursor)
        {
            return Err(JobError::Invalid("invalid discovery page"));
        }
        for source in sources {
            source.validate()?;
        }
        // Direct native callers have the same aggregate page budget as the
        // SDK path; bounded record count alone does not bound all strings.
        let _ = encode(&sources)?;
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let key = &claim.snapshot.request.key;
            let parent = read(&tx, key, directory).await?;
            if !parent.source.directory || parent.enumerated || parent.cursor != cursor {
                return Err(JobError::Conflict);
            }
            let parent_id = parent.item_id.ok_or(JobError::Schema)?;
            for source in sources {
                let child = insert(&tx, key, source, Some(&parent_id), &source.name).await?;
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
                    intent: Set(None),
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
                if inserted != 0 {
                    let counted = job::Entity::update_many()
                        .col_expr(
                            job::Column::Placements,
                            Expr::col(job::Column::Placements).add(1),
                        )
                        .filter(job_key(key))
                        .filter(job::Column::Placements.lt(MAX_TARGETS as i64))
                        .exec(&tx)
                        .await?;
                    if counted.rows_affected != 1 {
                        return Err(JobError::Capacity);
                    }
                }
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
            E::update_many()
                .col_expr(C::Enumerated, Expr::val(next.is_empty()))
                .col_expr(C::Cursor, Expr::val(next))
                .filter(target_key(key))
                .filter(C::TargetKey.eq(directory))
                .exec(&tx)
                .await?;
            changed(&tx, key).await
        }
        .await;
        finish(tx, result).await
    }

    /// Refreshing a download URL cannot change the content pinned by discovery
    /// or the first resolution. Provider metadata/credentials are not retained.
    pub async fn resolved(
        &self,
        claim: &JobClaim,
        key: &str,
        source: SourceTarget,
    ) -> JobResult<TargetSnapshot> {
        source.validate()?;
        if !source.directory && (source.version.is_empty() || source.size.is_none()) {
            return Err(JobError::Invalid("resolved file requires version and size"));
        }
        if source
            .size
            .is_some_and(|size| size > claim.snapshot.request.max_file_bytes)
        {
            return Err(JobError::Capacity);
        }
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let job = &claim.snapshot.request.key;
            let previous = read(&tx, job, key).await?;
            same_source(&previous.source, &source)?;
            E::update_many()
                .col_expr(C::Source, Expr::val(encode(&source)?))
                .filter(target_key(job))
                .filter(C::TargetKey.eq(key))
                .exec(&tx)
                .await?;
            changed(&tx, job).await?;
            read(&tx, job, key).await
        }
        .await;
        finish(tx, result).await
    }

    /// An unsealed transfer restarts from zero in its new attempt's private
    /// file. A prepared intent is immutable and must instead be recovered.
    pub async fn start_staging(&self, claim: &JobClaim, key: &str, name: &str) -> JobResult<()> {
        if name.is_empty()
            || name.len() > 160
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
        {
            return Err(JobError::Invalid("invalid staging file name"));
        }
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let changed_row = E::update_many()
                .col_expr(C::StageName, Expr::val(name))
                .col_expr(C::StagedBytes, Expr::val(0_i64))
                .filter(target_key(&claim.snapshot.request.key))
                .filter(C::TargetKey.eq(key))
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
        if bytes > claim.snapshot.request.max_file_bytes {
            return Err(JobError::Capacity);
        }
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let changed_row = E::update_many()
                .col_expr(C::StagedBytes, Expr::val(bytes as i64))
                .filter(target_key(&claim.snapshot.request.key))
                .filter(C::TargetKey.eq(key))
                .filter(C::StageName.eq(stage))
                .filter(C::StagedBytes.lte(bytes as i64))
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

    pub async fn prepare(
        &self,
        claim: &JobClaim,
        key: &str,
        intent: PublishIntent,
    ) -> JobResult<TargetSnapshot> {
        intent.validate()?;
        let tx = self.begin().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            let job = &claim.snapshot.request.key;
            let previous = read(&tx, job, key).await?;
            if let Some(old) = &previous.intent {
                return if old == &intent {
                    Ok(previous)
                } else {
                    Err(JobError::Conflict)
                };
            }
            match &intent.file {
                Some(file)
                    if !previous.source.directory
                        && previous.source.size == Some(file.size)
                        && previous.staged_bytes == file.size
                        && previous.stage_name.is_some() => {}
                None if previous.source.directory => {}
                _ => {
                    return Err(JobError::Invalid(
                        "publication requires complete pinned bytes",
                    ));
                }
            }
            E::update_many()
                .col_expr(C::Intent, Expr::val(encode(&intent)?))
                .filter(target_key(job))
                .filter(C::TargetKey.eq(key))
                .exec(&tx)
                .await?;
            changed(&tx, job).await?;
            read(&tx, job, key).await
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
        let tx = self.begin().await?;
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

    /// Call after Item mutation and its Ready fact, on the very same guarded
    /// transaction. A lost commit response replays the fixed Item command and
    /// its original mapping; a stale claim cannot perform this post-write.
    pub async fn finish_target_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        key: &str,
        intent_digest: &str,
        result: &ItemMutationResult,
    ) -> JobResult<()> {
        self.guard_in_transaction(tx, claim).await?;
        let job = &claim.snapshot.request.key;
        let target = read(tx, job, key).await?;
        let intent = target.intent.as_ref().ok_or(JobError::Schema)?;
        if intent.digest != intent_digest
            || !result.receipt.durable
            || !result.receipt.applied
            || (intent.file.is_some() && !target.sealed)
        {
            return Err(JobError::Conflict);
        }
        let item = result.created_items.get("item").ok_or(JobError::Schema)?;
        validate_uuid(item)?;
        let edge = if target.parent_item_id.is_some() {
            let edge = result.created_edges.get("entry").ok_or(JobError::Schema)?;
            validate_uuid(edge)?;
            Some(edge.clone())
        } else {
            None
        };
        if let Some(previous) = target.item_id {
            return if previous == *item && target.edge_id == edge {
                Ok(())
            } else {
                Err(JobError::Conflict)
            };
        }
        E::update_many()
            .col_expr(C::ItemId, Expr::val(item.clone()))
            .col_expr(C::EdgeId, Expr::val(edge))
            .filter(target_key(job))
            .filter(C::TargetKey.eq(key))
            .exec(tx)
            .await?;
        if let Some(file) = &intent.file {
            let counted = job::Entity::update_many()
                .col_expr(
                    job::Column::PublishedFiles,
                    Expr::col(job::Column::PublishedFiles).add(1),
                )
                .col_expr(
                    job::Column::PublishedBytes,
                    Expr::col(job::Column::PublishedBytes).add(file.size as i64),
                )
                .filter(job_key(job))
                .filter(job::Column::PublishedBytes.lte(i64::MAX - file.size as i64))
                .exec(tx)
                .await?;
            if counted.rows_affected != 1 {
                return Err(JobError::Capacity);
            }
        }
        changed(tx, job).await
    }
}

pub(super) async fn read(
    connection: &impl ConnectionTrait,
    key: &JobKey,
    target: &str,
) -> JobResult<TargetSnapshot> {
    E::find_by_id((
        key.namespace.clone(),
        key.command_id.clone(),
        target.to_owned(),
    ))
    .one(connection)
    .await?
    .ok_or(JobError::NotFound)
    .and_then(snapshot)
}

async fn insert(
    tx: &DatabaseTransaction,
    key: &JobKey,
    source: &SourceTarget,
    parent: Option<&str>,
    name: &str,
) -> JobResult<TargetSnapshot> {
    validate_name(name)?;
    let id = source.key();
    let inserted = E::insert(target::ActiveModel {
        namespace: Set(key.namespace.clone()),
        command_id: Set(key.command_id.clone()),
        target_key: Set(id.clone()),
        source: Set(encode(source)?),
        parent_item_id: Set(parent.map(str::to_owned)),
        name: Set(name.to_owned()),
        directory: Set(source.directory),
        cursor: Set(Vec::new()),
        enumerated: Set(false),
        item_id: Set(None),
        edge_id: Set(None),
        stage_name: Set(None),
        staged_bytes: Set(0),
        intent: Set(None),
        sealed: Set(false),
    })
    .on_conflict(
        OnConflict::columns([C::Namespace, C::CommandId, C::TargetKey])
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    if inserted != 0 {
        let count = job::Entity::update_many()
            .col_expr(job::Column::Targets, Expr::col(job::Column::Targets).add(1))
            .filter(job_key(key))
            .filter(job::Column::Targets.lt(MAX_TARGETS as i64))
            .exec(tx)
            .await?;
        if count.rows_affected != 1 {
            return Err(JobError::Capacity);
        }
    }
    let value = read(tx, key, &id).await?;
    same_source(&value.source, source)?;
    Ok(value)
}

fn same_source(previous: &SourceTarget, next: &SourceTarget) -> JobResult<()> {
    if previous.id != next.id
        || previous.directory != next.directory
        || (!previous.version.is_empty()
            && !next.version.is_empty()
            && previous.version != next.version)
        || previous.size.zip(next.size).is_some_and(|(a, b)| a != b)
    {
        return Err(JobError::SourceChanged);
    }
    Ok(())
}

fn snapshot(row: target::Model) -> JobResult<TargetSnapshot> {
    let source: SourceTarget = decode(&row.source)?;
    source.validate()?;
    if source.key() != row.target_key
        || source.directory != row.directory
        || row.staged_bytes < 0
        || row.cursor.len() > MAX_CONTROL_BYTES
    {
        return Err(JobError::Schema);
    }
    let intent: Option<PublishIntent> = row.intent.as_deref().map(decode).transpose()?;
    if let Some(intent) = &intent {
        intent.validate()?;
    }
    Ok(TargetSnapshot {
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
        intent,
        sealed: row.sealed,
    })
}
