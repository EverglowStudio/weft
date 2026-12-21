use super::{
    entities::{object, publication_placement, scope, target},
    publication::FIRST_PUBLISHED_AT_MS,
    records::{self, PublicationBase},
    store::{changed, finish},
    types::{decode, encode},
    *,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    QueryFilter, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, OnConflict},
};
use std::collections::{BTreeMap, BTreeSet};
use weft_core::files::{FileError, FileStore};
use weft_storage::{
    Store,
    items::{
        DIRECTORY_TYPE, ItemContentKind, ItemFile, ItemSpaceKey, LocalFileStatus,
        publication::{
            lock_existing_publication_space, publication_item, validate_publication_file,
        },
    },
};

pub(super) fn reference(request: &SubmitJob, key: &str) -> PublicationRef {
    PublicationRef {
        namespace: request.key.namespace.clone(),
        publication_scope: request.publication_scope.clone(),
        target_key: key.to_owned(),
    }
}
/// The scope row also serializes absent-object/placement insertion on PostgreSQL.
/// No code takes an Item space lock before acquiring this row.
pub(super) async fn lock_scope(tx: &DatabaseTransaction, request: &SubmitJob) -> JobResult<()> {
    lock_scope_fields(
        tx,
        &request.key.namespace,
        &request.publication_scope,
        &request.plugin_id,
        &request.target_node,
        &request.space,
    )
    .await
}

async fn lock_scope_fields(
    tx: &DatabaseTransaction,
    namespace: &str,
    publication_scope: &str,
    plugin_id: &str,
    target_node: &str,
    space: &weft_storage::items::ItemSpaceKey,
) -> JobResult<()> {
    let mut query = scope::Entity::find_by_id((namespace.to_owned(), publication_scope.to_owned()));
    if tx.get_database_backend() == DbBackend::Postgres {
        query = query.lock_exclusive();
    }
    let row = query.one(tx).await?.ok_or(JobError::Schema)?;
    validate_scope_fields(&row, plugin_id, target_node, space)
}

/// Admission creates the scope before any worker can claim the job. Competing
/// admissions of the same scope serialize on its unique key.
pub(super) async fn ensure_scope(tx: &DatabaseTransaction, request: &SubmitJob) -> JobResult<()> {
    ensure_publication_scope(
        tx,
        &request.key.namespace,
        &request.publication_scope,
        &request.plugin_id,
        &request.target_node,
        &request.space,
    )
    .await
}

pub(super) async fn ensure_publication_scope(
    tx: &DatabaseTransaction,
    namespace: &str,
    publication_scope: &str,
    plugin_id: &str,
    target_node: &str,
    space: &weft_storage::items::ItemSpaceKey,
) -> JobResult<()> {
    use scope::{Column as C, Entity as E};
    let row = E::insert(scope::ActiveModel {
        namespace: Set(namespace.to_owned()),
        publication_scope: Set(publication_scope.to_owned()),
        plugin_id: Set(plugin_id.to_owned()),
        target_node: Set(target_node.to_owned()),
        app_id: Set(space.app_id.clone()),
        workspace_id: Set(space.workspace_id.clone()),
    })
    .on_conflict(
        OnConflict::columns([C::Namespace, C::PublicationScope])
            .value(C::PluginId, Expr::col((E, C::PluginId)))
            .to_owned(),
    )
    .exec_with_returning(tx)
    .await?;
    validate_scope_fields(&row, plugin_id, target_node, space)
}

pub(super) fn validate_scope_fields(
    row: &scope::Model,
    plugin: &str,
    node: &str,
    space: &weft_storage::items::ItemSpaceKey,
) -> JobResult<()> {
    if row.plugin_id != plugin
        || row.target_node != node
        || row.app_id != space.app_id
        || row.workspace_id != space.workspace_id
    {
        return Err(JobError::Conflict);
    }
    Ok(())
}
pub(super) async fn object_row(
    connection: &impl ConnectionTrait,
    r: &PublicationRef,
) -> JobResult<Option<object::Model>> {
    Ok(object::Entity::find_by_id((
        r.namespace.clone(),
        r.publication_scope.clone(),
        r.target_key.clone(),
    ))
    .one(connection)
    .await?)
}
pub(super) async fn placement_row(
    tx: &DatabaseTransaction,
    r: &PublicationRef,
    parent: &str,
) -> JobResult<Option<publication_placement::Model>> {
    Ok(publication_placement::Entity::find_by_id((
        r.namespace.clone(),
        r.publication_scope.clone(),
        parent.to_owned(),
        r.target_key.clone(),
    ))
    .one(tx)
    .await?)
}
#[derive(PartialEq, Eq)]
pub(crate) struct ReadyPublication {
    pub(crate) file: ItemFile,
    pub(crate) reused_from: Option<PublicationRef>,
}

// Read only. A candidate is evidence for bytes, never a replacement for
// the request's own scope, target, publication base or ownership check.
async fn reusable_candidate(
    tx: &DatabaseTransaction,
    request: &SubmitJob,
    target: &TargetSnapshot,
    reuse: TargetReuse,
) -> JobResult<Option<ReadyPublication>> {
    let source = &target.source;
    if source.version.is_empty() || (reuse.key)(request, source)?.is_none() {
        return Ok(None);
    }
    let mut refs = (reuse.candidates)(tx, request, source).await?;
    if refs.len() > 128 {
        return Ok(None);
    }
    refs.sort_unstable_by(|a, b| {
        (&a.publication_scope, &a.target_key).cmp(&(&b.publication_scope, &b.target_key))
    });
    refs.dedup();
    let local = reference(request, &target.key);
    let mut found: Option<ReadyPublication> = None;
    for candidate in refs {
        if candidate.namespace != request.key.namespace || candidate == local {
            continue;
        }
        candidate.validate()?;
        let Some(binding) = scope::Entity::find_by_id((
            candidate.namespace.clone(),
            candidate.publication_scope.clone(),
        ))
        .one(tx)
        .await?
        else {
            continue;
        };
        if validate_scope_fields(
            &binding,
            &request.plugin_id,
            &request.target_node,
            &request.space,
        )
        .is_err()
        {
            continue;
        }
        let Some(row) = object_row(tx, &candidate).await? else {
            continue;
        };
        let (object, _) = records::object(&row)?;
        if object.source_version != source.version || object.kind != ItemContentKind::File {
            continue;
        }
        let file = object.file.ok_or(JobError::Schema)?;
        if source.size.is_some_and(|size| size != file.size)
            || found
                .as_ref()
                .is_some_and(|prior| prior.file.hash != file.hash || prior.file.size != file.size)
        {
            // Conflicting same-version evidence must not depend on query order.
            return Ok(None);
        }
        found.get_or_insert(ReadyPublication {
            file,
            reused_from: Some(candidate),
        });
    }
    Ok(found)
}

/// Recheck the host's decision and the source ledger after opening the CAS
/// manifest. Lock both bindings in lexical order, before any Item space lock.
pub(super) async fn pin_reused(
    tx: &DatabaseTransaction,
    claim: &JobClaim,
    key: &str,
    ready: &ReadyPublication,
    origin: &PublicationRef,
) -> JobResult<()> {
    let request = &claim.snapshot.request;
    let reuse = claim
        .exclusion
        .and_then(|policy| policy.reuse)
        .ok_or(JobError::Conflict)?;
    if origin.namespace != request.key.namespace {
        return Err(JobError::Conflict);
    }
    if request.publication_scope < origin.publication_scope {
        lock_scope(tx, request).await?;
    }
    lock_scope_fields(
        tx,
        &origin.namespace,
        &origin.publication_scope,
        &request.plugin_id,
        &request.target_node,
        &request.space,
    )
    .await?;
    let (target, base) = JobStore::pin_in_transaction(tx, claim, key, None).await?;
    if base.file_at_version(&target.source).is_some()
        || reusable_candidate(tx, request, &target, reuse)
            .await?
            .as_ref()
            != Some(ready)
    {
        return Err(JobError::Conflict);
    }
    Ok(())
}

impl JobStore {
    pub async fn publication_object(
        &self,
        reference: &PublicationRef,
    ) -> JobResult<Option<PublicationObject>> {
        reference.validate()?;
        object_row(&self.connection, reference)
            .await?
            .map(|r| records::object(&r).map(|(o, _)| o))
            .transpose()
    }
    /// Pin the pre-download ledger. An absent pin can bind only the matching first
    /// publication, under the same guard used to reuse its Ready bytes.
    pub async fn pin_publication(&self, claim: &JobClaim, target_key: &str) -> JobResult<()> {
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            Self::pin_in_transaction(&tx, claim, target_key, None)
                .await
                .map(|_| ())
        }
        .await;
        finish(tx, result).await
    }
    pub(super) async fn pin_in_transaction(
        tx: &DatabaseTransaction,
        claim: &JobClaim,
        target_key: &str,
        ready: Option<&weft_storage::items::ItemFile>,
    ) -> JobResult<(TargetSnapshot, PublicationBase)> {
        let request = &claim.snapshot.request;
        lock_scope(tx, request).await?;
        let id = (
            request.key.namespace.clone(),
            request.key.command_id.clone(),
            target_key.to_owned(),
        );
        let raw = target::Entity::find_by_id(id)
            .one(tx)
            .await?
            .ok_or(JobError::NotFound)?;
        let value = records::target(raw.clone())?;
        if value.excluded {
            return Err(JobError::Conflict);
        }
        if let Some(bytes) = &raw.publication_base {
            let pin: PublicationBase = decode(bytes)?;
            if ready.is_none() || pin != PublicationBase::Absent {
                if ready.is_some() && pin.file_at_version(&value.source) != ready {
                    return Err(JobError::Conflict);
                }
                return Ok((value, pin));
            }
        }
        if value.intent.is_some() || value.item_id.is_some() {
            return Err(JobError::Schema);
        }
        let base = match object_row(tx, &reference(request, target_key)).await? {
            None => PublicationBase::Absent,
            Some(row) => {
                if row.canonical_id != value.source.id {
                    return Err(JobError::Conflict);
                }
                let (object, baseline) = records::object(&row)?;
                if (object.kind == ItemContentKind::Metadata) != value.source.directory {
                    return Err(JobError::Conflict);
                }
                PublicationBase::Existing {
                    object: Box::new(object),
                    baseline: Box::new(baseline),
                }
            }
        };
        if ready.is_some()
            && (base.file_at_version(&value.source) != ready
                || (raw.publication_base.is_some()
                    && !matches!(&base, PublicationBase::Existing { object, .. } if object.revision == 1)))
        {
            return Err(JobError::Conflict);
        }
        if raw.publication_base.is_some()
            && !(matches!(&base, PublicationBase::Existing { object, .. } if object.revision == 1)
                && base.file_at_version(&value.source) == ready)
        {
            return Err(JobError::Conflict);
        }
        target::Entity::update_many()
            .col_expr(target::Column::PublicationBase, Expr::val(encode(&base)?))
            .filter(super::store::target_key(&request.key))
            .filter(target::Column::TargetKey.eq(target_key))
            .exec(tx)
            .await?;
        changed(tx, &request.key).await?;
        Ok((value, base))
    }

    pub(crate) async fn ready_publication_file(
        &self,
        claim: &JobClaim,
        target: &TargetSnapshot,
    ) -> JobResult<Option<ReadyPublication>> {
        let request = &claim.snapshot.request;
        let local = reference(request, &target.key);
        let ready = if let Some(object) = self.publication_object(&local).await?
            && object.source_version == target.source.version
        {
            let file = object.file.ok_or(JobError::SourceChanged)?;
            if target.source.size.is_some_and(|size| size != file.size) {
                return Err(JobError::SourceChanged);
            }
            ReadyPublication {
                file,
                reused_from: None,
            }
        } else {
            let Some(reuse) = claim.exclusion.and_then(|policy| policy.reuse) else {
                return Ok(None);
            };
            let tx = self.connection.begin().await?;
            let result = reusable_candidate(&tx, request, target, reuse).await;
            let Some(candidate) = store::finish_quiet(tx, result).await? else {
                return Ok(None);
            };
            candidate
        };
        let file = &ready.file;
        if file.size > request.max_file_bytes {
            return Err(JobError::FileSizeLimit {
                observed: file.size,
                limit: request.max_file_bytes,
            });
        }
        let available = weft_storage::file_lifecycle::has_ready_file_in(
            &self.connection,
            &file.hash,
            file.size,
        )
        .await?;
        Ok(available.then_some(ready))
    }

    /// Register offline version pins into the publication ledger under this store's
    /// reference fence. Enforces exact scope binding, alive `ItemContentKind::File`
    /// identity, and a verified local `Ready` fact for every inserted entry.
    pub async fn register_offline_version_pins(
        &self,
        entries: &[OfflineVersionPinEntry],
    ) -> JobResult<OfflineVersionPinReport> {
        if entries.is_empty() {
            return Ok(OfflineVersionPinReport::default());
        }
        let tx = self.begin_reference_write().await?;
        let result = Self::register_offline_version_pins_in_transaction(&tx, entries).await;
        finish(tx, result).await
    }

    /// Register offline version pins while holding shared CAS use and verifying
    /// each candidate blob's physical CAS manifest on disk before committing SQL.
    pub async fn register_offline_version_pins_verified(
        &self,
        files: &FileStore,
        entries: &[OfflineVersionPinEntry],
    ) -> JobResult<OfflineVersionPinReport> {
        if entries.is_empty() {
            return Ok(OfflineVersionPinReport::default());
        }
        if entries.len() > MAX_OFFLINE_VERSION_PIN_BATCH {
            return Err(JobError::Invalid("offline version pin batch exceeds limit"));
        }
        let validated = validate_offline_pin_batch(entries)?;
        let cas_store = files.clone();
        let file_use = files
            .acquire_use()
            .map_err(|_| JobError::Invalid("CAS store unavailable for offline version pins"))?;
        let unique_blobs: Vec<(String, u64)> = validated
            .iter()
            .map(|(entry, _)| (entry.file_hash.clone(), entry.file_size))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let cas_checks = tokio::task::spawn_blocking(move || {
            let mut results = BTreeMap::new();
            for (hash, size) in unique_blobs {
                let status = match cas_store.open_reader(&hash) {
                    Ok(reader) => {
                        let ok = reader.manifest().hash == hash && reader.manifest().size == size;
                        drop(reader);
                        if ok {
                            CasPinCheck::Ready
                        } else {
                            CasPinCheck::Conflict
                        }
                    }
                    Err(FileError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
                        CasPinCheck::NotReady
                    }
                    Err(_) => return Err(JobError::Invalid("CAS verification failed")),
                };
                results.insert((hash, size), status);
            }
            Ok::<_, JobError>(results)
        })
        .await
        .map_err(|_| JobError::Invalid("CAS verification task stopped"))??;
        let tx = self.begin_reference_write().await?;
        let result = register_offline_version_pins_inner(&tx, &validated, Some(&cas_checks)).await;
        let report = finish(tx, result).await;
        drop(file_use);
        report
    }

    /// Register offline version pins inside a caller-owned transaction that already
    /// holds the file-lifecycle fence.
    pub async fn register_offline_version_pins_in_transaction(
        tx: &DatabaseTransaction,
        entries: &[OfflineVersionPinEntry],
    ) -> JobResult<OfflineVersionPinReport> {
        if entries.is_empty() {
            return Ok(OfflineVersionPinReport::default());
        }
        if entries.len() > MAX_OFFLINE_VERSION_PIN_BATCH {
            return Err(JobError::Invalid("offline version pin batch exceeds limit"));
        }
        let validated = validate_offline_pin_batch(entries)?;
        register_offline_version_pins_inner(tx, &validated, None).await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CasPinCheck {
    Ready,
    NotReady,
    Conflict,
}

fn validate_offline_pin_batch(
    entries: &[OfflineVersionPinEntry],
) -> JobResult<Vec<(&OfflineVersionPinEntry, String)>> {
    let mut validated = Vec::with_capacity(entries.len());
    let mut batch_scopes: BTreeMap<(&str, &str), &OfflineVersionPinScope> = BTreeMap::new();
    for entry in entries {
        let target_key = entry.validate()?;
        let scope_key = (
            entry.scope.namespace.as_str(),
            entry.scope.publication_scope.as_str(),
        );
        if let Some(previous) = batch_scopes.insert(scope_key, &entry.scope)
            && previous != &entry.scope
        {
            return Err(JobError::Conflict);
        }
        validated.push((entry, target_key));
    }
    Ok(validated)
}

fn classify_existing_pin(
    existing_row: &object::Model,
    entry: &OfflineVersionPinEntry,
) -> JobResult<OfflineVersionPinOutcome> {
    let (existing, _) = records::object(existing_row)?;
    let matches = existing_row.canonical_id == entry.canonical_id
        && existing.item_id == entry.item_id
        && existing.source_version == entry.version_pin
        && existing.kind == ItemContentKind::File
        && existing
            .file
            .as_ref()
            .is_some_and(|file| file.hash == entry.file_hash && file.size == entry.file_size);
    Ok(if matches {
        OfflineVersionPinOutcome::AlreadyPresent
    } else {
        OfflineVersionPinOutcome::ConflictDifferentHash
    })
}

async fn item_bound_in_space(
    tx: &DatabaseTransaction,
    space: &ItemSpaceKey,
    item_id: &str,
) -> JobResult<bool> {
    let rows = object::Entity::find()
        .select_only()
        .columns([object::Column::Namespace, object::Column::PublicationScope])
        .filter(object::Column::ItemId.eq(item_id))
        .into_tuple::<(String, String)>()
        .all(tx)
        .await?;
    for (namespace, publication_scope) in rows {
        if let Some(scope_row) = scope::Entity::find_by_id((namespace, publication_scope))
            .one(tx)
            .await?
            && scope_row.app_id == space.app_id
            && scope_row.workspace_id == space.workspace_id
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn register_offline_version_pins_inner(
    tx: &DatabaseTransaction,
    entries: &[(&OfflineVersionPinEntry, String)],
    cas_checks: Option<&BTreeMap<(String, u64), CasPinCheck>>,
) -> JobResult<OfflineVersionPinReport> {
    let local_node = Store::identity_in(tx).await.map_err(|_| JobError::Schema)?;
    // Collect unique scopes in canonical (namespace, publication_scope) order.
    let mut ordered_scopes: BTreeMap<(&str, &str), &OfflineVersionPinScope> = BTreeMap::new();
    for &(entry, _) in entries {
        if entry.scope.target_node != local_node {
            return Err(JobError::Conflict);
        }
        ordered_scopes.insert(
            (
                entry.scope.namespace.as_str(),
                entry.scope.publication_scope.as_str(),
            ),
            &entry.scope,
        );
    }

    // Lock and validate every scope in canonical order BEFORE classifying any
    // publication object (prevents PostgreSQL READ COMMITTED cross-workspace
    // classification and multi-scope deadlocks).
    let mut ordered_spaces: BTreeSet<&ItemSpaceKey> = BTreeSet::new();
    for scope_binding in ordered_scopes.values() {
        ensure_publication_scope(
            tx,
            &scope_binding.namespace,
            &scope_binding.publication_scope,
            &scope_binding.plugin_id,
            &scope_binding.target_node,
            &scope_binding.space,
        )
        .await?;
        lock_scope_fields(
            tx,
            &scope_binding.namespace,
            &scope_binding.publication_scope,
            &scope_binding.plugin_id,
            &scope_binding.target_node,
            &scope_binding.space,
        )
        .await?;
        ordered_spaces.insert(&scope_binding.space);
    }

    // Lock and validate every existing Item space in canonical (app_id, workspace_id)
    // order (strictly after publication scope locks). Any space fenced with
    // `rebuild_required` fails immediately with `JobError::Item(ItemError::RebuildRequired)`.
    let mut existing_spaces: BTreeSet<&ItemSpaceKey> = BTreeSet::new();
    for space in ordered_spaces {
        if lock_existing_publication_space(tx, space).await?.is_some() {
            existing_spaces.insert(space);
        }
    }

    let mut report = OfflineVersionPinReport {
        outcomes: Vec::with_capacity(entries.len()),
        ..Default::default()
    };

    for &(entry, ref target_key) in entries {
        let reference = PublicationRef {
            namespace: entry.scope.namespace.clone(),
            publication_scope: entry.scope.publication_scope.clone(),
            target_key: target_key.clone(),
        };
        if let Some(existing_row) = object_row(tx, &reference).await? {
            report.record(classify_existing_pin(&existing_row, entry)?);
            continue;
        }
        // Under the Item-space lock, reject binding a second unrelated target or
        // scope to an already-bound mutable File item.
        if item_bound_in_space(tx, &entry.scope.space, &entry.item_id).await? {
            return Err(JobError::Conflict);
        }
        if let Some(checks) = cas_checks {
            match checks
                .get(&(entry.file_hash.clone(), entry.file_size))
                .copied()
            {
                Some(CasPinCheck::Ready) => {}
                Some(CasPinCheck::NotReady) | None => {
                    report.record(OfflineVersionPinOutcome::SkippedNotReady);
                    continue;
                }
                Some(CasPinCheck::Conflict) => {
                    report.record(OfflineVersionPinOutcome::ConflictDifferentHash);
                    continue;
                }
            }
        }
        if !existing_spaces.contains(&entry.scope.space) {
            report.record(OfflineVersionPinOutcome::SkippedNotReady);
            continue;
        }
        let Some(mut item) = publication_item(tx, &entry.scope.space, &entry.item_id).await? else {
            report.record(OfflineVersionPinOutcome::SkippedNotReady);
            continue;
        };
        if !item.summary.alive
            || item.summary.kind != ItemContentKind::File
            || item.summary.types.iter().any(|t| t == DIRECTORY_TYPE)
        {
            report.record(OfflineVersionPinOutcome::SkippedNotReady);
            continue;
        }
        let Some(item_file) = item.summary.file.clone() else {
            report.record(OfflineVersionPinOutcome::SkippedNotReady);
            continue;
        };
        if item_file.hash != entry.file_hash || item_file.size != entry.file_size {
            report.record(OfflineVersionPinOutcome::ConflictDifferentHash);
            continue;
        }
        validate_publication_file(&item_file)?;
        let Some(local) = Store::item_local_file_in(tx, &entry.scope.space, &entry.item_id).await?
        else {
            report.record(OfflineVersionPinOutcome::SkippedNotReady);
            continue;
        };
        if local.status != LocalFileStatus::Ready
            || local.hash != entry.file_hash
            || local.verified_bytes != entry.file_size
        {
            report.record(OfflineVersionPinOutcome::SkippedNotReady);
            continue;
        }

        // Retain only ingest-owned baseline metadata so downstream product
        // properties and semantic types never conflict with future re-publishes.
        item.properties
            .retain(|key, _| key == FIRST_PUBLISHED_AT_MS);
        item.summary.types.clear();
        let model = object::ActiveModel {
            namespace: Set(reference.namespace),
            publication_scope: Set(reference.publication_scope),
            target_key: Set(reference.target_key),
            canonical_id: Set(entry.canonical_id.clone()),
            item_id: Set(entry.item_id.clone()),
            revision: Set(1),
            source_version: Set(entry.version_pin.clone()),
            kind: Set("file".into()),
            file: Set(Some(encode(&item_file)?)),
            file_hash: Set(Some(item_file.hash)),
            baseline: Set(encode(&item)?),
        };
        model.insert(tx).await?;
        report.record(OfflineVersionPinOutcome::Inserted);
    }

    Ok(report)
}
