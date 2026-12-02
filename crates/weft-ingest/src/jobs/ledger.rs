use super::{
    entities::{object, publication_placement, scope, target},
    records::{self, PublicationBase},
    store::{changed, finish},
    types::{decode, encode},
    *,
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QuerySelect, Set,
    sea_query::{Expr, OnConflict},
};
use weft_storage::items::ItemContentKind;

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
    let mut query = scope::Entity::find_by_id((
        request.key.namespace.clone(),
        request.publication_scope.clone(),
    ));
    if tx.get_database_backend() == DbBackend::Postgres {
        query = query.lock_exclusive();
    }
    let row = query.one(tx).await?.ok_or(JobError::Schema)?;
    validate_scope(&row, request)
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

fn validate_scope(row: &scope::Model, request: &SubmitJob) -> JobResult<()> {
    validate_scope_fields(
        row,
        &request.plugin_id,
        &request.target_node,
        &request.space,
    )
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
    ) -> JobResult<Option<weft_storage::items::ItemFile>> {
        let request = &claim.snapshot.request;
        let Some(object) = self
            .publication_object(&reference(request, &target.key))
            .await?
        else {
            return Ok(None);
        };
        if object.source_version != target.source.version {
            return Ok(None);
        }
        let file = object.file.ok_or(JobError::SourceChanged)?;
        if target.source.size.is_some_and(|size| size != file.size) {
            return Err(JobError::SourceChanged);
        }
        if file.size > request.max_file_bytes {
            return Err(JobError::FileSizeLimit {
                observed: file.size,
                limit: request.max_file_bytes,
            });
        }
        let ready = weft_storage::file_lifecycle::has_ready_file_in(
            &self.connection,
            &file.hash,
            file.size,
        )
        .await?;
        Ok(ready.then_some(file))
    }
}
