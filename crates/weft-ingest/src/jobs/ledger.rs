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
    use scope::{Column as C, Entity as E};
    let row = E::insert(scope::ActiveModel {
        namespace: Set(request.key.namespace.clone()),
        publication_scope: Set(request.publication_scope.clone()),
        plugin_id: Set(request.plugin_id.clone()),
        target_node: Set(request.target_node.clone()),
        app_id: Set(request.space.app_id.clone()),
        workspace_id: Set(request.space.workspace_id.clone()),
    })
    .on_conflict(
        OnConflict::columns([C::Namespace, C::PublicationScope])
            .value(C::PluginId, Expr::col((E, C::PluginId)))
            .to_owned(),
    )
    .exec_with_returning(tx)
    .await?;
    validate_scope(&row, request)
}

fn validate_scope(row: &scope::Model, request: &SubmitJob) -> JobResult<()> {
    if row.plugin_id != request.plugin_id
        || row.target_node != request.target_node
        || row.app_id != request.space.app_id
        || row.workspace_id != request.space.workspace_id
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
    /// Persist exactly one pre-download ledger pin. A retry never refreshes it.
    pub async fn pin_publication(&self, claim: &JobClaim, target_key: &str) -> JobResult<()> {
        let tx = self.begin_reference_write().await?;
        let result = async {
            self.guard_in_transaction(&tx, claim).await?;
            Self::pin_in_transaction(&tx, claim, target_key)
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
    ) -> JobResult<TargetSnapshot> {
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
        if let Some(bytes) = &raw.publication_base {
            let _: PublicationBase = decode(bytes)?;
            return Ok(value);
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
        target::Entity::update_many()
            .col_expr(target::Column::PublicationBase, Expr::val(encode(&base)?))
            .filter(super::store::target_key(&request.key))
            .filter(target::Column::TargetKey.eq(target_key))
            .exec(tx)
            .await?;
        changed(tx, &request.key).await?;
        Ok(value)
    }
}
