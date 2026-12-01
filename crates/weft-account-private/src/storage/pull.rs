//! Local administration and fenced page application for a receiver-initiated pull.
use super::{
    causal,
    entities::*,
    grants::audience,
    persistence::*,
    sync::{finish_bootstrap, merge_page, validate_acks},
    *,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, PaginatorTrait, QueryFilter, QuerySelect, Schema, Set,
};
use subtle::ConstantTimeEq;
use weft_storage::db;

pub(crate) struct PullAttempt {
    pub binding: PrivatePullBinding,
    pub authorization: PrivateAuthorization,
    pub revision: u64,
    pub after: Option<PrivateCursor>,
    applied: Vec<PrivateAck>,
}

pub(super) async fn has_pull_binding(
    tx: &DatabaseTransaction,
    scope_id: &str,
) -> PrivateResult<bool> {
    if !pull_table_exists(tx).await? {
        return Ok(false);
    }
    Ok(db!(pull_binding::Entity::find()
        .filter(pull_binding::Column::ScopeId.eq(scope_id))
        .count(tx))?
        != 0)
}

async fn local_binding(
    tx: &DatabaseTransaction,
    id: &str,
    scope_key: &str,
    bytes: &[u8],
    revision: i64,
) -> PrivateResult<PrivatePullBinding> {
    let binding: PrivatePullBinding = decode(bytes)?;
    if binding.binding_id != id || scope_id(&binding.scope)? != scope_key || revision < 1 {
        return Err(PrivateError::Schema);
    }
    if binding.destination_node != audience(tx).await?
        || binding.source_node == binding.destination_node
    {
        return Err(PrivateError::PermissionDenied);
    }
    Ok(binding)
}

/// Call in the receiver admin transaction after provisioning its account scope as Bootstrap.
pub async fn private_pull_accept_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePullBinding,
    grant: &PrivatePullGrant,
    expected_revision: u64,
) -> PrivateResult<u64> {
    causal::uuid(&binding.binding_id)?;
    causal::namespace(&binding.source_node)?;
    causal::namespace(&binding.destination_node)?;
    causal::namespace(&binding.source_space.app_id)?;
    causal::namespace(&binding.source_space.workspace_id)?;
    causal::resources(&binding.resources)?;
    causal::binding(&binding.binding)?;
    let issued = &grant.issued;
    causal::uuid(&issued.grant_id)?;
    let grant_revision = i64::try_from(issued.revision).map_err(|_| PrivateError::Invalid)?;
    if grant_revision < 1 || !valid_bearer(&issued.token) {
        return Err(PrivateError::Invalid);
    }
    if issued.audience != binding.source_node
        || grant.request.peer_id != binding.destination_node
        || grant.request.scope != binding.scope
        || grant.request.binding != binding.binding
        || grant.request.resources != binding.resources
        || binding.source_node == binding.destination_node
        || binding.destination_node != audience(tx).await?
    {
        return Err(PrivateError::BindingMismatch);
    }
    let scope = lock_scope(tx, &scope_id(&binding.scope)?).await?;
    if row_binding(&scope) != binding.binding {
        return Err(PrivateError::BindingMismatch);
    }
    // Provision only in the receiver administrator's fenced transaction.
    if !pull_table_exists(tx).await? {
        if expected_revision != 0 {
            return Err(PrivateError::Conflict);
        }
        let schema = Schema::new(tx.get_database_backend());
        db!(tx.execute(&schema.create_table_from_entity(pull_binding::Entity)))?;
    }
    let old = db!(pull_binding::Entity::find_by_id(binding.binding_id.clone()).one(tx))?;
    if let Some(old) = old {
        if local_binding(tx, &old.id, &old.scope_id, &old.binding, old.revision).await? != *binding
        {
            return Err(PrivateError::BindingMismatch);
        }
        let current = old.revision as u64;
        if old.grant_id == issued.grant_id
            && old.grant_revision == grant_revision
            && old
                .token
                .as_ref()
                .is_some_and(|s| bool::from(s.as_bytes().ct_eq(issued.token.as_bytes())))
            && (expected_revision == current || expected_revision == current - 1)
        {
            return Ok(current);
        }
        if expected_revision != current {
            return Err(PrivateError::Conflict);
        }
        let next = old.revision.checked_add(1).ok_or(PrivateError::Capacity)?;
        let mut active = old.into_active_model();
        active.grant_id = Set(issued.grant_id.clone());
        active.grant_revision = Set(grant_revision);
        active.token = Set(Some(issued.token.clone()));
        active.revision = Set(next);
        active.remote_epoch = Set(None);
        active.remote_position = Set(0);
        db!(active.update(tx))?;
        return Ok(next as u64);
    }
    if expected_revision != 0 || has_pull_binding(tx, &scope.id).await? {
        return Err(PrivateError::Conflict);
    }
    // A new receiver has one bootstrap authority. Preserve pre-existing replicas and Pairs.
    if scope.initialized
        || scope.head != 0
        || db!(progress::Entity::find()
            .filter(progress::Column::ScopeId.eq(&scope.id))
            .filter(progress::Column::Enabled.eq(true))
            .count(tx))?
            != 0
    {
        return Err(PrivateError::InvalidPhase);
    }
    if db!(pull_binding::Entity::find().count(tx))? >= MAX_MEMBERS as u64 {
        return Err(PrivateError::Capacity);
    }
    db!(pull_binding::Entity::insert(pull_binding::ActiveModel {
        id: Set(binding.binding_id.clone()),
        scope_id: Set(scope.id),
        binding: Set(encode(binding)?),
        revision: Set(1),
        grant_id: Set(issued.grant_id.clone()),
        grant_revision: Set(grant_revision),
        token: Set(Some(issued.token.clone())),
        applied: Set(encode(&Vec::<PrivateAck>::new())?),
        remote_epoch: Set(None),
        remote_position: Set(0),
    })
    .exec_without_returning(tx))?;
    Ok(1)
}

async fn stored(tx: &DatabaseTransaction, id: &str) -> PrivateResult<pull_binding::Model> {
    causal::uuid(id)?;
    if !pull_table_exists(tx).await? {
        return Err(PrivateError::NotFound);
    }
    db!(pull_binding::Entity::find_by_id(id.to_owned()).one(tx))?.ok_or(PrivateError::NotFound)
}

/// Revoke locally, retain the stable identity and fence any in-flight page at its commit.
pub async fn private_pull_revoke_in(
    tx: &DatabaseTransaction,
    binding_id: &str,
    expected_revision: u64,
) -> PrivateResult<u64> {
    let row = stored(tx, binding_id).await?;
    local_binding(tx, &row.id, &row.scope_id, &row.binding, row.revision).await?;
    let current = row.revision as u64;
    if row.token.is_none() && (expected_revision == current || expected_revision == current - 1) {
        return Ok(current);
    }
    if current != expected_revision {
        return Err(PrivateError::Conflict);
    }
    let next = row.revision.checked_add(1).ok_or(PrivateError::Capacity)?;
    let mut active = row.into_active_model();
    active.revision = Set(next);
    active.token = Set(None);
    db!(active.update(tx))?;
    Ok(next as u64)
}

pub(crate) async fn pull_prepare_in(
    tx: &DatabaseTransaction,
    id: &str,
    revision: u64,
) -> PrivateResult<PullAttempt> {
    let row = stored(tx, id).await?;
    let binding = local_binding(tx, &row.id, &row.scope_id, &row.binding, row.revision).await?;
    let token = row.token.ok_or(PrivateError::PermissionDenied)?;
    if row.revision as u64 != revision {
        return Err(PrivateError::Conflict);
    }
    let scope = lock_scope(tx, &row.scope_id).await?;
    let applied = read_applied(&row.applied, &scope, &binding.resources)?;
    if row_binding(&scope) != binding.binding {
        return Err(PrivateError::BindingMismatch);
    }
    let after = match (row.remote_epoch, row.remote_position) {
        (None, 0) => None,
        (Some(epoch), p) if p >= 0 => {
            let cursor = PrivateCursor {
                epoch,
                position: p as u64,
            };
            causal::cursor(&cursor).map_err(|_| PrivateError::Schema)?;
            Some(cursor)
        }
        _ => return Err(PrivateError::Schema),
    };
    Ok(PullAttempt {
        binding,
        authorization: PrivateAuthorization {
            grant_id: row.grant_id,
            token,
        },
        revision,
        after,
        applied,
    })
}

fn read_applied(
    bytes: &[u8],
    scope: &scope::Model,
    resources: &[String],
) -> PrivateResult<Vec<PrivateAck>> {
    let applied: Vec<PrivateAck> = decode(bytes)?;
    validate_acks(scope, resources, &applied).map_err(|_| PrivateError::Schema)?;
    Ok(applied)
}

async fn metadata(
    tx: &DatabaseTransaction,
    binding_id: &str,
    expected_revision: u64,
    require_active: bool,
) -> PrivateResult<(PrivatePullBinding, Vec<PrivateAck>)> {
    causal::uuid(binding_id)?;
    if !pull_table_exists(tx).await? {
        return Err(PrivateError::NotFound);
    }
    use pull_binding::Column;
    let (scope_id, bytes, revision, applied, active) =
        db!(pull_binding::Entity::find_by_id(binding_id.to_owned())
            .select_only()
            .columns([
                Column::ScopeId,
                Column::Binding,
                Column::Revision,
                Column::Applied
            ])
            .expr(Column::Token.is_not_null())
            .into_tuple::<(String, Vec<u8>, i64, Vec<u8>, bool)>()
            .one(tx))?
        .ok_or(PrivateError::NotFound)?;
    let binding = local_binding(tx, binding_id, &scope_id, &bytes, revision).await?;
    if require_active && !active {
        return Err(PrivateError::PermissionDenied);
    }
    if revision as u64 != expected_revision {
        return Err(PrivateError::Conflict);
    }
    let scope = lock_scope(tx, &scope_id).await?;
    if row_binding(&scope) != binding.binding {
        return Err(PrivateError::BindingMismatch);
    }
    let applied = read_applied(&applied, &scope, &binding.resources)?;
    Ok((binding, applied))
}

/// Resolve the actual source for the host's preconfigured transport selection.
pub async fn private_pull_binding_in(
    tx: &DatabaseTransaction,
    binding_id: &str,
    expected_revision: u64,
) -> PrivateResult<PrivatePullBinding> {
    let (binding, _) = metadata(tx, binding_id, expected_revision, true).await?;
    Ok(binding)
}

/// Exact committed entry receipts on this destination, including after local
/// revocation. This projection selects neither a token nor private state.
pub async fn private_pull_applied_in(
    tx: &DatabaseTransaction,
    binding_id: &str,
    expected_revision: u64,
) -> PrivateResult<Vec<PrivateAck>> {
    let (_, applied) = metadata(tx, binding_id, expected_revision, false).await?;
    Ok(applied)
}

/// Only the verified network pull can reach this operation. Compare the request
/// checkpoint as well as the admin revision, including across a source epoch reset.
pub(crate) async fn pull_commit_in(
    tx: &DatabaseTransaction,
    attempt: &PullAttempt,
    actual_source: &str,
    page: &PrivatePage,
) -> PrivateResult<(PrivateReceiveReceipt, Vec<PrivateAck>)> {
    let current = pull_prepare_in(tx, &attempt.binding.binding_id, attempt.revision).await?;
    if current.binding != attempt.binding
        || current.binding.source_node != actual_source
        || current.authorization.grant_id != attempt.authorization.grant_id
    {
        return Err(PrivateError::PermissionDenied);
    }
    if current.after != attempt.after {
        return Err(PrivateError::Conflict);
    }
    let reset = current
        .after
        .as_ref()
        .is_some_and(|after| after.epoch != page.head.epoch || after.position > page.head.position);
    if page.reset != reset
        || current
            .after
            .as_ref()
            .is_some_and(|after| !reset && after.position > page.through.position)
    {
        return Err(PrivateError::Invalid);
    }
    let scope = lock_scope(tx, &scope_id(&current.binding.scope)?).await?;
    let mut receipt = merge_page(tx, &scope, &current.binding.resources, page).await?;
    let mut applied = current.applied.clone();
    applied.retain(|ack| !page.reset && ack.cursor.epoch == page.head.epoch);
    for ack in &receipt.acknowledgements {
        if let Some(previous) = applied.iter_mut().find(|prior| prior.key == ack.key) {
            if previous.cursor.position > ack.cursor.position
                || previous.cursor == ack.cursor && previous.digest != ack.digest
            {
                return Err(PrivateError::Conflict);
            }
            *previous = ack.clone();
        } else {
            applied.push(ack.clone());
        }
    }
    applied.sort_by(|a, b| a.key.resource.cmp(&b.key.resource));
    if current.after.as_ref() != Some(&page.through) || current.applied != applied {
        use sea_orm::sea_query::Expr;
        db!(pull_binding::Entity::update_many()
            .col_expr(
                pull_binding::Column::Applied,
                Expr::value(encode(&applied)?)
            )
            .col_expr(
                pull_binding::Column::RemoteEpoch,
                Expr::value(&page.through.epoch)
            )
            .col_expr(
                pull_binding::Column::RemotePosition,
                Expr::value(page.through.position as i64)
            )
            .filter(pull_binding::Column::Id.eq(&current.binding.binding_id))
            .exec(tx))?;
        receipt.changed = true;
    }
    receipt.changed |= finish_bootstrap(tx, &scope, page).await?;
    Ok((receipt, applied))
}
