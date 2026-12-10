use super::{causal, entities::*, persistence::*, *};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect, Set,
    sea_query::{Expr, ExprTrait, OnConflict},
};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use weft_storage::{Store, StoreError, db};

pub(super) async fn audience(tx: &DatabaseTransaction) -> PrivateResult<String> {
    Store::identity_in(tx).await.map_err(|error| match error {
        StoreError::Schema => PrivateError::Schema,
        _ => PrivateError::Database,
    })
}

fn verifier(id: &str, audience: &str, token: &str) -> PrivateResult<Vec<u8>> {
    let mut hash = blake3::Hasher::new_derive_key("weft.account-private.capability.v1");
    hash.update(&encode(&(id, audience, token))?);
    Ok(hash.finalize().as_bytes().to_vec())
}

fn token(token: &str) -> PrivateResult<()> {
    if !(32..=512).contains(&token.len())
        || !token.bytes().all(|b| b.is_ascii_graphic() && b != b':')
    {
        return Err(PrivateError::PermissionDenied);
    }
    Ok(())
}

pub(super) async fn member(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    peer: &str,
    resources: &[String],
) -> PrivateResult<()> {
    causal::namespace(peer)?;
    causal::resources(resources)?;
    let peers = db!(progress::Entity::find()
        .filter(progress::Column::ScopeId.eq(&scope.id))
        .select_only()
        .column(progress::Column::PeerId)
        .distinct()
        .limit((MAX_MEMBERS + 1) as u64)
        .into_tuple::<String>()
        .all(tx))?;
    if !peers.iter().any(|p| p == peer) && peers.len() >= MAX_MEMBERS {
        return Err(PrivateError::Capacity);
    }
    let existing = db!(progress::Entity::find()
        .filter(progress::Column::ScopeId.eq(&scope.id))
        .filter(progress::Column::PeerId.eq(peer))
        .limit((MAX_RESOURCES + 1) as u64)
        .all(tx))?;
    if existing.len()
        + resources
            .iter()
            .filter(|resource| !existing.iter().any(|p| &p.resource == *resource))
            .count()
        > MAX_RESOURCES
    {
        return Err(PrivateError::Capacity);
    }
    for resource in resources {
        db!(progress::Entity::insert(progress::ActiveModel {
            scope_id: Set(scope.id.clone()),
            peer_id: Set(peer.into()),
            resource: Set(resource.clone()),
            enabled: Set(true),
            initialized: Set(false),
            remote_epoch: Set(None),
            remote_position: Set(0),
            ack_epoch: Set(None),
            ack_position: Set(None),
            ack_digest: Set(None)
        })
        .on_conflict(
            OnConflict::columns([
                progress::Column::ScopeId,
                progress::Column::PeerId,
                progress::Column::Resource
            ])
            .update_column(progress::Column::Enabled)
            .to_owned()
        )
        .exec_without_returning(tx))?;
    }
    Ok(())
}

pub(super) async fn member_rows(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    peer: &str,
    resources: &[String],
) -> PrivateResult<Vec<progress::Model>> {
    let mut rows = Vec::with_capacity(resources.len());
    for resource in resources {
        let row = db!(progress::Entity::find_by_id((
            scope.id.clone(),
            peer.to_owned(),
            resource.clone()
        ))
        .one(tx))?
        .ok_or(PrivateError::PermissionDenied)?;
        if !row.enabled {
            return Err(PrivateError::PermissionDenied);
        }
        rows.push(row);
    }
    Ok(rows)
}

async fn reconcile_resources(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    peer: &str,
) -> PrivateResult<()> {
    let grants = db!(grant::Entity::find()
        .filter(grant::Column::ScopeId.eq(&scope.id))
        .filter(grant::Column::PeerId.eq(peer))
        .filter(grant::Column::Enabled.eq(true))
        .limit((MAX_MEMBERS + 1) as u64)
        .all(tx))?;
    let pairs = db!(pair::Entity::find()
        .filter(pair::Column::ScopeId.eq(&scope.id))
        .filter(pair::Column::PeerId.eq(peer))
        .filter(pair::Column::Enabled.eq(true))
        .limit((MAX_MEMBERS + 1) as u64)
        .all(tx))?;
    if grants.len() > MAX_MEMBERS || pairs.len() > MAX_MEMBERS {
        return Err(PrivateError::Capacity);
    }
    let mut resources = std::collections::BTreeSet::new();
    for grant in grants {
        let allowed: Vec<String> = decode(&grant.resources)?;
        causal::resources(&allowed).map_err(|_| PrivateError::Schema)?;
        resources.extend(allowed);
    }
    for pair in pairs {
        resources.extend(decode_pair(&pair)?.resources);
    }
    if resources.len() > MAX_RESOURCES {
        return Err(PrivateError::Capacity);
    }
    let mut update = progress::Entity::update_many()
        .col_expr(progress::Column::Enabled, Expr::value(false))
        .filter(progress::Column::ScopeId.eq(&scope.id))
        .filter(progress::Column::PeerId.eq(peer));
    if !resources.is_empty() {
        update = update.filter(progress::Column::Resource.is_not_in(resources));
    }
    db!(update.exec(tx))?;
    Ok(())
}

pub async fn private_issue_grant_in(
    tx: &DatabaseTransaction,
    request: &PrivateGrantRequest,
) -> PrivateResult<IssuedPrivateGrant> {
    causal::scope(&request.scope)?;
    causal::binding(&request.binding)?;
    causal::resources(&request.resources)?;
    causal::namespace(&request.peer_id)?;
    let scope = lock_scope(tx, &scope_id(&request.scope)?).await?;
    if row_binding(&scope) != request.binding {
        return Err(PrivateError::BindingMismatch);
    }
    let audience = audience(tx).await?;
    if audience == request.peer_id {
        return Err(PrivateError::Invalid);
    }
    if db!(grant::Entity::find()
        .filter(grant::Column::ScopeId.eq(&scope.id))
        .count(tx))?
        >= MAX_MEMBERS as u64
    {
        return Err(PrivateError::Capacity);
    }
    member(tx, &scope, &request.peer_id, &request.resources).await?;
    let id = uuid::Uuid::now_v7().to_string();
    let token = weft_storage::random_secret_hex().map_err(|_| PrivateError::Invalid)?;
    db!(grant::Entity::insert(grant::ActiveModel {
        id: Set(id.clone()),
        scope_id: Set(scope.id.clone()),
        audience: Set(audience.clone()),
        peer_id: Set(request.peer_id.clone()),
        resources: Set(encode(&request.resources)?),
        verifier: Set(verifier(&id, &audience, &token)?),
        enabled: Set(true),
        revision: Set(1)
    })
    .exec_without_returning(tx))?;
    Ok(IssuedPrivateGrant {
        grant_id: id,
        token,
        audience,
        revision: 1,
    })
}

pub async fn private_authenticate_in(
    tx: &DatabaseTransaction,
    authorization: &PrivateAuthorization,
) -> PrivateResult<PrivatePrincipal> {
    causal::uuid(&authorization.grant_id).map_err(|_| PrivateError::PermissionDenied)?;
    token(&authorization.token)?;
    let grant = db!(grant::Entity::find_by_id(authorization.grant_id.clone()).one(tx))?
        .ok_or(PrivateError::PermissionDenied)?;
    let scope = lock_scope(tx, &grant.scope_id).await.map_err(|e| {
        if e == PrivateError::NotFound {
            PrivateError::PermissionDenied
        } else {
            e
        }
    })?;
    let local = audience(tx).await?;
    let expected = verifier(&grant.id, &local, &authorization.token)?;
    if !grant.enabled
        || grant.revision < 1
        || grant.audience != local
        || grant.verifier.len() != 32
        || !bool::from(grant.verifier.as_slice().ct_eq(&expected))
    {
        return Err(PrivateError::PermissionDenied);
    }
    let resources: Vec<String> = decode(&grant.resources)?;
    causal::resources(&resources).map_err(|_| PrivateError::Schema)?;
    member_rows(tx, &scope, &grant.peer_id, &resources).await?;
    Ok(PrivatePrincipal {
        grant_id: grant.id,
        grant_revision: grant.revision as u64,
        peer_id: grant.peer_id,
        scope: row_scope(&scope),
        binding: row_binding(&scope),
        resources,
    })
}

pub(super) async fn authorize(
    tx: &DatabaseTransaction,
    principal: &PrivatePrincipal,
) -> PrivateResult<scope::Model> {
    let scope = lock_scope(tx, &scope_id(&principal.scope)?).await?;
    let grant = db!(grant::Entity::find_by_id(principal.grant_id.clone()).one(tx))?
        .ok_or(PrivateError::PermissionDenied)?;
    if !grant.enabled
        || grant.revision < 1
        || grant.revision as u64 != principal.grant_revision
        || grant.scope_id != scope.id
        || grant.peer_id != principal.peer_id
        || grant.audience != audience(tx).await?
        || decode::<Vec<String>>(&grant.resources)? != principal.resources
        || row_binding(&scope) != principal.binding
    {
        return Err(PrivateError::PermissionDenied);
    }
    member_rows(tx, &scope, &principal.peer_id, &principal.resources).await?;
    Ok(scope)
}

pub(super) async fn disable_member(
    tx: &DatabaseTransaction,
    scope: &str,
    peer: &str,
) -> PrivateResult<()> {
    db!(grant::Entity::update_many()
        .col_expr(grant::Column::Enabled, Expr::value(false))
        .col_expr(
            grant::Column::Revision,
            Expr::col(grant::Column::Revision).add(1)
        )
        .filter(grant::Column::ScopeId.eq(scope))
        .filter(grant::Column::PeerId.eq(peer))
        .filter(grant::Column::Enabled.eq(true))
        .exec(tx))?;
    db!(pair::Entity::update_many()
        .col_expr(pair::Column::Enabled, Expr::value(false))
        .col_expr(
            pair::Column::Revision,
            Expr::col(pair::Column::Revision).add(1)
        )
        .filter(pair::Column::ScopeId.eq(scope))
        .filter(pair::Column::PeerId.eq(peer))
        .filter(pair::Column::Enabled.eq(true))
        .exec(tx))?;
    db!(progress::Entity::update_many()
        .col_expr(progress::Column::Enabled, Expr::value(false))
        .filter(progress::Column::ScopeId.eq(scope))
        .filter(progress::Column::PeerId.eq(peer))
        .exec(tx))?;
    Ok(())
}

pub async fn private_revoke_grant_in(
    tx: &DatabaseTransaction,
    grant_id: &str,
) -> PrivateResult<()> {
    causal::uuid(grant_id)?;
    let grant = db!(grant::Entity::find_by_id(grant_id.to_owned()).one(tx))?
        .ok_or(PrivateError::NotFound)?;
    lock_scope(tx, &grant.scope_id).await?;
    disable_member(tx, &grant.scope_id, &grant.peer_id).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PairRouteTrust {
    StoredPairing,
    FixedRoute,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredPairRecord {
    binding: PrivatePairBinding,
    route_trust: PairRouteTrust,
}

pub(crate) struct DecodedPair {
    pub(crate) binding: PrivatePairBinding,
    pub(crate) route_trust: PairRouteTrust,
}

pub(super) fn decode_pair_record(row: &pair::Model) -> PrivateResult<DecodedPair> {
    let StoredPairRecord {
        mut binding,
        route_trust,
    } = decode(&row.configuration)?;
    if binding.binding_id != row.id
        || scope_id(&binding.scope)? != row.scope_id
        || binding.expected_remote_node != row.peer_id
        || binding.pair_space.app_id != row.pair_app_id
        || binding.pair_space.workspace_id != row.pair_workspace_id
        || binding.pairing_id != row.pairing_id
        || row.revision < 1
    {
        return Err(PrivateError::Schema);
    }
    binding.enabled = row.enabled;
    binding.revision = row.revision as u64;
    Ok(DecodedPair {
        binding,
        route_trust,
    })
}

pub(super) fn decode_pair(row: &pair::Model) -> PrivateResult<PrivatePairBinding> {
    Ok(decode_pair_record(row)?.binding)
}

async fn original_pair(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
) -> PrivateResult<()> {
    match weft_storage::pairings::require_enabled_in(tx, &binding.pair_space, &binding.pairing_id)
        .await?
    {
        Some(true) => Ok(()),
        Some(false) => Err(PrivateError::PermissionDenied),
        None => Err(PrivateError::NotFound),
    }
}

async fn pair_put_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
    trusted_route: Option<(&TrustedFixedRoute, Option<bool>)>,
) -> PrivateResult<u64> {
    causal::uuid(&binding.binding_id)?;
    causal::uuid(&binding.authorization.grant_id)?;
    token(&binding.authorization.token)?;
    causal::namespace(&binding.expected_remote_node)?;
    causal::namespace(&binding.pair_space.app_id)?;
    causal::namespace(&binding.pair_space.workspace_id)?;
    causal::namespace(&binding.pairing_id)?;
    causal::resources(&binding.resources)?;
    causal::binding(&binding.binding)?;
    let (route_trust, owner_reserved) = if let Some((trusted, owner_reserved)) = trusted_route {
        causal::namespace(&trusted.pair_space.app_id)?;
        causal::namespace(&trusted.pair_space.workspace_id)?;
        causal::namespace(&trusted.pairing_id)?;
        causal::namespace(&trusted.expected_remote_node)?;
        if binding.pair_space != trusted.pair_space
            || binding.pairing_id != trusted.pairing_id
            || binding.expected_remote_node != trusted.expected_remote_node
        {
            return Err(PrivateError::BindingMismatch);
        }
        (PairRouteTrust::FixedRoute, owner_reserved)
    } else {
        (PairRouteTrust::StoredPairing, None)
    };
    let scope = lock_scope(tx, &scope_id(&binding.scope)?).await?;
    if row_binding(&scope) != binding.binding {
        return Err(PrivateError::BindingMismatch);
    }
    if audience(tx).await? == binding.expected_remote_node {
        return Err(PrivateError::Invalid);
    }
    let old = db!(pair::Entity::find_by_id(binding.binding_id.clone()).one(tx))?;
    if let Some(old) = &old {
        let previous = decode_pair_record(old)?;
        if previous.route_trust != route_trust
            || previous.binding.scope != binding.scope
            || previous.binding.binding != binding.binding
            || previous.binding.expected_remote_node != binding.expected_remote_node
            || previous.binding.pair_space != binding.pair_space
            || previous.binding.pairing_id != binding.pairing_id
        {
            return Err(PrivateError::BindingMismatch);
        }
        if previous.binding.revision != binding.revision {
            return Err(PrivateError::Conflict);
        }
    } else if binding.revision != 0 {
        return Err(PrivateError::Conflict);
    }
    if old.is_none() && db!(pair::Entity::find().count(tx))? >= MAX_MEMBERS as u64 {
        return Err(PrivateError::Capacity);
    }
    let revision = old.map_or(Ok(1), |old| {
        old.revision.checked_add(1).ok_or(PrivateError::Capacity)
    })?;
    if binding.enabled {
        match route_trust {
            PairRouteTrust::StoredPairing => original_pair(tx, binding).await?,
            PairRouteTrust::FixedRoute => {
                if owner_reserved == Some(false) {
                    return Err(PrivateError::PermissionDenied);
                }
            }
        }
        member(
            tx,
            &scope,
            &binding.expected_remote_node,
            &binding.resources,
        )
        .await?;
    } else {
        disable_member(tx, &scope.id, &binding.expected_remote_node).await?;
    }
    db!(pair::Entity::insert(pair::ActiveModel {
        id: Set(binding.binding_id.clone()),
        scope_id: Set(scope.id.clone()),
        peer_id: Set(binding.expected_remote_node.clone()),
        pair_app_id: Set(binding.pair_space.app_id.clone()),
        pair_workspace_id: Set(binding.pair_space.workspace_id.clone()),
        pairing_id: Set(binding.pairing_id.clone()),
        enabled: Set(binding.enabled),
        revision: Set(revision),
        denied: Set(false),
        configuration: Set(encode(&StoredPairRecord {
            binding: binding.clone(),
            route_trust,
        })?)
    })
    .on_conflict(
        OnConflict::column(pair::Column::Id)
            .update_columns([
                pair::Column::Enabled,
                pair::Column::Revision,
                pair::Column::Denied,
                pair::Column::Configuration
            ])
            .to_owned()
    )
    .exec_without_returning(tx))?;
    reconcile_resources(tx, &scope, &binding.expected_remote_node).await?;
    Ok(revision as u64)
}

pub async fn private_pair_put_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
) -> PrivateResult<u64> {
    pair_put_in(tx, binding, None).await
}

/// Admit or update a private pair binding against a host-verified fixed route
/// that is intentionally absent from `weft_pairing`.
pub async fn private_pair_put_trusted_route_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
    trusted_route: &TrustedFixedRoute,
) -> PrivateResult<u64> {
    pair_put_in(tx, binding, Some((trusted_route, None))).await
}

pub(crate) async fn private_pair_put_trusted_route_checked_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
    trusted_route: &TrustedFixedRoute,
    owner_reserved: bool,
) -> PrivateResult<u64> {
    pair_put_in(tx, binding, Some((trusted_route, Some(owner_reserved)))).await
}

pub(crate) async fn private_pair_list_records_in(
    tx: &DatabaseTransaction,
    after: Option<&str>,
    limit: usize,
) -> PrivateResult<Vec<DecodedPair>> {
    if limit == 0 || limit > MAX_MEMBERS {
        return Err(PrivateError::Capacity);
    }
    let mut query = pair::Entity::find();
    if let Some(after) = after {
        causal::uuid(after)?;
        query = query.filter(pair::Column::Id.gt(after));
    }
    db!(query
        .order_by_asc(pair::Column::Id)
        .limit(limit as u64)
        .all(tx))?
    .iter()
    .map(decode_pair_record)
    .collect()
}

pub async fn private_pair_list_in(
    tx: &DatabaseTransaction,
    after: Option<&str>,
    limit: usize,
) -> PrivateResult<Vec<PrivatePairBinding>> {
    Ok(private_pair_list_records_in(tx, after, limit)
        .await?
        .into_iter()
        .map(|decoded| decoded.binding)
        .collect())
}

pub(super) async fn authorize_pair(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
) -> PrivateResult<scope::Model> {
    let scope = lock_scope(tx, &scope_id(&binding.scope)?).await?;
    let row = db!(pair::Entity::find_by_id(binding.binding_id.clone()).one(tx))?
        .ok_or(PrivateError::PermissionDenied)?;
    let decoded = decode_pair_record(&row)?;
    let current = decoded.binding;
    if !row.enabled
        || row.denied
        || current.revision != binding.revision
        || encode(&current)? != encode(binding)?
        || row_binding(&scope) != binding.binding
    {
        return Err(PrivateError::PermissionDenied);
    }
    if decoded.route_trust == PairRouteTrust::StoredPairing {
        original_pair(tx, binding).await?;
    }
    member_rows(
        tx,
        &scope,
        &binding.expected_remote_node,
        &binding.resources,
    )
    .await?;
    Ok(scope)
}

pub async fn private_pair_denied_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
) -> PrivateResult<()> {
    let scope = lock_scope(tx, &scope_id(&binding.scope)?).await?;
    db!(pair::Entity::update_many()
        .col_expr(pair::Column::Denied, Expr::value(true))
        .filter(pair::Column::Id.eq(&binding.binding_id))
        .filter(pair::Column::ScopeId.eq(scope.id))
        .filter(
            pair::Column::Revision
                .eq(i64::try_from(binding.revision).map_err(|_| PrivateError::Invalid)?)
        )
        .exec(tx))?;
    Ok(())
}
