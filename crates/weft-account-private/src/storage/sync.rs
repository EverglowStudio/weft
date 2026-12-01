use super::{causal, entities::*, grants::*, persistence::*, *};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, IntoActiveModel, QueryFilter,
    QueryOrder, QuerySelect, Set, sea_query::Expr,
};
use std::collections::BTreeSet;
use weft_storage::db;

fn ack_matches(progress: &progress::Model, epoch: &str, position: i64, digest: &str) -> bool {
    progress.ack_epoch.as_deref() == Some(epoch)
        && progress.ack_position == Some(position)
        && progress.ack_digest.as_deref() == Some(digest)
}

async fn page(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    peer: &str,
    resources: &[String],
    after: Option<&PrivateCursor>,
    limit: usize,
    pending_only: bool,
) -> PrivateResult<PrivatePage> {
    if !scope.initialized {
        return Err(PrivateError::Bootstrapping);
    }
    if limit == 0 || limit > MAX_PAGE_ENTRIES {
        return Err(PrivateError::Capacity);
    }
    if let Some(after) = after {
        causal::cursor(after)?;
    }
    let head = head(scope)?;
    let reset =
        after.is_some_and(|after| after.epoch != head.epoch || after.position > head.position);
    let start = after.filter(|_| !reset).map_or(0, |after| after.position);
    let progress = member_rows(tx, scope, peer, resources).await?;
    // Metadata is bounded by MAX_RESOURCES, never a scan of secret history.
    let metadata = db!(value::Entity::find()
        .filter(value::Column::ScopeId.eq(&scope.id))
        .filter(value::Column::Resource.is_in(resources.to_vec()))
        .select_only()
        .columns([
            value::Column::Resource,
            value::Column::Position,
            value::Column::Digest
        ])
        .limit((MAX_RESOURCES + 1) as u64)
        .into_tuple::<(String, i64, String)>()
        .all(tx))?;
    if metadata.len() > MAX_RESOURCES {
        return Err(PrivateError::Capacity);
    }
    let wanted: Vec<String> = metadata
        .into_iter()
        .filter_map(|(resource, position, digest)| {
            let acknowledged = progress.iter().any(|row| {
                row.resource == resource && ack_matches(row, &scope.epoch, position, &digest)
            });
            ((!acknowledged) || (!pending_only && position as u64 > start)).then_some(resource)
        })
        .collect();
    let rows = if wanted.is_empty() {
        vec![]
    } else {
        db!(value::Entity::find()
            .filter(value::Column::ScopeId.eq(&scope.id))
            .filter(value::Column::Resource.is_in(wanted))
            .order_by_asc(value::Column::Position)
            .limit((limit + 1) as u64)
            .all(tx))?
    };
    let mut result = PrivatePage {
        scope: row_scope(scope),
        binding: row_binding(scope),
        entries: vec![],
        through: head.clone(),
        head,
        reset,
        has_more: false,
    };
    for row in rows {
        if row.position < 1 || row.position > scope.head {
            return Err(PrivateError::Schema);
        }
        if result.entries.len() == limit {
            result.has_more = true;
            break;
        }
        result.entries.push(PrivateEntry {
            state: state_row(scope, &row)?,
            position: row.position as u64,
            digest: row.digest,
        });
        if encode(&result)?.len() > MAX_PAGE_BYTES {
            result.entries.pop();
            if result.entries.is_empty() {
                return Err(PrivateError::Capacity);
            }
            result.has_more = true;
            break;
        }
    }
    if result.has_more {
        result.through.position =
            start.max(result.entries.last().ok_or(PrivateError::Schema)?.position);
    }
    Ok(result)
}

pub async fn private_page_in(
    tx: &DatabaseTransaction,
    principal: &PrivatePrincipal,
    after: Option<&PrivateCursor>,
    limit: usize,
) -> PrivateResult<PrivatePage> {
    let scope = authorize(tx, principal).await?;
    page(
        tx,
        &scope,
        &principal.peer_id,
        &principal.resources,
        after,
        limit,
        false,
    )
    .await
}

pub async fn private_push_page_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
    after: Option<&PrivateCursor>,
    limit: usize,
) -> PrivateResult<PrivatePage> {
    let scope = authorize_pair(tx, binding).await?;
    page(
        tx,
        &scope,
        &binding.expected_remote_node,
        &binding.resources,
        after,
        limit,
        true,
    )
    .await
}

fn validate_page(
    scope: &scope::Model,
    resources: &[String],
    page: &PrivatePage,
) -> PrivateResult<()> {
    if page.scope != row_scope(scope) || page.binding != row_binding(scope) {
        return Err(PrivateError::BindingMismatch);
    }
    causal::cursor(&page.through)?;
    causal::cursor(&page.head)?;
    if page.through.epoch != page.head.epoch
        || page.through.position > page.head.position
        || (!page.has_more && page.through != page.head)
        || (page.has_more && page.entries.is_empty())
    {
        return Err(PrivateError::Invalid);
    }
    if page.entries.len() > MAX_PAGE_ENTRIES {
        return Err(PrivateError::Capacity);
    }
    let mut last = 0;
    let mut seen = BTreeSet::new();
    for entry in &page.entries {
        if entry.state.key.scope != page.scope
            || entry.state.binding != page.binding
            || !resources.contains(&entry.state.key.resource)
        {
            return Err(PrivateError::PermissionDenied);
        }
        if entry.position <= last
            || entry.position > page.through.position
            || !seen.insert(&entry.state.key.resource)
        {
            return Err(PrivateError::Invalid);
        }
        if state_digest(&entry.state)? != entry.digest {
            return Err(PrivateError::Invalid);
        }
        last = entry.position;
    }
    if encode(page)?.len() > MAX_PAGE_BYTES {
        return Err(PrivateError::Capacity);
    }
    Ok(())
}

/// Changing the peer database invalidates both its receive and send confirmations.
async fn peer_epoch(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    peer: &str,
    resources: &[String],
    epoch: &str,
) -> PrivateResult<bool> {
    causal::uuid(epoch)?;
    let rows = member_rows(tx, scope, peer, resources).await?;
    if rows
        .iter()
        .all(|row| row.remote_epoch.as_deref() == Some(epoch))
    {
        return Ok(false);
    }
    db!(progress::Entity::update_many()
        .col_expr(progress::Column::RemoteEpoch, Expr::value(epoch))
        .col_expr(progress::Column::RemotePosition, Expr::value(0i64))
        .col_expr(progress::Column::Initialized, Expr::value(false))
        .col_expr(progress::Column::AckEpoch, Expr::value(None::<String>))
        .col_expr(progress::Column::AckPosition, Expr::value(None::<i64>))
        .col_expr(progress::Column::AckDigest, Expr::value(None::<String>))
        .filter(progress::Column::ScopeId.eq(&scope.id))
        .filter(progress::Column::PeerId.eq(peer))
        .exec(tx))?;
    Ok(true)
}

pub(super) async fn merge_page(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    resources: &[String],
    page: &PrivatePage,
) -> PrivateResult<PrivateReceiveReceipt> {
    validate_page(scope, resources, page)?;
    let mut changed = false;
    let mut acknowledgements = Vec::with_capacity(page.entries.len());
    for entry in &page.entries {
        changed |= private_merge_in(tx, &entry.state).await?.changed;
        acknowledgements.push(PrivateAck {
            key: entry.state.key.clone(),
            cursor: PrivateCursor {
                epoch: page.head.epoch.clone(),
                position: entry.position,
            },
            digest: entry.digest.clone(),
        });
    }
    Ok(PrivateReceiveReceipt {
        receiver_epoch: scope.epoch.clone(),
        through: page.through.clone(),
        acknowledgements,
        changed,
    })
}

pub(super) async fn finish_bootstrap(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    page: &PrivatePage,
) -> PrivateResult<bool> {
    if scope.initialized || page.has_more {
        return Ok(false);
    }
    db!(scope::Entity::update_many()
        .col_expr(scope::Column::Initialized, Expr::value(true))
        .filter(scope::Column::Id.eq(&scope.id))
        .exec(tx))?;
    Ok(true)
}

async fn receive(
    tx: &DatabaseTransaction,
    scope: scope::Model,
    peer: &str,
    resources: &[String],
    page: &PrivatePage,
    allow_initialize: bool,
) -> PrivateResult<PrivateReceiveReceipt> {
    if !scope.initialized && super::pull::has_pull_binding(tx, &scope.id).await? {
        return Err(PrivateError::PermissionDenied);
    }
    let mut receipt = merge_page(tx, &scope, resources, page).await?;
    receipt.changed |= peer_epoch(tx, &scope, peer, resources, &page.head.epoch).await?;
    for row in member_rows(tx, &scope, peer, resources).await? {
        let next_position = row.remote_position.max(page.through.position as i64);
        let initialized = row.initialized || !page.has_more;
        receipt.changed |= row.remote_position != next_position || row.initialized != initialized;
        let mut active = row.into_active_model();
        active.remote_position = Set(next_position);
        active.initialized = Set(initialized);
        db!(active.update(tx))?;
    }
    if allow_initialize {
        receipt.changed |= finish_bootstrap(tx, &scope, page).await?;
    }
    Ok(receipt)
}

pub async fn private_receive_in(
    tx: &DatabaseTransaction,
    principal: &PrivatePrincipal,
    page: &PrivatePage,
) -> PrivateResult<PrivateReceiveReceipt> {
    let scope = authorize(tx, principal).await?;
    // Only the configured pull bootstrap can establish a new endpoint's initial view.
    receive(
        tx,
        scope,
        &principal.peer_id,
        &principal.resources,
        page,
        false,
    )
    .await
}

pub async fn private_pull_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
    page: &PrivatePage,
) -> PrivateResult<PrivateReceiveReceipt> {
    let scope = authorize_pair(tx, binding).await?;
    receive(
        tx,
        scope,
        &binding.expected_remote_node,
        &binding.resources,
        page,
        true,
    )
    .await
}

pub(super) fn validate_acks(
    scope: &scope::Model,
    resources: &[String],
    acknowledgements: &[PrivateAck],
) -> PrivateResult<()> {
    if acknowledgements.len() > MAX_PAGE_ENTRIES {
        return Err(PrivateError::Capacity);
    }
    let mut seen = BTreeSet::new();
    for ack in acknowledgements {
        if ack.key.scope != row_scope(scope) || !resources.contains(&ack.key.resource) {
            return Err(PrivateError::PermissionDenied);
        }
        causal::cursor(&ack.cursor)?;
        if ack.cursor.position == 0
            || ack.digest.len() != 64
            || !ack
                .digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !seen.insert(&ack.key.resource)
        {
            return Err(PrivateError::Invalid);
        }
    }
    Ok(())
}

async fn acknowledge(
    tx: &DatabaseTransaction,
    scope: &scope::Model,
    peer: &str,
    resources: &[String],
    acknowledgements: &[PrivateAck],
) -> PrivateResult<Vec<AckOutcome>> {
    validate_acks(scope, resources, acknowledgements)?;
    let mut outcomes = Vec::with_capacity(acknowledgements.len());
    for ack in acknowledgements {
        let current = db!(
            value::Entity::find_by_id((scope.id.clone(), ack.key.resource.clone()))
                .select_only()
                .columns([value::Column::Position, value::Column::Digest])
                .into_tuple::<(i64, String)>()
                .one(tx)
        )?;
        if ack.cursor.epoch != scope.epoch
            || !current.is_some_and(|(position, digest)| {
                position as u64 == ack.cursor.position && digest == ack.digest
            })
        {
            outcomes.push(AckOutcome::Superseded);
            continue;
        }
        let row = member_rows(tx, scope, peer, std::slice::from_ref(&ack.key.resource))
            .await?
            .pop()
            .ok_or(PrivateError::Schema)?;
        let mut active = row.into_active_model();
        active.ack_epoch = Set(Some(ack.cursor.epoch.clone()));
        active.ack_position = Set(Some(ack.cursor.position as i64));
        active.ack_digest = Set(Some(ack.digest.clone()));
        db!(active.update(tx))?;
        outcomes.push(AckOutcome::Confirmed);
    }
    Ok(outcomes)
}

pub async fn private_ack_in(
    tx: &DatabaseTransaction,
    principal: &PrivatePrincipal,
    acknowledgements: &[PrivateAck],
) -> PrivateResult<Vec<AckOutcome>> {
    let scope = authorize(tx, principal).await?;
    acknowledge(
        tx,
        &scope,
        &principal.peer_id,
        &principal.resources,
        acknowledgements,
    )
    .await
}

pub async fn private_push_ack_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
    receipt: &PrivateReceiveReceipt,
) -> PrivateResult<Vec<AckOutcome>> {
    let scope = authorize_pair(tx, binding).await?;
    causal::cursor(&receipt.through)?;
    causal::uuid(&receipt.receiver_epoch)?;
    validate_acks(&scope, &binding.resources, &receipt.acknowledgements)?;
    // A superseded source epoch cannot acknowledge current rows, nor reset peer progress.
    if receipt.through.epoch != scope.epoch {
        return Ok(vec![AckOutcome::Superseded; receipt.acknowledgements.len()]);
    }
    if receipt.through.position > scope.head as u64 {
        return Err(PrivateError::Invalid);
    }
    if receipt.acknowledgements.iter().any(|ack| {
        ack.cursor.epoch != receipt.through.epoch || ack.cursor.position > receipt.through.position
    }) {
        return Err(PrivateError::Invalid);
    }
    peer_epoch(
        tx,
        &scope,
        &binding.expected_remote_node,
        &binding.resources,
        &receipt.receiver_epoch,
    )
    .await?;
    acknowledge(
        tx,
        &scope,
        &binding.expected_remote_node,
        &binding.resources,
        &receipt.acknowledgements,
    )
    .await
}

pub async fn private_pair_checkpoint_in(
    tx: &DatabaseTransaction,
    binding: &PrivatePairBinding,
) -> PrivateResult<Option<PrivateCursor>> {
    let scope = authorize_pair(tx, binding).await?;
    let rows = member_rows(
        tx,
        &scope,
        &binding.expected_remote_node,
        &binding.resources,
    )
    .await?;
    let Some(epoch) = rows.first().and_then(|row| row.remote_epoch.as_ref()) else {
        return Ok(None);
    };
    if rows
        .iter()
        .any(|row| row.remote_epoch.as_ref() != Some(epoch))
    {
        return Ok(None);
    }
    let cursor = PrivateCursor {
        epoch: epoch.clone(),
        position: rows
            .iter()
            .map(|row| row.remote_position)
            .min()
            .ok_or(PrivateError::Schema)?
            .try_into()
            .map_err(|_| PrivateError::Schema)?,
    };
    causal::cursor(&cursor).map_err(|_| PrivateError::Schema)?;
    Ok(Some(cursor))
}

pub async fn private_progress_in(
    tx: &DatabaseTransaction,
    key: &PrivateKey,
) -> PrivateResult<Vec<PrivateProgress>> {
    causal::key(key)?;
    let scope = lock_scope(tx, &scope_id(&key.scope)?).await?;
    let value = db!(
        value::Entity::find_by_id((scope.id.clone(), key.resource.clone()))
            .select_only()
            .columns([value::Column::Position, value::Column::Digest])
            .into_tuple::<(i64, String)>()
            .one(tx)
    )?;
    let rows = db!(progress::Entity::find()
        .filter(progress::Column::ScopeId.eq(&scope.id))
        .filter(progress::Column::Resource.eq(&key.resource))
        .filter(progress::Column::Enabled.eq(true))
        .order_by_asc(progress::Column::PeerId)
        .limit((MAX_MEMBERS + 1) as u64)
        .all(tx))?;
    if rows.len() > MAX_MEMBERS {
        return Err(PrivateError::Capacity);
    }
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let denied = db!(pair::Entity::find()
            .filter(pair::Column::ScopeId.eq(&scope.id))
            .filter(pair::Column::PeerId.eq(&row.peer_id))
            .filter(pair::Column::Enabled.eq(true))
            .filter(pair::Column::Denied.eq(true))
            .select_only()
            .column(pair::Column::Id)
            .into_tuple::<String>()
            .one(tx))?
        .is_some();
        let acknowledged = match (&row.ack_epoch, row.ack_position, &row.ack_digest) {
            (Some(epoch), Some(position), Some(_)) if position > 0 => Some(PrivateCursor {
                epoch: epoch.clone(),
                position: position as u64,
            }),
            (None, None, None) => None,
            _ => return Err(PrivateError::Schema),
        };
        let remote_checkpoint = row.remote_epoch.as_ref().map(|epoch| PrivateCursor {
            epoch: epoch.clone(),
            position: row.remote_position as u64,
        });
        for cursor in remote_checkpoint.iter().chain(acknowledged.iter()) {
            causal::cursor(cursor).map_err(|_| PrivateError::Schema)?;
        }
        let status = if !scope.initialized {
            PrivateSyncStatus::Bootstrapping
        } else if denied {
            PrivateSyncStatus::PermissionDenied
        } else if value
            .as_ref()
            .is_some_and(|(position, digest)| ack_matches(&row, &scope.epoch, *position, digest))
        {
            PrivateSyncStatus::Synced
        } else {
            PrivateSyncStatus::Pending
        };
        result.push(PrivateProgress {
            scope: key.scope.clone(),
            peer_id: row.peer_id,
            resource: key.resource.clone(),
            initialized: row.initialized,
            remote_checkpoint,
            acknowledged,
            acknowledged_digest: row.ack_digest,
            status,
        });
    }
    Ok(result)
}
