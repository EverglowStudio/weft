use super::{causal, entities::*, *};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    IntoActiveModel, PaginatorTrait, QueryFilter, QuerySelect, Schema, Set,
    sea_query::{Alias, Expr, ExprTrait, Func, Index, OnConflict, Query},
};
use weft_storage::{StoreError, db};

impl From<sea_orm::DbErr> for PrivateError {
    fn from(_: sea_orm::DbErr) -> Self {
        Self::Database
    }
}

pub(super) fn scope_id(scope: &AccountPrivateScope) -> PrivateResult<String> {
    causal::scope(scope)?;
    Ok(blake3::hash(&encode(scope)?).to_hex().to_string())
}

pub(super) fn encode<T: serde::Serialize>(value: &T) -> PrivateResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|_| PrivateError::Invalid)
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> PrivateResult<T> {
    serde_json::from_slice(bytes).map_err(|_| PrivateError::Schema)
}

pub(super) fn row_scope(row: &scope::Model) -> AccountPrivateScope {
    AccountPrivateScope {
        space: weft_storage::items::ItemSpaceKey {
            app_id: row.app_id.clone(),
            workspace_id: row.workspace_id.clone(),
        },
        account_id: row.account_id.clone(),
    }
}

pub(super) fn row_binding(row: &scope::Model) -> AccountBinding {
    AccountBinding {
        provider: row.provider.clone(),
        remote_id: row.remote_id.clone(),
    }
}

pub(super) fn head(row: &scope::Model) -> PrivateResult<PrivateCursor> {
    let cursor = PrivateCursor {
        epoch: row.epoch.clone(),
        position: row.head.try_into().map_err(|_| PrivateError::Schema)?,
    };
    causal::cursor(&cursor).map_err(|_| PrivateError::Schema)?;
    Ok(cursor)
}

pub(super) async fn lock_scope(tx: &DatabaseTransaction, id: &str) -> PrivateResult<scope::Model> {
    let mut query = scope::Entity::find_by_id(id.to_owned());
    if tx.get_database_backend() == DbBackend::Postgres {
        query = query.lock_exclusive();
    }
    let row = db!(query.one(tx))?.ok_or(PrivateError::NotFound)?;
    head(&row)?;
    if scope_id(&row_scope(&row))? != id {
        return Err(PrivateError::Schema);
    }
    Ok(row)
}

async fn read_scope(connection: &impl ConnectionTrait, id: &str) -> PrivateResult<scope::Model> {
    let row = db!(scope::Entity::find_by_id(id.to_owned()).one(connection))?
        .ok_or(PrivateError::NotFound)?;
    head(&row)?;
    if scope_id(&row_scope(&row))? != id {
        return Err(PrivateError::Schema);
    }
    Ok(row)
}

pub async fn private_ensure_scope_in(
    tx: &DatabaseTransaction,
    scope: &AccountPrivateScope,
    binding: &AccountBinding,
    initialization: ScopeInitialization,
) -> PrivateResult<()> {
    causal::binding(binding)?;
    let id = scope_id(scope)?;
    db!(scope::Entity::insert(scope::ActiveModel {
        id: Set(id.clone()),
        app_id: Set(scope.space.app_id.clone()),
        workspace_id: Set(scope.space.workspace_id.clone()),
        account_id: Set(scope.account_id.clone()),
        provider: Set(binding.provider.clone()),
        remote_id: Set(binding.remote_id.clone()),
        epoch: Set(uuid::Uuid::now_v7().to_string()),
        writer: Set(loro::LoroDoc::new().peer_id().to_string()),
        head: Set(0),
        initialized: Set(initialization == ScopeInitialization::Original),
    })
    .on_conflict(
        OnConflict::column(scope::Column::Id)
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(tx))?;
    let row = lock_scope(tx, &id).await?;
    if row_binding(&row) != *binding {
        return Err(PrivateError::BindingMismatch);
    }
    // An existing bootstrap record never becomes original by re-ensuring it.
    Ok(())
}

pub(super) fn empty(row: &scope::Model, resource: &str) -> PrivateState {
    PrivateState {
        key: PrivateKey {
            scope: row_scope(row),
            resource: resource.into(),
        },
        binding: row_binding(row),
        clock: vec![],
        delete_clock: vec![],
        candidates: vec![],
    }
}

pub(super) async fn value_row(
    tx: &impl ConnectionTrait,
    id: &str,
    resource: &str,
) -> PrivateResult<Option<value::Model>> {
    Ok(db!(value::Entity::find_by_id((
        id.to_owned(),
        resource.to_owned()
    ))
    .one(tx))?)
}

pub(super) fn state_row(row: &scope::Model, value: &value::Model) -> PrivateResult<PrivateState> {
    if value.state.len() > MAX_STATE_BYTES
        || value.revision < 1
        || value.position < 1
        || value.local_counter < 0
    {
        return Err(PrivateError::Schema);
    }
    let state: PrivateState = decode(&value.state)?;
    if value.local_counter > 0 {
        let writer = value
            .local_writer
            .parse::<u64>()
            .map_err(|_| PrivateError::Schema)?;
        if causal::vector(&state.clock)
            .map_err(|_| PrivateError::Schema)?
            .get(&writer)
            .copied()
            .unwrap_or(0)
            < value.local_counter
        {
            return Err(PrivateError::Schema);
        }
    }
    if state.key != empty(row, &value.resource).key
        || state.binding != row_binding(row)
        || state_digest(&state).map_err(|_| PrivateError::Schema)? != value.digest
        || phase_text(causal::phase(&state)) != value.phase
    {
        return Err(PrivateError::Schema);
    }
    Ok(state)
}

pub(super) fn phase_text(phase: PrivatePhase) -> &'static str {
    match phase {
        PrivatePhase::Missing => "missing",
        PrivatePhase::Ready => "ready",
        PrivatePhase::Conflict => "conflict",
        PrivatePhase::Deleted => "deleted",
        PrivatePhase::Bootstrapping => "bootstrapping",
    }
}

fn stored_phase(phase: &str) -> PrivateResult<PrivatePhase> {
    match phase {
        "missing" => Ok(PrivatePhase::Missing),
        "ready" => Ok(PrivatePhase::Ready),
        "conflict" => Ok(PrivatePhase::Conflict),
        "deleted" => Ok(PrivatePhase::Deleted),
        _ => Err(PrivateError::Schema),
    }
}

pub async fn private_read_in(
    tx: &impl ConnectionTrait,
    key: &PrivateKey,
) -> PrivateResult<LocalPrivateView> {
    causal::key(key)?;
    let row = read_scope(tx, &scope_id(&key.scope)?).await?;
    let value = value_row(tx, &row.id, &key.resource).await?;
    let state = value
        .as_ref()
        .map(|value| state_row(&row, value))
        .transpose()?
        .unwrap_or_else(|| empty(&row, &key.resource));
    Ok(LocalPrivateView {
        revision: value.as_ref().map_or(0, |value| value.revision as u64),
        phase: if row.initialized {
            causal::phase(&state)
        } else {
            PrivatePhase::Bootstrapping
        },
        state,
        publication: value.map(|value| PrivateCursor {
            epoch: row.epoch,
            position: value.position as u64,
        }),
    })
}

/// Read only non-secret columns; usable by offline product consistency checks.
pub async fn private_metadata_in(
    tx: &impl ConnectionTrait,
    key: &PrivateKey,
) -> PrivateResult<PrivateMetadata> {
    causal::key(key)?;
    let row = read_scope(tx, &scope_id(&key.scope)?).await?;
    let value = db!(
        value::Entity::find_by_id((row.id.clone(), key.resource.clone()))
            .select_only()
            .columns([
                value::Column::Revision,
                value::Column::Phase,
                value::Column::Position
            ])
            .into_tuple::<(i64, String, i64)>()
            .one(tx)
    )?;
    let (revision, phase, publication) = match value {
        Some((revision, phase, position)) if revision > 0 && position > 0 => (
            revision as u64,
            stored_phase(&phase)?,
            Some(PrivateCursor {
                epoch: row.epoch.clone(),
                position: position as u64,
            }),
        ),
        None => (0, PrivatePhase::Missing, None),
        _ => return Err(PrivateError::Schema),
    };
    Ok(PrivateMetadata {
        key: key.clone(),
        binding: row_binding(&row),
        revision,
        phase: if row.initialized {
            phase
        } else {
            PrivatePhase::Bootstrapping
        },
        publication,
    })
}

pub(super) async fn persist(
    tx: &DatabaseTransaction,
    mut row: scope::Model,
    state: &PrivateState,
    local_dot: Option<Dot>,
) -> PrivateResult<PrivateWriteReceipt> {
    causal::validate(state)?;
    if state.key.scope != row_scope(&row) || state.binding != row_binding(&row) {
        return Err(PrivateError::BindingMismatch);
    }
    let old = value_row(tx, &row.id, &state.key.resource).await?;
    let old_state = old
        .as_ref()
        .map(|value| state_row(&row, value))
        .transpose()?
        .unwrap_or_else(|| empty(&row, &state.key.resource));
    let changed = old_state != *state;
    let revision = old.as_ref().map_or(0, |value| value.revision);
    let phase = if row.initialized {
        causal::phase(state)
    } else {
        PrivatePhase::Bootstrapping
    };
    if !changed {
        return Ok(PrivateWriteReceipt {
            revision: revision as u64,
            phase,
            publication: old.map(|value| PrivateCursor {
                epoch: row.epoch,
                position: value.position as u64,
            }),
            changed: false,
        });
    }
    if old.is_none()
        && db!(value::Entity::find()
            .filter(value::Column::ScopeId.eq(&row.id))
            .count(tx))?
            >= MAX_RESOURCES as u64
    {
        return Err(PrivateError::Capacity);
    }
    let revision = revision.checked_add(1).ok_or(PrivateError::Capacity)?;
    row.head = row.head.checked_add(1).ok_or(PrivateError::Capacity)?;
    let publication = head(&row)?;
    db!(value::Entity::insert(value::ActiveModel {
        scope_id: Set(row.id.clone()),
        resource: Set(state.key.resource.clone()),
        revision: Set(revision),
        local_writer: Set(local_dot
            .map(|dot| dot.writer.to_string())
            .unwrap_or_else(|| old
                .as_ref()
                .map_or_else(String::new, |value| value.local_writer.clone()))),
        local_counter: Set(local_dot.map_or_else(
            || old.as_ref().map_or(0, |value| value.local_counter),
            |dot| dot.counter as i32
        )),
        position: Set(row.head),
        phase: Set(phase_text(causal::phase(state)).into()),
        digest: Set(state_digest(state)?),
        state: Set(encode(state)?)
    })
    .on_conflict(
        OnConflict::columns([value::Column::ScopeId, value::Column::Resource])
            .update_columns([
                value::Column::Revision,
                value::Column::LocalWriter,
                value::Column::LocalCounter,
                value::Column::Position,
                value::Column::Phase,
                value::Column::Digest,
                value::Column::State
            ])
            .to_owned()
    )
    .exec_without_returning(tx))?;
    let next_head = row.head;
    let next_writer = row.writer.clone();
    let mut active = row.into_active_model();
    active.head = Set(next_head);
    active.writer = Set(next_writer);
    db!(active.update(tx))?;
    Ok(PrivateWriteReceipt {
        revision: revision as u64,
        phase,
        publication: Some(publication),
        changed: true,
    })
}

pub async fn private_write_in(
    tx: &DatabaseTransaction,
    write: &PrivateWrite,
) -> PrivateResult<PrivateWriteReceipt> {
    causal::key(&write.key)?;
    causal::uuid(&write.command_id)?;
    let mut write = write.clone();
    if let PrivateIntent::Put(bytes)
    | PrivateIntent::Resolve(bytes)
    | PrivateIntent::Restore(bytes) = &mut write.intent
    {
        *bytes = canonical_payload(bytes)?;
    }
    let id = scope_id(&write.key.scope)?;
    let mut row = lock_scope(tx, &id).await?;
    let digest = blake3::hash(&encode(&write)?).to_hex().to_string();
    if let Some(receipt) = db!(command::Entity::find_by_id((
        id.clone(),
        write.key.resource.clone(),
        write.command_id.clone()
    ))
    .one(tx))?
    {
        if receipt.digest != digest {
            return Err(PrivateError::CommandMismatch);
        }
        return decode(&receipt.receipt);
    }
    if !row.initialized {
        return Err(PrivateError::Bootstrapping);
    }
    let view = private_read_in(tx, &write.key).await?;
    if view.revision != write.expected_revision {
        return Err(PrivateError::Conflict);
    }
    let noop = match (&write.intent, view.phase) {
        (PrivateIntent::Put(bytes), PrivatePhase::Ready) => {
            view.ready_payload() == Some(bytes.as_slice())
        }
        (PrivateIntent::Put(_), PrivatePhase::Missing)
        | (PrivateIntent::Resolve(_), PrivatePhase::Conflict)
        | (PrivateIntent::Restore(_), PrivatePhase::Deleted) => false,
        (PrivateIntent::Delete, PrivatePhase::Deleted) => true,
        (PrivateIntent::Delete, _) => false,
        _ => return Err(PrivateError::InvalidPhase),
    };
    if db!(command::Entity::find()
        .filter(command::Column::ScopeId.eq(&id))
        .count(tx))?
        >= MAX_COMMANDS as u64
    {
        return Err(PrivateError::Capacity);
    }
    let mut state = view.state;
    let mut local_dot = None;
    if !noop {
        let mut writer = row
            .writer
            .parse::<u64>()
            .map_err(|_| PrivateError::Schema)?;
        let mut seen = causal::vector(&state.clock)?;
        let previous = value_row(tx, &id, &write.key.resource).await?;
        let allocated = previous
            .as_ref()
            .filter(|value| value.local_writer == row.writer)
            .map_or(0, |value| value.local_counter);
        if seen.get(&writer).copied().unwrap_or(0) > allocated {
            // A restored database or a coincident peer ID must not allocate an
            // already occupied writer stream. Persist the replacement with the write.
            writer = (0..MAX_CLOCK_WRITERS)
                .map(|_| loro::LoroDoc::new().peer_id())
                .find(|peer| !seen.contains_key(peer))
                .ok_or(PrivateError::Capacity)?;
            row.writer = writer.to_string();
        }
        let end = seen
            .get(&writer)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(PrivateError::Capacity)?;
        let dot = Dot {
            writer,
            counter: end as u32,
        };
        local_dot = Some(dot);
        seen.set_last(loro::ID::new(writer, end - 1));
        state.clock = causal::clock(&seen)?;
        state.candidates.clear();
        match &write.intent {
            PrivateIntent::Delete => {
                let mut deleted = causal::vector(&state.delete_clock)?;
                deleted.set_last(loro::ID::new(writer, end - 1));
                state.delete_clock = causal::clock(&deleted)?;
            }
            PrivateIntent::Put(bytes)
            | PrivateIntent::Resolve(bytes)
            | PrivateIntent::Restore(bytes) => {
                state.candidates.push(Candidate {
                    dot,
                    delete_clock_seen: state.delete_clock.clone(),
                    payload: bytes.clone(),
                });
            }
        }
    }
    let receipt = persist(tx, row, &state, local_dot).await?;
    db!(command::Entity::insert(command::ActiveModel {
        scope_id: Set(id),
        resource: Set(write.key.resource),
        command_id: Set(write.command_id),
        digest: Set(digest),
        receipt: Set(encode(&receipt)?)
    })
    .exec_without_returning(tx))?;
    Ok(receipt)
}

pub async fn private_merge_in(
    tx: &DatabaseTransaction,
    state: &PrivateState,
) -> PrivateResult<PrivateWriteReceipt> {
    causal::validate(state)?;
    let row = lock_scope(tx, &scope_id(&state.key.scope)?).await?;
    if row_binding(&row) != state.binding {
        return Err(PrivateError::BindingMismatch);
    }
    let previous = private_read_in(tx, &state.key).await?.state;
    persist(tx, row, &merge_states(&previous, state)?, None).await
}

pub async fn ensure_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    let schema = Schema::new(connection.get_database_backend());
    for mut table in [
        schema.create_table_from_entity(scope::Entity),
        schema.create_table_from_entity(value::Entity),
        schema.create_table_from_entity(command::Entity),
        schema.create_table_from_entity(grant::Entity),
        schema.create_table_from_entity(pair::Entity),
        schema.create_table_from_entity(progress::Entity),
    ] {
        db!(connection.execute(table.if_not_exists()))?;
    }
    db!(connection.execute(
        Index::create()
            .name("weft_private_current_position")
            .table(value::Entity)
            .col(value::Column::ScopeId)
            .col(value::Column::Position)
            .unique()
            .if_not_exists()
    ))?;
    db!(connection.execute(
        Index::create()
            .name("weft_private_grant_member")
            .table(grant::Entity)
            .col(grant::Column::ScopeId)
            .col(grant::Column::PeerId)
            .if_not_exists()
    ))?;
    db!(connection.execute(
        Index::create()
            .name("weft_private_pair_member")
            .table(pair::Entity)
            .col(pair::Column::ScopeId)
            .col(pair::Column::PeerId)
            .if_not_exists()
    ))?;
    Ok(())
}

/// Validate the layout without loading any payload or capability row.
pub async fn validate_schema(connection: &impl ConnectionTrait) -> Result<(), StoreError> {
    db!(scope::Entity::find().limit(0).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(value::Entity::find().limit(0).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(command::Entity::find().limit(0).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(grant::Entity::find().limit(0).all(connection)).map_err(|_| StoreError::Schema)?;
    db!(pair::Entity::find().limit(0).all(connection)).map_err(|_| StoreError::Schema)?;
    if pull_table_exists(connection).await? {
        db!(pull_binding::Entity::find().limit(0).all(connection))
            .map_err(|_| StoreError::Schema)?;
    }
    db!(progress::Entity::find().limit(0).all(connection)).map_err(|_| StoreError::Schema)?;
    Ok(())
}

/// The original six tables are sufficient before local pull admission.
pub(super) async fn pull_table_exists(
    connection: &impl ConnectionTrait,
) -> Result<bool, sea_orm::DbErr> {
    let mut query = Query::select();
    let name = "weft_private_pull_binding";
    query.expr(Expr::value(1));
    if connection.get_database_backend() == DbBackend::Sqlite {
        query
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("name")).eq(name));
    } else {
        query
            .from((Alias::new("information_schema"), Alias::new("tables")))
            .and_where(
                Expr::col(Alias::new("table_schema")).eq(Func::cust(Alias::new("current_schema"))),
            )
            .and_where(Expr::col(Alias::new("table_name")).eq(name));
    }
    Ok(db!(connection.query_one(&query))?.is_some())
}
