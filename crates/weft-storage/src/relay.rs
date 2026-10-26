//! Durable opaque delivery with transactional idempotency and permanent withdrawal tombstones.
mod entities;
mod schema;
mod types;

pub(crate) use schema::{create_schema, validate_schema};
pub use types::*;

use crate::{Store, StoreError, repository::db};
use entities::{command as row, metadata};
use row::{Column as C, Entity as E};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    FromQueryResult, IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, ExprTrait},
};

impl Store {
    /// Acceptance is committed before returning. Retrying the same identity returns its current receipt.
    pub async fn relay_submit(&self, envelope: &RelayEnvelope) -> RelayResult<RelayReceipt> {
        envelope.validate()?;
        let transaction = begin(self).await?;
        let result = async {
            let mut metadata = lock(&transaction).await?;
            if let Some(previous) = find(&transaction, &envelope.command).await? {
                matches_command(&previous, &envelope.command)?;
                return receipt(previous);
            }
            let retained = (envelope.context.len() + envelope.payload.len()) as i64;
            let revision = advance(&mut metadata, 1, retained)?;
            let saved = db!(E::insert(row::ActiveModel {
                app_id: Set(envelope.command.target.app_id.clone()),
                workspace_id: Set(envelope.command.target.workspace_id.clone()),
                command_id: Set(envelope.command.command_id.clone()),
                target_node_id: Set(envelope.command.target.node_id.clone()),
                digest: Set(envelope.command.digest.clone()),
                sequence: Set(revision),
                revision: Set(revision),
                withdrawn: Set(false),
                acknowledged_revision: Set(0),
                context: Set(Some(envelope.context.clone())),
                payload: Set(Some(envelope.payload.clone())),
                retained_bytes: Set(retained),
            })
            .exec_with_returning(&transaction))?;
            save_metadata(&transaction, metadata).await?;
            receipt(saved)
        }
        .await;
        finish(transaction, result).await
    }

    /// The digest and target must match; a command cannot be rebound by querying or withdrawing it.
    pub async fn relay_query(&self, command: &RelayCommand) -> RelayResult<RelayReceipt> {
        command.validate()?;
        let saved = find(&self.connection, command)
            .await?
            .filter(|row| row.target_node_id == command.target.node_id)
            .ok_or(RelayError::NotFound)?;
        matches_command(&saved, command)?;
        receipt(saved)
    }

    /// A withdrawal arriving first reserves the same permanent identity as a submitted envelope.
    /// An already returned page may still be in flight; only the application owner arbitrates dispatch.
    pub async fn relay_withdraw(&self, command: &RelayCommand) -> RelayResult<RelayReceipt> {
        command.validate()?;
        let transaction = begin(self).await?;
        let result = async {
            let mut metadata = lock(&transaction).await?;
            let saved = match find(&transaction, command).await? {
                Some(previous) => {
                    matches_command(&previous, command)?;
                    if previous.withdrawn {
                        return receipt(previous);
                    }
                    let revision = advance(&mut metadata, 0, -previous.retained_bytes)?;
                    let mut update = previous.into_active_model();
                    update.revision = Set(revision);
                    update.withdrawn = Set(true);
                    update.context = Set(None);
                    update.payload = Set(None);
                    update.retained_bytes = Set(0);
                    db!(update.update(&transaction))?
                }
                None => {
                    let revision = advance(&mut metadata, 1, 0)?;
                    db!(E::insert(row::ActiveModel {
                        app_id: Set(command.target.app_id.clone()),
                        workspace_id: Set(command.target.workspace_id.clone()),
                        command_id: Set(command.command_id.clone()),
                        target_node_id: Set(command.target.node_id.clone()),
                        digest: Set(command.digest.clone()),
                        sequence: Set(revision),
                        revision: Set(revision),
                        withdrawn: Set(true),
                        acknowledged_revision: Set(0),
                        context: Set(None),
                        payload: Set(None),
                        retained_bytes: Set(0),
                    })
                    .exec_with_returning(&transaction))?
                }
            };
            save_metadata(&transaction, metadata).await?;
            receipt(saved)
        }
        .await;
        finish(transaction, result).await
    }

    /// ACK only after the target commits the delivered state locally. A stale ACK cannot hide withdrawal.
    /// ACK discards forwarded bytes, retaining idempotency and withdrawal facts without a time-based expiry.
    pub async fn relay_acknowledge(&self, request: &AcknowledgeRelay) -> RelayResult<RelayReceipt> {
        request.validate()?;
        let transaction = begin(self).await?;
        let result = async {
            let mut metadata = lock(&transaction).await?;
            let previous = find(&transaction, &request.command)
                .await?
                .filter(|row| row.target_node_id == request.command.target.node_id)
                .ok_or(RelayError::NotFound)?;
            matches_command(&previous, &request.command)?;
            let revision = request.revision as i64;
            if revision != previous.sequence && revision != previous.revision {
                return Err(RelayError::InvalidRequest);
            }
            if revision != previous.revision || previous.acknowledged_revision == revision {
                return receipt(previous);
            }
            metadata.retained_bytes = metadata
                .retained_bytes
                .checked_sub(previous.retained_bytes)
                .filter(|bytes| *bytes >= 0)
                .ok_or(RelayError::Schema)?;
            let mut update = previous.into_active_model();
            update.acknowledged_revision = Set(revision);
            update.context = Set(None);
            update.payload = Set(None);
            update.retained_bytes = Set(0);
            let saved = db!(update.update(&transaction))?;
            save_metadata(&transaction, metadata).await?;
            receipt(saved)
        }
        .await;
        finish(transaction, result).await
    }

    /// Pull never acknowledges. Pages contain each command's latest state, ordered by change revision.
    pub async fn relay_pull(&self, request: &PullRelay) -> RelayResult<RelayPage> {
        request.validate()?;
        let transaction = begin(self).await?;
        let result = async {
            // Serialize the metadata and byte reads with mutations, including other PG processes.
            lock(&transaction).await?;
            let candidates = db!(for_target(&request.target)
                .select_only()
                .columns([C::CommandId, C::Revision, C::RetainedBytes])
                .filter(C::Revision.gt(request.after as i64))
                .filter(Expr::col(C::AcknowledgedRevision).lt(Expr::col(C::Revision)))
                .order_by_asc(C::Revision)
                .limit(u64::from(request.limit) + 1)
                .into_model::<Candidate>()
                .all(&transaction))?;
            let mut selected = Vec::new();
            let mut bytes = 0;
            let mut through = request.after;
            let mut has_more = false;
            for candidate in candidates {
                let size = usize::try_from(candidate.retained_bytes)
                    .ok()
                    .and_then(|size| size.checked_add(RELAY_ENTRY_OVERHEAD))
                    .filter(|size| *size <= MAX_RELAY_PAGE_BYTES)
                    .ok_or(RelayError::Schema)?;
                if selected.len() == request.limit as usize || bytes + size > MAX_RELAY_PAGE_BYTES {
                    has_more = true;
                    break;
                }
                bytes += size;
                through = candidate.revision as u64;
                selected.push(candidate.command_id);
            }
            let entries = if selected.is_empty() {
                Vec::new()
            } else {
                db!(for_target(&request.target)
                    .filter(C::CommandId.is_in(selected))
                    .order_by_asc(C::Revision)
                    .all(&transaction))?
                .into_iter()
                .map(delivery)
                .collect::<RelayResult<Vec<_>>>()?
            };
            Ok(RelayPage {
                entries,
                through,
                has_more,
            })
        }
        .await;
        finish(transaction, result).await
    }
}

#[derive(FromQueryResult)]
struct Candidate {
    command_id: String,
    revision: i64,
    retained_bytes: i64,
}

async fn begin(store: &Store) -> RelayResult<DatabaseTransaction> {
    let backend = store.connection.get_database_backend();
    Ok(db!(store.connection.begin_with_options(
        sea_orm::TransactionOptions {
            isolation_level: (backend == DbBackend::Postgres)
                .then_some(sea_orm::IsolationLevel::ReadCommitted),
            sqlite_transaction_mode: (backend == DbBackend::Sqlite)
                .then_some(sea_orm::SqliteTransactionMode::Immediate),
            ..Default::default()
        }
    ))?)
}

async fn lock(transaction: &DatabaseTransaction) -> RelayResult<metadata::Model> {
    // The first statement is a write: PG locks this row until COMMIT, and SQLite obtains its writer lock.
    // No actor, process-local mutex, or read-before-insert check is relied on for deduplication.
    let changed = db!(metadata::Entity::update_many()
        .col_expr(metadata::Column::Id, Expr::value(1))
        .filter(metadata::Column::Id.eq(1))
        .filter(metadata::Column::SchemaVersion.eq(schema::SCHEMA_VERSION))
        .exec(transaction))?;
    if changed.rows_affected != 1 {
        return Err(RelayError::Schema);
    }
    db!(metadata::Entity::find_by_id(1).one(transaction))?.ok_or(RelayError::Schema)
}

fn advance(metadata: &mut metadata::Model, commands: i64, retained: i64) -> RelayResult<i64> {
    let next = metadata.head.checked_add(1).ok_or(RelayError::Capacity)?;
    let count = metadata
        .commands
        .checked_add(commands)
        .ok_or(RelayError::Capacity)?;
    let bytes = metadata
        .retained_bytes
        .checked_add(retained)
        .ok_or(RelayError::Capacity)?;
    if count > MAX_RELAY_COMMANDS || bytes > MAX_RELAY_RETAINED_BYTES {
        return Err(RelayError::Capacity);
    }
    if count < 0 || bytes < 0 || next <= 0 {
        return Err(RelayError::Schema);
    }
    metadata.head = next;
    metadata.commands = count;
    metadata.retained_bytes = bytes;
    Ok(next)
}

async fn save_metadata(
    transaction: &DatabaseTransaction,
    value: metadata::Model,
) -> RelayResult<()> {
    // IntoActiveModel marks fields unchanged, so explicitly set the modified accounting fields.
    let update = metadata::ActiveModel {
        id: Set(value.id),
        schema_version: Set(value.schema_version),
        head: Set(value.head),
        commands: Set(value.commands),
        retained_bytes: Set(value.retained_bytes),
    };
    db!(update.update(transaction))?;
    crate::notify_changed(transaction)
        .await
        .map_err(StoreError::from)?;
    Ok(())
}

async fn finish<T>(transaction: DatabaseTransaction, result: RelayResult<T>) -> RelayResult<T> {
    match result {
        Ok(value) => {
            db!(transaction.commit())?;
            Ok(value)
        }
        Err(error) => {
            db!(transaction.rollback())?;
            Err(error)
        }
    }
}

fn for_target(target: &RelayTarget) -> sea_orm::Select<E> {
    E::find()
        .filter(C::AppId.eq(&target.app_id))
        .filter(C::WorkspaceId.eq(&target.workspace_id))
        .filter(C::TargetNodeId.eq(&target.node_id))
}
async fn find(
    connection: &impl ConnectionTrait,
    command: &RelayCommand,
) -> RelayResult<Option<row::Model>> {
    Ok(db!(E::find_by_id((
        command.target.app_id.clone(),
        command.target.workspace_id.clone(),
        command.command_id.clone(),
    ))
    .one(connection))?)
}
fn matches_command(row: &row::Model, command: &RelayCommand) -> RelayResult<()> {
    if row.target_node_id != command.target.node_id || row.digest != command.digest {
        return Err(RelayError::Conflict);
    }
    Ok(())
}
fn receipt(row: row::Model) -> RelayResult<RelayReceipt> {
    let value = RelayReceipt {
        command: RelayCommand {
            target: RelayTarget {
                app_id: row.app_id,
                workspace_id: row.workspace_id,
                node_id: row.target_node_id,
            },
            command_id: row.command_id,
            digest: row.digest,
        },
        sequence: row.sequence as u64,
        revision: row.revision as u64,
        withdrawn: row.withdrawn,
        acknowledged_revision: row.acknowledged_revision as u64,
    };
    value.validate()?;
    Ok(value)
}
fn delivery(mut row: row::Model) -> RelayResult<RelayDelivery> {
    let value = RelayDelivery {
        payload: row.payload.take(),
        context: row.context.take(),
        receipt: receipt(row)?,
    };
    value.validate()?;
    Ok(value)
}
