//! Durable opaque delivery with transactional idempotency and permanent withdrawal tombstones.
mod entities;
mod schema;
mod types;

pub(crate) use schema::{create_schema, validate_schema};
pub use types::*;

use crate::{
    Store,
    ledger::{self, LedgerError, Page, ReceiptState},
    repository::db,
};
use entities::{command as row, metadata};
use row::{Column as C, Entity as E};
use sea_orm::{
    AccessMode, ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend,
    EntityTrait, FromQueryResult, IntoActiveModel, IsolationLevel, QueryFilter, QueryOrder,
    QuerySelect, Set, TransactionTrait,
    sea_query::{Expr, ExprTrait},
};

impl Store {
    /// Acceptance is committed before returning. Retrying the same identity returns its current receipt.
    pub async fn relay_submit(&self, envelope: &RelayEnvelope) -> RelayResult<RelayReceipt> {
        envelope.validate()?;
        let mut scope = self.relay_scope().await?;
        let transaction = &scope.transaction;
        let result = async {
            if let Some(previous) = find(transaction, &envelope.command).await? {
                matches_command(&previous, &envelope.command)?;
                return receipt(previous);
            }
            let retained = (envelope.context.len() + envelope.payload.len()) as i64;
            let revision = advance(&mut scope.state, 1, retained)?;
            let saved = insert(transaction, &envelope.command, revision, Some(envelope)).await?;
            crate::notify_changed(transaction).await?;
            receipt(saved)
        }
        .await;
        scope
            .finish(result, RelayError::from, RelayError::Rollback)
            .await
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
        let mut scope = self.relay_scope().await?;
        let transaction = &scope.transaction;
        let result = async {
            let saved = match find(transaction, command).await? {
                Some(previous) => {
                    matches_command(&previous, command)?;
                    if !state(&previous).withdraw() {
                        return receipt(previous);
                    }
                    let revision = advance(&mut scope.state, 0, -previous.retained_bytes)?;
                    let mut update = previous.into_active_model();
                    update.revision = Set(revision);
                    update.withdrawn = Set(true);
                    update.context = Set(None);
                    update.payload = Set(None);
                    update.retained_bytes = Set(0);
                    db!(update.update(transaction))?
                }
                None => {
                    let revision = advance(&mut scope.state, 1, 0)?;
                    insert(transaction, command, revision, None).await?
                }
            };
            crate::notify_changed(transaction).await?;
            receipt(saved)
        }
        .await;
        scope
            .finish(result, RelayError::from, RelayError::Rollback)
            .await
    }

    /// ACK only after the target commits the delivered state locally. A stale ACK cannot hide withdrawal.
    /// ACK discards forwarded bytes, retaining idempotency and withdrawal facts without a time-based expiry.
    pub async fn relay_acknowledge(&self, request: &AcknowledgeRelay) -> RelayResult<RelayReceipt> {
        request.validate()?;
        let mut scope = self.relay_scope().await?;
        let transaction = &scope.transaction;
        let result = async {
            let previous = find(transaction, &request.command)
                .await?
                .filter(|row| row.target_node_id == request.command.target.node_id)
                .ok_or(RelayError::NotFound)?;
            matches_command(&previous, &request.command)?;
            let revision = request.revision as i64;
            if !state(&previous).acknowledge(revision)? {
                return receipt(previous);
            }
            scope.state.retained_bytes = ledger::charge(
                scope.state.retained_bytes,
                -previous.retained_bytes,
                MAX_RELAY_RETAINED_BYTES,
            )?;
            let mut update = previous.into_active_model();
            update.acknowledged_revision = Set(revision);
            update.context = Set(None);
            update.payload = Set(None);
            update.retained_bytes = Set(0);
            let saved = db!(update.update(transaction))?;
            crate::notify_changed(transaction).await?;
            receipt(saved)
        }
        .await;
        scope
            .finish(result, RelayError::from, RelayError::Rollback)
            .await
    }

    /// Pull never acknowledges. Pages contain each command's latest state, ordered by change revision.
    /// Executes in a non-mutating read-only snapshot so `ReadOnly`-fenced stores
    /// serve pulls without writes or WAL traffic.
    pub async fn relay_pull(&self, request: &PullRelay) -> RelayResult<RelayPage> {
        request.validate()?;
        let connection = self.read_connection();
        let (isolation, access) = if connection.get_database_backend() == DbBackend::Postgres {
            (
                Some(IsolationLevel::RepeatableRead),
                Some(AccessMode::ReadOnly),
            )
        } else {
            (None, None)
        };
        let transaction = db!(connection.begin_with_config(isolation, access))?;
        let result = async {
            db!(metadata::Entity::find_by_id(1).one(&transaction))?
                .ok_or(RelayError::Schema)?;
            let candidates = db!(ledger::sequence_page(
                for_target(&request.target),
                C::Revision,
                request.after,
                request.limit
            )
            .select_only()
            .columns([C::CommandId, C::Revision, C::RetainedBytes])
            .filter(Expr::col(C::AcknowledgedRevision).lt(Expr::col(C::Revision)))
            .into_model::<Candidate>()
            .all(&transaction))?;
            let selected = Page::collect(
                candidates,
                request.after,
                request.limit,
                MAX_RELAY_PAGE_BYTES,
                || RelayError::Schema,
                |candidate| {
                    let size = usize::try_from(candidate.retained_bytes)
                        .ok()
                        .and_then(|size| size.checked_add(RELAY_ENTRY_OVERHEAD))
                        .filter(|size| *size <= MAX_RELAY_PAGE_BYTES)
                        .ok_or(RelayError::Schema)?;
                    Ok::<_, RelayError>((candidate.revision as u64, size, candidate.command_id))
                },
            )?;
            let entries = if selected.entries.is_empty() {
                Vec::new()
            } else {
                db!(for_target(&request.target)
                    .filter(C::CommandId.is_in(selected.entries))
                    .order_by_asc(C::Revision)
                    .all(&transaction))?
                .into_iter()
                .map(delivery)
                .collect::<RelayResult<Vec<_>>>()?
            };
            Ok(RelayPage {
                entries,
                through: selected.through,
                has_more: selected.has_more,
            })
        }
        .await;
        ledger::finish(transaction, result, RelayError::from, RelayError::Rollback).await
    }
    async fn relay_scope(&self) -> RelayResult<ledger::Scope<metadata::Entity>> {
        Ok(
            ledger::Scope::open_fenced(self, metadata::Entity, metadata::Column::Id, 1)
                .await?,
        )
    }
}

#[derive(FromQueryResult)]
struct Candidate {
    command_id: String,
    revision: i64,
    retained_bytes: i64,
}

async fn insert(
    tx: &DatabaseTransaction,
    command: &RelayCommand,
    revision: i64,
    envelope: Option<&RelayEnvelope>,
) -> RelayResult<row::Model> {
    Ok(db!(E::insert(row::ActiveModel {
        app_id: Set(command.target.app_id.clone()),
        workspace_id: Set(command.target.workspace_id.clone()),
        command_id: Set(command.command_id.clone()),
        target_node_id: Set(command.target.node_id.clone()),
        digest: Set(command.digest.clone()),
        sequence: Set(revision),
        revision: Set(revision),
        withdrawn: Set(envelope.is_none()),
        acknowledged_revision: Set(0),
        context: Set(envelope.map(|e| e.context.clone())),
        payload: Set(envelope.map(|e| e.payload.clone())),
        retained_bytes: Set(envelope.map_or(0, |e| (e.context.len() + e.payload.len()) as i64)),
    })
    .exec_with_returning(tx))?)
}

fn state(row: &row::Model) -> ReceiptState {
    ReceiptState {
        sequence: row.sequence,
        revision: row.revision,
        withdrawn: row.withdrawn,
        acknowledged: row.acknowledged_revision,
    }
}

fn advance(metadata: &mut metadata::Model, commands: i64, retained: i64) -> RelayResult<i64> {
    const BUDGET: ledger::Budget = ledger::Budget {
        rows: MAX_RELAY_COMMANDS,
        bytes: MAX_RELAY_RETAINED_BYTES,
    };
    BUDGET.apply(
        &mut metadata.commands,
        &mut metadata.retained_bytes,
        commands,
        retained,
    )?;
    Ok(ledger::advance(&mut metadata.head)?)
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
    ledger::verify(&row.target_node_id, &command.target.node_id)?;
    Ok(ledger::verify(&row.digest, &command.digest)?)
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

impl From<LedgerError> for RelayError {
    fn from(error: LedgerError) -> Self {
        match error {
            LedgerError::Conflict => Self::Conflict,
            LedgerError::Capacity => Self::Capacity,
            LedgerError::Corrupt => Self::Schema,
            LedgerError::InvalidRevision => Self::InvalidRequest,
            LedgerError::Fenced => Self::Fenced,
            LedgerError::Database(error) => error.into(),
            LedgerError::Rollback(failure) => Self::Rollback(failure.map(Self::from)),
        }
    }
}
