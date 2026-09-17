//! Independent operation counter: immutable facts, receiver log sequences, and contiguous remote cursors persist in one transaction.
//! The existing Owner serializes all calls; PG also locks the workspace row to cover other service processes.
use crate::{
    Store, StoreError,
    entities::{replica_cursor as cursor, replica_fact as fact, replica_workspace as workspace},
    repository::db,
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait,
    QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait, sea_query::OnConflict,
};

pub const MAX_REPLICA_PAGE: u32 = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaOperation {
    pub id: String,
    pub kind: String,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalEntry {
    pub sequence: u64,
    pub operation: ReplicaOperation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaSnapshot {
    pub workspace_id: String,
    /// A UUID generated and persisted per database workspace, not a device key or authentication identity.
    pub replica_id: String,
    pub head: u64,
    pub total: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaPage {
    pub replica_id: String,
    pub head: u64,
    pub through: u64,
    pub entries: Vec<JournalEntry>,
}

impl Store {
    pub async fn replica_snapshot(&self, workspace: &str) -> Result<ReplicaSnapshot, StoreError> {
        validate_workspace(workspace)?;
        let transaction = db!(self.connection.begin())?;
        let result = async {
            let row = lock_workspace(&transaction, workspace).await?;
            snapshot(&row)
        }
        .await;
        finish(transaction, result).await
    }

    /// The same ID and content return the current projection, independently of the original counter's historical receipt semantics.
    pub async fn replica_add(
        &self,
        workspace: &str,
        operation: ReplicaOperation,
    ) -> Result<ReplicaSnapshot, StoreError> {
        validate_workspace(workspace)?;
        let delta = validate_operation(&operation)?;
        let transaction = db!(self.connection.begin())?;
        let result = async {
            let mut row = lock_workspace(&transaction, workspace).await?;
            if append(&transaction, &mut row, operation, delta).await? {
                save_projection(&transaction, &row).await?;
                notify(&transaction).await?;
            }
            snapshot(&row)
        }
        .await;
        finish(transaction, result).await
    }

    /// The page head and log come from the same locked view; through equals after for an empty page.
    pub async fn replica_page(
        &self,
        workspace: &str,
        after: u64,
        limit: u32,
    ) -> Result<ReplicaPage, StoreError> {
        validate_workspace(workspace)?;
        if !(1..=MAX_REPLICA_PAGE).contains(&limit) || after > i64::MAX as u64 {
            return Err(StoreError::InvalidPage);
        }
        let transaction = db!(self.connection.begin())?;
        let result = async {
            let row = lock_workspace(&transaction, workspace).await?;
            let current = snapshot(&row)?;
            if after > current.head {
                return Err(StoreError::InvalidPage);
            }
            let rows = db!(fact::Entity::find()
                .filter(fact::Column::WorkspaceId.eq(workspace))
                .filter(fact::Column::Sequence.gt(after as i64))
                .filter(fact::Column::Sequence.lte(row.head))
                .order_by_asc(fact::Column::Sequence)
                .limit(u64::from(limit))
                .all(&transaction))?;
            let mut through = after;
            let mut entries = Vec::with_capacity(rows.len());
            for fact in rows {
                through += 1;
                if fact.sequence < 1 || fact.sequence as u64 != through {
                    return Err(StoreError::Schema);
                }
                entries.push(JournalEntry {
                    sequence: through,
                    operation: ReplicaOperation {
                        id: fact.operation_id,
                        kind: fact.kind,
                        payload: fact.payload,
                    },
                });
            }
            if entries.len() < limit as usize && through != current.head {
                return Err(StoreError::Schema);
            }
            Ok(ReplicaPage {
                replica_id: current.replica_id,
                head: current.head,
                through,
                entries,
            })
        }
        .await;
        finish(transaction, result).await
    }

    pub async fn replica_cursor(&self, workspace: &str, remote: &str) -> Result<u64, StoreError> {
        validate_workspace(workspace)?;
        validate_remote(remote)?;
        read_cursor(&self.connection, workspace, remote).await
    }

    /// Reject gaps, out-of-range values, and stale cursors. After a lost response, reread the persisted cursor before requesting the next page.
    /// Remote sequences advance only that remote cursor; new facts get local sequences so they can be forwarded to a third peer.
    pub async fn replica_import(
        &self,
        workspace: &str,
        remote: &str,
        expected_cursor: u64,
        through: u64,
        entries: Vec<JournalEntry>,
    ) -> Result<ReplicaSnapshot, StoreError> {
        validate_workspace(workspace)?;
        validate_remote(remote)?;
        if entries.len() > MAX_REPLICA_PAGE as usize
            || through > i64::MAX as u64
            || expected_cursor > through
            || through - expected_cursor != entries.len() as u64
        {
            return Err(StoreError::InvalidPage);
        }
        let mut deltas = Vec::with_capacity(entries.len());
        for (index, entry) in entries.iter().enumerate() {
            if entry.sequence != expected_cursor + index as u64 + 1 {
                return Err(StoreError::InvalidPage);
            }
            deltas.push(validate_operation(&entry.operation)?);
        }
        let transaction = db!(self.connection.begin())?;
        let result = async {
            let mut row = lock_workspace(&transaction, workspace).await?;
            let known = read_cursor(&transaction, workspace, remote).await?;
            if known != expected_cursor {
                return Err(StoreError::CursorConflict);
            }
            let mut changed = false;
            for (entry, delta) in entries.into_iter().zip(deltas) {
                changed |= append(&transaction, &mut row, entry.operation, delta).await?;
            }
            if changed {
                save_projection(&transaction, &row).await?;
            }
            if through != known {
                db!(cursor::Entity::insert(cursor::ActiveModel {
                    workspace_id: Set(workspace.to_owned()),
                    remote_id: Set(remote.to_owned()),
                    through: Set(through as i64),
                })
                .on_conflict(
                    OnConflict::columns([cursor::Column::WorkspaceId, cursor::Column::RemoteId])
                        .update_column(cursor::Column::Through)
                        .to_owned()
                )
                .exec_without_returning(&transaction))?;
                // Even a batch containing only duplicates commits a persistent cursor, so wake other service processes.
                notify(&transaction).await?;
            }
            snapshot(&row)
        }
        .await;
        finish(transaction, result).await
    }
}

fn validate_workspace(value: &str) -> Result<(), StoreError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    {
        return Err(StoreError::InvalidWorkspace);
    }
    Ok(())
}

fn validate_remote(value: &str) -> Result<(), StoreError> {
    if value.is_empty() || value.len() > 128 {
        return Err(StoreError::InvalidReplica);
    }
    Ok(())
}

fn validate_operation(operation: &ReplicaOperation) -> Result<i64, StoreError> {
    if operation.id.is_empty()
        || operation.id.len() > 128
        || operation.kind != "counter.add.v1"
        || operation.payload.is_empty()
        || operation.payload.len() > 20
    {
        return Err(StoreError::InvalidOperation);
    }
    let text = std::str::from_utf8(&operation.payload).map_err(|_| StoreError::InvalidOperation)?;
    let delta = text
        .parse::<i64>()
        .map_err(|_| StoreError::InvalidOperation)?;
    if delta.to_string() != text {
        return Err(StoreError::InvalidOperation);
    }
    Ok(delta)
}

async fn lock_workspace(
    transaction: &DatabaseTransaction,
    id: &str,
) -> Result<workspace::Model, StoreError> {
    // Read and lock after INSERT ON CONFLICT so two PG processes accessing it for the first time still create only one identity.
    db!(workspace::Entity::insert(workspace::ActiveModel {
        workspace_id: Set(id.to_owned()),
        replica_id: Set(uuid::Uuid::new_v4().to_string()),
        head: Set(0),
        total: Set("0".to_owned()),
    })
    .on_conflict(
        OnConflict::column(workspace::Column::WorkspaceId)
            .do_nothing()
            .to_owned()
    )
    .exec_without_returning(transaction))?;
    let query = workspace::Entity::find_by_id(id.to_owned());
    let query = if transaction.get_database_backend() == DbBackend::Postgres {
        query.lock_exclusive()
    } else {
        query
    };
    let row = db!(query.one(transaction))?.ok_or(StoreError::Schema)?;
    snapshot(&row)?;
    Ok(row)
}

fn snapshot(row: &workspace::Model) -> Result<ReplicaSnapshot, StoreError> {
    let head = u64::try_from(row.head).map_err(|_| StoreError::Schema)?;
    let total = row.total.parse::<i128>().map_err(|_| StoreError::Schema)?;
    if total.to_string() != row.total {
        return Err(StoreError::Schema);
    }
    Ok(ReplicaSnapshot {
        workspace_id: row.workspace_id.clone(),
        replica_id: row.replica_id.clone(),
        head,
        total: row.total.clone(),
    })
}

async fn read_cursor(
    connection: &impl ConnectionTrait,
    workspace: &str,
    remote: &str,
) -> Result<u64, StoreError> {
    let row =
        db!(cursor::Entity::find_by_id((workspace.to_owned(), remote.to_owned())).one(connection))?;
    row.map(|row| u64::try_from(row.through).map_err(|_| StoreError::Schema))
        .unwrap_or(Ok(0))
}

async fn append(
    transaction: &DatabaseTransaction,
    row: &mut workspace::Model,
    operation: ReplicaOperation,
    delta: i64,
) -> Result<bool, StoreError> {
    if let Some(previous) = db!(fact::Entity::find_by_id((
        row.workspace_id.clone(),
        operation.id.clone()
    ))
    .one(transaction))?
    {
        return if previous.kind == operation.kind && previous.payload == operation.payload {
            Ok(false)
        } else {
            Err(StoreError::Conflict)
        };
    }
    let head = row.head.checked_add(1).ok_or(StoreError::Overflow)?;
    // With at most i64::MAX facts of type i64, partial sums fit in i128 regardless of arrival order.
    let total = row
        .total
        .parse::<i128>()
        .map_err(|_| StoreError::Schema)?
        .checked_add(i128::from(delta))
        .ok_or(StoreError::Overflow)?;
    db!(fact::ActiveModel {
        workspace_id: Set(row.workspace_id.clone()),
        operation_id: Set(operation.id),
        sequence: Set(head),
        kind: Set(operation.kind),
        payload: Set(operation.payload),
    }
    .insert(transaction))?;
    row.head = head;
    row.total = total.to_string();
    Ok(true)
}

async fn save_projection(
    transaction: &DatabaseTransaction,
    row: &workspace::Model,
) -> Result<(), StoreError> {
    let mut update: workspace::ActiveModel = row.clone().into();
    update.head = Set(row.head);
    update.total = Set(row.total.clone());
    db!(update.update(transaction))?;
    Ok(())
}

async fn notify(_transaction: &DatabaseTransaction) -> Result<(), StoreError> {
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    if _transaction.get_database_backend() == DbBackend::Postgres {
        crate::changes::notify(_transaction).await?;
    }
    Ok(())
}

async fn finish<T>(
    transaction: DatabaseTransaction,
    result: Result<T, StoreError>,
) -> Result<T, StoreError> {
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    fn operation(id: &str) -> ReplicaOperation {
        ReplicaOperation {
            id: id.to_owned(),
            kind: "counter.add.v1".to_owned(),
            payload: i64::MAX.to_string().into_bytes(),
        }
    }

    #[tokio::test]
    async fn head_bound_rolls_back_batch_and_allows_dedup_at_capacity() {
        let store = Store::open("sqlite::memory:").await.unwrap();
        store.replica_snapshot("boundary").await.unwrap();
        // Set the capacity boundary directly rather than generating i64::MAX facts in the test.
        let mut row: workspace::ActiveModel = workspace::Entity::find_by_id("boundary")
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap()
            .into();
        row.head = Set(i64::MAX - 1);
        row.total = Set((i128::from(i64::MAX - 1) * i128::from(i64::MAX)).to_string());
        row.update(&store.connection).await.unwrap();
        let before = store.replica_snapshot("boundary").await.unwrap();
        let entries = vec![
            JournalEntry {
                sequence: 1,
                operation: operation("one"),
            },
            JournalEntry {
                sequence: 2,
                operation: operation("two"),
            },
        ];
        assert!(matches!(
            store
                .replica_import("boundary", "remote", 0, 2, entries)
                .await,
            Err(StoreError::Overflow)
        ));
        assert_eq!(store.replica_snapshot("boundary").await.unwrap(), before);
        assert_eq!(store.replica_cursor("boundary", "remote").await.unwrap(), 0);
        assert!(
            fact::Entity::find_by_id(("boundary".to_owned(), "one".to_owned()))
                .one(&store.connection)
                .await
                .unwrap()
                .is_none()
        );
        let full = store
            .replica_add("boundary", operation("one"))
            .await
            .unwrap();
        assert_eq!(full.head, i64::MAX as u64);
        assert_eq!(
            full.total,
            (i128::from(i64::MAX) * i128::from(i64::MAX)).to_string()
        );
        assert_eq!(
            store
                .replica_add("boundary", operation("one"))
                .await
                .unwrap(),
            full
        );
        assert!(matches!(
            store.replica_add("boundary", operation("two")).await,
            Err(StoreError::Overflow)
        ));
        assert_eq!(store.replica_snapshot("boundary").await.unwrap(), full);
        store.close().await.unwrap();
    }
}
