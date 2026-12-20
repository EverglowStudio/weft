use crate::{
    Error, Limits, MutationReceipt, OpenWrite, Phase, Result, Snapshot,
    entities::{operation, root, session},
    obligations::{Projection, project},
    types::{FORMAT, MAX_PAGE, Mutation, decode, encode},
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Set, TransactionTrait, sea_query::Expr,
};
use std::sync::Arc;
use weft_storage::Store;

pub(crate) struct Journal {
    pub store: Arc<Store>,
    pub root_id: String,
    epoch: String,
    limits: Limits,
    #[cfg(test)]
    pub faults: crate::fault::Faults,
}

pub(crate) enum Prepared {
    Pending(operation::Model),
    Applied(MutationReceipt),
}

impl Journal {
    /// The caller already holds the native dirty-root lock. Reopening fences all
    /// SQL work carrying an older epoch; there is no time-based lease takeover.
    pub async fn open(
        store: Arc<Store>,
        root_id: String,
        node: String,
        limits: Limits,
        has_payloads: bool,
    ) -> Result<Self> {
        limits.validate()?;
        crate::validate_schema(store.connection()).await?;
        let journal = Self {
            store,
            root_id,
            epoch: uuid::Uuid::now_v7().to_string(),
            limits,
            #[cfg(test)]
            faults: Default::default(),
        };
        let tx = journal.begin().await?;
        let result = async {
            if let Some(row) = root::Entity::find_by_id(journal.root_id.clone())
                .one(&tx)
                .await?
            {
                if row.format != FORMAT as i32 || row.node != node {
                    return Err(Error::Schema);
                }
                if row.charged_bytes > journal.limits.max_dirty_bytes as i64
                    || row.sessions > journal.limits.max_sessions as i32
                {
                    return Err(Error::Capacity);
                }
                let mut row = row.into_active_model();
                row.epoch = Set(journal.epoch.clone());
                row.update(&tx).await?;
            } else {
                if has_payloads {
                    return Err(Error::Schema);
                }
                root::ActiveModel {
                    id: Set(journal.root_id.clone()),
                    format: Set(FORMAT as i32),
                    node: Set(node),
                    epoch: Set(journal.epoch.clone()),
                    charged_bytes: Set(0),
                    sessions: Set(0),
                }
                .insert(&tx)
                .await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result, &journal.root_id).await?;
        Ok(journal)
    }

    pub async fn begin(&self) -> Result<DatabaseTransaction> {
        crate::schema::local_backend(self.store.connection())?;
        if matches!(
            self.store.writer_fence(),
            weft_storage::WriterFence::ReadOnly
        ) {
            return Err(weft_storage::StoreError::Fenced.into());
        }
        let tx = self
            .store
            .connection()
            .begin_with_options(sea_orm::TransactionOptions {
                sqlite_transaction_mode: Some(sea_orm::SqliteTransactionMode::Immediate),
                ..Default::default()
            })
            .await?;
        // Fence metadata before the dirty-root epoch and catalog/Item SQL locks.
        if let Err(error) =
            weft_storage::file_lifecycle::lock_file_lifecycle_for(&self.store, &tx).await
        {
            return finish(
                tx,
                Err(weft_storage::StoreError::from(error).into()),
                &self.root_id,
            )
            .await;
        }
        Ok(tx)
    }

    /// This conditional UPDATE fences stale epochs inside the Immediate tx
    /// before catalog/Item locks. No filesystem work is performed inside a tx.
    pub async fn guard(&self, tx: &DatabaseTransaction) -> Result<()> {
        let updated = root::Entity::update_many()
            .col_expr(root::Column::Epoch, Expr::val(self.epoch.clone()))
            .filter(root::Column::Id.eq(&self.root_id))
            .filter(root::Column::Epoch.eq(&self.epoch))
            .exec(tx)
            .await?;
        if updated.rows_affected != 1 {
            return Err(Error::RecoveryRequired);
        }
        Ok(())
    }

    pub async fn row(&self, db: &impl ConnectionTrait, id: &str) -> Result<session::Model> {
        session::Entity::find_by_id((self.root_id.clone(), id.to_owned()))
            .one(db)
            .await?
            .ok_or(Error::NotFound)
    }

    pub async fn snapshot(&self, id: &str) -> Result<Snapshot> {
        unpack(&self.row(self.store.connection(), id).await?)
    }

    pub async fn list(&self, after: &str, limit: u32) -> Result<Vec<Snapshot>> {
        if limit == 0 || limit > MAX_PAGE {
            return Err(Error::Invalid("session page limit"));
        }
        if !after.is_empty() {
            crate::types::uuid(after)?;
        }
        session::Entity::find()
            .filter(session::Column::RootId.eq(&self.root_id))
            .filter(session::Column::SessionId.gt(after))
            .order_by_asc(session::Column::SessionId)
            .limit(u64::from(limit))
            .all(self.store.connection())
            .await?
            .iter()
            .map(unpack)
            .collect()
    }

    pub async fn create(&self, request: &OpenWrite) -> Result<Snapshot> {
        request.validate()?;
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            if let Some(row) =
                session::Entity::find_by_id((self.root_id.clone(), request.session_id.clone()))
                    .one(&tx)
                    .await?
            {
                let old = unpack(&row)?;
                return if old.request == *request {
                    Ok(old)
                } else {
                    Err(Error::Conflict)
                };
            }
            self.charge(&tx, request.initial_file.size as i64, 1)
                .await?;
            let snapshot = Snapshot {
                request: request.clone(),
                phase: Phase::Initializing,
                durable_revision: 0,
                size: request.initial_file.size,
                operations: 0,
                retained_payload_bytes: 0,
                pending: None,
            };
            let projection = project(&snapshot, None, None)?;
            session::ActiveModel {
                root_id: Set(self.root_id.clone()),
                session_id: Set(request.session_id.clone()),
                app_id: Set(request.space.app_id.clone()),
                workspace_id: Set(request.space.workspace_id.clone()),
                canonical_item_id: Set(request.canonical_item_id.clone()),
                snapshot: Set(encode(&snapshot)?),
                recovery_source_hash: Set(projection
                    .recovery_source
                    .as_ref()
                    .map(|file| file.hash.clone())),
                recovery_source_size: Set(projection
                    .recovery_source
                    .as_ref()
                    .map(|file| file.size as i64)),
                pending_file_hash: Set(None),
                pending_file_size: Set(None),
                active_operation: Set(None),
                close_operation: Set(None),
                charged_bytes: Set(snapshot.size as i64),
            }
            .insert(&tx)
            .await?;
            Ok(snapshot)
        }
        .await;
        finish(tx, result, &request.session_id).await
    }

    pub async fn initialized(&self, id: &str) -> Result<Snapshot> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if snapshot.phase != Phase::Initializing {
                return Err(Error::Conflict);
            }
            snapshot.phase = Phase::Dirty;
            snapshot.durable_revision = 1;
            save(&tx, row, &snapshot).await?;
            Ok(snapshot)
        }
        .await;
        finish(tx, result, id).await
    }

    pub async fn operation(
        &self,
        db: &impl ConnectionTrait,
        id: &str,
        op: &str,
    ) -> Result<Option<operation::Model>> {
        Ok(
            operation::Entity::find_by_id((self.root_id.clone(), id.to_owned(), op.to_owned()))
                .one(db)
                .await?,
        )
    }

    pub async fn prepare(&self, id: &str, op: &str, mutation: &Mutation) -> Result<Prepared> {
        crate::types::uuid(op)?;
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if let Some(old) = self.operation(&tx, id, op).await? {
                if decode::<Mutation>(&old.mutation)? != *mutation {
                    return Err(Error::Conflict);
                }
                return match old.state.as_str() {
                    "applied" => Ok(Prepared::Applied(decode(
                        old.receipt.as_deref().ok_or(Error::Schema)?,
                    )?)),
                    "aborted" => Err(Error::Cancelled),
                    "preparing" | "ready" if row.active_operation.as_deref() == Some(op) => {
                        Ok(Prepared::Pending(old))
                    }
                    _ => Err(Error::Schema),
                };
            }
            if matches!(
                snapshot.phase,
                Phase::Sealing | Phase::PendingPublish | Phase::Published | Phase::Retiring
            ) {
                return Err(Error::Closed);
            }
            if snapshot.phase != Phase::Dirty || row.active_operation.is_some() {
                return Err(Error::RecoveryRequired);
            }
            if snapshot.operations >= self.limits.max_operations_per_session
                || snapshot.durable_revision >= i64::MAX as u64
            {
                return Err(Error::Capacity);
            }
            let after = mutation.size_after(snapshot.size)?;
            let added = after
                .saturating_sub(snapshot.size)
                .checked_add(mutation.payload_bytes())
                .ok_or(Error::Capacity)?;
            if added > i64::MAX as u64 {
                return Err(Error::Capacity);
            }
            self.charge(&tx, added as i64, 0).await?;
            let pending = operation::ActiveModel {
                root_id: Set(self.root_id.clone()),
                session_id: Set(id.to_owned()),
                operation_id: Set(op.to_owned()),
                mutation: Set(encode(mutation)?),
                before_revision: Set(snapshot.durable_revision as i64),
                before_size: Set(snapshot.size as i64),
                after_size: Set(after as i64),
                state: Set("preparing".into()),
                receipt: Set(None),
                payload_removed: Set(false),
            }
            .insert(&tx)
            .await?;
            snapshot.operations += 1;
            snapshot.phase = Phase::Applying;
            snapshot.retained_payload_bytes += mutation.payload_bytes();
            let charged = row
                .charged_bytes
                .checked_add(added as i64)
                .ok_or(Error::Capacity)?;
            let mut row = row;
            row.active_operation = Some(op.to_owned());
            row.charged_bytes = charged;
            save(&tx, row, &snapshot).await?;
            Ok(Prepared::Pending(pending))
        }
        .await;
        finish(tx, result, op).await
    }

    pub async fn ready(&self, id: &str, op: &str) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            unpack(&row)?;
            if row.active_operation.as_deref() != Some(op) {
                return Err(Error::Conflict);
            }
            let operation = self.operation(&tx, id, op).await?.ok_or(Error::Schema)?;
            if operation.state != "preparing" && operation.state != "ready" {
                return Err(Error::Schema);
            }
            let mut operation = operation.into_active_model();
            operation.state = Set("ready".into());
            operation.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result, op).await
    }

    pub async fn applied(&self, id: &str, op: &str) -> Result<MutationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            let operation = self.operation(&tx, id, op).await?.ok_or(Error::Schema)?;
            if operation.state == "applied" {
                return decode(operation.receipt.as_deref().ok_or(Error::Schema)?);
            }
            if operation.state != "ready"
                || row.active_operation.as_deref() != Some(op)
                || snapshot.durable_revision != operation.before_revision as u64
                || snapshot.phase != Phase::Applying
            {
                return Err(Error::Schema);
            }
            let released = operation
                .before_size
                .saturating_sub(operation.after_size)
                .max(0);
            self.charge(&tx, -released, 0).await?;
            snapshot.size = operation.after_size as u64;
            snapshot.durable_revision += 1;
            snapshot.phase = Phase::Dirty;
            let receipt = MutationReceipt {
                operation_id: op.to_owned(),
                session_id: id.to_owned(),
                durable_revision: snapshot.durable_revision,
                size: snapshot.size,
            };
            let charged = row.charged_bytes - released;
            let mut row = row;
            row.active_operation = None;
            row.charged_bytes = charged;
            save(&tx, row, &snapshot).await?;
            let mut operation = operation.into_active_model();
            operation.state = Set("applied".into());
            operation.receipt = Set(Some(encode(&receipt)?));
            operation.update(&tx).await?;
            Ok(receipt)
        }
        .await;
        finish(tx, result, op).await
    }

    /// Only Preparing may be aborted, after its incomplete payload is removed
    /// and that removal synced. A Ready record might have changed accepted bytes.
    pub async fn abort_preparing(&self, id: &str, op: &str) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            let operation = self.operation(&tx, id, op).await?.ok_or(Error::Schema)?;
            if operation.state != "preparing" || row.active_operation.as_deref() != Some(op) {
                return Err(Error::Schema);
            }
            let mutation: Mutation = decode(&operation.mutation)?;
            let released = (operation.after_size - operation.before_size).max(0)
                + mutation.payload_bytes() as i64;
            self.charge(&tx, -released, 0).await?;
            snapshot.phase = Phase::Dirty;
            snapshot.retained_payload_bytes -= mutation.payload_bytes();
            let charged = row.charged_bytes - released;
            let mut row = row;
            row.active_operation = None;
            row.charged_bytes = charged;
            save(&tx, row, &snapshot).await?;
            let mut operation = operation.into_active_model();
            operation.state = Set("aborted".into());
            operation.payload_removed = Set(true);
            operation.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result, op).await
    }

    pub async fn operations(&self, id: &str, after: &str) -> Result<Vec<operation::Model>> {
        Ok(operation::Entity::find()
            .filter(operation::Column::RootId.eq(&self.root_id))
            .filter(operation::Column::SessionId.eq(id))
            .filter(operation::Column::OperationId.gt(after))
            .order_by_asc(operation::Column::OperationId)
            .limit(u64::from(MAX_PAGE))
            .all(self.store.connection())
            .await?)
    }

    /// Reclaim redo only after the work-file fsync and Applied transaction.
    /// Receipt rows remain, so duplicates cannot accidentally reapply old bytes.
    pub async fn payload_removed(&self, id: &str, op: &str) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            let operation = self.operation(&tx, id, op).await?.ok_or(Error::Schema)?;
            if operation.payload_removed {
                return Ok(());
            }
            if operation.state != "applied" {
                return Err(Error::RecoveryRequired);
            }
            let bytes = decode::<Mutation>(&operation.mutation)?.payload_bytes();
            self.charge(&tx, -(bytes as i64), 0).await?;
            snapshot.retained_payload_bytes = snapshot
                .retained_payload_bytes
                .checked_sub(bytes)
                .ok_or(Error::Schema)?;
            let charged = row.charged_bytes - bytes as i64;
            let mut row = row;
            row.charged_bytes = charged;
            save(&tx, row, &snapshot).await?;
            let mut operation = operation.into_active_model();
            operation.payload_removed = Set(true);
            operation.update(&tx).await?;
            Ok(())
        }
        .await;
        finish(tx, result, op).await
    }

    pub async fn charge(&self, tx: &DatabaseTransaction, bytes: i64, sessions: i32) -> Result<()> {
        let row = root::Entity::find_by_id(self.root_id.clone())
            .one(tx)
            .await?
            .ok_or(Error::Schema)?;
        let charged = row
            .charged_bytes
            .checked_add(bytes)
            .ok_or(Error::Capacity)?;
        let count = row.sessions.checked_add(sessions).ok_or(Error::Capacity)?;
        if charged < 0 || count < 0 {
            return Err(Error::Schema);
        }
        if charged > self.limits.max_dirty_bytes as i64 || count > self.limits.max_sessions as i32 {
            return Err(Error::Capacity);
        }
        let mut row = row.into_active_model();
        row.charged_bytes = Set(charged);
        row.sessions = Set(count);
        row.update(tx).await?;
        Ok(())
    }
}

fn projected(row: &session::Model, value: &Snapshot) -> Result<Projection> {
    crate::types::uuid(&row.root_id).map_err(|_| Error::Schema)?;
    let projection = project(
        value,
        row.active_operation.as_deref(),
        row.close_operation.as_deref(),
    )?;
    let minimum_charge = value
        .size
        .checked_add(value.retained_payload_bytes)
        .ok_or(Error::Schema)?;
    if value.request.session_id != row.session_id
        || value.request.space.app_id != row.app_id
        || value.request.space.workspace_id != row.workspace_id
        || value.request.canonical_item_id != row.canonical_item_id
        || row.charged_bytes < 0
        || (row.charged_bytes as u64) < minimum_charge
        || (value.phase != Phase::Applying && row.charged_bytes as u64 != minimum_charge)
    {
        return Err(Error::Schema);
    }
    Ok(projection)
}

pub(crate) fn unpack(row: &session::Model) -> Result<Snapshot> {
    let value: Snapshot = decode(&row.snapshot)?;
    let projection = projected(row, &value)?;
    if row.recovery_source_hash.as_deref()
        != projection
            .recovery_source
            .as_ref()
            .map(|file| file.hash.as_str())
        || row.recovery_source_size
            != projection
                .recovery_source
                .as_ref()
                .map(|file| file.size as i64)
        || row.pending_file_hash.as_deref()
            != projection
                .pending_file
                .as_ref()
                .map(|file| file.hash.as_str())
        || row.pending_file_size
            != projection
                .pending_file
                .as_ref()
                .map(|file| file.size as i64)
    {
        return Err(Error::Schema);
    }
    Ok(value)
}

pub(crate) async fn save(
    tx: &DatabaseTransaction,
    row: session::Model,
    snapshot: &Snapshot,
) -> Result<()> {
    let projection = projected(&row, snapshot)?;
    let active = row.active_operation.clone();
    let close = row.close_operation.clone();
    let charged = row.charged_bytes;
    let mut row = row.into_active_model();
    row.snapshot = Set(encode(snapshot)?);
    row.active_operation = Set(active);
    row.close_operation = Set(close);
    row.charged_bytes = Set(charged);
    row.recovery_source_hash = Set(projection
        .recovery_source
        .as_ref()
        .map(|file| file.hash.clone()));
    row.recovery_source_size = Set(projection
        .recovery_source
        .as_ref()
        .map(|file| file.size as i64));
    row.pending_file_hash = Set(projection
        .pending_file
        .as_ref()
        .map(|file| file.hash.clone()));
    row.pending_file_size = Set(projection
        .pending_file
        .as_ref()
        .map(|file| file.size as i64));
    row.update(tx).await?;
    Ok(())
}

pub(crate) async fn finish<T>(tx: DatabaseTransaction, result: Result<T>, op: &str) -> Result<T> {
    match result {
        Ok(value) => {
            tx.commit()
                .await
                .map_err(|error| Error::from(error).uncertain(op))?;
            Ok(value)
        }
        Err(cause) => match tx.rollback().await {
            Ok(()) => Err(cause),
            Err(rollback) => Err(Error::Rollback {
                cause: Arc::new(cause),
                rollback: Arc::new(rollback),
            }),
        },
    }
}

#[cfg(test)]
mod writer_fence_tests {
    use super::*;
    use weft_storage::{StoreError, WriterFence};

    #[tokio::test]
    async fn journal_begin_enforces_store_writer_fence_across_epoch_promotions() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("writeback-fence.db").display());
        let init = Store::open(&url).await.unwrap();
        crate::create_schema(init.connection()).await.unwrap();
        let node = init.identity().await.unwrap();
        init.close().await.unwrap();

        let limits = Limits {
            max_dirty_bytes: 1024 * 1024,
            max_sessions: 8,
            max_operations_per_session: 64,
        };

        let store_a = Arc::new(Store::open_existing(&url).await.unwrap());
        let store_b = Arc::new(Store::open_existing(&url).await.unwrap());
        let store_ro = Arc::new(Store::open_existing(&url).await.unwrap());
        store_ro.set_writer_fence(WriterFence::ReadOnly);

        let root_id = uuid::Uuid::now_v7().to_string();
        assert_eq!(
            store_a
                .promote_writer_epoch(Some(1), "host-a")
                .await
                .unwrap(),
            2
        );

        let journal_a = Journal::open(
            store_a.clone(),
            root_id.clone(),
            node.clone(),
            limits.clone(),
            false,
        )
        .await
        .unwrap();
        let tx_a = journal_a.begin().await.unwrap();
        tx_a.rollback().await.unwrap();

        assert!(matches!(
            Journal::open(
                store_ro.clone(),
                root_id.clone(),
                node.clone(),
                limits.clone(),
                false,
            )
            .await,
            Err(Error::Store(StoreError::Fenced))
        ));

        assert_eq!(
            store_b
                .promote_writer_epoch(Some(2), "host-b")
                .await
                .unwrap(),
            3
        );
        assert!(matches!(
            journal_a.begin().await,
            Err(Error::Store(StoreError::Fenced))
        ));

        let journal_b = Journal::open(store_b.clone(), root_id, node, limits, false)
            .await
            .unwrap();
        let tx_b = journal_b.begin().await.unwrap();
        tx_b.rollback().await.unwrap();

        drop((journal_a, journal_b));
        Arc::try_unwrap(store_ro)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        Arc::try_unwrap(store_a)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        Arc::try_unwrap(store_b)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
