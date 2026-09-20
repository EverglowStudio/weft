use crate::{
    Error, PendingVersion, Phase, Result, Snapshot,
    entities::{operation, session},
    journal::{Journal, finish, save, unpack},
    types::{encode, uuid},
};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, IntoActiveModel, QueryFilter, Set};
use weft_core::files::Manifest;
use weft_mount_catalog::{CatalogStore, FileCommit, FileReceipt};
use weft_storage::items::{ItemFile, ItemMutation, ItemRef, LocalFileFact, LocalFileStatus};

impl Journal {
    pub async fn begin_seal(&self, id: &str, op: &str) -> Result<Snapshot> {
        uuid(op)?;
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if let Some(old) = &row.close_operation {
                if old != op {
                    return Err(Error::Conflict);
                }
                return match snapshot.phase {
                    Phase::Sealing | Phase::PendingPublish | Phase::Published => Ok(snapshot),
                    _ => Err(Error::RecoveryRequired),
                };
            }
            if snapshot.phase != Phase::Dirty || row.active_operation.is_some() {
                return Err(Error::RecoveryRequired);
            }
            // Close identities cannot alias an earlier write/truncate identity.
            if self.operation(&tx, id, op).await?.is_some() {
                return Err(Error::Conflict);
            }
            snapshot.phase = Phase::Sealing;
            let mut row = row.into_active_model();
            row.snapshot = Set(encode(&snapshot)?);
            row.close_operation = Set(Some(op.to_owned()));
            row.update(&tx).await?;
            Ok(snapshot)
        }
        .await;
        finish(tx, result, op).await
    }

    /// A successful CAS seal precedes this transaction. CAS success with SQL
    /// failure leaves Sealing + the immutable work file for the same close ID.
    pub async fn sealed(&self, id: &str, op: &str, manifest: Manifest) -> Result<Snapshot> {
        manifest.validate()?;
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if row.close_operation.as_deref() != Some(op)
                || snapshot.phase != Phase::Sealing
                || manifest.size != snapshot.size
            {
                return Err(Error::Conflict);
            }
            snapshot.pending = Some(PendingVersion {
                operation_id: op.to_owned(),
                durable_revision: snapshot.durable_revision,
                expected_file: snapshot.request.initial_file.clone(),
                new_file: ItemFile {
                    hash: manifest.hash,
                    size: manifest.size,
                    media_type: snapshot.request.initial_file.media_type.clone(),
                },
                catalog_revision: None,
                remote_acknowledged: false,
            });
            snapshot.phase = Phase::PendingPublish;
            save(&tx, row, &snapshot).await?;
            Ok(snapshot)
        }
        .await;
        finish(tx, result, op).await
    }

    /// No disk reads, hashing, network, user callbacks or mount syscalls here.
    /// Catalog, P10 CRDT/Ready and pending-sync fact have one commit boundary.
    pub async fn publish(&self, id: &str, op: &str) -> Result<FileReceipt> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if row.close_operation.as_deref() != Some(op) {
                return Err(Error::Conflict);
            }
            let request = file_commit(&snapshot)?;
            if snapshot.phase == Phase::Published {
                return receipt(&snapshot);
            }
            if snapshot.phase != Phase::PendingPublish {
                return Err(Error::RecoveryRequired);
            }
            let receipt = CatalogStore::new(&self.store)
                .commit_file_in_transaction(&tx, &request)
                .await?;
            self.store
                .item_mutate_in_transaction(
                    &tx,
                    &request.space,
                    &request.operation_id,
                    None,
                    &[ItemMutation::SetFile {
                        item: ItemRef::Id(request.canonical_item_id.clone()),
                        file: request.new_file.clone(),
                    }],
                )
                .await?;
            let (ready, _) = self
                .store
                .item_record_file_fact_in_transaction(
                    &tx,
                    &request.space,
                    &request.canonical_item_id,
                    &LocalFileFact {
                        hash: request.new_file.hash.clone(),
                        size: request.new_file.size,
                        status: LocalFileStatus::Ready,
                        verified_bytes: request.new_file.size,
                    },
                    true,
                )
                .await?;
            if ready.is_none() {
                return Err(Error::Conflict);
            }
            snapshot.phase = Phase::Published;
            snapshot
                .pending
                .as_mut()
                .ok_or(Error::Schema)?
                .catalog_revision = Some(receipt.catalog_revision);
            save(&tx, row, &snapshot).await?;
            weft_storage::notify_changed(&tx).await?;
            #[cfg(test)]
            if self.faults.take(crate::fault::Fault::PublishSql) {
                use sea_orm::{
                    ConnectionTrait,
                    sea_query::{Alias, Query},
                };
                // A real SQLite error after every post-write, before COMMIT.
                tx.execute(
                    Query::insert()
                        .into_table(Alias::new("weft_writeback_missing_fault_table"))
                        .columns([Alias::new("value")])
                        .values_panic([1.into()]),
                )
                .await?;
            }
            #[cfg(test)]
            crate::fault::boundary("before-publish-commit");
            Ok(receipt)
        }
        .await;
        finish(tx, result, op).await
    }

    pub async fn check_publication(&self, snapshot: &Snapshot) -> Result<()> {
        if snapshot.pending.is_none() {
            return Ok(());
        }
        let saved = CatalogStore::new(&self.store)
            .file_receipt(&file_commit(snapshot)?)
            .await?;
        match (snapshot.phase, saved) {
            (Phase::Published | Phase::Retiring, Some(value)) if value == receipt(snapshot)? => {
                Ok(())
            }
            (Phase::PendingPublish, None) => Ok(()),
            _ => Err(Error::Schema), // Atomic records disagree: never invent success.
        }
    }

    /// Only the external sync owner calls this after its real acknowledgement.
    /// A local commit, a callback return, or an attempted upload is not an ACK.
    pub async fn acknowledge(&self, id: &str, expected: &FileReceipt) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if snapshot.phase != Phase::Published || receipt(&snapshot)? != *expected {
                return Err(Error::Conflict);
            }
            snapshot
                .pending
                .as_mut()
                .ok_or(Error::Schema)?
                .remote_acknowledged = true;
            save(&tx, row, &snapshot).await
        }
        .await;
        finish(tx, result, &expected.operation_id).await
    }

    pub async fn begin_retire(&self, id: &str) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            let mut snapshot = unpack(&row)?;
            if snapshot.phase != Phase::Retiring {
                if snapshot.phase != Phase::Published
                    || !snapshot
                        .pending
                        .as_ref()
                        .is_some_and(|p| p.remote_acknowledged)
                {
                    return Err(Error::Conflict);
                }
                snapshot.phase = Phase::Retiring;
                save(&tx, row, &snapshot).await?;
            }
            Ok(())
        }
        .await;
        finish(tx, result, id).await
    }

    /// Called only after owned redo/work paths have been removed and fsynced.
    /// A failed cleanup remains Retiring and can be retried after reopen.
    pub async fn retired(&self, id: &str) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            self.guard(&tx).await?;
            let row = self.row(&tx, id).await?;
            if unpack(&row)?.phase != Phase::Retiring {
                return Err(Error::Conflict);
            }
            self.charge(&tx, -row.charged_bytes, -1).await?;
            operation::Entity::delete_many()
                .filter(operation::Column::RootId.eq(&self.root_id))
                .filter(operation::Column::SessionId.eq(id))
                .exec(&tx)
                .await?;
            session::Entity::delete_by_id((self.root_id.clone(), id.to_owned()))
                .exec(&tx)
                .await?;
            Ok(())
        }
        .await;
        finish(tx, result, id).await
    }
}

pub(crate) fn file_commit(snapshot: &Snapshot) -> Result<FileCommit> {
    let pending = snapshot.pending.as_ref().ok_or(Error::RecoveryRequired)?;
    Ok(FileCommit {
        space: snapshot.request.space.clone(),
        operation_id: pending.operation_id.clone(),
        canonical_item_id: snapshot.request.canonical_item_id.clone(),
        expected_file: pending.expected_file.clone(),
        new_file: pending.new_file.clone(),
        dirty_session_id: snapshot.request.session_id.clone(),
        durable_revision: pending.durable_revision,
    })
}

pub(crate) fn receipt(snapshot: &Snapshot) -> Result<FileReceipt> {
    let pending = snapshot.pending.as_ref().ok_or(Error::RecoveryRequired)?;
    Ok(FileReceipt {
        operation_id: pending.operation_id.clone(),
        canonical_item_id: snapshot.request.canonical_item_id.clone(),
        file: pending.new_file.clone(),
        catalog_revision: pending.catalog_revision.ok_or(Error::RecoveryRequired)?,
    })
}
