//! Reclaim unreachable members of a superseded generation incrementally.
use super::{derived, sql, subtract_entries, vfs_entry};
use crate::{CatalogError, CatalogResult, CatalogStore, OccurrenceId};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};

const BATCH: usize = 4096;

async fn retiring_sequence(db: &impl ConnectionTrait, mount: &str, id: &str) -> CatalogResult<i64> {
    derived::Entity::find_by_id((mount.to_owned(), id.to_owned()))
        .select_only()
        .column(derived::Column::GenSeq)
        .filter(derived::Column::Phase.eq("retiring"))
        .into_tuple()
        .one(db)
        .await?
        .ok_or(CatalogError::Conflict)
}

impl CatalogStore {
    /// Only identities are needed for admission, never product plans or snapshots.
    pub async fn derived_retirement(&self, mount: &str) -> CatalogResult<(bool, Vec<String>)> {
        let rows = derived::Entity::find()
            .select_only()
            .columns([derived::Column::GenerationId, derived::Column::Phase])
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::Phase.is_in(["retiring", "released"]))
            .order_by_asc(derived::Column::GenSeq)
            .into_tuple::<(String, String)>()
            .all(&self.connection)
            .await?;
        let mut released = false;
        let mut retiring = Vec::new();
        for (id, phase) in rows {
            if phase == "released" {
                released = true;
            } else {
                retiring.push(id);
            }
        }
        Ok((released, retiring))
    }

    /// The cursor is session-local. After a restart there are no native holders.
    pub async fn retiring_batch(
        &self,
        mount: &str,
        id: &str,
        after: OccurrenceId,
    ) -> CatalogResult<Vec<OccurrenceId>> {
        let sequence = retiring_sequence(&self.connection, mount, id).await?;
        let rows = vfs_entry::Entity::find()
            .select_only()
            .column(vfs_entry::Column::ChildInode)
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
            .filter(vfs_entry::Column::ChildInode.gt(sql::number(after.0)?))
            .order_by_asc(vfs_entry::Column::ChildInode)
            .limit(BATCH as u64)
            .into_tuple::<i64>()
            .all(&self.connection)
            .await?;
        Ok(rows
            .into_iter()
            .map(|inode| OccurrenceId(inode as u64))
            .collect())
    }

    /// Requires a drained directory namespace and an admission fence for these
    /// unreferenced members. Retained leaves keep their complete row and CAS pin.
    pub async fn trim_retiring_batch(
        &self,
        mount: &str,
        id: &str,
        unheld: &[OccurrenceId],
    ) -> CatalogResult<()> {
        if unheld.is_empty() {
            return Ok(());
        }
        if unheld.len() > BATCH {
            return Err(CatalogError::Invalid);
        }
        let tx = self.begin().await?;
        let result = async {
            let sequence = retiring_sequence(&tx, mount, id).await?;
            let mut removed = 0;
            for chunk in unheld.chunks(512) {
                let ids = chunk
                    .iter()
                    .map(|inode| sql::number(inode.0))
                    .collect::<CatalogResult<Vec<_>>>()?;
                removed += vfs_entry::Entity::delete_many()
                    .filter(vfs_entry::Column::MountId.eq(mount))
                    .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
                    .filter(vfs_entry::Column::ChildInode.is_in(ids))
                    .exec(&tx)
                    .await?
                    .rows_affected;
            }
            subtract_entries(&tx, mount, removed).await
        }
        .await;
        sql::finish(tx, result).await
    }
}
