//! Reclaim unreachable members of a superseded generation incrementally.
use super::{
    derived, eligible_reclaim_query, release_outgoing_subtree_edges, shared, sql, subtract_entries,
    vfs_entry,
};
use crate::{CatalogError, CatalogResult, CatalogStore, OccurrenceId};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};

const BATCH: usize = 4096;

async fn retiring_header(
    db: &impl ConnectionTrait,
    mount: &str,
    id: &str,
) -> CatalogResult<(i64, i64, i64)> {
    derived::Entity::find_by_id((mount.to_owned(), id.to_owned()))
        .select_only()
        .columns([
            derived::Column::GenSeq,
            derived::Column::GenOrdinal,
            derived::Column::RootInode,
        ])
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
        if !released {
            released = eligible_reclaim_query(mount)
                .select_only()
                .column(crate::entities::vfs_reclaim::Column::ParentInode)
                .into_tuple::<i64>()
                .one(&self.connection)
                .await?
                .is_some();
        }
        Ok((released, retiring))
    }

    /// Ordinal for a retiring generation so the host can detect held shared
    /// file occurrences whose embedded ordinal matches this generation.
    pub async fn retiring_generation_ordinal(
        &self,
        mount: &str,
        id: &str,
    ) -> CatalogResult<Option<i64>> {
        Ok(
            derived::Entity::find_by_id((mount.to_owned(), id.to_owned()))
                .select_only()
                .column(derived::Column::GenOrdinal)
                .filter(derived::Column::Phase.eq("retiring"))
                .into_tuple::<i64>()
                .one(&self.connection)
                .await?,
        )
    }

    /// The cursor is session-local. After a restart there are no native holders.
    pub async fn retiring_batch(
        &self,
        mount: &str,
        id: &str,
        after: OccurrenceId,
    ) -> CatalogResult<Vec<OccurrenceId>> {
        let (sequence, _, root_inode) = retiring_header(&self.connection, mount, id).await?;
        let mut query = vfs_entry::Entity::find()
            .select_only()
            .column(vfs_entry::Column::ChildInode)
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
            .filter(vfs_entry::Column::ChildInode.gt(sql::number(after.0)?))
            .order_by_asc(vfs_entry::Column::ChildInode)
            .limit(BATCH as u64);
        if shared::has_incoming_subtrees(&self.connection, mount, sequence).await? {
            let unshared =
                shared::unshared_parents(&self.connection, mount, sequence, root_inode).await?;
            if unshared.is_empty() {
                return Ok(Vec::new());
            }
            query = query.filter(vfs_entry::Column::ParentInode.is_in(unshared));
        }
        let rows = query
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
            let (sequence, _, root_inode) = retiring_header(&tx, mount, id).await?;
            let unshared = if shared::has_incoming_subtrees(&tx, mount, sequence).await? {
                Some(shared::unshared_parents(&tx, mount, sequence, root_inode).await?)
            } else {
                None
            };
            let mut removed = 0;
            for chunk in unheld.chunks(400) {
                let ids = chunk
                    .iter()
                    .map(|inode| sql::number(inode.0))
                    .collect::<CatalogResult<Vec<_>>>()?;
                let mut select = vfs_entry::Entity::find()
                    .select_only()
                    .columns([
                        vfs_entry::Column::ChildInode,
                        vfs_entry::Column::Kind,
                        vfs_entry::Column::ChildrenGen,
                        vfs_entry::Column::ChildrenParentInode,
                    ])
                    .filter(vfs_entry::Column::MountId.eq(mount))
                    .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
                    .filter(vfs_entry::Column::ChildInode.is_in(ids));
                if let Some(allowed) = &unshared {
                    if allowed.is_empty() {
                        continue;
                    }
                    select = select.filter(vfs_entry::Column::ParentInode.is_in(allowed.iter().copied()));
                }
                let doomed: Vec<(i64, i32, i64, i64)> = select.into_tuple().all(&tx).await?;
                if doomed.is_empty() {
                    continue;
                }
                let mut delete_ids = Vec::with_capacity(doomed.len());
                let mut shared_edges = Vec::new();
                for (child_inode, kind, children_gen, children_parent) in doomed {
                    delete_ids.push(child_inode);
                    if kind == 1 {
                        if children_gen == sequence && children_parent == child_inode {
                            // Keep an unshared parent reachable for final pruning once released.
                            shared::enqueue_reclaim(&tx, mount, sequence, child_inode).await?;
                        } else if children_gen > 0 && children_parent > 0 {
                            shared_edges.push((child_inode, children_gen, children_parent));
                        }
                    }
                }
                if !shared_edges.is_empty() {
                    release_outgoing_subtree_edges(&tx, mount, sequence, &shared_edges).await?;
                }
                removed += vfs_entry::Entity::delete_many()
                    .filter(vfs_entry::Column::MountId.eq(mount))
                    .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
                    .filter(vfs_entry::Column::ChildInode.is_in(delete_ids))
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
