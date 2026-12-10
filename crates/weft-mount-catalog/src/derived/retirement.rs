//! Reclaim unreachable members of a superseded generation incrementally.
use super::{
    derived, eligible_reclaim_query, release_outgoing_subtree_edges, shared, sql, subtract_entries,
    vfs_entry,
};
use crate::{CatalogError, CatalogResult, CatalogStore, OccurrenceId};
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};
use std::collections::BTreeMap;

pub const RETIRING_BATCH_LIMIT: usize = 1024;
const BATCH: usize = RETIRING_BATCH_LIMIT;

async fn is_parent_protected(
    db: &impl ConnectionTrait,
    mount: &str,
    gen_seq: i64,
    root_inode: i64,
    parent_inode: i64,
    cache: &mut BTreeMap<i64, bool>,
) -> CatalogResult<bool> {
    let mut trail = Vec::new();
    let mut cur = parent_inode;
    let protected = loop {
        if let Some(&cached) = cache.get(&cur) {
            break cached;
        }
        if cur == root_inode {
            break false;
        }
        if shared::is_subtree_referenced(db, mount, gen_seq, cur).await? {
            break true;
        }
        trail.push(cur);
        if trail.len() >= crate::MAX_DEPTH {
            return Err(CatalogError::Capacity);
        }
        let Some((row_gen, next_parent)) = vfs_entry::Entity::find_by_id((mount.to_owned(), cur))
            .select_only()
            .columns([
                vfs_entry::Column::GenerationSequence,
                vfs_entry::Column::ParentInode,
            ])
            .into_tuple::<(i64, i64)>()
            .one(db)
            .await?
        else {
            break false;
        };
        if row_gen != gen_seq {
            break false;
        }
        cur = next_parent;
    };
    for node in trail {
        cache.insert(node, protected);
    }
    Ok(protected)
}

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
        let db = self.read_connection()?;
        let rows = derived::Entity::find()
            .select_only()
            .columns([derived::Column::GenerationId, derived::Column::Phase])
            .filter(derived::Column::MountId.eq(mount))
            .filter(derived::Column::Phase.is_in(["retiring", "released"]))
            .order_by_asc(derived::Column::GenSeq)
            .into_tuple::<(String, String)>()
            .all(db)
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
                .one(db)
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
                .one(self.read_connection()?)
                .await?,
        )
    }

    /// The cursor is session-local. After a restart there are no native holders.
    /// Enumerate all physical members of this retiring generation regardless of
    /// whether a descendant slice is shared with a newer generation so retained
    /// raw file occurrences keep this generation's header pinned.
    pub async fn retiring_batch(
        &self,
        mount: &str,
        id: &str,
        after: OccurrenceId,
    ) -> CatalogResult<Vec<OccurrenceId>> {
        let db = self.read_connection()?;
        let (sequence, _, _) = retiring_header(db, mount, id).await?;
        let rows = vfs_entry::Entity::find()
            .select_only()
            .column(vfs_entry::Column::ChildInode)
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
            .filter(vfs_entry::Column::ChildInode.gt(sql::number(after.0)?))
            .order_by_asc(vfs_entry::Column::ChildInode)
            .limit(BATCH as u64)
            .into_tuple::<i64>()
            .all(db)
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
            let has_incoming = shared::has_incoming_subtrees(&tx, mount, sequence).await?;
            let mut parent_cache = BTreeMap::new();
            let mut removed = 0;
            for chunk in unheld.chunks(400) {
                let ids = chunk
                    .iter()
                    .map(|inode| sql::number(inode.0))
                    .collect::<CatalogResult<Vec<_>>>()?;
                let candidates: Vec<(i64, i64, i32, i64, i64)> = vfs_entry::Entity::find()
                    .select_only()
                    .columns([
                        vfs_entry::Column::ChildInode,
                        vfs_entry::Column::ParentInode,
                        vfs_entry::Column::Kind,
                        vfs_entry::Column::ChildrenGen,
                        vfs_entry::Column::ChildrenParentInode,
                    ])
                    .filter(vfs_entry::Column::MountId.eq(mount))
                    .filter(vfs_entry::Column::GenerationSequence.eq(sequence))
                    .filter(vfs_entry::Column::ChildInode.is_in(ids))
                    .into_tuple()
                    .all(&tx)
                    .await?;
                if candidates.is_empty() {
                    continue;
                }
                let mut delete_ids = Vec::with_capacity(candidates.len());
                let mut shared_edges = Vec::new();
                for (child_inode, parent_inode, kind, children_gen, children_parent) in candidates {
                    if has_incoming
                        && is_parent_protected(
                            &tx,
                            mount,
                            sequence,
                            root_inode,
                            parent_inode,
                            &mut parent_cache,
                        )
                        .await?
                    {
                        continue;
                    }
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
                if delete_ids.is_empty() {
                    continue;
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
