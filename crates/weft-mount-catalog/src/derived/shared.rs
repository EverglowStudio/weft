//! Persistent copy-on-write subtree pointers and shared occurrence encoding.
//!
//! Unchanged clean subtrees are never row-copied on partial refreshes. Instead,
//! a directory row records `(children_gen, children_parent_inode)` pointing
//! directly to the immutable backing slice, while `weft_mount_vfs_subtree`
//! tracks directed references for parent resolution, reachability, and pruning.
//!
//! Exposed `OccurrenceId` bit layout (positive `i64`):
//! - bit 62 (`FIRST_DIRECTORY_ALIAS`): runtime live directory aliases (`live.rs`)
//! - bit 61 (`SHARED_OCCURRENCE_BIT`): `(gen_ordinal << 37) | physical_inode`
//! - bits 0..37 (bit 61 = 0, bit 62 = 0): direct physical `child_inode`s
use super::*;
use crate::entities::{vfs_entry, vfs_link_override, vfs_reclaim, vfs_subtree};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseTransaction, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, Set,
    sea_query::{Expr, OnConflict},
};
use std::collections::BTreeMap;

pub(crate) const SHARED_OCCURRENCE_BIT: u64 = 1 << 61;
pub(crate) const SHARED_INODE_BITS: u32 = 37;
pub(crate) const SHARED_INODE_MASK: u64 = (1 << SHARED_INODE_BITS) - 1;
/// First occurrence ID reserved for tagged shared occurrences and live directory
/// aliases. Raw physical allocations must stay strictly below this bound so
/// every physical inode fits in the 37-bit shared payload without colliding.
pub(crate) const FIRST_RESERVED_OCCURRENCE: i64 = (SHARED_INODE_MASK as i64) + 1;
pub(crate) const MAX_SHARED_ORDINAL: u64 = (1 << 24) - 1;

/// Return the owning derived generation ordinal if `id` is a generation-scoped
/// shared occurrence, or `None` for ordinary physical inodes and live aliases.
pub fn shared_occurrence_ordinal(id: OccurrenceId) -> Option<i64> {
    decode_shared_occurrence(id).map(|(ordinal, _)| ordinal)
}

pub(crate) fn encode_shared_occurrence(
    ordinal: i64,
    physical_inode: i64,
) -> CatalogResult<OccurrenceId> {
    if ordinal <= 0
        || ordinal as u64 > MAX_SHARED_ORDINAL
        || physical_inode < 3
        || physical_inode as u64 > SHARED_INODE_MASK
    {
        return Err(CatalogError::Capacity);
    }
    Ok(OccurrenceId(
        SHARED_OCCURRENCE_BIT | ((ordinal as u64) << SHARED_INODE_BITS) | (physical_inode as u64),
    ))
}

pub(crate) fn decode_shared_occurrence(id: OccurrenceId) -> Option<(i64, i64)> {
    let raw = id.0;
    if raw >= live::FIRST_DIRECTORY_ALIAS as u64 || (raw & SHARED_OCCURRENCE_BIT) == 0 {
        return None;
    }
    let ordinal = ((raw & !SHARED_OCCURRENCE_BIT) >> SHARED_INODE_BITS) as i64;
    let physical = (raw & SHARED_INODE_MASK) as i64;
    if ordinal <= 0 || physical < 3 {
        return None;
    }
    Some((ordinal, physical))
}

pub(crate) fn expose_occurrence(
    view_gen: i64,
    view_ordinal: i64,
    row_gen: i64,
    physical_inode: i64,
) -> CatalogResult<OccurrenceId> {
    if row_gen == view_gen {
        if physical_inode < 3 {
            return Err(CatalogError::Schema);
        }
        Ok(OccurrenceId(physical_inode as u64))
    } else {
        encode_shared_occurrence(view_ordinal, physical_inode)
    }
}

/// Decode the scalar parent-override projection from `probe/query.rs`:
/// - `Some(v > 0)` => `owner_gen == view_gen`, raw `owner_inode = v`
/// - `Some(v < 0)` => `owner_gen < view_gen`, shared `owner_inode = -v`
/// - `None` => parent was not remapped, shared `row_parent_inode`
pub(crate) fn decode_parent_override(
    override_inode: Option<i64>,
    view_ordinal: i64,
    row_parent_inode: i64,
) -> CatalogResult<OccurrenceId> {
    match override_inode {
        Some(raw) if raw >= 3 => Ok(OccurrenceId(raw as u64)),
        Some(neg) if neg <= -3 => encode_shared_occurrence(view_ordinal, -neg),
        Some(_) => Err(CatalogError::Schema),
        None => encode_shared_occurrence(view_ordinal, row_parent_inode),
    }
}

pub(crate) async fn subtree_owner_for_parent(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    source_gen: i64,
    source_parent_inode: i64,
) -> CatalogResult<Option<(i64, i64)>> {
    Ok(vfs_subtree::Entity::find()
        .select_only()
        .columns([
            vfs_subtree::Column::OwnerGen,
            vfs_subtree::Column::OwnerInode,
        ])
        .filter(vfs_subtree::Column::MountId.eq(mount))
        .filter(vfs_subtree::Column::SourceGen.eq(source_gen))
        .filter(vfs_subtree::Column::SourceParentInode.eq(source_parent_inode))
        .filter(
            Condition::any()
                .add(vfs_subtree::Column::OwnerGen.eq(view_gen))
                .add(
                    Condition::all()
                        .add(vfs_subtree::Column::Committed.eq(true))
                        .add(vfs_subtree::Column::OwnerGen.lt(view_gen)),
                ),
        )
        .order_by_desc(vfs_subtree::Column::OwnerGen)
        .into_tuple::<(i64, i64)>()
        .one(db)
        .await?)
}

#[derive(Clone, Copy)]
pub(crate) struct ViewContext {
    pub(crate) gen_seq: i64,
    pub(crate) gen_ordinal: i64,
    pub(crate) root_inode: i64,
    pub(crate) public_inode: Option<i64>,
}

pub(crate) async fn resolve_parent_occurrence(
    db: &impl ConnectionTrait,
    mount: &str,
    view: ViewContext,
    row_gen: i64,
    row_parent_inode: i64,
) -> CatalogResult<OccurrenceId> {
    if row_gen == view.gen_seq {
        if row_parent_inode == view.root_inode
            && let Some(public) = view.public_inode
        {
            return Ok(OccurrenceId(public as u64));
        }
        if row_parent_inode < 2 {
            return Err(CatalogError::Schema);
        }
        return Ok(OccurrenceId(row_parent_inode as u64));
    }
    match subtree_owner_for_parent(db, mount, view.gen_seq, row_gen, row_parent_inode).await? {
        Some((owner_gen, owner_inode)) => {
            expose_occurrence(view.gen_seq, view.gen_ordinal, owner_gen, owner_inode)
        }
        None => encode_shared_occurrence(view.gen_ordinal, row_parent_inode),
    }
}

pub(crate) async fn resolve_parent_row(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    row_gen: i64,
    row_parent_inode: i64,
) -> CatalogResult<vfs_entry::Model> {
    let parent_inode = if row_gen == view_gen {
        row_parent_inode
    } else {
        match subtree_owner_for_parent(db, mount, view_gen, row_gen, row_parent_inode).await? {
            Some((_, owner_inode)) => owner_inode,
            None => row_parent_inode,
        }
    };
    let parent = vfs_entry::Entity::find_by_id((mount.to_owned(), parent_inode))
        .one(db)
        .await?
        .ok_or(CatalogError::Schema)?;
    if parent.kind != 1 {
        return Err(CatalogError::Schema);
    }
    Ok(parent)
}

/// Verify that a `weft_mount_vfs_entry` row `(row_gen, row_parent_inode)` is
/// reachable from `(view_gen, view_root_inode)` along committed CoW pointers.
pub(crate) async fn is_reachable_in(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    view_root_inode: i64,
    row_gen: i64,
    row_parent_inode: i64,
) -> CatalogResult<bool> {
    if row_gen == view_gen {
        return Ok(true);
    }
    if row_gen > view_gen {
        return Ok(false);
    }
    let mut cur_gen = row_gen;
    let mut cur_parent = row_parent_inode;
    for _ in 0..crate::MAX_DEPTH {
        if cur_gen == view_gen {
            return Ok(cur_parent == view_root_inode || cur_parent >= 3);
        }
        if let Some((owner_gen, owner_inode)) =
            subtree_owner_for_parent(db, mount, view_gen, cur_gen, cur_parent).await?
        {
            let Some(owner) = vfs_entry::Entity::find_by_id((mount.to_owned(), owner_inode))
                .select_only()
                .columns([
                    vfs_entry::Column::GenerationSequence,
                    vfs_entry::Column::ParentInode,
                ])
                .into_tuple::<(i64, i64)>()
                .one(db)
                .await?
            else {
                return Ok(false);
            };
            if owner.0 != owner_gen {
                return Ok(false);
            }
            if owner_gen == view_gen {
                return Ok(true);
            }
            cur_gen = owner.0;
            cur_parent = owner.1;
            continue;
        }
        let Some((parent_gen, grandparent)) =
            vfs_entry::Entity::find_by_id((mount.to_owned(), cur_parent))
                .select_only()
                .columns([
                    vfs_entry::Column::GenerationSequence,
                    vfs_entry::Column::ParentInode,
                ])
                .into_tuple::<(i64, i64)>()
                .one(db)
                .await?
        else {
            return Ok(false);
        };
        if parent_gen != cur_gen {
            return Ok(false);
        }
        cur_parent = grandparent;
    }
    Err(CatalogError::Capacity)
}

pub(crate) async fn find_reachable_dirs_by_file_id(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    view_root_inode: i64,
    file_id: i64,
) -> CatalogResult<Vec<vfs_entry::Model>> {
    // Sort in Rust rather than SQL `ORDER BY gen DESC, child_inode ASC`, which
    // otherwise causes SQLite to scan `weft_mount_vfs_gen` across the whole mount
    // instead of seeking `weft_mount_vfs_file_id (mount_id, file_id, kind, gen)`.
    let mut candidates = vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::FileId.eq(file_id))
        .filter(vfs_entry::Column::Kind.eq(1))
        .filter(vfs_entry::Column::GenerationSequence.lte(view_gen))
        .all(db)
        .await?;
    candidates.sort_unstable_by(|a, b| {
        b.generation_sequence
            .cmp(&a.generation_sequence)
            .then_with(|| a.child_inode.cmp(&b.child_inode))
    });
    let mut reachable = Vec::new();
    for row in candidates {
        if is_reachable_in(
            db,
            mount,
            view_gen,
            view_root_inode,
            row.generation_sequence,
            row.parent_inode,
        )
        .await?
        {
            reachable.push(row);
        }
    }
    Ok(reachable)
}

pub(crate) struct ReachableFileInfo {
    pub count: i64,
    pub representative: vfs_entry::Model,
    /// `Some(n)` if every reachable row for this file stores `link_count == n`.
    pub uniform_stored_link_count: Option<i64>,
}

pub(crate) async fn find_reachable_files(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    view_root_inode: i64,
    file_ids: &[i64],
) -> CatalogResult<BTreeMap<i64, ReachableFileInfo>> {
    let mut unique: Vec<i64> = file_ids.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let mut result: BTreeMap<i64, ReachableFileInfo> = BTreeMap::new();
    let mut reach_cache: BTreeMap<(i64, i64), bool> = BTreeMap::new();
    for chunk in unique.chunks(400) {
        // Omit SQL `ORDER BY gen DESC, child_inode ASC` so SQLite seeks
        // `weft_mount_vfs_file_id` instead of scanning all rows of `weft_mount_vfs_gen`.
        let mut rows = vfs_entry::Entity::find()
            .filter(vfs_entry::Column::MountId.eq(mount))
            .filter(vfs_entry::Column::FileId.is_in(chunk.iter().copied()))
            .filter(vfs_entry::Column::Kind.eq(2))
            .filter(vfs_entry::Column::GenerationSequence.lte(view_gen))
            .all(db)
            .await?;
        rows.sort_unstable_by(|a, b| {
            b.generation_sequence
                .cmp(&a.generation_sequence)
                .then_with(|| a.child_inode.cmp(&b.child_inode))
        });
        for row in rows {
            let key = (row.generation_sequence, row.parent_inode);
            let reachable = match reach_cache.get(&key) {
                Some(&cached) => cached,
                None => {
                    let ok = is_reachable_in(
                        db,
                        mount,
                        view_gen,
                        view_root_inode,
                        row.generation_sequence,
                        row.parent_inode,
                    )
                    .await?;
                    reach_cache.insert(key, ok);
                    ok
                }
            };
            if !reachable {
                continue;
            }
            match result.get_mut(&row.file_id) {
                Some(info) => {
                    info.count += 1;
                    if info.uniform_stored_link_count != Some(row.link_count) {
                        info.uniform_stored_link_count = None;
                    }
                }
                None => {
                    let link_count = row.link_count;
                    result.insert(
                        row.file_id,
                        ReachableFileInfo {
                            count: 1,
                            representative: row,
                            uniform_stored_link_count: Some(link_count),
                        },
                    );
                }
            }
        }
    }
    Ok(result)
}

pub(crate) async fn link_overrides(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    file_ids: &[i64],
) -> CatalogResult<BTreeMap<i64, i64>> {
    let mut unique: Vec<i64> = file_ids.to_vec();
    unique.sort_unstable();
    unique.dedup();
    let mut overrides = BTreeMap::new();
    for chunk in unique.chunks(400) {
        for (file_id, link_count) in vfs_link_override::Entity::find()
            .select_only()
            .columns([
                vfs_link_override::Column::FileId,
                vfs_link_override::Column::LinkCount,
            ])
            .filter(vfs_link_override::Column::MountId.eq(mount))
            .filter(vfs_link_override::Column::GenSeq.eq(view_gen))
            .filter(vfs_link_override::Column::FileId.is_in(chunk.iter().copied()))
            .into_tuple::<(i64, i64)>()
            .all(db)
            .await?
        {
            overrides.insert(file_id, link_count);
        }
    }
    Ok(overrides)
}

pub(crate) async fn link_override_one(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    file_id: i64,
) -> CatalogResult<Option<i64>> {
    Ok(
        vfs_link_override::Entity::find_by_id((mount.to_owned(), view_gen, file_id))
            .select_only()
            .column(vfs_link_override::Column::LinkCount)
            .into_tuple::<i64>()
            .one(db)
            .await?,
    )
}

pub(crate) async fn has_link_overrides(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
) -> CatalogResult<bool> {
    Ok(vfs_link_override::Entity::find()
        .select_only()
        .column(vfs_link_override::Column::FileId)
        .filter(vfs_link_override::Column::MountId.eq(mount))
        .filter(vfs_link_override::Column::GenSeq.eq(view_gen))
        .into_tuple::<i64>()
        .one(db)
        .await?
        .is_some())
}

pub(crate) async fn commit_subtrees(
    tx: &DatabaseTransaction,
    mount: &str,
    owner_gen: i64,
) -> CatalogResult<()> {
    vfs_subtree::Entity::update_many()
        .col_expr(vfs_subtree::Column::Committed, Expr::val(true))
        .filter(vfs_subtree::Column::MountId.eq(mount))
        .filter(vfs_subtree::Column::OwnerGen.eq(owner_gen))
        .exec(tx)
        .await?;
    Ok(())
}

pub(crate) async fn enqueue_reclaim(
    tx: &DatabaseTransaction,
    mount: &str,
    gen_seq: i64,
    parent_inode: i64,
) -> CatalogResult<()> {
    vfs_reclaim::Entity::insert(vfs_reclaim::ActiveModel {
        mount_id: Set(mount.to_owned()),
        gen_seq: Set(gen_seq),
        parent_inode: Set(parent_inode),
    })
    .on_conflict(
        OnConflict::columns([
            vfs_reclaim::Column::MountId,
            vfs_reclaim::Column::GenSeq,
            vfs_reclaim::Column::ParentInode,
        ])
        .do_nothing()
        .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    Ok(())
}

pub(crate) async fn has_incoming_subtrees(
    db: &impl ConnectionTrait,
    mount: &str,
    source_gen: i64,
) -> CatalogResult<bool> {
    Ok(vfs_subtree::Entity::find()
        .select_only()
        .column(vfs_subtree::Column::OwnerGen)
        .filter(vfs_subtree::Column::MountId.eq(mount))
        .filter(vfs_subtree::Column::SourceGen.eq(source_gen))
        .into_tuple::<i64>()
        .one(db)
        .await?
        .is_some())
}

pub(crate) async fn is_subtree_referenced(
    db: &impl ConnectionTrait,
    mount: &str,
    source_gen: i64,
    source_parent_inode: i64,
) -> CatalogResult<bool> {
    Ok(vfs_subtree::Entity::find()
        .select_only()
        .column(vfs_subtree::Column::OwnerGen)
        .filter(vfs_subtree::Column::MountId.eq(mount))
        .filter(vfs_subtree::Column::SourceGen.eq(source_gen))
        .filter(vfs_subtree::Column::SourceParentInode.eq(source_parent_inode))
        .into_tuple::<i64>()
        .one(db)
        .await?
        .is_some())
}

/// Return `(src_gen, src_parent)` and every non-root ancestor backing slice
/// along `view_gen`'s CoW pointers. Used during partial compilation to reject
/// overlapping ancestor/descendant backing slices inside the same view.
pub(crate) async fn slice_ancestors(
    db: &impl ConnectionTrait,
    mount: &str,
    view_gen: i64,
    view_root: i64,
    src_gen: i64,
    src_parent: i64,
) -> CatalogResult<Vec<(i64, i64)>> {
    let mut ancestors = Vec::new();
    let mut cur_gen = src_gen;
    let mut cur_parent = src_parent;
    for _ in 0..crate::MAX_DEPTH {
        if cur_gen == view_gen && cur_parent == view_root {
            break;
        }
        ancestors.push((cur_gen, cur_parent));
        if cur_gen < view_gen
            && let Some((owner_gen, owner_inode)) =
                subtree_owner_for_parent(db, mount, view_gen, cur_gen, cur_parent).await?
        {
            let Some((entry_gen, parent_inode)) =
                vfs_entry::Entity::find_by_id((mount.to_owned(), owner_inode))
                    .select_only()
                    .columns([
                        vfs_entry::Column::GenerationSequence,
                        vfs_entry::Column::ParentInode,
                    ])
                    .into_tuple::<(i64, i64)>()
                    .one(db)
                    .await?
            else {
                break;
            };
            if entry_gen != owner_gen {
                break;
            }
            cur_gen = entry_gen;
            cur_parent = parent_inode;
            continue;
        }
        let Some((parent_gen, grandparent)) =
            vfs_entry::Entity::find_by_id((mount.to_owned(), cur_parent))
                .select_only()
                .columns([
                    vfs_entry::Column::GenerationSequence,
                    vfs_entry::Column::ParentInode,
                ])
                .into_tuple::<(i64, i64)>()
                .one(db)
                .await?
        else {
            break;
        };
        if parent_gen != cur_gen {
            break;
        }
        cur_parent = grandparent;
    }
    Ok(ancestors)
}

/// Return true if `(gen_seq, parent_inode)` cannot be reclaimed yet because it
/// either has a direct incoming CoW reference in `weft_mount_vfs_subtree` OR
/// its own physical directory row still lives in `weft_mount_vfs_entry` (i.e.,
/// its owning parent slice in `gen_seq` is still alive or referenced).
pub(crate) async fn is_slice_protected(
    db: &impl ConnectionTrait,
    mount: &str,
    gen_seq: i64,
    parent_inode: i64,
) -> CatalogResult<bool> {
    if is_subtree_referenced(db, mount, gen_seq, parent_inode).await? {
        return Ok(true);
    }
    Ok(vfs_entry::Entity::find_by_id((mount.to_owned(), parent_inode))
        .select_only()
        .column(vfs_entry::Column::GenerationSequence)
        .filter(vfs_entry::Column::GenerationSequence.eq(gen_seq))
        .into_tuple::<i64>()
        .one(db)
        .await?
        .is_some())
}
