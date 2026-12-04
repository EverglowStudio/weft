use super::{CatalogError, CatalogResult, CatalogStore, derived, vfs_entry};
use crate::MAX_PAGE;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};

/// Compare sealed generations by directory path and enumeration order. Each
/// read borrows the shared connection for at most one page.
pub(super) async fn trees(
    catalog: &CatalogStore,
    previous: &derived::Model,
    candidate: &derived::Model,
    nodes: u32,
    check: &(dyn Fn() -> CatalogResult<()> + Sync),
) -> CatalogResult<bool> {
    let mut directories = vec![(previous.root_inode, candidate.root_inode)];
    let mut matched = 0;
    while let Some((old_parent, new_parent)) = directories.pop() {
        let mut after = -1;
        loop {
            check()?;
            let before = page(catalog, previous, old_parent, after).await?;
            let after_page = page(catalog, candidate, new_parent, after).await?;
            if before.len() != after_page.len() {
                return Ok(false);
            }
            for (old, new) in before.iter().zip(&after_page) {
                if old.sort_order <= after || !member_matches(old, new) {
                    return Ok(false);
                }
                after = old.sort_order;
                matched += 1;
                if matched > nodes {
                    return Err(CatalogError::Schema);
                }
                if old.kind == 1 {
                    directories.push((old.child_inode, new.child_inode));
                }
            }
            if before.len() < MAX_PAGE as usize {
                break;
            }
        }
    }
    Ok(matched == nodes)
}

async fn page(
    catalog: &CatalogStore,
    generation: &derived::Model,
    parent: i64,
    after: i64,
) -> CatalogResult<Vec<vfs_entry::Model>> {
    Ok(vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(&generation.mount_id))
        .filter(vfs_entry::Column::GenerationSequence.eq(generation.gen_seq))
        .filter(vfs_entry::Column::ParentInode.eq(parent))
        .filter(vfs_entry::Column::SortOrder.gt(after))
        .order_by_asc(vfs_entry::Column::SortOrder)
        .limit(MAX_PAGE as u64)
        .all(catalog.read_connection()?)
        .await?)
}

fn member_matches(old: &vfs_entry::Model, new: &vfs_entry::Model) -> bool {
    // A stable FileId includes the guarded access key. Occurrence, incarnation,
    // timestamp, and revision are assigned by compilation, rather than supplied
    // by the product. The old values remain valid when its tree still matches.
    old.sort_order == new.sort_order
        && old.parent_file_id == new.parent_file_id
        && old.file_id == new.file_id
        && old.product_key == new.product_key
        && old.name == new.name
        && old.kind == new.kind
        && old.item_key == new.item_key
        && old.link_count == new.link_count
        && old.cas_hash == new.cas_hash
        && old.size == new.size
        && old.media_type == new.media_type
        && (old.kind == 1 || old.canonical_item_id == new.canonical_item_id)
}
