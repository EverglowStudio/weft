use super::{CatalogError, CatalogResult, CatalogStore, derived, shared, vfs_entry};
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
    let mount = &previous.mount_id;
    let db = catalog.read_connection()?;
    let old_has_overrides = shared::has_link_overrides(db, mount, previous.gen_seq).await?;
    let new_has_overrides = shared::has_link_overrides(db, mount, candidate.gen_seq).await?;
    let any_overrides = old_has_overrides || new_has_overrides;

    let mut directories = vec![(
        (previous.gen_seq, previous.root_inode),
        (candidate.gen_seq, candidate.root_inode),
    )];
    let mut matched = 0u32;
    while let Some(((old_gen, old_parent), (new_gen, new_parent))) = directories.pop() {
        let mut after = -1;
        loop {
            check()?;
            let before = page(catalog, mount, old_gen, old_parent, after).await?;
            let after_page = page(catalog, mount, new_gen, new_parent, after).await?;
            if before.len() != after_page.len() {
                return Ok(false);
            }
            let file_ids: Vec<i64> = if any_overrides {
                before
                    .iter()
                    .filter(|row| row.kind == 2)
                    .map(|row| row.file_id)
                    .collect()
            } else {
                Vec::new()
            };
            let old_overrides = if old_has_overrides && !file_ids.is_empty() {
                shared::link_overrides(db, mount, previous.gen_seq, &file_ids).await?
            } else {
                Default::default()
            };
            let new_overrides = if new_has_overrides && !file_ids.is_empty() {
                shared::link_overrides(db, mount, candidate.gen_seq, &file_ids).await?
            } else {
                Default::default()
            };
            for (old, new) in before.iter().zip(&after_page) {
                let old_links = if old.kind == 2 {
                    old_overrides
                        .get(&old.file_id)
                        .copied()
                        .unwrap_or(old.link_count)
                } else {
                    old.link_count
                };
                let new_links = if new.kind == 2 {
                    new_overrides
                        .get(&new.file_id)
                        .copied()
                        .unwrap_or(new.link_count)
                } else {
                    new.link_count
                };
                if old.sort_order <= after || !member_matches(old, old_links, new, new_links) {
                    return Ok(false);
                }
                after = old.sort_order;
                matched = matched.checked_add(1).ok_or(CatalogError::Schema)?;
                if matched > nodes {
                    return Err(CatalogError::Schema);
                }
                if old.kind == 1 {
                    let old_target = (old.children_gen, old.children_parent_inode);
                    let new_target = (new.children_gen, new.children_parent_inode);
                    if !any_overrides && old_target == new_target {
                        let sub =
                            u32::try_from(old.subtree_nodes).map_err(|_| CatalogError::Schema)?;
                        matched = matched.checked_add(sub).ok_or(CatalogError::Schema)?;
                        if matched > nodes {
                            return Err(CatalogError::Schema);
                        }
                    } else {
                        directories.push((old_target, new_target));
                    }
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
    mount: &str,
    gen_seq: i64,
    parent: i64,
    after: i64,
) -> CatalogResult<Vec<vfs_entry::Model>> {
    Ok(vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(gen_seq))
        .filter(vfs_entry::Column::ParentInode.eq(parent))
        .filter(vfs_entry::Column::SortOrder.gt(after))
        .order_by_asc(vfs_entry::Column::SortOrder)
        .limit(MAX_PAGE as u64)
        .all(catalog.read_connection()?)
        .await?)
}

fn member_matches(
    old: &vfs_entry::Model,
    old_links: i64,
    new: &vfs_entry::Model,
    new_links: i64,
) -> bool {
    // A stable FileId includes the guarded access key. Occurrence, incarnation,
    // compiler-assigned timestamps, and revision are assigned by compilation.
    // Explicit product-supplied semantic timestamps must still match.
    let mtime_matches = if old.semantic_mtime || new.semantic_mtime {
        old.semantic_mtime == new.semantic_mtime && old.mtime_ns == new.mtime_ns
    } else {
        true
    };
    old.sort_order == new.sort_order
        && old.parent_file_id == new.parent_file_id
        && old.file_id == new.file_id
        && old.product_key == new.product_key
        && old.name == new.name
        && old.kind == new.kind
        && old.item_key == new.item_key
        && old_links == new_links
        && old.cas_hash == new.cas_hash
        && old.size == new.size
        && old.media_type == new.media_type
        && mtime_matches
        && (old.kind == 1 || old.canonical_item_id == new.canonical_item_id)
}
