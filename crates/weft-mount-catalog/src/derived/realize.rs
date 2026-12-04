//! Compile product pages into immutable inode rows. No product call holds a transaction.
use super::*;
use crate::{
    DerivedDirectory, DerivedEntry, DerivedPage, DerivedRootAppend, DerivedTarget, Entry,
    MAX_DERIVED_CURSOR_BYTES, MAX_DERIVED_PAGE_BYTES, MAX_PAGE, catalog,
    entities::derived_identity,
};
use sea_orm::{
    ActiveModelTrait, EntityName,
    sea_query::{Alias, Asterisk, Cond, IntoIden, TableRef},
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

struct Identity<'a> {
    key: String,
    access: Option<&'a [u8]>,
}

fn identity(value: &DerivedTarget) -> CatalogResult<Identity<'_>> {
    let mut access = None;
    let key = match value {
        DerivedTarget::Directory(key) => {
            key.validate()?;
            encode_bounded(&("directory", &key.key), MAX_KEY_RECORD_BYTES)
        }
        DerivedTarget::File {
            canonical_item_id,
            file,
        } => {
            sql::uuid(canonical_item_id)?;
            sql::file(file)?;
            sql::encode(&("file", canonical_item_id))
        }
        DerivedTarget::MemberFile {
            member_id,
            canonical_item_id,
            file,
        } => {
            sql::uuid(member_id)?;
            sql::uuid(canonical_item_id)?;
            sql::file(file)?;
            sql::encode(&("member-file", member_id))
        }
        DerivedTarget::GuardedFile {
            object_id,
            access_key,
            file,
        } => {
            sql::uuid(object_id)?;
            sql::file(file)?;
            if access_key.is_empty() || access_key.len() > crate::MAX_DERIVED_KEY_BYTES {
                return Err(CatalogError::Invalid);
            }
            access = Some(access_key.as_slice());
            sql::encode(&("guarded-file", object_id))
        }
    }?;
    Ok(Identity { key, access })
}

/// Reserve stable file identities as a set. An exact key check prevents hash collisions from aliasing.
async fn identities(
    tx: &DatabaseTransaction,
    mount: &str,
    keys: &[Identity<'_>],
    first: i64,
) -> CatalogResult<Vec<i64>> {
    let hashes: Vec<_> = keys
        .iter()
        .map(|key| blake3::hash(key.key.as_bytes()).to_hex().to_string())
        .collect();
    let mut known: BTreeMap<_, _> = derived_identity::Entity::find()
        .filter(derived_identity::Column::MountId.eq(mount))
        .filter(derived_identity::Column::KeyHash.is_in(hashes.iter()))
        .all(tx)
        .await?
        .into_iter()
        .map(|row| (row.key_hash, (row.key, row.access_key, row.file_id)))
        .collect();
    let mut fresh = Vec::new();
    let mut ids = Vec::with_capacity(keys.len());
    for (offset, (hash, key)) in hashes.iter().zip(keys).enumerate() {
        if let Some((saved, access, id)) = known.get(hash) {
            if saved != &key.key || access.as_deref() != key.access {
                return Err(CatalogError::Conflict);
            }
            ids.push(*id);
        } else {
            let id = first + offset as i64;
            fresh.push(derived_identity::ActiveModel {
                mount_id: Set(mount.into()),
                key_hash: Set(hash.clone()),
                key: Set(key.key.clone()),
                file_id: Set(id),
                access_key: Set(key.access.map(<[u8]>::to_vec)),
            });
            known.insert(
                hash.clone(),
                (key.key.clone(), key.access.map(<[u8]>::to_vec), id),
            );
            ids.push(id);
        }
    }
    if !fresh.is_empty() {
        derived_identity::Entity::insert_many(fresh)
            .exec_without_returning(tx)
            .await?;
    }
    Ok(ids)
}

pub(super) async fn root(
    tx: &DatabaseTransaction,
    mount: &str,
    generation_id: &str,
    request: &DerivedMount,
) -> CatalogResult<Entry> {
    let inode = sql::number(catalog::allocate(tx, mount).await?.0)?;
    let directory = DerivedTarget::Directory(request.plan.root.clone());
    let key = identity(&directory)?;
    let file_id = identities(tx, mount, &[key], inode).await?[0];
    let name = format!(".weft-publish-generation-{generation_id}");
    let row = entry::ActiveModel {
        mount_id: Set(mount.into()),
        occurrence_id: Set(inode),
        file_id: Set(file_id),
        native_incarnation: Set(inode),
        parent: Set(sql::number(request.parent.0)?),
        entry_id: Set(Some(uuid::Uuid::now_v7().to_string())),
        bound_entry_id: Set(None),
        canonical_item_id: Set(generation_id.into()),
        live_name: Set(Some(name.clone())),
        name: Set(name),
        kind: Set("directory".into()),
        file_hash: Set(None),
        file_size: Set(None),
        media_type: Set(None),
        link_target: Set(None),
        revision: Set(sql::number(sql::revision(tx).await?)?),
        content_revision: Set(None),
        reserved: Set(false),
        observed: Set(false),
        generation_id: Set(Some(generation_id.into())),
    }
    .insert(tx)
    .await?;
    let root = sql::snapshot(&row)?;
    crate::native::allocated(tx, mount, &root).await?;
    Ok(root)
}

struct DirectoryWork {
    directory: DerivedDirectory,
    inode: i64,
    file_id: i64,
    depth: usize,
    position: i64,
    after: String,
    compile_subtree: bool,
}

pub(super) struct Reuse<'a> {
    pub generation: i64,
    pub root_inode: i64,
    pub dirty_directories: &'a BTreeSet<Vec<u8>>,
    pub dirty_subtrees: &'a BTreeSet<Vec<u8>>,
    pub root_append: Option<&'a DerivedRootAppend>,
}

const MAX_BATCH_PAGES: usize = 64;
const MAX_BATCH_ENTRIES: usize = 1024;

pub(super) async fn compile(
    catalog: &CatalogStore,
    header: &derived::Model,
    binding: &DerivedBinding,
    reuse: Option<Reuse<'_>>,
    namespace: &dyn crate::DerivedNamespace,
    check: &(dyn Fn() -> CatalogResult<()> + Sync),
) -> CatalogResult<u32> {
    let root = sql::entry(
        &catalog.connection,
        &header.mount_id,
        OccurrenceId(header.root_inode as u64),
    )
    .await?;
    let depth = graph::ancestors(
        &catalog.connection,
        &header.mount_id,
        OccurrenceId(header.parent as u64),
    )
    .await?
    .len();
    let mut stack = vec![DirectoryWork {
        directory: binding.plan.root.clone(),
        inode: root.occurrence_id,
        file_id: root.file_id,
        depth,
        position: 0,
        after: String::new(),
        compile_subtree: reuse
            .as_ref()
            .is_some_and(|old| old.dirty_subtrees.contains(&binding.plan.root.key)),
    }];
    check()?;
    let root_entries = match &reuse {
        Some(source) if source.root_append.is_some() => {
            Some(merge_root(catalog, &header.mount_id, source).await?)
        }
        _ => None,
    };
    let mut total = 0u32;
    while !stack.is_empty() {
        let mut batch = Vec::new();
        let mut count = 0;
        let mut bytes = 0;
        // Product pages may read through this same single-connection pool.
        // Stop at a branch or cursor so its children still run before the next sibling.
        while batch.len() < MAX_BATCH_PAGES && count + MAX_PAGE as usize <= MAX_BATCH_ENTRIES {
            check()?;
            let Some(work) = stack.pop() else { break };
            let page = if work.directory == binding.plan.root
                && let Some(entries) = &root_entries
            {
                let start = usize::try_from(work.position).map_err(|_| CatalogError::Capacity)?;
                let end = (start + MAX_PAGE as usize).min(entries.len());
                DerivedPage {
                    entries: entries
                        .get(start..end)
                        .ok_or(CatalogError::Invalid)?
                        .to_vec(),
                    through: end.to_string(),
                    has_more: end < entries.len(),
                }
            } else {
                namespace
                    .page(binding, &work.directory, &work.after, MAX_PAGE)
                    .await?
            };
            if page.entries.len() > MAX_PAGE as usize
                || page.through.len() > MAX_DERIVED_CURSOR_BYTES
                || (page.has_more && page.through == work.after)
            {
                return Err(CatalogError::Invalid);
            }
            bytes += encode_bounded(&page, MAX_DERIVED_PAGE_BYTES)?.len();
            count += page.entries.len();
            let branch = page.has_more
                || page
                    .entries
                    .iter()
                    .any(|entry| matches!(entry.target, DerivedTarget::Directory(_)));
            batch.push((work, page));
            if branch || bytes >= MAX_DERIVED_PAGE_BYTES {
                break;
            }
        }
        check()?;
        let mut children = Vec::new();
        if count > 0 {
            let tx = catalog.begin().await?;
            let result = async {
                check()?;
                for (work, page) in &batch {
                    if !page.entries.is_empty() {
                        let mut discovered = append_derived_vfs_entries(
                            &tx,
                            header,
                            work,
                            &page.entries,
                            reuse.as_ref().map(|v| v.generation),
                        )
                        .await?;
                        if let Some(reuse) = &reuse {
                            for child in &mut discovered {
                                child.compile_subtree = work.compile_subtree
                                    || reuse.dirty_subtrees.contains(&child.directory.key);
                            }
                        }
                        children.extend(discovered);
                    }
                }
                Ok(())
            }
            .await;
            sql::finish(tx, result).await?;
            total = total
                .checked_add(count as u32)
                .ok_or(CatalogError::Capacity)?;
        }
        if let Some((mut work, page)) = batch.pop()
            && page.has_more
        {
            work.position += page.entries.len() as i64;
            work.after = page.through;
            stack.push(work);
        }
        if let Some(reuse) = &reuse {
            let copied = clone_clean_subtrees(catalog, header, reuse, &mut children, check).await?;
            total = total.checked_add(copied).ok_or(CatalogError::Capacity)?;
        }
        stack.extend(children.into_iter().rev());
    }
    Ok(total)
}

async fn merge_root(
    catalog: &CatalogStore,
    mount: &str,
    source: &Reuse<'_>,
) -> CatalogResult<Vec<DerivedEntry>> {
    let append = source.root_append.ok_or(CatalogError::Invalid)?;
    let rows = vfs_entry::Entity::find()
        .select_only()
        .column(vfs_entry::Column::Kind)
        .column(vfs_entry::Column::Name)
        .column(vfs_entry::Column::ProductKey)
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(source.generation))
        .filter(vfs_entry::Column::ParentInode.eq(source.root_inode))
        .into_tuple::<(i32, String, Vec<u8>)>()
        .all(&catalog.connection)
        .await?;
    let mut children = BTreeMap::new();
    for (kind, name, key) in rows {
        if kind != 1 {
            return Err(CatalogError::Invalid);
        }
        children.insert(
            name.clone(),
            DerivedEntry {
                identity: key.clone(),
                name,
                target: DerivedTarget::Directory(DerivedDirectory { key }),
            },
        );
    }
    for entry in &append.entries {
        let DerivedTarget::Directory(directory) = &entry.target else {
            return Err(CatalogError::Invalid);
        };
        if !source.dirty_directories.contains(&directory.key)
            || children
                .get(&entry.name)
                .is_some_and(|old| old.target != entry.target)
        {
            return Err(CatalogError::Invalid);
        }
        children.insert(entry.name.clone(), entry.clone());
    }
    let mut keys = BTreeSet::new();
    let mut entries = Vec::with_capacity(children.len());
    for child in children.into_values() {
        let DerivedTarget::Directory(directory) = &child.target else {
            return Err(CatalogError::Invalid);
        };
        if !keys.insert(directory.key.clone()) {
            return Err(CatalogError::Conflict);
        }
        entries.push(child);
    }
    if append.direction == weft_storage::items::ItemSortDirection::Desc {
        entries.reverse();
    }
    Ok(entries)
}

/// Copy bounded batches through the old generation's readdir index. Publish the
/// traversal cursor and new parent mappings only after their inodes commit.
async fn clone_clean_subtrees(
    catalog: &CatalogStore,
    header: &derived::Model,
    reuse: &Reuse<'_>,
    children: &mut Vec<DirectoryWork>,
    check: &(dyn Fn() -> CatalogResult<()> + Sync),
) -> CatalogResult<u32> {
    check()?;
    let mount = &header.mount_id;
    let clean_ids: Vec<_> = children
        .iter()
        .filter(|child| {
            !child.compile_subtree && !reuse.dirty_directories.contains(&child.directory.key)
        })
        .map(|child| child.file_id)
        .collect();
    if clean_ids.is_empty() {
        return Ok(0);
    }
    let previous = reuse.generation;
    let roots: BTreeMap<_, _> = vfs_entry::Entity::find()
        .select_only()
        .column(vfs_entry::Column::FileId)
        .column_as(vfs_entry::Column::ChildInode.min(), "old_root")
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(vfs_entry::Column::GenerationSequence.eq(previous))
        .filter(vfs_entry::Column::FileId.is_in(clean_ids))
        .filter(vfs_entry::Column::Kind.eq(1))
        .group_by(vfs_entry::Column::FileId)
        .into_tuple::<(i64, i64)>()
        .all(&catalog.connection)
        .await?
        .into_iter()
        .collect();
    let mut pending = VecDeque::new();
    children.retain(|child| {
        if let Some(&root) = roots.get(&child.file_id)
            && !child.compile_subtree
            && !reuse.dirty_directories.contains(&child.directory.key)
        {
            pending.push_front((root, child.inode));
            false
        } else {
            true
        }
    });
    let mut after = -1;
    let mut total = 0u32;
    while !pending.is_empty() {
        check()?;
        let tx = catalog.begin().await?;
        let result = async {
            check()?;
            let active = load(&tx, mount, &header.generation_id).await?;
            if active.phase != "preparing" {
                return Err(CatalogError::Conflict);
            }
            let first = sql::mount(&tx, mount).await?.next_occurrence_id;
            let mut copied = Vec::new();
            let mut completed = 0;
            let mut cursor = after;
            let mut children = Vec::new();
            for _ in 0..MAX_BATCH_PAGES {
                let Some(&(old_parent, new_parent)) = pending.get(completed) else {
                    break;
                };
                let limit = (MAX_BATCH_ENTRIES - copied.len()).min(MAX_PAGE as usize);
                let rows = vfs_entry::Entity::find()
                    .filter(vfs_entry::Column::MountId.eq(mount))
                    .filter(vfs_entry::Column::GenerationSequence.eq(previous))
                    .filter(vfs_entry::Column::ParentInode.eq(old_parent))
                    .filter(vfs_entry::Column::SortOrder.gt(cursor))
                    .order_by_asc(vfs_entry::Column::SortOrder)
                    .limit(limit as u64)
                    .select_only()
                    .column(vfs_entry::Column::ChildInode)
                    .column(vfs_entry::Column::SortOrder)
                    .column(vfs_entry::Column::Kind)
                    .into_tuple::<(i64, i64, i32)>()
                    .all(&tx)
                    .await?;
                if rows.len() < limit {
                    completed += 1;
                    cursor = -1;
                } else if let Some(&(_, order, _)) = rows.last() {
                    cursor = order;
                }
                for (old_inode, _, kind) in rows {
                    let inode = first
                        .checked_add(copied.len() as i64)
                        .ok_or(CatalogError::Capacity)?;
                    if kind == 1 {
                        children.push((old_inode, inode));
                    }
                    copied.push((old_inode, inode, new_parent));
                }
                if copied.len() == MAX_BATCH_ENTRIES {
                    break;
                }
            }
            if !copied.is_empty() {
                let reserved = catalog::allocate_many(&tx, mount, copied.len() as i64).await?;
                if reserved != first {
                    return Err(CatalogError::Conflict);
                }
                copy_derived_rows(&tx, mount, previous, header.gen_seq, &copied).await?;
            }
            Ok((copied.len(), completed, cursor, children))
        }
        .await;
        let (count, completed, cursor, children) = sql::finish(tx, result).await?;
        pending.drain(..completed);
        pending.extend(children);
        after = cursor;
        total = total
            .checked_add(count as u32)
            .ok_or(CatalogError::Capacity)?;
    }
    Ok(total)
}

async fn copy_derived_rows(
    tx: &DatabaseTransaction,
    mount: &str,
    previous: i64,
    generation: i64,
    inodes: &[(i64, i64, i64)],
) -> CatalogResult<()> {
    use vfs_entry::Column as V;
    let old = "old";
    let mapping = "inodes";
    // Each tuple binds only the old inode, new inode and new parent. Leave the
    // other columns in SQLite instead of decoding and rebinding every old row.
    let metadata = [
        V::ProductKey,
        V::ParentFileId,
        V::SortOrder,
        V::Name,
        V::FileId,
        V::NativeIncarnation,
        V::Kind,
        V::ItemKey,
        V::CanonicalItemId,
        V::EntryId,
        V::CasHash,
        V::Size,
        V::MediaType,
        V::MtimeNs,
        V::Revision,
    ];
    for batch in inodes.chunks(256) {
        let mut source = Query::select();
        source.exprs([
            Expr::val(mount),
            sql::col(mapping, "column2"),
            Expr::val(generation),
            sql::col(mapping, "column3"),
            Expr::val(1_i64),
        ]);
        for column in metadata {
            source.expr(Expr::col((Alias::new(old), column)));
        }
        // SQLite must drive this bounded copy from the inode values. With an
        // ordinary join it can scan the entire old generation once per batch.
        source
            .from_values(batch.iter().copied(), mapping)
            .cross_join(vfs_entry::Entity.table_ref().alias(old))
            .and_where(Expr::col((Alias::new(old), V::MountId)).eq(mount))
            .and_where(Expr::col((Alias::new(old), V::GenerationSequence)).eq(previous))
            .and_where(
                Expr::col((Alias::new(old), V::ChildInode)).eq(sql::col(mapping, "column1")),
            );
        let query = Query::insert()
            .into_table(vfs_entry::Entity)
            .columns(
                [
                    V::MountId,
                    V::ChildInode,
                    V::GenerationSequence,
                    V::ParentInode,
                    V::LinkCount,
                ]
                .into_iter()
                .chain(metadata),
            )
            .select_from(source)
            .map_err(|_| CatalogError::Schema)?
            .to_owned();
        if tx.execute(&query).await?.rows_affected() != batch.len() as u64 {
            return Err(CatalogError::Conflict);
        }
    }
    Ok(())
}

#[derive(Clone)]
struct FileVersion {
    incarnation: i64,
    bytes: weft_storage::items::ItemFile,
    mtime_ns: i64,
    revision: i64,
}

async fn load_file_versions(
    tx: &DatabaseTransaction,
    mount: &str,
    sequence: i64,
    file_ids: &[i64],
) -> CatalogResult<BTreeMap<i64, FileVersion>> {
    let representatives = Query::select()
        .expr(Expr::col(vfs_entry::Column::ChildInode).min())
        .from(vfs_entry::Entity)
        .and_where(vfs_entry::Column::MountId.eq(mount))
        .and_where(vfs_entry::Column::GenerationSequence.eq(sequence))
        .and_where(vfs_entry::Column::FileId.is_in(file_ids.iter().copied()))
        .and_where(vfs_entry::Column::Kind.eq(2))
        .group_by_col(vfs_entry::Column::FileId)
        .to_owned();
    let mut versions = BTreeMap::new();
    for row in vfs_entry::Entity::find()
        .filter(vfs_entry::Column::MountId.eq(mount))
        .filter(Expr::col(vfs_entry::Column::ChildInode).in_subquery(representatives))
        .into_model::<super::read::NativeRow>()
        .all(tx)
        .await?
    {
        let revision = row.entry.revision;
        versions.insert(
            row.entry.file_id,
            FileVersion {
                incarnation: row.entry.native_incarnation,
                bytes: super::read::snapshot(row.entry)?
                    .file
                    .ok_or(CatalogError::Schema)?,
                mtime_ns: row.mtime_ns,
                revision,
            },
        );
    }
    Ok(versions)
}

async fn append_derived_vfs_entries(
    tx: &DatabaseTransaction,
    header: &derived::Model,
    work: &DirectoryWork,
    entries: &[DerivedEntry],
    previous: Option<i64>,
) -> CatalogResult<Vec<DirectoryWork>> {
    let mount = &header.mount_id;
    let active = derived::Entity::find_by_id((mount.clone(), header.generation_id.clone()))
        .select_only()
        .column(derived::Column::Phase)
        .into_tuple::<String>()
        .one(tx)
        .await?;
    if active.as_deref() != Some("preparing") {
        return Err(CatalogError::Conflict);
    }
    let mut names = BTreeSet::new();
    let mut bindings = BTreeSet::new();
    let mut keys = Vec::with_capacity(entries.len());
    let mut canonical = Vec::new();
    for entry in entries {
        if entry.identity.is_empty()
            || entry.identity.len() > crate::MAX_DERIVED_KEY_BYTES
            || names::component(&entry.name)? != entry.name
            || names::reserved(&entry.name)
        {
            return Err(CatalogError::Invalid);
        }
        if !names.insert(&entry.name) || !bindings.insert(&entry.identity) {
            return Err(CatalogError::Conflict);
        }
        keys.push(identity(&entry.target)?);
        if let DerivedTarget::File {
            canonical_item_id, ..
        }
        | DerivedTarget::MemberFile {
            canonical_item_id, ..
        } = &entry.target
        {
            canonical.push(sql::uuid_bytes(canonical_item_id)?);
        }
    }
    let first = catalog::allocate_many(tx, mount, entries.len() as i64).await?;
    let file_ids = identities(tx, mount, &keys, first).await?;
    let mut item_keys = BTreeMap::new();
    let mut prior_files = BTreeMap::new();
    let mut current_files = BTreeMap::new();
    if !canonical.is_empty() {
        let space = ItemSpaceKey {
            app_id: header.app_id.clone(),
            workspace_id: header.workspace_id.clone(),
        };
        let query = Query::select()
            .columns([Alias::new("item_id"), Alias::new("local_id")])
            .from(Alias::new("weft_item"))
            .and_where(Expr::col(Alias::new("space_id")).eq(sql::item_space(&space)))
            .and_where(Expr::col(Alias::new("item_id")).is_in(canonical))
            .to_owned();
        for row in tx.query_all(&query).await? {
            item_keys.insert(
                sql::uuid_result(&row, "item_id")?,
                row.try_get::<i64>("", "local_id")?,
            );
        }
    }
    if entries
        .iter()
        .any(|entry| !matches!(entry.target, DerivedTarget::Directory(_)))
    {
        // Fetch one representative per hard-linked file. Clones retain their content
        // incarnation even when the first occurrence in the previous generation retired.
        if let Some(sequence) = previous {
            prior_files = load_file_versions(tx, mount, sequence, &file_ids).await?;
        }
        current_files = load_file_versions(tx, mount, header.gen_seq, &file_ids).await?;
    }
    let revision = sql::number(sql::revision(tx).await?)?;
    let at = crate::native::now_ns()?;
    let mut children = Vec::new();
    let mut rows = Vec::with_capacity(entries.len());
    for (offset, (entry, file_id)) in entries.iter().zip(file_ids).enumerate() {
        let inode = first + offset as i64;
        let mut entry_revision = revision;
        let mut mtime_ns = at;
        let (kind, canonical_id, native_incarnation, hash, size, media) = match &entry.target {
            DerivedTarget::Directory(directory) => {
                if work.depth + 1 >= crate::MAX_DEPTH {
                    return Err(CatalogError::Capacity);
                }
                children.push(DirectoryWork {
                    directory: directory.clone(),
                    inode,
                    file_id,
                    depth: work.depth + 1,
                    position: 0,
                    after: String::new(),
                    compile_subtree: false,
                });
                (1, &header.generation_id, inode, None, None, None)
            }
            DerivedTarget::File {
                canonical_item_id,
                file,
            }
            | DerivedTarget::MemberFile {
                canonical_item_id,
                file,
                ..
            }
            | DerivedTarget::GuardedFile {
                object_id: canonical_item_id,
                file,
                ..
            } => {
                let version = if let Some(existing) = current_files.get(&file_id) {
                    if &existing.bytes != file {
                        return Err(CatalogError::Conflict);
                    }
                    existing.clone()
                } else {
                    let resolved = match prior_files.get(&file_id) {
                        Some(prior) if &prior.bytes == file => prior.clone(),
                        _ => FileVersion {
                            incarnation: inode,
                            bytes: file.clone(),
                            mtime_ns: at,
                            revision,
                        },
                    };
                    current_files.insert(file_id, resolved.clone());
                    resolved
                };
                mtime_ns = version.mtime_ns;
                entry_revision = version.revision;
                (
                    2,
                    canonical_item_id,
                    version.incarnation,
                    Some(file.hash.clone()),
                    Some(sql::number(file.size)?),
                    Some(file.media_type.clone()),
                )
            }
        };
        rows.push(vfs_entry::Model {
            mount_id: mount.clone(),
            child_inode: inode,
            generation_sequence: header.gen_seq,
            product_key: match &entry.target {
                DerivedTarget::Directory(directory) => directory.key.clone(),
                DerivedTarget::File { .. }
                | DerivedTarget::MemberFile { .. }
                | DerivedTarget::GuardedFile { .. } => entry.identity.clone(),
            },
            parent_inode: work.inode,
            parent_file_id: work.file_id,
            sort_order: work.position + offset as i64,
            name: entry.name.clone(),
            file_id,
            native_incarnation,
            kind,
            item_key: item_keys.get(canonical_id).copied(),
            canonical_item_id: canonical_id.clone(),
            entry_id: uuid::Uuid::now_v7().to_string(),
            cas_hash: hash,
            size,
            media_type: media,
            mtime_ns,
            revision: entry_revision,
            link_count: 1,
        });
    }
    insert_entries(tx, &rows).await?;
    Ok(children)
}

async fn insert_entries(tx: &DatabaseTransaction, rows: &[vfs_entry::Model]) -> CatalogResult<()> {
    // Forty rows of twenty bound columns fit the portable 999-variable SQLite ceiling.
    for chunk in rows.chunks(40) {
        vfs_entry::Entity::insert_many(
            chunk
                .iter()
                .cloned()
                .map(IntoActiveModel::into_active_model),
        )
        .exec_without_returning(tx)
        .await
        .map_err(|error| match error.sql_err() {
            Some(sea_orm::SqlErr::UniqueConstraintViolation(_)) => CatalogError::Conflict,
            _ => error.into(),
        })?;
    }
    Ok(())
}

pub(super) async fn finalize_links(
    tx: &DatabaseTransaction,
    mount: &str,
    sequence: i64,
) -> CatalogResult<()> {
    let conflicts = Query::select()
        .column(vfs_entry::Column::FileId)
        .from(vfs_entry::Entity)
        .and_where(vfs_entry::Column::MountId.eq(mount))
        .and_where(vfs_entry::Column::GenerationSequence.eq(sequence))
        .and_where(vfs_entry::Column::Kind.eq(2))
        .group_by_col(vfs_entry::Column::FileId)
        .and_having(Expr::col(Asterisk).count().gt(1))
        .cond_having(
            Cond::any()
                .add(
                    Expr::col(vfs_entry::Column::CasHash)
                        .min()
                        .ne(Expr::col(vfs_entry::Column::CasHash).max()),
                )
                .add(
                    Expr::col(vfs_entry::Column::Size)
                        .min()
                        .ne(Expr::col(vfs_entry::Column::Size).max()),
                )
                .add(
                    Expr::col(vfs_entry::Column::MediaType)
                        .min()
                        .ne(Expr::col(vfs_entry::Column::MediaType).max()),
                )
                .add(
                    Expr::col(vfs_entry::Column::NativeIncarnation)
                        .min()
                        .ne(Expr::col(vfs_entry::Column::NativeIncarnation).max()),
                ),
        )
        .limit(1)
        .to_owned();
    if tx.query_one(&conflicts).await?.is_some() {
        return Err(CatalogError::Conflict);
    }
    let groups = Query::select()
        .column(vfs_entry::Column::FileId)
        .expr_as(Expr::col(Asterisk).count(), Alias::new("links"))
        .from(vfs_entry::Entity)
        .and_where(vfs_entry::Column::MountId.eq(mount))
        .and_where(vfs_entry::Column::GenerationSequence.eq(sequence))
        .and_where(vfs_entry::Column::Kind.eq(2))
        .group_by_col(vfs_entry::Column::FileId)
        .and_having(Expr::col(Asterisk).count().gt(1))
        .to_owned();
    tx.execute(
        Query::update()
            .table(vfs_entry::Entity)
            .value(vfs_entry::Column::LinkCount, sql::col("g", "links"))
            .from(TableRef::SubQuery(
                Box::new(groups),
                Alias::new("g").into_iden(),
            ))
            .and_where(vfs_entry::Column::MountId.eq(mount))
            .and_where(vfs_entry::Column::GenerationSequence.eq(sequence))
            .and_where(sql::col("weft_mount_vfs_entry", "file_id").eq(sql::col("g", "file_id"))),
    )
    .await?;
    Ok(())
}
